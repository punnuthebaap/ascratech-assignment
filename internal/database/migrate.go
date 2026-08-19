package database

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// advisoryLockKey is an arbitrary but fixed identifier for the migration lock.
const advisoryLockKey int64 = 8734159302847561

// migrationTimeout bounds the whole migration run. Migrations legitimately take
// longer than an ordinary query, so the per-connection statement_timeout is
// lifted for this session and replaced by this ceiling.
const migrationTimeout = 5 * time.Minute

// Migrate applies every pending migration from fsys in lexical filename order.
func Migrate(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, migrationTimeout)
	defer cancel()

	files, err := collectMigrations(fsys)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no migration files found")
	}

	// A DEDICATED, NON-POOLED connection, for two independent reasons.
	connConfig := pool.Config().ConnConfig.Copy()
	conn, err := pgx.ConnectConfig(ctx, connConfig)
	if err != nil {
		return fmt.Errorf("open migration connection: %w", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer closeCancel()
		if err := conn.Close(closeCtx); err != nil {
			logger.Warn("failed to close migration connection", slog.Any("error", err))
		}
	}()

	// The overall run is still bounded by migrationTimeout above.
	if _, err := conn.Exec(ctx, "SET statement_timeout = 0"); err != nil {
		return fmt.Errorf("relax statement timeout for migrations: %w", err)
	}

	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", advisoryLockKey); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		// Use a fresh context: if ctx is already cancelled the unlock would be
		// skipped, and the lock would linger until the connection closes.
		unlockCtx, unlockCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer unlockCancel()
		if _, err := conn.Exec(unlockCtx, "SELECT pg_advisory_unlock($1)", advisoryLockKey); err != nil {
			logger.Error("failed to release migration advisory lock", slog.Any("error", err))
		}
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version     TEXT        PRIMARY KEY,
			checksum    TEXT        NOT NULL,
			applied_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
			duration_ms BIGINT      NOT NULL
		)`); err != nil {
		return fmt.Errorf("create schema_migrations table: %w", err)
	}

	applied, err := loadApplied(ctx, conn)
	if err != nil {
		return err
	}

	var pending int
	for _, m := range files {
		if existing, ok := applied[m.version]; ok {
			// A changed checksum means the repo and the database disagree about the schema, so refuse to start rather than stack later migrations on an unexpected base.
			if existing != m.checksum {
				return fmt.Errorf(
					"migration %s has been modified after it was applied "+
						"(recorded checksum %s, file checksum %s); "+
						"applied migrations are immutable -- add a new migration instead",
					m.version, existing[:12], m.checksum[:12])
			}
			continue
		}

		start := time.Now()
		if err := applyOne(ctx, conn, m); err != nil {
			return err
		}
		elapsed := time.Since(start)
		pending++

		logger.Info("applied migration",
			slog.String("version", m.version),
			slog.Duration("duration", elapsed))
	}

	if pending == 0 {
		logger.Info("database schema is up to date",
			slog.Int("applied_migrations", len(applied)))
	}
	return nil
}

type migrationFile struct {
	version  string
	sql      string
	checksum string
}

func collectMigrations(fsys fs.FS) ([]migrationFile, error) {
	entries, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, fmt.Errorf("scan migration files: %w", err)
	}
	// Lexical sort is why filenames are zero-padded (0001, 0002, ...). Without
	// padding, 10 would sort before 2 and migrations would run out of order.
	sort.Strings(entries)

	out := make([]migrationFile, 0, len(entries))
	for _, name := range entries {
		content, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", name, err)
		}
		sum := sha256.Sum256(content)
		out = append(out, migrationFile{
			version:  strings.TrimSuffix(name, ".sql"),
			sql:      string(content),
			checksum: hex.EncodeToString(sum[:]),
		})
	}
	return out, nil
}

func loadApplied(ctx context.Context, conn *pgx.Conn) (map[string]string, error) {
	rows, err := conn.Query(ctx, "SELECT version, checksum FROM schema_migrations")
	if err != nil {
		return nil, fmt.Errorf("read applied migrations: %w", err)
	}
	defer rows.Close()

	applied := make(map[string]string)
	for rows.Next() {
		var version, checksum string
		if err := rows.Scan(&version, &checksum); err != nil {
			return nil, fmt.Errorf("scan applied migration: %w", err)
		}
		applied[version] = checksum
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applied migrations: %w", err)
	}
	return applied, nil
}

// applyOne runs a single migration and records it in the SAME transaction.
func applyOne(ctx context.Context, conn *pgx.Conn, m migrationFile) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", m.version, err)
	}
	defer func() {
		// Rollback on a committed transaction is a no-op, so this is safe as an
		// unconditional cleanup.
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	start := time.Now()
	if _, err := tx.Exec(ctx, m.sql); err != nil {
		return fmt.Errorf("apply migration %s: %w", m.version, err)
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO schema_migrations (version, checksum, duration_ms) VALUES ($1, $2, $3)`,
		m.version, m.checksum, time.Since(start).Milliseconds()); err != nil {
		return fmt.Errorf("record migration %s: %w", m.version, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migration %s: %w", m.version, err)
	}
	return nil
}
