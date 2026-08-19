// Package database owns the PostgreSQL connection pool and the schema
// migration runner.
package database

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/thepunnu/contacts-api/internal/config"
)

// Pool is the application's handle on PostgreSQL.
type Pool struct {
	*pgxpool.Pool
}

// NewPool builds and verifies a connection pool. It returns an error if the
// database cannot be reached within the configured connect timeout, so a
// misconfigured deployment fails at startup rather than on its first request.
func NewPool(ctx context.Context, cfg *config.Config, recorder QueryRecorder) (*Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		// Do not wrap: the underlying error can echo the DSN, password included.
		return nil, fmt.Errorf("parse DATABASE_URL: invalid connection string")
	}

	// Pool sizing is bounded by the DATABASE, not the application: Postgres allocates a backend process per connection. See the README for the sizing formula.
	poolCfg.MaxConns = cfg.DBMaxOpenConns
	poolCfg.MinConns = cfg.DBMinConns

	// Recycling connections bounds the blast radius of a connection that has
	// gone subtly bad, and lets a connection pooler or a failover rebalance
	// traffic instead of pinning every pod to the old primary forever.
	poolCfg.MaxConnLifetime = cfg.DBConnMaxLifetime
	poolCfg.MaxConnIdleTime = cfg.DBConnMaxIdleTime

	// Jitter stops every connection in the pool from reaching max lifetime in
	// the same instant and reconnecting as a herd.
	poolCfg.MaxConnLifetimeJitter = cfg.DBConnMaxLifetime / 10

	// Proactively reap dead connections so a request is not the thing that
	// discovers the database went away.
	poolCfg.HealthCheckPeriod = 30 * time.Second

	poolCfg.ConnConfig.ConnectTimeout = cfg.DBConnectTimeout

	// A server-side statement timeout is the backstop Go contexts cannot provide: it guarantees Postgres itself gives up, releasing the backend and its locks.
	statementTimeoutMS := strconv.FormatInt(cfg.DBStatementTimeout.Milliseconds(), 10)
	poolCfg.ConnConfig.RuntimeParams["statement_timeout"] = statementTimeoutMS

	// Never let a session sit inside an open transaction. A leaked transaction
	// holds row locks and pins the xmin horizon, which blocks vacuum and bloats
	// the whole database -- a slow-motion outage that is painful to diagnose.
	poolCfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] =
		strconv.FormatInt((cfg.DBStatementTimeout * 3).Milliseconds(), 10)

	// Identify ourselves in pg_stat_activity so an operator triaging a
	// production incident can tell which client is responsible for a query.
	poolCfg.ConnConfig.RuntimeParams["application_name"] = "contacts-api"

	// Instrument at the driver so no query can be omitted by oversight.
	if recorder != nil {
		poolCfg.ConnConfig.Tracer = &queryTracer{recorder: recorder}
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create connection pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return &Pool{Pool: pool}, nil
}

// HealthCheck verifies the database is reachable. It is used by the readiness
// probe, which is what removes an instance from the load balancer when its
// database connection is broken.
func (p *Pool) HealthCheck(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var one int
	if err := p.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("database health check: %w", err)
	}
	return nil
}

// Stats exposes pool utilisation for metrics. Saturation here (acquired
// connections at max, and a rising acquire wait) is the leading indicator of a
// database bottleneck, and usually shows up well before latency alarms fire.
func (p *Pool) Stats() PoolStats {
	s := p.Pool.Stat()
	return PoolStats{
		AcquiredConns:   s.AcquiredConns(),
		IdleConns:       s.IdleConns(),
		TotalConns:      s.TotalConns(),
		MaxConns:        s.MaxConns(),
		AcquireCount:    s.AcquireCount(),
		AcquireDuration: s.AcquireDuration(),
		EmptyAcquires:   s.EmptyAcquireCount(),
		CanceledAcquire: s.CanceledAcquireCount(),
	}
}

type PoolStats struct {
	AcquiredConns   int32
	IdleConns       int32
	TotalConns      int32
	MaxConns        int32
	AcquireCount    int64
	AcquireDuration time.Duration
	EmptyAcquires   int64
	CanceledAcquire int64
}
