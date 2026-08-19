// Package repository holds all data access. It is the only package in the
// service that contains SQL.
package repository

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB is the minimal database surface a repository needs.
type DB interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// TxBeginner is implemented by anything that can start a transaction, which in
// practice is *pgxpool.Pool. Kept separate from DB so that code requiring only
// query access cannot accidentally start a nested transaction.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}
