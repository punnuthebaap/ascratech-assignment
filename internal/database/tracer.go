package database

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// QueryRecorder receives database query timings.
type QueryRecorder interface {
	RecordDBQuery(operation, outcome string, duration time.Duration)
}

// queryTracer instruments every query issued through the pool.
type queryTracer struct {
	recorder QueryRecorder
}

type queryStartKey struct{}

func (t *queryTracer) TraceQueryStart(
	ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData,
) context.Context {
	return context.WithValue(ctx, queryStartKey{}, time.Now())
}

func (t *queryTracer) TraceQueryEnd(
	ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData,
) {
	start, ok := ctx.Value(queryStartKey{}).(time.Time)
	if !ok {
		return
	}

	outcome := "success"
	if data.Err != nil {
		outcome = "error"
	}
	t.recorder.RecordDBQuery(sqlOperation(data.CommandTag.String()), outcome, time.Since(start))
}

// sqlOperation reduces a statement to a bounded label.
func sqlOperation(commandTag string) string {
	if commandTag == "" {
		return "other"
	}
	verb, _, _ := strings.Cut(commandTag, " ")
	switch strings.ToUpper(verb) {
	case "SELECT", "INSERT", "UPDATE", "DELETE":
		return strings.ToUpper(verb)
	default:
		return "other"
	}
}
