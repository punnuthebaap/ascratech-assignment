// Package observability provides structured logging and metrics.
package observability

import (
	"context"
	"log/slog"
	"os"
	"strings"
)

// contextKey is unexported so no other package can collide with our context
// keys. Using a bare string here would let any package overwrite our values.
type contextKey struct{ name string }

var (
	requestIDKey = &contextKey{"request_id"}
	loggerKey    = &contextKey{"logger"}
)

// NewLogger builds the application logger.
func NewLogger(level, format string, env string) *slog.Logger {
	var slogLevel slog.Level
	switch strings.ToLower(level) {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: slogLevel,
		// Source locations are valuable when debugging and cost a stack walk
		// per record, so they are enabled only at debug level.
		AddSource: slogLevel == slog.LevelDebug,
	}

	var handler slog.Handler
	if strings.ToLower(format) == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}

	// Attributes attached to every record, so logs from many instances can be
	// filtered by service and environment in one aggregated stream.
	return slog.New(handler).With(
		slog.String("service", "contacts-api"),
		slog.String("env", env),
	)
}

// ContextWithRequestID stores a request id for downstream retrieval.
func ContextWithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

// RequestIDFromContext returns the request id, or "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey).(string); ok {
		return id
	}
	return ""
}

// ContextWithLogger stores a request-scoped logger.
func ContextWithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey, logger)
}

// LoggerFromContext returns the request-scoped logger, falling back to the
// default so a caller never has to nil-check.
func LoggerFromContext(ctx context.Context) *slog.Logger {
	if logger, ok := ctx.Value(loggerKey).(*slog.Logger); ok {
		return logger
	}
	return slog.Default()
}
