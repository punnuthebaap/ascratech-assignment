package middleware

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/observability"
)

// RequestIDHeader is the header used to receive and return a request id.
const RequestIDHeader = "X-Request-ID"

// RequestID attaches a correlation id to every request.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := sanitiseRequestID(r.Header.Get(RequestIDHeader))
		if id == "" {
			id = uuid.NewString()
		}

		// Echoed back so a client can quote it in a bug report, which is what
		// makes a single user complaint traceable to a single log line.
		w.Header().Set(RequestIDHeader, id)

		ctx := observability.ContextWithRequestID(r.Context(), id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

const maxRequestIDLen = 128

// sanitiseRequestID keeps only printable ASCII and bounds the length. Anything
// else is discarded entirely rather than partially cleaned, so a hostile value
// cannot survive in mangled form.
func sanitiseRequestID(raw string) string {
	if raw == "" || len(raw) > maxRequestIDLen {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		// Printable ASCII excluding space: rejects CR, LF and control
		// characters, which are the log-injection payload.
		if c < '!' || c > '~' {
			return ""
		}
	}
	return raw
}

// Logger emits one structured log record per request and binds a
// request-scoped logger into the context.
func Logger(logger *slog.Logger, routeOf func(*http.Request) string) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ctx := r.Context()

			requestID := observability.RequestIDFromContext(ctx)
			route := routeOf(r)

			// The tenant is not known yet -- the Tenant middleware runs after
			// this one, so that a request rejected for a missing tenant is
			// still logged. It is read back after the handler returns.
			reqLogger := logger.With(
				slog.String("request_id", requestID),
				slog.String("method", r.Method),
				slog.String("route", route),
			)
			ctx = observability.ContextWithLogger(ctx, reqLogger)

			// The tenant is established downstream, and context flows inwards
			// only -- so a slot is installed here for the Tenant middleware to
			// fill, and read back after the handler returns.
			ctx, tenantSlot := withTenantHolder(ctx)

			recorder := newResponseRecorder(w)
			next.ServeHTTP(recorder, r.WithContext(ctx))

			duration := time.Since(start)
			attrs := []slog.Attr{
				slog.String("request_id", requestID),
				slog.String("method", r.Method),
				slog.String("route", route),
				slog.Int("status", recorder.Status()),
				slog.Duration("duration", duration),
				slog.Int("bytes_out", recorder.BytesOut()),
			}

			// Tenant, if the request got far enough to establish one. A request
			// rejected for a missing or malformed tenant legitimately has none,
			// and is still logged.
			if tenantSlot.present {
				attrs = append(attrs, slog.String("tenant_id", tenantSlot.tenant.String()))
			}

			// Deliberately absent: request bodies, query values and all other headers. Contacts are personal data, and the route pattern is logged rather than the raw path.

			// Level by outcome, so an error-level alert means a SERVER fault. A
			// 4xx is the client being told it is wrong, which is the system
			// working correctly and must not page anyone.
			switch {
			case recorder.Status() >= 500:
				logger.LogAttrs(ctx, slog.LevelError, "request failed", attrs...)
			case recorder.Status() >= 400:
				logger.LogAttrs(ctx, slog.LevelWarn, "request rejected", attrs...)
			default:
				logger.LogAttrs(ctx, slog.LevelInfo, "request completed", attrs...)
			}
		})
	}
}

// Recovery converts a panic into a 500 instead of letting it kill the process.
func Recovery(logger *slog.Logger, metrics *observability.Metrics) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			recorder := newResponseRecorder(w)

			defer func() {
				rec := recover()
				if rec == nil {
					return
				}

				// http.ErrAbortHandler is a deliberate abort, not a bug, so it is re-panicked for net/http to handle as intended.
				if rec == http.ErrAbortHandler {
					panic(rec)
				}

				metrics.RecordPanic()
				logger.Error("recovered from panic in HTTP handler",
					slog.Any("panic", rec),
					slog.String("request_id", observability.RequestIDFromContext(r.Context())),
					slog.String("method", r.Method),
					slog.String("stack", string(debug.Stack())))

				// If the handler already began writing, appending an error would corrupt a half-sent response, so stopping is the only honest option.
				if recorder.Written() {
					return
				}
				writeError(w, r, apierror.Internal(nil))
			}()

			next.ServeHTTP(recorder, r)
		})
	}
}

// Metrics records request counts and latency.
func Metrics(metrics *observability.Metrics, routeOf func(*http.Request) string) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			metrics.IncInFlight()
			// Deferred so the gauge is decremented even if the handler panics.
			// A leaked increment here permanently inflates the gauge and makes
			// the saturation signal useless.
			defer metrics.DecInFlight()

			recorder := newResponseRecorder(w)
			next.ServeHTTP(recorder, r)

			// The status is bucketed into a class (2xx, 4xx, 5xx) rather than
			// recorded exactly, keeping label cardinality at a handful of
			// values instead of one series per status code per route.
			metrics.RecordHTTPRequest(
				routeOf(r), r.Method, statusClass(recorder.Status()), time.Since(start))
		})
	}
}

func statusClass(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case status >= 300:
		return "3xx"
	default:
		return "2xx"
	}
}

// writeError renders an *apierror.Error as a JSON response.
func writeError(w http.ResponseWriter, r *http.Request, err *apierror.Error) {
	type fieldPayload struct {
		Field   string `json:"field"`
		Message string `json:"message"`
	}
	type errorPayload struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Fields  []fieldPayload `json:"fields,omitempty"`
	}
	type envelope struct {
		Error     errorPayload `json:"error"`
		RequestID string       `json:"request_id,omitempty"`
	}

	payload := envelope{
		Error: errorPayload{
			Code:    string(err.Code),
			Message: err.Message,
		},
		RequestID: observability.RequestIDFromContext(r.Context()),
	}
	for _, f := range err.Fields {
		payload.Error.Fields = append(payload.Error.Fields,
			fieldPayload{Field: f.Field, Message: f.Message})
	}

	body, marshalErr := json.Marshal(payload)
	if marshalErr != nil {
		// Last-resort fixed response. Never surface the marshalling failure.
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"INTERNAL_ERROR","message":"An unexpected internal error occurred"}}`))
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	// Error responses must never be cached by an intermediary; a cached 429 or
	// 503 would outlive the condition that caused it.
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(err.Status)
	_, _ = w.Write(body)
}
