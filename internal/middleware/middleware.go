// Package middleware holds the cross-cutting HTTP concerns: request identity,
// panic recovery, logging, tenant extraction, timeouts, body limits, rate
// limiting and metrics.
package middleware

import (
	"net/http"
)

// Middleware wraps a handler with additional behaviour.
type Middleware func(http.Handler) http.Handler

// Chain composes middleware so that the FIRST argument is the OUTERMOST layer.
//
//	Chain(A, B, C)(h)  =>  A(B(C(h)))
//
// Request flows A -> B -> C -> h; the response unwinds h -> C -> B -> A.
func Chain(middlewares ...Middleware) Middleware {
	return func(next http.Handler) http.Handler {
		// Applied in reverse so the first listed ends up outermost.
		for i := len(middlewares) - 1; i >= 0; i-- {
			next = middlewares[i](next)
		}
		return next
	}
}

// responseRecorder captures the status code and byte count for logging and
// metrics, which net/http does not otherwise expose after the fact.
type responseRecorder struct {
	http.ResponseWriter
	status      int
	bytes       int
	wroteHeader bool
}

func newResponseRecorder(w http.ResponseWriter) *responseRecorder {
	// Default to 200: net/http implies it when a handler writes a body without
	// calling WriteHeader, and our metrics must agree with what the client saw.
	return &responseRecorder{ResponseWriter: w, status: http.StatusOK}
}

func (r *responseRecorder) WriteHeader(status int) {
	if r.wroteHeader {
		return
	}
	r.status = status
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(status)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += n
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer, preserving
// access to optional interfaces (flushing, deadlines) that would otherwise be
// hidden by this wrapper.
func (r *responseRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *responseRecorder) Status() int   { return r.status }
func (r *responseRecorder) Written() bool { return r.wroteHeader }
func (r *responseRecorder) BytesOut() int { return r.bytes }
