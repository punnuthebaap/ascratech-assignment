package middleware

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/observability"
	"golang.org/x/time/rate"
)

// Timeout bounds how long a request may occupy a goroutine and a database
// connection.
// It is implemented with context.WithTimeout rather than http.TimeoutHandler.
func Timeout(d time.Duration) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			// Always cancel, including on the success path, so the timer and
			// its goroutine are released immediately rather than lingering
			// until the deadline. Skipping this is a textbook context leak.
			defer cancel()

			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// BodyLimit caps the number of bytes a request body may deliver.
func BodyLimit(maxBytes int64) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ContentLength > maxBytes {
				writeError(w, r, apierror.PayloadTooLarge(maxBytes))
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			next.ServeHTTP(w, r)
		})
	}
}

// RequireJSON rejects request bodies that are not declared as JSON.
func RequireJSON(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength == 0 && r.Header.Get("Content-Type") == "" {
			next.ServeHTTP(w, r)
			return
		}

		contentType := r.Header.Get("Content-Type")
		// Compare the media type only: "application/json; charset=utf-8" is
		// valid and common, so a strict equality check would reject correct
		// clients.
		if idx := strings.IndexByte(contentType, ';'); idx >= 0 {
			contentType = contentType[:idx]
		}
		if !strings.EqualFold(strings.TrimSpace(contentType), "application/json") {
			writeError(w, r, apierror.UnsupportedMediaType())
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Rate limiting: per-tenant token bucket.

// RateLimitConfig configures the per-tenant limiter.
type RateLimitConfig struct {
	// RPS is the sustained request rate allowed per tenant, per instance.
	RPS float64
	// Burst is how many requests may arrive at once before shaping applies.
	Burst int
	// IdleEviction is how long an unused limiter is kept before being reclaimed.
	IdleEviction time.Duration
}

// tenantLimiter is one tenant's token bucket plus its last-seen time.
type tenantLimiter struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

// RateLimiter applies a per-tenant token bucket.
func RateLimiter(cfg RateLimitConfig, metrics *observability.Metrics) Middleware {
	var (
		mu       sync.Mutex
		limiters = make(map[string]*tenantLimiter)
	)

	if cfg.IdleEviction <= 0 {
		cfg.IdleEviction = 10 * time.Minute
	}

	// Reclaim limiters for quiet tenants; otherwise the map grows once per tenant seen and never shrinks, keyed by attacker-suppliable input.
	var lastSweep time.Time

	limiterFor := func(tenant string) *rate.Limiter {
		mu.Lock()
		defer mu.Unlock()

		now := time.Now()
		if now.Sub(lastSweep) > cfg.IdleEviction {
			for key, entry := range limiters {
				if now.Sub(entry.lastSeen) > cfg.IdleEviction {
					delete(limiters, key)
				}
			}
			lastSweep = now
		}

		entry, ok := limiters[tenant]
		if !ok {
			entry = &tenantLimiter{
				limiter: rate.NewLimiter(rate.Limit(cfg.RPS), cfg.Burst),
			}
			limiters[tenant] = entry
		}
		entry.lastSeen = now
		return entry.limiter
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tenant, err := TenantFromContext(r.Context())
			if err != nil {
				// No tenant established: this route is not tenant-scoped (a
				// health check, for example). Nothing to bucket by, so pass.
				next.ServeHTTP(w, r)
				return
			}

			limiter := limiterFor(tenant.String())

			// Allow, not Wait: waiting would queue the request inside the server, turning a rate problem into a memory and connection problem.
			if !limiter.Allow() {
				metrics.RecordRateLimited("tenant")

				// Retry-After tells a client how long to wait; without it clients guess, and the usual guess is an immediate retry.
				retryAfter := time.Duration(float64(time.Second) / cfg.RPS)
				if retryAfter < time.Second {
					retryAfter = time.Second
				}
				w.Header().Set("Retry-After",
					strconv.Itoa(int(retryAfter.Seconds())))
				w.Header().Set("X-RateLimit-Limit",
					strconv.FormatFloat(cfg.RPS, 'f', -1, 64))

				writeError(w, r, apierror.RateLimited())
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// SecurityHeaders sets conservative response headers.
func SecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}
