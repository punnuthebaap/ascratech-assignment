package handler

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/config"
	"github.com/thepunnu/contacts-api/internal/middleware"
	"github.com/thepunnu/contacts-api/internal/observability"
)

// RouterDeps are the collaborators the router needs.
type RouterDeps struct {
	Contacts *ContactHandler
	Health   *HealthHandler
	Config   *config.Config
	Logger   *slog.Logger
	Metrics  *observability.Metrics
}

// NewRouter builds the public HTTP handler.
func NewRouter(deps RouterDeps) http.Handler {
	mux := http.NewServeMux()

	// routeOf resolves a request to its registered pattern, not its raw path, which is what keeps metric and log label cardinality bounded.
	routeOf := func(r *http.Request) string {
		_, pattern := mux.Handler(r)
		if pattern == "" {
			return "unmatched"
		}
		return pattern
	}

	// Fallbacks. Without these, an unmatched route returns net/http's plain-text
	// 404, which breaks the promise that EVERY response from this API is a JSON
	// envelope a client can parse with one code path.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, apierror.RouteNotFound())
	})

	// Liveness and readiness are on the public mux too, because load balancer health checks conventionally target the traffic port.
	mux.HandleFunc("GET /healthz", deps.Health.Live)
	mux.HandleFunc("GET /readyz", deps.Health.Ready)

	// --- Tenant-scoped API routes ------------------------------------------
	tenantScoped := middleware.Chain(
		middleware.Tenant,
		middleware.RateLimiter(middleware.RateLimitConfig{
			RPS:          deps.Config.RateLimitRPS,
			Burst:        deps.Config.RateLimitBurst,
			IdleEviction: 10 * time.Minute,
		}, deps.Metrics),
	)
	if !deps.Config.RateLimitEnabled {
		tenantScoped = middleware.Chain(middleware.Tenant)
	}

	writeScoped := middleware.Chain(
		middleware.RequireJSON,
		middleware.BodyLimit(deps.Config.MaxRequestBody),
	)

	mux.Handle("POST /contacts",
		tenantScoped(writeScoped(http.HandlerFunc(deps.Contacts.Create))))
	mux.Handle("GET /contacts",
		tenantScoped(http.HandlerFunc(deps.Contacts.List)))
	mux.Handle("GET /contacts/{id}",
		tenantScoped(http.HandlerFunc(deps.Contacts.Get)))
	mux.Handle("POST /contacts/{id}/enrich",
		// No body is expected, so BodyLimit is applied without RequireJSON --
		// requiring a Content-Type on a request with no body would reject
		// perfectly correct clients.
		tenantScoped(middleware.BodyLimit(1024)(http.HandlerFunc(deps.Contacts.Enrich))))

	// Method fallbacks.
	mux.Handle("/contacts", methodNotAllowed("GET", "POST"))
	mux.Handle("/contacts/{id}", methodNotAllowed("GET"))
	mux.Handle("/contacts/{id}/enrich", methodNotAllowed("POST"))

	// --- Global middleware --------------------------------------------------
	global := middleware.Chain(
		middleware.Recovery(deps.Logger, deps.Metrics),
		middleware.RequestID,
		middleware.Logger(deps.Logger, routeOf),
		middleware.Metrics(deps.Metrics, routeOf),
		middleware.SecurityHeaders,
		middleware.Timeout(deps.Config.RequestTimeout),
	)

	return global(mux)
}

// methodNotAllowed responds 405 with the Allow header RFC 9110 requires.
func methodNotAllowed(allowed ...string) http.Handler {
	allowHeader := strings.Join(allowed, ", ")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Allow", allowHeader)
		writeError(w, r, apierror.MethodNotAllowed())
	})
}

// NewAdminRouter builds the internal-only handler for metrics and probes.
func NewAdminRouter(health *HealthHandler, metrics *observability.Metrics, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mux.Handle("GET /metrics", health.MetricsHandler(metrics))

	// Recovery only: the admin surface must stay up precisely when the service is unhealthy, so it carries no rate limit, tenant requirement or timeout.
	return middleware.Recovery(logger, metrics)(mux)
}
