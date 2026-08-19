package handler

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/thepunnu/contacts-api/internal/observability"
)

// DatabaseChecker reports whether the database is reachable.
type DatabaseChecker interface {
	HealthCheck(ctx context.Context) error
}

// HealthHandler serves liveness, readiness and metrics.
type HealthHandler struct {
	db      DatabaseChecker
	logger  *slog.Logger
	version string
}

func NewHealthHandler(db DatabaseChecker, version string, logger *slog.Logger) *HealthHandler {
	return &HealthHandler{db: db, logger: logger, version: version}
}

// Live is the LIVENESS probe: is this process functioning at all?
func (h *HealthHandler) Live(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, r, http.StatusOK, map[string]string{
		"status":  "ok",
		"version": h.version,
	})
}

// Ready is the READINESS probe: can this instance serve traffic right now?
func (h *HealthHandler) Ready(w http.ResponseWriter, r *http.Request) {
	// A short, independent budget. A readiness probe that hangs is worse than
	// one that fails: an orchestrator waits on it, so a hung probe delays the
	// very reaction it exists to trigger.
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if err := h.db.HealthCheck(ctx); err != nil {
		h.logger.Warn("readiness check failed", slog.Any("error", err))

		// 503 with a generic reason. The underlying error may contain host
		// names or connection detail, and this endpoint is reachable by
		// anything that can reach the port.
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{
			"status": "unavailable",
			"reason": "database is not reachable",
		})
		return
	}

	writeJSON(w, r, http.StatusOK, map[string]string{
		"status":  "ready",
		"version": h.version,
	})
}

// MetricsHandler serves the Prometheus exposition endpoint.
func (h *HealthHandler) MetricsHandler(metrics *observability.Metrics) http.Handler {
	return promhttp.HandlerFor(metrics.Registry(), promhttp.HandlerOpts{
		// A scrape failure must never take the process down.
		ErrorHandling: promhttp.ContinueOnError,
		// Bounds concurrent scrapes so a misconfigured scraper (or several
		// pointed at one instance) cannot pile up collection work.
		MaxRequestsInFlight: 3,
		Timeout:             10 * time.Second,
	})
}
