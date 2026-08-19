package observability

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics holds every application metric.
type Metrics struct {
	registry *prometheus.Registry

	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
	httpInFlight prometheus.Gauge
	httpPanics   prometheus.Counter
	rateLimited  *prometheus.CounterVec

	dbDuration  *prometheus.HistogramVec
	dbPoolStats *prometheus.GaugeVec

	enrichDuration *prometheus.HistogramVec
	enrichTotal    *prometheus.CounterVec
	enrichRetries  prometheus.Counter
	enrichRetired  prometheus.Counter
	enrichReaped   prometheus.Counter
	enrichClaimErr prometheus.Counter
	queueDepth     *prometheus.GaugeVec
}

// NewMetrics registers every collector against a private registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()

	m := &Metrics{
		registry: reg,

		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests by route, method and status class.",
		},
			// Label cardinality is a production hazard: route is the pattern, never the raw path, and tenant_id is deliberately not a label because it is unbounded.
			[]string{"route", "method", "status"}),

		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds",
			Help: "HTTP request latency in seconds.",
			// Buckets span single-digit milliseconds out to the request timeout, so a saturated service is visible rather than lumped into +Inf.
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15},
		}, []string{"route", "method", "status"}),

		httpInFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "http_requests_in_flight",
			Help: "Requests currently being served. Rising with flat throughput indicates saturation.",
		}),

		httpPanics: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "http_panics_total",
			Help: "Handler panics recovered. Should always be zero; alert on any increase.",
		}),

		rateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_rate_limited_total",
			Help: "Requests rejected by the rate limiter, by scope.",
		}, []string{"scope"}),

		dbDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "db_query_duration_seconds",
			Help:    "Database query latency by operation.",
			Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10},
		}, []string{"operation", "outcome"}),

		dbPoolStats: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "db_pool_connections",
			Help: "Connection pool state. acquired approaching max is the leading indicator of DB saturation.",
		}, []string{"state"}),

		enrichDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "enrichment_duration_seconds",
			Help: "Enrichment provider call latency.",
			// Wider and slower buckets than HTTP: this is a third-party call,
			// and seconds are normal rather than pathological.
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"outcome", "provider"}),

		enrichTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "enrichment_jobs_total",
			Help: "Enrichment jobs processed by outcome.",
		}, []string{"outcome", "provider"}),

		enrichRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "enrichment_retries_total",
			Help: "Enrichment jobs rescheduled after a transient failure.",
		}),

		enrichRetired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "enrichment_jobs_retired_total",
			Help: "Jobs abandoned permanently or after exhausting retries. Alert on any sustained rate.",
		}),

		enrichReaped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "enrichment_leases_reaped_total",
			Help: "Jobs reclaimed from workers that died holding a lease.",
		}),

		enrichClaimErr: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "enrichment_claim_errors_total",
			Help: "Failures while claiming jobs, usually indicating database trouble.",
		}),

		queueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "enrichment_queue_depth",
			Help: "Jobs waiting or running. Monotonic growth means arrival rate exceeds drain rate.",
		}, []string{"status"}),
	}

	reg.MustRegister(
		m.httpRequests, m.httpDuration, m.httpInFlight, m.httpPanics, m.rateLimited,
		m.dbDuration, m.dbPoolStats,
		m.enrichDuration, m.enrichTotal, m.enrichRetries, m.enrichRetired,
		m.enrichReaped, m.enrichClaimErr, m.queueDepth,
	)

	// Go runtime and process collectors: goroutine count, heap, GC pause, file
	// descriptors. A goroutine count that climbs without bound is the clearest
	// signal of a leak, and it is free to collect.
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	return m
}

// Registry exposes the registry for the /metrics handler.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

func (m *Metrics) RecordHTTPRequest(route, method, status string, duration time.Duration) {
	m.httpRequests.WithLabelValues(route, method, status).Inc()
	m.httpDuration.WithLabelValues(route, method, status).Observe(duration.Seconds())
}

func (m *Metrics) IncInFlight() { m.httpInFlight.Inc() }
func (m *Metrics) DecInFlight() { m.httpInFlight.Dec() }
func (m *Metrics) RecordPanic() { m.httpPanics.Inc() }

func (m *Metrics) RecordRateLimited(scope string) {
	m.rateLimited.WithLabelValues(scope).Inc()
}

func (m *Metrics) RecordDBQuery(operation, outcome string, duration time.Duration) {
	m.dbDuration.WithLabelValues(operation, outcome).Observe(duration.Seconds())
}

func (m *Metrics) RecordEnrichmentResult(outcome, provider string, duration time.Duration) {
	m.enrichTotal.WithLabelValues(outcome, provider).Inc()
	m.enrichDuration.WithLabelValues(outcome, provider).Observe(duration.Seconds())
}

func (m *Metrics) RecordEnrichmentRetry()         { m.enrichRetries.Inc() }
func (m *Metrics) RecordEnrichmentRetired()       { m.enrichRetired.Inc() }
func (m *Metrics) RecordEnrichmentReaped(n int64) { m.enrichReaped.Add(float64(n)) }
func (m *Metrics) RecordEnrichmentClaimError()    { m.enrichClaimErr.Inc() }

func (m *Metrics) SetQueueDepth(status string, depth int64) {
	m.queueDepth.WithLabelValues(status).Set(float64(depth))
}

func (m *Metrics) SetPoolStats(acquired, idle, total, max int32) {
	m.dbPoolStats.WithLabelValues("acquired").Set(float64(acquired))
	m.dbPoolStats.WithLabelValues("idle").Set(float64(idle))
	m.dbPoolStats.WithLabelValues("total").Set(float64(total))
	m.dbPoolStats.WithLabelValues("max").Set(float64(max))
}

// StatsCollector periodically samples values that are polled rather than
// pushed: pool utilisation and queue depth.
type StatsCollector struct {
	metrics  *Metrics
	interval time.Duration
	sample   func(context.Context, *Metrics)
}

func NewStatsCollector(
	m *Metrics, interval time.Duration, sample func(context.Context, *Metrics),
) *StatsCollector {
	return &StatsCollector{metrics: m, interval: interval, sample: sample}
}

func (c *StatsCollector) Run(ctx context.Context) {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	// Sample once immediately so the metrics are populated before the first
	// tick, rather than reading as zero for the first interval after start.
	c.sample(ctx, c.metrics)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.sample(ctx, c.metrics)
		}
	}
}
