// Package config loads and validates all runtime configuration from the
// environment.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	// Server.
	HTTPPort          string
	AdminPort         string
	RequestTimeout    time.Duration
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
	MaxRequestBody    int64

	// Database.
	DatabaseURL        string
	DBMaxOpenConns     int32
	DBMinConns         int32
	DBConnMaxLifetime  time.Duration
	DBConnMaxIdleTime  time.Duration
	DBConnectTimeout   time.Duration
	DBStatementTimeout time.Duration
	RunMigrations      bool

	// Enrichment.
	EnrichmentWorkers       int
	EnrichmentEnabled       bool
	EnrichmentPollInterval  time.Duration
	EnrichmentBatchSize     int
	EnrichmentJobTimeout    time.Duration
	EnrichmentMaxAttempts   int
	EnrichmentLeaseDuration time.Duration
	EnrichmentBaseBackoff   time.Duration
	EnrichmentMaxBackoff    time.Duration
	EnrichmentFailureRate   float64

	// Rate limiting (per tenant, per instance).
	RateLimitEnabled bool
	RateLimitRPS     float64
	RateLimitBurst   int

	// Idempotency.
	IdempotencyTTL time.Duration

	// Observability.
	LogLevel  string
	LogFormat string
	Env       string
}

// Load reads configuration from the process environment, applies defaults, and
// validates the result. It returns an error describing every problem found.
func Load() (*Config, error) {
	var errs []string
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	cfg := &Config{}

	// --- Required -----------------------------------------------------------
	cfg.DatabaseURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if cfg.DatabaseURL == "" {
		add("DATABASE_URL is required")
	} else if err := validateDatabaseURL(cfg.DatabaseURL); err != nil {
		add("DATABASE_URL is invalid: %v", err)
	}

	// --- Server -------------------------------------------------------------
	cfg.HTTPPort = envString("HTTP_PORT", "8080")
	cfg.AdminPort = envString("ADMIN_PORT", "9090")
	if cfg.HTTPPort == cfg.AdminPort {
		// The admin port carries /metrics and must be bindable to an internal
		// interface only. Sharing a port with the public API defeats that.
		add("HTTP_PORT and ADMIN_PORT must differ (both are %q)", cfg.HTTPPort)
	}

	cfg.RequestTimeout = envDuration("REQUEST_TIMEOUT", 15*time.Second, &errs)
	cfg.ReadHeaderTimeout = envDuration("READ_HEADER_TIMEOUT", 5*time.Second, &errs)
	cfg.ReadTimeout = envDuration("READ_TIMEOUT", 15*time.Second, &errs)
	cfg.WriteTimeout = envDuration("WRITE_TIMEOUT", 20*time.Second, &errs)
	cfg.IdleTimeout = envDuration("IDLE_TIMEOUT", 60*time.Second, &errs)
	cfg.ShutdownTimeout = envDuration("SHUTDOWN_TIMEOUT", 20*time.Second, &errs)
	cfg.MaxRequestBody = int64(envInt("MAX_REQUEST_BODY_BYTES", 64*1024, &errs))

	// --- Database pool ------------------------------------------------------
	cfg.DBMaxOpenConns = int32(envInt("DB_MAX_OPEN_CONNECTIONS", 20, &errs))
	cfg.DBMinConns = int32(envInt("DB_MIN_CONNECTIONS", 2, &errs))
	cfg.DBConnMaxLifetime = envDuration("DB_CONN_MAX_LIFETIME", 30*time.Minute, &errs)
	cfg.DBConnMaxIdleTime = envDuration("DB_CONN_MAX_IDLE_TIME", 5*time.Minute, &errs)
	cfg.DBConnectTimeout = envDuration("DB_CONNECT_TIMEOUT", 5*time.Second, &errs)
	cfg.DBStatementTimeout = envDuration("DB_STATEMENT_TIMEOUT", 10*time.Second, &errs)
	cfg.RunMigrations = envBool("RUN_MIGRATIONS", true, &errs)

	// --- Enrichment ---------------------------------------------------------
	cfg.EnrichmentEnabled = envBool("ENRICHMENT_WORKER_ENABLED", true, &errs)
	cfg.EnrichmentWorkers = envInt("ENRICHMENT_WORKERS", 4, &errs)
	cfg.EnrichmentPollInterval = envDuration("ENRICHMENT_POLL_INTERVAL", 2*time.Second, &errs)
	cfg.EnrichmentBatchSize = envInt("ENRICHMENT_BATCH_SIZE", 10, &errs)
	cfg.EnrichmentJobTimeout = envDuration("ENRICHMENT_JOB_TIMEOUT", 15*time.Second, &errs)
	cfg.EnrichmentMaxAttempts = envInt("ENRICHMENT_MAX_ATTEMPTS", 5, &errs)
	cfg.EnrichmentLeaseDuration = envDuration("ENRICHMENT_LEASE_DURATION", 2*time.Minute, &errs)
	cfg.EnrichmentBaseBackoff = envDuration("ENRICHMENT_BASE_BACKOFF", 2*time.Second, &errs)
	cfg.EnrichmentMaxBackoff = envDuration("ENRICHMENT_MAX_BACKOFF", 10*time.Minute, &errs)
	cfg.EnrichmentFailureRate = envFloat("ENRICHMENT_SIMULATED_FAILURE_RATE", 0.15, &errs)

	// --- Rate limiting ------------------------------------------------------
	cfg.RateLimitEnabled = envBool("RATE_LIMIT_ENABLED", true, &errs)
	cfg.RateLimitRPS = envFloat("RATE_LIMIT_RPS", 50, &errs)
	cfg.RateLimitBurst = envInt("RATE_LIMIT_BURST", 100, &errs)

	// --- Idempotency --------------------------------------------------------
	cfg.IdempotencyTTL = envDuration("IDEMPOTENCY_TTL", 24*time.Hour, &errs)

	// --- Observability ------------------------------------------------------
	cfg.LogLevel = strings.ToLower(envString("LOG_LEVEL", "info"))
	cfg.LogFormat = strings.ToLower(envString("LOG_FORMAT", "json"))
	cfg.Env = envString("ENV", "development")

	// --- Cross-field validation --------------------------------------------

	if cfg.MaxRequestBody <= 0 {
		add("MAX_REQUEST_BODY_BYTES must be positive")
	}
	if cfg.DBMaxOpenConns < 1 {
		add("DB_MAX_OPEN_CONNECTIONS must be at least 1")
	}
	if cfg.DBMinConns < 0 {
		add("DB_MIN_CONNECTIONS must not be negative")
	}
	if cfg.DBMinConns > cfg.DBMaxOpenConns {
		add("DB_MIN_CONNECTIONS (%d) must not exceed DB_MAX_OPEN_CONNECTIONS (%d)",
			cfg.DBMinConns, cfg.DBMaxOpenConns)
	}

	// WriteTimeout must exceed RequestTimeout. Otherwise the HTTP server tears
	// the connection down before the handler can write its own 504, and the
	// client sees a bare connection reset instead of a diagnosable response.
	if cfg.WriteTimeout <= cfg.RequestTimeout {
		add("WRITE_TIMEOUT (%s) must be greater than REQUEST_TIMEOUT (%s) so that "+
			"timeout responses can still be written to the client",
			cfg.WriteTimeout, cfg.RequestTimeout)
	}

	// The DB statement timeout must be shorter than the request timeout, so a
	// slow query is killed by Postgres and surfaces as a clean error rather
	// than holding a pooled connection until the whole request expires.
	if cfg.DBStatementTimeout >= cfg.RequestTimeout {
		add("DB_STATEMENT_TIMEOUT (%s) must be less than REQUEST_TIMEOUT (%s) so that "+
			"a slow query fails before the request does",
			cfg.DBStatementTimeout, cfg.RequestTimeout)
	}

	if cfg.ReadHeaderTimeout <= 0 {
		// A zero ReadHeaderTimeout is an open invitation to Slowloris: a client
		// dribbling headers one byte at a time holds a connection indefinitely.
		add("READ_HEADER_TIMEOUT must be positive (protects against slow-header attacks)")
	}
	if cfg.EnrichmentEnabled {
		if cfg.EnrichmentWorkers < 1 {
			add("ENRICHMENT_WORKERS must be at least 1 when the worker is enabled")
		}
		if cfg.EnrichmentBatchSize < 1 {
			add("ENRICHMENT_BATCH_SIZE must be at least 1")
		}
		if cfg.EnrichmentMaxAttempts < 1 {
			add("ENRICHMENT_MAX_ATTEMPTS must be at least 1")
		}
		if cfg.EnrichmentBaseBackoff <= 0 {
			add("ENRICHMENT_BASE_BACKOFF must be positive")
		}
		if cfg.EnrichmentMaxBackoff < cfg.EnrichmentBaseBackoff {
			add("ENRICHMENT_MAX_BACKOFF (%s) must be at least ENRICHMENT_BASE_BACKOFF (%s)",
				cfg.EnrichmentMaxBackoff, cfg.EnrichmentBaseBackoff)
		}
		// Every worker holds a pooled connection while a job runs, so a worker count near the pool size starves HTTP requests of connections.
		if int32(cfg.EnrichmentWorkers) >= cfg.DBMaxOpenConns {
			add("ENRICHMENT_WORKERS (%d) must be less than DB_MAX_OPEN_CONNECTIONS (%d), "+
				"otherwise background jobs can starve HTTP requests of connections",
				cfg.EnrichmentWorkers, cfg.DBMaxOpenConns)
		}
	}
	if cfg.EnrichmentFailureRate < 0 || cfg.EnrichmentFailureRate > 1 {
		add("ENRICHMENT_SIMULATED_FAILURE_RATE must be between 0 and 1")
	}
	if cfg.RateLimitEnabled {
		if cfg.RateLimitRPS <= 0 {
			add("RATE_LIMIT_RPS must be positive when rate limiting is enabled")
		}
		if cfg.RateLimitBurst < 1 {
			add("RATE_LIMIT_BURST must be at least 1 when rate limiting is enabled")
		}
	}
	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		add("LOG_LEVEL must be one of debug, info, warn, error (got %q)", cfg.LogLevel)
	}
	switch cfg.LogFormat {
	case "json", "text":
	default:
		add("LOG_FORMAT must be one of json, text (got %q)", cfg.LogFormat)
	}

	if len(errs) > 0 {
		return nil, fmt.Errorf("invalid configuration:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return cfg, nil
}

// String renders the configuration for startup logging with the database
// password redacted.
func (c *Config) String() string {
	return fmt.Sprintf(
		"env=%s http_port=%s admin_port=%s database=%s db_max_conns=%d "+
			"request_timeout=%s enrichment_workers=%d rate_limit_rps=%.1f",
		c.Env, c.HTTPPort, c.AdminPort, RedactDatabaseURL(c.DatabaseURL),
		c.DBMaxOpenConns, c.RequestTimeout, c.EnrichmentWorkers, c.RateLimitRPS,
	)
}

// RedactDatabaseURL strips the password from a connection string so it is safe
// to log. Anything that cannot be parsed is reported as a fixed placeholder
// rather than echoed, because an unparseable string may still contain a secret.
func RedactDatabaseURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "[unparseable]"
	}
	if u.User != nil {
		if _, hasPassword := u.User.Password(); hasPassword {
			u.User = url.UserPassword(u.User.Username(), "xxxxx")
		}
	}
	return u.Redacted()
}

func validateDatabaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		// Do not wrap: the parse error may quote the URL, password included.
		return errors.New("not a valid URL")
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return fmt.Errorf("scheme must be postgres:// or postgresql:// (got %q)", u.Scheme)
	}
	if u.Host == "" {
		return errors.New("host is missing")
	}
	if strings.TrimPrefix(u.Path, "/") == "" {
		return errors.New("database name is missing")
	}
	return nil
}

// --- environment helpers ----------------------------------------------------

func envString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func envInt(key string, def int, errs *[]string) int {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s must be an integer (got %q)", key, raw))
		return def
	}
	return v
}

func envFloat(key string, def float64, errs *[]string) float64 {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s must be a number (got %q)", key, raw))
		return def
	}
	return v
}

func envBool(key string, def bool, errs *[]string) bool {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s must be a boolean (got %q)", key, raw))
		return def
	}
	return v
}

func envDuration(key string, def time.Duration, errs *[]string) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		*errs = append(*errs, fmt.Sprintf(
			"%s must be a duration such as 15s or 2m (got %q)", key, raw))
		return def
	}
	if v <= 0 {
		*errs = append(*errs, fmt.Sprintf("%s must be positive (got %q)", key, raw))
		return def
	}
	return v
}
