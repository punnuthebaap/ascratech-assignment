// Command api runs the contacts HTTP service and, optionally, the enrichment
// worker pool.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/thepunnu/contacts-api/internal/config"
	"github.com/thepunnu/contacts-api/internal/database"
	"github.com/thepunnu/contacts-api/internal/enrichment"
	"github.com/thepunnu/contacts-api/internal/handler"
	"github.com/thepunnu/contacts-api/internal/observability"
	"github.com/thepunnu/contacts-api/internal/repository"
	"github.com/thepunnu/contacts-api/internal/service"
	"github.com/thepunnu/contacts-api/migrations"
)

// version is stamped at build time with -ldflags "-X main.version=...". It is
// reported by the health endpoints so an operator can confirm what is actually
// running, which is the first question in most incidents.
var version = "dev"

func main() {
	// main does nothing but call run and translate its error into an exit code.
	// Keeping the body in run means every `defer` -- pool close, worker
	// shutdown -- actually executes, which os.Exit inside main would skip.
	if err := run(); err != nil {
		// stderr, not the structured logger: this path includes failures that
		// happen before the logger exists.
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		// Configuration errors are reported before anything else starts, so a
		// misconfigured deployment fails immediately and visibly rather than
		// misbehaving under load hours later.
		return err
	}

	logger := observability.NewLogger(cfg.LogLevel, cfg.LogFormat, cfg.Env)
	slog.SetDefault(logger)

	logger.Info("starting contacts-api",
		slog.String("version", version),
		slog.String("config", cfg.String())) // Credentials are redacted by String.

	metrics := observability.NewMetrics()

	// rootCtx is cancelled on SIGINT/SIGTERM. Every long-lived goroutine
	// derives from it, so one signal begins an orderly shutdown everywhere at
	// once.
	rootCtx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	// --- Database -----------------------------------------------------------
	startupCtx, cancelStartup := context.WithTimeout(rootCtx, 30*time.Second)
	defer cancelStartup()

	pool, err := database.NewPool(startupCtx, cfg, metrics)
	if err != nil {
		return fmt.Errorf("connect to database: %w", err)
	}
	defer pool.Close()

	logger.Info("connected to database",
		slog.String("database", config.RedactDatabaseURL(cfg.DatabaseURL)))

	if cfg.RunMigrations {
		// Migrations run at startup, serialised across instances by a Postgres advisory lock.
		if err := database.Migrate(startupCtx, pool.Pool, migrations.FS, logger); err != nil {
			return fmt.Errorf("run migrations: %w", err)
		}
	} else {
		logger.Warn("migrations are disabled; assuming the schema is already current")
	}

	// --- Wiring -------------------------------------------------------------
	contactRepo := repository.NewContactRepository(pool)
	jobRepo := repository.NewEnrichmentJobRepository(pool)
	idempotencyRepo := repository.NewIdempotencyRepository(pool)

	enrichmentService := enrichment.NewService(jobRepo, cfg.EnrichmentMaxAttempts)
	contactService := service.NewContactService(contactRepo, enrichmentService, logger)

	contactHandler := handler.NewContactHandler(
		contactService, idempotencyRepo, cfg.IdempotencyTTL, logger)
	healthHandler := handler.NewHealthHandler(pool, version, logger)

	router := handler.NewRouter(handler.RouterDeps{
		Contacts: contactHandler,
		Health:   healthHandler,
		Config:   cfg,
		Logger:   logger,
		Metrics:  metrics,
	})

	// --- Background workers -------------------------------------------------
	var workerPool *enrichment.Pool
	if cfg.EnrichmentEnabled {
		provider := enrichment.NewSimulatedProvider(cfg.EnrichmentFailureRate)
		workerPool = enrichment.NewPool(
			jobRepo, contactRepo, provider,
			enrichment.PoolConfig{
				Workers:       cfg.EnrichmentWorkers,
				BatchSize:     cfg.EnrichmentBatchSize,
				PollInterval:  cfg.EnrichmentPollInterval,
				JobTimeout:    cfg.EnrichmentJobTimeout,
				LeaseDuration: cfg.EnrichmentLeaseDuration,
				BaseBackoff:   cfg.EnrichmentBaseBackoff,
				MaxBackoff:    cfg.EnrichmentMaxBackoff,
			},
			logger, metrics,
		)
		workerPool.Start(rootCtx)
	} else {
		logger.Info("enrichment workers are disabled on this instance")
	}

	// Background sampler for metrics that must be polled rather than pushed.
	var samplerWG sync.WaitGroup
	samplerWG.Add(1)
	go func() {
		defer samplerWG.Done()
		observability.NewStatsCollector(metrics, 15*time.Second,
			func(ctx context.Context, m *observability.Metrics) {
				stats := pool.Stats()
				m.SetPoolStats(stats.AcquiredConns, stats.IdleConns,
					stats.TotalConns, stats.MaxConns)

				depthCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				depths, err := jobRepo.QueueDepth(depthCtx)
				if err != nil {
					// Never fatal: losing a metric sample must not affect
					// serving traffic.
					if ctx.Err() == nil {
						logger.Debug("failed to sample queue depth", slog.Any("error", err))
					}
					return
				}
				// Statuses are set explicitly, including to zero, so a drained
				// queue reports 0 rather than leaving a stale non-zero gauge.
				m.SetQueueDepth("queued", depths["queued"])
				m.SetQueueDepth("running", depths["running"])
			}).Run(rootCtx)
	}()

	// --- HTTP servers -------------------------------------------------------
	apiServer := &http.Server{
		Addr:              ":" + cfg.HTTPPort,
		Handler:           router,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		// Bounds header size independently of the body limit. Without it, a
		// client can send megabytes of headers before any body limit applies.
		MaxHeaderBytes: 1 << 20, // 1 MiB
		ErrorLog:       slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		BaseContext:    func(_ net.Listener) context.Context { return rootCtx },
	}

	adminServer := &http.Server{
		Addr:              ":" + cfg.AdminPort,
		Handler:           handler.NewAdminRouter(healthHandler, metrics, logger),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second, // Scrapes may be slower than API calls.
		IdleTimeout:       cfg.IdleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	serverErrors := make(chan error, 2)

	go func() {
		logger.Info("http server listening", slog.String("addr", apiServer.Addr))
		if err := apiServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- fmt.Errorf("api server: %w", err)
		}
	}()

	go func() {
		logger.Info("admin server listening", slog.String("addr", adminServer.Addr))
		if err := adminServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- fmt.Errorf("admin server: %w", err)
		}
	}()

	// --- Wait for shutdown --------------------------------------------------
	select {
	case err := <-serverErrors:
		// A listener failed (a port already in use, for example). Nothing can
		// be served, so shut down rather than idling in a broken state.
		return err
	case <-rootCtx.Done():
		logger.Info("shutdown signal received, draining")
	}

	// GRACEFUL SHUTDOWN, in a deliberate order.
	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.WithoutCancel(rootCtx), cfg.ShutdownTimeout)
	defer cancelShutdown()

	var shutdownErr error

	if err := apiServer.Shutdown(shutdownCtx); err != nil {
		// The budget expired with requests still running. Report it rather than
		// hiding it: a shutdown that regularly times out means the budget is
		// too short or a handler is not honouring cancellation.
		logger.Error("api server did not shut down cleanly", slog.Any("error", err))
		shutdownErr = err
		_ = apiServer.Close()
	}

	if err := adminServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("admin server did not shut down cleanly", slog.Any("error", err))
		_ = adminServer.Close()
	}

	if workerPool != nil {
		logger.Info("waiting for in-flight enrichment jobs to finish")
		done := make(chan struct{})
		go func() {
			workerPool.Wait()
			close(done)
		}()

		select {
		case <-done:
			logger.Info("enrichment workers stopped cleanly")
		case <-shutdownCtx.Done():
			// Jobs still running stay leased; another instance reaps them once the lease expires, so work is delayed, never lost.
			logger.Warn("enrichment workers did not stop within the shutdown budget; " +
				"in-flight jobs will be reclaimed by lease expiry")
		}
	}

	samplerWG.Wait()

	logger.Info("shutdown complete")
	return shutdownErr
}
