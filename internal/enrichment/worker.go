package enrichment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/model"
	"github.com/thepunnu/contacts-api/internal/observability"
	"github.com/thepunnu/contacts-api/internal/repository"
)

// ContactWriter is the narrow slice of contact persistence a worker needs.
// Declared here, in the consumer, and limited to the one method used.
type ContactWriter interface {
	GetByID(ctx context.Context, tenant model.TenantID, id uuid.UUID) (*model.Contact, error)
	SaveEnrichment(ctx context.Context, tenant model.TenantID, contactID uuid.UUID, result json.RawMessage, at time.Time) error
}

// PoolConfig configures the worker pool.
type PoolConfig struct {
	Workers       int
	BatchSize     int
	PollInterval  time.Duration
	JobTimeout    time.Duration
	LeaseDuration time.Duration
	BaseBackoff   time.Duration
	MaxBackoff    time.Duration
}

// Pool runs enrichment jobs off the queue.
type Pool struct {
	queue    Queue
	contacts ContactWriter
	provider Provider
	cfg      PoolConfig
	logger   *slog.Logger
	metrics  *observability.Metrics

	// instanceID identifies this process in the locked_by column, so an
	// operator looking at a stuck job can tell which pod was holding it.
	instanceID string

	wg sync.WaitGroup
}

func NewPool(
	queue Queue,
	contacts ContactWriter,
	provider Provider,
	cfg PoolConfig,
	logger *slog.Logger,
	metrics *observability.Metrics,
) *Pool {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown-host"
	}
	return &Pool{
		queue:      queue,
		contacts:   contacts,
		provider:   provider,
		cfg:        cfg,
		logger:     logger,
		metrics:    metrics,
		instanceID: fmt.Sprintf("%s-%s", hostname, uuid.NewString()[:8]),
	}
}

// Start launches the workers and the reaper. It returns immediately; the
// goroutines run until ctx is cancelled.
func (p *Pool) Start(ctx context.Context) {
	p.logger.Info("starting enrichment worker pool",
		slog.Int("workers", p.cfg.Workers),
		slog.String("instance_id", p.instanceID),
		slog.String("provider", p.provider.Name()))

	for i := 0; i < p.cfg.Workers; i++ {
		workerID := fmt.Sprintf("%s/w%d", p.instanceID, i)
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.runWorker(ctx, workerID)
		}()
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.runReaper(ctx)
	}()
}

// Wait blocks until every worker goroutine has returned.
func (p *Pool) Wait() { p.wg.Wait() }

// runWorker is one worker's claim-and-process loop.
func (p *Pool) runWorker(ctx context.Context, workerID string) {
	logger := p.logger.With(slog.String("worker_id", workerID))
	logger.Debug("enrichment worker started")

	// Ticker rather than a sleep at the bottom of the loop: a ticker's period
	// is measured between wakeups regardless of how long processing took, so a
	// slow batch does not compound into an ever-lengthening poll interval.
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		// Drain greedily: sleeping between full batches would cap throughput at BatchSize/PollInterval no matter how deep the backlog is.
		for {
			claimed, err := p.processBatch(ctx, workerID, logger)
			if err != nil || claimed < p.cfg.BatchSize {
				break
			}
			// Yield to cancellation between batches so shutdown is not delayed
			// by a deep queue.
			if ctx.Err() != nil {
				break
			}
		}

		select {
		case <-ctx.Done():
			logger.Debug("enrichment worker stopping")
			return
		case <-ticker.C:
		}
	}
}

// processBatch claims and runs one batch, returning how many jobs were claimed.
func (p *Pool) processBatch(
	ctx context.Context, workerID string, logger *slog.Logger,
) (int, error) {
	// The claim gets its own short timeout, independent of job execution. A
	// claim that hangs because the database is struggling must not consume the
	// budget intended for the actual work.
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	jobs, err := p.queue.Claim(claimCtx, workerID, p.cfg.BatchSize, p.cfg.LeaseDuration)
	cancel()

	if err != nil {
		// Do not log a cancellation during shutdown as an error; it is expected.
		if ctx.Err() == nil {
			logger.Error("failed to claim enrichment jobs", slog.Any("error", err))
			p.metrics.RecordEnrichmentClaimError()
		}
		return 0, err
	}

	for i := range jobs {
		if ctx.Err() != nil {
			// Shutting down. Claimed jobs stay running until their lease expires and the reaper requeues them, which is why delivery is at-least-once.
			return i, ctx.Err()
		}
		p.processJob(ctx, workerID, jobs[i], logger)
	}
	return len(jobs), nil
}

// processJob runs a single enrichment job to a terminal or retryable outcome.
// Every exit path from this function records an outcome against the job row.
func (p *Pool) processJob(
	parentCtx context.Context, workerID string, job model.EnrichmentJob, logger *slog.Logger,
) {
	start := time.Now()
	logger = logger.With(
		slog.String("job_id", job.ID.String()),
		slog.String("contact_id", job.ContactID.String()),
		slog.String("tenant_id", job.TenantID.String()),
		slog.Int("attempt", job.Attempts),
	)

	// A per-job deadline, independent of the pool lifetime context: without it one unresponsive provider call pins a worker forever and stalls the pool.
	ctx, cancel := context.WithTimeout(parentCtx, p.cfg.JobTimeout)
	defer cancel()

	// Read the contact scoped to the job own tenant, so background work obeys exactly the same isolation rule as the HTTP path.
	contact, err := p.contacts.GetByID(ctx, job.TenantID, job.ContactID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			// The contact was deleted after the job was queued. No retry can
			// succeed, so retire the job immediately rather than burning the
			// whole attempt budget on it.
			p.retire(parentCtx, workerID, job, "contact no longer exists", logger)
			return
		}
		p.retry(parentCtx, workerID, job, fmt.Errorf("load contact: %w", err), logger)
		return
	}

	result, err := p.provider.Enrich(ctx, *contact)
	duration := time.Since(start)

	if err != nil {
		p.metrics.RecordEnrichmentResult("failure", p.provider.Name(), duration)
		if IsPermanent(err) {
			p.retire(parentCtx, workerID, job, err.Error(), logger)
			return
		}
		p.retry(parentCtx, workerID, job, err, logger)
		return
	}

	payload, err := json.Marshal(result)
	if err != nil {
		// Our own bug, not the provider's. Retrying will produce the same
		// failure, so retire and let the error surface in the logs.
		p.retire(parentCtx, workerID, job,
			fmt.Sprintf("cannot serialise enrichment result: %v", err), logger)
		return
	}

	// The write uses parentCtx, not the nearly expired job context: discarding a successful result would waste the provider quota just spent.
	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(parentCtx), 5*time.Second)
	defer writeCancel()

	if err := p.contacts.SaveEnrichment(
		writeCtx, job.TenantID, job.ContactID, payload, result.RetrievedAt,
	); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			p.retire(parentCtx, workerID, job, "contact no longer exists", logger)
			return
		}
		p.retry(parentCtx, workerID, job, fmt.Errorf("save enrichment: %w", err), logger)
		return
	}

	if err := p.queue.MarkSucceeded(writeCtx, job.ID, workerID); err != nil {
		// The contact was enriched but the job still reads running; the reaper will requeue it and the work repeats harmlessly, since the write is idempotent.
		logger.Warn("enrichment succeeded but job status could not be recorded",
			slog.Any("error", err))
		return
	}

	p.metrics.RecordEnrichmentResult("success", p.provider.Name(), duration)
	logger.Info("enrichment completed",
		slog.Duration("duration", duration),
		slog.String("provider", p.provider.Name()))
}

// retry returns a job to the queue with exponential backoff, or lets the
// repository retire it when the attempt budget is spent.
func (p *Pool) retry(
	ctx context.Context, workerID string, job model.EnrichmentJob, cause error, logger *slog.Logger,
) {
	backoff := p.backoffFor(job.Attempts)
	runAfter := time.Now().Add(backoff)

	// A detached context: this bookkeeping write must land even when the job
	// failed BECAUSE the context expired. Reusing the dead context would fail
	// the update too, and the job would sit `running` until reaped.
	updateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	retired, err := p.queue.Reschedule(updateCtx, job.ID, workerID, runAfter, cause.Error())
	if err != nil {
		logger.Error("failed to reschedule enrichment job",
			slog.Any("error", err), slog.Any("original_error", cause))
		return
	}

	if retired {
		p.metrics.RecordEnrichmentRetired()
		// Loud, because a retired job is work that will never be done unless a
		// human intervenes. This is the line an alert should fire on.
		logger.Error("enrichment job exhausted its retry budget and was retired",
			slog.Any("error", cause),
			slog.Int("attempts", job.Attempts),
			slog.Int("max_attempts", job.MaxAttempts))
		return
	}

	p.metrics.RecordEnrichmentRetry()
	logger.Warn("enrichment job failed and will be retried",
		slog.Any("error", cause),
		slog.Duration("backoff", backoff),
		slog.Time("run_after", runAfter))
}

// retire fails a job permanently, without consuming further attempts.
func (p *Pool) retire(
	ctx context.Context, workerID string, job model.EnrichmentJob, reason string, logger *slog.Logger,
) {
	updateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if err := p.queue.Fail(updateCtx, job.ID, workerID, reason); err != nil {
		logger.Error("failed to record permanent enrichment failure",
			slog.Any("error", err), slog.String("reason", reason))
		return
	}
	p.metrics.RecordEnrichmentRetired()
	logger.Warn("enrichment job failed permanently",
		slog.String("reason", reason))
}

// backoffFor computes the retry delay: exponential growth, capped, with jitter.
func (p *Pool) backoffFor(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	backoff := p.cfg.BaseBackoff
	for i := 1; i < attempt; i++ {
		backoff *= 2
		if backoff >= p.cfg.MaxBackoff {
			backoff = p.cfg.MaxBackoff
			break
		}
	}

	// Full jitter: choose uniformly from [backoff/2, backoff]. This keeps a
	// meaningful minimum delay while removing any synchronised edge.
	half := backoff / 2
	return half + time.Duration(randInt64(int64(half)+1))
}

// runReaper periodically returns jobs abandoned by dead workers to the queue.
func (p *Pool) runReaper(ctx context.Context) {
	// Reap on a fraction of the lease duration so an expired lease is noticed
	// promptly rather than after a full lease period of additional delay.
	interval := p.cfg.LeaseDuration / 2
	if interval < 10*time.Second {
		interval = 10 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reapCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			reaped, err := p.queue.ReapExpiredLeases(reapCtx, p.cfg.LeaseDuration)
			cancel()

			if err != nil {
				if ctx.Err() == nil {
					p.logger.Error("failed to reap expired enrichment leases",
						slog.Any("error", err))
				}
				continue
			}
			if reaped > 0 {
				// Always worth surfacing: a non-zero reap means a worker died
				// holding work, which is a real operational event.
				p.logger.Warn("reclaimed enrichment jobs from expired leases",
					slog.Int64("count", reaped))
				p.metrics.RecordEnrichmentReaped(reaped)
			}
		}
	}
}
