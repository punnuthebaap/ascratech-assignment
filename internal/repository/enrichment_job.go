package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/model"
)

const jobColumns = `
	id, tenant_id, contact_id, status, attempts, max_attempts,
	run_after, locked_at, locked_by, last_error, created_at, updated_at`

// jobColumnsQualified is the same list aliased to the table.
const jobColumnsQualified = `
	j.id, j.tenant_id, j.contact_id, j.status, j.attempts, j.max_attempts,
	j.run_after, j.locked_at, j.locked_by, j.last_error, j.created_at, j.updated_at`

// EnrichmentJobRepository is the durable queue's data access layer.
type EnrichmentJobRepository struct {
	db DB
}

func NewEnrichmentJobRepository(db DB) *EnrichmentJobRepository {
	return &EnrichmentJobRepository{db: db}
}

// Enqueue creates an enrichment job for a contact, or returns the job that is
// already in flight for it.
func (r *EnrichmentJobRepository) Enqueue(
	ctx context.Context,
	tenant model.TenantID,
	contactID uuid.UUID,
	maxAttempts int,
) (job *model.EnrichmentJob, created bool, err error) {
	if tenant.IsZero() {
		return nil, false, errMissingTenantJob("Enqueue")
	}

	id, err := uuid.NewV7()
	if err != nil {
		return nil, false, apierror.Internal(fmt.Errorf("generate job id: %w", err))
	}

	// The conflict target names the partial index explicitly; a bare ON CONFLICT DO NOTHING would swallow a violation of any other constraint.
	const insertQuery = `
		INSERT INTO enrichment_jobs (id, tenant_id, contact_id, status, max_attempts)
		VALUES ($1, $2, $3, 'queued', $4)
		ON CONFLICT (contact_id) WHERE status IN ('queued', 'running') DO NOTHING
		RETURNING ` + jobColumns

	rows, err := r.db.Query(ctx, insertQuery, id, tenant.String(), contactID, maxAttempts)
	if err != nil {
		return nil, false, classify("enrichment_jobs.Enqueue", err)
	}

	if rows.Next() {
		newJob, scanErr := scanJobRow(rows)
		rows.Close()
		if scanErr != nil {
			return nil, false, classify("enrichment_jobs.Enqueue.scan", scanErr)
		}
		if err := rows.Err(); err != nil {
			return nil, false, classify("enrichment_jobs.Enqueue", err)
		}
		return newJob, true, nil
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, false, classify("enrichment_jobs.Enqueue", err)
	}
	rows.Close()

	// Lost the race (or a job was already pending). Return the existing one so
	// the caller can reply with the in-flight job rather than an error.
	existing, err := r.findActiveForContact(ctx, tenant, contactID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			// Extremely narrow window: the conflicting job reached a terminal
			// state between our INSERT and this SELECT. Reporting it as
			// transient invites a client retry, which will then succeed.
			return nil, false, apierror.ServiceUnavailable(
				fmt.Errorf("enrichment job conflicted then completed; retry"))
		}
		return nil, false, err
	}
	return existing, false, nil
}

// findActiveForContact returns the in-flight job for a contact, if any.
func (r *EnrichmentJobRepository) findActiveForContact(
	ctx context.Context,
	tenant model.TenantID,
	contactID uuid.UUID,
) (*model.EnrichmentJob, error) {
	const query = `
		SELECT ` + jobColumns + `
		FROM enrichment_jobs
		WHERE tenant_id = $1 AND contact_id = $2 AND status IN ('queued', 'running')
		ORDER BY created_at DESC
		LIMIT 1`

	rows, err := r.db.Query(ctx, query, tenant.String(), contactID)
	if err != nil {
		return nil, classify("enrichment_jobs.findActive", err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, classify("enrichment_jobs.findActive", err)
		}
		return nil, ErrNotFound
	}
	return scanJobRow(rows)
}

// GetByID fetches a job, scoped to its tenant. Used by the job status endpoint,
// so the tenant predicate is a security boundary, not bookkeeping.
func (r *EnrichmentJobRepository) GetByID(
	ctx context.Context,
	tenant model.TenantID,
	id uuid.UUID,
) (*model.EnrichmentJob, error) {
	if tenant.IsZero() {
		return nil, errMissingTenantJob("GetByID")
	}

	const query = `
		SELECT ` + jobColumns + `
		FROM enrichment_jobs
		WHERE id = $1 AND tenant_id = $2`

	rows, err := r.db.Query(ctx, query, id, tenant.String())
	if err != nil {
		return nil, classify("enrichment_jobs.GetByID", err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, classify("enrichment_jobs.GetByID", err)
		}
		return nil, ErrNotFound
	}
	return scanJobRow(rows)
}

// Claim atomically leases up to `batch` runnable jobs to one worker.
// This is the heart of the queue, and the reason a job table is sufficient here
// instead of a broker.
func (r *EnrichmentJobRepository) Claim(
	ctx context.Context,
	workerID string,
	batch int,
	leaseDuration time.Duration,
) ([]model.EnrichmentJob, error) {
	// The CTE picks claimable rows using the partial index on
	// (run_after, id) WHERE status = 'queued', so the scan touches only
	// runnable work and never the completed-job history.
	const query = `
		WITH claimable AS (
			SELECT id
			FROM enrichment_jobs
			WHERE status = 'queued' AND run_after <= now()
			ORDER BY run_after, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE enrichment_jobs j
		SET status    = 'running',
		    attempts  = j.attempts + 1,
		    locked_at = now(),
		    locked_by = $2,
		    run_after = now() + make_interval(secs => $3)
		FROM claimable c
		WHERE j.id = c.id
		RETURNING ` + jobColumnsQualified

	// The lease is bound as seconds and converted by make_interval, since the driver does not guarantee a time.Duration maps to a PostgreSQL interval.
	rows, err := r.db.Query(ctx, query, batch, workerID, leaseDuration.Seconds())
	if err != nil {
		return nil, classify("enrichment_jobs.Claim", err)
	}
	defer rows.Close()

	jobs := make([]model.EnrichmentJob, 0, batch)
	for rows.Next() {
		job, err := scanJobRow(rows)
		if err != nil {
			return nil, classify("enrichment_jobs.Claim.scan", err)
		}
		jobs = append(jobs, *job)
	}
	if err := rows.Err(); err != nil {
		return nil, classify("enrichment_jobs.Claim.iterate", err)
	}
	return jobs, nil
}

// MarkSucceeded moves a job to its terminal success state and clears the lease.
func (r *EnrichmentJobRepository) MarkSucceeded(
	ctx context.Context, id uuid.UUID, workerID string,
) error {
	const query = `
		UPDATE enrichment_jobs
		SET status = 'succeeded', locked_at = NULL, locked_by = NULL, last_error = NULL
		WHERE id = $1 AND status = 'running' AND locked_by = $2`

	tag, err := r.db.Exec(ctx, query, id, workerID)
	if err != nil {
		return classify("enrichment_jobs.MarkSucceeded", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Reschedule returns a job to the queue after a retryable failure, or retires
// it to `failed` once its attempt budget is exhausted.
func (r *EnrichmentJobRepository) Reschedule(
	ctx context.Context,
	id uuid.UUID,
	workerID string,
	runAfter time.Time,
	cause string,
) (retired bool, err error) {
	const query = `
		UPDATE enrichment_jobs
		SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
		    run_after  = $3,
		    last_error = $4,
		    locked_at  = NULL,
		    locked_by  = NULL
		WHERE id = $1 AND status = 'running' AND locked_by = $2
		RETURNING status = 'failed'`

	var wasRetired bool
	err = r.db.QueryRow(ctx, query, id, workerID, runAfter, truncateError(cause)).
		Scan(&wasRetired)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, ErrNotFound
		}
		return false, classify("enrichment_jobs.Reschedule", err)
	}
	return wasRetired, nil
}

// Fail retires a job immediately, bypassing the retry budget.
func (r *EnrichmentJobRepository) Fail(
	ctx context.Context, id uuid.UUID, workerID string, cause string,
) error {
	const query = `
		UPDATE enrichment_jobs
		SET status = 'failed', locked_at = NULL, locked_by = NULL, last_error = $3
		WHERE id = $1 AND status = 'running' AND locked_by = $2`

	tag, err := r.db.Exec(ctx, query, id, workerID, truncateError(cause))
	if err != nil {
		return classify("enrichment_jobs.Fail", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ReapExpiredLeases returns jobs abandoned by dead workers to the queue.
func (r *EnrichmentJobRepository) ReapExpiredLeases(
	ctx context.Context, leaseDuration time.Duration,
) (int64, error) {
	const query = `
		UPDATE enrichment_jobs
		SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
		    locked_at  = NULL,
		    locked_by  = NULL,
		    run_after  = now(),
		    last_error = 'worker lease expired; job was reclaimed'
		WHERE status = 'running' AND locked_at < now() - make_interval(secs => $1)`

	tag, err := r.db.Exec(ctx, query, leaseDuration.Seconds())
	if err != nil {
		return 0, classify("enrichment_jobs.ReapExpiredLeases", err)
	}
	return tag.RowsAffected(), nil
}

// QueueDepth reports how many jobs are waiting, per status.
func (r *EnrichmentJobRepository) QueueDepth(ctx context.Context) (map[model.JobStatus]int64, error) {
	const query = `
		SELECT status, count(*)
		FROM enrichment_jobs
		WHERE status IN ('queued', 'running')
		GROUP BY status`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, classify("enrichment_jobs.QueueDepth", err)
	}
	defer rows.Close()

	depths := make(map[model.JobStatus]int64, 2)
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, classify("enrichment_jobs.QueueDepth.scan", err)
		}
		depths[model.JobStatus(status)] = count
	}
	if err := rows.Err(); err != nil {
		return nil, classify("enrichment_jobs.QueueDepth.iterate", err)
	}
	return depths, nil
}

func scanJobRow(rows pgx.Rows) (*model.EnrichmentJob, error) {
	var (
		j         model.EnrichmentJob
		tenantRaw string
		status    string
	)
	if err := rows.Scan(
		&j.ID, &tenantRaw, &j.ContactID, &status, &j.Attempts, &j.MaxAttempts,
		&j.RunAfter, &j.LockedAt, &j.LockedBy, &j.LastError, &j.CreatedAt, &j.UpdatedAt,
	); err != nil {
		return nil, err
	}
	tenant, err := model.ParseTenantID(tenantRaw)
	if err != nil {
		return nil, fmt.Errorf("stored tenant_id is invalid: %w", err)
	}
	j.TenantID = tenant
	j.Status = model.JobStatus(status)
	return &j, nil
}

// maxStoredErrorLen bounds what we persist in last_error. A provider that
// returns a multi-megabyte HTML error page would otherwise bloat the table one
// failed job at a time.
const maxStoredErrorLen = 1000

func truncateError(s string) string {
	if len(s) <= maxStoredErrorLen {
		return s
	}
	return s[:maxStoredErrorLen] + "... (truncated)"
}

func errMissingTenantJob(op string) error {
	return apierror.Internal(fmt.Errorf(
		"enrichment_jobs.%s: refusing to query without a tenant -- this is a programming error", op))
}
