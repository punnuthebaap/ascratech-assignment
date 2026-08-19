-- 0002_enrichment_jobs.sql
--
-- Durable job queue for asynchronous contact enrichment, backed by PostgreSQL
-- and claimed with SELECT ... FOR UPDATE SKIP LOCKED.
--
-- Why not Redis/SQS/Kafka: at this scale a job table gives us everything the
-- requirements ask for (durability, retries, backoff, dedupe, observability,
-- horizontal worker scaling) with zero additional infrastructure to operate,
-- and it can be enqueued in the SAME transaction as the business write, which
-- an external broker cannot do without an outbox. See internal/enrichment for
-- the Queue interface that makes swapping this out a contained change.

CREATE TABLE enrichment_jobs (
    id           UUID        PRIMARY KEY,
    tenant_id    VARCHAR(64) NOT NULL,
    contact_id   UUID        NOT NULL REFERENCES contacts (id) ON DELETE CASCADE,
    status       TEXT        NOT NULL DEFAULT 'queued',
    attempts     INT         NOT NULL DEFAULT 0,
    max_attempts INT         NOT NULL DEFAULT 5,
    run_after    TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_at    TIMESTAMPTZ,
    locked_by    TEXT,
    last_error   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT enrichment_jobs_status_valid
        CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    CONSTRAINT enrichment_jobs_attempts_sane
        CHECK (attempts >= 0 AND max_attempts > 0 AND attempts <= max_attempts),
    -- A running job must always carry its lease, otherwise the reaper cannot
    -- tell a live worker from a crashed one.
    CONSTRAINT enrichment_jobs_running_has_lease
        CHECK (status <> 'running' OR (locked_at IS NOT NULL AND locked_by IS NOT NULL))
);

-- Duplicate-request safety, enforced by the database rather than by an
-- application-level check-then-act.
--
-- At most one IN-FLIGHT job may exist per contact. A second POST /enrich while
-- one is pending conflicts, the INSERT ... ON CONFLICT DO NOTHING returns no
-- row, and the API replays the existing job. The index is PARTIAL so that
-- finished jobs are excluded and a contact can legitimately be re-enriched
-- later.
CREATE UNIQUE INDEX enrichment_jobs_one_active_per_contact
    ON enrichment_jobs (contact_id)
    WHERE status IN ('queued', 'running');

-- Worker claim path. Partial index keeps it tiny: it holds only claimable
-- rows, so it does not grow with completed-job history.
CREATE INDEX enrichment_jobs_claim_idx
    ON enrichment_jobs (run_after, id)
    WHERE status = 'queued';

-- Lease reaper: finds running jobs whose worker died without releasing them.
CREATE INDEX enrichment_jobs_stuck_idx
    ON enrichment_jobs (locked_at)
    WHERE status = 'running';

-- Tenant-scoped job history lookup (always filtered by tenant_id first).
CREATE INDEX enrichment_jobs_tenant_contact_idx
    ON enrichment_jobs (tenant_id, contact_id, created_at DESC);

CREATE TRIGGER enrichment_jobs_set_updated_at
    BEFORE UPDATE ON enrichment_jobs
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
