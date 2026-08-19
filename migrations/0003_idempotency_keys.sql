-- 0003_idempotency_keys.sql
--
-- Support for the Idempotency-Key request header on unsafe endpoints.
--
-- Problem being solved: a client POSTs /contacts, the server commits, the
-- response is lost to a network fault, the client retries. Without this table
-- the retry is indistinguishable from a genuine second create. The unique
-- (tenant_id, email) constraint already prevents a duplicate ROW, but the
-- client would receive 409 for what was actually its own successful request --
-- misleading, and useless for endpoints without a natural uniqueness key.
--
-- The key is scoped by tenant so one tenant can never probe, collide with, or
-- replay another tenant's stored responses.

CREATE TABLE idempotency_keys (
    tenant_id           VARCHAR(64) NOT NULL,
    idempotency_key     TEXT        NOT NULL,
    endpoint            TEXT        NOT NULL,
    -- SHA-256 of the canonical request body. Guards against a client reusing
    -- one key for two genuinely different requests, which must be rejected
    -- rather than silently answered with the wrong stored response.
    request_fingerprint TEXT        NOT NULL,
    state               TEXT        NOT NULL,
    response_status     INT,
    response_body       BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at        TIMESTAMPTZ,
    expires_at          TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (tenant_id, endpoint, idempotency_key),

    CONSTRAINT idempotency_keys_state_valid
        CHECK (state IN ('in_progress', 'completed')),
    CONSTRAINT idempotency_keys_completed_has_response
        CHECK (state <> 'completed' OR (response_status IS NOT NULL AND response_body IS NOT NULL)),
    CONSTRAINT idempotency_keys_key_len
        CHECK (length(idempotency_key) BETWEEN 8 AND 255)
);

-- Retention sweep. Keys are not kept forever: they are a short-lived retry
-- window, not an audit log.
CREATE INDEX idempotency_keys_expires_at_idx
    ON idempotency_keys (expires_at);
