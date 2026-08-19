package repository

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/thepunnu/contacts-api/internal/model"
)

// IdempotencyState is the lifecycle of a stored idempotency key.
type IdempotencyState string

const (
	IdempotencyInProgress IdempotencyState = "in_progress"
	IdempotencyCompleted  IdempotencyState = "completed"
)

// IdempotencyRecord is a stored request/response pair keyed by an
// Idempotency-Key header.
type IdempotencyRecord struct {
	State              IdempotencyState
	RequestFingerprint string
	ResponseStatus     int
	ResponseBody       []byte
}

// IdempotencyRepository stores the outcome of unsafe requests so that a retry
// can be answered with the original response instead of performing the work
// twice.
type IdempotencyRepository struct {
	db DB
}

func NewIdempotencyRepository(db DB) *IdempotencyRepository {
	return &IdempotencyRepository{db: db}
}

// Claim attempts to reserve a key for a new request.
func (r *IdempotencyRepository) Claim(
	ctx context.Context,
	tenant model.TenantID,
	endpoint, key, fingerprint string,
	ttl time.Duration,
) (existing *IdempotencyRecord, claimed bool, err error) {
	if tenant.IsZero() {
		return nil, false, errMissingTenant("idempotency.Claim")
	}

	const query = `
		INSERT INTO idempotency_keys
			(tenant_id, endpoint, idempotency_key, request_fingerprint, state, expires_at)
		VALUES ($1, $2, $3, $4, 'in_progress', now() + make_interval(secs => $5))
		ON CONFLICT (tenant_id, endpoint, idempotency_key) DO NOTHING`

	tag, err := r.db.Exec(ctx, query,
		tenant.String(), endpoint, key, fingerprint, ttl.Seconds())
	if err != nil {
		return nil, false, classify("idempotency.Claim", err)
	}
	if tag.RowsAffected() == 1 {
		return nil, true, nil
	}

	record, err := r.get(ctx, tenant, endpoint, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			// The existing key expired and was swept between our INSERT and
			// this SELECT. Treat as unclaimed; the caller retries the claim.
			return nil, false, ErrNotFound
		}
		return nil, false, err
	}
	return record, false, nil
}

func (r *IdempotencyRepository) get(
	ctx context.Context, tenant model.TenantID, endpoint, key string,
) (*IdempotencyRecord, error) {
	const query = `
		SELECT state, request_fingerprint,
		       coalesce(response_status, 0), coalesce(response_body, ''::bytea)
		FROM idempotency_keys
		WHERE tenant_id = $1 AND endpoint = $2 AND idempotency_key = $3
		  AND expires_at > now()`

	var (
		state       string
		fingerprint string
		status      int
		body        []byte
	)
	err := r.db.QueryRow(ctx, query, tenant.String(), endpoint, key).
		Scan(&state, &fingerprint, &status, &body)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, classify("idempotency.get", err)
	}
	return &IdempotencyRecord{
		State:              IdempotencyState(state),
		RequestFingerprint: fingerprint,
		ResponseStatus:     status,
		ResponseBody:       body,
	}, nil
}

// Complete stores the response for a claimed key so future retries replay it.
func (r *IdempotencyRepository) Complete(
	ctx context.Context,
	tenant model.TenantID,
	endpoint, key string,
	status int,
	body []byte,
) error {
	if tenant.IsZero() {
		return errMissingTenant("idempotency.Complete")
	}

	const query = `
		UPDATE idempotency_keys
		SET state = 'completed', response_status = $4, response_body = $5,
		    completed_at = now()
		WHERE tenant_id = $1 AND endpoint = $2 AND idempotency_key = $3
		  AND state = 'in_progress'`

	if _, err := r.db.Exec(ctx, query, tenant.String(), endpoint, key, status, body); err != nil {
		return classify("idempotency.Complete", err)
	}
	return nil
}

// Release deletes a claimed key whose request did not complete successfully.
func (r *IdempotencyRepository) Release(
	ctx context.Context, tenant model.TenantID, endpoint, key string,
) error {
	if tenant.IsZero() {
		return errMissingTenant("idempotency.Release")
	}

	const query = `
		DELETE FROM idempotency_keys
		WHERE tenant_id = $1 AND endpoint = $2 AND idempotency_key = $3
		  AND state = 'in_progress'`

	if _, err := r.db.Exec(ctx, query, tenant.String(), endpoint, key); err != nil {
		return classify("idempotency.Release", err)
	}
	return nil
}

// DeleteExpired removes keys past their TTL.
func (r *IdempotencyRepository) DeleteExpired(ctx context.Context, batch int) (int64, error) {
	const query = `
		DELETE FROM idempotency_keys
		WHERE (tenant_id, endpoint, idempotency_key) IN (
			SELECT tenant_id, endpoint, idempotency_key
			FROM idempotency_keys
			WHERE expires_at < now()
			LIMIT $1
		)`

	tag, err := r.db.Exec(ctx, query, batch)
	if err != nil {
		return 0, classify("idempotency.DeleteExpired", err)
	}
	return tag.RowsAffected(), nil
}
