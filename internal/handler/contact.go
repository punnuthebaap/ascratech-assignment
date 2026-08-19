package handler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/middleware"
	"github.com/thepunnu/contacts-api/internal/model"
	"github.com/thepunnu/contacts-api/internal/repository"
	"github.com/thepunnu/contacts-api/internal/service"
)

// ContactHandler serves the contact endpoints.
type ContactHandler struct {
	contacts    *service.ContactService
	idempotency IdempotencyStore
	logger      *slog.Logger
	idemTTL     time.Duration
}

// IdempotencyStore is the replay cache for unsafe requests.
type IdempotencyStore interface {
	Claim(ctx context.Context, tenant model.TenantID, endpoint, key, fingerprint string, ttl time.Duration) (*repository.IdempotencyRecord, bool, error)
	Complete(ctx context.Context, tenant model.TenantID, endpoint, key string, status int, body []byte) error
	Release(ctx context.Context, tenant model.TenantID, endpoint, key string) error
}

func NewContactHandler(
	contacts *service.ContactService,
	idempotency IdempotencyStore,
	idemTTL time.Duration,
	logger *slog.Logger,
) *ContactHandler {
	return &ContactHandler{
		contacts:    contacts,
		idempotency: idempotency,
		logger:      logger,
		idemTTL:     idemTTL,
	}
}

// Wire types are separate from the domain model so renaming an internal field
// is not a breaking API change, and a field added for internal use is not
// exposed to clients automatically.

type createContactRequest struct {
	FirstName string  `json:"first_name"`
	LastName  string  `json:"last_name"`
	Email     string  `json:"email"`
	Company   *string `json:"company"`
}

type contactResponse struct {
	ID         string          `json:"id"`
	FirstName  string          `json:"first_name"`
	LastName   string          `json:"last_name"`
	Email      string          `json:"email"`
	Company    *string         `json:"company"`
	Status     string          `json:"status"`
	EnrichedAt *time.Time      `json:"enriched_at"`
	Enrichment json.RawMessage `json:"enrichment,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
}

// toContactResponse maps the entity to its wire form. tenant_id is deliberately
// absent: the client supplied it, so returning it only spreads the identifier
// into client logs and storage.
func toContactResponse(c *model.Contact) contactResponse {
	return contactResponse{
		ID:         c.ID.String(),
		FirstName:  c.FirstName,
		LastName:   c.LastName,
		Email:      c.Email,
		Company:    c.Company,
		Status:     string(c.Status),
		EnrichedAt: c.EnrichedAt,
		Enrichment: c.Enrichment,
		CreatedAt:  c.CreatedAt,
		UpdatedAt:  c.UpdatedAt,
	}
}

type paginationResponse struct {
	Limit      int    `json:"limit"`
	HasMore    bool   `json:"has_more"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type listContactsResponse struct {
	Data       []contactResponse  `json:"data"`
	Pagination paginationResponse `json:"pagination"`
}

type enrichmentJobResponse struct {
	JobID     string    `json:"job_id"`
	ContactID string    `json:"contact_id"`
	Status    string    `json:"status"`
	Attempts  int       `json:"attempts"`
	CreatedAt time.Time `json:"created_at"`
	// Deduplicated lets a client tell a recognised retry from a fresh submission.
	Deduplicated bool `json:"deduplicated"`
}

// Create handles POST /contacts.
func (h *ContactHandler) Create(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenant, err := middleware.TenantFromContext(ctx)
	if err != nil {
		writeError(w, r, err)
		return
	}

	// Buffered so it can be fingerprinted before decoding. Already bounded by
	// the BodyLimit middleware.
	body, err := readBody(r)
	if err != nil {
		writeError(w, r, err)
		return
	}

	idemKey, err := idempotencyKeyFrom(r)
	if err != nil {
		writeError(w, r, err)
		return
	}

	// Idempotency: the unique constraint already prevents a duplicate ROW, but
	// without a key a retry after a lost response gets 409 for what was the
	// client's own successful request. The key replays the original 201.
	const endpoint = "POST /contacts"
	if idemKey != "" {
		fingerprint := fingerprintBody(body)

		record, claimed, claimErr := h.idempotency.Claim(
			ctx, tenant, endpoint, idemKey, fingerprint, h.idemTTL)

		switch {
		case claimErr != nil && !errors.Is(claimErr, repository.ErrNotFound):
			writeError(w, r, claimErr)
			return

		case claimed:
			h.createAndRecord(w, r, tenant, body, endpoint, idemKey)
			return

		case record != nil && record.RequestFingerprint != fingerprint:
			// Same key, different body. Replaying would answer a question the
			// client did not ask.
			writeError(w, r, apierror.IdempotencyMismatch())
			return

		case record != nil && record.State == repository.IdempotencyCompleted:
			replayResponse(w, record)
			return

		case record != nil:
			// A concurrent identical request is still running; we do not yet
			// know the outcome, so anything but 409 would be a guess.
			w.Header().Set("Retry-After", "1")
			writeError(w, r, apierror.IdempotencyInProgress())
			return
		}
		// ErrNotFound: the key expired between claim and read. Proceed without
		// idempotency rather than failing the request.
	}

	contact, err := h.create(ctx, tenant, body)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusCreated, toContactResponse(contact))
}

// createAndRecord performs a create under a held key and stores the response.
func (h *ContactHandler) createAndRecord(
	w http.ResponseWriter, r *http.Request,
	tenant model.TenantID, body []byte, endpoint, idemKey string,
) {
	ctx := r.Context()

	contact, err := h.create(ctx, tenant, body)
	if err != nil {
		apiErr := apierror.From(err)

		// A 5xx is transient, so the key must be released -- otherwise one blip
		// makes every retry with that key return 409 until the TTL expires. A
		// 4xx is deterministic and worth caching to keep retries off the DB.
		if apiErr.Status >= 500 {
			// Detached: the request context may already be cancelled, which is
			// often why this failed.
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			if relErr := h.idempotency.Release(releaseCtx, tenant, endpoint, idemKey); relErr != nil {
				h.logger.Error("failed to release idempotency key after failure",
					slog.Any("error", relErr))
			}
			writeError(w, r, err)
			return
		}

		h.storeIdempotentResponse(ctx, tenant, endpoint, idemKey, apiErr.Status,
			errorEnvelope{
				Error: errorBody{Code: string(apiErr.Code), Message: apiErr.Message},
			})
		writeError(w, r, err)
		return
	}

	payload := toContactResponse(contact)
	h.storeIdempotentResponse(ctx, tenant, endpoint, idemKey, http.StatusCreated, payload)
	writeJSON(w, r, http.StatusCreated, payload)
}

// storeIdempotentResponse records the response for replay. Detached and
// separately bounded: losing this write only means a retry redoes the work and
// hits the unique constraint -- degraded, not incorrect.
func (h *ContactHandler) storeIdempotentResponse(
	ctx context.Context, tenant model.TenantID,
	endpoint, key string, status int, payload any,
) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		h.logger.Error("failed to encode idempotent response", slog.Any("error", err))
		return
	}

	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	if err := h.idempotency.Complete(storeCtx, tenant, endpoint, key, status, encoded); err != nil {
		h.logger.Error("failed to record idempotent response",
			slog.Any("error", err), slog.String("endpoint", endpoint))
	}
}

func (h *ContactHandler) create(
	ctx context.Context, tenant model.TenantID, body []byte,
) (*model.Contact, error) {
	var req createContactRequest
	if err := decodeJSONBytes(body, &req); err != nil {
		return nil, err
	}

	return h.contacts.Create(ctx, tenant, service.CreateContactCommand{
		FirstName: req.FirstName,
		LastName:  req.LastName,
		Email:     req.Email,
		Company:   req.Company,
	})
}

// replayResponse returns a stored response verbatim. The Idempotent-Replay
// header lets a client tell a replay from a fresh execution.
func replayResponse(w http.ResponseWriter, record *repository.IdempotencyRecord) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Idempotent-Replay", "true")
	w.Header().Set("Content-Length", strconv.Itoa(len(record.ResponseBody)))
	w.WriteHeader(record.ResponseStatus)
	_, _ = w.Write(record.ResponseBody)
}

// List handles GET /contacts.
func (h *ContactHandler) List(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenant, err := middleware.TenantFromContext(ctx)
	if err != nil {
		writeError(w, r, err)
		return
	}

	query := r.URL.Query()

	limit := repository.DefaultPageSize
	if raw := query.Get("limit"); raw != "" {
		parsed, convErr := strconv.Atoi(raw)
		if convErr != nil {
			writeError(w, r, apierror.InvalidQueryParam("limit", "must be an integer"))
			return
		}
		if parsed < 1 {
			writeError(w, r, apierror.InvalidQueryParam("limit", "must be at least 1"))
			return
		}
		// Clamped rather than rejected: the request is served at a safe size
		// and the response reports the limit actually applied.
		if parsed > repository.MaxPageSize {
			parsed = repository.MaxPageSize
		}
		limit = parsed
	}

	page, err := h.contacts.List(ctx, tenant, service.ListContactsQuery{
		Limit:  limit,
		Cursor: query.Get("cursor"),
		Status: query.Get("status"),
		Search: query.Get("q"),
	})
	if err != nil {
		writeError(w, r, err)
		return
	}

	// Non-nil so an empty page serialises as [] rather than null.
	items := make([]contactResponse, 0, len(page.Items))
	for i := range page.Items {
		items = append(items, toContactResponse(&page.Items[i]))
	}

	writeJSON(w, r, http.StatusOK, listContactsResponse{
		Data: items,
		Pagination: paginationResponse{
			Limit:      page.Limit,
			HasMore:    page.HasMore,
			NextCursor: page.NextCursor,
		},
	})
}

// Enrich handles POST /contacts/{id}/enrich.
func (h *ContactHandler) Enrich(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenant, err := middleware.TenantFromContext(ctx)
	if err != nil {
		writeError(w, r, err)
		return
	}

	contactID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		// 400, not 404: the path segment is structurally invalid, a different
		// mistake from a well-formed id that does not exist.
		writeError(w, r, apierror.InvalidID(err))
		return
	}

	job, created, err := h.contacts.RequestEnrichment(ctx, tenant, contactID)
	if err != nil {
		writeError(w, r, err)
		return
	}

	w.Header().Set("Location", "/contacts/"+contactID.String())
	writeJSON(w, r, http.StatusAccepted, enrichmentJobResponse{
		JobID:        job.ID.String(),
		ContactID:    job.ContactID.String(),
		Status:       string(job.Status),
		Attempts:     job.Attempts,
		CreatedAt:    job.CreatedAt,
		Deduplicated: !created,
	})
}

// Get handles GET /contacts/{id}. Not required by the brief, but without it the
// 202 from enrich would be a promise clients have no way to check.
func (h *ContactHandler) Get(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenant, err := middleware.TenantFromContext(ctx)
	if err != nil {
		writeError(w, r, err)
		return
	}

	contactID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, r, apierror.InvalidID(err))
		return
	}

	contact, err := h.contacts.Get(ctx, tenant, contactID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, toContactResponse(contact))
}

const (
	idempotencyHeader = "Idempotency-Key"
	minIdempotencyLen = 8
	maxIdempotencyLen = 255
)

// idempotencyKeyFrom reads and validates the Idempotency-Key header.
func idempotencyKeyFrom(r *http.Request) (string, error) {
	key := r.Header.Get(idempotencyHeader)
	if key == "" {
		return "", nil
	}
	if len(key) < minIdempotencyLen {
		return "", apierror.InvalidIdempotencyKey(
			"must be at least 8 characters; use a UUID or another unique token")
	}
	if len(key) > maxIdempotencyLen {
		return "", apierror.InvalidIdempotencyKey("must be at most 255 characters")
	}
	for i := 0; i < len(key); i++ {
		if c := key[i]; c < '!' || c > '~' {
			return "", apierror.InvalidIdempotencyKey(
				"must contain only printable ASCII characters")
		}
	}
	return key, nil
}

// fingerprintBody hashes a body so a reused key with different content is
// detected. The hash is stored rather than the body: request bodies hold
// personal data, and a hash answers the only question we need to ask.
func fingerprintBody(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func readBody(r *http.Request) ([]byte, error) {
	body, err := readAllLimited(r)
	if err != nil {
		return nil, translateDecodeError(err)
	}
	return body, nil
}
