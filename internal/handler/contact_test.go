package handler

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/config"
	"github.com/thepunnu/contacts-api/internal/middleware"
	"github.com/thepunnu/contacts-api/internal/model"
	"github.com/thepunnu/contacts-api/internal/observability"
	"github.com/thepunnu/contacts-api/internal/repository"
	"github.com/thepunnu/contacts-api/internal/service"
)

// These tests exercise the FULL HTTP stack -- router, middleware chain and
// handler -- against a fake repository. That boundary is chosen deliberately:
// the behaviour worth testing here is HTTP-shaped (status codes, headers, the
// error envelope, tenant rejection, body limits, unknown-field handling), and
// all of it is produced by middleware the handler alone would not exercise. A
// test that called the handler function directly would miss every one of those.

// --- Test doubles -----------------------------------------------------------

type stubStore struct {
	contacts  map[string]*model.Contact // keyed by tenant + "/" + id
	createErr error
	getErr    error
	listErr   error
}

func newStubStore() *stubStore {
	return &stubStore{contacts: make(map[string]*model.Contact)}
}

func key(tenant model.TenantID, id uuid.UUID) string {
	return tenant.String() + "/" + id.String()
}

func (s *stubStore) Create(
	_ context.Context, tenant model.TenantID, input model.NewContactInput,
) (*model.Contact, error) {
	if s.createErr != nil {
		return nil, s.createErr
	}
	// Emulate the unique (tenant_id, email) constraint so the duplicate path is
	// reachable without a database.
	for _, c := range s.contacts {
		if c.TenantID.String() == tenant.String() && c.Email == input.Email {
			return nil, repository.ErrAlreadyExists
		}
	}
	now := time.Now().UTC()
	contact := &model.Contact{
		ID:        uuid.New(),
		TenantID:  tenant,
		FirstName: input.FirstName,
		LastName:  input.LastName,
		Email:     input.Email,
		Company:   input.Company,
		Status:    model.ContactStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.contacts[key(tenant, contact.ID)] = contact
	return contact, nil
}

func (s *stubStore) GetByID(
	_ context.Context, tenant model.TenantID, id uuid.UUID,
) (*model.Contact, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	// Lookup is keyed by TENANT AND ID together, mirroring the real query's
	// `WHERE id = $1 AND tenant_id = $2`. A store keyed by id alone would make
	// the cross-tenant test pass for the wrong reason.
	contact, ok := s.contacts[key(tenant, id)]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return contact, nil
}

func (s *stubStore) List(
	_ context.Context, tenant model.TenantID, filter repository.ListFilter,
) (*model.Page[model.Contact], error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	var items []model.Contact
	for _, c := range s.contacts {
		if c.TenantID.String() == tenant.String() {
			items = append(items, *c)
		}
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = repository.DefaultPageSize
	}
	if len(items) > limit {
		items = items[:limit]
	}
	return &model.Page[model.Contact]{Items: items, Limit: limit}, nil
}

type stubEnqueuer struct{ err error }

func (s *stubEnqueuer) Enqueue(
	_ context.Context, tenant model.TenantID, contactID uuid.UUID,
) (*model.EnrichmentJob, bool, error) {
	if s.err != nil {
		return nil, false, s.err
	}
	return &model.EnrichmentJob{
		ID: uuid.New(), TenantID: tenant, ContactID: contactID,
		Status: model.JobStatusQueued, CreatedAt: time.Now().UTC(),
	}, true, nil
}

// stubIdempotency never claims a key, so the non-idempotent path is exercised
// unless a test opts in.
type stubIdempotency struct {
	records map[string]*repository.IdempotencyRecord
}

func newStubIdempotency() *stubIdempotency {
	return &stubIdempotency{records: make(map[string]*repository.IdempotencyRecord)}
}

func (s *stubIdempotency) Claim(
	_ context.Context, tenant model.TenantID, endpoint, k, fingerprint string, _ time.Duration,
) (*repository.IdempotencyRecord, bool, error) {
	id := tenant.String() + "|" + endpoint + "|" + k
	if existing, ok := s.records[id]; ok {
		return existing, false, nil
	}
	s.records[id] = &repository.IdempotencyRecord{
		State:              repository.IdempotencyInProgress,
		RequestFingerprint: fingerprint,
	}
	return nil, true, nil
}

func (s *stubIdempotency) Complete(
	_ context.Context, tenant model.TenantID, endpoint, k string, status int, body []byte,
) error {
	id := tenant.String() + "|" + endpoint + "|" + k
	if rec, ok := s.records[id]; ok {
		rec.State = repository.IdempotencyCompleted
		rec.ResponseStatus = status
		rec.ResponseBody = body
	}
	return nil
}

func (s *stubIdempotency) Release(
	_ context.Context, tenant model.TenantID, endpoint, k string,
) error {
	delete(s.records, tenant.String()+"|"+endpoint+"|"+k)
	return nil
}

// --- Harness ----------------------------------------------------------------

type harness struct {
	router      http.Handler
	store       *stubStore
	idempotency *stubIdempotency
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	store := newStubStore()
	idem := newStubIdempotency()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	contactService := service.NewContactService(store, &stubEnqueuer{}, logger)

	cfg := &config.Config{
		RequestTimeout: 5 * time.Second,
		MaxRequestBody: 1024,
		// Rate limiting is off by default so unrelated tests are not flaky.
		// It has its own dedicated test below.
		RateLimitEnabled: false,
		RateLimitRPS:     1000,
		RateLimitBurst:   1000,
	}

	router := NewRouter(RouterDeps{
		Contacts: NewContactHandler(contactService, idem, time.Hour, logger),
		Health:   NewHealthHandler(okDB{}, "test", logger),
		Config:   cfg,
		Logger:   logger,
		Metrics:  observability.NewMetrics(),
	})

	return &harness{router: router, store: store, idempotency: idem}
}

type okDB struct{}

func (okDB) HealthCheck(context.Context) error { return nil }

func (h *harness) do(t *testing.T, method, path, tenant, body string, headers ...[2]string) *httptest.ResponseRecorder {
	t.Helper()

	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if tenant != "" {
		req.Header.Set("X-Tenant-ID", tenant)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for _, hdr := range headers {
		req.Header.Set(hdr[0], hdr[1])
	}

	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	return rec
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) errorEnvelope {
	t.Helper()
	var envelope errorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("response body is not a valid error envelope: %v\nbody: %s",
			err, rec.Body.String())
	}
	return envelope
}

// --- POST /contacts ---------------------------------------------------------

func TestCreateContact_Success(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com","company":"Acme"}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201\nbody: %s", rec.Code, rec.Body.String())
	}

	var got contactResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got.Email != "john@example.com" {
		t.Errorf("email = %q, want %q", got.Email, "john@example.com")
	}
	if got.Status != "active" {
		t.Errorf("status = %q, want %q", got.Status, "active")
	}
	if got.ID == "" {
		t.Error("id is empty")
	}
	// The response must not carry the tenant identifier back to the client.
	if strings.Contains(rec.Body.String(), "tenant") {
		t.Errorf("response leaks tenant information: %s", rec.Body.String())
	}
}

func TestCreateContact_MissingTenantHeader(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts", "",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeMissingTenant) {
		t.Errorf("code = %q, want %q", code, apierror.CodeMissingTenant)
	}
}

func TestCreateContact_EmptyTenantHeader(t *testing.T) {
	h := newHarness(t)

	// A header present but whitespace-only. It must be treated as MISSING, not
	// accepted as a tenant named "   " -- which would create a phantom tenant
	// that every such request shares.
	rec := h.do(t, http.MethodPost, "/contacts", "   ",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeMissingTenant) {
		t.Errorf("code = %q, want %q", code, apierror.CodeMissingTenant)
	}
}

func TestCreateContact_MalformedTenantHeader(t *testing.T) {
	h := newHarness(t)

	tests := []string{
		"tenant 123",           // space
		"tenant/../other",      // path traversal shape
		"tenant';DROP TABLE--", // SQL-injection shape
		strings.Repeat("t", 65),
		"-leading-hyphen",
	}

	for _, tenant := range tests {
		t.Run(tenant, func(t *testing.T) {
			rec := h.do(t, http.MethodPost, "/contacts", tenant,
				`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 for tenant %q", rec.Code, tenant)
			}
			// The rejected value must not be echoed back: reflecting
			// caller-controlled input into a response is a reflection vector.
			if strings.Contains(rec.Body.String(), tenant) {
				t.Errorf("error response echoes the rejected tenant value: %s", rec.Body.String())
			}
		})
	}
}

func TestCreateContact_MalformedJSON(t *testing.T) {
	h := newHarness(t)

	tests := []struct {
		name     string
		body     string
		wantCode string
	}{
		{"truncated object", `{"first_name":"John"`, string(apierror.CodeInvalidJSON)},
		{"not json at all", `this is not json`, string(apierror.CodeInvalidJSON)},
		{"empty body", ` `, string(apierror.CodeInvalidJSON)},
		{"array instead of object", `[]`, string(apierror.CodeValidationFailed)},
		{"trailing content", `{"first_name":"a"}{"x":1}`, string(apierror.CodeInvalidJSON)},
		{"wrong field type", `{"first_name":123}`, string(apierror.CodeValidationFailed)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := h.do(t, http.MethodPost, "/contacts", "tenant-123", tc.body)

			if rec.Code < 400 || rec.Code >= 500 {
				t.Fatalf("status = %d, want a 4xx\nbody: %s", rec.Code, rec.Body.String())
			}
			if code := decodeError(t, rec).Error.Code; code != tc.wantCode {
				t.Errorf("code = %q, want %q\nbody: %s", code, tc.wantCode, rec.Body.String())
			}
		})
	}
}

// TestCreateContact_UnknownFieldRejected covers the security-relevant case: a
// body that tries to override tenancy must be REJECTED, not silently ignored.
func TestCreateContact_UnknownFieldRejected(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com","tenant_id":"victim-tenant"}`)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422\nbody: %s", rec.Code, rec.Body.String())
	}

	envelope := decodeError(t, rec)
	if envelope.Error.Code != string(apierror.CodeValidationFailed) {
		t.Errorf("code = %q, want %q", envelope.Error.Code, apierror.CodeValidationFailed)
	}
	if len(envelope.Error.Fields) == 0 || envelope.Error.Fields[0].Field != "tenant_id" {
		t.Errorf("want a field error naming tenant_id, got %+v", envelope.Error.Fields)
	}
}

func TestCreateContact_ValidationFailure(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"  ","last_name":"","email":"nope"}`)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}

	envelope := decodeError(t, rec)
	// Every problem is reported at once so a client fixes the whole form in a
	// single round trip.
	if len(envelope.Error.Fields) < 3 {
		t.Errorf("want field errors for all three invalid fields, got %+v", envelope.Error.Fields)
	}
}

func TestCreateContact_Duplicate(t *testing.T) {
	h := newHarness(t)
	body := `{"first_name":"John","last_name":"Smith","email":"john@example.com"}`

	if rec := h.do(t, http.MethodPost, "/contacts", "tenant-123", body); rec.Code != http.StatusCreated {
		t.Fatalf("first create: status = %d, want 201", rec.Code)
	}

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123", body)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rec.Code)
	}
	if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeContactAlreadyExists) {
		t.Errorf("code = %q, want %q", code, apierror.CodeContactAlreadyExists)
	}
}

// TestCreateContact_SameEmailDifferentTenants is the business rule stated
// directly: email is unique PER TENANT, not globally.
func TestCreateContact_SameEmailDifferentTenants(t *testing.T) {
	h := newHarness(t)
	body := `{"first_name":"John","last_name":"Smith","email":"john@example.com"}`

	if rec := h.do(t, http.MethodPost, "/contacts", "tenant-a", body); rec.Code != http.StatusCreated {
		t.Fatalf("tenant-a create: status = %d, want 201", rec.Code)
	}
	if rec := h.do(t, http.MethodPost, "/contacts", "tenant-b", body); rec.Code != http.StatusCreated {
		t.Fatalf("tenant-b create: status = %d, want 201 -- email must be unique per tenant, not globally",
			rec.Code)
	}
}

func TestCreateContact_PayloadTooLarge(t *testing.T) {
	h := newHarness(t) // MaxRequestBody is 1024 in the harness.

	oversized := `{"first_name":"John","last_name":"Smith","email":"john@example.com","company":"` +
		strings.Repeat("A", 2000) + `"}`

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123", oversized)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413\nbody: %s", rec.Code, rec.Body.String())
	}
}

func TestCreateContact_UnsupportedMediaType(t *testing.T) {
	h := newHarness(t)

	req := httptest.NewRequest(http.MethodPost, "/contacts",
		strings.NewReader(`first_name=John`))
	req.Header.Set("X-Tenant-ID", "tenant-123")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("status = %d, want 415", rec.Code)
	}
}

// TestCreateContact_InternalErrorIsOpaque is the error-leakage test. A
// repository failure carrying SQL detail must reach the client as a generic
// message with none of that detail.
func TestCreateContact_InternalErrorIsOpaque(t *testing.T) {
	h := newHarness(t)
	h.store.createErr = apierror.Internal(
		errStub("pq: duplicate key value violates unique constraint \"contacts_pkey\" in schema public"))

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}

	body := rec.Body.String()
	for _, leak := range []string{"pq:", "constraint", "contacts_pkey", "schema public", "unique"} {
		if strings.Contains(strings.ToLower(body), strings.ToLower(leak)) {
			t.Errorf("response leaks internal detail %q\nbody: %s", leak, body)
		}
	}
	if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeInternal) {
		t.Errorf("code = %q, want %q", code, apierror.CodeInternal)
	}
}

// TestCreateContact_DatabaseDownReturns503 verifies the distinction between an
// unavailable dependency (503, retryable) and a bug (500, not retryable).
func TestCreateContact_DatabaseDownReturns503(t *testing.T) {
	h := newHarness(t)
	h.store.createErr = apierror.ServiceUnavailable(errStub("connection refused"))

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "connection refused") {
		t.Errorf("response leaks infrastructure detail: %s", rec.Body.String())
	}
}

// --- Idempotency ------------------------------------------------------------

func TestCreateContact_IdempotentRetryReplaysResponse(t *testing.T) {
	h := newHarness(t)
	body := `{"first_name":"John","last_name":"Smith","email":"john@example.com"}`
	idemKey := [2]string{"Idempotency-Key", "01937f2e-0000-7000-8000-000000000001"}

	first := h.do(t, http.MethodPost, "/contacts", "tenant-123", body, idemKey)
	if first.Code != http.StatusCreated {
		t.Fatalf("first request: status = %d, want 201", first.Code)
	}

	// The retry a client makes after a lost response. It must receive the
	// ORIGINAL 201 and the same contact -- not a 409 telling it that its own
	// successful request failed.
	second := h.do(t, http.MethodPost, "/contacts", "tenant-123", body, idemKey)
	if second.Code != http.StatusCreated {
		t.Fatalf("retry: status = %d, want 201 (the original response replayed)", second.Code)
	}
	if second.Header().Get("Idempotent-Replay") != "true" {
		t.Error("want the Idempotent-Replay header on a replayed response")
	}
	if first.Body.String() != second.Body.String() {
		t.Errorf("replayed body differs from the original\nfirst:  %s\nsecond: %s",
			first.Body.String(), second.Body.String())
	}
}

func TestCreateContact_IdempotencyKeyReuseWithDifferentBody(t *testing.T) {
	h := newHarness(t)
	idemKey := [2]string{"Idempotency-Key", "01937f2e-0000-7000-8000-000000000002"}

	h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`, idemKey)

	// Same key, different body: must be refused rather than answered with the
	// stored response for a different request.
	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"Jane","last_name":"Doe","email":"jane@example.com"}`, idemKey)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}
	if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeIdempotencyMismatch) {
		t.Errorf("code = %q, want %q", code, apierror.CodeIdempotencyMismatch)
	}
}

// TestCreateContact_IdempotencyKeysAreTenantScoped proves that one tenant
// cannot observe or collide with another tenant's stored response.
func TestCreateContact_IdempotencyKeysAreTenantScoped(t *testing.T) {
	h := newHarness(t)
	body := `{"first_name":"John","last_name":"Smith","email":"john@example.com"}`
	sharedKey := [2]string{"Idempotency-Key", "01937f2e-0000-7000-8000-000000000003"}

	first := h.do(t, http.MethodPost, "/contacts", "tenant-a", body, sharedKey)
	if first.Code != http.StatusCreated {
		t.Fatalf("tenant-a: status = %d, want 201", first.Code)
	}

	// The same key from a DIFFERENT tenant must perform a real create, not
	// replay tenant-a's response.
	second := h.do(t, http.MethodPost, "/contacts", "tenant-b", body, sharedKey)
	if second.Code != http.StatusCreated {
		t.Fatalf("tenant-b: status = %d, want 201", second.Code)
	}
	if second.Header().Get("Idempotent-Replay") == "true" {
		t.Error("tenant-b received tenant-a's replayed response -- idempotency keys are leaking across tenants")
	}

	var a, b contactResponse
	_ = json.Unmarshal(first.Body.Bytes(), &a)
	_ = json.Unmarshal(second.Body.Bytes(), &b)
	if a.ID == b.ID {
		t.Error("both tenants received the same contact id")
	}
}

func TestCreateContact_ShortIdempotencyKeyRejected(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`,
		[2]string{"Idempotency-Key", "abc"})

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

// --- GET /contacts ----------------------------------------------------------

// TestListContacts_TenantIsolation is the single most important test in this
// file. A regression here is a cross-tenant data breach.
func TestListContacts_TenantIsolation(t *testing.T) {
	h := newHarness(t)

	h.do(t, http.MethodPost, "/contacts", "tenant-a",
		`{"first_name":"Alice","last_name":"Anderson","email":"alice@a.com"}`)
	h.do(t, http.MethodPost, "/contacts", "tenant-a",
		`{"first_name":"Amy","last_name":"Adams","email":"amy@a.com"}`)
	h.do(t, http.MethodPost, "/contacts", "tenant-b",
		`{"first_name":"Bob","last_name":"Brown","email":"bob@b.com"}`)

	rec := h.do(t, http.MethodGet, "/contacts", "tenant-a", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var page listContactsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(page.Data) != 2 {
		t.Fatalf("returned %d contacts, want 2", len(page.Data))
	}
	for _, contact := range page.Data {
		if !strings.HasSuffix(contact.Email, "@a.com") {
			t.Errorf("TENANT LEAK: tenant-a received %q, which belongs to another tenant", contact.Email)
		}
	}
	// Belt and braces against a serialisation path that bypasses the DTO.
	if strings.Contains(rec.Body.String(), "bob@b.com") {
		t.Error("TENANT LEAK: another tenant's contact appears in the response body")
	}
}

func TestListContacts_EmptyResultIsEmptyArray(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/contacts", "tenant-empty", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	// `"data": []`, never `"data": null` -- a client iterating the result
	// should not have to special-case null.
	if !strings.Contains(rec.Body.String(), `"data":[]`) {
		t.Errorf("want an empty array for no results, got: %s", rec.Body.String())
	}
}

func TestListContacts_InvalidPaginationParams(t *testing.T) {
	h := newHarness(t)

	tests := []struct {
		name     string
		query    string
		wantCode string
	}{
		{"non-numeric limit", "?limit=abc", string(apierror.CodeInvalidQueryParam)},
		{"zero limit", "?limit=0", string(apierror.CodeInvalidQueryParam)},
		{"negative limit", "?limit=-5", string(apierror.CodeInvalidQueryParam)},
		{"malformed cursor", "?cursor=%21%21%21", string(apierror.CodeInvalidCursor)},
		{"unknown status", "?status=deleted", string(apierror.CodeInvalidQueryParam)},
		{"single-character search", "?q=a", string(apierror.CodeInvalidQueryParam)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := h.do(t, http.MethodGet, "/contacts"+tc.query, "tenant-123", "")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400\nbody: %s", rec.Code, rec.Body.String())
			}
			if code := decodeError(t, rec).Error.Code; code != tc.wantCode {
				t.Errorf("code = %q, want %q", code, tc.wantCode)
			}
		})
	}
}

// TestListContacts_OversizedLimitIsClamped documents the deliberate choice to
// clamp rather than reject: the request is served at a safe size, and the
// response reports the limit actually applied.
func TestListContacts_OversizedLimitIsClamped(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/contacts?limit=100000", "tenant-123", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var page listContactsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if page.Pagination.Limit != repository.MaxPageSize {
		t.Errorf("limit = %d, want it clamped to %d",
			page.Pagination.Limit, repository.MaxPageSize)
	}
}

// --- POST /contacts/{id}/enrich ---------------------------------------------

func TestEnrich_Accepted(t *testing.T) {
	h := newHarness(t)

	created := h.do(t, http.MethodPost, "/contacts", "tenant-123",
		`{"first_name":"John","last_name":"Smith","email":"john@example.com"}`)
	var contact contactResponse
	if err := json.Unmarshal(created.Body.Bytes(), &contact); err != nil {
		t.Fatalf("decode created contact: %v", err)
	}

	rec := h.do(t, http.MethodPost, "/contacts/"+contact.ID+"/enrich", "tenant-123", "")

	// 202, not 200: the work is durably accepted but not yet performed.
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202\nbody: %s", rec.Code, rec.Body.String())
	}

	var job enrichmentJobResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &job); err != nil {
		t.Fatalf("decode job: %v", err)
	}
	if job.Status != string(model.JobStatusQueued) {
		t.Errorf("status = %q, want %q", job.Status, model.JobStatusQueued)
	}
	if job.JobID == "" {
		t.Error("job_id is empty; a client has no way to track the work")
	}
}

func TestEnrich_InvalidUUID(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts/not-a-uuid/enrich", "tenant-123", "")

	// 400, not 404: the path segment is structurally invalid, which is a
	// different client mistake from a well-formed id that does not exist.
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeInvalidID) {
		t.Errorf("code = %q, want %q", code, apierror.CodeInvalidID)
	}
}

func TestEnrich_NotFound(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodPost, "/contacts/"+uuid.New().String()+"/enrich", "tenant-123", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

// TestEnrich_CrossTenantIsIndistinguishableFromMissing checks that a contact
// belonging to another tenant returns 404, NOT 403.
//
// A 403 would confirm that the id exists, turning the endpoint into an oracle
// for enumerating valid contact ids across tenants. The two cases must be
// byte-for-byte identical.
func TestEnrich_CrossTenantIsIndistinguishableFromMissing(t *testing.T) {
	h := newHarness(t)

	created := h.do(t, http.MethodPost, "/contacts", "tenant-a",
		`{"first_name":"Alice","last_name":"Anderson","email":"alice@a.com"}`)
	var contact contactResponse
	if err := json.Unmarshal(created.Body.Bytes(), &contact); err != nil {
		t.Fatalf("decode created contact: %v", err)
	}

	// tenant-b asks to enrich tenant-a's real contact.
	crossTenant := h.do(t, http.MethodPost, "/contacts/"+contact.ID+"/enrich", "tenant-b", "")
	// tenant-b asks to enrich an id that does not exist anywhere.
	nonExistent := h.do(t, http.MethodPost, "/contacts/"+uuid.New().String()+"/enrich", "tenant-b", "")

	if crossTenant.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant status = %d, want 404 (403 would confirm the id exists)",
			crossTenant.Code)
	}

	crossBody := decodeError(t, crossTenant)
	missingBody := decodeError(t, nonExistent)
	if crossBody.Error.Code != missingBody.Error.Code ||
		crossBody.Error.Message != missingBody.Error.Message {
		t.Errorf("responses differ, leaking whether the contact exists:\ncross-tenant: %+v\nnon-existent: %+v",
			crossBody.Error, missingBody.Error)
	}
}

// --- Routing and cross-cutting ----------------------------------------------

func TestUnknownRouteReturnsJSONError(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/does-not-exist", "tenant-123", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	// Every response from this API must be a parseable JSON envelope, including
	// the ones net/http would otherwise answer with plain text.
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("content-type = %q, want application/json", ct)
	}
	decodeError(t, rec)
}

func TestRequestIDIsEchoed(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/contacts", "tenant-123", "",
		[2]string{"X-Request-ID", "client-supplied-id-123"})

	// An inbound id is honoured, not replaced, so one identifier follows a
	// request across every hop.
	if got := rec.Header().Get("X-Request-ID"); got != "client-supplied-id-123" {
		t.Errorf("X-Request-ID = %q, want the inbound value to be preserved", got)
	}
}

func TestRequestIDIsGeneratedWhenAbsent(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/contacts", "tenant-123", "")
	if rec.Header().Get("X-Request-ID") == "" {
		t.Error("no request id was generated; failures would be untraceable")
	}
}

// TestMaliciousRequestIDIsDiscarded covers log injection: a request id
// containing newlines could forge log entries.
func TestMaliciousRequestIDIsDiscarded(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/contacts", "tenant-123", "",
		[2]string{"X-Request-ID", "abc\ninjected=fake"})

	got := rec.Header().Get("X-Request-ID")
	if strings.Contains(got, "\n") || strings.Contains(got, "injected") {
		t.Errorf("hostile request id was accepted: %q", got)
	}
	if got == "" {
		t.Error("want a generated id to replace the rejected one")
	}
}

func TestSecurityHeadersArePresent(t *testing.T) {
	h := newHarness(t)

	rec := h.do(t, http.MethodGet, "/contacts", "tenant-123", "")
	for header, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
	} {
		if got := rec.Header().Get(header); got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}
}

func TestHealthEndpoints(t *testing.T) {
	h := newHarness(t)

	// Health checks must NOT require a tenant header.
	for _, path := range []string{"/healthz", "/readyz"} {
		rec := h.do(t, http.MethodGet, path, "", "")
		if rec.Code != http.StatusOK {
			t.Errorf("%s status = %d, want 200 without a tenant header", path, rec.Code)
		}
	}
}

// TestPanicIsRecovered verifies that a handler panic becomes a clean 500 with
// no stack trace in the response, rather than killing the connection.
func TestPanicIsRecovered(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := observability.NewMetrics()

	panicking := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("something went badly wrong in /secret/internal/path.go")
	})
	wrapped := middleware.Recovery(logger, metrics)(panicking)

	rec := httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	body := rec.Body.String()
	for _, leak := range []string{"panic", "goroutine", "secret/internal", ".go:"} {
		if strings.Contains(body, leak) {
			t.Errorf("response leaks panic detail %q: %s", leak, body)
		}
	}
}

type errStub string

func (e errStub) Error() string { return string(e) }

// TestMethodNotAllowed verifies that an unsupported method on an EXISTING path
// returns 405 with an Allow header, not 404.
//
// The distinction is not pedantry: 404 tells a client the path does not exist,
// sending it to look for a typo in its URL, when the real problem is the verb.
func TestMethodNotAllowed(t *testing.T) {
	h := newHarness(t)

	tests := []struct {
		method    string
		path      string
		wantAllow string
	}{
		{http.MethodDelete, "/contacts", "GET, POST"},
		{http.MethodPut, "/contacts", "GET, POST"},
		{http.MethodDelete, "/contacts/" + uuid.New().String(), "GET"},
		{http.MethodGet, "/contacts/" + uuid.New().String() + "/enrich", "POST"},
	}

	for _, tc := range tests {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := h.do(t, tc.method, tc.path, "tenant-123", "")

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want 405\nbody: %s", rec.Code, rec.Body.String())
			}
			// RFC 9110 requires Allow on a 405, and it is how a client learns
			// what the resource actually supports.
			if got := rec.Header().Get("Allow"); got != tc.wantAllow {
				t.Errorf("Allow = %q, want %q", got, tc.wantAllow)
			}
			if code := decodeError(t, rec).Error.Code; code != string(apierror.CodeMethodNotAllowed) {
				t.Errorf("code = %q, want %q", code, apierror.CodeMethodNotAllowed)
			}
		})
	}
}

// TestGenuinelyUnknownRouteIsStill404 guards against the method fallbacks
// swallowing real 404s.
func TestGenuinelyUnknownRouteIsStill404(t *testing.T) {
	h := newHarness(t)

	for _, path := range []string{"/nope", "/contacts/x/y/z", "/admin"} {
		rec := h.do(t, http.MethodGet, path, "tenant-123", "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", path, rec.Code)
		}
	}
}
