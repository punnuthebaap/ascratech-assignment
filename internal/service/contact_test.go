package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/model"
	"github.com/thepunnu/contacts-api/internal/repository"
)

// TESTING STRATEGY -- what belongs here versus in an integration test.
//
// These are UNIT tests. They use a fake store because the behaviour under test
// is the SERVICE's: input validation and normalisation, translating repository
// sentinels into API errors, cursor fingerprint checking, and the not-found
// path for enrichment. None of that involves the database, and provoking a
// "database is unreachable" or "context cancelled" path against a real
// PostgreSQL instance is slow and flaky.
//
// What is NOT tested here, deliberately: unique-constraint behaviour, ON
// CONFLICT semantics, index-backed pagination, SKIP LOCKED, and tenant
// isolation at the SQL level. Those are behaviours of PostgreSQL, and a fake
// asserting them would only prove we can imagine what PostgreSQL does. They
// live in the integration tests, which run against a real database.
//
// The line: mock what you cannot control (failures, timing); use the real thing
// for what you depend on being correct (the database).

// fakeContactStore is a hand-written test double.
//
// Hand-written rather than generated: the interface has three methods, and a
// generated mock would add a dependency and a build step to save a few lines of
// obvious code. Each field lets one test steer one behaviour.
type fakeContactStore struct {
	createFunc  func(context.Context, model.TenantID, model.NewContactInput) (*model.Contact, error)
	getByIDFunc func(context.Context, model.TenantID, uuid.UUID) (*model.Contact, error)
	listFunc    func(context.Context, model.TenantID, repository.ListFilter) (*model.Page[model.Contact], error)

	// Captured arguments, so a test can assert what the service passed down --
	// which is how the normalisation tests verify that trimming and lowercasing
	// happened before persistence, not after.
	lastCreateInput model.NewContactInput
	lastTenant      model.TenantID
	lastFilter      repository.ListFilter
}

func (f *fakeContactStore) Create(
	ctx context.Context, tenant model.TenantID, input model.NewContactInput,
) (*model.Contact, error) {
	f.lastCreateInput = input
	f.lastTenant = tenant
	if f.createFunc != nil {
		return f.createFunc(ctx, tenant, input)
	}
	return &model.Contact{
		ID:        uuid.New(),
		TenantID:  tenant,
		FirstName: input.FirstName,
		LastName:  input.LastName,
		Email:     input.Email,
		Company:   input.Company,
		Status:    model.ContactStatusActive,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}, nil
}

func (f *fakeContactStore) GetByID(
	ctx context.Context, tenant model.TenantID, id uuid.UUID,
) (*model.Contact, error) {
	f.lastTenant = tenant
	if f.getByIDFunc != nil {
		return f.getByIDFunc(ctx, tenant, id)
	}
	return &model.Contact{ID: id, TenantID: tenant, Email: "existing@example.com"}, nil
}

func (f *fakeContactStore) List(
	ctx context.Context, tenant model.TenantID, filter repository.ListFilter,
) (*model.Page[model.Contact], error) {
	f.lastTenant = tenant
	f.lastFilter = filter
	if f.listFunc != nil {
		return f.listFunc(ctx, tenant, filter)
	}
	return &model.Page[model.Contact]{Items: []model.Contact{}, Limit: filter.Limit}, nil
}

type fakeEnqueuer struct {
	enqueueFunc func(context.Context, model.TenantID, uuid.UUID) (*model.EnrichmentJob, bool, error)
	calls       int
}

func (f *fakeEnqueuer) Enqueue(
	ctx context.Context, tenant model.TenantID, contactID uuid.UUID,
) (*model.EnrichmentJob, bool, error) {
	f.calls++
	if f.enqueueFunc != nil {
		return f.enqueueFunc(ctx, tenant, contactID)
	}
	return &model.EnrichmentJob{
		ID:        uuid.New(),
		TenantID:  tenant,
		ContactID: contactID,
		Status:    model.JobStatusQueued,
		CreatedAt: time.Now(),
	}, true, nil
}

func newTestService(store ContactStore, enqueuer EnrichmentEnqueuer) *ContactService {
	// Discard logs so test output stays readable.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewContactService(store, enqueuer, logger)
}

func testTenant(t *testing.T) model.TenantID {
	t.Helper()
	return model.MustParseTenantID("tenant-123")
}

// --- Create -----------------------------------------------------------------

func TestCreate_Success(t *testing.T) {
	store := &fakeContactStore{}
	svc := newTestService(store, &fakeEnqueuer{})

	company := "Acme"
	contact, err := svc.Create(context.Background(), testTenant(t), CreateContactCommand{
		FirstName: "John",
		LastName:  "Smith",
		Email:     "john@example.com",
		Company:   &company,
	})
	if err != nil {
		t.Fatalf("Create() error = %v, want nil", err)
	}
	if contact.Email != "john@example.com" {
		t.Errorf("email = %q, want %q", contact.Email, "john@example.com")
	}
	if contact.Status != model.ContactStatusActive {
		t.Errorf("status = %q, want %q", contact.Status, model.ContactStatusActive)
	}
}

// TestCreate_NormalisesInput asserts that normalisation happens BEFORE
// persistence. This is what makes the unique index effective: if casing or
// surrounding whitespace reached the database unnormalised, " John@Example.COM "
// and "john@example.com" would be two distinct rows the user sees as duplicates.
func TestCreate_NormalisesInput(t *testing.T) {
	store := &fakeContactStore{}
	svc := newTestService(store, &fakeEnqueuer{})

	company := "  Acme Corp  "
	_, err := svc.Create(context.Background(), testTenant(t), CreateContactCommand{
		FirstName: "  John  ",
		LastName:  "Smith   Jones",
		Email:     "  John@EXAMPLE.com ",
		Company:   &company,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	got := store.lastCreateInput
	if got.FirstName != "John" {
		t.Errorf("first_name = %q, want %q (surrounding whitespace trimmed)", got.FirstName, "John")
	}
	if got.LastName != "Smith Jones" {
		t.Errorf("last_name = %q, want %q (internal whitespace collapsed)", got.LastName, "Smith Jones")
	}
	if got.Email != "john@example.com" {
		t.Errorf("email = %q, want %q (trimmed and lowercased)", got.Email, "john@example.com")
	}
	if got.Company == nil || *got.Company != "Acme Corp" {
		t.Errorf("company = %v, want %q", got.Company, "Acme Corp")
	}
}

func TestCreate_ValidationFailures(t *testing.T) {
	tests := []struct {
		name       string
		cmd        CreateContactCommand
		wantFields []string
	}{
		{
			name:       "missing every required field",
			cmd:        CreateContactCommand{},
			wantFields: []string{"first_name", "last_name", "email"},
		},
		{
			// Whitespace-only input is the case a naive `== ""` check misses,
			// and it is how blank rows get into a database.
			name: "whitespace-only strings are rejected",
			cmd: CreateContactCommand{
				FirstName: "   ",
				LastName:  "\t\n ",
				Email:     "  ",
			},
			wantFields: []string{"first_name", "last_name", "email"},
		},
		{
			name: "email without a domain",
			cmd: CreateContactCommand{
				FirstName: "John", LastName: "Smith", Email: "john@",
			},
			wantFields: []string{"email"},
		},
		{
			name: "email without an @",
			cmd: CreateContactCommand{
				FirstName: "John", LastName: "Smith", Email: "not-an-email",
			},
			wantFields: []string{"email"},
		},
		{
			// net/mail accepts john@localhost; a contact email needs a real
			// domain or it will hard-bounce forever.
			name: "email with a dotless domain",
			cmd: CreateContactCommand{
				FirstName: "John", LastName: "Smith", Email: "john@localhost",
			},
			wantFields: []string{"email"},
		},
		{
			name: "display-name form is rejected",
			cmd: CreateContactCommand{
				FirstName: "John", LastName: "Smith", Email: "John <john@example.com>",
			},
			wantFields: []string{"email"},
		},
		{
			name: "over-long first name",
			cmd: CreateContactCommand{
				FirstName: repeatChar(101), LastName: "Smith", Email: "john@example.com",
			},
			wantFields: []string{"first_name"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(&fakeContactStore{}, &fakeEnqueuer{})

			_, err := svc.Create(context.Background(), testTenant(t), tc.cmd)
			if err == nil {
				t.Fatal("Create() error = nil, want a validation error")
			}

			var apiErr *apierror.Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("error type = %T, want *apierror.Error", err)
			}
			if apiErr.Code != apierror.CodeValidationFailed {
				t.Errorf("code = %q, want %q", apiErr.Code, apierror.CodeValidationFailed)
			}
			// 422, not 400: the JSON parsed correctly, but its CONTENT is
			// semantically invalid. The distinction tells a client whether to
			// fix its serialiser or its data.
			if apiErr.Status != 422 {
				t.Errorf("status = %d, want 422", apiErr.Status)
			}

			for _, want := range tc.wantFields {
				if !hasField(apiErr.Fields, want) {
					t.Errorf("missing field error for %q; got %+v", want, apiErr.Fields)
				}
			}
		})
	}
}

// TestCreate_DuplicateBecomesConflict verifies the translation of the
// repository's storage-level sentinel into the API-level 409.
func TestCreate_DuplicateBecomesConflict(t *testing.T) {
	store := &fakeContactStore{
		createFunc: func(context.Context, model.TenantID, model.NewContactInput) (*model.Contact, error) {
			return nil, repository.ErrAlreadyExists
		},
	}
	svc := newTestService(store, &fakeEnqueuer{})

	_, err := svc.Create(context.Background(), testTenant(t), CreateContactCommand{
		FirstName: "John", LastName: "Smith", Email: "john@example.com",
	})

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *apierror.Error", err)
	}
	if apiErr.Code != apierror.CodeContactAlreadyExists {
		t.Errorf("code = %q, want %q", apiErr.Code, apierror.CodeContactAlreadyExists)
	}
	if apiErr.Status != 409 {
		t.Errorf("status = %d, want 409", apiErr.Status)
	}
}

// TestCreate_RepositoryFailurePropagates checks that an infrastructure error is
// passed through UNCHANGED rather than being reclassified. A 503 from the
// repository must stay a 503: rewriting it as a 500 would tell clients the
// failure is permanent when it is transient, and they would stop retrying.
func TestCreate_RepositoryFailurePropagates(t *testing.T) {
	dbDown := apierror.ServiceUnavailable(errors.New("connection refused"))
	store := &fakeContactStore{
		createFunc: func(context.Context, model.TenantID, model.NewContactInput) (*model.Contact, error) {
			return nil, dbDown
		},
	}
	svc := newTestService(store, &fakeEnqueuer{})

	_, err := svc.Create(context.Background(), testTenant(t), CreateContactCommand{
		FirstName: "John", LastName: "Smith", Email: "john@example.com",
	})

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *apierror.Error", err)
	}
	if apiErr.Status != 503 {
		t.Errorf("status = %d, want 503 (transient, so clients retry)", apiErr.Status)
	}

	// The internal cause must remain reachable for logging...
	if !errors.Is(err, dbDown) {
		t.Error("original error is no longer reachable via errors.Is; log detail would be lost")
	}
	// ...but must NOT be in the client-facing message.
	if contains(apiErr.Message, "connection refused") {
		t.Errorf("client message leaks internal detail: %q", apiErr.Message)
	}
}

// TestCreate_ContextCancellation verifies that a cancelled context is surfaced
// rather than swallowed, so a client disconnect does not leave work running.
func TestCreate_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	store := &fakeContactStore{
		createFunc: func(ctx context.Context, _ model.TenantID, _ model.NewContactInput) (*model.Contact, error) {
			return nil, ctx.Err()
		},
	}
	svc := newTestService(store, &fakeEnqueuer{})

	_, err := svc.Create(ctx, testTenant(t), CreateContactCommand{
		FirstName: "John", LastName: "Smith", Email: "john@example.com",
	})
	if err == nil {
		t.Fatal("Create() error = nil, want a cancellation error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want it to wrap context.Canceled", err)
	}
}

// --- List -------------------------------------------------------------------

func TestList_RejectsInvalidStatus(t *testing.T) {
	svc := newTestService(&fakeContactStore{}, &fakeEnqueuer{})

	_, err := svc.List(context.Background(), testTenant(t), ListContactsQuery{Status: "deleted"})

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) || apiErr.Code != apierror.CodeInvalidQueryParam {
		t.Fatalf("error = %v, want INVALID_QUERY_PARAM", err)
	}
}

func TestList_RejectsShortSearchTerm(t *testing.T) {
	svc := newTestService(&fakeContactStore{}, &fakeEnqueuer{})

	// A single character matches most of any real dataset and cannot use the
	// trigram index, so it degrades into an expensive scan for a useless result.
	_, err := svc.List(context.Background(), testTenant(t), ListContactsQuery{Search: "a"})

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) || apiErr.Code != apierror.CodeInvalidQueryParam {
		t.Fatalf("error = %v, want INVALID_QUERY_PARAM", err)
	}
}

func TestList_RejectsMalformedCursor(t *testing.T) {
	svc := newTestService(&fakeContactStore{}, &fakeEnqueuer{})

	_, err := svc.List(context.Background(), testTenant(t),
		ListContactsQuery{Cursor: "!!!not-base64!!!"})

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) || apiErr.Code != apierror.CodeInvalidCursor {
		t.Fatalf("error = %v, want INVALID_CURSOR", err)
	}
}

// TestList_RejectsCursorFromDifferentFilters is the interesting pagination
// case. A cursor minted while filtering status=active, replayed against an
// unfiltered query, would produce a page consistent with NEITHER query -- and
// the client would have no way to detect it. Rejecting it makes the failure
// explicit instead of silently wrong.
func TestList_RejectsCursorFromDifferentFilters(t *testing.T) {
	svc := newTestService(&fakeContactStore{}, &fakeEnqueuer{})

	activeStatus := model.ContactStatusActive
	cursorFromFilteredQuery, err := model.EncodeCursor(model.Cursor{
		CreatedAt:   time.Now(),
		ID:          uuid.New(),
		Fingerprint: repository.ListFilter{Status: &activeStatus}.Fingerprint(),
	})
	if err != nil {
		t.Fatalf("EncodeCursor() error = %v", err)
	}

	// Same cursor, but now WITHOUT the status filter.
	_, err = svc.List(context.Background(), testTenant(t),
		ListContactsQuery{Cursor: cursorFromFilteredQuery})

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) || apiErr.Code != apierror.CodeInvalidCursor {
		t.Fatalf("error = %v, want INVALID_CURSOR for a filter mismatch", err)
	}
}

func TestList_AcceptsMatchingCursor(t *testing.T) {
	store := &fakeContactStore{}
	svc := newTestService(store, &fakeEnqueuer{})

	cursor, err := model.EncodeCursor(model.Cursor{
		CreatedAt:   time.Now(),
		ID:          uuid.New(),
		Fingerprint: repository.ListFilter{}.Fingerprint(),
	})
	if err != nil {
		t.Fatalf("EncodeCursor() error = %v", err)
	}

	if _, err := svc.List(context.Background(), testTenant(t),
		ListContactsQuery{Cursor: cursor}); err != nil {
		t.Fatalf("List() error = %v, want nil", err)
	}
	if store.lastFilter.Cursor == nil {
		t.Error("cursor was not passed through to the repository")
	}
}

// TestList_PassesTenantThrough is a tenant-isolation assertion at the service
// layer: the tenant the caller supplied is exactly the one the repository is
// asked to scope by.
func TestList_PassesTenantThrough(t *testing.T) {
	store := &fakeContactStore{}
	svc := newTestService(store, &fakeEnqueuer{})

	tenant := model.MustParseTenantID("tenant-abc")
	if _, err := svc.List(context.Background(), tenant, ListContactsQuery{}); err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if store.lastTenant.String() != "tenant-abc" {
		t.Errorf("repository received tenant %q, want %q",
			store.lastTenant.String(), "tenant-abc")
	}
}

// --- RequestEnrichment ------------------------------------------------------

func TestRequestEnrichment_Success(t *testing.T) {
	enqueuer := &fakeEnqueuer{}
	svc := newTestService(&fakeContactStore{}, enqueuer)

	job, created, err := svc.RequestEnrichment(context.Background(), testTenant(t), uuid.New())
	if err != nil {
		t.Fatalf("RequestEnrichment() error = %v", err)
	}
	if !created {
		t.Error("created = false, want true for a first request")
	}
	if job.Status != model.JobStatusQueued {
		t.Errorf("status = %q, want %q", job.Status, model.JobStatusQueued)
	}
}

// TestRequestEnrichment_UnknownContact covers both "does not exist" and
// "belongs to another tenant" -- the repository returns ErrNotFound for both,
// which is what stops the endpoint becoming a cross-tenant existence oracle.
func TestRequestEnrichment_UnknownContact(t *testing.T) {
	store := &fakeContactStore{
		getByIDFunc: func(context.Context, model.TenantID, uuid.UUID) (*model.Contact, error) {
			return nil, repository.ErrNotFound
		},
	}
	enqueuer := &fakeEnqueuer{}
	svc := newTestService(store, enqueuer)

	_, _, err := svc.RequestEnrichment(context.Background(), testTenant(t), uuid.New())

	var apiErr *apierror.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *apierror.Error", err)
	}
	if apiErr.Status != 404 {
		t.Errorf("status = %d, want 404", apiErr.Status)
	}
	// No job may be enqueued for a contact the tenant cannot see.
	if enqueuer.calls != 0 {
		t.Errorf("enqueue called %d times for an unknown contact, want 0", enqueuer.calls)
	}
}

// TestRequestEnrichment_Deduplicated verifies that a repeat request is reported
// as deduplicated rather than failing. The endpoint is idempotent by design.
func TestRequestEnrichment_Deduplicated(t *testing.T) {
	existing := &model.EnrichmentJob{
		ID: uuid.New(), Status: model.JobStatusQueued, CreatedAt: time.Now(),
	}
	enqueuer := &fakeEnqueuer{
		enqueueFunc: func(context.Context, model.TenantID, uuid.UUID) (*model.EnrichmentJob, bool, error) {
			return existing, false, nil
		},
	}
	svc := newTestService(&fakeContactStore{}, enqueuer)

	job, created, err := svc.RequestEnrichment(context.Background(), testTenant(t), uuid.New())
	if err != nil {
		t.Fatalf("RequestEnrichment() error = %v, want nil (a duplicate is not an error)", err)
	}
	if created {
		t.Error("created = true, want false for a duplicate request")
	}
	if job.ID != existing.ID {
		t.Error("want the already-pending job to be returned")
	}
}

// --- helpers ----------------------------------------------------------------

func hasField(fields []apierror.FieldError, name string) bool {
	for _, f := range fields {
		if f.Field == name {
			return true
		}
	}
	return false
}

func contains(haystack, needle string) bool {
	return strings.Contains(haystack, needle)
}

// repeatChar builds a string of n characters for length-bound tests.
func repeatChar(n int) string {
	return strings.Repeat("a", n)
}
