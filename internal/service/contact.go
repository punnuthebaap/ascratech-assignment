// Package service holds business logic.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/model"
	"github.com/thepunnu/contacts-api/internal/repository"
	"github.com/thepunnu/contacts-api/internal/validation"
)

// ContactStore is the persistence surface the contact service depends on.
type ContactStore interface {
	Create(ctx context.Context, tenant model.TenantID, input model.NewContactInput) (*model.Contact, error)
	GetByID(ctx context.Context, tenant model.TenantID, id uuid.UUID) (*model.Contact, error)
	List(ctx context.Context, tenant model.TenantID, filter repository.ListFilter) (*model.Page[model.Contact], error)
}

// EnrichmentEnqueuer submits a contact for background enrichment.
type EnrichmentEnqueuer interface {
	Enqueue(ctx context.Context, tenant model.TenantID, contactID uuid.UUID) (*model.EnrichmentJob, bool, error)
}

// ContactService implements the contact use cases.
type ContactService struct {
	contacts   ContactStore
	enrichment EnrichmentEnqueuer
	logger     *slog.Logger
}

func NewContactService(
	contacts ContactStore,
	enrichment EnrichmentEnqueuer,
	logger *slog.Logger,
) *ContactService {
	return &ContactService{contacts: contacts, enrichment: enrichment, logger: logger}
}

// CreateContactCommand is the raw, unvalidated create input.
type CreateContactCommand struct {
	FirstName string
	LastName  string
	Email     string
	Company   *string
}

// Create validates, normalises and persists a new contact.
func (s *ContactService) Create(
	ctx context.Context,
	tenant model.TenantID,
	cmd CreateContactCommand,
) (*model.Contact, error) {
	// Validation happens in the service, not the handler. A rule such as "an
	// email must be plausible" is a property of the domain, not of HTTP, and
	// putting it here means a second transport cannot bypass it.
	v := validation.NewCollector()
	input := model.NewContactInput{
		FirstName: v.RequiredName("first_name", cmd.FirstName),
		LastName:  v.RequiredName("last_name", cmd.LastName),
		Email:     v.Email("email", cmd.Email),
		Company:   v.OptionalText("company", cmd.Company, validation.MaxCompanyLen),
	}
	if err := v.Err(); err != nil {
		return nil, err
	}

	contact, err := s.contacts.Create(ctx, tenant, input)
	if err != nil {
		if errors.Is(err, repository.ErrAlreadyExists) {
			// Translate the storage-layer sentinel into the API-level error.
			// The repository does not know about HTTP status codes and should
			// not; deciding that a duplicate is a 409 is a business decision.
			return nil, apierror.ContactAlreadyExists()
		}
		return nil, err
	}
	return contact, nil
}

// ListContactsQuery is the raw, unvalidated listing input.
type ListContactsQuery struct {
	Limit  int
	Cursor string
	Status string
	Search string
}

// List returns one page of the tenant's contacts.
func (s *ContactService) List(
	ctx context.Context,
	tenant model.TenantID,
	query ListContactsQuery,
) (*model.Page[model.Contact], error) {
	filter := repository.ListFilter{Limit: query.Limit}

	if query.Status != "" {
		status := model.ContactStatus(query.Status)
		if !status.Valid() {
			return nil, apierror.InvalidQueryParam("status", "must be one of: active, archived")
		}
		filter.Status = &status
	}

	if query.Search != "" {
		// A one-character term matches most of a dataset and cannot use the trigram index, so it degrades into an expensive scan for a useless result.
		if len([]rune(query.Search)) < 2 {
			return nil, apierror.InvalidQueryParam("q", "must be at least 2 characters")
		}
		if len(query.Search) > 100 {
			return nil, apierror.InvalidQueryParam("q", "must be at most 100 characters")
		}
		filter.Search = query.Search
	}

	if query.Cursor != "" {
		cursor, err := model.DecodeCursor(query.Cursor)
		if err != nil {
			return nil, apierror.InvalidCursor(err)
		}
		// Reject a cursor minted under different filters. Honouring it would
		// return a page that is consistent with neither the old query nor the
		// new one, and the client would have no way to detect that.
		if cursor.Fingerprint != filter.Fingerprint() {
			return nil, apierror.InvalidCursor(fmt.Errorf(
				"cursor fingerprint %q does not match current filters %q",
				cursor.Fingerprint, filter.Fingerprint()))
		}
		filter.Cursor = &cursor
	}

	return s.contacts.List(ctx, tenant, filter)
}

// RequestEnrichment schedules background enrichment for a contact.
func (s *ContactService) RequestEnrichment(
	ctx context.Context,
	tenant model.TenantID,
	contactID uuid.UUID,
) (*model.EnrichmentJob, bool, error) {
	if _, err := s.contacts.GetByID(ctx, tenant, contactID); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			// Identical response whether the contact does not exist or belongs
			// to another tenant. Distinguishing them would make this endpoint
			// an oracle for guessing valid contact ids across tenants.
			return nil, false, apierror.ContactNotFound()
		}
		return nil, false, err
	}

	job, created, err := s.enrichment.Enqueue(ctx, tenant, contactID)
	if err != nil {
		return nil, false, err
	}

	s.logger.InfoContext(ctx, "enrichment requested",
		slog.String("tenant_id", tenant.String()),
		slog.String("contact_id", contactID.String()),
		slog.String("job_id", job.ID.String()),
		// created=false means an identical request was already in flight and
		// this one was safely de-duplicated rather than doing the work twice.
		slog.Bool("job_created", created))

	return job, created, nil
}

// Get returns a single contact scoped to the tenant.
func (s *ContactService) Get(
	ctx context.Context,
	tenant model.TenantID,
	contactID uuid.UUID,
) (*model.Contact, error) {
	contact, err := s.contacts.GetByID(ctx, tenant, contactID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, apierror.ContactNotFound()
		}
		return nil, err
	}
	return contact, nil
}

// ensure the concrete repository satisfies the consumer-side interface at
// compile time rather than at wiring time.
var _ ContactStore = (*repository.ContactRepository)(nil)
