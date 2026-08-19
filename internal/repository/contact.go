package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/model"
)

// MaxPageSize protects the database, not the client: an unbounded limit turns
// one request into a multi-second scan holding a pooled connection.
const (
	DefaultPageSize = 25
	MaxPageSize     = 100
)

// contactColumns is the single source of truth for the SELECT list, so every
// query returns columns in the order scanContactRow expects.
const contactColumns = `
	id, tenant_id, first_name, last_name, email, company,
	status, enriched_at, enrichment, created_at, updated_at`

// ContactRepository is the only type permitted to touch the contacts table.
type ContactRepository struct {
	db DB
}

func NewContactRepository(db DB) *ContactRepository {
	return &ContactRepository{db: db}
}

// Create inserts a contact, letting the unique index arbitrate duplicates.
// SELECT-then-INSERT has an unclosable race: under READ COMMITTED neither
// concurrent transaction sees the other's uncommitted row, so both insert.
func (r *ContactRepository) Create(
	ctx context.Context,
	tenant model.TenantID,
	input model.NewContactInput,
) (*model.Contact, error) {
	if tenant.IsZero() {
		return nil, errMissingTenant("Create")
	}

	// UUIDv7: time-ordered so inserts land at the right-hand edge of the index
	// instead of scattering page splits, but still unguessable.
	id, err := uuid.NewV7()
	if err != nil {
		return nil, apierror.Internal(fmt.Errorf("generate contact id: %w", err))
	}

	const query = `
		INSERT INTO contacts (id, tenant_id, first_name, last_name, email, company, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (tenant_id, email) DO NOTHING
		RETURNING ` + contactColumns

	rows, err := r.db.Query(ctx, query,
		id, tenant.String(), input.FirstName, input.LastName,
		input.Email, input.Company, string(model.ContactStatusActive))
	if err != nil {
		return nil, classify("contacts.Create", err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, classify("contacts.Create", err)
		}
		// Zero rows from DO NOTHING: this email already exists for this tenant.
		return nil, ErrAlreadyExists
	}

	contact, err := scanContactRow(rows)
	if err != nil {
		return nil, classify("contacts.Create.scan", err)
	}
	return contact, nil
}

// GetByID fetches one contact, scoped to its tenant.
// A caller cannot distinguish "does not exist" from "belongs to someone else",
// which is intended: the alternative is a cross-tenant existence oracle.
func (r *ContactRepository) GetByID(
	ctx context.Context,
	tenant model.TenantID,
	id uuid.UUID,
) (*model.Contact, error) {
	if tenant.IsZero() {
		return nil, errMissingTenant("GetByID")
	}

	const query = `
		SELECT ` + contactColumns + `
		FROM contacts
		WHERE id = $1 AND tenant_id = $2`

	rows, err := r.db.Query(ctx, query, id, tenant.String())
	if err != nil {
		return nil, classify("contacts.GetByID", err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, classify("contacts.GetByID", err)
		}
		return nil, ErrNotFound
	}
	contact, err := scanContactRow(rows)
	if err != nil {
		return nil, classify("contacts.GetByID.scan", err)
	}
	return contact, nil
}

// ListFilter describes a listing query; every field is already validated.
type ListFilter struct {
	Limit  int
	Cursor *model.Cursor
	Status *model.ContactStatus
	Search string
}

// Fingerprint digests the filters that affect the result set. It is embedded in
// issued cursors and rechecked on the way back, so a cursor from one query
// cannot be used to page another.
func (f ListFilter) Fingerprint() string {
	var b strings.Builder
	b.WriteString("v1|status=")
	if f.Status != nil {
		b.WriteString(string(*f.Status))
	}
	b.WriteString("|q=")
	b.WriteString(f.Search)
	return b.String()
}

// List returns one page using keyset pagination.
func (r *ContactRepository) List(
	ctx context.Context,
	tenant model.TenantID,
	filter ListFilter,
) (*model.Page[model.Contact], error) {
	if tenant.IsZero() {
		return nil, errMissingTenant("List")
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = DefaultPageSize
	}
	if limit > MaxPageSize {
		limit = MaxPageSize
	}

	// Assembled from fixed literals chosen by branch, with every value bound as
	// a placeholder. No caller data ever becomes SQL text.
	var (
		sb   strings.Builder
		args []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	sb.WriteString("SELECT ")
	sb.WriteString(contactColumns)
	sb.WriteString(" FROM contacts WHERE tenant_id = ")
	sb.WriteString(arg(tenant.String()))

	if filter.Status != nil {
		sb.WriteString(" AND status = ")
		sb.WriteString(arg(string(*filter.Status)))
	}

	if filter.Search != "" {
		// Matched against the generated, pre-lowercased search_text column via
		// the pg_trgm GIN index, which is what keeps a leading-wildcard LIKE
		// off a sequential scan. The term is escaped so % and _ are literal.
		sb.WriteString(" AND search_text LIKE ")
		sb.WriteString("'%' || " + arg(escapeLikePattern(strings.ToLower(filter.Search))) + " || '%'")
	}

	if filter.Cursor != nil {
		// Row-value comparison: the composite index can use it as a single
		// seek, whereas the expanded OR form frequently defeats the index.
		sb.WriteString(" AND (created_at, id) < (")
		sb.WriteString(arg(filter.Cursor.CreatedAt))
		sb.WriteString(", ")
		sb.WriteString(arg(filter.Cursor.ID))
		sb.WriteString(")")
	}

	// One extra row signals whether a further page exists, avoiding a COUNT
	// that would cost more than the page itself.
	sb.WriteString(" ORDER BY created_at DESC, id DESC LIMIT ")
	sb.WriteString(arg(limit + 1))

	rows, err := r.db.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, classify("contacts.List", err)
	}
	defer rows.Close()

	items := make([]model.Contact, 0, limit)
	for rows.Next() {
		contact, err := scanContactRow(rows)
		if err != nil {
			return nil, classify("contacts.List.scan", err)
		}
		items = append(items, *contact)
	}
	if err := rows.Err(); err != nil {
		return nil, classify("contacts.List.iterate", err)
	}

	page := &model.Page[model.Contact]{Limit: limit}
	if len(items) > limit {
		page.HasMore = true
		items = items[:limit] // Discard the probe row.
	}
	page.Items = items

	if page.HasMore && len(items) > 0 {
		last := items[len(items)-1]
		cursor, err := model.EncodeCursor(model.Cursor{
			CreatedAt:   last.CreatedAt,
			ID:          last.ID,
			Fingerprint: filter.Fingerprint(),
		})
		if err != nil {
			return nil, apierror.Internal(fmt.Errorf("encode cursor: %w", err))
		}
		page.NextCursor = cursor
	}
	return page, nil
}

// SaveEnrichment stores a provider result on a contact.
func (r *ContactRepository) SaveEnrichment(
	ctx context.Context,
	tenant model.TenantID,
	contactID uuid.UUID,
	result json.RawMessage,
	enrichedAt time.Time,
) error {
	if tenant.IsZero() {
		return errMissingTenant("SaveEnrichment")
	}

	const query = `
		UPDATE contacts
		SET enrichment = $3, enriched_at = $4
		WHERE id = $1 AND tenant_id = $2`

	tag, err := r.db.Exec(ctx, query, contactID, tenant.String(), []byte(result), enrichedAt)
	if err != nil {
		return classify("contacts.SaveEnrichment", err)
	}
	if tag.RowsAffected() == 0 {
		// Deleted, or another tenant's. The caller treats this as permanent so
		// the job is not retried against a row that will never exist.
		return ErrNotFound
	}
	return nil
}

// scanContactRow maps a result row onto the domain type. tenant_id is re-parsed
// rather than cast, so a stored value that fails validation surfaces loudly.
func scanContactRow(rows pgx.Rows) (*model.Contact, error) {
	var (
		c          model.Contact
		tenantRaw  string
		company    *string
		status     string
		enrichedAt *time.Time
		enrichment []byte
	)

	if err := rows.Scan(
		&c.ID, &tenantRaw, &c.FirstName, &c.LastName, &c.Email, &company,
		&status, &enrichedAt, &enrichment, &c.CreatedAt, &c.UpdatedAt,
	); err != nil {
		return nil, err
	}

	tenant, err := model.ParseTenantID(tenantRaw)
	if err != nil {
		return nil, fmt.Errorf("stored tenant_id is invalid: %w", err)
	}

	c.TenantID = tenant
	c.Company = company
	c.Status = model.ContactStatus(status)
	c.EnrichedAt = enrichedAt
	if len(enrichment) > 0 {
		c.Enrichment = json.RawMessage(enrichment)
	}
	return &c, nil
}

// likeEscaper neutralises LIKE metacharacters. Backslash must come first, or it
// would double-escape the backslashes the other two introduce.
var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// escapeLikePattern makes a search term match literally. PostgreSQL's LIKE uses
// backslash as the default escape character, so no ESCAPE clause is needed.
func escapeLikePattern(term string) string {
	return likeEscaper.Replace(term)
}

// errMissingTenant fails closed if a zero TenantID ever reaches a repository:
// the query is refused rather than run without its tenant predicate. A 500,
// because it can only be a programming error.
func errMissingTenant(op string) error {
	return apierror.Internal(fmt.Errorf(
		"contacts.%s: refusing to query without a tenant -- this is a programming error", op))
}
