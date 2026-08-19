package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// ContactStatus is the lifecycle state of a contact.
type ContactStatus string

const (
	ContactStatusActive   ContactStatus = "active"
	ContactStatusArchived ContactStatus = "archived"
)

func (s ContactStatus) Valid() bool {
	switch s {
	case ContactStatusActive, ContactStatusArchived:
		return true
	default:
		return false
	}
}

// Contact is the domain entity. It carries no JSON tags and no database tags:
// the HTTP representation lives in the handler layer and the column mapping
// lives in the repository layer, so neither can silently dictate the other.
type Contact struct {
	ID         uuid.UUID
	TenantID   TenantID
	FirstName  string
	LastName   string
	Email      string
	Company    *string
	Status     ContactStatus
	EnrichedAt *time.Time
	Enrichment json.RawMessage
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// NewContactInput is the validated, normalised result of a create request.
// The service constructs this; handlers never build a Contact directly.
type NewContactInput struct {
	FirstName string
	LastName  string
	Email     string
	Company   *string
}
