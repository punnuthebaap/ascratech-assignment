package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// JobStatus is the state of an enrichment job.
type JobStatus string

const (
	JobStatusQueued    JobStatus = "queued"
	JobStatusRunning   JobStatus = "running"
	JobStatusSucceeded JobStatus = "succeeded"
	JobStatusFailed    JobStatus = "failed"
)

// EnrichmentJob is one unit of durable background work.
type EnrichmentJob struct {
	ID          uuid.UUID
	TenantID    TenantID
	ContactID   uuid.UUID
	Status      JobStatus
	Attempts    int
	MaxAttempts int
	RunAfter    time.Time
	LockedAt    *time.Time
	LockedBy    *string
	LastError   *string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// EnrichmentResult is what a provider returns for a contact. It is stored
// verbatim as JSONB on the contact, so adding fields to a provider's output
// requires no migration.
type EnrichmentResult struct {
	Provider    string          `json:"provider"`
	RetrievedAt time.Time       `json:"retrieved_at"`
	Data        json.RawMessage `json:"data"`
}
