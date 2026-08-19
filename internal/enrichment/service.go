package enrichment

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/thepunnu/contacts-api/internal/model"
)

// Queue is the durable work queue behind enrichment.
type Queue interface {
	Enqueue(ctx context.Context, tenant model.TenantID, contactID uuid.UUID, maxAttempts int) (*model.EnrichmentJob, bool, error)
	Claim(ctx context.Context, workerID string, batch int, lease time.Duration) ([]model.EnrichmentJob, error)
	MarkSucceeded(ctx context.Context, id uuid.UUID, workerID string) error
	Reschedule(ctx context.Context, id uuid.UUID, workerID string, runAfter time.Time, cause string) (bool, error)
	Fail(ctx context.Context, id uuid.UUID, workerID, cause string) error
	ReapExpiredLeases(ctx context.Context, lease time.Duration) (int64, error)
	QueueDepth(ctx context.Context) (map[model.JobStatus]int64, error)
}

// Service is the enqueue-side API of enrichment. It is what the contact service
// depends on, and it deliberately exposes nothing about workers or providers.
type Service struct {
	queue       Queue
	maxAttempts int
}

func NewService(queue Queue, maxAttempts int) *Service {
	return &Service{queue: queue, maxAttempts: maxAttempts}
}

// Enqueue submits a contact for enrichment.
func (s *Service) Enqueue(
	ctx context.Context, tenant model.TenantID, contactID uuid.UUID,
) (*model.EnrichmentJob, bool, error) {
	return s.queue.Enqueue(ctx, tenant, contactID, s.maxAttempts)
}
