package enrichment

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thepunnu/contacts-api/internal/model"
)

// TestBackoffIsExponentialAndJittered covers the mechanism that stops a
// recovering dependency from being re-broken by a synchronised retry herd.
func TestBackoffIsExponentialAndJittered(t *testing.T) {
	pool := &Pool{cfg: PoolConfig{
		BaseBackoff: 2 * time.Second,
		MaxBackoff:  60 * time.Second,
	}}

	// Growth: each attempt's floor should roughly double.
	previousFloor := time.Duration(0)
	for attempt := 1; attempt <= 5; attempt++ {
		// Sample repeatedly, since each call is randomised.
		minSeen, maxSeen := time.Hour, time.Duration(0)
		for i := 0; i < 200; i++ {
			d := pool.backoffFor(attempt)
			if d < minSeen {
				minSeen = d
			}
			if d > maxSeen {
				maxSeen = d
			}
		}

		if minSeen <= previousFloor && attempt > 1 {
			t.Errorf("attempt %d floor %v did not grow beyond attempt %d floor %v",
				attempt, minSeen, attempt-1, previousFloor)
		}
		previousFloor = minSeen

		// JITTER: the whole point is that repeated calls must NOT all return
		// the same value. Without spread, every failed job retries in the same
		// instant.
		if minSeen == maxSeen {
			t.Errorf("attempt %d always returns %v; there is no jitter, so retries will arrive as a herd",
				attempt, minSeen)
		}
	}
}

func TestBackoffIsCapped(t *testing.T) {
	pool := &Pool{cfg: PoolConfig{
		BaseBackoff: 2 * time.Second,
		MaxBackoff:  30 * time.Second,
	}}

	// A large attempt count must not overflow or grow without bound.
	for _, attempt := range []int{10, 50, 1000} {
		d := pool.backoffFor(attempt)
		if d > 30*time.Second {
			t.Errorf("backoffFor(%d) = %v, want at most the 30s cap", attempt, d)
		}
		if d <= 0 {
			t.Errorf("backoffFor(%d) = %v; a non-positive backoff would cause a hot retry loop",
				attempt, d)
		}
	}
}

func TestBackoffHandlesZeroAttempt(t *testing.T) {
	pool := &Pool{cfg: PoolConfig{
		BaseBackoff: 2 * time.Second, MaxBackoff: 60 * time.Second,
	}}

	if d := pool.backoffFor(0); d <= 0 {
		t.Errorf("backoffFor(0) = %v, want a positive delay", d)
	}
}

// --- Provider ---------------------------------------------------------------

// TestSimulatedProvider_PermanentVsTransient covers the classification that
// protects a struggling provider from us. Retrying a permanent failure wastes
// quota on work that can never succeed.
func TestSimulatedProvider_PermanentFailures(t *testing.T) {
	// failureRate 0 so only the deterministic permanent paths can trigger.
	provider := NewSimulatedProvider(0)

	tests := []struct {
		name  string
		email string
	}{
		{"role address info@", "info@example.com"},
		{"role address support@", "support@example.com"},
		{"role address noreply@", "noreply@example.com"},
		{"unusable email", "not-an-email"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := provider.Enrich(context.Background(), model.Contact{Email: tc.email})
			if err == nil {
				t.Fatal("Enrich() error = nil, want a permanent failure")
			}
			if !IsPermanent(err) {
				t.Errorf("error is not classified as permanent: %v", err)
			}
		})
	}
}

func TestSimulatedProvider_Success(t *testing.T) {
	provider := NewSimulatedProvider(0)

	result, err := provider.Enrich(context.Background(), model.Contact{
		Email: "john.smith@acme.com", FirstName: "John", LastName: "Smith",
	})
	if err != nil {
		t.Fatalf("Enrich() error = %v", err)
	}
	if result.Provider != "simulated" {
		t.Errorf("provider = %q, want %q", result.Provider, "simulated")
	}
	if len(result.Data) == 0 {
		t.Error("enrichment result carries no data")
	}
	if result.RetrievedAt.IsZero() {
		t.Error("RetrievedAt was not set")
	}
}

// TestSimulatedProvider_HonoursContextCancellation is the contract every
// provider must satisfy. A provider that ignores its deadline pins a worker
// indefinitely, and enough of those stall the entire pool -- a slow dependency
// becoming a total outage.
func TestSimulatedProvider_HonoursContextCancellation(t *testing.T) {
	provider := NewSimulatedProvider(0)

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := provider.Enrich(ctx, model.Contact{Email: "john@acme.com"})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Enrich() error = nil, want a cancellation error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want it to wrap context.DeadlineExceeded", err)
	}
	// Must return promptly rather than completing its simulated latency.
	if elapsed > 100*time.Millisecond {
		t.Errorf("returned after %v; the provider is not honouring cancellation", elapsed)
	}
	// A cancellation is OUR timeout, not a provider rejection, so it must be
	// retryable rather than permanent.
	if IsPermanent(err) {
		t.Error("a cancellation was classified as permanent; the job would never be retried")
	}
}

func TestSimulatedProvider_FailureRateBounds(t *testing.T) {
	always := NewSimulatedProvider(1.0)
	_, err := always.Enrich(context.Background(), model.Contact{Email: "john@acme.com"})
	if err == nil {
		t.Error("failureRate 1.0 produced a success")
	}
	if IsPermanent(err) {
		t.Error("a simulated provider outage must be transient so it is retried")
	}

	never := NewSimulatedProvider(0)
	for i := 0; i < 20; i++ {
		if _, err := never.Enrich(context.Background(),
			model.Contact{Email: "john@acme.com"}); err != nil {
			t.Fatalf("failureRate 0 produced a failure: %v", err)
		}
	}
}

// TestPermanentErrorUnwraps checks that errors.Is still reaches the cause, so
// a permanent wrapper does not hide the underlying error from logs.
func TestPermanentErrorUnwraps(t *testing.T) {
	cause := errors.New("provider returned 404")
	err := Permanent("contact not found upstream", cause)

	if !IsPermanent(err) {
		t.Error("IsPermanent() = false for a PermanentError")
	}
	if !errors.Is(err, cause) {
		t.Error("the underlying cause is not reachable via errors.Is")
	}
}
