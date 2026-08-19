// Package enrichment implements asynchronous contact enrichment: the provider
// abstraction, the durable queue, and the worker pool that drains it.
package enrichment

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/thepunnu/contacts-api/internal/model"
)

// Provider is a source of enrichment data for a contact.
type Provider interface {
	Enrich(ctx context.Context, contact model.Contact) (model.EnrichmentResult, error)
	Name() string
}

// PermanentError marks a failure that retrying cannot fix: malformed input, a
// contact that no longer exists, a 400 or 404 from the provider, an
// authentication failure.
type PermanentError struct {
	Reason string
	Err    error
}

func (e *PermanentError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("permanent enrichment failure: %s: %v", e.Reason, e.Err)
	}
	return "permanent enrichment failure: " + e.Reason
}

func (e *PermanentError) Unwrap() error { return e.Err }

func Permanent(reason string, err error) error {
	return &PermanentError{Reason: reason, Err: err}
}

// IsPermanent reports whether an error should retire a job immediately.
func IsPermanent(err error) bool {
	var perm *PermanentError
	return errors.As(err, &perm)
}

// SimulatedProvider stands in for a real enrichment vendor.

// SimulatedProvider stands in for a real enrichment vendor.
type SimulatedProvider struct {
	// failureRate is the probability in [0,1] of a simulated transient failure.
	failureRate float64
	// minLatency and maxLatency bound the simulated round trip.
	minLatency time.Duration
	maxLatency time.Duration
}

func NewSimulatedProvider(failureRate float64) *SimulatedProvider {
	return &SimulatedProvider{
		failureRate: failureRate,
		minLatency:  50 * time.Millisecond,
		maxLatency:  400 * time.Millisecond,
	}
}

func (p *SimulatedProvider) Name() string { return "simulated" }

func (p *SimulatedProvider) Enrich(
	ctx context.Context, contact model.Contact,
) (model.EnrichmentResult, error) {
	// Permanent-failure path: a role address cannot be enriched into a person,
	// and no amount of retrying will change that.
	local, domain, ok := splitEmail(contact.Email)
	if !ok {
		return model.EnrichmentResult{}, Permanent("contact email is unusable", nil)
	}
	if isRoleAddress(local) {
		return model.EnrichmentResult{}, Permanent(
			"email is a role address and cannot be resolved to a person", nil)
	}

	// Simulated network latency, interruptible by the caller's deadline. A
	// blocking sleep here would ignore cancellation and hold a worker past the
	// job timeout, which is precisely the bug this shape avoids.
	select {
	case <-time.After(p.randomLatency()):
	case <-ctx.Done():
		// Not permanent: the job did not fail, WE ran out of time. It must be
		// retried, so the context error is returned unwrapped by PermanentError.
		return model.EnrichmentResult{}, fmt.Errorf("enrichment cancelled: %w", ctx.Err())
	}

	if p.shouldFail() {
		// Transient: modelled on a provider 503 or a rate-limit response. The
		// worker will back off and retry.
		return model.EnrichmentResult{}, errors.New(
			"provider temporarily unavailable (simulated transient failure)")
	}

	data, err := json.Marshal(map[string]any{
		"company_domain":   domain,
		"seniority":        guessSeniority(contact.Email),
		"confidence":       0.82,
		"source":           "simulated-provider",
		"enriched_company": derivedCompany(contact, domain),
	})
	if err != nil {
		return model.EnrichmentResult{}, fmt.Errorf("marshal enrichment payload: %w", err)
	}

	return model.EnrichmentResult{
		Provider:    p.Name(),
		RetrievedAt: time.Now().UTC(),
		Data:        data,
	}, nil
}

func (p *SimulatedProvider) randomLatency() time.Duration {
	spread := p.maxLatency - p.minLatency
	if spread <= 0 {
		return p.minLatency
	}
	return p.minLatency + time.Duration(randInt64(int64(spread)))
}

func (p *SimulatedProvider) shouldFail() bool {
	if p.failureRate <= 0 {
		return false
	}
	if p.failureRate >= 1 {
		return true
	}
	const precision = 10000
	return randInt64(precision) < int64(p.failureRate*precision)
}

// randInt64 returns a value in [0,n). crypto/rand is used rather than math/rand
// only to avoid seeding concerns across concurrent workers; the values are not
// security-sensitive. A failure falls back to 0, which is harmless here.
func randInt64(n int64) int64 {
	if n <= 0 {
		return 0
	}
	v, err := rand.Int(rand.Reader, big.NewInt(n))
	if err != nil {
		return 0
	}
	return v.Int64()
}

func splitEmail(email string) (local, domain string, ok bool) {
	at := strings.LastIndex(email, "@")
	if at <= 0 || at == len(email)-1 {
		return "", "", false
	}
	return email[:at], email[at+1:], true
}

// roleAddresses are mailbox names that belong to a function rather than a
// person, so person-level enrichment can never succeed for them.
var roleAddresses = map[string]bool{
	"info": true, "support": true, "admin": true, "sales": true,
	"contact": true, "help": true, "noreply": true, "no-reply": true,
	"postmaster": true, "webmaster": true, "billing": true, "hello": true,
}

func isRoleAddress(local string) bool {
	return roleAddresses[strings.ToLower(local)]
}

func guessSeniority(email string) string {
	lower := strings.ToLower(email)
	switch {
	case strings.HasPrefix(lower, "ceo") || strings.HasPrefix(lower, "cto"):
		return "executive"
	case strings.Contains(lower, "director"):
		return "director"
	default:
		return "individual_contributor"
	}
}

func derivedCompany(contact model.Contact, domain string) string {
	if contact.Company != nil && *contact.Company != "" {
		return *contact.Company
	}
	// Fall back to the email domain's registrable-ish label.
	parts := strings.Split(domain, ".")
	if len(parts) == 0 || parts[0] == "" {
		return ""
	}
	return strings.ToUpper(parts[0][:1]) + parts[0][1:]
}
