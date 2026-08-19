package model

import (
	"errors"
	"regexp"
	"strings"
)

// tenantIDPattern mirrors the contacts_tenant_id_format CHECK in migration 0001; neither layer trusts the other.
var tenantIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

var (
	ErrTenantMissing = errors.New("tenant id is empty")
	ErrTenantFormat  = errors.New("tenant id has an invalid format")
)

// TenantID is the identity of a tenant, and the capability to act on that
// tenant's data.
type TenantID struct {
	value string
}

// ParseTenantID validates and constructs a TenantID. This is the single
// gateway through which tenant identity enters the system.
func ParseTenantID(raw string) (TenantID, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return TenantID{}, ErrTenantMissing
	}
	if !tenantIDPattern.MatchString(trimmed) {
		return TenantID{}, ErrTenantFormat
	}
	return TenantID{value: trimmed}, nil
}

// MustParseTenantID is for tests and fixtures only. It panics on invalid input
// and must never be reachable from a request path.
func MustParseTenantID(raw string) TenantID {
	t, err := ParseTenantID(raw)
	if err != nil {
		panic("model: invalid tenant id in MustParseTenantID: " + err.Error())
	}
	return t
}

// String returns the raw tenant identifier for use as a SQL bind parameter or
// a log field.
func (t TenantID) String() string { return t.value }

// IsZero reports whether this is the unusable zero value. Repositories check
// this so that a tenant which somehow bypassed the middleware fails closed
// rather than querying across every tenant.
func (t TenantID) IsZero() bool { return t.value == "" }

// LogValue keeps the tenant visible in structured logs without exposing the
// internal representation.
func (t TenantID) LogValue() string { return t.value }
