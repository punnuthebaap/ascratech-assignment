package model

import (
	"errors"
	"strings"
	"testing"
)

func TestParseTenantID_Valid(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"tenant-123", "tenant-123"},
		{"acme", "acme"},
		{"tenant_123", "tenant_123"},
		{"tenant.co.uk", "tenant.co.uk"},
		{"ABC123", "ABC123"},
		// Surrounding whitespace is trimmed, so a header with a stray space
		// does not create a second, distinct tenant that looks identical.
		{"  tenant-123  ", "tenant-123"},
		{strings.Repeat("a", 64), strings.Repeat("a", 64)},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			tenant, err := ParseTenantID(tc.input)
			if err != nil {
				t.Fatalf("ParseTenantID(%q) error = %v", tc.input, err)
			}
			if tenant.String() != tc.want {
				t.Errorf("got %q, want %q", tenant.String(), tc.want)
			}
			if tenant.IsZero() {
				t.Error("a valid tenant reports IsZero() = true")
			}
		})
	}
}

func TestParseTenantID_Invalid(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr error
	}{
		{"empty", "", ErrTenantMissing},
		{"whitespace only", "   ", ErrTenantMissing},
		{"tab and newline only", "\t\n", ErrTenantMissing},
		{"contains a space", "tenant 123", ErrTenantFormat},
		{"too long", strings.Repeat("a", 65), ErrTenantFormat},
		{"leading hyphen", "-tenant", ErrTenantFormat},
		{"leading dot", ".tenant", ErrTenantFormat},

		// The cases below are why the charset is restrictive. None of them can
		// reach SQL -- every query is parameterised -- but a permissive tenant
		// id ends up in logs, metrics labels, and any future path or filename
		// derived from it, and each of those is its own injection surface.
		{"sql injection shape", "tenant'; DROP TABLE contacts;--", ErrTenantFormat},
		{"path traversal shape", "../../etc/passwd", ErrTenantFormat},
		{"newline for log injection", "tenant\ninjected", ErrTenantFormat},
		{"null byte", "tenant\x00", ErrTenantFormat},
		{"unicode", "tenant-日本", ErrTenantFormat},
		{"wildcard", "tenant-*", ErrTenantFormat},
		{"percent", "tenant%", ErrTenantFormat},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tenant, err := ParseTenantID(tc.input)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("error = %v, want %v", err, tc.wantErr)
			}
			// A rejected tenant must yield the unusable zero value, so a caller
			// that ignores the error still fails closed at the repository.
			if !tenant.IsZero() {
				t.Errorf("a rejected tenant is not the zero value: %q", tenant.String())
			}
		})
	}
}

// TestZeroTenantIDIsUnusable documents the fail-closed contract that every
// repository method depends on.
func TestZeroTenantIDIsUnusable(t *testing.T) {
	var zero TenantID

	if !zero.IsZero() {
		t.Error("the zero TenantID does not report IsZero()")
	}
	if zero.String() != "" {
		t.Errorf("zero TenantID String() = %q, want empty", zero.String())
	}
}

// TestTenantIDCannotBeForged is a documentation test.
//
// The line below would be the vulnerability -- constructing a tenant identity
// straight from request-body data:
//
//	tenant := TenantID{value: body.TenantID}   // does not compile outside this package
//
// It does not compile from any other package because `value` is unexported.
// That is the whole reason TenantID is a struct rather than `type TenantID
// string`: with a defined string type, TenantID(body.TenantID) compiles, and
// tenant spoofing becomes a code-review problem instead of a compiler problem.
//
// This test exists so the property is stated somewhere a future reader will
// find it, and so nobody "simplifies" TenantID into a string type.
func TestTenantIDCannotBeForged(t *testing.T) {
	// Inside the package the field IS reachable, which is what makes the point:
	// only this package -- and therefore only ParseTenantID -- can mint one.
	forged := TenantID{value: "victim-tenant"}
	if forged.String() != "victim-tenant" {
		t.Fatal("test setup is wrong")
	}

	// The supported path validates.
	if _, err := ParseTenantID("victim tenant"); err == nil {
		t.Error("ParseTenantID accepted an invalid tenant id")
	}
}
