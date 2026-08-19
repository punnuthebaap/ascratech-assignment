package model

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCursorRoundTrip(t *testing.T) {
	// A nanosecond-precision timestamp: the encoding must not lose precision,
	// or two contacts created in the same microsecond could be skipped at a
	// page boundary.
	original := Cursor{
		CreatedAt:   time.Date(2026, 8, 19, 10, 30, 45, 123456789, time.UTC),
		ID:          uuid.MustParse("01937f2e-1234-7890-abcd-ef0123456789"),
		Fingerprint: "v1|status=active|q=",
	}

	encoded, err := EncodeCursor(original)
	if err != nil {
		t.Fatalf("EncodeCursor() error = %v", err)
	}

	decoded, err := DecodeCursor(encoded)
	if err != nil {
		t.Fatalf("DecodeCursor() error = %v", err)
	}

	if !decoded.CreatedAt.Equal(original.CreatedAt) {
		t.Errorf("CreatedAt = %v, want %v (precision lost in the round trip)",
			decoded.CreatedAt, original.CreatedAt)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %v, want %v", decoded.ID, original.ID)
	}
	if decoded.Fingerprint != original.Fingerprint {
		t.Errorf("Fingerprint = %q, want %q", decoded.Fingerprint, original.Fingerprint)
	}
}

// TestCursorIsURLSafe matters because a cursor is returned to clients and
// passed back in a query string. Standard base64 uses '+' and '/', which would
// be mangled by URL encoding and produce spurious INVALID_CURSOR errors.
func TestCursorIsURLSafe(t *testing.T) {
	for i := 0; i < 50; i++ {
		encoded, err := EncodeCursor(Cursor{
			CreatedAt:   time.Now().Add(time.Duration(i) * time.Second),
			ID:          uuid.New(),
			Fingerprint: "v1|status=|q=",
		})
		if err != nil {
			t.Fatalf("EncodeCursor() error = %v", err)
		}
		for _, c := range encoded {
			if c == '+' || c == '/' || c == '=' {
				t.Fatalf("cursor %q contains a character that is unsafe in a URL: %q", encoded, c)
			}
		}
	}
}

func TestDecodeCursor_RejectsMalformedInput(t *testing.T) {
	validJSON := base64.RawURLEncoding.EncodeToString([]byte(`{"t":"2026-08-19T10:00:00Z","i":"01937f2e-1234-7890-abcd-ef0123456789","f":"v1"}`))

	tests := []struct {
		name  string
		input string
	}{
		{"not base64", "!!!not-base64!!!"},
		{"base64 of non-JSON", base64.RawURLEncoding.EncodeToString([]byte("hello"))},
		{"empty string", ""},
		{
			// A cursor missing its id has no total ordering, so it could skip
			// or repeat rows at a page boundary. It must be rejected.
			name:  "missing id",
			input: base64.RawURLEncoding.EncodeToString([]byte(`{"t":"2026-08-19T10:00:00Z","f":"v1"}`)),
		},
		{
			name:  "zero uuid",
			input: base64.RawURLEncoding.EncodeToString([]byte(`{"t":"2026-08-19T10:00:00Z","i":"00000000-0000-0000-0000-000000000000","f":"v1"}`)),
		},
		{
			name:  "missing timestamp",
			input: base64.RawURLEncoding.EncodeToString([]byte(`{"i":"01937f2e-1234-7890-abcd-ef0123456789","f":"v1"}`)),
		},
		{
			// Unknown fields are rejected so a client cannot smuggle extra
			// state into a cursor and have it silently ignored.
			name:  "unknown field",
			input: base64.RawURLEncoding.EncodeToString([]byte(`{"t":"2026-08-19T10:00:00Z","i":"01937f2e-1234-7890-abcd-ef0123456789","f":"v1","tenant":"victim"}`)),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeCursor(tc.input); !errors.Is(err, ErrCursorInvalid) {
				t.Errorf("DecodeCursor(%q) error = %v, want ErrCursorInvalid", tc.input, err)
			}
		})
	}

	// Sanity check that the fixture used above is actually valid, so the
	// negative cases are not passing for an unrelated reason.
	if _, err := DecodeCursor(validJSON); err != nil {
		t.Errorf("the control fixture failed to decode: %v", err)
	}
}

// TestCursorCarriesNoTenant is a security property. If a cursor carried tenant
// identity, a client could decode one, swap the tenant and page through another
// tenant's data. Tenant scope must always come from the request header.
func TestCursorCarriesNoTenant(t *testing.T) {
	encoded, err := EncodeCursor(Cursor{
		CreatedAt: time.Now(), ID: uuid.New(), Fingerprint: "v1|status=|q=",
	})
	if err != nil {
		t.Fatalf("EncodeCursor() error = %v", err)
	}

	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode base64: %v", err)
	}
	if contains(string(raw), "tenant") {
		t.Errorf("cursor payload contains tenant information: %s", raw)
	}
}

func contains(haystack, needle string) bool {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}
