// Package validation performs input validation and normalisation for domain
// inputs. It is deliberately free of any HTTP or database dependency so it can
// be exercised by fast unit tests and reused from a future gRPC or CLI surface.
package validation

import (
	"net/mail"
	"strings"
	"unicode/utf8"

	"github.com/thepunnu/contacts-api/internal/apierror"
)

// Field length bounds. These mirror the CHECK constraints in migration 0001.
const (
	MaxNameLen    = 100
	MaxEmailLen   = 254 // RFC 5321 maximum reverse-path length.
	MaxCompanyLen = 200
)

// Collector accumulates field errors so a caller reports every problem at once
// rather than making the client fix one field per round trip.
type Collector struct {
	fields []apierror.FieldError
}

func NewCollector() *Collector { return &Collector{} }

func (c *Collector) Add(field, message string) {
	c.fields = append(c.fields, apierror.FieldError{Field: field, Message: message})
}

func (c *Collector) HasErrors() bool { return len(c.fields) > 0 }

// Err returns a *apierror.Error carrying every collected field error, or nil.
func (c *Collector) Err() error {
	if !c.HasErrors() {
		return nil
	}
	return apierror.ValidationFailed(c.fields...)
}

// NormaliseName trims surrounding whitespace and collapses internal runs of
// whitespace to a single space.
func NormaliseName(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// NormaliseEmail trims and lowercases.
func NormaliseEmail(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// RequiredName validates a required, human-name-like field. It returns the
// normalised value; on failure it records a field error and the value is not
// used.
func (c *Collector) RequiredName(field, raw string) string {
	value := NormaliseName(raw)
	switch {
	case value == "":
		// Covers both a missing field and a whitespace-only one such as "   ".
		// Both are meaningless as a name and both must be rejected; treating
		// whitespace as present is a classic gap that lets blank rows in.
		c.Add(field, "must not be empty")
	case utf8.RuneCountInString(value) > MaxNameLen:
		// Counted in runes, not bytes: a 100-character name in a non-Latin
		// script would otherwise be rejected for being "too long" purely
		// because of UTF-8 encoding width.
		c.Add(field, "must be at most 100 characters")
	}
	return value
}

// Email validates a required email address and returns it normalised.
func (c *Collector) Email(field, raw string) string {
	value := NormaliseEmail(raw)
	if value == "" {
		c.Add(field, "must not be empty")
		return value
	}
	if len(value) > MaxEmailLen {
		c.Add(field, "must be at most 254 characters")
		return value
	}

	// net/mail is the standard RFC 5322 parser, preferred over a hand-rolled regex, which either rejects valid addresses or accepts nonsense.
	addr, err := mail.ParseAddress(value)
	if err != nil || addr.Address != value {
		// addr.Address != value rejects display-name forms such as
		// "John <john@x.com>", which parse successfully but are not what a
		// caller means by an email field.
		c.Add(field, "must be a valid email address")
		return value
	}

	at := strings.LastIndex(value, "@")
	if at <= 0 || at == len(value)-1 {
		c.Add(field, "must be a valid email address")
		return value
	}
	domain := value[at+1:]
	// net/mail accepts a bare hostname such as "john@localhost". Requiring a dot
	// and a plausible TLD catches the overwhelmingly common typo of a truncated
	// domain, which would otherwise be stored and then hard-bounce forever.
	if !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") ||
		strings.HasSuffix(domain, ".") || strings.Contains(domain, "..") {
		c.Add(field, "must be a valid email address")
	}
	return value
}

// OptionalText validates an optional free-text field such as company.
func (c *Collector) OptionalText(field string, raw *string, maxLen int) *string {
	if raw == nil {
		return nil
	}
	value := strings.TrimSpace(*raw)
	if value == "" {
		return nil
	}
	if utf8.RuneCountInString(value) > maxLen {
		c.Add(field, "must be at most "+itoa(maxLen)+" characters")
		return nil
	}
	return &value
}

// itoa avoids pulling strconv in for one call site in an error message.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
