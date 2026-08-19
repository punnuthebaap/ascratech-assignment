package model

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrCursorInvalid = errors.New("cursor is malformed")

// Cursor is an opaque keyset pagination position.
type Cursor struct {
	CreatedAt time.Time `json:"t"`
	ID        uuid.UUID `json:"i"`

	// Fingerprint binds the cursor to the query that produced it. Paging with
	// a cursor from a differently-filtered query would silently return results
	// that match neither query; instead we detect it and reject the request.
	Fingerprint string `json:"f"`
}

// EncodeCursor renders a cursor as a URL-safe opaque string.
func EncodeCursor(c Cursor) (string, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeCursor parses an opaque cursor string. Every failure mode collapses to
// ErrCursorInvalid so the caller cannot accidentally surface parser detail.
func DecodeCursor(encoded string) (Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return Cursor{}, ErrCursorInvalid
	}

	var c Cursor
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&c); err != nil {
		return Cursor{}, ErrCursorInvalid
	}
	if c.ID == uuid.Nil || c.CreatedAt.IsZero() {
		return Cursor{}, ErrCursorInvalid
	}
	return c, nil
}
