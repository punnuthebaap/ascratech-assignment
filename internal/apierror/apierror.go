// Package apierror defines the single error vocabulary shared by every layer
// of the service, and the one place where an error becomes an HTTP response.
package apierror

import (
	"errors"
	"fmt"
	"net/http"
)

// Code is a stable, machine-readable error identifier. Clients branch on these;
// they are part of the API contract and must not be renamed casually. The
// human-readable message may be reworded freely.
type Code string

const (
	// Client errors.
	CodeInvalidJSON          Code = "INVALID_JSON"
	CodeValidationFailed     Code = "VALIDATION_FAILED"
	CodeMissingTenant        Code = "MISSING_TENANT"
	CodeInvalidTenant        Code = "INVALID_TENANT"
	CodeInvalidID            Code = "INVALID_ID"
	CodeInvalidQueryParam    Code = "INVALID_QUERY_PARAM"
	CodeInvalidCursor        Code = "INVALID_CURSOR"
	CodeContactNotFound      Code = "CONTACT_NOT_FOUND"
	CodeContactAlreadyExists Code = "CONTACT_ALREADY_EXISTS"
	CodePayloadTooLarge      Code = "PAYLOAD_TOO_LARGE"
	CodeUnsupportedMedia     Code = "UNSUPPORTED_MEDIA_TYPE"
	CodeMethodNotAllowed     Code = "METHOD_NOT_ALLOWED"
	CodeRouteNotFound        Code = "ROUTE_NOT_FOUND"

	// Idempotency.
	CodeIdempotencyInProgress Code = "IDEMPOTENCY_KEY_IN_PROGRESS"
	CodeIdempotencyMismatch   Code = "IDEMPOTENCY_KEY_REUSED"
	CodeInvalidIdempotencyKey Code = "INVALID_IDEMPOTENCY_KEY"

	// Load shedding and timeouts.
	CodeRateLimited    Code = "RATE_LIMITED"
	CodeRequestTimeout Code = "REQUEST_TIMEOUT"
	CodeServiceUnavail Code = "SERVICE_UNAVAILABLE"

	// Catch-all. Anything that reaches a client as this code is, by definition,
	// a bug or an unhandled infrastructure fault, and must be alertable.
	CodeInternal Code = "INTERNAL_ERROR"
)

// FieldError is a single field-level validation failure. Returned as a list so
// a client can fix an entire form in one round trip instead of discovering
// problems one at a time.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// Error is the canonical error type carried across layer boundaries.
type Error struct {
	Code    Code
	Message string
	Status  int
	Fields  []FieldError

	// internal is the underlying cause. It is logged, never serialised.
	internal error
}

func (e *Error) Error() string {
	if e.internal != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.internal)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap exposes the internal cause to errors.Is and errors.As for logging and
// for control flow inside the server. It is never reachable from serialisation.
func (e *Error) Unwrap() error { return e.internal }

// WithInternal attaches (or replaces) the internal cause. Returns a copy so a
// package-level sentinel can never be mutated by a caller.
func (e *Error) WithInternal(err error) *Error {
	clone := *e
	clone.internal = err
	return &clone
}

// WithFields attaches field-level validation detail. Returns a copy.
func (e *Error) WithFields(fields ...FieldError) *Error {
	clone := *e
	clone.Fields = fields
	return &clone
}

// New builds an Error. Prefer the constructors below for the common cases.
func New(code Code, status int, message string) *Error {
	return &Error{Code: code, Status: status, Message: message}
}

// Constructors.
// Every one of these produces a message a client can act on that reveals
// nothing about how the service is built.

func InvalidJSON(cause error) *Error {
	return New(CodeInvalidJSON, http.StatusBadRequest,
		"Request body is not valid JSON").WithInternal(cause)
}

func ValidationFailed(fields ...FieldError) *Error {
	return New(CodeValidationFailed, http.StatusUnprocessableEntity,
		"One or more fields are invalid").WithFields(fields...)
}

func MissingTenant() *Error {
	return New(CodeMissingTenant, http.StatusBadRequest,
		"The X-Tenant-ID header is required")
}

func InvalidTenant(cause error) *Error {
	return New(CodeInvalidTenant, http.StatusBadRequest,
		"The X-Tenant-ID header is not a valid tenant identifier").WithInternal(cause)
}

func InvalidID(cause error) *Error {
	return New(CodeInvalidID, http.StatusBadRequest,
		"The contact id in the path is not a valid UUID").WithInternal(cause)
}

func InvalidQueryParam(param, reason string) *Error {
	return New(CodeInvalidQueryParam, http.StatusBadRequest,
		fmt.Sprintf("Query parameter %q is invalid: %s", param, reason))
}

// InvalidCursor deliberately does not explain WHY the cursor is bad. A cursor
// is opaque to clients; detailing its structure invites them to construct their
// own, which would freeze our pagination internals as a public contract.
func InvalidCursor(cause error) *Error {
	return New(CodeInvalidCursor, http.StatusBadRequest,
		"The pagination cursor is invalid or does not match the current query").
		WithInternal(cause)
}

// ContactNotFound covers both "does not exist" and "belongs to another tenant". They must be indistinguishable, or this becomes a cross-tenant existence oracle.
func ContactNotFound() *Error {
	return New(CodeContactNotFound, http.StatusNotFound, "Contact not found")
}

func ContactAlreadyExists() *Error {
	return New(CodeContactAlreadyExists, http.StatusConflict,
		"A contact with this email already exists")
}

func PayloadTooLarge(limit int64) *Error {
	return New(CodePayloadTooLarge, http.StatusRequestEntityTooLarge,
		fmt.Sprintf("Request body exceeds the maximum size of %d bytes", limit))
}

func UnsupportedMediaType() *Error {
	return New(CodeUnsupportedMedia, http.StatusUnsupportedMediaType,
		"Content-Type must be application/json")
}

func InvalidIdempotencyKey(reason string) *Error {
	return New(CodeInvalidIdempotencyKey, http.StatusBadRequest,
		"The Idempotency-Key header is invalid: "+reason)
}

func IdempotencyInProgress() *Error {
	return New(CodeIdempotencyInProgress, http.StatusConflict,
		"A request with this Idempotency-Key is currently being processed; retry shortly")
}

func IdempotencyMismatch() *Error {
	return New(CodeIdempotencyMismatch, http.StatusUnprocessableEntity,
		"This Idempotency-Key was already used with a different request body")
}

func RateLimited() *Error {
	return New(CodeRateLimited, http.StatusTooManyRequests,
		"Rate limit exceeded; slow down and retry after the interval indicated")
}

func RequestTimeout() *Error {
	return New(CodeRequestTimeout, http.StatusGatewayTimeout,
		"The request took too long to process")
}

func MethodNotAllowed() *Error {
	return New(CodeMethodNotAllowed, http.StatusMethodNotAllowed,
		"That HTTP method is not supported on this path")
}

func RouteNotFound() *Error {
	return New(CodeRouteNotFound, http.StatusNotFound, "No such endpoint")
}

// ServiceUnavailable covers the "database is unreachable" class of fault. 503 rather than 500, because the condition is transient and retrying is correct.
func ServiceUnavailable(cause error) *Error {
	return New(CodeServiceUnavail, http.StatusServiceUnavailable,
		"The service is temporarily unable to handle the request; please retry").
		WithInternal(cause)
}

func Internal(cause error) *Error {
	return New(CodeInternal, http.StatusInternalServerError,
		"An unexpected internal error occurred").WithInternal(cause)
}

// From coerces any error into an *Error. Errors that are already *Error pass
// through untouched; everything else becomes a generic 500, which guarantees
// that no unclassified error can ever leak its raw text to a client.
func From(err error) *Error {
	if err == nil {
		return nil
	}
	var apiErr *Error
	if errors.As(err, &apiErr) {
		return apiErr
	}
	return Internal(err)
}
