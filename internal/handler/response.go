// Package handler is the HTTP transport layer.
// Its only job is translation: HTTP request -> domain command, domain result ->
// HTTP response, domain error -> HTTP status. There is no business logic here.
package handler

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/observability"
)

// errorEnvelope is the single error shape every failure uses, on every
// endpoint, for every status code.
type errorEnvelope struct {
	Error     errorBody `json:"error"`
	RequestID string    `json:"request_id,omitempty"`
}

type errorBody struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Fields  []fieldError `json:"fields,omitempty"`
}

type fieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// writeJSON serialises a payload with the given status.
func writeJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		observability.LoggerFromContext(r.Context()).Error(
			"failed to marshal response payload", slog.Any("error", err))
		writeError(w, r, apierror.Internal(err))
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)

	if _, err := w.Write(body); err != nil {
		// The client disconnected mid-write. Nothing can be done about the
		// response now, and it is not a server fault, so it is logged at debug.
		observability.LoggerFromContext(r.Context()).Debug(
			"failed to write response body", slog.Any("error", err))
	}
}

// writeError renders an error response and logs the internal cause.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	apiErr := apierror.From(err)
	logger := observability.LoggerFromContext(r.Context())

	// 5xx is a server fault and must be loud. 4xx is the client being told it
	// is wrong; logging that at error level would drown real incidents in
	// routine validation noise and make error-rate alerts meaningless.
	if apiErr.Status >= 500 {
		logger.Error("request failed with server error",
			slog.String("error_code", string(apiErr.Code)),
			slog.Int("status", apiErr.Status),
			// The FULL error, including the wrapped internal cause.
			slog.Any("error", err))
	} else {
		logger.Debug("request failed with client error",
			slog.String("error_code", string(apiErr.Code)),
			slog.Int("status", apiErr.Status),
			slog.Any("error", err))
	}

	envelope := errorEnvelope{
		Error: errorBody{
			Code:    string(apiErr.Code),
			Message: apiErr.Message,
		},
		RequestID: observability.RequestIDFromContext(r.Context()),
	}
	for _, f := range apiErr.Fields {
		envelope.Error.Fields = append(envelope.Error.Fields,
			fieldError{Field: f.Field, Message: f.Message})
	}

	body, marshalErr := json.Marshal(envelope)
	if marshalErr != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(
			`{"error":{"code":"INTERNAL_ERROR","message":"An unexpected internal error occurred"}}`))
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(apiErr.Status)
	_, _ = w.Write(body)
}

// readAllLimited drains the request body.
func readAllLimited(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, io.EOF
	}
	return io.ReadAll(r.Body)
}

// decodeJSONBytes strictly decodes an already-buffered JSON body.
func decodeJSONBytes(body []byte, dst any) error {
	if len(body) == 0 {
		return apierror.InvalidJSON(errors.New("request body is empty"))
	}

	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(dst); err != nil {
		return translateDecodeError(err)
	}

	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return apierror.InvalidJSON(errors.New("body must contain a single JSON object"))
	}
	return nil
}

// translateDecodeError converts a decoder error into a client-safe message.
func translateDecodeError(err error) error {
	var (
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
		maxErr    *http.MaxBytesError
	)

	switch {
	case errors.As(err, &maxErr):
		// Raised by http.MaxBytesReader from the BodyLimit middleware.
		return apierror.PayloadTooLarge(maxErr.Limit)

	case errors.As(err, &syntaxErr):
		return apierror.InvalidJSON(fmt.Errorf(
			"malformed JSON at byte offset %d", syntaxErr.Offset))

	case errors.As(err, &typeErr):
		return apierror.ValidationFailed(apierror.FieldError{
			Field:   typeErr.Field,
			Message: fmt.Sprintf("must be of type %s", typeErr.Type.String()),
		})

	case errors.Is(err, io.EOF):
		return apierror.InvalidJSON(errors.New("request body is empty"))

	case errors.Is(err, io.ErrUnexpectedEOF):
		return apierror.InvalidJSON(errors.New("request body ended unexpectedly"))

	case strings.HasPrefix(err.Error(), "json: unknown field "):
		field := strings.TrimPrefix(err.Error(), "json: unknown field ")
		field = strings.Trim(field, `"`)
		return apierror.ValidationFailed(apierror.FieldError{
			Field:   field,
			Message: "unknown field",
		})

	default:
		return apierror.InvalidJSON(err)
	}
}
