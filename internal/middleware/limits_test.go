package middleware

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thepunnu/contacts-api/internal/observability"
)

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
}

func requestWithTenant(t *testing.T, tenant string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/contacts", nil)
	req.Header.Set(TenantHeader, tenant)
	return req
}

// tenantAware wraps a handler in the Tenant middleware, which the rate limiter
// depends on for its bucketing key.
func tenantAware(next http.Handler) http.Handler { return Tenant(next) }

// TestRateLimiter_IsolatesTenants is the noisy-neighbour test.
//
// One tenant exhausting its budget must not affect any other tenant. A global
// limiter would fail this, and that failure mode is the most common way a
// multi-tenant system degrades for reasons unrelated to its own capacity.
func TestRateLimiter_IsolatesTenants(t *testing.T) {
	metrics := observability.NewMetrics()
	limiter := RateLimiter(RateLimitConfig{
		RPS: 1, Burst: 3, IdleEviction: time.Minute,
	}, metrics)

	handler := tenantAware(limiter(okHandler()))

	// Exhaust the noisy tenant's burst.
	var noisyLimited int
	for i := 0; i < 10; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, requestWithTenant(t, "noisy-tenant"))
		if rec.Code == http.StatusTooManyRequests {
			noisyLimited++
		}
	}
	if noisyLimited == 0 {
		t.Fatal("the noisy tenant was never rate limited")
	}

	// A quiet tenant must be entirely unaffected.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, requestWithTenant(t, "quiet-tenant"))
	if rec.Code != http.StatusOK {
		t.Errorf("quiet tenant status = %d, want 200 -- one tenant's load is affecting another",
			rec.Code)
	}
}

// TestRateLimiter_SetsRetryAfter checks the header that keeps a rate limit from
// becoming a retry storm. Without it clients guess, and the usual guess is an
// immediate retry.
func TestRateLimiter_SetsRetryAfter(t *testing.T) {
	metrics := observability.NewMetrics()
	limiter := RateLimiter(RateLimitConfig{RPS: 1, Burst: 1}, metrics)
	handler := tenantAware(limiter(okHandler()))

	var limited *httptest.ResponseRecorder
	for i := 0; i < 5; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, requestWithTenant(t, "tenant-123"))
		if rec.Code == http.StatusTooManyRequests {
			limited = rec
			break
		}
	}
	if limited == nil {
		t.Fatal("no request was rate limited")
	}

	if limited.Header().Get("Retry-After") == "" {
		t.Error("a 429 response carries no Retry-After header")
	}
	if !strings.Contains(limited.Body.String(), "RATE_LIMITED") {
		t.Errorf("429 body is not the standard error envelope: %s", limited.Body.String())
	}
}

// TestRateLimiter_RejectsRatherThanQueues verifies that the limiter uses Allow
// and not Wait. Wait would hold a goroutine and a connection while the client
// sits there, converting a rate problem into a memory and connection problem at
// exactly the wrong moment.
func TestRateLimiter_RejectsRatherThanQueues(t *testing.T) {
	metrics := observability.NewMetrics()
	limiter := RateLimiter(RateLimitConfig{RPS: 1, Burst: 1}, metrics)
	handler := tenantAware(limiter(okHandler()))

	start := time.Now()
	for i := 0; i < 20; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, requestWithTenant(t, "tenant-123"))
	}
	elapsed := time.Since(start)

	// At 1 RPS, queueing 20 requests would take roughly 19 seconds. Rejecting
	// them returns immediately.
	if elapsed > 2*time.Second {
		t.Errorf("20 rate-limited requests took %v; the limiter appears to be queueing rather than rejecting",
			elapsed)
	}
}

func TestRateLimiter_ConcurrentAccessIsSafe(t *testing.T) {
	metrics := observability.NewMetrics()
	limiter := RateLimiter(RateLimitConfig{RPS: 100, Burst: 100}, metrics)
	handler := tenantAware(limiter(okHandler()))

	// Many goroutines across many tenants, to shake out a data race in the
	// limiter map under -race.
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, requestWithTenant(t, "tenant-"+string(rune('a'+n%10))))
			}
		}(i)
	}
	wg.Wait()
}

// --- Body limit -------------------------------------------------------------

func TestBodyLimit_RejectsOversizedContentLength(t *testing.T) {
	handler := BodyLimit(100)(okHandler())

	req := httptest.NewRequest(http.MethodPost, "/contacts",
		strings.NewReader(strings.Repeat("x", 500)))
	req.ContentLength = 500

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413", rec.Code)
	}
}

// TestBodyLimit_EnforcesAtTheReader covers the case Content-Length cannot: a
// chunked request whose declared length is absent or a lie.
func TestBodyLimit_EnforcesAtTheReader(t *testing.T) {
	var readErr error
	handler := BodyLimit(100)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 1024)
		for {
			_, err := r.Body.Read(buf)
			if err != nil {
				readErr = err
				break
			}
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/contacts",
		strings.NewReader(strings.Repeat("x", 500)))
	// Content-Length unknown, as with chunked transfer encoding.
	req.ContentLength = -1

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if readErr == nil {
		t.Error("reading past the limit did not fail; the cap is not enforced at the reader")
	}
}

// --- Content type -----------------------------------------------------------

func TestRequireJSON(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string
		wantStatus  int
	}{
		{"plain json", "application/json", `{}`, http.StatusOK},
		{"json with charset", "application/json; charset=utf-8", `{}`, http.StatusOK},
		{"uppercase", "APPLICATION/JSON", `{}`, http.StatusOK},
		// Form content types are allowed by browsers without a CORS preflight,
		// so accepting them would make this endpoint reachable by a
		// cross-origin form post.
		{"form encoded", "application/x-www-form-urlencoded", `a=b`, http.StatusUnsupportedMediaType},
		{"text plain", "text/plain", `{}`, http.StatusUnsupportedMediaType},
		{"multipart", "multipart/form-data; boundary=x", `x`, http.StatusUnsupportedMediaType},
		// A request with no body has nothing to declare.
		{"no body no content type", "", "", http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var body *strings.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			} else {
				body = strings.NewReader("")
			}
			req := httptest.NewRequest(http.MethodPost, "/contacts", body)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			if tc.body == "" {
				req.ContentLength = 0
			}

			rec := httptest.NewRecorder()
			RequireJSON(okHandler()).ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
		})
	}
}

// --- Timeout ----------------------------------------------------------------

// TestTimeout_CancelsHandlerContext is the important property. The point of
// using context.WithTimeout rather than http.TimeoutHandler is that the
// handler's context is actually cancelled, which propagates into pgx and
// releases the database connection. http.TimeoutHandler would leave the handler
// running and its connection held.
func TestTimeout_CancelsHandlerContext(t *testing.T) {
	observed := make(chan error, 1)

	handler := Timeout(50 * time.Millisecond)(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
				observed <- r.Context().Err()
			case <-time.After(2 * time.Second):
				observed <- nil
			}
			w.WriteHeader(http.StatusOK)
		}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/contacts", nil))

	select {
	case err := <-observed:
		if err == nil {
			t.Fatal("the handler context was never cancelled; work would continue holding a DB connection")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the handler")
	}
}

// --- Tenant -----------------------------------------------------------------

func TestTenantMiddleware_PopulatesContext(t *testing.T) {
	var gotTenant string

	handler := Tenant(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant, err := TenantFromContext(r.Context())
		if err != nil {
			t.Errorf("TenantFromContext() error = %v", err)
			return
		}
		gotTenant = tenant.String()
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, requestWithTenant(t, "tenant-123"))

	if gotTenant != "tenant-123" {
		t.Errorf("tenant in context = %q, want %q", gotTenant, "tenant-123")
	}
}

// TestTenantFromContext_FailsClosed covers the wiring mistake: a handler
// registered without the Tenant middleware must produce an error, not a usable
// zero value that would query across every tenant.
func TestTenantFromContext_FailsClosed(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/contacts", nil)

	tenant, err := TenantFromContext(req.Context())
	if err == nil {
		t.Fatal("TenantFromContext() succeeded without the Tenant middleware; " +
			"a missing tenant must fail closed")
	}
	if !tenant.IsZero() {
		t.Error("a failed lookup returned a non-zero tenant")
	}
}

// TestTenantMiddleware_IgnoresRequestBody states the security property
// directly: only the header decides tenancy.
func TestTenantMiddleware_IgnoresRequestBody(t *testing.T) {
	var gotTenant string

	handler := Tenant(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant, _ := TenantFromContext(r.Context())
		gotTenant = tenant.String()
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/contacts",
		strings.NewReader(`{"tenant_id":"victim-tenant","email":"x@y.com"}`))
	req.Header.Set(TenantHeader, "real-tenant")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if gotTenant != "real-tenant" {
		t.Errorf("tenant = %q, want %q -- the request body must never influence tenancy",
			gotTenant, "real-tenant")
	}
}

// TestLoggerRecordsTenantID is a regression test for a bug this code had.
//
// The Logger middleware runs OUTSIDE the Tenant middleware, and context
// propagates inwards only: Tenant calls r.WithContext, producing a new request
// that the outer Logger never sees. Reading the tenant from the outer request's
// context therefore always failed, and every log record was silently missing
// tenant_id -- the field most useful for triaging a multi-tenant incident.
//
// Nothing failed loudly; the field was simply absent. Hence this test.
func TestLoggerRecordsTenantID(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	routeOf := func(*http.Request) string { return "GET /contacts" }

	// Same nesting as the real router: Logger outside, Tenant inside.
	handler := Logger(logger, routeOf)(Tenant(okHandler()))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, requestWithTenant(t, "tenant-abc"))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var record map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &record); err != nil {
		t.Fatalf("log output is not valid JSON: %v\n%s", err, buf.String())
	}

	got, ok := record["tenant_id"]
	if !ok {
		t.Fatalf("log record has no tenant_id field; multi-tenant incidents would be untriageable\n%s",
			buf.String())
	}
	if got != "tenant-abc" {
		t.Errorf("tenant_id = %v, want %q", got, "tenant-abc")
	}
}

// TestLoggerOmitsTenantWhenAbsent confirms the holder does not fabricate a
// value for requests legitimately rejected before a tenant is established.
func TestLoggerOmitsTenantWhenAbsent(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	handler := Logger(logger, func(*http.Request) string { return "GET /contacts" })(
		Tenant(okHandler()))

	// No tenant header: the Tenant middleware rejects with 400.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/contacts", nil))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}

	var record map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &record); err != nil {
		t.Fatalf("log output is not valid JSON: %v", err)
	}
	if _, present := record["tenant_id"]; present {
		t.Errorf("a rejected request logged a tenant_id it never had: %s", buf.String())
	}
	// The request must still be logged, so rejections are visible.
	if record["status"] == nil {
		t.Error("a rejected request produced no log record")
	}
}
