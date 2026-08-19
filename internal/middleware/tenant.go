package middleware

import (
	"context"
	"errors"
	"net/http"

	"github.com/thepunnu/contacts-api/internal/apierror"
	"github.com/thepunnu/contacts-api/internal/model"
)

// TenantHeader is the header carrying tenant identity.
const TenantHeader = "X-Tenant-ID"

type tenantCtxKey struct{}

// Tenant extracts and validates tenant identity, rejecting the request if it is
// missing or malformed.
func Tenant(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get(TenantHeader)
		if raw == "" {
			writeError(w, r, apierror.MissingTenant())
			return
		}

		tenant, err := model.ParseTenantID(raw)
		if err != nil {
			// Distinguish absent from malformed: an empty-after-trim header is
			// a missing tenant, which is a different client mistake from a
			// tenant id containing illegal characters.
			if errors.Is(err, model.ErrTenantMissing) {
				writeError(w, r, apierror.MissingTenant())
				return
			}
			// The rejected value is NOT echoed back. A caller-controlled string
			// reflected into a response is a reflection vector, and it would
			// also land in logs and dashboards unsanitised.
			writeError(w, r, apierror.InvalidTenant(err))
			return
		}

		ctx := context.WithValue(r.Context(), tenantCtxKey{}, tenant)

		// Publish the tenant back to any OUTER middleware that is holding a
		// slot for it -- the request logger, specifically.
		if holder, ok := r.Context().Value(tenantHolderKey{}).(*tenantHolder); ok {
			holder.tenant = tenant
			holder.present = true
		}

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// tenantHolder is a mutable slot an outer middleware installs so an inner one
// can hand a value back out.
type tenantHolder struct {
	tenant  model.TenantID
	present bool
}

type tenantHolderKey struct{}

// withTenantHolder installs a slot for the Tenant middleware to fill.
func withTenantHolder(ctx context.Context) (context.Context, *tenantHolder) {
	holder := &tenantHolder{}
	return context.WithValue(ctx, tenantHolderKey{}, holder), holder
}

// TenantFromContext returns the tenant established by the Tenant middleware.
func TenantFromContext(ctx context.Context) (model.TenantID, error) {
	tenant, ok := ctx.Value(tenantCtxKey{}).(model.TenantID)
	if !ok || tenant.IsZero() {
		return model.TenantID{}, apierror.Internal(errors.New(
			"tenant missing from request context: the Tenant middleware is not " +
				"installed on this route -- this is a wiring bug, not a client error"))
	}
	return tenant, nil
}
