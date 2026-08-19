package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/thepunnu/contacts-api/internal/apierror"
)

// PostgreSQL SQLSTATE codes we classify explicitly.
const (
	sqlStateUniqueViolation     = "23505"
	sqlStateCheckViolation      = "23514"
	sqlStateNotNullViolation    = "23502"
	sqlStateForeignKeyViolation = "23503"
	sqlStateSerializationFail   = "40001"
	sqlStateDeadlockDetected    = "40P01"
	sqlStateQueryCanceled       = "57014"
	sqlStateAdminShutdown       = "57P01"
	sqlStateCrashShutdown       = "57P02"
	sqlStateCannotConnectNow    = "57P03"
	sqlStateTooManyConnections  = "53300"
	sqlStateOutOfMemory         = "53200"
	sqlStateDiskFull            = "53100"
	sqlStateInsufficientRes     = "53000"
	sqlStateConnectionException = "08000"
	sqlStateConnectionFailure   = "08006"
)

// Constraint names, from the migrations. Naming constraints explicitly (rather
// than letting PostgreSQL auto-name them) is what allows a violation to be
// mapped back to a specific business rule and a specific HTTP response.
const (
	constraintContactsTenantEmail = "contacts_tenant_email_key"
	constraintOneActiveJob        = "enrichment_jobs_one_active_per_contact"
)

// ErrNotFound is the "no such row" sentinel. Deliberately not an HTTP error: the service decides whether a missing row means 404, a no-op, or a branch.
var ErrNotFound = errors.New("record not found")

// ErrAlreadyExists signals a unique-constraint conflict on the business key.
var ErrAlreadyExists = errors.New("record already exists")

// classify converts a driver error into a typed application error.
// This is the ONLY place raw database errors are interpreted, and it is what
// keeps SQL text, constraint names and SQLSTATE codes out of client responses.
func classify(op string, err error) error {
	if err == nil {
		return nil
	}

	// Context handling comes first, because a cancelled context surfaces as a
	// driver error and would otherwise be misreported as a database fault.
	if errors.Is(err, context.DeadlineExceeded) {
		return apierror.RequestTimeout().WithInternal(fmt.Errorf("%s: %w", op, err))
	}
	if errors.Is(err, context.Canceled) {
		// 499-style condition. Surfaced as a timeout shape; the middleware
		// recognises client cancellation and avoids writing to a dead socket.
		return apierror.RequestTimeout().WithInternal(fmt.Errorf("%s: %w", op, err))
	}

	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case sqlStateUniqueViolation:
			switch pgErr.ConstraintName {
			case constraintContactsTenantEmail:
				return apierror.ContactAlreadyExists().
					WithInternal(fmt.Errorf("%s: %w", op, err))
			case constraintOneActiveJob:
				// Not an error at the API level: it means a job is already in
				// flight for this contact. The caller resolves it into a replay
				// of the existing job.
				return ErrAlreadyExists
			default:
				return apierror.ContactAlreadyExists().
					WithInternal(fmt.Errorf("%s: unique violation on %s: %w",
						op, pgErr.ConstraintName, err))
			}

		case sqlStateCheckViolation, sqlStateNotNullViolation:
			// Reaching here means application validation and the database
			// disagree -- application validation should have caught it first.
			return apierror.Internal(fmt.Errorf(
				"%s: constraint %q violated -- application validation is incomplete: %w",
				op, pgErr.ConstraintName, err))

		case sqlStateForeignKeyViolation:
			// The referenced row disappeared between our read and our write
			// (for example a contact deleted concurrently). Treat as not found.
			return ErrNotFound

		case sqlStateSerializationFail, sqlStateDeadlockDetected:
			// Transient and genuinely retryable. 503 tells the client to back
			// off and retry rather than treating it as a permanent failure.
			return apierror.ServiceUnavailable(fmt.Errorf("%s: %w", op, err))

		case sqlStateQueryCanceled:
			// statement_timeout fired: the query exceeded its budget.
			return apierror.RequestTimeout().WithInternal(fmt.Errorf("%s: %w", op, err))

		case sqlStateTooManyConnections, sqlStateInsufficientRes,
			sqlStateOutOfMemory, sqlStateDiskFull:
			// The database is saturated. Shedding load with 503 is the correct
			// response: it sheds work rather than queueing more onto a
			// database that is already past its limit.
			return apierror.ServiceUnavailable(fmt.Errorf("%s: %w", op, err))

		case sqlStateAdminShutdown, sqlStateCrashShutdown, sqlStateCannotConnectNow,
			sqlStateConnectionException, sqlStateConnectionFailure:
			// Failover, restart, or a network partition. Transient by nature.
			return apierror.ServiceUnavailable(fmt.Errorf("%s: %w", op, err))
		}

		// An unmapped SQLSTATE. Deliberately a 500: guessing a friendlier
		// status for an error we have not reasoned about would hide real bugs.
		return apierror.Internal(fmt.Errorf("%s: unhandled sqlstate %s: %w",
			op, pgErr.Code, err))
	}

	// Not a PgError at all: connection refused, DNS failure, TLS problem, or a
	// pool acquire timeout. All mean the database is effectively unreachable.
	if isConnectionError(err) {
		return apierror.ServiceUnavailable(fmt.Errorf("%s: %w", op, err))
	}

	return apierror.Internal(fmt.Errorf("%s: %w", op, err))
}

// isConnectionError reports whether an error indicates the database could not
// be reached, as opposed to a query that reached it and failed.
func isConnectionError(err error) bool {
	var connErr *pgconn.ConnectError
	if errors.As(err, &connErr) {
		return true
	}
	// pgxpool returns this when it cannot hand out a connection before the
	// context expires -- pool exhaustion, which is a saturation signal.
	return errors.Is(err, pgx.ErrTxClosed) || errors.Is(err, pgx.ErrTxCommitRollback)
}
