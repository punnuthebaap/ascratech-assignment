package repository

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestNoUnscopedTenantQueries is a STATIC GUARD, not a behavioural test.
//
// Every other tenant-isolation defence in this codebase protects against a
// mistake that exists today. This one protects against a mistake that has not
// been made yet: a future developer -- reasonably, under deadline -- adding
//
//	SELECT * FROM contacts WHERE id = $1
//
// to fix a bug, without the tenant predicate. That query compiles, passes code
// review if the reviewer is tired, and silently serves one tenant's data to
// another. It is the single highest-severity defect this system can have, and
// no amount of care reliably prevents it.
//
// So it is made mechanical: this test reads the repository source and fails if
// any statement touching a tenant-owned table lacks a tenant_id predicate. CI
// then blocks the merge.
//
// The check is a heuristic over source text, not a SQL parser -- it can be
// defeated by someone determined to defeat it. That is fine. It is aimed at
// accidents, and accidents are what actually cause breaches.
func TestNoUnscopedTenantQueries(t *testing.T) {
	// Tables whose rows belong to exactly one tenant.
	tenantOwnedTables := []string{"contacts", "idempotency_keys"}

	// Statements deliberately exempted, with the reason each is safe. Anything
	// added here should require a conversation, which is the point of listing
	// them explicitly rather than silently skipping.
	allowedUnscoped := map[string]string{
		// The worker claim query is intentionally cross-tenant: one shared
		// worker pool drains every tenant's jobs from a single queue. It is
		// unreachable from any HTTP path, it returns jobs rather than contacts,
		// and each job carries the tenant_id the worker then scopes by.
		"enrichment_jobs.Claim": "shared worker pool drains all tenants by design",
		"enrichment_jobs.Reap":  "lease recovery is a fleet-wide operation",
		"enrichment_jobs.Queue": "queue depth is an aggregate operational metric",
	}

	files := []string{"contact.go", "enrichment_job.go", "idempotency.go"}

	for _, filename := range files {
		source, err := os.ReadFile(filename)
		if err != nil {
			t.Fatalf("read %s: %v", filename, err)
		}

		for _, stmt := range extractSQLStatements(string(source)) {
			if !mentionsAnyTable(stmt.sql, tenantOwnedTables) {
				continue
			}
			if strings.Contains(stmt.sql, "tenant_id") {
				continue
			}
			if reason, ok := lookupAllowance(stmt.context, allowedUnscoped); ok {
				t.Logf("allowing unscoped query in %s (%s)", stmt.context, reason)
				continue
			}

			t.Errorf(`TENANT ISOLATION VIOLATION in %s

A SQL statement touches a tenant-owned table without a tenant_id predicate:

%s

Every query against %v must be scoped by tenant. Add "AND tenant_id = $n" and
bind the caller's model.TenantID. If this query genuinely must span tenants,
add it to allowedUnscoped in this test with a written justification.`,
				filename, indent(stmt.sql), tenantOwnedTables)
		}
	}
}

type sqlStatement struct {
	sql     string
	context string
}

// sqlLiteral matches Go raw string literals, which is how every query in this
// package is written.
var sqlLiteral = regexp.MustCompile("(?s)`([^`]*)`")

// sqlVerb detects a literal that is actually a SQL statement rather than an
// ordinary backtick string.
var sqlVerb = regexp.MustCompile(`(?i)\b(SELECT|INSERT|UPDATE|DELETE)\b`)

func extractSQLStatements(source string) []sqlStatement {
	var statements []sqlStatement

	for _, match := range sqlLiteral.FindAllStringSubmatchIndex(source, -1) {
		body := source[match[2]:match[3]]
		if !sqlVerb.MatchString(body) {
			continue
		}
		statements = append(statements, sqlStatement{
			sql:     body,
			context: nearestOperationName(source[:match[0]]),
		})
	}
	return statements
}

// classifyCall matches the classify("contacts.Create", ...) calls that label
// every query, giving each statement a stable name to report and to exempt.
var classifyCall = regexp.MustCompile(`classify\("([a-z_]+\.[A-Za-z]+)`)

func nearestOperationName(before string) string {
	matches := classifyCall.FindAllStringSubmatch(before, -1)
	if len(matches) == 0 {
		return "unknown"
	}
	return matches[len(matches)-1][1]
}

func mentionsAnyTable(sql string, tables []string) bool {
	lower := strings.ToLower(sql)
	for _, table := range tables {
		// Look for the table in a position where it is genuinely the target of
		// a statement, rather than merely a word appearing in a comment.
		for _, keyword := range []string{"from " + table, "into " + table, "update " + table, "join " + table} {
			if strings.Contains(lower, keyword) {
				return true
			}
		}
	}
	return false
}

func lookupAllowance(context string, allowed map[string]string) (string, bool) {
	for prefix, reason := range allowed {
		if strings.HasPrefix(context, prefix) {
			return reason, true
		}
	}
	return "", false
}

func indent(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for i := range lines {
		lines[i] = "    " + strings.TrimSpace(lines[i])
	}
	return strings.Join(lines, "\n")
}

// TestGuardDetectsViolations verifies that the guard above can actually fail.
//
// A guard test that passes unconditionally is worse than no guard: it provides
// the appearance of protection while detecting nothing, and nobody discovers
// that until after a breach. These cases feed synthetic source through the same
// detection path and assert the outcome, so the guard's own logic is covered.
func TestGuardDetectsViolations(t *testing.T) {
	tenantOwned := []string{"contacts", "idempotency_keys"}

	tests := []struct {
		name          string
		source        string
		wantViolation bool
	}{
		{
			name:          "unscoped select is caught",
			source:        "const q = `SELECT id FROM contacts WHERE id = $1`",
			wantViolation: true,
		},
		{
			name:          "unscoped update is caught",
			source:        "const q = `UPDATE contacts SET status = $2 WHERE id = $1`",
			wantViolation: true,
		},
		{
			name:          "unscoped delete is caught",
			source:        "const q = `DELETE FROM idempotency_keys WHERE idempotency_key = $1`",
			wantViolation: true,
		},
		{
			name:          "unscoped insert is caught",
			source:        "const q = `INSERT INTO contacts (id, email) VALUES ($1, $2)`",
			wantViolation: true,
		},
		{
			name:          "tenant-scoped select passes",
			source:        "const q = `SELECT id FROM contacts WHERE id = $1 AND tenant_id = $2`",
			wantViolation: false,
		},
		{
			name:          "non-SQL backtick string is ignored",
			source:        "const help = `pass the contacts flag`",
			wantViolation: false,
		},
		{
			name:          "query against a non-tenant table is ignored",
			source:        "const q = `SELECT version FROM schema_migrations`",
			wantViolation: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var found bool
			for _, stmt := range extractSQLStatements(tc.source) {
				if mentionsAnyTable(stmt.sql, tenantOwned) && !strings.Contains(stmt.sql, "tenant_id") {
					found = true
				}
			}
			if found != tc.wantViolation {
				t.Errorf("violation detected = %v, want %v\nsource: %s",
					found, tc.wantViolation, tc.source)
			}
		})
	}
}
