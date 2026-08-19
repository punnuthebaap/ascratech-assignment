package repository_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/thepunnu/contacts-api/internal/database"
	"github.com/thepunnu/contacts-api/internal/model"
	"github.com/thepunnu/contacts-api/internal/repository"
	"github.com/thepunnu/contacts-api/migrations"
)

// INTEGRATION TESTS -- run against a real PostgreSQL instance.
//
// WHY THESE ARE NOT UNIT TESTS WITH A MOCK. Everything verified here is
// behaviour of PostgreSQL, not of our Go code:
//
//	unique constraints under concurrency, ON CONFLICT DO NOTHING semantics,
//	keyset pagination against a composite index, partial unique indexes,
//	FOR UPDATE SKIP LOCKED, and tenant isolation at the SQL level.
//
// A mock asserting any of these would only prove that we can imagine what
// PostgreSQL does. The concurrency tests in particular are meaningless without
// a real database -- there is no race to lose against a map guarded by a mutex.
//
// They are SKIPPED unless TEST_DATABASE_URL is set, so `go test ./...` works on
// a machine with no database, and `make test` (which passes -short) runs only
// unit tests. `make test-integration` runs everything.

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set; skipping integration test " +
			"(run `make db` then `make test-integration`)")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(pool.Close)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		t.Fatalf("ping test database: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := database.Migrate(ctx, pool, migrations.FS, logger); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}

	// Each test starts from a clean slate. TRUNCATE rather than DELETE because
	// it is far faster and resets the tables outright; CASCADE handles the
	// enrichment_jobs foreign key.
	//
	// This is destructive, which is exactly why TEST_DATABASE_URL is a separate
	// opt-in variable rather than reusing DATABASE_URL -- pointing it at a
	// database with real data would erase it.
	truncate := func() {
		if _, err := pool.Exec(ctx,
			"TRUNCATE contacts, enrichment_jobs, idempotency_keys CASCADE"); err != nil {
			t.Fatalf("truncate test tables: %v", err)
		}
	}
	truncate()
	t.Cleanup(truncate)

	return pool
}

func tenantA(t *testing.T) model.TenantID {
	t.Helper()
	return model.MustParseTenantID("tenant-a")
}

func tenantB(t *testing.T) model.TenantID {
	t.Helper()
	return model.MustParseTenantID("tenant-b")
}

func newContact(first, last, email string) model.NewContactInput {
	return model.NewContactInput{FirstName: first, LastName: last, Email: email}
}

// --- Tenant isolation -------------------------------------------------------

// TestTenantIsolation_GetByID is the breach test. A contact created by one
// tenant must be invisible to another even when the exact id is known.
func TestTenantIsolation_GetByID(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	created, err := repo.Create(ctx, tenantA(t), newContact("Alice", "Anderson", "alice@a.com"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// tenant-a can read its own contact.
	if _, err := repo.GetByID(ctx, tenantA(t), created.ID); err != nil {
		t.Fatalf("owner cannot read its own contact: %v", err)
	}

	// tenant-b knows the id exactly and still must not reach it.
	_, err = repo.GetByID(ctx, tenantB(t), created.ID)
	if !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("TENANT BREACH: tenant-b read tenant-a's contact (err = %v, want ErrNotFound)", err)
	}
}

func TestTenantIsolation_List(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if _, err := repo.Create(ctx, tenantA(t),
			newContact("A", fmt.Sprintf("User%d", i), fmt.Sprintf("a%d@a.com", i))); err != nil {
			t.Fatalf("Create for tenant-a: %v", err)
		}
	}
	for i := 0; i < 3; i++ {
		if _, err := repo.Create(ctx, tenantB(t),
			newContact("B", fmt.Sprintf("User%d", i), fmt.Sprintf("b%d@b.com", i))); err != nil {
			t.Fatalf("Create for tenant-b: %v", err)
		}
	}

	page, err := repo.List(ctx, tenantA(t), repository.ListFilter{Limit: 50})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 5 {
		t.Fatalf("returned %d contacts, want 5", len(page.Items))
	}
	for _, c := range page.Items {
		if c.TenantID.String() != "tenant-a" {
			t.Errorf("TENANT BREACH: list returned a contact owned by %q", c.TenantID.String())
		}
	}
}

// TestTenantIsolation_SaveEnrichment covers the background-worker path, where
// tenant scoping is easiest to overlook because there is no HTTP request.
func TestTenantIsolation_SaveEnrichment(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	created, err := repo.Create(ctx, tenantA(t), newContact("Alice", "Anderson", "alice@a.com"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	err = repo.SaveEnrichment(ctx, tenantB(t), created.ID, []byte(`{"hacked":true}`), time.Now())
	if !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("TENANT BREACH: tenant-b wrote to tenant-a's contact (err = %v)", err)
	}

	// Confirm nothing was written.
	fetched, err := repo.GetByID(ctx, tenantA(t), created.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if fetched.Enrichment != nil {
		t.Errorf("contact was modified by another tenant: %s", fetched.Enrichment)
	}
}

// --- Unique constraint and concurrency --------------------------------------

func TestUniqueEmailPerTenant(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	if _, err := repo.Create(ctx, tenantA(t), newContact("John", "Smith", "john@example.com")); err != nil {
		t.Fatalf("first create: %v", err)
	}

	// Same email, same tenant: rejected.
	_, err := repo.Create(ctx, tenantA(t), newContact("Johnny", "Smythe", "john@example.com"))
	if !errors.Is(err, repository.ErrAlreadyExists) {
		t.Fatalf("duplicate within a tenant: err = %v, want ErrAlreadyExists", err)
	}

	// Same email, DIFFERENT tenant: allowed. This is the per-tenant uniqueness
	// rule, and getting it wrong either breaks legitimate use or leaks the
	// existence of another tenant's contacts.
	if _, err := repo.Create(ctx, tenantB(t), newContact("John", "Smith", "john@example.com")); err != nil {
		t.Fatalf("same email in a different tenant must be allowed, got: %v", err)
	}
}

// TestConcurrentDuplicateCreates is THE concurrency test.
//
// N goroutines attempt to create the same contact simultaneously. Exactly one
// must succeed and the rest must receive a conflict -- and critically, the
// table must end up with exactly ONE row.
//
// A SELECT-then-INSERT implementation fails this: several goroutines observe
// "no such email" before any of them commits, and all of them insert. That is
// precisely why Create relies on ON CONFLICT rather than checking first.
func TestConcurrentDuplicateCreates(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	const attempts = 20

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		succeeded int
		conflicts int
		other     []error
		// A barrier so every goroutine attempts the insert at the same moment,
		// maximising the chance of a genuine race rather than accidental
		// serialisation.
		start = make(chan struct{})
	)

	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			_, err := repo.Create(ctx, tenantA(t),
				newContact("John", "Smith", "race@example.com"))

			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				succeeded++
			case errors.Is(err, repository.ErrAlreadyExists):
				conflicts++
			default:
				other = append(other, err)
			}
		}()
	}

	close(start)
	wg.Wait()

	if len(other) > 0 {
		t.Fatalf("unexpected errors during concurrent creates: %v", other)
	}
	if succeeded != 1 {
		t.Errorf("%d goroutines succeeded, want exactly 1", succeeded)
	}
	if conflicts != attempts-1 {
		t.Errorf("%d conflicts, want %d", conflicts, attempts-1)
	}

	// The decisive assertion: the database holds exactly one row.
	var count int
	if err := pool.QueryRow(ctx,
		"SELECT count(*) FROM contacts WHERE tenant_id = $1 AND email = $2",
		"tenant-a", "race@example.com").Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if count != 1 {
		t.Errorf("DUPLICATE ROWS: table contains %d rows, want exactly 1", count)
	}
}

// TestEmailCaseIsNormalised confirms the database CHECK backs up the
// application's normalisation, so casing cannot be used to create duplicates.
func TestEmailCaseIsNormalised(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	// Bypass the repository and application validation entirely, writing
	// directly to the table. The CHECK constraint must still refuse it.
	_, err := pool.Exec(ctx,
		`INSERT INTO contacts (id, tenant_id, first_name, last_name, email)
		 VALUES ($1, 'tenant-a', 'John', 'Smith', 'John@EXAMPLE.com')`,
		uuid.New())
	if err == nil {
		t.Fatal("database accepted a non-normalised email; " +
			"the contacts_email_normalised CHECK is not protecting the unique index")
	}
}

// --- Pagination -------------------------------------------------------------

// TestKeysetPagination_WalksEveryRowExactlyOnce is the correctness property
// that matters: pagination must be a partition of the result set, with no row
// skipped and no row repeated.
func TestKeysetPagination_WalksEveryRowExactlyOnce(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	const total = 47
	for i := 0; i < total; i++ {
		if _, err := repo.Create(ctx, tenantA(t),
			newContact("User", fmt.Sprintf("N%d", i), fmt.Sprintf("user%d@a.com", i))); err != nil {
			t.Fatalf("seed contact %d: %v", i, err)
		}
	}

	seen := make(map[uuid.UUID]int)
	filter := repository.ListFilter{Limit: 10}
	pages := 0

	for {
		page, err := repo.List(ctx, tenantA(t), filter)
		if err != nil {
			t.Fatalf("List page %d: %v", pages, err)
		}
		pages++

		for _, c := range page.Items {
			seen[c.ID]++
		}
		if !page.HasMore {
			break
		}

		cursor, err := model.DecodeCursor(page.NextCursor)
		if err != nil {
			t.Fatalf("decode next cursor: %v", err)
		}
		filter.Cursor = &cursor

		if pages > 20 {
			t.Fatal("pagination did not terminate; the cursor is not advancing")
		}
	}

	if len(seen) != total {
		t.Errorf("saw %d distinct contacts across %d pages, want %d", len(seen), pages, total)
	}
	for id, count := range seen {
		if count != 1 {
			t.Errorf("contact %s was returned %d times; pages must not overlap", id, count)
		}
	}
}

// TestKeysetPagination_StableUnderConcurrentInserts is the property OFFSET
// pagination cannot provide.
//
// Rows are inserted between page reads. With OFFSET, the new rows shift every
// subsequent row's position, so the client would see duplicates and miss rows.
// With keyset, the client's position is anchored to a value in the sort order,
// so the rows it already passed are unaffected.
func TestKeysetPagination_StableUnderConcurrentInserts(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	for i := 0; i < 30; i++ {
		if _, err := repo.Create(ctx, tenantA(t),
			newContact("Orig", fmt.Sprintf("N%d", i), fmt.Sprintf("orig%d@a.com", i))); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	filter := repository.ListFilter{Limit: 10}
	firstPage, err := repo.List(ctx, tenantA(t), filter)
	if err != nil {
		t.Fatalf("first page: %v", err)
	}

	// Insert NEW rows. Because ordering is created_at DESC, these sort ahead of
	// everything the client has seen -- the exact situation that breaks OFFSET.
	for i := 0; i < 10; i++ {
		if _, err := repo.Create(ctx, tenantA(t),
			newContact("New", fmt.Sprintf("N%d", i), fmt.Sprintf("new%d@a.com", i))); err != nil {
			t.Fatalf("concurrent insert: %v", err)
		}
	}

	cursor, err := model.DecodeCursor(firstPage.NextCursor)
	if err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	filter.Cursor = &cursor

	secondPage, err := repo.List(ctx, tenantA(t), filter)
	if err != nil {
		t.Fatalf("second page: %v", err)
	}

	firstPageIDs := make(map[uuid.UUID]bool, len(firstPage.Items))
	for _, c := range firstPage.Items {
		firstPageIDs[c.ID] = true
	}
	for _, c := range secondPage.Items {
		if firstPageIDs[c.ID] {
			t.Errorf("contact %s appeared on both pages despite concurrent inserts", c.ID)
		}
		// None of the newly inserted rows may appear after the cursor, because
		// they sort ahead of it.
		if c.FirstName == "New" {
			t.Errorf("a row inserted after paging began leaked into a later page: %s", c.Email)
		}
	}
}

func TestList_FilterByStatus(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	created, err := repo.Create(ctx, tenantA(t), newContact("Alice", "A", "alice@a.com"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := repo.Create(ctx, tenantA(t), newContact("Bob", "B", "bob@a.com")); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if _, err := pool.Exec(ctx,
		"UPDATE contacts SET status = 'archived' WHERE id = $1", created.ID); err != nil {
		t.Fatalf("archive contact: %v", err)
	}

	archived := model.ContactStatusArchived
	page, err := repo.List(ctx, tenantA(t), repository.ListFilter{
		Limit: 50, Status: &archived,
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != created.ID {
		t.Errorf("status filter returned %d contacts, want exactly the archived one", len(page.Items))
	}
}

func TestList_Search(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	if _, err := repo.Create(ctx, tenantA(t),
		model.NewContactInput{
			FirstName: "Alice", LastName: "Anderson",
			Email: "alice@acme.com", Company: strPtr("Acme Corp"),
		}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := repo.Create(ctx, tenantA(t),
		newContact("Bob", "Brown", "bob@globex.com")); err != nil {
		t.Fatalf("Create: %v", err)
	}

	for _, term := range []string{"alice", "anderson", "acme", "ALICE"} {
		t.Run(term, func(t *testing.T) {
			page, err := repo.List(ctx, tenantA(t), repository.ListFilter{Limit: 50, Search: term})
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(page.Items) != 1 {
				t.Errorf("search %q returned %d results, want 1", term, len(page.Items))
			}
		})
	}
}

// TestSearchIsTenantScoped verifies that search does not become a hole in the
// isolation boundary.
func TestSearchIsTenantScoped(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	if _, err := repo.Create(ctx, tenantA(t),
		newContact("Secret", "Person", "secret@a.com")); err != nil {
		t.Fatalf("Create: %v", err)
	}

	page, err := repo.List(ctx, tenantB(t), repository.ListFilter{Limit: 50, Search: "secret"})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 0 {
		t.Errorf("TENANT BREACH: search returned %d of another tenant's contacts", len(page.Items))
	}
}

// --- Enrichment queue -------------------------------------------------------

// TestEnqueue_DeduplicatesConcurrentRequests verifies the partial unique index.
// Many simultaneous enrich requests for one contact must produce exactly ONE
// job.
func TestEnqueue_DeduplicatesConcurrentRequests(t *testing.T) {
	pool := testPool(t)
	contactRepo := repository.NewContactRepository(pool)
	jobRepo := repository.NewEnrichmentJobRepository(pool)
	ctx := context.Background()

	contact, err := contactRepo.Create(ctx, tenantA(t), newContact("John", "Smith", "john@a.com"))
	if err != nil {
		t.Fatalf("Create contact: %v", err)
	}

	const attempts = 15
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		created int
		jobIDs  = make(map[uuid.UUID]bool)
		errs    []error
		start   = make(chan struct{})
	)

	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			job, wasCreated, err := jobRepo.Enqueue(ctx, tenantA(t), contact.ID, 5)

			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if wasCreated {
				created++
			}
			jobIDs[job.ID] = true
		}()
	}

	close(start)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("errors during concurrent enqueue: %v", errs)
	}
	if created != 1 {
		t.Errorf("%d enqueues reported creating a job, want exactly 1", created)
	}
	// Every caller must have been handed the SAME job.
	if len(jobIDs) != 1 {
		t.Errorf("callers saw %d distinct jobs, want 1", len(jobIDs))
	}

	var count int
	if err := pool.QueryRow(ctx,
		"SELECT count(*) FROM enrichment_jobs WHERE contact_id = $1", contact.ID).Scan(&count); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if count != 1 {
		t.Errorf("DUPLICATE JOBS: %d rows exist for one contact, want 1", count)
	}
}

// TestClaim_SkipLockedGivesDisjointBatches verifies that concurrent workers do
// not claim the same job. If SKIP LOCKED were missing or the claim were split
// into SELECT-then-UPDATE, two workers could run the same job -- doing the work
// twice and burning provider quota.
func TestClaim_SkipLockedGivesDisjointBatches(t *testing.T) {
	pool := testPool(t)
	contactRepo := repository.NewContactRepository(pool)
	jobRepo := repository.NewEnrichmentJobRepository(pool)
	ctx := context.Background()

	const jobCount = 30
	for i := 0; i < jobCount; i++ {
		contact, err := contactRepo.Create(ctx, tenantA(t),
			newContact("User", fmt.Sprintf("N%d", i), fmt.Sprintf("user%d@a.com", i)))
		if err != nil {
			t.Fatalf("seed contact: %v", err)
		}
		if _, _, err := jobRepo.Enqueue(ctx, tenantA(t), contact.ID, 5); err != nil {
			t.Fatalf("seed job: %v", err)
		}
	}

	const workers = 5
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		claimed = make(map[uuid.UUID]string)
		dupes   []uuid.UUID
		start   = make(chan struct{})
	)

	for w := 0; w < workers; w++ {
		workerID := fmt.Sprintf("worker-%d", w)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			jobs, err := jobRepo.Claim(ctx, workerID, 10, time.Minute)
			if err != nil {
				t.Errorf("Claim for %s: %v", workerID, err)
				return
			}

			mu.Lock()
			defer mu.Unlock()
			for _, job := range jobs {
				if previous, seen := claimed[job.ID]; seen {
					t.Errorf("job %s claimed by both %s and %s", job.ID, previous, workerID)
					dupes = append(dupes, job.ID)
				}
				claimed[job.ID] = workerID
			}
		}()
	}

	close(start)
	wg.Wait()

	if len(dupes) > 0 {
		t.Fatalf("DUPLICATE CLAIMS: %d jobs were claimed by more than one worker", len(dupes))
	}
	// 5 workers x batch 10 against 30 jobs: all 30 should be taken.
	if len(claimed) != jobCount {
		t.Errorf("claimed %d jobs in total, want %d", len(claimed), jobCount)
	}
}

// TestReapExpiredLeases covers worker-crash recovery. Without the reaper, a job
// held by a dead worker stays `running` forever and, because of the partial
// unique index, blocks the contact from ever being enriched again.
func TestReapExpiredLeases(t *testing.T) {
	pool := testPool(t)
	contactRepo := repository.NewContactRepository(pool)
	jobRepo := repository.NewEnrichmentJobRepository(pool)
	ctx := context.Background()

	contact, err := contactRepo.Create(ctx, tenantA(t), newContact("John", "Smith", "john@a.com"))
	if err != nil {
		t.Fatalf("Create contact: %v", err)
	}
	if _, _, err := jobRepo.Enqueue(ctx, tenantA(t), contact.ID, 5); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	jobs, err := jobRepo.Claim(ctx, "doomed-worker", 10, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}

	// Simulate a worker that died: backdate its lease so it is expired.
	if _, err := pool.Exec(ctx,
		"UPDATE enrichment_jobs SET locked_at = now() - interval '10 minutes' WHERE id = $1",
		jobs[0].ID); err != nil {
		t.Fatalf("backdate lease: %v", err)
	}

	reaped, err := jobRepo.ReapExpiredLeases(ctx, time.Minute)
	if err != nil {
		t.Fatalf("ReapExpiredLeases: %v", err)
	}
	if reaped != 1 {
		t.Errorf("reaped %d jobs, want 1", reaped)
	}

	// The job must be claimable again -- work delayed, not lost.
	reclaimed, err := jobRepo.Claim(ctx, "healthy-worker", 10, time.Minute)
	if err != nil {
		t.Fatalf("re-Claim: %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].ID != jobs[0].ID {
		t.Error("the abandoned job was not returned to the queue")
	}
}

// TestEnqueueAfterCompletionIsAllowed confirms the unique index is PARTIAL: a
// contact must be re-enrichable once its previous job has finished.
func TestEnqueueAfterCompletionIsAllowed(t *testing.T) {
	pool := testPool(t)
	contactRepo := repository.NewContactRepository(pool)
	jobRepo := repository.NewEnrichmentJobRepository(pool)
	ctx := context.Background()

	contact, err := contactRepo.Create(ctx, tenantA(t), newContact("John", "Smith", "john@a.com"))
	if err != nil {
		t.Fatalf("Create contact: %v", err)
	}

	first, _, err := jobRepo.Enqueue(ctx, tenantA(t), contact.ID, 5)
	if err != nil {
		t.Fatalf("first Enqueue: %v", err)
	}

	claimed, err := jobRepo.Claim(ctx, "worker-1", 10, time.Minute)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim: %v (got %d jobs)", err, len(claimed))
	}
	if err := jobRepo.MarkSucceeded(ctx, first.ID, "worker-1"); err != nil {
		t.Fatalf("MarkSucceeded: %v", err)
	}

	second, created, err := jobRepo.Enqueue(ctx, tenantA(t), contact.ID, 5)
	if err != nil {
		t.Fatalf("second Enqueue: %v", err)
	}
	if !created {
		t.Error("re-enrichment after completion was deduplicated; the unique index is not partial")
	}
	if second.ID == first.ID {
		t.Error("want a new job for the second enrichment request")
	}
}

// TestJobFencingPreventsStaleWorkerWrites verifies the locked_by predicate: a
// worker whose lease expired must not be able to stamp a result over a job that
// another worker has since taken over.
func TestJobFencingPreventsStaleWorkerWrites(t *testing.T) {
	pool := testPool(t)
	contactRepo := repository.NewContactRepository(pool)
	jobRepo := repository.NewEnrichmentJobRepository(pool)
	ctx := context.Background()

	contact, err := contactRepo.Create(ctx, tenantA(t), newContact("John", "Smith", "john@a.com"))
	if err != nil {
		t.Fatalf("Create contact: %v", err)
	}
	job, _, err := jobRepo.Enqueue(ctx, tenantA(t), contact.ID, 5)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := jobRepo.Claim(ctx, "worker-1", 10, time.Minute); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	// A different worker must not be able to complete a job it does not hold.
	err = jobRepo.MarkSucceeded(ctx, job.ID, "worker-2-imposter")
	if !errors.Is(err, repository.ErrNotFound) {
		t.Errorf("a worker completed a job it does not hold (err = %v)", err)
	}
}

// --- Idempotency ------------------------------------------------------------

func TestIdempotencyKeysAreTenantScoped(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewIdempotencyRepository(pool)
	ctx := context.Background()

	const (
		endpoint = "POST /contacts"
		key      = "shared-key-000001"
	)

	_, claimed, err := repo.Claim(ctx, tenantA(t), endpoint, key, "fingerprint-a", time.Hour)
	if err != nil {
		t.Fatalf("tenant-a Claim: %v", err)
	}
	if !claimed {
		t.Fatal("tenant-a did not obtain the key")
	}

	// The same key from a different tenant must be independently claimable.
	_, claimed, err = repo.Claim(ctx, tenantB(t), endpoint, key, "fingerprint-b", time.Hour)
	if err != nil {
		t.Fatalf("tenant-b Claim: %v", err)
	}
	if !claimed {
		t.Error("TENANT BREACH: tenant-b was blocked by tenant-a's idempotency key")
	}
}

func TestIdempotencyReplayAndRelease(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewIdempotencyRepository(pool)
	ctx := context.Background()

	const (
		endpoint = "POST /contacts"
		key      = "replay-key-000001"
	)

	if _, claimed, err := repo.Claim(ctx, tenantA(t), endpoint, key, "fp", time.Hour); err != nil || !claimed {
		t.Fatalf("initial Claim: claimed = %v, err = %v", claimed, err)
	}

	// A second claim while in progress must report the existing record.
	record, claimed, err := repo.Claim(ctx, tenantA(t), endpoint, key, "fp", time.Hour)
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if claimed {
		t.Fatal("the same key was claimed twice")
	}
	if record.State != repository.IdempotencyInProgress {
		t.Errorf("state = %q, want in_progress", record.State)
	}

	if err := repo.Complete(ctx, tenantA(t), endpoint, key, 201, []byte(`{"id":"x"}`)); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	record, _, err = repo.Claim(ctx, tenantA(t), endpoint, key, "fp", time.Hour)
	if err != nil {
		t.Fatalf("Claim after completion: %v", err)
	}
	if record.State != repository.IdempotencyCompleted || record.ResponseStatus != 201 {
		t.Errorf("stored response not replayable: %+v", record)
	}

	// Release must free a key so a retry after a transient failure is not
	// locked out for the whole TTL.
	const releaseKey = "release-key-00001"
	if _, claimed, err := repo.Claim(ctx, tenantA(t), endpoint, releaseKey, "fp", time.Hour); err != nil || !claimed {
		t.Fatalf("claim for release test: %v", err)
	}
	if err := repo.Release(ctx, tenantA(t), endpoint, releaseKey); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, claimed, err := repo.Claim(ctx, tenantA(t), endpoint, releaseKey, "fp", time.Hour); err != nil || !claimed {
		t.Error("a released key could not be re-claimed; retries would be blocked until the TTL expired")
	}
}

func strPtr(s string) *string { return &s }

// TestSearchEscapesLikeMetacharacters is a regression test.
//
// Before the fix, the search term was interpolated into a LIKE pattern without
// escaping, so a caller searching for "50%" had their % treated as a wildcard
// and got silently wrong results. Worse, a term of "%" alone matched every row
// in the tenant -- exactly the unbounded scan the minimum-length rule exists to
// prevent.
//
// This was never an injection risk (the term is bound as a parameter), but it
// was a correctness bug that would have surfaced as "search is broken for
// certain inputs" and been very awkward to track down.
func TestSearchEscapesLikeMetacharacters(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewContactRepository(pool)
	ctx := context.Background()

	// One contact whose company genuinely contains a percent sign...
	if _, err := repo.Create(ctx, tenantA(t), model.NewContactInput{
		FirstName: "Percy", LastName: "Cent",
		Email: "percy@a.com", Company: strPtr("Save 50% Ltd"),
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	// ...and several that do not.
	for i := 0; i < 5; i++ {
		if _, err := repo.Create(ctx, tenantA(t),
			newContact("Other", fmt.Sprintf("N%d", i), fmt.Sprintf("other%d@a.com", i))); err != nil {
			t.Fatalf("Create: %v", err)
		}
	}

	t.Run("wildcard is treated as a literal character", func(t *testing.T) {
		// Escaped, "%" matches only the row whose company genuinely contains a
		// percent sign. UNESCAPED it would be a bare wildcard and match all six
		// contacts in the tenant -- so the count is what distinguishes correct
		// escaping from the bug.
		page, err := repo.List(ctx, tenantA(t), repository.ListFilter{Limit: 50, Search: "%"})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(page.Items) != 1 {
			t.Errorf("search %q returned %d rows, want 1 (only the company containing a literal %%); "+
				"6 would mean the wildcard was not escaped", "%", len(page.Items))
		}
		if len(page.Items) == 1 && page.Items[0].Email != "percy@a.com" {
			t.Errorf("matched %q, want the contact whose company contains a percent sign",
				page.Items[0].Email)
		}
	})

	t.Run("underscore is literal", func(t *testing.T) {
		// Unescaped, "_" matches any single character and would hit rows like
		// "other0@a.com".
		page, err := repo.List(ctx, tenantA(t), repository.ListFilter{Limit: 50, Search: "th_r"})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(page.Items) != 0 {
			t.Errorf("search %q returned %d rows; the underscore was treated as a wildcard",
				"th_r", len(page.Items))
		}
	})

	t.Run("literal percent still matches", func(t *testing.T) {
		// Escaping must not break searching for a real percent sign.
		page, err := repo.List(ctx, tenantA(t), repository.ListFilter{Limit: 50, Search: "50%"})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(page.Items) != 1 {
			t.Errorf("search %q returned %d rows, want the one company containing it",
				"50%", len(page.Items))
		}
	})
}
