# Contacts API

A small, multi-tenant contacts service in Go and PostgreSQL, with asynchronous
enrichment.

Three endpoints — `POST /contacts`, `GET /contacts`, `POST /contacts/:id/enrich`
— built as if they were going into production: tenant isolation enforced
structurally, race-free writes, keyset pagination, a durable job queue with
retries, and an error model that never leaks internals.

---

## Quick start

```bash
git clone <repo> && cd branch-assignment
docker compose up --build
```

That is the whole setup. PostgreSQL starts, the API waits for it to be *healthy*
(not merely listening), migrations run automatically at startup, and the service
comes up on `:8080` with metrics on `:9090`.

```bash
# Create a contact
curl -sS -X POST localhost:8080/contacts \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: tenant-123' \
  -d '{"first_name":"John","last_name":"Smith","email":"john@example.com","company":"Acme"}'

# List them
curl -sS localhost:8080/contacts -H 'X-Tenant-ID: tenant-123'

# Request enrichment (returns 202 immediately)
curl -sS -X POST localhost:8080/contacts/<id>/enrich -H 'X-Tenant-ID: tenant-123'

# Poll for the result — enriched_at becomes non-null within a few seconds
curl -sS localhost:8080/contacts/<id> -H 'X-Tenant-ID: tenant-123'
```

Prove tenant isolation in one command — the same id, a different tenant:

```bash
curl -i localhost:8080/contacts/<id> -H 'X-Tenant-ID: someone-else'   # 404, not 403
```

### Running on the host

```bash
make db                  # PostgreSQL only
export DATABASE_URL='postgres://contacts:contacts_dev_password@localhost:5432/contacts?sslmode=disable'
make run
```

### Tests

```bash
make test                # unit tests only, no database needed
make test-integration    # + PostgreSQL integration tests (needs `make db` first)
make lint                # gofmt + go vet
```

Full API reference: [`docs/openapi.yaml`](docs/openapi.yaml).

---

## Contents

- [Key decisions](#key-decisions)
- [Architecture](#architecture)
- [Data model](#data-model)
- [Tenant isolation](#tenant-isolation)
- [Concurrency](#concurrency)
- [Pagination](#pagination)
- [Enrichment](#enrichment)
- [Idempotency](#idempotency)
- [Error handling](#error-handling)
- [Reliability and timeouts](#reliability-and-timeouts)
- [Observability](#observability)
- [Rate limiting](#rate-limiting)
- [Testing strategy](#testing-strategy)
- [Failure scenarios](#failure-scenarios)
- [Scaling strategy](#scaling-strategy)
- [Dependencies](#dependencies)
- [Implemented now vs. recommended for production](#implemented-now-vs-recommended-for-production)

---

## Key decisions

The choices that shaped everything else.

### 1. Tenant isolation is enforced by the type system, not by discipline

The highest-severity defect a multi-tenant system can have is a query missing
its `tenant_id` predicate. It compiles, it passes a tired code review, and it
silently serves one customer's data to another.

So it is made structurally difficult rather than merely discouraged:

```go
type TenantID struct{ value string }   // unexported field
```

`TenantID` is a struct with an **unexported field**, not `type TenantID string`.
With a defined string type, this compiles:

```go
repo.List(ctx, TenantID(body.TenantID), filter)   // tenant spoofing via the body
```

With an unexported field it does not. The only way to obtain a `TenantID` is
`ParseTenantID`, and the only caller of that in the request path is the tenant
middleware. **Tenant spoofing through the request body is a compile error.**

Three further layers back it up — see [Tenant isolation](#tenant-isolation).

### 2. Email is unique per tenant, not globally

`UNIQUE (tenant_id, email)`.

Global uniqueness would be a **cross-tenant information leak**: tenant B's
create failing would reveal that some other tenant already holds that email. It
is also wrong on the merits — the same person can legitimately be a contact of
two unrelated companies.

The application normalises email (trim + lowercase) before writing, and a
database `CHECK (email = lower(email))` makes that an invariant rather than a
convention, so casing cannot be used to slip a duplicate past the unique index.

### 3. UUIDv7 primary keys

- `bigserial` leaks per-tenant row volume and is trivially enumerable across
  tenants.
- UUIDv4 is unguessable but random, so inserts scatter page splits across the
  primary key B-tree and bloat it.
- **UUIDv7** is time-ordered *and* unguessable: inserts land at the right-hand
  edge of the index, and it correlates with `created_at`, which keeps keyset
  pagination cheap.

### 4. Enrichment is asynchronous, on a PostgreSQL-backed queue

Synchronous enrichment would tie our p99 to a third party's and fail client
requests whenever that provider is down.

The queue is a **job table drained with `FOR UPDATE SKIP LOCKED`** — not Redis,
Kafka or SQS. At this scale a table provides everything required (durability,
retries with backoff, dedupe, observability, horizontal worker scaling) with
zero extra infrastructure to operate, and it can be enqueued **in the same
transaction as the business write**, which no external broker can do without an
outbox. The job table *is* that outbox, so starting here is not a shortcut that
must later be undone. See [Enrichment](#enrichment).

### 5. Keyset pagination, not offset

`OFFSET 50000` makes PostgreSQL read and discard 50 000 rows, and concurrent
inserts shift every subsequent row so clients **skip rows and see duplicates**.
Keyset is O(log n) at any depth and stable under concurrent writes.

### 6. `status` is contact lifecycle, not enrichment state

The brief lists a `status` field and an enrich endpoint, which invites
overloading one into the other. That is a modelling trap: it breaks the moment a
second background process needs its own state, and it makes "is this contact
archived?" unanswerable while an enrichment is in flight.

So `contacts.status` is `active | archived`, and enrichment progress lives in
`enrichment_jobs` — which is needed anyway for retries and observability.

### 7. Standard library first

`net/http`'s `ServeMux` (method patterns and path wildcards since Go 1.22),
`log/slog`, `encoding/json`, `net/mail`. Four third-party libraries in total,
each justified in [Dependencies](#dependencies).

---

## Architecture

```
                    Client
                      │
          ┌───────────▼───────────┐
          │ Load balancer / API   │  TLS termination, coarse rate limiting,
          │ gateway               │  authentication, sets X-Tenant-ID
          └───────────┬───────────┘
                      │
       ┌──────────────┼──────────────┐
       ▼              ▼              ▼
  ┌─────────┐    ┌─────────┐    ┌─────────┐
  │ Go API  │    │ Go API  │    │ Go API  │   Stateless. Scale horizontally.
  │ + worker│    │ + worker│    │ + worker│   Workers can be split out via
  └────┬────┘    └────┬────┘    └────┬────┘   ENRICHMENT_WORKER_ENABLED=false
       └──────────────┼──────────────┘
                      ▼
              ┌───────────────┐
              │  PostgreSQL   │  contacts, enrichment_jobs, idempotency_keys
              └───────────────┘
```

Enrichment flow:

```
POST /contacts/:id/enrich
        │
        ├─► INSERT INTO enrichment_jobs ... ON CONFLICT DO NOTHING
        │   (partial unique index ⇒ at most one in-flight job per contact)
        │
        └─► 202 Accepted  ◄── responds in ~1ms; does not wait for the provider

Workers (any instance)
        │
        ├─► SELECT ... FOR UPDATE SKIP LOCKED   ← disjoint batches, no contention
        ├─► Provider.Enrich(ctx, contact)       ← per-job timeout
        ├─► success  ⇒ UPDATE contacts SET enrichment = ..., MarkSucceeded
        ├─► transient⇒ Reschedule with exponential backoff + jitter
        └─► permanent⇒ Fail immediately (no retry budget burned)

Reaper  ─► returns jobs whose worker died to the queue (lease expiry)
```

### Package layout

```
cmd/api/                 entrypoint: wiring, HTTP servers, graceful shutdown
internal/
  config/                env config, fail-fast validation, credential redaction
  model/                 domain types: Contact, TenantID, EnrichmentJob, Cursor
  apierror/              typed errors + the single HTTP error vocabulary
  validation/            input validation and normalisation (no HTTP, no SQL)
  database/              pgx pool + embedded migration runner
  repository/            ALL SQL lives here. Nothing else may write a query.
  service/               business logic. Imports neither net/http nor pgx.
  enrichment/            Provider interface, Queue interface, worker pool, reaper
  middleware/            request id, recovery, logging, tenant, timeout, limits
  handler/               HTTP transport: DTOs, router, response/error rendering
  observability/         slog setup + Prometheus metrics
migrations/              embedded SQL migrations
docs/openapi.yaml        full API reference
```

The dependency rule is one-directional:

```
handler ──► service ──► repository ──► PostgreSQL
```

`service` imports neither `net/http` nor `pgx`. Its interfaces are declared in
the **consumer** (`ContactStore` lives in `service`, not next to the
repository), which is the idiomatic Go direction and keeps each interface
minimal.

---

## Data model

```sql
contacts (
  id           UUID PRIMARY KEY,        -- UUIDv7, app-generated
  tenant_id    VARCHAR(64) NOT NULL,
  first_name   TEXT NOT NULL,
  last_name    TEXT NOT NULL,
  email        TEXT NOT NULL,           -- stored normalised
  company      TEXT,                    -- nullable: not everyone has one
  status       TEXT NOT NULL DEFAULT 'active',
  enriched_at  TIMESTAMPTZ,
  enrichment   JSONB,                   -- provider result, verbatim
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  search_text  TEXT GENERATED ALWAYS AS (...) STORED
)
```

**Nullability.** `company` is the only nullable business field, and blank input
is collapsed to `NULL` — two representations of "no value" in one column means
every future query needs `WHERE company IS NULL OR company = ''`, and someone
will forget the second half.

**`status` as `TEXT` + `CHECK`, not a PG `ENUM`.** Enum labels cannot be removed
and altering them is awkward; a `CHECK` can be swapped with `ADD CONSTRAINT ...
NOT VALID` followed by `VALIDATE CONSTRAINT`, without a long table lock.

**`updated_at` is maintained by a trigger**, not the application, so it stays
correct for backfills, manual fixes and future services.

**`enrichment` as JSONB** means a provider adding a field needs no migration.

### Indexes

Every index has a query behind it; one was deliberately declined.

| Index | Why |
|---|---|
| `PRIMARY KEY (id)` | Point lookup for get/enrich. |
| `UNIQUE (tenant_id, email)` | Enforces the business rule *and* arbitrates the create race. |
| `(tenant_id, created_at DESC, id DESC)` | Keyset pagination. Matches `ORDER BY` exactly, so the `LIMIT` is satisfied from an index range scan with **no sort step**. |
| `(tenant_id, status, created_at DESC, id DESC)` | Status-filtered listing. Without it, filtering scans the tenant's whole slice and discards rows. |
| `GIN (tenant_id, search_text gin_trgm_ops)` | Substring search. `btree_gin` puts `tenant_id` *inside* the GIN index, so the tenant restriction applies during the index scan rather than as a heap recheck. |
| `enrichment_jobs (contact_id) WHERE status IN ('queued','running')` | **Partial unique** — the duplicate-enrichment defence. |
| `enrichment_jobs (run_after, id) WHERE status = 'queued'` | Worker claim path. Partial, so it holds only claimable rows and does not grow with job history. |
| ~~`(tenant_id, id)`~~ | **Declined.** `id` is globally unique via the PK, so `WHERE id=$1 AND tenant_id=$2` uses the PK index and filters exactly one row. This index would buy nothing and cost write throughput. |

### Migrations

Forward-only SQL files, embedded in the binary (`//go:embed`), applied at
startup and serialised across instances by a **PostgreSQL advisory lock** —
without it, a rolling deploy of five pods runs `CREATE INDEX` five times
concurrently and the deployment flaps.

Each migration runs in a transaction **together with its bookkeeping row**, so
PostgreSQL's transactional DDL guarantees there is no state where a migration
ran but was not recorded. Checksums are verified on every boot: editing an
applied migration fails startup rather than silently diverging.

Down migrations are omitted deliberately — rolling a schema backwards in
production is almost always wrong; the safe move is a compensating forward
migration.

---

## Tenant isolation

Four layers, in order of how much they can be relied on:

**1. The type system.** `model.TenantID` cannot be constructed from an arbitrary
string outside its package. Body-supplied tenancy does not compile.

**2. Repository signatures.** Every method takes `model.TenantID` as its first
parameter, and every statement carries `tenant_id = $n`. There is no method that
can reach a contact without a tenant. A zero `TenantID` is refused with a 500
rather than executed.

**3. A static guard test.** `TestNoUnscopedTenantQueries` reads the repository
source and fails the build if any statement against a tenant-owned table lacks a
`tenant_id` predicate. Deliberate exceptions (the cross-tenant worker claim) are
listed explicitly with written justification. The guard has its own test proving
it can actually fail — a guard that passes unconditionally is worse than none.

**4. Strict JSON decoding.** `DisallowUnknownFields` means a body containing
`"tenant_id": "victim"` is **rejected with 422**, not silently ignored.

Two behaviours that follow from treating this as a security boundary:

- **A contact belonging to another tenant returns `404`, never `403`.** A 403
  would confirm the id is real, turning the endpoint into a cross-tenant
  enumeration oracle. The two responses are byte-identical, and a test asserts
  it.
- **Cursors carry no tenant identity.** Tenant scope always comes from the
  header, so a decoded and edited cursor cannot cross tenants.

### Authentication — the one production gap

**This build trusts the `X-Tenant-ID` header.** On a public network that is a
complete authorisation bypass: any caller can claim any tenant.

It is safe only behind a gateway that authenticates the caller and sets the
header itself. The fix is confined to one function, because nothing downstream
knows where the tenant came from:

```go
// internal/middleware/tenant.go — replace this
raw := r.Header.Get(TenantHeader)

// ...with a verified credential
claims, err := jwtVerifier.Verify(r.Header.Get("Authorization"))
tenant, err := model.ParseTenantID(claims.TenantID)
```

Every other line of the service stays as it is. That is the payoff of confining
tenant extraction to a single place.

---

## Concurrency

### The duplicate-create race

Two simultaneous `POST /contacts` with the same email and tenant. The naive
implementation:

```go
existing := SELECT ... WHERE email = ?   // both see "not found"
if existing == nil { INSERT ... }        // both insert
```

This is **unfixable at the application layer**. A transaction does not help
under `READ COMMITTED`, because neither transaction can see the other's
uncommitted row. The only correct options are a table lock (unacceptable) or
letting the database arbitrate:

```sql
INSERT INTO contacts (...) VALUES (...)
ON CONFLICT (tenant_id, email) DO NOTHING
RETURNING ...
```

Zero rows returned ⇒ someone else won ⇒ `409`. One statement, one round trip, no
transaction, no application lock, no window.

`DO NOTHING` rather than `DO UPDATE`: a create must never silently overwrite an
existing contact.

`TestConcurrentDuplicateCreates` fires 20 goroutines through a barrier and
asserts exactly one success, 19 conflicts, and **exactly one row in the table**.

### Duplicate enrichment requests

Same principle, different index:

```sql
CREATE UNIQUE INDEX ... ON enrichment_jobs (contact_id)
  WHERE status IN ('queued', 'running');
```

At most one in-flight job per contact, enforced by storage. A retry conflicts,
gets zero rows, and receives the existing job with `deduplicated: true`. The
index is **partial**, so a contact can be re-enriched once its previous job
finishes.

### Concurrent workers

`FOR UPDATE SKIP LOCKED` — each worker skips rows another transaction holds, so
N workers claim N disjoint batches with no coordination. Without `SKIP LOCKED`
every worker would block on the same head-of-queue row and the pool would
serialise into one worker's throughput.

The claim and the status update are **one statement**, so there is no window in
which a job is selected but not yet marked running — which is exactly the window
that would let two workers run the same job.

### Worker crash recovery

A worker OOM-killed mid-job leaves the row `running` forever, and the partial
unique index then blocks any new job for that contact — one crashed pod causing
**permanent, silent data loss**. A reaper returns jobs whose lease expired to the
queue. Delivery is therefore **at-least-once**, which is why providers must
tolerate a repeated call.

A fencing predicate (`locked_by = $worker`) stops a worker whose lease already
expired from stamping a result over a job someone else has taken over.

---

## Pagination

Cursor-based, on `(created_at DESC, id DESC)`.

`id` is part of the key, not decoration: `created_at` alone is not unique, so two
contacts created in the same microsecond would make the ordering ambiguous and
rows could be dropped at a page boundary. Adding the primary key makes the
ordering **total**.

The comparison is a row value, which the composite index can use as a single
seek:

```sql
WHERE tenant_id = $1 AND (created_at, id) < ($2, $3)
ORDER BY created_at DESC, id DESC
LIMIT $4
```

`limit + 1` rows are fetched; the extra row is what signals `has_more` without a
`COUNT` query (which over a large tenant would cost far more than the page
itself).

**Cursors are opaque and filter-bound.** They are base64 of JSON — encoding, not
encryption — so the server re-validates on the way in, and each cursor carries a
fingerprint of the filters that produced it. Paging query A with a cursor from
query B returns `400 INVALID_CURSOR` rather than results coherent with neither.

**Limits.** Default 25, maximum 100. An oversized `limit` is **clamped, not
rejected** — the request is served at a safe size and the response reports the
limit actually applied. The cap exists to protect the database: `?limit=1000000`
would otherwise hold a pooled connection for a multi-second scan.

Two integration tests cover the properties that matter: every row is returned
exactly once across pages, and pagination stays stable when rows are inserted
mid-walk.

---

## Enrichment

### Why asynchronous

| Concern | Synchronous | Asynchronous |
|---|---|---|
| Latency | Our p99 = the provider's p99 | ~1ms, always |
| Provider outage | Client requests fail | Enrichment is delayed; API unaffected |
| Retries | Impossible after the client disconnects | Retried for hours |
| Traffic spike | Transmitted straight to the provider | Absorbed by the queue |
| Scaling | Coupled to API instances | Workers scale independently |

The cost is eventual consistency, which is why the response carries a job id and
`GET /contacts/{id}` exists to observe the outcome.

### The two interfaces

```go
type Provider interface {
    Enrich(ctx context.Context, contact model.Contact) (model.EnrichmentResult, error)
    Name() string
}
```

Nothing above this knows whether data comes from an external API, an internal ML
service, a data broker or a cache. Implementations must honour `ctx`, classify
failures as permanent or transient, and tolerate being called twice for the same
contact.

```go
type Queue interface {
    Enqueue(...) ; Claim(...) ; MarkSucceeded(...) ; Reschedule(...) ; Fail(...)
    ReapExpiredLeases(...) ; QueueDepth(...)
}
```

The migration path is concrete:

| Broker | Mapping |
|---|---|
| **SQS** | `Enqueue`→`SendMessage`; `Claim`→`ReceiveMessage` with a visibility timeout (the same lease concept `locked_at` implements); `MarkSucceeded`→`DeleteMessage`; `Reschedule`→`ChangeMessageVisibility`; retry budget → redrive policy + DLQ. |
| **Kafka** | `Enqueue`→`Produce` keyed by `contact_id` (which also gives per-contact ordering); `Claim`→consumer-group assignment; retries need an explicit retry topic, since Kafka has no per-message redelivery. |
| **RabbitMQ** | `Enqueue`→`Publish`; `Claim`→`Consume` with manual ack; `Reschedule`→nack + delayed-exchange republish. |

**Honest trade-off:** a database queue puts polling load on the same PostgreSQL
that serves API traffic, and will not carry hundreds of thousands of jobs per
second. Both limits are far away here; the crossover is noted under
[Scaling strategy](#scaling-strategy).

### Failure handling

**Permanent vs transient.** Retrying a permanent failure five times multiplies
load on a dependency that is already rejecting the request — across a large
queue, that is how a partial outage becomes a full one. Permanent failures (an
unusable email, a deleted contact, a provider 400) are retired immediately.

**Exponential backoff with jitter.** `~2s, 4s, 8s, 16s…` capped, each sampled
uniformly from `[backoff/2, backoff]`.

Jitter is what prevents a **retry storm**: without it, a provider that fails
10 000 jobs in one second gets all 10 000 retries back in the same instant two
seconds later — a synchronised herd that re-breaks the thing that just
recovered, repeatedly.

**Every exit path records an outcome.** No path leaves a job `running` while the
worker moves on. Bookkeeping writes use a **detached context**, because a job
that failed *because* its context expired must still be able to record that.

---

## Idempotency

**Implemented**, via an optional `Idempotency-Key` header.

The scenario: a client POSTs, the server commits, the response is lost to a
network fault, the client retries. The unique constraint already prevents a
duplicate **row** — so why bother?

Because the client would receive `409` for what was **its own successful
request**. The key gives the correct answer instead: the original `201` and the
original contact, replayed, with `Idempotent-Replay: true`.

Mechanics:

1. `INSERT ... ON CONFLICT DO NOTHING` on `(tenant_id, endpoint, key)` — the
   same race-free claim used everywhere else.
2. Claimed ⇒ do the work, store the response.
3. Exists and `completed` ⇒ replay it byte for byte.
4. Exists and `in_progress` ⇒ `409` with `Retry-After` (returning 200 would be a
   lie; we do not yet know the outcome).
5. Same key, **different body** ⇒ `422`. Replaying would answer a question the
   client did not ask.

Details that matter:

- **Tenant-scoped keys.** A shared key space would be a direct cross-tenant leak.
- **A 5xx releases the key.** Otherwise one transient failure would make that key
  return `409` until its TTL expired — a momentary blip becoming an hours-long
  outage. A 4xx is cached, since it is deterministic.
- **The body is hashed, not stored.** Request bodies contain personal data; a
  SHA-256 answers "is this the same request?" and nothing more.
- **Keys expire** (24h default). This is a retry window, not an audit log.

`POST /contacts/:id/enrich` needs no key — the partial unique index makes it
naturally idempotent.

---

## Error handling

One envelope, every endpoint, every status:

```json
{
  "error": {
    "code": "CONTACT_ALREADY_EXISTS",
    "message": "A contact with this email already exists",
    "fields": [{"field": "email", "message": "must be a valid email address"}]
  },
  "request_id": "01937f2e-8c4a-7d3e-9f21-4b8e6c0a1d5f"
}
```

`code` is the stable contract; `message` is for humans; `request_id` ties a user
report to a log line.

### The boundary

`apierror.Error` carries two audiences: `Code`/`Message`/`Fields` go to the
client, and a wrapped `internal` error goes to the logs. **The internal cause is
never serialised.** `apierror.From` coerces any unrecognised error into a generic
500, so no unclassified error can leak its text.

### PostgreSQL errors → HTTP

Classified by **SQLSTATE**, not message text — codes are part of the wire
protocol and stable across versions and locales.

| SQLSTATE | Meaning | Response |
|---|---|---|
| `23505` on `contacts_tenant_email_key` | Duplicate email | `409 CONTACT_ALREADY_EXISTS` |
| `23505` on the job index | Job already in flight | Not an error — replay the existing job |
| `23514` / `23502` check/not-null | **Our validation is incomplete** | `500`, logged loudly. Not a 400 — that would hide the gap. |
| `40001` / `40P01` serialisation, deadlock | Transient | `503` (retryable) |
| `57014` query cancelled | `statement_timeout` fired | `504` |
| `53300` / `53xxx` too many connections, OOM, disk | Saturated | `503` — shed load rather than queue more |
| `08xxx` / `57Pxx` connection, shutdown | Failover or partition | `503` |
| anything unmapped | Not reasoned about | `500` — guessing a friendlier status would hide bugs |

`503` rather than `500` for transient faults is deliberate: it tells clients and
load balancers the condition is temporary and backing off is correct.

`context.Canceled` (client hung up) is distinguished from
`context.DeadlineExceeded` (our timeout) — counting client disconnects as server
errors makes an error-rate dashboard useless during a mobile-network blip.

### Status code choices

- **400 vs 422** — 400 means "fix your serialiser" (malformed JSON, bad UUID in
  the path); 422 means "fix your data" (the JSON parsed, the content is invalid).
- **404 vs 403** — always 404 for another tenant's contact (see
  [Tenant isolation](#tenant-isolation)).
- **202** for enrich — the work is accepted, not done.
- **413 / 415** enforced by middleware before a handler runs.

---

## Reliability and timeouts

| Setting | Value | What it prevents |
|---|---|---|
| `ReadHeaderTimeout` | 5s | **Slowloris.** A client dribbling headers one byte at a time holds a connection and goroutine indefinitely; a few thousand such connections exhaust the server with almost no traffic. This is the one that must never be 0. |
| `ReadTimeout` | 15s | A stalled upload pinning a connection. |
| `WriteTimeout` | 20s | A client that stops reading holding a goroutine. **Must exceed `REQUEST_TIMEOUT`** — the write clock starts when headers are read, so an equal value kills the connection at the same instant the handler tries to write its 504, and the client sees a bare reset. Startup validation enforces this. |
| `IdleTimeout` | 60s | Set *longer* than a typical LB keep-alive so the balancer decides when to recycle — otherwise the server closes a connection the balancer is about to reuse, surfacing as sporadic, unexplained 502s. |
| `REQUEST_TIMEOUT` | 15s | Middleware-level **context cancellation**, which propagates into pgx and releases the database connection. |
| `statement_timeout` | 10s | Server-side backstop. Must be **less** than `REQUEST_TIMEOUT` so a slow query dies in PostgreSQL before the request expires. |
| `idle_in_transaction_session_timeout` | 30s | A leaked transaction holds row locks and pins the xmin horizon, blocking vacuum and bloating the database — a slow-motion outage that is painful to diagnose. |
| `MaxHeaderBytes` | 1 MiB | Megabytes of headers before any body limit applies. |
| `MAX_REQUEST_BODY_BYTES` | 64 KiB | Unbounded JSON driving the process OOM. |

**Timeout is `context.WithTimeout`, not `http.TimeoutHandler`.** `TimeoutHandler`
buffers the whole response in memory and, crucially, does **not** cancel the
handler's context — the handler keeps running and keeps holding its database
connection. Under load that makes an overload worse.

**Graceful shutdown**, in order: stop accepting connections and drain in-flight
requests → wait for workers so a claimed job can record its outcome → close the
pool. A pod receives SIGTERM while still receiving traffic (LB deregistration is
not instant), so exiting immediately turns every deploy into a burst of 502s.

The Dockerfile uses exec-form `ENTRYPOINT` so the binary is PID 1 and receives
SIGTERM directly — with a shell wrapper the signal goes to the shell and none of
the above runs.

**Panic recovery** is the outermost middleware, so it catches panics from every
layer below including logging and metrics. Stack traces go to the log only.

---

## Observability

### Structured logging (`log/slog`)

One record per request, at completion — a single record carries outcome and
duration together, halves log volume, and cannot be interleaved with another
request's pair under concurrency.

```json
{"time":"...","level":"INFO","msg":"request completed","service":"contacts-api",
 "request_id":"01937f2e-...","tenant_id":"tenant-123","method":"POST",
 "route":"POST /contacts","status":201,"duration":"4.2ms","bytes_out":312}
```

Levels map to who should care: `5xx` → ERROR (a server fault, page someone),
`4xx` → WARN (the client being told it is wrong — the system working), `2xx` →
INFO.

**Deliberately absent:** request bodies, query values, and every header except
the request id. Contacts are personal data, and logging them copies PII into a
pipeline with different retention and a much wider audience than the database.
The **route pattern** is logged, never the raw path, so contact ids never appear.

**Request id** is honoured if inbound (the edge usually mints it, and the point
is that one id follows a request across every hop), generated otherwise, echoed
back, and sanitised — an inbound value is attacker-controlled and goes into logs,
so newlines and control characters are a log-injection vector.

### Metrics (Prometheus, on a separate admin port)

`http_requests_total`, `http_request_duration_seconds`,
`http_requests_in_flight`, `http_panics_total`, `http_rate_limited_total`,
`db_query_duration_seconds`, `db_pool_connections`,
`enrichment_duration_seconds`, `enrichment_jobs_total`,
`enrichment_retries_total`, `enrichment_jobs_retired_total`,
`enrichment_leases_reaped_total`, `enrichment_queue_depth`, plus Go runtime and
process collectors.

**Cardinality is treated as a production hazard.** Labels are the *route
pattern* (never the raw path — that would mint a series per contact id and
exhaust memory in both this process and Prometheus) and the *status class*
(`2xx`/`4xx`/`5xx`, not exact codes). `tenant_id` is deliberately **not** a
label: it is unbounded.

The admin port is separate so it can be bound to an internal interface —
`/metrics` is an accurate map of the service's internals and current health, and
should never be internet-reachable.

Signals worth alerting on: `enrichment_queue_depth` growing monotonically
(arrival exceeds drain), `db_pool_connections{state="acquired"}` approaching
`max` (the leading indicator of database saturation, usually visible well before
latency alarms), any `http_panics_total` increase, and any sustained
`enrichment_jobs_retired_total` rate.

**OpenTelemetry.** These map one-to-one onto OTel instruments, and call sites
only touch `Record*` methods, so the swap is contained. **Tracing is the real
gap** — with one service and one database, logs plus metrics answer most
questions, but the moment a second service appears, distributed tracing becomes
the thing that actually explains latency.

### Health probes

- `/healthz` — liveness. Checks **nothing** external. A liveness probe that pings
  the database fails on every instance simultaneously during a blip, the
  orchestrator restarts the whole fleet, and the restarts stampede the
  recovering database. A database problem is never fixed by restarting.
- `/readyz` — readiness. **Does** check the database, because an instance that
  cannot reach it cannot serve anything. Failing readiness removes traffic
  without restarting, and the instance rejoins automatically.

---

## Rate limiting

**Where it belongs.** Primarily at the **API gateway or load balancer** — it
sheds load before it costs a connection, a goroutine or a database round trip,
and the state is already centralised there.

**Why there is also one in the application.** The gateway does not understand our
tenancy model, and the service must not be defenceless when reached directly (a
misrouted internal caller, a bypassed ingress, a load test). This is a cheap
backstop, not a replacement.

**Per tenant, not global.** A global limit lets the single noisiest tenant
consume the entire budget and starve everyone else — the noisy-neighbour problem,
and the most common way a multi-tenant system fails for reasons unrelated to its
own capacity.

**`Allow`, not `Wait`.** Waiting would *queue* the request inside the server,
holding a goroutine and a connection while the client sits there — converting a
rate problem into a memory and connection problem exactly when the system can
least absorb it. Rejecting immediately is backpressure. `Retry-After` is set,
because without it clients guess, and the usual guess is an immediate retry.

**Honest limitation:** the limiter is **per instance**, so the effective ceiling
is `N × RPS` and moves when the fleet scales. That is acceptable for a backstop,
and deliberately not fixed with a Redis-backed distributed limiter — that would
add a network round trip to every request and a new hard dependency whose own
failure must be handled, all to make a *secondary* defence exact. If a precise
global limit is required, it belongs at the gateway.

Idle limiters are swept so the map cannot grow without bound on
attacker-suppliable keys.

---

## Testing strategy

**The line:** mock what you cannot control (failures, timing, cancellation); use
the real thing for what you depend on being correct (the database).

| Layer | Type | What it covers |
|---|---|---|
| `model` | unit | Cursor round-trip and URL safety, tenant id validation and injection shapes |
| `config` | unit | Fail-fast validation, cross-field rules, credential redaction, typo rejection |
| `validation`/`service` | unit, fake store | Normalisation, validation, error translation, cursor fingerprints, context cancellation, repository-failure propagation |
| `handler` | unit, full HTTP stack | Status codes, error envelope, tenant rejection, unknown fields, body limits, idempotency replay, panic recovery, error-leak assertions |
| `middleware` | unit | Rate-limit tenant isolation, reject-not-queue, body limits at the reader, content-type, context cancellation |
| `enrichment` | unit | Backoff growth, jitter presence, cap, permanent-vs-transient classification, provider cancellation |
| `repository` | **integration, real PostgreSQL** | Tenant isolation, unique constraints, **concurrent duplicate creates**, keyset pagination correctness and stability, **`SKIP LOCKED`**, lease reaping, fencing, idempotency scoping |
| `repository` | **static guard** | Fails the build on any unscoped tenant query |

Why the repository tests are integration tests: everything they verify —
`ON CONFLICT` semantics, partial unique indexes, `SKIP LOCKED`, index-backed
pagination — is behaviour **of PostgreSQL**. A mock asserting it would only prove
we can imagine what PostgreSQL does. The concurrency tests in particular are
meaningless without a real database: there is no race to lose against a mutex.

Integration tests skip unless `TEST_DATABASE_URL` is set, so `go test ./...`
works on a machine with no database. They `TRUNCATE` between tests, which is
exactly why that variable is separate from `DATABASE_URL`.

### Defects found by the self-review

Three real bugs were found reviewing this code after writing it, all now fixed
and two covered by regression tests:

1. **`tenant_id` was never logged.** The Logger middleware runs *outside* the
   Tenant middleware, and context propagates inwards only — `Tenant` calls
   `r.WithContext`, producing a new request the outer Logger never sees. Reading
   the tenant from the outer request's context therefore always failed silently,
   and every log record was missing the field most useful for triaging a
   multi-tenant incident. Nothing errored; the field was simply absent. Fixed
   with a holder the Tenant middleware fills in; `TestLoggerRecordsTenantID`
   locks it down.

2. **`statement_timeout` leaked back into the connection pool.** The migration
   runner set `statement_timeout = 0` on a *pooled* connection, and pgxpool does
   not reset session state on release — so that connection returned to rotation
   with **no query timeout at all**, serving live traffic unprotected. One
   connection behaving differently from every other is close to impossible to
   reproduce once it causes an incident. Fixed by giving migrations a dedicated
   non-pooled connection, which also makes the session-scoped advisory lock
   unambiguous.

3. **LIKE metacharacters were not escaped in search.** A search for `50%` or
   `a_b` had its `%`/`_` interpreted as wildcards and returned silently wrong
   results — and a term of `%` alone would match every row in the tenant, the
   exact full scan the minimum-length rule exists to prevent. (Not an injection:
   the term was always bound as a parameter.) Fixed with explicit escaping.

A fourth item was a claimed-but-absent capability: `db_query_duration_seconds`
was defined and never recorded. Rather than delete the metric, it is now
populated by a **pgx query tracer**, which instruments every statement at the
driver — a hand-instrumented repository only records the calls someone
remembered to wrap, and the slow query in production is invariably the one that
was missed.

---

## Failure scenarios

### PostgreSQL is slow

`statement_timeout` (10s) kills the query server-side before `REQUEST_TIMEOUT`
(15s) expires, releasing the backend and its locks. The client gets `504`. Pool
saturation shows up in `db_pool_connections` before latency alarms fire.

### PostgreSQL is down

Connection errors classify to **`503`**, not 500 — clients and load balancers
treat it as transient and back off. `/readyz` fails, so instances are pulled from
the load balancer without being restarted (`/healthz` deliberately still passes,
preventing a restart storm against a recovering database). Enrichment workers log
claim errors and keep polling; queued jobs are untouched and drain when the
database returns. The service self-heals with **no manual intervention**.

### The enrichment provider is down

Jobs fail transiently, back off exponentially with jitter, and retry up to the
attempt limit. The **API is completely unaffected** — `POST /enrich` still
returns 202. Queue depth rises visibly. Jobs exceeding their budget are retired
to `failed` with `last_error` preserved, and remain queryable for a manual
re-drive. Jitter is what stops the recovery moment from being a synchronised
stampede.

### A worker crashes mid-job

Its jobs stay `running` until their lease expires, then the reaper returns them
to the queue and another worker picks them up. **Work is delayed, never lost.**
Attempts are not incremented for a crash. Consequence: at-least-once delivery, so
a contact may occasionally be enriched twice — harmless, because the write is
idempotent.

### An API instance crashes

Stateless, so nothing is lost. The load balancer removes it on the failed health
check; in-flight requests fail and are retried by clients. Any jobs it held are
reaped as above.

### Duplicate requests

- Same email → the unique index makes one win; the rest get `409`.
- Same `Idempotency-Key` → the original response is replayed.
- Duplicate enrich → collapsed onto the pending job, `202` with
  `deduplicated: true`.

### One tenant floods the API

The per-tenant token bucket throttles that tenant with `429` + `Retry-After`;
other tenants are unaffected. Their database load is bounded by their request
rate. At larger scale this belongs at the gateway with per-tenant quotas.

### Queue backlog

Depth is a gauge, so it is alertable. The fix is to scale workers — which is why
they are independently scalable via `ENRICHMENT_WORKER_ENABLED`. `SKIP LOCKED`
means added workers contribute immediately with no coordination. If the provider
is the bottleneck, more workers will not help, and the backlog is the correct
signal to negotiate a higher rate limit.

---

## Scaling strategy

### 1K requests/day (~0.01 rps)

One instance, one small PostgreSQL. Current code, unchanged. The 20-connection
pool is already generous by orders of magnitude.

### 100K requests/day (~1 rps, peaking maybe 20)

Two or three instances behind a load balancer for redundancy rather than
throughput. Still unchanged. Watch `db_pool_connections`; add a read replica only
if `GET /contacts` starts to dominate.

**Sizing rule:** `instances × DB_MAX_OPEN_CONNECTIONS` must stay well under the
server's `max_connections`, with headroom for migrations and operators.
PostgreSQL allocates a backend *process* per connection, so a fleet each opening
100 connections exhausts the server long before any pod is busy.

### 1M requests/day (~12 rps, peaking ~100)

- 4–6 API instances; **split workers into their own deployment**
  (`ENRICHMENT_WORKER_ENABLED=false` on API pods, same image) so background work
  cannot starve HTTP requests of connections.
- Introduce **PgBouncer** in transaction mode. This is the real inflection point:
  it decouples client connection count from backend process count, and it is
  what lets the fleet grow without the database becoming the limit. (Note: the
  session-level advisory lock used by migrations needs a direct connection, so
  migrations bypass the pooler.)
- Move migrations out of startup into a **separate job/init container** — startup
  migrations are convenient at small scale but become a deployment hazard once a
  schema change takes minutes.
- Add per-tenant quotas at the gateway.
- Consider partitioning `enrichment_jobs` by month and archiving completed rows,
  so the table does not grow without bound.

### Traffic spikes (10× / 100×)

What already absorbs a spike:

- **Stateless instances** — scale horizontally with no coordination.
- **Backpressure over queueing** — `429` and `503` shed load instead of
  accumulating it in memory.
- **Bounded pagination** — no request can ask for unbounded work.
- **Request timeouts with context cancellation** — a slow request releases its
  database connection rather than holding it.
- **The async queue** — 100× enrichment requests become 100× rows drained at
  whatever rate workers and the provider sustain. The spike is absorbed, not
  transmitted downstream.
- **Backoff with jitter** — recovery does not produce a synchronised herd.

At 100× the database write path is the ceiling. In order: PgBouncer → read
replicas for `GET` → caching only if a genuine read-hot pattern appears (it is
deliberately absent now; a cache on tenant-scoped data is a cache-poisoning
cross-tenant leak waiting to happen, and must be keyed by tenant with great care)
→ and only then sharding by `tenant_id`, which the schema already permits since
`tenant_id` leads every index.

---

## Dependencies

Four, each with a specific reason.

| Dependency | Why | Why not stdlib |
|---|---|---|
| `jackc/pgx/v5` | Typed `*pgconn.PgError` exposing SQLSTATE and constraint name — this is what turns a unique violation into a precise 409 instead of a generic 500. Native UUID/TIMESTAMPTZ/JSONB. A real pool with lifetime, idle and health-check controls. | `database/sql` erases the driver error behind an opaque type, making precise error mapping impossible. |
| `google/uuid` | UUIDv7 generation. | No UUID type in the standard library. |
| `prometheus/client_golang` | Histograms with proper bucketing — the only way to answer p99, which an average hides precisely where it hurts. Pull model suits stateless, autoscaled instances. | Hand-rolled counters cannot produce latency distributions. |
| `golang.org/x/time/rate` | A correct token bucket. Semi-standard (`golang.org/x`). | Writing a correct rate limiter is subtle and not the point of this exercise. |

Deliberately **not** used: a router (stdlib `ServeMux` handles method patterns
and wildcards since 1.22), a validation library (reflection-and-tag validation
obscures rules that are clearer as code), a mocking framework (hand-written fakes
for three-method interfaces), a migration library (a ~100-line runner does
exactly what is needed, understandably), Redis/Kafka (unjustified at this scale).

---

## Implemented now vs. recommended for production

This distinction matters. A three-endpoint service does not need a distributed
infrastructure stack, and pretending otherwise would be its own kind of mistake.

### Implemented

Tenant isolation enforced by the type system, repository signatures, a static
guard test and strict JSON decoding · race-free creates via `ON CONFLICT` ·
per-tenant unique email with a database-enforced normalisation invariant ·
keyset pagination with filter-bound cursors · async enrichment on a durable
queue with `SKIP LOCKED`, exponential backoff with jitter, permanent/transient
classification, lease reaping and fencing · idempotency keys with replay,
fingerprint mismatch detection and failure release · a centralised typed error
model with SQLSTATE classification and no internal leakage · full HTTP timeout
strategy, graceful shutdown, panic recovery, body and header limits ·
structured logging with request ids and PII exclusion · Prometheus metrics with
bounded cardinality · per-tenant rate limiting · fail-fast config validation
with credential redaction · embedded migrations with advisory locking and
checksums · unit, integration and static-guard tests · Docker, compose,
Makefile, OpenAPI.

### Recommended before real production

| Priority | Item | Why |
|---|---|---|
| **Critical** | **Real authentication** — JWT/mTLS/session replacing the trusted header | Today any caller can claim any tenant. This is the one true gap. Confined to one function. |
| **Critical** | TLS everywhere, `sslmode=require` to the database | Contacts are personal data in transit. |
| High | Distributed tracing (OpenTelemetry) | Logs and metrics stop explaining latency the moment a second service exists. |
| High | Migrations as a separate job, not at startup | Startup migrations become a deployment hazard once a change takes minutes. |
| High | PgBouncer | Decouples fleet size from backend process count. |
| High | Alerting on queue depth, pool saturation, panics, retired jobs | The metrics exist; the alerts are deployment config. |
| Medium | Per-tenant quotas at the gateway | Precise global limits belong where state is centralised. |
| Medium | `enrichment_jobs` partitioning + archival; idempotency key sweep as a cron | Both tables grow without bound otherwise. |
| Medium | Soft delete + audit log | GDPR erasure and "who changed this?" both need it. |
| Medium | Circuit breaker around the provider | Backoff protects the provider; a breaker also protects *us* from wasting workers on a dependency that is definitively down. |
| Low | Read replicas, caching | Only once measurement shows a read-hot pattern. Caching tenant-scoped data needs great care — a mis-keyed cache is a cross-tenant leak. |
| Low | Sharding by `tenant_id` | The schema already allows it (`tenant_id` leads every index). Far beyond current needs. |

---

## Configuration

All configuration is environment-based, validated at startup, and fails fast
with **every** problem reported at once. Secrets are never logged. See
[`.env.example`](.env.example) for the full annotated list.

The cross-field rules exist because each catches a misconfiguration that
produces a service which starts happily and misbehaves under load:

- `WRITE_TIMEOUT` > `REQUEST_TIMEOUT` — or timeout responses cannot be written.
- `DB_STATEMENT_TIMEOUT` < `REQUEST_TIMEOUT` — or a slow query outlives its request.
- `ENRICHMENT_WORKERS` < `DB_MAX_OPEN_CONNECTIONS` — or background jobs starve HTTP.
- `DB_MIN_CONNECTIONS` ≤ `DB_MAX_OPEN_CONNECTIONS`, `HTTP_PORT` ≠ `ADMIN_PORT`.
