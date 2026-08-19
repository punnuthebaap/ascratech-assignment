# Contacts API

A multi-tenant contacts service written in Go, backed by PostgreSQL.

Multiple customers ("tenants") share one deployment, and each one's data is
completely walled off from the others. Contacts can be sent for **enrichment** —
looking up extra details from an external provider — which runs in the
background so the API stays fast even when that provider is slow or down.

```
POST   /contacts             Create a contact
GET    /contacts             List contacts (paginated, searchable)
POST   /contacts/{id}/enrich Queue a contact for enrichment
GET    /contacts/{id}        Fetch one contact (to see enrichment results)
```

---

## Quick start

**With Docker** (nothing else to install):

```bash
git clone <repo> && cd branch-assignment
docker compose up --build
```

PostgreSQL starts, the API waits until it's genuinely ready, database migrations
run automatically, and the service comes up on **:8080**.

**Without Docker** (you already have PostgreSQL):

```bash
createdb contacts
export DATABASE_URL='postgres://user:pass@localhost:5432/contacts?sslmode=disable'
go run ./cmd/api
```

### Try it

```bash
# Create a contact
curl -X POST localhost:8080/contacts \
  -H 'Content-Type: application/json' \
  -H 'X-Tenant-ID: tenant-123' \
  -d '{"first_name":"John","last_name":"Smith","email":"john@example.com","company":"Acme"}'

# List contacts
curl localhost:8080/contacts -H 'X-Tenant-ID: tenant-123'

# Queue enrichment (returns immediately with 202)
curl -X POST localhost:8080/contacts/<id>/enrich -H 'X-Tenant-ID: tenant-123'

# Check the result a few seconds later — "enriched_at" will be filled in
curl localhost:8080/contacts/<id> -H 'X-Tenant-ID: tenant-123'
```

Every request needs an `X-Tenant-ID` header. It decides which customer's data
you're working with.

**See isolation in action** — same contact ID, different tenant:

```bash
curl -i localhost:8080/contacts/<id> -H 'X-Tenant-ID: someone-else'
# 404 Not Found — not 403. We never confirm another tenant's record exists.
```

---

## Common commands

```bash
make up                # Start everything (Postgres + API) in Docker
make db                # Start only Postgres, to run the API on your machine
make run               # Run the API locally
make test              # Unit tests — no database needed, runs in seconds
make test-integration  # All tests, including ones against real PostgreSQL
make lint              # Formatting + go vet
make down              # Stop everything and delete the database volume
```

---

## How it works

Requests flow through four layers, each with one job:

```
   HTTP request
        │
   ┌────▼─────┐
   │ handler  │  Translates HTTP ⇄ Go. No business rules here.
   ├──────────┤
   │ service  │  Business rules. Knows nothing about HTTP or SQL.
   ├──────────┤
   │repository│  All database queries live here — and nowhere else.
   ├──────────┤
   │PostgreSQL│
   └──────────┘
```

Enrichment runs separately, in the background:

```
POST /contacts/{id}/enrich
        │
        ├──► writes a job row ──► returns 202 Accepted (in ~1ms)
        │
   Background workers pick jobs up, call the enrichment provider,
   and write results back. Failures retry automatically with a
   growing delay. If a worker dies, its job returns to the queue.
```

### Project layout

```
cmd/api/            Entry point: startup, HTTP servers, graceful shutdown
internal/
  config/           Environment configuration + startup validation
  model/            Core types: Contact, TenantID, EnrichmentJob, Cursor
  apierror/         All error types and their HTTP responses
  validation/       Input checking and cleanup
  database/         Connection pool + migration runner
  repository/       All SQL
  service/          Business logic
  enrichment/       Provider interface, job queue, background workers
  middleware/       Request ID, logging, tenant, timeouts, rate limiting
  handler/          HTTP routes and request/response shapes
  observability/    Logging and metrics setup
migrations/         Database schema (applied automatically at startup)
docs/openapi.yaml   Full API specification
```

---

## API reference

Full details, including every error code, are in
[`docs/openapi.yaml`](docs/openapi.yaml). The essentials:

### Headers

| Header | Required | Purpose |
|---|---|---|
| `X-Tenant-ID` | **Yes** | Which customer's data this request touches |
| `Content-Type: application/json` | On POST with a body | Rejected otherwise |
| `Idempotency-Key` | Optional | Makes retries safe — see below |
| `X-Request-ID` | Optional | Passed through to logs; generated if absent |

### `POST /contacts`

```json
{
  "first_name": "John",
  "last_name": "Smith",
  "email": "john@example.com",
  "company": "Acme"
}
```

`company` is optional; the rest are required. Emails are lowercased and trimmed
before saving.

Returns **201** with the created contact. Returns **409** if that email already
exists *for this tenant* — the same email is fine under a different tenant.

### `GET /contacts`

| Parameter | Default | Notes |
|---|---|---|
| `limit` | 25 | Max 100. Larger values are reduced, not rejected. |
| `cursor` | — | From the previous response's `next_cursor` |
| `status` | — | `active` or `archived` |
| `q` | — | Searches name, email and company. Min 2 characters. |

```json
{
  "data": [ { "id": "...", "first_name": "John", ... } ],
  "pagination": { "limit": 25, "has_more": true, "next_cursor": "eyJ0Ijoi..." }
}
```

To page through results, keep passing `next_cursor` until `has_more` is `false`.
Treat the cursor as an opaque string — don't try to build one yourself.

### `POST /contacts/{id}/enrich`

Returns **202 Accepted** straight away — the work hasn't happened yet. Poll
`GET /contacts/{id}` and watch for `enriched_at` to appear.

Safe to call repeatedly. A second request while one is already running returns
the same job with `"deduplicated": true` rather than starting a duplicate.

### Errors

Every error, on every endpoint, has the same shape:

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

Write your error handling against `code` — it's stable. `message` is for humans
and may be reworded. `fields` appears only for validation problems, and lists
**every** invalid field at once so you can fix a whole form in one go.

| Status | When |
|---|---|
| 400 | Malformed request — bad JSON, invalid ID, bad query parameter |
| 404 | Not found (also returned for another tenant's record — deliberately) |
| 409 | Duplicate contact, or a retry is still in flight |
| 413 / 415 | Body too large / wrong content type |
| 422 | JSON was valid but the content wasn't |
| 429 | Rate limited — check the `Retry-After` header |
| 503 | Temporary problem, safe to retry |
| 504 | Request took too long |

### Idempotency

If your client retries requests automatically, send an `Idempotency-Key` header
(a UUID works well) on `POST /contacts`:

- Retry with the **same key and body** → you get the original response back,
  with an `Idempotent-Replay: true` header. No duplicate is created.
- Same key with a **different body** → 422, because that's almost certainly a bug.
- Keys are scoped per tenant and expire after 24 hours.

Without a key, a retry after a lost response would get a 409 — technically
correct, but confusing, since your original request actually succeeded.

---

## Configuration

Everything is set via environment variables. The service **validates all of them
at startup and refuses to start** if anything is wrong, listing every problem at
once rather than one per restart.

Only `DATABASE_URL` is required. See [`.env.example`](.env.example) for the full
annotated list.

| Variable | Default | What it does |
|---|---|---|
| `DATABASE_URL` | *(required)* | PostgreSQL connection string |
| `HTTP_PORT` | `8080` | API port |
| `ADMIN_PORT` | `9090` | Metrics and health checks (keep internal) |
| `REQUEST_TIMEOUT` | `15s` | Max time for one request |
| `DB_MAX_OPEN_CONNECTIONS` | `20` | Connection pool size |
| `ENRICHMENT_WORKERS` | `4` | Background workers per instance |
| `RATE_LIMIT_RPS` | `50` | Requests per second, per tenant |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

Some settings depend on each other, and the service checks those relationships
too. For example, `ENRICHMENT_WORKERS` must be lower than
`DB_MAX_OPEN_CONNECTIONS` — otherwise background jobs would use up all the
database connections and starve actual API requests.

---

## Design decisions

The choices worth knowing about, and why.

### Tenant isolation is enforced by the compiler

The worst thing a multi-tenant system can do is show one customer another's
data. Usually that's prevented by remembering to add `WHERE tenant_id = ...` to
every query — which works until someone forgets.

Here it's structural. The tenant ID is a type that **cannot be created from a
plain string** outside one specific function. So this doesn't compile:

```go
repo.List(ctx, TenantID(requestBody.TenantID), filter)   // won't build
```

Three more layers back it up: every database method requires a tenant, an
automated test fails the build if any query is missing its tenant filter, and a
`tenant_id` in a request body is rejected outright rather than ignored.

### Emails are unique per tenant, not globally

Two different customers can both have `john@example.com` in their contacts —
they're unrelated businesses.

Making it globally unique would also leak information: if your create failed
because *someone else* already had that contact, you'd learn something about
another customer's data.

### Duplicate creates are handled by the database

Two identical requests arriving at the same moment can't both succeed. Rather
than checking "does this exist?" and then inserting — which has a gap where both
requests see "no" — the database's unique index decides, atomically:

```sql
INSERT INTO contacts (...) VALUES (...)
ON CONFLICT (tenant_id, email) DO NOTHING
```

One request wins, the other gets a 409. There's a test that fires 20 requests at
once and confirms exactly one row is created.

### Pagination uses cursors, not page numbers

Page numbers (`OFFSET`) have two problems: they get slower the deeper you go,
and if rows are added while you're paging, you'll **skip some and see others
twice**.

Cursors remember your position by value instead, so new data can't shift you
around, and page 10,000 is as fast as page 1.

### Enrichment happens in the background

Enrichment calls an outside provider. Doing that during the request would mean
our response time depends on theirs, and their outage becomes our outage.

Instead it's queued. The API responds in about a millisecond, and workers do the
real work. Failures retry with an increasing delay plus a bit of randomness, so
a recovering provider doesn't get hit by every retry at the same instant.

The queue is a PostgreSQL table rather than Redis or Kafka. At this scale that
gives everything needed — durability, retries, visibility, multiple workers —
without another piece of infrastructure to run. It's also behind an interface,
so swapping in SQS or Kafka later is a contained change.

### Errors never leak internals

Database errors, SQL text and stack traces go to the logs. Clients get a clean
message and a `request_id` they can quote in a bug report. There are tests that
deliberately trigger internal errors and assert none of that detail escapes.

### Timeouts everywhere

Slow clients and slow queries both get cut off, at several levels, so one stuck
request can't hold resources indefinitely. On shutdown the service stops
accepting new requests, finishes what's in flight, and lets background jobs
record their results — so deploys don't drop requests.

---

## Testing

```bash
make test              # Fast. No database required.
make test-integration  # Everything, against real PostgreSQL.
```

107 tests, split by what they're actually checking:

- **Unit tests** cover our own logic — validation, error handling, pagination
  rules, retry timing, HTTP status codes. These use fakes, because failures like
  "the database is down" are hard to trigger on demand.
- **Integration tests** run against a real PostgreSQL, because they verify
  *PostgreSQL's* behaviour: unique constraints under concurrency, cursor
  pagination correctness, and multiple workers claiming jobs without collision.
  A fake here would only prove we can imagine what the database does.
- **A build-blocking guard** scans the code for any query missing its tenant
  filter. It has its own test proving it can actually fail — a check that always
  passes is worse than no check.

Integration tests skip automatically if `TEST_DATABASE_URL` isn't set, so
`go test ./...` works on any machine.

> **Note:** these tests warn you about real problems. Running them against a live
> database found a bug where the job-claiming query was invalid SQL — enrichment
> would never have worked in production. No unit test could have caught it.

---

## Operations

### Health checks

| Endpoint | Purpose |
|---|---|
| `GET /healthz` | Is the process alive? Checks nothing external. |
| `GET /readyz` | Can it serve traffic? Checks the database. |

These are deliberately different. If the database has a hiccup, `/readyz` fails
and traffic stops being sent to the instance — but `/healthz` still passes, so
nothing gets restarted. Restarting every instance at once would only make a
struggling database worse.

### Metrics

Prometheus metrics are on the **admin port** (`:9090/metrics`), separate from the
API so it can be kept on an internal network. They cover request rates and
latency, database pool usage, and enrichment queue depth and failures.

Worth alerting on: queue depth climbing steadily, database connections near the
limit, or any panic at all.

### Logs

Structured JSON, one line per request, including `request_id`, `tenant_id`,
route, status and duration.

Contact details are **never** logged — names and email addresses are personal
data, and logs are seen by more people and kept differently than the database.

---

## Before production

The service is solid on data handling, failure recovery, monitoring and scaling.
Two things need attention first:

| Priority | Item |
|---|---|
| **Required** | **Real authentication.** Right now `X-Tenant-ID` is trusted as-is, which is only safe behind a gateway that verifies who's calling. Replacing it with a JWT or certificate check is a change to a single function — nothing else knows where the tenant came from. |
| **Required** | TLS everywhere, including to the database. |
| Recommended | Distributed tracing; run migrations as a deploy step rather than at startup; add PgBouncer as the fleet grows; set up alerting on the metrics already exposed. |

### Scaling notes

The API holds no state, so scaling out is just running more copies. The database
is the eventual limit — and specifically **connection capacity**, not speed.
PostgreSQL uses one process per connection, so many instances × a large pool
exhausts the server well before it's actually busy. PgBouncer is the standard
fix.

Background workers can be scaled separately by running the same image with
`ENRICHMENT_WORKER_ENABLED=false` on API instances.

---

## Troubleshooting

**`DATABASE_URL is required`** — the service won't start without it. Copy
`.env.example` to `.env` and fill it in.

**`WRITE_TIMEOUT must be greater than REQUEST_TIMEOUT`** — a deliberate check. If
the write timeout is shorter, the connection dies before the service can send
its own timeout response, and clients see a confusing reset instead.

**Integration tests are skipping** — set `TEST_DATABASE_URL`. Point it at a
throwaway database; the tests clear the tables between runs.

**`go test -race` fails on Windows** — the race detector needs a C compiler.
Install mingw-w64 GCC (`winget install BrechtSanders.WinLibs.POSIX.UCRT`) and
open a new terminal.

**Enrichment never completes** — check `ENRICHMENT_WORKER_ENABLED` is `true` and
look at `enrichment_queue_depth` on the metrics endpoint. The demo provider also
fails a configurable share of jobs on purpose, so the retry logic gets exercised.
