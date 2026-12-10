# Log Ingestion Platform in Go: Expanded Specification and Build Plan

Dec 10, 2026 · @Abraham

## 1. Overview

You are building one Go service. It accepts structured logs over HTTP, holds them in a bounded channel, groups them into batches in worker goroutines, and writes each batch to PostgreSQL in a single operation. A query API and Prometheus metrics sit beside it. The finished project should prove three things to a hiring manager:

1. You can reason about Go concurrency: channels, `select`, `context`, and the order in which things must shut down.
2. You can make database writes efficient *and* safe to retry.
3. You measure what you build instead of guessing.

This document builds on the original spec. It adds concrete contracts (validation limits, error format, DDL), corrections where the original leaves a trap, the concurrency design with code skeletons, a failure model, and an 8-week plan where every phase ends in something you can demo.

### Delivery guarantees, by version

State these plainly in the README. Knowing exactly what your system does *not* guarantee is one of the strongest signals in a backend interview.

| Version | What `202 Accepted` means | Lost if the process crashes? | Duplicates possible? |
| --- | --- | --- | --- |
| v1 MVP (Phases 1–8) | The event is in the in-memory queue | Yes: queued events and unwritten batches | Not from server retries (insert is idempotent on `id`). Yes if a client re-sends after a timeout |
| v1.1 Idempotency (Phase 6 extra) | Same as v1 | Yes | No, when the client supplies its own `event_id` |
| v2 Write-ahead log (Milestone 9) | The event is fsynced to local disk | No, short of losing the disk | No |

### Targets

- 100 concurrent clients, 10,000+ events per run, at least **1,000 events/s** on your laptop. Treat 1,000/s as the floor, not the goal: Phase 8 exists to find the real ceiling and explain what sets it.
- p95 ingest latency stays low because the handler never touches the database. Record the actual number in Phase 8.
- Zero events lost on a clean shutdown (`SIGTERM`), proven by a test.

### Out of scope for v1

As in the original: no Kafka, Redis, RabbitMQ or Kubernetes, no Elasticsearch replacement, no multi-node cluster. The point is to build the queue yourself with Go primitives first.

## 2. Architecture and key decisions

The architecture is a bounded queue between a fast edge and a slow database: handlers validate and enqueue in microseconds, workers batch and write at the database's pace, and a full queue pushes back on clients instead of growing memory.

&#91;embedded content: System architecture · 8 components around one bounded queue\]

The top row works in microseconds; the bottom row works at the database's pace. The queue between them absorbs bursts, and when it is full the API answers `503` instead of waiting.

### Decision record

Write each of these up as a short ADR in `docs/adr/`. Interviewers ask "why", and these are your answers.

| # | Decision | Choice | Why |
| --- | --- | --- | --- |
| D1 | Batch ownership | One shared buffered channel; N workers; **each worker owns its own batch slice and its own ticker** | A Go channel is safe for many senders and many receivers. Private batches need no mutex, so there is nothing to race on |
| D2 | Full queue | Enqueue with a timeout (`INGEST_TIMEOUT`); on timeout return `503` with `Retry-After` | Never block a handler forever and never drop silently. The client learns the system is saturated |
| D3 | Event IDs | UUIDv7, generated in the service **before** enqueue | Time-ordered IDs keep B-tree inserts near the right edge of the index. A fixed ID also makes a retried batch idempotent |
| D4 | Bulk write | `COPY` into a temporary staging table, then `INSERT … SELECT … ON CONFLICT (id) DO NOTHING`, in one transaction | Plain `COPY` is fastest but fails the whole batch on a duplicate key. Duplicates appear exactly when a write times out after the commit and you retry. Phase 8 benchmarks all four strategies (section 4) |
| D5 | Retries | In the worker, bounded exponential backoff with jitter | While a worker retries it stops reading, the queue fills, and clients get `503`. A slow database surfaces as backpressure, not unbounded memory |
| D6 | Bad data | Classify errors as transient or permanent; on permanent, **bisect** the batch to isolate the bad rows; send those to a dead-letter store | One bad row must not take 499 good ones down with it |
| D7 | Shutdown order | Stop HTTP → close queue → workers drain and flush → wait → close DB pool | Closing the channel while a handler can still send panics with `send on closed channel` |
| D8 | Dependencies | Standard library `net/http` (Go 1.22+ routing patterns), `log/slog`, `pgx/v5` + `pgxpool`, `prometheus/client_golang`, `google/uuid`, `golang-migrate` | Few dependencies, all industry standard. No web framework: routing patterns now cover `GET /api/v1/logs/{id}` |
| D9 | Storage boundary | Small interfaces defined where they are used: `BatchWriter` (workers) and `LogReader` (query service) | Workers can be tested with a fake writer; Postgres and JSON-file backends are swappable |
| D10 | Pool size | `DB_MAX_CONNECTIONS ≥ WORKER_COUNT + 2`, validated at startup | Each flushing worker holds a connection. The query API and readiness probe need headroom or they starve under load |

### Corrections to the original spec

- **Overlapping packages.** `storage/postgres/log_repository.go` and `repository/log_repository.go` do the same job, and so do `queue/worker.go` and `processor/`. Section 11 gives a leaner layout with one home for each concern.
- **Retry settings are incomplete.** `MAX_RETRIES` alone isn't enough. Add `RETRY_BASE_DELAY`, `RETRY_MAX_DELAY` and `DB_WRITE_TIMEOUT` (section 3).
- **Readiness must fail during shutdown.** Otherwise a load balancer keeps sending traffic to a process that is draining.
- **Offset pagination with `total` gets slow** on a large table. Keep it for v1 as specified, then add cursor pagination (section 3).
- **Bulk partial acceptance needs a defined response shape.** Section 3 specifies per-event results.
- **The "COPY should be evaluated" requirement** becomes a concrete benchmark with four strategies, so the evaluation has numbers behind it.

## 3. Functional specification

Every contract below is precise enough to write a test against before writing the code.

### 3.1 Domain model

Keep the HTTP request shape (a DTO in `handler`) separate from the domain type (in `domain`). The service turns one into the other while it validates.

```go
package domain

type Severity string

const (
    Debug   Severity = "DEBUG"
    Info    Severity = "INFO"
    Warning Severity = "WARNING"
    Error   Severity = "ERROR"
    Fatal   Severity = "FATAL"
)

type LogEvent struct {
    ID             uuid.UUID       // UUIDv7, set by the service
    ServiceName    string
    Severity       Severity
    Message        string
    Metadata       json.RawMessage // validated JSON object, passed to jsonb untouched
    EventTimestamp time.Time       // UTC
    IngestedAt     time.Time       // UTC, set by the service
}
```

Use `json.RawMessage` for metadata rather than `map[string]any`. You only check that it is a JSON object and within size, then hand the bytes straight to `jsonb`. This skips a decode and re-encode for every event.

### 3.2 Validation and normalisation rules

| Field | Rule | Normalisation |
| --- | --- | --- |
| `service_name` | Required; 1–100 chars; matches `^[a-z0-9][a-z0-9._-]*$` after normalising | Trim spaces, lowercase |
| `severity` | Required; one of the five levels | Uppercase; accept `WARN` as `WARNING` |
| `message` | Required; 1 to `MAX_MESSAGE_BYTES` (default 8 KiB); valid UTF-8; no NUL byte | Trim trailing whitespace |
| `event_timestamp` | Required; RFC 3339; no more than `MAX_CLOCK_SKEW` (5 min) in the future; no older than `MAX_EVENT_AGE` (7 days) | Convert to UTC |
| `metadata` | Optional; must be a JSON object, not an array or scalar; ≤ `MAX_METADATA_BYTES` (16 KiB); no `\u0000` | Missing becomes `{}` |
| `event_id` (v1.1) | Optional; a valid UUID if present | Used as the ID instead of generating one |
| Unknown fields | Rejected (`DisallowUnknownFields`) | Catches typos such as `servce_name` |

The NUL rules matter: Postgres rejects NUL bytes in `text` and `\u0000` in `jsonb`. Without these checks, one bad event fails a whole batch at write time.

Request limits: `Content-Type` must be `application/json` (else `415`). Body capped with `http.MaxBytesReader` at `MAX_BODY_BYTES` (1 MiB). Bulk requests hold at most `MAX_BULK_EVENTS` (1,000).

### 3.3 API contract

| Method and path | Success | Errors |
| --- | --- | --- |
| `POST /api/v1/logs` | `202` with `event_id` | `400 invalid_json`, `413 payload_too_large`, `415 unsupported_media_type`, `422 validation_failed`, `503 queue_full`, `503 shutting_down`; later `401 unauthorized`, `429 rate_limited` |
| `POST /api/v1/logs/bulk` | `202` with per-event results (even if some were rejected) | `400`, `413`, `415` for the whole request; `422` only if every event is invalid |
| `GET /api/v1/logs` | `200` with `data` and `pagination` | `400 invalid_query` |
| `GET /api/v1/logs/{id}` | `200` with one event | `400 invalid_id`, `404 not_found` |
| `GET /api/v1/failed-batches` | `200` with dead-lettered batches (summary, error, count) | `401` once auth exists |
| `GET /health` | `200` while the process is running (liveness) | none |
| `GET /ready` | `200` with each check | `503` if the database is unreachable or the service is shutting down |
| `GET /metrics` | Prometheus text format | none |

Use `400` for a body that is not JSON, and `422` for JSON that breaks a rule. Every error uses one envelope:

```json
{
  "error": {
    "code": "validation_failed",
    "message": "request has invalid fields",
    "request_id": "0193b0f2-...",
    "details": [
      { "field": "severity", "issue": "must be one of DEBUG, INFO, WARNING, ERROR, FATAL" }
    ]
  }
}
```

The bulk endpoint validates every event first, then enqueues the valid ones in order. If the queue fills partway, the remaining valid events get `queue_full`, so the client knows exactly which to resend:

```json
{
  "status": "partial",
  "accepted": 1,
  "rejected": 1,
  "results": [
    { "index": 0, "status": "accepted", "event_id": "0193b0f2-..." },
    { "index": 1, "status": "rejected",
      "error": { "code": "validation_failed",
                 "details": [{ "field": "message", "issue": "required" }] } }
  ]
}
```

`status` is `accepted`, `partial` or `rejected`.

**Query parameters** for `GET /api/v1/logs`: `service_name`, `severity`, `start_time` and `end_time` (RFC 3339, start before end, window at most 31 days), `page` (≥ 1, default 1), `limit` (1–200, default 50). Results are sorted by `event_timestamp DESC, id DESC` so pages are stable. In v1.2, add `cursor` (an opaque base64 of the last row's timestamp and ID) and return `next_cursor`. This is keyset pagination, which stays fast on page 10,000 where `OFFSET` does not.

### 3.4 Configuration

Load everything from the environment. Validate at startup, collect **all** problems with `errors.Join`, print them together and exit with code 1.

| Variable | Default | Validation |
| --- | --- | --- |
| `APP_PORT` | 8080 | 1–65535 |
| `DATABASE_URL` | required | Parses as a URL |
| `DB_MAX_CONNECTIONS` | 10 | ≥ `WORKER_COUNT` + 2 |
| `QUEUE_CAPACITY` | 10000 | ≥ `BATCH_SIZE` |
| `WORKER_COUNT` | 4 | 1–64 |
| `BATCH_SIZE` | 500 | 1–10000 |
| `FLUSH_INTERVAL` | 5s | 100ms–60s |
| `INGEST_TIMEOUT` | 250ms | 0–5s (the original's 2s holds a handler goroutine a long time when saturated) |
| `MAX_ATTEMPTS` | 4 | 1–10 (the first try plus 3 retries; replaces `MAX_RETRIES`) |
| `RETRY_BASE_DELAY` | 200ms | > 0 |
| `RETRY_MAX_DELAY` | 5s | ≥ base |
| `DB_WRITE_TIMEOUT` | 10s | > 0 |
| `SHUTDOWN_TIMEOUT` | 30s | > `DB_WRITE_TIMEOUT` |
| `MAX_BODY_BYTES` | 1 MiB | > 0 |
| `MAX_BULK_EVENTS` | 1000 | 1–10000 |
| `MAX_MESSAGE_BYTES` | 8192 | > 0 |
| `MAX_METADATA_BYTES` | 16384 | > 0 |
| `MAX_CLOCK_SKEW` | 5m | ≥ 0 |
| `MAX_EVENT_AGE` | 168h | > 0 |
| `STORAGE_BACKEND` | postgres | `postgres` or `file` |
| `FILE_STORAGE_DIR` | ./data | Writable when backend is `file` |
| `DEAD_LETTER_CAPACITY` | 100 | Batches kept in memory |
| `LOG_LEVEL` / `LOG_FORMAT` | info / json | Known values |
| `API_KEYS` | empty (auth off) | Phase 7: `service:key` pairs |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | 100 / 200 | Per API key |
| `PPROF_ADDR` | empty (off) | e.g. `localhost:6060` |

## 4. Database design

The `logs` table is write-heavy, so every index is a cost paid on each insert. Start lean, measure with `EXPLAIN ANALYZE` in Phase 7, and only keep the indexes your queries actually use.

### 4.1 Migrations

`migrations/001_create_logs_table.up.sql`:

```sql
CREATE TABLE logs (
    id              uuid         PRIMARY KEY,
    service_name    varchar(100) NOT NULL,
    severity        varchar(20)  NOT NULL
        CHECK (severity IN ('DEBUG','INFO','WARNING','ERROR','FATAL')),
    message         text         NOT NULL,
    metadata        jsonb        NOT NULL DEFAULT '{}'::jsonb,
    event_timestamp timestamptz  NOT NULL,
    ingested_at     timestamptz  NOT NULL
);

-- Filter by service (+ severity) over a time range: the main query
CREATE INDEX idx_logs_svc_sev_ts ON logs (service_name, severity, event_timestamp DESC);
-- Filter by severity across all services ("every ERROR today")
CREATE INDEX idx_logs_sev_ts     ON logs (severity, event_timestamp DESC);
-- Time range with no other filter
CREATE INDEX idx_logs_event_ts   ON logs (event_timestamp DESC);
-- Ingestion lag and retention jobs
CREATE INDEX idx_logs_ingested   ON logs (ingested_at);
```

`001_create_logs_table.down.sql`: `DROP TABLE logs;`

`002_create_dead_letters.up.sql`:

```sql
CREATE TABLE dead_letters (
    id         bigserial   PRIMARY KEY,
    failed_at  timestamptz NOT NULL DEFAULT now(),
    error_code text        NOT NULL,   -- Postgres SQLSTATE, e.g. 22P05
    error      text        NOT NULL,
    event      jsonb       NOT NULL    -- the full event as it was queued
);
```

The original spec asks for a standalone `service_name` index. You don't need it: the composite index starts with `service_name`, so it already serves that query. The `CHECK` constraint repeats what the service validates. That's deliberate defence in depth, and it is free.

Run migrations from a one-shot `migrate/migrate` container in Compose. The app service declares `depends_on: { migrate: { condition: service_completed_successfully } }`, so it never starts against a missing table.

### 4.2 Bulk-insert strategies

Build all four behind the same `BatchWriter` interface. Phase 8 benchmarks them, and the results table becomes the centrepiece of your README.

| Strategy | How it works | Safe to retry? | Notes |
| --- | --- | --- | --- |
| A. Row by row | A loop of `INSERT … ON CONFLICT DO NOTHING` | Yes | The spec's anti-pattern. Build it only as the baseline |
| B. Multi-row `unnest` | `INSERT INTO logs (…) SELECT * FROM unnest($1::uuid[], $2::text[], …) ON CONFLICT (id) DO NOTHING` | Yes | One statement, seven array parameters. Avoids Postgres's 65,535 bind-parameter limit, which caps `VALUES ($1,…)` at about 9,000 rows of 7 columns |
| C. Direct `COPY` | `pgx.CopyFrom` straight into `logs` | **No** | Fastest. A single duplicate ID fails the whole batch with `23505 unique_violation` |
| D. `COPY` to staging + insert | `COPY` into a temp table, then `INSERT … SELECT … ON CONFLICT DO NOTHING` | Yes | Close to C's speed and idempotent. **The default (D4)** |

Strategy D:

```go
func (s *Store) WriteBatch(ctx context.Context, events []domain.LogEvent) error {
    tx, err := s.pool.Begin(ctx)
    if err != nil {
        return err
    }
    defer tx.Rollback(ctx) // no-op once committed

    if _, err := tx.Exec(ctx,
        `CREATE TEMP TABLE logs_stage (LIKE logs INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
        return err
    }

    cols := []string{"id", "service_name", "severity", "message",
        "metadata", "event_timestamp", "ingested_at"}
    _, err = tx.CopyFrom(ctx, pgx.Identifier{"logs_stage"}, cols,
        pgx.CopyFromSlice(len(events), func(i int) ([]any, error) {
            e := events[i]
            return []any{e.ID, e.ServiceName, string(e.Severity), e.Message,
                e.Metadata, e.EventTimestamp, e.IngestedAt}, nil
        }))
    if err != nil {
        return err
    }

    if _, err := tx.Exec(ctx,
        `INSERT INTO logs SELECT * FROM logs_stage ON CONFLICT (id) DO NOTHING`); err != nil {
        return err
    }
    return tx.Commit(ctx)
}
```

One optimisation to measure in Phase 8: creating the temp table on every batch has a cost. Instead, create it once per connection (in the pool's `AfterConnect` hook) and `TRUNCATE` it at the start of each batch.

### 4.3 Later: partitioning and retention (Milestone 10)

Range-partition `logs` by `event_timestamp`, one partition per day. Two consequences to plan for:

- The primary key must include the partition key, so it becomes `(id, event_timestamp)`, and `ON CONFLICT` targets both columns. That's safe, since both are fixed before the event is queued.
- Retention becomes `DROP TABLE logs_2026_12_01` instead of a large `DELETE`. Dropping a partition is instant and leaves no dead rows to vacuum.

## 5. Pipeline and concurrency design

Three pieces carry the whole pipeline: a queue that can be closed safely, workers that each own a batch, and a shutdown sequence in the right order. Get these right and the rest is plumbing.

### 5.1 The queue

```go
var (
    ErrQueueFull = errors.New("queue full")
    ErrClosed    = errors.New("queue closed")
)

type Queue struct {
    ch      chan domain.LogEvent
    timeout time.Duration
    mu      sync.RWMutex
    closed  bool
}

func (q *Queue) Enqueue(ctx context.Context, e domain.LogEvent) error {
    q.mu.RLock()
    defer q.mu.RUnlock()
    if q.closed {
        return ErrClosed
    }
    select { // fast path: room in the buffer, no timer allocated
    case q.ch <- e:
        return nil
    default:
    }
    t := time.NewTimer(q.timeout)
    defer t.Stop()
    select {
    case q.ch <- e:
        return nil
    case <-t.C:
        return ErrQueueFull
    case <-ctx.Done(): // client went away
        return ctx.Err()
    }
}

func (q *Queue) Close() {
    q.mu.Lock() // waits for every in-flight Enqueue to finish
    defer q.mu.Unlock()
    if !q.closed {
        q.closed = true
        close(q.ch)
    }
}

func (q *Queue) Len() int { return len(q.ch) }
func (q *Queue) Cap() int { return cap(q.ch) }
```

Why the `RWMutex`: closing a channel while another goroutine sends on it panics. Many `Enqueue` calls hold the read lock together; `Close` takes the write lock, so it waits until no send is in progress. After that, every `Enqueue` sees `closed` and returns `ErrClosed`. That maps to `503 shutting_down`.

Sizing: at 1,000 events/s, a 10,000-slot queue buys about 10 seconds of database stall before clients see `503`. Measure the memory per event in Phase 8 rather than guessing.

### 5.2 The worker

```go
func (w *Worker) Run(writeCtx context.Context, in <-chan domain.LogEvent) {
    batch := make([]domain.LogEvent, 0, w.batchSize)
    ticker := time.NewTicker(w.flushInterval)
    defer ticker.Stop()

    flush := func(reason string) {
        if len(batch) == 0 {
            return
        }
        w.persist(writeCtx, batch, reason) // retries inside; never returns an error
        // A fresh slice, not batch[:0]: persist may have kept the old one
        // in the dead-letter store, and reusing it would overwrite those events.
        batch = make([]domain.LogEvent, 0, w.batchSize)
    }

    for {
        select {
        case e, ok := <-in:
            if !ok { // queue closed and fully drained
                flush("shutdown")
                return
            }
            batch = append(batch, e)
            if len(batch) >= w.batchSize {
                flush("size")
                ticker.Reset(w.flushInterval)
            }
        case <-ticker.C:
            flush("timer")
        }
    }
}
```

Three details are deliberate:

- **No `ctx.Done()` case in the loop.** A worker stops when the channel is closed *and empty*, not when a signal arrives. Stopping on the signal would drop every queued event. `writeCtx` only bounds the database calls, and it is cancelled when the hard shutdown deadline passes.
- **A fresh slice after each flush.** Reusing the backing array is the classic Go aliasing bug.
- **`ticker.Reset` after a size flush.** This stops the timer from firing a moment later on a near-empty batch.

The processor starts `WORKER_COUNT` workers on the same channel, tracks them with a `sync.WaitGroup`, and exposes `Wait(ctx)`. `Wait` returns when every worker has exited, or when `ctx` expires first.

### 5.3 The shutdown sequence

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()

writeCtx, cancelWrites := context.WithCancel(context.Background())
proc.Start(writeCtx, q.C())
go func() {
    if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
        logger.Error("http server failed", "err", err)
        stop()
    }
}()

<-ctx.Done()
health.SetShuttingDown() // /ready now returns 503

shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
defer cancel()

_ = srv.Shutdown(shutdownCtx) // stop accepting; wait for in-flight handlers
q.Close()                     // no more sends; workers drain the rest
if err := proc.Wait(shutdownCtx); err != nil {
    logger.Error("shutdown deadline hit", "events_left", q.Len())
    cancelWrites()            // abort in-flight DB writes; those batches are dead-lettered
    proc.Wait(context.Background())
}
pool.Close()
```

This maps one-to-one onto the eight steps of FR-011:

1. Stop accepting new requests: `srv.Shutdown` closes the listeners.
2. Let active requests finish: `srv.Shutdown` waits for handlers.
3. Stop new queue submissions: `q.Close()`.
4. Drain queued events: workers keep reading until the channel is empty.
5. Flush remaining batches: the `!ok` branch.
6. Complete or report outstanding writes: `proc.Wait`, and on timeout the count of events left behind.
7. Close database connections: `pool.Close()`.
8. Terminate workers: each `Run` returns and `Wait` confirms it.

In Docker, set `stop_grace_period` above `SHUTDOWN_TIMEOUT` (for example 40s versus 30s). Otherwise Docker sends `SIGKILL` before your drain finishes.

## 6. Failure handling

Every batch ends in exactly one of three places: the `logs` table, the `dead_letters` table (rows Postgres rejected), or the failed-batch file (Postgres was unreachable). Nothing is dropped without a record and a metric.

### 6.1 Classify before you retry

Retrying a bad row wastes four attempts and blocks the worker. Not retrying a network blip loses a good batch. So the first job is telling them apart.

| Class | Examples (Postgres SQLSTATE) | Action |
| --- | --- | --- |
| Transient | Network errors; `DB_WRITE_TIMEOUT` exceeded; `08xxx` connection exceptions; `40001` serialization failure; `40P01` deadlock; `53300` too many connections; `57P01` admin shutdown | Back off and retry, up to `MAX_ATTEMPTS` |
| Permanent: data | `22xxx` data exceptions (e.g. `22021` invalid byte sequence, `22P05` untranslatable character); `23xxx` constraint violations (e.g. `23514` check) | Bisect the batch; dead-letter only the bad rows |
| Permanent: schema | `42P01` undefined table; `42703` undefined column | Don't retry. Write the batch to the failed-batch file, log at `ERROR`, mark readiness degraded. This is a deployment bug |
| Shutting down | `writeCtx` cancelled | Stop retrying; write the batch to the failed-batch file |

```go
func classify(err error) errClass {
    var pgErr *pgconn.PgError
    if errors.As(err, &pgErr) {
        switch {
        case strings.HasPrefix(pgErr.Code, "22"), strings.HasPrefix(pgErr.Code, "23"):
            return permanentData
        case strings.HasPrefix(pgErr.Code, "42"):
            return permanentSchema
        }
    }
    return transient // network errors, timeouts, everything else
}
```

### 6.2 Backoff with full jitter

Keep the delay calculation a pure function so it can be unit-tested without sleeping:

```go
// attempt starts at 0. rnd is rand.Int64N from math/rand/v2 (injectable in tests).
func Backoff(attempt int, base, max time.Duration, rnd func(int64) int64) time.Duration {
    d := base << attempt
    if d <= 0 || d > max { // d <= 0 guards against shift overflow
        d = max
    }
    return time.Duration(rnd(int64(d)) + 1)
}
```

With the defaults (200 ms base, 5 s cap, 4 attempts), a batch waits at most about 1.4 s across three retries. Jitter matters because four workers hitting a recovering database at the same instant knock it over again. The sleep itself selects on a timer and on `writeCtx.Done()`, so shutdown is never stuck behind a backoff.

### 6.3 Bisect to isolate bad rows

```go
func (w *Worker) writeIsolating(ctx context.Context, events []domain.LogEvent) error {
    err := w.store.WriteBatch(ctx, events)
    if err == nil || classify(err) != permanentData {
        return err // success, or a transient error the caller retries
    }
    if len(events) == 1 {
        w.deadLetters.Record(ctx, events[0], err) // into the dead_letters table
        return nil
    }
    mid := len(events) / 2
    if err := w.writeIsolating(ctx, events[:mid]); err != nil {
        return err
    }
    return w.writeIsolating(ctx, events[mid:])
}
```

A failed transaction rolls back completely, so bisecting never half-writes anything. One bad row in a batch of 512 costs about 18 extra writes (2 × log₂ 512). The validation rules in section 3.2 should make this path rare; bisection is the safety net for what validation misses.

### 6.4 The ambiguous commit

If `DB_WRITE_TIMEOUT` fires after Postgres received `COMMIT` but before the reply arrived, you cannot know whether the batch was saved. You retry, and the IDs fixed before enqueue (D3) plus `ON CONFLICT DO NOTHING` (D4) make that retry harmless. Expect an interviewer to ask about this exact scenario.

### 6.5 Where failed batches go

When retries run out, the database is probably down, so the database is the wrong place to record the failure. Instead:

1. Append the batch to `data/failed/YYYY-MM-DD.jsonl`, one event per line. This survives a restart.
2. Keep a summary in an in-memory ring of `DEAD_LETTER_CAPACITY` batches, served by `GET /api/v1/failed-batches`. The oldest are evicted; the file keeps everything.
3. Increment `failed_batches_total` and `failed_events_total`.
4. Replay later with `go run ./cmd/replay data/failed/*.jsonl`. It pushes the events back through `WriteBatch`, which is safe because inserts are idempotent.

### 6.6 Later: write-ahead log (Milestone 9)

This closes the "lost on crash" gap in v1. The handler appends each event to a segment file and calls `fsync` before returning `202`, using group commit: one `fsync` covers every request that arrived in the last few milliseconds. A checkpoint file records the highest sequence number persisted to Postgres. On startup, the service replays segments past the checkpoint, and deletes fully persisted segments. The trade-off you measure is `fsync` latency added to every request.

## 7. Observability

The metrics below answer the three questions you will be asked about this system: how fast is it, where does it wait, and what does it lose. The names follow Prometheus conventions: counters end in `_total`, durations are in `_seconds`.

### 7.1 Metrics catalogue

| Metric | Type | Labels | What it tells you |
| --- | --- | --- | --- |
| `http_requests_total` | Counter | `route`, `method`, `code` | Request volume and error rates |
| `http_request_duration_seconds` | Histogram | `route` | Ingest latency (the spec's `ingestion_latency`) |
| `logs_received_total` | Counter | `endpoint` | Events that arrived, valid or not |
| `logs_accepted_total` | Counter | none | Events that entered the queue |
| `logs_rejected_total` | Counter | `reason` | `validation_failed`, `queue_full`, `shutting_down`, `too_large` |
| `logs_persisted_total` | Counter | none | Events committed to storage |
| `queue_length` | Gauge (`GaugeFunc` over `len(ch)`) | none | Current backlog |
| `queue_capacity` | Gauge | none | Configured size |
| `batch_size` | Histogram, buckets 1, 10, 50, 100, 250, 500, 1000 | none | Distribution of flush sizes; the mean comes from `_sum / _count` |
| `batch_flush_total` | Counter | `reason` (`size`, `timer`, `shutdown`) | Whether batches fill up or time out |
| `batch_flush_duration_seconds` | Histogram | none | Time spent writing a batch |
| `ingest_to_persist_seconds` | Histogram | none | **New:** end-to-end lag, now minus `IngestedAt` at commit |
| `storage_errors_total` | Counter | `class` | Transient, data or schema errors |
| `storage_retries_total` | Counter | none | How often backoff is used |
| `failed_batches_total`, `failed_events_total` | Counter | none | Batches that went to the failed-batch file |
| `dead_letter_rows_total` | Counter | none | Rows isolated by bisection |
| `db_pool_acquired_conns`, `db_pool_acquire_wait_seconds_total` | Gauge, counter | none | From `pgxpool.Stat()`: is the pool the bottleneck? |

The Go runtime and process collectors (`go_*`, `process_*`) come with the client library for free.

Never use `service_name` as a metric label. It comes from clients, so a buggy producer could create unlimited time series. Once API keys exist (Phase 7), you can label by key, because that set is bounded.

### 7.2 Key queries

| Question | PromQL |
| --- | --- |
| Throughput (events/s) | `rate(logs_persisted_total[1m])` |
| Batch efficiency (events per write) | `rate(logs_persisted_total[5m]) / rate(batch_flush_total[5m])` |
| Queue utilisation | `queue_length / queue_capacity` |
| p95 ingest latency | `histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{route="/api/v1/logs"}[5m])))` |
| p95 end-to-end lag | `histogram_quantile(0.95, sum by (le) (rate(ingest_to_persist_seconds_bucket[5m])))` |
| Reject rate by reason | `sum by (reason) (rate(logs_rejected_total[5m]))` |

### 7.3 Grafana dashboard

Provision the dashboard from JSON in `deployments/grafana/` so it appears on `docker compose up` with no clicking. Panels:

1. Accepted versus persisted per second (the gap between the lines is the backlog growing).
2. Queue utilisation, with a threshold line at 80%.
3. Batch efficiency and flush reasons.
4. Flush duration p50, p95 and p99.
5. Ingest latency p95 and end-to-end lag p95.
6. Rejects by reason, storage errors by class, retries.
7. Pool connections in use.

### 7.4 Logging

- `log/slog` with a JSON handler, level from `LOG_LEVEL`.
- Request-ID middleware: reuse an incoming `X-Request-ID` or generate one, put it in the context, echo it in the response header and every error body.
- One line per request: method, route, status, duration, request ID.
- One line per flush at `DEBUG`; retries at `WARN`; failed batches at `ERROR`.
- Never log message bodies or metadata. Producers will eventually send personal data in them.

### 7.5 Health, readiness and profiling

- `GET /health` returns `200 {"status":"ok"}` whenever the process can answer. It checks nothing else, so the orchestrator restarts only processes that are truly stuck.
- `GET /ready` returns `200` only if a database ping succeeds within 1 s and the service is not shutting down. Cache the ping result for 2 s so probes don't load the database. The body reports each check and the queue utilisation:

```json
{ "status": "ready",
  "checks": { "database": "ok", "shutting_down": false, "queue_utilisation": 0.12 } }
```

- `net/http/pprof` is mounted on a separate server at `PPROF_ADDR` (for example `localhost:6060`), never on the public port. You will use it in Phase 8.

## 8. Testing strategy

Test the claims you make in the README: no loss on shutdown, no duplicates, retries recover, bad rows are isolated. Each claim gets a named test that proves it.

### 8.1 Layers

| Layer | What it covers | Tools |
| --- | --- | --- |
| Unit | Validation and normalisation (table-driven), `Backoff`, `classify`, config loading, bulk result building | `testing`, `t.Setenv` for config |
| Handler | Status codes, error envelope, size limits, content type | `net/http/httptest` with a fake service |
| Processor | Batching, flushing, retries, shutdown | A fake `BatchWriter` that records batches, fails N times or blocks on demand; `testing/synctest` (stable since Go 1.25) so timer tests run instantly and deterministically |
| Integration | Every `WriteBatch` strategy, idempotency, bisection, query filters and pagination | `testcontainers-go` Postgres module, migrations applied per test package |
| End to end | HTTP in, rows out, through the real pool | The full app started in-process against the test container |
| Concurrency | Data races, goroutine leaks | `go test -race ./...` on every CI run; `go.uber.org/goleak` in the processor's `TestMain` |
| Fuzz | The decoder and validator never panic on any input | Native Go fuzzing: `FuzzDecodeEvent` |
| Load | Throughput and latency | k6 (section 10) |

### 8.2 Tests that prove the claims

1. `TestShutdownDrainsQueue`: enqueue 10,000 events against a slow fake writer, trigger shutdown, assert the writer received exactly 10,000 unique IDs.
2. `TestConcurrentProducersNoLossNoDupes`: 100 goroutines enqueue while 8 workers run, under `-race`. The set of written IDs equals the set enqueued.
3. `TestSizeFlush`: a full batch is written immediately, without waiting for the timer.
4. `TestTimerFlushesPartialBatch`: with `synctest`, 3 events are written once `FLUSH_INTERVAL` passes.
5. `TestQueueFullReturns503`: a blocked writer plus a tiny queue gives `503 queue_full` and a `Retry-After` header.
6. `TestEnqueueAfterCloseIsSafe`: returns `ErrClosed` and does not panic.
7. `TestTransientErrorRetriesThenSucceeds`: the writer fails twice, then the batch is persisted once and `storage_retries_total` is 2.
8. `TestRetriesExhaustedGoToFailedFile`: the JSONL file holds the batch, and the replay command restores it.
9. `TestBisectIsolatesPoisonRow` (integration): bypass validation to insert one event whose metadata contains `\u0000`. Exactly 1 row lands in `dead_letters` and the other 499 in `logs`.
10. `TestRewriteIsIdempotent` (integration): write the same batch twice; the row count doesn't change. Run it against strategies A, B and D, and assert that C fails.
11. `TestBulkPartialAcceptance`: mixed valid and invalid events produce the documented per-event results.
12. `TestReadyFailsDuringShutdown`.

Aim for about 80% coverage on `service`, `processor` and `storage`. Don't chase coverage in `main` or routing glue.

## 9. Build plan

Eight weeks, one phase per week, at roughly 10–12 hours a week. Every week ends with a tagged release that runs and demos. If you have more time, compress the plan; don't add scope.

&#91;embedded content: Build plan · 8 weekly releases\]

Two changes to the original ordering: a JSON-file storage backend arrives in week 4, so the pipeline works end to end before Postgres exists; and basic `GET` endpoints move into week 5, because you need them to verify that writes landed.

### Week 1: Foundation (Phase 1) → `v0.1.0`

- `go mod init`, directory layout (section 11), Makefile, `.env.example`, `.gitignore`.
- `config` package with defaults and validation that reports every error at once.
- `domain.LogEvent`, the request DTO, and a decoder using `MaxBytesReader` and `DisallowUnknownFields`.
- Validation and normalisation (section 3.2) with table-driven tests.
- HTTP server with `GET /health`, `slog`, and `signal.NotifyContext` for a clean exit.
- CI on GitHub Actions: `go vet`, `golangci-lint`, `go test -race ./...`.

**Done when:** `make run` starts the server; invalid JSON returns `400`; every validation rule has a passing test; CI is green.

**Go concepts:** modules, packages, structs, pointers, interfaces, error wrapping with `%w`, JSON tags, `context`.

### Week 2: Ingestion API (Phase 2) → `v0.2.0`

- `POST /api/v1/logs` and `POST /api/v1/logs/bulk` with per-event results.
- UUIDv7 IDs and `ingested_at` set in the service layer.
- The error envelope (section 3.3) and every status code in the contract.
- Middleware: request ID, structured access log, panic recovery.
- The service hands events to a `Sink` interface; for now a stub that counts them.

**Done when:** README `curl` examples work; there is a handler test for every documented error code.

**Go concepts:** `http.Handler`, middleware as `func(http.Handler) http.Handler`, Go 1.22 routing patterns and `r.PathValue`.

### Week 3: Queue and concurrency (Phase 3) → `v0.3.0`

- The `Queue` type (section 5.1): enqueue timeout, `503 queue_full`, safe `Close`.
- Workers that drain the queue into the stub sink.
- Prometheus registry and `/metrics`, with the queue and reject metrics.
- Tests 5 and 6 from section 8.2, all under `-race`.

**Done when:** a quick load test with a deliberately tiny queue shows `503`s and a matching `logs_rejected_total{reason="queue_full"}`.

**Go concepts:** goroutines, buffered channels, `select`, timers, `sync.RWMutex`, `sync.WaitGroup`.

### Week 4: Batch processing (Phase 4) → `v0.4.0`

- The `Worker` (section 5.2): own batch, own ticker, size and timer flushes.
- The `BatchWriter` interface and the **JSON-file backend** (one JSONL file per day). The pipeline now runs end to end.
- Batch metrics: `batch_size`, `batch_flush_total{reason}`, `batch_flush_duration_seconds`.
- Tests 2, 3 and 4, using `testing/synctest` for the timer.

**Done when:** events posted over HTTP appear in the JSONL file; flush reasons show up in `/metrics`.

**Go concepts:** slice aliasing, `time.Ticker`, deterministic time in tests.

### Week 5: PostgreSQL (Phase 5) → `v0.5.0`

- Postgres and a `migrate` service in Compose; migrations 001 and 002.
- `pgxpool` configured from `DB_MAX_CONNECTIONS`.
- `WriteBatch` with strategies B and D (section 4.2). Leave A and C for week 8.
- `LogReader`: `GET /api/v1/logs/{id}` and `GET /api/v1/logs` with filters and offset pagination.
- Integration tests with `testcontainers-go`, including test 10.

**Done when:** an event `POST`ed is returned by `GET` within one flush interval, and replaying a batch adds no rows.

**Go concepts:** `pgx`, transactions, `defer tx.Rollback`, `CopyFrom`, integration test setup and teardown.

### Week 6: Reliability (Phase 6) → `v0.6.0`

- Error classification, backoff with jitter, bisection, the `dead_letters` table.
- The failed-batch file, the in-memory ring, `GET /api/v1/failed-batches`, and `cmd/replay`.
- The complete shutdown sequence (section 5.3), and readiness that fails while draining.
- Tests 1, 7, 8, 9 and 12.
- Optional v1.1: accept a client-supplied `event_id` for end-to-end idempotency.

**Done when (the chaos demo):** under load, `docker compose stop postgres` for 20 seconds. You see retries, then `503`s once the queue fills. Restart Postgres; the backlog drains; the row count equals the accepted count. Record this as a short screen capture.

**Go concepts:** `errors.As`, typed errors, context deadlines, recursion over slices.

### Week 7: Querying and observability (Phase 7) → `v0.7.0`

- The full metrics catalogue (section 7.1), Prometheus and Grafana in Compose with a provisioned dashboard.
- Cursor pagination; `EXPLAIN ANALYZE` on each query shape to settle the index set.
- API key authentication (constant-time compare) and per-key rate limiting with `golang.org/x/time/rate`.
- `docs/openapi.yaml` describing every endpoint.

**Done when:** `docker compose up` shows a live dashboard; each filter is backed by an index scan in `EXPLAIN` output.

**Go concepts:** `crypto/subtle`, token buckets, middleware composition.

### Week 8: Performance (Phase 8) → `v1.0.0`

- A Go load generator (`scripts/generate_logs.go`) and k6 scenarios.
- Strategies A and C; the benchmark matrix in section 10.
- `pprof` CPU and heap profiles under load; fix the top one or two hot spots.
- `docs/benchmarks.md`, README polish, architecture diagram, demo GIF.

**Done when:** the benchmark report is filled in with real numbers, and every claim in the README links to a test or a benchmark.

**Go concepts:** `testing.B`, `pprof`, allocation reduction, `sync.Pool` (only if a profile justifies it).

### After v1.0

| Milestone | Scope | Estimate |
| --- | --- | --- |
| 9. Write-ahead log | Durable `202` (section 6.6) | 2 weeks |
| 10. Partitioning and retention | Daily partitions; a retention job that drops old ones | 1 week |
| 11. TCP ingestion | Newline-delimited JSON over TCP, sharing the same queue | 1 week |

## 10. Performance testing plan

Phase 8 runs seven experiments, each changing one variable, and records the results in the table at the end of this section. The report should explain *why* the numbers come out as they do, not just list them.

### 10.1 Method

- **Record the environment** at the top of `docs/benchmarks.md`: CPU, RAM, disk type, OS, Go version, Postgres version, Docker resource limits, and any Postgres settings you changed.
- **Warm up** for 30 s before measuring. Run each configuration 3 times and report the median.
- **Use an open workload model.** k6's `constant-arrival-rate` executor sends at a fixed rate whether or not responses are slow. Closed models (a fixed number of virtual users waiting for each reply) quietly slow down when the server does, which hides latency. This flaw is called coordinated omission, and naming it in an interview is a strong signal.
- **Realistic payloads.** About 20 service names, messages of 80–300 bytes, metadata of 0–5 keys, and a severity mix you choose and state (for example 70% INFO, 15% DEBUG, 10% WARNING, 4% ERROR, 1% FATAL).
- **Verify after every run** that rows in `logs` equal `logs_accepted_total`. A fast run that lost data is a failed run.

### 10.2 Experiments

| # | Variable | Values | Held constant | Question |
| --- | --- | --- | --- | --- |
| E1 | Insert strategy | A, B, C, D | Batch 500, 4 workers | How much does batching buy, and what does idempotency cost? |
| E2 | Batch size | 50, 100, 250, 500, 1000, 2500, 5000 | Strategy D, 4 workers | Where does throughput stop improving while lag keeps growing? |
| E3 | Worker count | 1, 2, 4, 8, 16 (pool sized to match) | Strategy D, batch 500 | When do more workers just add database contention? |
| E4 | Flush interval | 100 ms, 1 s, 5 s | Low load, 100 events/s | What does end-to-end lag look like when batches never fill? |
| E5 | Endpoint | Single versus bulk (10 and 100 per request) | Best config so far | How much is per-request HTTP overhead? |
| E6 | Arrival rate | Step up until `503`s appear or p99 passes your target | Best config | What is the maximum sustainable throughput? |
| E7 | Database outage | Stop Postgres for 20 s at 50% of E6's maximum | Best config | How long to recover, and how many requests were rejected? |

The k6 scenarios from the original spec (10, 50, 100 and 200 virtual users) stay as smoke tests. Add a 30-minute soak at 70% of E6's maximum to catch memory growth.

Hypotheses to confirm or overturn (write down which, with the evidence):

- Strategy A is the slowest by a wide margin, and C and D are close.
- Throughput flattens past some batch size while `ingest_to_persist_seconds` keeps rising.
- Past some worker count, flush duration rises and throughput doesn't.

### 10.3 Profiling

With the service under E6 load:

```bash
go tool pprof -http=:8081 http://localhost:6060/debug/pprof/profile?seconds=30
go tool pprof -http=:8081 http://localhost:6060/debug/pprof/heap
```

Likely places to look: JSON decoding allocations in the handler, UUID generation, and time spent waiting to acquire a pool connection (`db_pool_acquire_wait_seconds_total`). Fix only what the profile shows, and record before and after numbers for each fix.

### 10.4 Results template

| Exp. | Config | Persisted events/s | p95 ingest (ms) | p99 ingest (ms) | p95 end-to-end lag (s) | Events per flush | CPU (%) | RSS (MB) | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| E1 | A, batch 500, 4 workers |  |  |  |  |  |  |  |  |
| E1 | B, batch 500, 4 workers |  |  |  |  |  |  |  |  |
| E1 | C, batch 500, 4 workers |  |  |  |  |  |  |  |  |
| E1 | D, batch 500, 4 workers |  |  |  |  |  |  |  |  |
| E2 | D, batch … |  |  |  |  |  |  |  |  |
| E3 | D, workers … |  |  |  |  |  |  |  |  |
| E6 | Best config |  |  |  |  |  |  |  |  |

Once E1–E3 have numbers, chart them in the README: throughput by strategy, and throughput plus lag by batch size.

## 11. Repository, tooling and CI

The layout below gives each concern exactly one home, and keeps interfaces next to the code that uses them, which is the Go convention.

### 11.1 Layout

```text
log-ingestion-platform/
├── cmd/
│   ├── server/main.go        # wiring and shutdown only
│   ├── replay/main.go        # re-sends failed-batch files
│   └── loadgen/main.go       # the load generator
├── internal/
│   ├── config/               # env loading and validation
│   ├── domain/               # LogEvent, Severity, Filter
│   ├── httpapi/              # handlers, DTOs, error envelope, routes
│   │   └── middleware/       # request ID, access log, recovery, auth, rate limit
│   ├── ingest/               # validate, normalise, assign IDs, enqueue
│   ├── query/                # filter rules, pagination; defines LogReader
│   ├── pipeline/             # Queue, Worker, Processor, retry, bisection,
│   │                         # failed-batch store; defines BatchWriter
│   ├── storage/
│   │   ├── postgres/         # pool, WriteBatch A–D, queries, dead_letters
│   │   └── file/             # JSONL BatchWriter
│   ├── metrics/              # Prometheus collectors
│   └── health/               # liveness and readiness state
├── migrations/
├── loadtest/k6/
├── deployments/
│   ├── docker/Dockerfile
│   ├── prometheus/prometheus.yml
│   └── grafana/              # provisioning and dashboard JSON
├── docs/
│   ├── adr/                  # one file per decision in section 2
│   ├── openapi.yaml
│   ├── architecture.md
│   ├── benchmarks.md
│   └── development.md
├── docker-compose.yml
├── Makefile
├── .env.example
├── .golangci.yml
├── go.mod
└── README.md
```

How it maps to the original: `handler` became `httpapi`; `service` split into `ingest` and `query`; `queue` and `processor` merged into `pipeline`; `repository` and `storage/postgres` merged into `storage/postgres`. The original's `scripts/generate_logs.go` moved to `cmd/loadgen`, following the Go convention that every executable gets its own package under `cmd/`. A `scripts/` folder with two `main` files would not build.

### 11.2 Dockerfile

```dockerfile
FROM golang:1.25 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /server
COPY migrations /migrations
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/server"]
```

The final image is a static binary on a minimal base with no shell, running as a non-root user.

### 11.3 Compose

| Service | Purpose | Notes |
| --- | --- | --- |
| `postgres` | Storage | Health check with `pg_isready`; named volume |
| `migrate` | Runs migrations once, then exits | `depends_on: postgres` (healthy) |
| `app` | The service | `depends_on: migrate` (completed successfully); `stop_grace_period: 40s`; health check on `/ready` |
| `prometheus` | Scrapes `/metrics` | Compose profile `observability` |
| `grafana` | Dashboard | Compose profile `observability`; provisioned datasource and dashboard |

Compose profiles keep weeks 1–6 light: `docker compose up` starts the core stack, and `docker compose --profile observability up` adds monitoring.

### 11.4 Makefile targets

| Target | Does |
| --- | --- |
| `make run` | Runs the server locally with `.env` |
| `make test` | `go test -race ./...` (unit tests only) |
| `make test-integration` | Tests behind the `integration` build tag (needs Docker) |
| `make lint` | `golangci-lint run` |
| `make migrate-up` / `migrate-down` | Applies or rolls back migrations |
| `make up` / `down` | Starts or stops the Compose stack |
| `make loadtest` | Runs the k6 scenarios |
| `make bench` | Runs the Go benchmarks |
| `make cover` | Writes an HTML coverage report |

### 11.5 CI (GitHub Actions)

On every push and pull request:

1. `actions/setup-go` with module caching.
2. `golangci-lint` (enable at least `errcheck`, `govet`, `staticcheck`, `revive`, `bodyclose`, `contextcheck`).
3. `go test -race ./...`.
4. Integration tests. GitHub's Ubuntu runners include Docker, so `testcontainers-go` works there.
5. `govulncheck ./...`.
6. Build the Docker image to prove it builds.

Git habits: conventional commit messages (`feat:`, `fix:`, `test:`), one pull request per feature even when working alone, a tag and `CHANGELOG.md` entry at the end of each week.

## 12. Presenting the project

A reviewer gives a repository about two minutes. The README has to show in that time that you built something real, measured it, and understand its limits.

### 12.1 README structure

1. A one-paragraph pitch and the architecture diagram.
2. Quick start: `docker compose up`, then one `curl` command and its response.
3. The delivery-guarantees table from section 1.
4. Design decisions, one line each, linking to `docs/adr/`.
5. Benchmarks: two or three headline numbers, the strategy and batch-size charts, a link to `docs/benchmarks.md`.
6. The chaos demo GIF from week 6.
7. Running the tests.
8. What you would do next, and why you didn't do it yet.

### 12.2 CV bullets

Fill the brackets with your measured numbers. Never estimate them.

- Built a concurrent log-ingestion service in Go that batches events from a bounded channel into PostgreSQL via `COPY`, sustaining \[N\] events/s at \[X\] ms p95 latency on a laptop.
- Cut database write operations by \[N\]× with size- and time-based batching (\[N\] events per flush on average).
- Designed idempotent batch persistence (UUIDv7 IDs, staging-table `COPY`, `ON CONFLICT`) so retries after ambiguous commits never create duplicates; proven by integration tests.
- Implemented backpressure and graceful shutdown: a 20-second database outage produced `503`s instead of memory growth, and shutdown drained \[N\] queued events with zero loss.

### 12.3 Questions to be ready for

| Question | The short answer | Where it's covered |
| --- | --- | --- |
| What happens if the process crashes? | v1 loses unwritten events; I state that. v2 adds a write-ahead log for durable acknowledgement | Sections 1 and 6.6 |
| Why not insert each event as it arrives? | One round trip per event; batching amortises it. Here are the numbers | E1 and E2 |
| How do retries avoid duplicates? | IDs fixed before enqueue plus `ON CONFLICT DO NOTHING` | Section 6.4 |
| What happens when the database is slow? | Workers block in retry, the queue fills, clients get `503` with `Retry-After` | D2, D5, E7 |
| How do you shut down without losing data? | Stop HTTP, close the queue, drain, flush, then close the pool, in that order | Section 5.3 |
| Why private batches per worker instead of a shared one? | No locks and nothing to race on | D1 |
| How did you pick the batch size? | Measured: throughput versus lag | E2 |
| What is coordinated omission? | Closed-loop load tests slow down with the server and hide latency | Section 10.1 |
| How would this scale out? | Instances are stateless behind a load balancer; Postgres becomes the limit, so partitioning, then a durable log such as Kafka in front | Sections 4.3 and 13 |
| Why Postgres and not Elasticsearch or ClickHouse? | Scope and learning goals. For heavy log analytics a columnar store fits better, and I can explain why | Section 13 |

## 13. Risks, pitfalls and what comes next

The biggest risk to this project is scope, not code: finish v1.0 before touching any extra.

### 13.1 Pitfalls

| Pitfall | How it shows up | Prevention |
| --- | --- | --- |
| Scope creep | Week 6 arrives and auth, TCP and the write-ahead log are half-built | Follow the weekly plan; extras only after `v1.0.0` |
| `send on closed channel` panic | Crash during shutdown under load | `Queue.Close` with the `RWMutex` (section 5.1); test 6 |
| Goroutine leaks | Memory and goroutine count grow during a soak | `NewTimer` plus `Stop` rather than `time.After` in loops; `goleak` in tests; watch `go_goroutines` |
| Slice aliasing | Dead-lettered events silently overwritten | A fresh slice after each flush (section 5.2) |
| Unbounded memory | RSS climbs during a database outage | Bounded queue, bounded bulk size, bounded in-memory failed-batch ring |
| Metric cardinality | Prometheus slows down or runs out of memory | No client-supplied values as labels |
| Flaky timing tests | CI fails one run in twenty | `testing/synctest`; never `time.Sleep` in a test |
| Pool starvation | `/ready` and queries time out under load | `DB_MAX_CONNECTIONS ≥ WORKER_COUNT + 2`; watch the acquire-wait metric |
| Misleading benchmarks | Numbers that don't reproduce | Fixed environment, recorded; open-model load; median of 3 runs; verify row counts |
| Disk fills during load tests | Postgres stops accepting writes | `TRUNCATE logs` between runs; watch disk usage; Milestone 10 for retention |

### 13.2 Beyond Milestone 11

- **Many instances.** Each instance is stateless apart from its in-memory queue, so it scales horizontally behind a load balancer. At that point, put a durable log such as Kafka between ingestion and storage. You will be able to explain exactly what it replaces, because you built that part yourself.
- **Analytics at scale.** Postgres is right for this project's goals. For aggregation over billions of rows, a columnar store such as ClickHouse compresses log data far better and scans it faster. Knowing where that line sits is the point.
- **Standards.** Accept OpenTelemetry's log format (OTLP over HTTP) alongside your own JSON, so real applications can send logs without custom code.
