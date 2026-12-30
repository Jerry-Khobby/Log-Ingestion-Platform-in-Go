# Log Ingestion Platform

A small log ingestion service written in Go. Applications send structured log events over HTTP; the service validates them, holds them in a buffered channel, and background workers write them to PostgreSQL in batches instead of one row at a time.

This is a learning project: the goal is to learn Go by building something real, one concept at a time.

## How it works

```text
 Applications
      │  POST /api/v1/logs (JSON)
      ▼
 HTTP handler ── validates the event, returns 202 Accepted
      │
      ▼
 Buffered channel (the queue)
      │
      ▼
 Worker goroutines ── each collects events into a batch
      │                and flushes when the batch is full
      │                or a timer fires
      ▼
 PostgreSQL ◄── GET /api/v1/logs reads stored events
```

`202 Accepted` means the event is in the queue, not yet saved. Workers save it within one flush interval.

## Tech stack

| Tool | Used for |
| --- | --- |
| Go (standard library) | HTTP server, JSON, goroutines and channels |
| PostgreSQL | Storing log events |
| pgx | Go driver for PostgreSQL |
| Docker and Docker Compose | Running Postgres and the app locally |

Everything runs on your own machine at no cost.

## Project structure

```text
log-ingestion/
├── cmd/
│   ├── server/            # entry point: wires everything together
│   ├── replay/            # loads failed-batch files back into Postgres
│   ├── producer/          # sends fake events for testing
│   ├── loadgen/           # load generator with latency and data-loss checks
│   └── benchreport/       # turns load test results into a Markdown table
├── internal/
│   ├── config/            # reads settings from environment variables
│   ├── fakelogs/          # realistic fake events for load tests and benchmarks
│   ├── health/            # readiness check
│   ├── logging/           # structured JSON or text logger
│   ├── metrics/           # Prometheus metrics
│   ├── middleware/        # request IDs, access logs, panic recovery
│   ├── logs/              # LogEvent type, validation, HTTP handlers
│   ├── pipeline/          # buffered channel and batching workers
│   └── storage/           # batch writers: JSON file and PostgreSQL
├── deployments/
│   ├── prometheus/        # scrape config
│   └── grafana/           # data source and dashboard, loaded on startup
├── loadtest/
│   ├── k6/                # k6 load test scenarios
│   └── experiments/       # scripts that run the benchmark experiments
├── migrations/            # numbered SQL migrations (up and down)
├── Dockerfile
└── docker-compose.yml
```

## Getting started

### Prerequisites

- [Go](https://go.dev/dl/) (the version in `go.mod` or newer)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) or Docker Engine with Compose

### Run while developing

Start only the database in Docker, and run the Go code directly so changes take effect immediately:

```bash
docker compose up -d postgres
go run ./cmd/server
```

### Run everything in Docker

```bash
docker compose up --build
```

This starts:

| Service | Address | What it is |
| --- | --- | --- |
| API | `http://localhost:8080` | The ingestion service |
| Grafana | `http://localhost:3000` | The dashboard, open without logging in (`admin` / `admin` to change settings) |
| Prometheus | `http://localhost:9090` | Collects the API's metrics every 5 seconds |
| PostgreSQL | `localhost:5432` | User, password and database are all `logs` |

To see the dashboard move, send some traffic:

```bash
go run ./cmd/producer -rate 200 -count 20000
```

### Database migrations

`docker compose up` runs a one-off `migrate` container before the app starts. It applies any files in `migrations/` that haven't run yet and records them in the `schema_migrations` table. The app only starts if this succeeds.

To change the schema, add a new pair of files with the next number, for example `003_add_something.up.sql` and `003_add_something.down.sql`. Don't edit a migration that has already run: it won't run again.

```bash
# Apply new migrations
docker compose run --rm migrate

# Undo the most recent migration
docker compose run --rm migrate -path=/migrations \
  -database="postgres://logs:logs@postgres:5432/logs?sslmode=disable" down 1
```

On Git Bash for Windows, put `MSYS_NO_PATHCONV=1` before the second command, or it rewrites `/migrations` into a Windows path.

### Reset the database

This deletes every stored event. The migrations run again on the next start:

```bash
docker compose down -v
docker compose up -d
```

## API

The full API is described in [docs/openapi.yaml](docs/openapi.yaml) (OpenAPI 3.1): every endpoint, parameter, response and error code. To browse it, paste the file into [editor.swagger.io](https://editor.swagger.io), or build a page you can open in a browser:

```bash
npx @redocly/cli build-docs docs/openapi.yaml -o api-docs.html
```

### API keys

API keys are off by default. To require them, set `API_KEYS` to `name:key` pairs:

```bash
API_KEYS="payment-service:3f9c1e7a5b2d48c0a1e6,dashboard:8b2e4f6a1c3d5e7f9a0b"
```

Then every `/api/v1/...` request needs the key in a header. `/health`, `/ready` and `/metrics` stay open for health checks and Prometheus.

```bash
curl -H "X-API-Key: 3f9c1e7a5b2d48c0a1e6" "http://localhost:8080/api/v1/logs?limit=5"
```

| Status | When |
| --- | --- |
| `401 unauthorized` | The header is missing or the key is wrong |
| `429 rate_limited` | The key sent more than `RATE_LIMIT_RPS` requests per second on average (default 100), after an allowance of `RATE_LIMIT_BURST` at once (default 200). Has `Retry-After` |

Each key has its own limit, and a bulk request counts as one request. Keys are compared in constant time, so response times don't reveal anything about them. The access log records the key's name as `client`, never the key itself.

The producer sends a key with `-api-key` or the `API_KEY` environment variable.

### Send a log event

```bash
curl -X POST http://localhost:8080/api/v1/logs \
  -H "Content-Type: application/json" \
  -d '{
    "service_name": "payment-service",
    "severity": "ERROR",
    "message": "Payment processing failed",
    "event_timestamp": "2026-12-10T10:30:00Z",
    "metadata": { "transaction_id": "TXN001", "amount": 250, "currency": "GHS" }
  }'
```

Response (`202 Accepted`):

```json
{
  "status": "accepted",
  "message": "Log event accepted for processing",
  "event_id": "generated-uuid"
}
```

Required fields: `service_name`, `severity`, `message`, `event_timestamp`. `metadata` is optional.

The request must have `Content-Type: application/json` (otherwise `415`) and a body of at most 1 MiB (otherwise `413`). `message` can be up to 8 KiB and `metadata` up to 16 KiB as JSON.

Severity must be one of `DEBUG`, `INFO`, `WARNING`, `ERROR`, `FATAL`.

Text fields, including keys and values inside `metadata`, must not contain the NUL character (`\u0000`), because PostgreSQL can't store it.

### Send many events at once

`POST /api/v1/logs/bulk` takes up to 1,000 events in one request, under the same 1 MiB body limit:

```bash
curl -X POST http://localhost:8080/api/v1/logs/bulk \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      { "service_name": "payment-service", "severity": "INFO", "message": "Payment started", "event_timestamp": "2026-12-10T10:30:00Z" },
      { "service_name": "payment-service", "severity": "INFO", "event_timestamp": "2026-12-10T10:30:01Z" }
    ]
  }'
```

Each event is checked on its own, so one bad event doesn't reject the others. The response has a result for every event, by its position in `events`:

```json
{
  "status": "partial",
  "accepted": 1,
  "rejected": 1,
  "results": [
    { "index": 0, "status": "accepted", "event_id": "generated-uuid" },
    { "index": 1, "status": "rejected",
      "error": { "code": "validation_failed", "message": "event has invalid fields",
                 "details": [{ "field": "message", "issue": "is required" }] } }
  ]
}
```

`status` is `accepted`, `partial` or `rejected`. An event can be rejected with `invalid_json`, `validation_failed`, `queue_full` or `shutting_down`.

Every event is checked before any is queued, then the valid ones are queued in order. If the queue fills up partway, every remaining valid event gets `queue_full`, so you can resend exactly those.

| Status | When |
| --- | --- |
| `202` | At least one event was accepted |
| `422` | Every event is invalid |
| `503` | No event was accepted because the queue is full or the server is shutting down. Has `Retry-After` |
| `400`, `413`, `415` | The whole request is wrong: not JSON, no events, too many events, too large, or the wrong `Content-Type`. Uses the usual error format |

`Retry-After` is also set on a `202` when some events got `queue_full` or `shutting_down`.

### Read stored events

```bash
# A filtered list, newest first
curl "http://localhost:8080/api/v1/logs?service_name=payment-service&severity=ERROR"

# One event
curl http://localhost:8080/api/v1/logs/{event_id}
```

An event can be read once its batch is saved, normally within `FLUSH_INTERVAL` (5 seconds). These endpoints need `STORAGE=postgres`.

All list parameters are optional:

| Parameter | Meaning |
| --- | --- |
| `service_name` | Exact service name |
| `severity` | `DEBUG`, `INFO`, `WARNING`, `ERROR` or `FATAL` |
| `start_time`, `end_time` | RFC 3339 times compared with `event_timestamp`. The start is included and the end is not. At most 31 days apart when both are given |
| `limit` | Events per page, 1 to 200 (default 50) |
| `cursor` | Where to continue: the `next_cursor` from the previous page |
| `page` | Page number, from 1 (the default). Can't be combined with `cursor` |

List response (`200 OK`):

```json
{
  "data": [
    {
      "id": "generated-uuid",
      "service_name": "payment-service",
      "severity": "ERROR",
      "message": "Payment processing failed",
      "metadata": { "transaction_id": "TXN001", "amount": 250 },
      "event_timestamp": "2026-12-10T10:30:00Z",
      "ingested_at": "2026-12-10T10:30:01.5Z"
    }
  ],
  "pagination": { "page": 1, "limit": 50, "total": 1, "next_cursor": null }
}
```

#### Paging through results

Use `next_cursor` to get the next page. Keep the same filters and `limit`, and stop when `next_cursor` is `null`:

```bash
curl "http://localhost:8080/api/v1/logs?severity=ERROR&limit=100"
# "pagination": { "page": 1, "limit": 100, "total": 5230, "next_cursor": "MjAyNi0xMi0x..." }

curl "http://localhost:8080/api/v1/logs?severity=ERROR&limit=100&cursor=MjAyNi0xMi0x..."
# "pagination": { "limit": 100, "next_cursor": "MjAyNi0xMi0x..." }
```

A cursor marks the last event you received, so every page takes the same time however deep you go, and new events never shift results between pages. A page number makes the database step over every earlier event: on 2 million rows, page 2,001 took about 350 ms by number and under 1 ms by cursor. Pages fetched by cursor don't include `page` or `total`, because counting every match is the slow part.

Each filter has an index ending in `(event_timestamp, id)`, so a page is read straight from the index with no sorting. [Migration 004](migrations/004_keyset_pagination_indexes.up.sql) explains the choice.

Errors: `400 invalid_query` (with the problem parameters listed), `400 invalid_id`, `404 not_found`.

### List failed batches

```bash
curl http://localhost:8080/api/v1/failed-batches
```

Lists recent batches that couldn't be saved to the database, newest first:

```json
{
  "data": [
    {
      "failed_at": "2026-12-19T21:40:00Z",
      "event_count": 120,
      "error": "storage is unavailable",
      "in_file": true
    }
  ],
  "total": 1
}
```

`in_file` is `true` when the events are in `DATA_DIR/failed` and can be [replayed](#when-a-batch-cant-be-saved); `false` means they were lost. `total` counts every failed batch since the server started. The list is kept in memory, so it is empty after a restart and doesn't change after a replay. The full error is in the server log.

### Errors and request IDs

Every error has the same shape:

```json
{
  "error": {
    "code": "validation_failed",
    "message": "request has invalid fields",
    "request_id": "0193b0f2-7c1e-4a55-9d1a-2f6f1c3e8b10",
    "details": [{ "field": "severity", "issue": "must be one of DEBUG, INFO, WARNING, ERROR, FATAL" }]
  }
}
```

Every response has an `X-Request-ID` header, and the server logs one line per request with the same ID. Send your own `X-Request-ID` (up to 128 visible characters) to trace a request from your side.

### Health checks

- `GET /health` returns `200` whenever the process is running.
- `GET /ready` returns `200` when the server can take traffic, and `503` when the database is unreachable or the server is shutting down:

```json
{
  "status": "ready",
  "checks": { "database": "ok", "shutting_down": false, "queue_utilisation": 0.12 }
}
```

### Metrics

`GET /metrics` serves Prometheus metrics, including:

| Metric | What it shows |
| --- | --- |
| `logs_accepted_total`, `logs_rejected_total{reason}`, `logs_persisted_total` | Events in, refused and saved |
| `queue_length`, `queue_capacity` | How full the queue is |
| `batch_size`, `batch_flush_total{reason}`, `batch_flush_duration_seconds` | How batches fill up and how long they take to save |
| `ingest_to_persist_seconds` | Time from accepting an event to saving it |
| `storage_errors_total{class}`, `storage_retries_total` | Database problems and retries |
| `failed_events_total`, `lost_events_total`, `dead_letter_rows_total` | Events kept in the failed-batch file, lost, or rejected by the database |
| `http_requests_total`, `http_request_duration_seconds` | Requests by route and status code, and their latency |

Useful queries: `rate(logs_persisted_total[1m])` for events saved per second, and `queue_length / queue_capacity` for how full the queue is.

### Dashboard

Grafana opens on the **Log ingestion** dashboard, which refreshes every 5 seconds:

| Panel | What to look for |
| --- | --- |
| Events saved per second, queue utilisation, failed and lost events | The headline numbers. Lost events should always be 0 |
| Accepted vs saved per second | If accepted stays above saved, the backlog is growing |
| Queue utilisation | Above the 80% line, the queue may soon refuse events with `503` |
| Events per batch, flushes by reason | Larger batches mean fewer writes. Mostly `timer` flushes means light traffic |
| Batch write duration | p50, p95 and p99 time to save one batch |
| Ingest latency and end-to-end lag | How fast the API answers, and how long until an event is saved |
| Rejections, storage errors and retries | Bad requests by reason, and database trouble |
| Database connections in use | Stuck at `DB_MAX_CONNECTIONS` means writes are waiting for a connection |

The dashboard is stored in [deployments/grafana/dashboards/log-ingestion.json](deployments/grafana/dashboards/log-ingestion.json). Changes made in Grafana can't be saved, so edit that file and restart Grafana instead.

### Server logs

The server writes one JSON object per line to standard output:

```json
{"time":"2026-12-22T20:05:46.123Z","level":"INFO","msg":"request","request_id":"bulk-e2e-1","method":"POST","route":"/api/v1/logs/bulk","path":"/api/v1/logs/bulk","status":202,"bytes":383,"duration_ms":1.596,"remote":"172.24.0.1:55148"}
```

| Level | What is logged |
| --- | --- |
| `DEBUG` | Every saved batch, and how full the queue is every 2 seconds |
| `INFO` | Startup, shutdown, and one line per request (successful `/health`, `/ready` and `/metrics` calls are skipped) |
| `WARN` | Retried database writes, events the database rejected (dead letters), an unreachable database |
| `ERROR` | Failed or lost batches, failed queries, handler panics with their stack trace |

Set `LOG_FORMAT=text` for `key=value` lines that are easier to read in a terminal, and `LOG_LEVEL=debug` to see every batch. Event messages and metadata are never logged, because they may contain personal data.

## Configuration

Settings come from environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `APP_PORT` | `8080` | Port the HTTP server listens on |
| `LOG_FORMAT` | `json` | `json` or `text` |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `STORAGE` | `file` | Where batches are saved: `file` or `postgres` (Docker Compose uses `postgres`) |
| `DATABASE_URL` | none | PostgreSQL connection string, required when `STORAGE=postgres` |
| `DB_MAX_CONNECTIONS` | `10` | Size of the connection pool; at least `WORKER_COUNT` |
| `INSERT_STRATEGY` | `copy` | `copy` (COPY into a staging table, then insert), `unnest` (one `INSERT` from arrays), `row` (one `INSERT` per event, the slow baseline) or `copy-direct` (COPY straight into the table: fastest, but not safe to retry, so only for benchmarks). See [docs/benchmarks.md](docs/benchmarks.md) |
| `DATA_DIR` | `data` | Folder for the daily JSONL files when `STORAGE=file` |
| `QUEUE_CAPACITY` | `10000` | Maximum events waiting in the channel |
| `ENQUEUE_TIMEOUT` | `250ms` | How long a request waits for queue space before getting `503` |
| `WORKER_COUNT` | `4` | Number of worker goroutines |
| `BATCH_SIZE` | `500` | Events per batch before a flush |
| `FLUSH_INTERVAL` | `5s` | Flush a partial batch after this long |
| `MAX_ATTEMPTS` | `4` | Tries per database write, including the first (1 to 10) |
| `RETRY_BASE_DELAY` | `200ms` | Longest wait before the first retry; doubles each time |
| `RETRY_MAX_DELAY` | `5s` | Upper limit for that wait |
| `DB_WRITE_TIMEOUT` | `10s` | Time limit for one write attempt |
| `FAILED_BATCH_CAPACITY` | `100` | How many recent failed batches `GET /api/v1/failed-batches` can list |
| `MAX_BODY_BYTES` | `1048576` | Largest request body, in bytes |
| `MAX_MESSAGE_BYTES` | `8192` | Longest `message`, in bytes |
| `MAX_METADATA_BYTES` | `16384` | Largest `metadata`, in bytes of JSON |
| `MAX_BULK_EVENTS` | `1000` | Most events in one bulk request (1–10000) |
| `API_KEYS` | none (auth off) | `name:key` pairs separated by commas. Keys must be at least 16 characters |
| `RATE_LIMIT_RPS` | `100` | Requests per second allowed per API key, on average |
| `RATE_LIMIT_BURST` | `200` | Requests a key can send at once before the limit applies |
| `SHUTDOWN_DELAY` | `0s` | How long to keep answering with `/ready` at `503` before shutting down. If you set it, raise `stop_grace_period` in `docker-compose.yml` by the same amount |

When running with `go run`, the database is at `localhost`:

```bash
export STORAGE=postgres
export DATABASE_URL="postgres://logs:logs@localhost:5432/logs?sslmode=disable"
```

### When a batch can't be saved

- **Temporary errors** (database down, timeouts, deadlocks) are retried with a growing random delay.
- **If retries run out**, the batch is appended to `DATA_DIR/failed/logs-YYYY-MM-DD.jsonl`, one event per line.
- **If PostgreSQL rejects an event**, the batch is split to find it. The good events are saved, and the bad one goes to the `dead_letters` table with the reason.

Once the database is back, load the failed files with `replay`. It uses the same settings as the server:

```bash
export DATABASE_URL="postgres://logs:logs@localhost:5432/logs?sslmode=disable"
go run ./cmd/replay                                         # everything in DATA_DIR/failed
go run ./cmd/replay data/failed/logs-2026-12-18.jsonl       # or just some files
```

Running it twice is safe, because events already stored are skipped. It never changes the files; delete them yourself once it reports that every event is stored. If the server is running, it may still be adding to today's file, so keep that one until the next day.

## Running tests

```bash
go test ./...
go test -race ./...   # also checks for data races between goroutines
```

The Postgres tests are skipped unless `TEST_DATABASE_URL` is set. With the Compose database running, this runs them too. Each test works in its own temporary schema, so stored events are never touched:

```bash
TEST_DATABASE_URL="postgres://logs:logs@localhost:5432/logs?sslmode=disable" go test ./internal/storage
```

## Load testing

Both tools use an **open workload**: requests are sent on a fixed schedule whether or not the server keeps up, and latency is measured from when each request was due. A closed loop (send, wait, send again) slows down with the server and hides how long requests really wait.

After every run, both check the server's `/metrics` counters: every event the server accepted must be saved (or kept in a failed-batch file), and none may be lost. Benchmark results are in [docs/benchmarks.md](docs/benchmarks.md).

### Load generator

```bash
# 200 single-event requests per second for 60 s; the first 10 s aren't measured
go run ./cmd/loadgen -rate 200 -duration 60s -warmup 10s

# 20 bulk requests per second, 100 events each; also count new rows in Postgres
go run ./cmd/loadgen -rate 20 -bulk 100 -duration 60s -warmup 10s \
  -database-url "postgres://logs:logs@localhost:5432/logs?sslmode=disable"
```

It prints status codes, latency percentiles (p50 to p99.9) and the verification result, and exits with an error if any accepted event went missing. `-json results.json` also saves the numbers. Run `go run ./cmd/loadgen -h` for every flag.

### k6 scenarios

k6 runs in Docker next to the app; it isn't started by `docker compose up`. Settings are passed with `-e`:

| Script | What it does | Settings (defaults) |
|---|---|---|
| `constant_rate.js` | Fixed rate with a warm-up; fails if p95 > 200 ms, p99 > 500 ms or over 1% errors | `RATE` (200/s), `WARMUP` (30s), `DURATION` (60s) |
| `ramp.js` | Raises the rate step by step and stops once p99 passes 500 ms or 1% of requests fail; the last step that held is the maximum rate | `START` (200), `STEP` (200), `STEPS` (10), `HOLD` (30s) |
| `smoke.js` | 10, 50, 100, then 200 virtual users sending as fast as they can, to check nothing breaks under concurrency | `STEP_DURATION` (15s) |
| `soak.js` | One steady rate for a long time, to catch memory growth | `RATE` (200/s), `DURATION` (30m) |

Every script also takes `BULK` (events per request on the bulk endpoint; 0 sends single events) and `API_KEY`.

```bash
docker compose --profile loadtest run --rm -e RATE=500 k6 run /scripts/constant_rate.js
docker compose --profile loadtest run --rm -e RATE=50 -e BULK=100 k6 run /scripts/constant_rate.js
```

In Git Bash on Windows, set `MSYS_NO_PATHCONV=1` first, or the `/scripts/...` path is changed into a Windows path.

### Experiments

The scripts in [loadtest/experiments](loadtest/experiments) run the benchmark experiments from [docs/benchmarks.md](docs/benchmarks.md) end to end. Each run starts a fresh copy of the app on port 8090 with the settings under test. It writes to a separate `logs_bench` database, which is emptied before every run, so your normal app and data aren't touched. Results are saved as JSON in `results/`, which git ignores.

```bash
bash loadtest/experiments/e1_insert_strategies.sh      # about 45 minutes
go run ./cmd/benchreport results/e1/*-throughput-*.json  # median of each config as a Markdown table
```

Settings such as `REPEATS`, `WARMUP` and `MEASURE` can be changed through environment variables; each script lists them at the top. During a run, `loadgen` also reads the server's `/metrics` to report saved events per second, end-to-end lag, events per flush, CPU and memory for the measured part only.

## Roadmap

- [ ] **Week 1: HTTP server.** `POST /api/v1/logs` reads JSON, validates it and returns `202`.
- [ ] **Week 2: Goroutines and channels.** The handler sends events into a buffered channel; worker goroutines read them.
- [ ] **Week 3: Batching.** Workers collect events and flush them to a JSON file by size or by timer.
- [ ] **Week 4: PostgreSQL.** Batches are written to Postgres in one insert; `GET /api/v1/logs` reads them back.
- [ ] **Week 5: Graceful shutdown and tests.** Ctrl+C saves queued events before exiting; unit tests cover validation and batching.

## What I'm learning

Structs and methods, error handling, JSON encoding, `net/http`, interfaces, goroutines, channels, `select`, `sync.WaitGroup`, `context`, and testing in Go.