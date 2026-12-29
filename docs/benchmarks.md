# Benchmarks

This report measures how fast the service can save log events, and explains why
the numbers come out as they do. It follows section 10 of the build plan.

**Status:** E1a (insert strategies, measured at the storage layer) is done.
The end-to-end experiments (E1 through E7, with the full HTTP service under
load) and profiling are still to come. See [What's next](#whats-next).

## Environment

| | |
| --- | --- |
| Machine | Laptop, Intel Core i7-8665U (4 cores, 8 threads, 1.9 GHz), 16 GB RAM |
| Disk | SK hynix PC601 256 GB NVMe SSD |
| OS | Windows 11 (build 22621) |
| Docker | Docker Desktop 28.3.3 on WSL 2, VM with 8 CPUs and 7.6 GB RAM |
| PostgreSQL | 17.12 in Docker (`postgres:17`), default settings: `shared_buffers` 128 MB, `fsync` on, `synchronous_commit` on, `wal_sync_method` fdatasync |
| Go | 1.27.4, benchmark running on Windows, connecting through Docker's port forwarding |
| Other load | Grafana, Prometheus and the app were running but idle. Free memory was about 1 GB during the runs |

Two properties of this machine shape every result below:

- **Each commit waits about 35 ms for the disk.** `pg_test_fsync` inside the
  Postgres container measured `fdatasync` at 34.5 ms per call (29 per second).
  Docker Desktop stores the database in a virtual disk inside the WSL 2 VM,
  which makes flushes far slower than the NVMe drive under it. On a Linux
  server with an NVMe drive, the same call usually takes well under 1 ms.
- **Each round trip to Postgres costs about 1.5 ms**, because the benchmark
  runs on Windows and reaches the database through Docker's port forwarding.
  The real service runs inside Docker next to Postgres, where a round trip is
  much cheaper.

So these numbers are useful for **comparing strategies with each other**, not
as absolute figures for a production server.

## E1a: insert strategies at the storage layer

**Question:** how much does batching buy, and what does safety against retries
cost?

### What was measured

[`BenchmarkWriteBatch`](../internal/storage/write_batch_bench_test.go) calls
`WriteBatch` directly, with no HTTP server or queue in the way. Each iteration
writes one batch of new, realistic events (from
[`internal/fakelogs`](../internal/fakelogs/fakelogs.go): 20 services, messages
of 80–300 bytes, 0–5 metadata keys, 70% INFO, 15% DEBUG, 10% WARNING, 4%
ERROR, 1% FATAL). The table has its real indexes (migrations 001–004), and a
fresh table is used for every configuration. After each run, the benchmark
checks that the number of rows equals the number of events written.

Each configuration writes 20 batches, one at a time over one connection, and
is run 3 times. The tables show the median.

```bash
TEST_DATABASE_URL=postgres://logs:logs@localhost:5432/logs?sslmode=disable \
  go test ./internal/storage -run '^$' -bench WriteBatch -benchtime 20x -count 3
```

The four strategies, from section 4.2 of the plan:

| | Strategy | `INSERT_STRATEGY` | Safe to retry? |
| --- | --- | --- | --- |
| A | One `INSERT … ON CONFLICT DO NOTHING` per event, in one transaction | `row` | Yes |
| B | One `INSERT … SELECT FROM unnest(…)` with seven array parameters | `unnest` | Yes |
| C | `COPY` straight into `logs` | `copy-direct` | **No**: one already-saved ID fails the batch |
| D | `COPY` into a temporary table, then `INSERT … ON CONFLICT DO NOTHING` | `copy` (default) | Yes |

### Results with normal, durable commits

Events saved per second (median of 3 runs; the range is in brackets):

| Batch size | A `row` | B `unnest` | C `copy-direct` | D `copy` |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 26 (25–27) | 25 (19–29) | 24 (21–25) | 17 (17–18) |
| 50 | 306 (229–378) | 860 (842–916) | 606 (564–610) | 452 (440–457) |
| 500 | 553 (535–596) | 3,732 (3,401–3,905) | 3,023 (2,947–3,215) | 2,520 (2,401–2,533) |
| 2,500 | 615 (580–640) | 6,525 (6,464–7,480) | 7,133 (6,925–7,263) | 5,171 (4,862–5,720) |

Time to save one batch (median):

| Batch size | A `row` | B `unnest` | C `copy-direct` | D `copy` |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 38 ms | 40 ms | 42 ms | 58 ms |
| 500 | 905 ms | 134 ms | 165 ms | 198 ms |
| 2,500 | 4,064 ms | 383 ms | 350 ms | 483 ms |

### Results with commits that don't wait for the disk

To separate each strategy's own cost from the slow disk, the batch sizes of
500 and 2,500 were run again with `synchronous_commit=off`, set only on the
benchmark's connections through the connection string. Commits then return
before the write-ahead log reaches the disk. This is **not** a setting to use
for real data: a crash can lose the last fraction of a second of commits.

| Batch size | A `row` | B `unnest` | C `copy-direct` | D `copy` |
| ---: | ---: | ---: | ---: | ---: |
| 500 | 665 (654–721) | 6,718 (6,478–6,834) | 5,205 (5,057–5,773) | 4,145 (3,909–4,204) |
| 2,500 | 655 (595–666) | 9,073 (8,017–10,607) | 14,004 (12,829–14,788) | 8,076 (7,641–10,245) |

### What the numbers show

**Batching multiplies throughput by 5 to 21 times.** Row by row (A) never gets
past about 650 events per second, whatever the batch size and whether or not
commits wait for the disk. Each extra event costs about 1.6 ms, which is one
round trip to the database. Every batched strategy reaches 5,000–14,000 events
per second at a batch of 2,500, because it sends the whole batch in a handful
of round trips. With durable commits, the batched strategies were 5 to 12
times faster than A at batches of 500 and 2,500; without the disk wait, 6 to
21 times.

**On this machine, the commit is the biggest single cost.** A batch of one
event takes 38–58 ms with every strategy, and about 35 ms of that is the disk
flush. The flush costs the same however many events the commit holds, so
larger batches spread it more thinly. That is why throughput is still rising
at a batch of 2,500. Turning off the wait made batches of 500 save 60–78 ms
faster, and batches of 2,500 between 107 and 174 ms faster. That is more than
one 35 ms flush, because a large batch writes several megabytes of
write-ahead log, which takes several flushes.

**Safety against retries costs up to about 40% of raw `COPY` speed.** With the disk
taken out of the picture, the extra cost per event, measured between batches
of 500 and 2,500, was:

| | A `row` | B `unnest` | C `copy-direct` | D `copy` |
| --- | ---: | ---: | ---: | ---: |
| Durable commits | 1.58 ms | 0.125 ms | 0.093 ms | 0.143 ms |
| Commits not waiting for the disk | 1.53 ms | 0.101 ms | 0.041 ms | 0.094 ms |

C is cheapest because Postgres reads the rows once and writes them straight
into the table. D reads them into the staging table, then copies them again
into `logs`, checking each ID for a conflict. It costs about twice as much per
event, and reached 58% of C's throughput at a batch of 2,500. B lands close to
D, because it also checks every ID, and turning seven arrays back into rows has
a similar cost to the second copy.

**B was faster than D at every size tested** (comparing medians; at a batch
of 2,500 without the disk wait, their run ranges overlap). B needs one round
trip per batch. D needs five (`BEGIN`, create the staging table, `COPY`,
`INSERT`, `COMMIT`), and creating a table changes the system catalog every
time. At a batch of 500, B
saved 48% more events per second than D with durable commits. Section 4.2 of
the plan suggests one fix to measure: create the staging table once per
connection and empty it with `TRUNCATE` for each batch, instead of creating it
every time.

### Hypotheses from the plan

| Hypothesis | Verdict |
| --- | --- |
| Strategy A is the slowest by a wide margin | **Confirmed.** 5 to 12 times slower than every batched strategy at batches of 500 and 2,500, and 6 to 21 times without the disk wait |
| C and D are close | **Partly confirmed.** With durable commits on this machine, D reached 72–83% of C's speed at batches of 500 and 2,500. Without the disk wait, the gap widened to 58% at 2,500. D's second copy of every row is a real cost once flushes are cheap |

### What this means for the default

D (`copy`) stays the default for now. It is safe to retry, which C is not, and
a retried write is exactly when duplicates appear: after a timeout on a write
that had in fact succeeded. But B (`unnest`) was safe to retry **and** faster
than D at every batch size here. If the end-to-end runs agree, and the staging-table
fix doesn't close the gap, B should become the default.

Caveats: these runs used one connection writing one batch at a time. The
service uses 4 workers in parallel, and concurrent commits can share a disk
flush (group commit), which may change the ranking. The end-to-end E1 will
show whether it does.

## What's next

- [x] A load generator (`cmd/loadgen`) and k6 scenarios (`loadtest/k6`) with
      an open workload model (`constant-arrival-rate`). See the README's
      "Load testing" section.
- [ ] E1 end to end: the four strategies through the HTTP service with 4
      workers and a batch size of 500, checking that saved rows equal
      `logs_accepted_total` after every run.
- [ ] Measure D with a per-connection staging table, as section 4.2 suggests.
- [ ] E2–E7: batch size, worker count, flush interval, single versus bulk
      requests, maximum sustainable rate, and a database outage.
- [ ] CPU and heap profiles under load, fixing the top hot spots.
- [ ] Rerun on a Linux machine, where disk flushes are realistic.
