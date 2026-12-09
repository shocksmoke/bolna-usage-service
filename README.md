# Usage Events Service

A backend that records usage events for a multi-tenant SaaS product and lets each tenant
query its own usage. Python 3.12, FastAPI, asyncpg, PostgreSQL 16.

## Setup

Requires Docker (Desktop or Engine with Compose v2).

```bash
docker compose up --build        # Postgres + migrations + API on http://localhost:8000
```

That is the one command. Interactive API docs: <http://localhost:8000/docs>.

Everything else is optional, via `make`:

| Command | What it does |
|---|---|
| `make seed` | Loads **50M events** for 5,000 tenants over 180 days (about 4–5 min on a laptop). `ARGS="--events 1000000 --reset"` for a smaller set. |
| `make test` | Runs the test suite against a throwaway database in the same Postgres. |
| `make explain` | `EXPLAIN (ANALYZE, BUFFERS)` for every hot query, on the biggest tenant. |
| `make bench` | k6 mixed read/write load test (`WRITE_RPS`, `BATCH`, `READ_RPS`, `DURATION`, `NAME`). |
| `bench/run_suite.sh` | The exact benchmark suite behind the numbers below. |

Seeded tenants authenticate with `X-API-Key: demo-key-<id>` (tenant 1 is the largest).
New tenants come from the admin endpoint and get a random key:

```bash
curl -s -XPOST localhost:8000/v1/tenants -H 'X-Admin-Token: dev-admin-token' \
     -H 'content-type: application/json' -d '{"name":"acme"}'
```

## API

All tenant endpoints take `X-API-Key`. The tenant is derived from the key, never from
the URL or body, so a tenant cannot address another tenant's data.

| Method & path | Purpose |
|---|---|
| `POST /v1/events` | Ingest 1–1,000 events. Idempotent per `event_id`. Returns `{received, inserted, duplicates}`. |
| `GET /v1/usage?start&end&granularity=hour\|day\|month[&event_type]` | Time series of count and quantity per period and event type. |
| `GET /v1/usage/summary?start&end` | Totals per event type for a range (e.g. a billing period). |
| `GET /v1/events?start&end[&event_type][&limit][&cursor]` | Raw events, newest first, keyset-paginated. |
| `POST /v1/tenants` | Admin: create a tenant, returns its API key once. |
| `GET /healthz` | Liveness + DB check. |

An event:

```json
{"event_id": "8b0e…", "event_type": "llm.input_tokens", "quantity": 1834,
 "occurred_at": "2026-12-09T10:15:00Z", "properties": {"agent_id": "agt_42"}}
```

Timestamps must carry an offset. `occurred_at` must be within the last 365 days and at
most 10 minutes in the future. Usage periods are UTC, and ranges are widened to whole
hours (the response echoes the effective `start`/`end`).

## Key decisions

**1. Raw events, monthly range partitions.** `usage_events` is partitioned by
`occurred_at` per month. Every query has a time range, so the planner prunes to one or two
partitions (`Subplans Removed: 17` in the plans). Old months can be dropped or archived
instantly instead of with a huge `DELETE`. Partitions are created ahead of time by
`ensure_usage_partitions()` on every start, and a `DEFAULT` partition means a missing
partition can never fail a write.

**2. One primary key does three jobs.** `PRIMARY KEY (tenant_id, occurred_at, event_id)`
gives idempotency (`ON CONFLICT DO NOTHING`), per-tenant time-range scans, and keyset
pagination. There are no secondary indexes on the hot write table. Postgres requires the
partition key in a unique key, so a retried event must resend the same `occurred_at`.
That is the normal case for a retry, and it is documented in the API.

**3. Rollups updated in the same statement as the insert, so they are exact.** Aggregating
raw events per request does not scale: the biggest tenant's 30-day daily usage takes
**3.2 s** from raw rows. The ingest is one SQL statement:
`INSERT … ON CONFLICT DO NOTHING RETURNING` feeds two upserts, into `usage_hourly` and
`usage_daily`. Only rows that were actually inserted are counted, so duplicates and retries
can never double-count, and there is no window where a rollup lags the raw data. A test
fires 30 concurrent overlapping batches with duplicates and asserts
`raw == hourly == daily`. Rollup rows are upserted in a fixed `ORDER BY`, so concurrent
batches take row locks in the same order and cannot deadlock each other (deadlocks would be
retried anyway). Rollup tables use `fillfactor=70` so the counter updates stay HOT updates.

**4. Two rollup granularities.** I started with only an hourly rollup. Under load, a
30-day query on a big tenant read about 5,800 rows on about 5,800 different heap pages,
because rows are appended in time order across all tenants. Adding `usage_daily` brought
that query from 16 ms to 2.8 ms. Day, month and summary queries read whole days from
`usage_daily` and only the partial edge days from `usage_hourly`, so they stay exact to
the hour. A randomized test checks this against a brute-force count over 25 random ranges.

**5. Batch ingest, one round trip.** Arrays go through `unnest()`, so a 100-event batch is
one statement and one commit. Single-event requests work too, but batching is what gets
high throughput (see the numbers below).

**6. Keyset pagination that stays O(page).** The cursor also tightens the plain range
bound (`occurred_at < cursor + 1µs`). With only the row comparison, the planner picked
Append + Sort and read every older row (105 ms on a deep page). With the bound it keeps
Merge Append + Limit and reads about 100 rows (0.4 ms), the same as page 1.

**7. Read and write pools are separate.** In the first load test, slow commits held every
pooled connection and reads queued behind them, so every endpoint had the same
multi-second p99. Separate pools per API worker are bulkheads, so one workload cannot
starve the other.

**8. Other choices**
- **asyncpg with raw SQL** rather than an ORM. The hot paths are three SQL statements and
  I wanted to see and EXPLAIN exactly what runs.
- **API keys stored as sha256**, cached per process for 60 s, so auth costs no DB round
  trip on the hot path.
- **No FK from events to tenants.** The tenant id always comes from the authenticated key,
  and a per-row FK check costs ingest throughput for no extra safety.
- **Durability is not traded away.** `synchronous_commit` stays on for the API: a `202`
  means the events are on disk. Only the seeder turns it off.
- **Postgres tuned for the box** (`docker-compose.yml`): shared_buffers 2 GB,
  max_wal_size 16 GB, wal_compression, random_page_cost 1.1, and `pg_stat_statements`
  turned on for measurement.

## Dataset

`scripts/seed.py` generates the data inside Postgres with `generate_series` from 8
parallel sessions. It drops the PK during the load, rebuilds it per partition in parallel,
then builds the rollups and runs `VACUUM ANALYZE`.

- 50,000,000 events, 5,000 tenants, last 180 days, 8 event types modelled on a voice-AI
  product (`call.duration_ms`, `stt.audio_ms`, `tts.characters`, `llm.input_tokens`, …)
  with type-appropriate quantities. 20% of events carry small JSON properties.
- **Skewed tenants**: `tenant_id = 1 + floor(N·random()³)`. The biggest tenant has about
  6% of all events (2.9M at seed time), and the median tenant has a few thousand. Load tests
  pick tenants with the same skew, so big tenants get proportionally more traffic.

| Measured | Value |
|---|---|
| Raw load, 8 sessions | 50M rows in 46 s (~1.1M rows/s) |
| PK rebuild (18 partitions, parallel) | 20 s |
| Hourly rollup build | 156 s |
| Total seed | ~4.2 min (+ daily rollup backfill) |
| `usage_events` | 7.4 GB (5.1 GB heap + 2.4 GB PK) |
| `usage_hourly` | 34.0M rows, 6.0 GB |
| `usage_daily` | 7.0M rows, 1.25 GB |

## Numbers I measured

Environment: a MacBook, with Docker Desktop's VM limited to **10 vCPU / 8 GB RAM**. The
load generator (k6), the API (4 uvicorn workers) and Postgres all share that VM, so the
numbers are pessimistic and the tails include CPU contention from k6 itself.

### Query plans (biggest tenant, 3.5M events; `bench/results/explain.txt`)

| Query | Execution time | Buffers |
|---|---|---|
| 30-day daily usage, daily + edge-hour rollups (**what the API runs**) | **2.8 ms** | 444 |
| Same from hourly rollup only (first design) | 16.1 ms | 5,807 |
| Same from raw events (no rollup) | 3,247 ms | 156k (disk) |
| 180-day summary (daily rollup) | 20–37 ms | ~1,450 |
| First page of raw events (100 rows) | 0.27 ms | 101 |
| Deep page via keyset cursor | 0.38 ms | 104 |

Without load, every endpoint answers in **under 1 ms median** end to end for the biggest
tenant (50 sequential requests each, measured inside the API container).

### Load tests (k6, 60 s each, `bench/run_suite.sh`, JSON in `bench/results/`)

Writes are batches of 100 events unless noted. Reads are 40% 30-day daily usage, 20%
24-hour hourly usage, 20% monthly summary and 20% events page. 0 failed requests in every
run.

| Scenario | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|
| **Mixed**: 20k events/s (200 batches/s) + 300 reads/s | 500 req/s | 0.8–1.6 ms | 1.8–3.9 ms | **5–9 ms** |
| Write only: 50k events/s (500 batches/s) | 499 req/s | 1.8 ms | 12.5 ms | 90 ms |
| Write only: 1,000 single-event requests/s | 1,000 req/s | 0.5 ms | 1.2 ms | 3.6 ms |
| Read only: 1,000 reads/s | 995 req/s | 0.8–1.5 ms | 7–12 ms | 70–104 ms |
| **Mixed**: 40k events/s + 600 reads/s | 994 req/s | 1.3–2.5 ms | 86–119 ms | 190–250 ms |

Ranges cover the per-endpoint numbers. k6 also reports a few hundred "dropped iterations"
in the heavier runs, out of 30–60k (under 1%). Those are moments when k6 had no free
virtual user to start a request on time, a sign this shared 10-vCPU box is near
saturation. The mixed 40k/600 run is roughly the knee: p50 stays around 2 ms, but the tail
grows because Postgres, 4 API workers and k6 compete for the same cores.

Before the fixes in decisions 4 and 7, the 20k + 300 mixed run had a p99 of 1–3 s on every
endpoint. That run is what found the scattered hourly-rollup reads and the shared
connection pool.

### How I know it's fast

1. **Plans, not guesses.** Every hot query is checked with `EXPLAIN (ANALYZE, BUFFERS)` on
   the largest tenant. Each one is an index scan on one or two partitions that touches a
   few hundred buffers. No query reads raw events to aggregate.
2. **Concurrent load with a realistic mix.** k6 runs writes and four kinds of reads at the
   same time, with skewed tenants and 10% late-arriving events. p50/p95/p99 are reported
   per endpoint.
3. **`pg_stat_statements` under load.** Mean SQL time during the mixed run: ingest of a
   100-event batch about 4–8 ms, usage time series about 6.6 ms, summary about 7.3 ms.
   That is how I found the hourly-rollup read cost (28.5 ms mean) and fixed it.
4. **Correctness under concurrency is tested**, not assumed: idempotency, tenant
   isolation, keyset pagination over equal timestamps, rollup equals raw under 30
   concurrent overlapping batches, and daily+edge equals brute force on random ranges.

## What breaks first at 10× traffic and data

In the order I expect to hit them:

1. **Hot rollup rows for the biggest tenants.** Every batch for a tenant upserts that
   tenant's current hour and day rows, and those row locks serialize. At 10× traffic a
   top tenant sends about 120 batches/s into the same ~8 daily rows. Fixes: buffer
   in-process and flush one combined upsert per tenant every ~100 ms; or shard the counter
   rows (`shard smallint` in the PK, summed at read time); or move rollups to an async
   consumer (Kafka/Redpanda → aggregator) that writes pre-aggregated deltas.
2. **One primary for all writes, WAL volume and CPU.** Each event costs a heap row, a PK
   entry and part of two rollup upserts. 10× sustained ingest (several hundred thousand
   events/s) is beyond one laptop-class Postgres. Next steps: put a log (Kafka) in front
   so the API acknowledges after a durable append and loaders `COPY` in large batches.
   Then shard by `tenant_id` (Citus, or application-level shards), and move the raw event
   history to a columnar store (ClickHouse, or Parquet on S3) while Postgres keeps the
   rollups.
3. **Working set larger than RAM.** At 500M events, the raw table is about 75 GB and the
   hourly rollup about 60 GB. Recent partitions and rollup indexes need to stay in memory.
   Fixes: drop or archive raw partitions past retention; compact old hourly rows into
   daily rows (keep hourly for ~35 days only); add a covering index
   `INCLUDE (event_count, quantity_sum)` on cold rollup partitions for index-only scans.
   The hourly rollup is already sparse: 34M rows for 50M events, because small tenants
   rarely have two events of one type in an hour.
4. **Connections.** 4 workers × 2 pools × 12 per API instance. Scaling the API out
   horizontally will exhaust `max_connections` long before CPU, so it needs PgBouncer in
   transaction mode.
5. **Python CPU per request.** Pydantic validation of 100-event batches, plus JSON
   encoding, is a real share of ingest cost. More API replicas fix it (stateless), or
   msgspec instead of Pydantic for the ingest payload.

## What I'd do with more time

- An ingest buffer (in-process, or a Kafka/Redpanda queue) with per-tenant coalesced
  rollup upserts, to remove the hot-row ceiling (item 1 above).
- Rollup retention: compact hourly into daily after 35 days. Partition the rollup tables
  by month as well.
- Per-tenant rate limits and quotas. Row-Level Security as defense in depth for tenant
  isolation.
- Prometheus metrics (ingest lag, batch sizes, pool waits) and OpenTelemetry tracing.
- Timezone-aware daily buckets for tenants in non-UTC billing zones. India's +05:30 does
  not align with hourly buckets, so that needs 30-minute rollups or per-tenant day
  boundaries.
- Run the benchmark on separate machines for load generator, API and DB, to get numbers
  without the shared-VM contention.

## Layout

```
app/            FastAPI app: routes/, auth, models, db pools, migration runner
db/migrations/  001 schema + partitions + hourly rollup, 002 daily rollup (+ backfill)
scripts/seed.py parallel in-database 50M-event generator
bench/          k6 load test, EXPLAIN script, suite runner, results/
tests/          pytest against a real Postgres
```
