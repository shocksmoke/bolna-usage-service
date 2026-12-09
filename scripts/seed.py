"""Seeds tenants and a realistic usage-event dataset (default 50M events).

Data is generated inside PostgreSQL (generate_series) by several parallel sessions, which
is far faster than streaming rows from Python. Bulk-load order:

  1. tenants 1..N with API keys `demo-key-<id>` (demo only; real keys come from POST /v1/tenants)
  2. drop the events PK, load events in parallel chunks (synchronous_commit off)
  3. rebuild the PK per partition in parallel, then re-attach it on the parent
  4. build the hourly rollup per partition in parallel (an hour never spans two months),
     then the daily rollup from the hourly one
  5. VACUUM ANALYZE so the planner has stats and index-only scans work

Shape of the data (Bolna-like voice-AI SaaS):
  * tenant size is heavily skewed: tenant_id = 1 + floor(N * random()^3). With N=5000 the
    largest tenant has ~6% of all events (~3M), the smallest a few thousand.
  * 8 event types with type-appropriate quantities (call ms, TTS characters, LLM tokens, ...)
  * occurred_at uniform over the last `--days` days; 20% of events carry small JSON properties.

Usage: python -m scripts.seed [--events 50000000] [--tenants 5000] [--days 180] [--workers 8] [--reset]
"""

import argparse
import asyncio
import time

import asyncpg

from app.config import settings
from app.migrate import migrate

EVENT_SQL = """
INSERT INTO usage_events (tenant_id, occurred_at, event_id, event_type, quantity, properties, ingested_at)
SELECT 1 + floor($2::int * power(random(), 3))::bigint,
       g.ts,
       gen_random_uuid(),
       g.et,
       CASE g.et
           WHEN 'call.started'      THEN 1
           WHEN 'call.duration_ms'  THEN (5000 + random() * 595000)::bigint
           WHEN 'stt.audio_ms'      THEN (1000 + random() * 120000)::bigint
           WHEN 'tts.characters'    THEN (20 + random() * 1980)::bigint
           WHEN 'llm.input_tokens'  THEN (200 + random() * 7800)::bigint
           WHEN 'llm.output_tokens' THEN (20 + random() * 980)::bigint
           WHEN 'telephony.minutes' THEN (1 + random() * 15)::bigint
           ELSE 1
       END,
       CASE WHEN random() < 0.2 THEN
           jsonb_build_object('agent_id', 'agt_' || floor(random() * 500)::int,
                              'region', (ARRAY['in','us','eu'])[1 + floor(random() * 3)::int])
       END,
       g.ts + random() * interval '3 seconds'
FROM (
    SELECT now() - random() * ($3::int * interval '1 day') AS ts,
           (ARRAY['call.started','call.duration_ms','stt.audio_ms','tts.characters',
                  'llm.input_tokens','llm.output_tokens','telephony.minutes','api.request']
           )[1 + floor(random() * 8)::int] AS et
    FROM generate_series(1, $1::int)
) g
"""


def log(msg: str, t0: float) -> None:
    print(f"[{time.monotonic() - t0:7.1f}s] {msg}", flush=True)


async def session(dsn: str) -> asyncpg.Connection:
    conn = await asyncpg.connect(dsn, timeout=60, command_timeout=None)
    await conn.execute(
        "SET synchronous_commit = off; SET maintenance_work_mem = '512MB'; "
        "SET work_mem = '256MB'; SET TIME ZONE 'UTC'; SET statement_timeout = 0"
    )
    return conn


async def run_parallel(dsn: str, workers: int, jobs: list, fn) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    for j in jobs:
        queue.put_nowait(j)

    async def worker() -> None:
        conn = await session(dsn)
        try:
            while True:
                try:
                    job = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                await fn(conn, job)
        finally:
            await conn.close()

    await asyncio.gather(*(worker() for _ in range(workers)))


async def main(args: argparse.Namespace) -> None:
    dsn = settings.database_url
    t0 = time.monotonic()
    await migrate(dsn)
    conn = await session(dsn)

    existing = await conn.fetchval("SELECT count(*) FROM (SELECT 1 FROM usage_events LIMIT 1) s")
    if existing and not args.reset:
        raise SystemExit("usage_events is not empty; rerun with --reset to wipe and reseed")
    if args.reset:
        await conn.execute("TRUNCATE usage_events, usage_hourly, usage_daily, tenants RESTART IDENTITY")
        log("truncated existing data", t0)

    await conn.execute(
        """
        INSERT INTO tenants (id, name, api_key_hash)
        SELECT i, 'tenant-' || i, sha256(convert_to('demo-key-' || i, 'UTF8'))
        FROM generate_series(1, $1::int) i
        """,
        args.tenants,
    )
    await conn.execute("SELECT setval(pg_get_serial_sequence('tenants', 'id'), $1::bigint)", args.tenants)
    log(f"created {args.tenants} tenants (API key for tenant N is demo-key-N)", t0)

    await conn.execute("ALTER TABLE usage_events DROP CONSTRAINT IF EXISTS usage_events_pkey")

    chunk = 500_000
    chunks = [min(chunk, args.events - i) for i in range(0, args.events, chunk)]
    done = 0

    async def load(c: asyncpg.Connection, n: int) -> None:
        nonlocal done
        await c.execute(EVENT_SQL, n, args.tenants, args.days)
        done += n
        if done % 5_000_000 < chunk or done == args.events:
            log(f"loaded {done:,}/{args.events:,} events ({done / (time.monotonic() - t_load):,.0f}/s)", t0)

    t_load = time.monotonic()
    await run_parallel(dsn, args.workers, chunks, load)

    parts = [
        r["relname"]
        for r in await conn.fetch(
            """
            SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
            WHERE i.inhparent = 'usage_events'::regclass ORDER BY 1
            """
        )
    ]

    async def build_pk(c: asyncpg.Connection, part: str) -> None:
        await c.execute(f"ALTER TABLE {part} ADD CONSTRAINT {part}_pkey PRIMARY KEY (tenant_id, occurred_at, event_id)")

    await run_parallel(dsn, args.workers, parts, build_pk)
    # Parent PK attaches the existing per-partition indexes instead of rebuilding them.
    await conn.execute("ALTER TABLE usage_events ADD CONSTRAINT usage_events_pkey PRIMARY KEY (tenant_id, occurred_at, event_id)")
    log(f"rebuilt primary key on {len(parts)} partitions", t0)

    async def build_rollup(c: asyncpg.Connection, part: str) -> None:
        await c.execute(
            f"""
            INSERT INTO usage_hourly (tenant_id, bucket, event_type, event_count, quantity_sum)
            SELECT tenant_id, date_trunc('hour', occurred_at), event_type, count(*), sum(quantity)
            FROM {part} GROUP BY 1, 2, 3
            """
        )

    await run_parallel(dsn, args.workers, parts, build_rollup)
    log("built hourly rollup", t0)

    await conn.execute(
        """
        INSERT INTO usage_daily (tenant_id, bucket, event_type, event_count, quantity_sum)
        SELECT tenant_id, date_trunc('day', bucket), event_type, sum(event_count), sum(quantity_sum)
        FROM usage_hourly GROUP BY 1, 2, 3
        """
    )
    log("built daily rollup", t0)

    async def vacuum(c: asyncpg.Connection, rel: str) -> None:
        await c.execute(f"VACUUM (ANALYZE) {rel}")

    await run_parallel(dsn, args.workers, parts + ["usage_hourly", "usage_daily", "tenants"], vacuum)
    await conn.execute("ANALYZE usage_events")

    stats = await conn.fetchrow(
        """
        SELECT (SELECT count(*) FROM usage_events) AS events,
               (SELECT count(*) FROM usage_hourly) AS rollup_rows,
               pg_size_pretty(pg_total_relation_size('usage_hourly')) AS rollup_size,
               (SELECT pg_size_pretty(sum(pg_total_relation_size(inhrelid)))
                  FROM pg_inherits WHERE inhparent = 'usage_events'::regclass) AS events_size
        """
    )
    log(f"done: {dict(stats)}", t0)
    await conn.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=50_000_000)
    p.add_argument("--tenants", type=int, default=5000)
    p.add_argument("--days", type=int, default=180)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--reset", action="store_true")
    asyncio.run(main(p.parse_args()))
