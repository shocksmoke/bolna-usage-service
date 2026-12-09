-- Query plans for the hot paths against the biggest tenant (tenant 1) and a small one.
--   docker compose exec -T db psql -U usage -d usage < bench/explain.sql
\timing on
SET TIME ZONE 'UTC';

\echo '--- tenant sizes'
SELECT tenant_id, sum(event_count) AS events
FROM usage_hourly WHERE tenant_id IN (1, 2500) GROUP BY 1 ORDER BY 1;

\echo '--- 30-day daily usage, biggest tenant: daily rollup (what the API runs: whole days + edge hours)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT date_trunc('day', bucket) AS period, event_type, sum(event_count), sum(quantity_sum)
FROM (
    SELECT bucket, event_type, event_count, quantity_sum FROM usage_daily
     WHERE tenant_id = 1 AND bucket >= date_trunc('day', now()) - interval '29 days' AND bucket < date_trunc('day', now())
    UNION ALL
    SELECT bucket, event_type, event_count, quantity_sum FROM usage_hourly
     WHERE tenant_id = 1 AND bucket >= date_trunc('hour', now()) - interval '30 days' AND bucket < date_trunc('day', now()) - interval '29 days'
    UNION ALL
    SELECT bucket, event_type, event_count, quantity_sum FROM usage_hourly
     WHERE tenant_id = 1 AND bucket >= date_trunc('day', now()) AND bucket < date_trunc('hour', now())
) src
GROUP BY 1, 2 ORDER BY 1, 2;

\echo '--- same from the hourly rollup only (first version; ~5,800 scattered pages)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT date_trunc('day', bucket) AS period, event_type, sum(event_count), sum(quantity_sum)
FROM usage_hourly
WHERE tenant_id = 1 AND bucket >= now() - interval '30 days' AND bucket < now()
GROUP BY 1, 2 ORDER BY 1, 2;

\echo '--- same from raw events (no rollup)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT date_trunc('day', occurred_at) AS period, event_type, count(*), sum(quantity)
FROM usage_events
WHERE tenant_id = 1 AND occurred_at >= now() - interval '30 days' AND occurred_at < now()
GROUP BY 1, 2 ORDER BY 1, 2;

\echo '--- 180-day summary, biggest tenant (daily rollup)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT event_type, sum(event_count), sum(quantity_sum)
FROM usage_daily
WHERE tenant_id = 1 AND bucket >= date_trunc('day', now()) - interval '180 days' AND bucket < date_trunc('day', now())
GROUP BY 1;

\echo '--- first page of raw events, biggest tenant (partition pruning + backward index scan)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT event_id, event_type, quantity, occurred_at
FROM usage_events
WHERE tenant_id = 1 AND occurred_at >= now() - interval '7 days' AND occurred_at < now()
ORDER BY occurred_at DESC, event_id DESC LIMIT 100;

\echo '--- deep page via keyset cursor (range bounded by the cursor -> Merge Append + Limit)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT event_id, event_type, quantity, occurred_at
FROM usage_events
WHERE tenant_id = 1 AND occurred_at >= now() - interval '7 days'
  AND occurred_at < LEAST(now(), now() - interval '5 days' + interval '1 microsecond')
  AND (occurred_at, event_id) < (now() - interval '5 days', 'ffffffff-ffff-ffff-ffff-ffffffffffff')
ORDER BY occurred_at DESC, event_id DESC LIMIT 100;

\echo '--- sizes'
SELECT relname, pg_size_pretty(pg_total_relation_size(c.oid)) AS total,
       pg_size_pretty(pg_relation_size(c.oid)) AS heap
FROM pg_class c
WHERE relname LIKE 'usage_events_2%' OR relname IN ('usage_hourly', 'usage_daily', 'usage_events_default')
ORDER BY relname;
