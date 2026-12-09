-- Daily rollup, maintained in the same statement as usage_hourly.
--
-- Why: hourly rows for one tenant are scattered across the heap (new rows are appended
-- in time order across all tenants), so a 30-day daily query on a big tenant read
-- ~5,800 rows on ~5,800 different pages (~40 ms of CPU). Day/month/summary queries
-- now read <= 1 row per (day, event_type) from this table, plus at most 46 hourly
-- rows for partial edge days.
CREATE TABLE usage_daily (
    tenant_id     bigint      NOT NULL,
    bucket        timestamptz NOT NULL,           -- date_trunc('day', occurred_at) in UTC
    event_type    text        NOT NULL,
    event_count   bigint      NOT NULL,
    quantity_sum  bigint      NOT NULL,
    PRIMARY KEY (tenant_id, bucket, event_type)
) WITH (fillfactor = 70);

ALTER TABLE usage_daily SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.02
);

-- Backfill from the hourly rollup (exact, since hourly is exact). SHARE lock blocks
-- concurrent ingests until this commits, so no event is counted in hourly but missed in
-- daily. (Deploy order: migrate, then roll out the API version that writes usage_daily.)
SET LOCAL TIME ZONE 'UTC';
LOCK TABLE usage_hourly IN SHARE MODE;
INSERT INTO usage_daily (tenant_id, bucket, event_type, event_count, quantity_sum)
SELECT tenant_id, date_trunc('day', bucket), event_type, sum(event_count), sum(quantity_sum)
FROM usage_hourly
GROUP BY 1, 2, 3;

ANALYZE usage_daily;
