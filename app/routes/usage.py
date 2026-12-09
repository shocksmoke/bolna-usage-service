from datetime import datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Request, status

from app.auth import current_tenant
from app.models import (
    AwareDatetime,
    Granularity,
    SummaryItem,
    SummaryResponse,
    UsagePoint,
    UsageResponse,
)

router = APIRouter(prefix="/v1/usage", tags=["usage"])

# Upper bound on range per granularity keeps every response (and scan) bounded.
MAX_RANGE = {
    Granularity.hour: timedelta(days=31),
    Granularity.day: timedelta(days=400),
    Granularity.month: timedelta(days=3 * 366),
}
MAX_SUMMARY_RANGE = timedelta(days=400)

# Only rollups are read, never raw events. Hour granularity reads usage_hourly.
# Everything else reads usage_daily for the whole UTC days inside [start, end) and
# usage_hourly only for the partial days at either edge (<= 46 hourly rows per type).
#   $1 tenant  $2 start  $3 end  $4 first whole day  $5 end of last whole day
#   $6 event_type filter (nullable)  $7 date_trunc unit (timeseries only)
_MIXED_SOURCE = """
    SELECT bucket, event_type, event_count, quantity_sum FROM usage_daily
     WHERE tenant_id = $1 AND bucket >= $4 AND bucket < $5
       AND ($6::text IS NULL OR event_type = $6)
    UNION ALL
    SELECT bucket, event_type, event_count, quantity_sum FROM usage_hourly
     WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $4
       AND ($6::text IS NULL OR event_type = $6)
    UNION ALL
    SELECT bucket, event_type, event_count, quantity_sum FROM usage_hourly
     WHERE tenant_id = $1 AND bucket >= $5 AND bucket < $3
       AND ($6::text IS NULL OR event_type = $6)
"""

TIMESERIES_SQL = f"""
SELECT date_trunc($7, bucket) AS period, event_type,
       sum(event_count)::bigint AS event_count, sum(quantity_sum)::bigint AS quantity
FROM ({_MIXED_SOURCE}) src
GROUP BY 1, 2
ORDER BY 1, 2
"""

SUMMARY_SQL = f"""
SELECT event_type, sum(event_count)::bigint AS event_count, sum(quantity_sum)::bigint AS quantity
FROM ({_MIXED_SOURCE}) src
GROUP BY 1
ORDER BY 1
"""

HOURLY_SQL = """
SELECT bucket AS period, event_type, event_count, quantity_sum AS quantity
FROM usage_hourly
WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3
  AND ($4::text IS NULL OR event_type = $4)
ORDER BY 1, 2
"""


def _hour_floor(ts: datetime) -> datetime:
    return ts.replace(minute=0, second=0, microsecond=0)


def _hour_ceil(ts: datetime) -> datetime:
    f = _hour_floor(ts)
    return f if f == ts else f + timedelta(hours=1)


def _day_floor(ts: datetime) -> datetime:
    return ts.replace(hour=0, minute=0, second=0, microsecond=0)


def _aligned_range(start: datetime, end: datetime, max_span: timedelta) -> tuple[datetime, datetime]:
    """Rollups are hourly at the finest, so the range is widened to whole UTC hours."""
    if end <= start:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "end must be after start")
    s, e = _hour_floor(start), _hour_ceil(end)
    if e - s > max_span:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, f"range too large (max {max_span.days} days)")
    return s, e


def _whole_days(s: datetime, e: datetime) -> tuple[datetime, datetime]:
    """[d0, d1): the whole UTC days inside [s, e). Empty (d0 == d1 == e) if there are none."""
    d0 = _day_floor(s) if _day_floor(s) == s else _day_floor(s) + timedelta(days=1)
    d1 = _day_floor(e)
    return (d0, d1) if d0 < d1 else (e, e)


@router.get("", response_model=UsageResponse)
async def usage_timeseries(
    request: Request,
    start: AwareDatetime,
    end: AwareDatetime,
    granularity: Granularity = Granularity.day,
    event_type: str | None = None,
    tenant_id: int = Depends(current_tenant),
) -> UsageResponse:
    """Usage per period and event type. Periods are UTC; the range is widened to whole hours."""
    s, e = _aligned_range(start, end, MAX_RANGE[granularity])
    pool = request.app.state.read_pool
    if granularity is Granularity.hour:
        rows = await pool.fetch(HOURLY_SQL, tenant_id, s, e, event_type)
    else:
        d0, d1 = _whole_days(s, e)
        rows = await pool.fetch(TIMESERIES_SQL, tenant_id, s, e, d0, d1, event_type, granularity.value)
    return UsageResponse(
        start=s, end=e, granularity=granularity, data=[UsagePoint(**dict(r)) for r in rows]
    )


@router.get("/summary", response_model=SummaryResponse)
async def usage_summary(
    request: Request,
    start: AwareDatetime,
    end: AwareDatetime,
    tenant_id: int = Depends(current_tenant),
) -> SummaryResponse:
    """Totals per event type over the range (e.g. a billing period), exact to the hour."""
    s, e = _aligned_range(start, end, MAX_SUMMARY_RANGE)
    d0, d1 = _whole_days(s, e)
    rows = await request.app.state.read_pool.fetch(SUMMARY_SQL, tenant_id, s, e, d0, d1, None)
    return SummaryResponse(start=s, end=e, data=[SummaryItem(**dict(r)) for r in rows])
