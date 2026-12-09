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

# Reads only the hourly rollup: a 30-day, 8-event-type query touches <= 5,760 rows
# no matter how many raw events the tenant has.
USAGE_SQL = """
SELECT date_trunc($4, bucket) AS period, event_type,
       sum(event_count)::bigint AS event_count, sum(quantity_sum)::bigint AS quantity
FROM usage_hourly
WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3
  AND ($5::text IS NULL OR event_type = $5)
GROUP BY 1, 2
ORDER BY 1, 2
"""

SUMMARY_SQL = """
SELECT event_type, sum(event_count)::bigint AS event_count, sum(quantity_sum)::bigint AS quantity
FROM usage_hourly
WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3
GROUP BY 1
ORDER BY 1
"""


def _hour_floor(ts: datetime) -> datetime:
    return ts.replace(minute=0, second=0, microsecond=0)


def _hour_ceil(ts: datetime) -> datetime:
    f = _hour_floor(ts)
    return f if f == ts else f + timedelta(hours=1)


def _aligned_range(start: datetime, end: datetime, max_span: timedelta) -> tuple[datetime, datetime]:
    """Rollups are hourly, so the effective range is widened to whole UTC hours."""
    if end <= start:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "end must be after start")
    s, e = _hour_floor(start), _hour_ceil(end)
    if e - s > max_span:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, f"range too large (max {max_span.days} days)")
    return s, e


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
    rows = await request.app.state.pool.fetch(
        USAGE_SQL, tenant_id, s, e, granularity.value, event_type
    )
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
    """Totals per event type over the range (e.g. for a billing period)."""
    s, e = _aligned_range(start, end, timedelta(days=400))
    rows = await request.app.state.pool.fetch(SUMMARY_SQL, tenant_id, s, e)
    return SummaryResponse(start=s, end=e, data=[SummaryItem(**dict(r)) for r in rows])
