import asyncio
import base64
from datetime import datetime, timedelta, timezone
from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from app.auth import current_tenant
from app.config import settings
from app.models import AwareDatetime, EventOut, EventPage, IngestRequest, IngestResponse

router = APIRouter(prefix="/v1/events", tags=["events"])

# One round trip per batch. The raw insert and the rollup update happen in one
# statement (one transaction), so the rollup is always exactly consistent with the
# rows that were actually inserted: duplicates (ON CONFLICT DO NOTHING) are not
# RETURNed and therefore never counted twice.
INGEST_SQL = """
WITH input AS (
    SELECT *
    FROM unnest($2::uuid[], $3::text[], $4::bigint[], $5::timestamptz[], $6::jsonb[])
         AS t(event_id, event_type, quantity, occurred_at, properties)
),
ins AS (
    INSERT INTO usage_events (tenant_id, occurred_at, event_id, event_type, quantity, properties)
    SELECT $1, occurred_at, event_id, event_type, quantity, properties FROM input
    ON CONFLICT DO NOTHING
    RETURNING occurred_at, event_type, quantity
),
rolled AS (
    INSERT INTO usage_hourly AS h (tenant_id, bucket, event_type, event_count, quantity_sum)
    SELECT $1, date_trunc('hour', occurred_at), event_type, count(*), sum(quantity)
    FROM ins
    GROUP BY 2, 3
    ORDER BY 2, 3          -- fixed lock order across concurrent batches -> no deadlock cycles
    ON CONFLICT (tenant_id, bucket, event_type) DO UPDATE
       SET event_count  = h.event_count  + EXCLUDED.event_count,
           quantity_sum = h.quantity_sum + EXCLUDED.quantity_sum
    RETURNING 1
),
rolled_daily AS (
    INSERT INTO usage_daily AS d (tenant_id, bucket, event_type, event_count, quantity_sum)
    SELECT $1, date_trunc('day', occurred_at), event_type, count(*), sum(quantity)
    FROM ins
    GROUP BY 2, 3
    ORDER BY 2, 3
    ON CONFLICT (tenant_id, bucket, event_type) DO UPDATE
       SET event_count  = d.event_count  + EXCLUDED.event_count,
           quantity_sum = d.quantity_sum + EXCLUDED.quantity_sum
    RETURNING 1
)
SELECT (SELECT count(*) FROM ins) AS inserted
"""

_RETRYABLE = (asyncpg.DeadlockDetectedError, asyncpg.SerializationError)


@router.post("", response_model=IngestResponse, status_code=status.HTTP_202_ACCEPTED)
async def ingest(
    body: IngestRequest, request: Request, tenant_id: int = Depends(current_tenant)
) -> IngestResponse:
    events = body.events
    if len(events) > settings.max_batch_size:
        raise HTTPException(
            status.HTTP_413_CONTENT_TOO_LARGE,
            f"at most {settings.max_batch_size} events per request",
        )
    now = datetime.now(timezone.utc)
    oldest = now - timedelta(days=settings.max_event_age_days)
    newest = now + timedelta(minutes=settings.max_future_skew_minutes)
    for i, e in enumerate(events):
        if not oldest <= e.occurred_at <= newest:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"events[{i}].occurred_at outside accepted window [{oldest.isoformat()}, {newest.isoformat()}]",
            )

    # Consistent row order keeps lock acquisition order stable between batches.
    events = sorted(events, key=lambda e: (e.occurred_at, e.event_id))
    args = (
        tenant_id,
        [e.event_id for e in events],
        [e.event_type for e in events],
        [e.quantity for e in events],
        [e.occurred_at for e in events],
        [e.properties for e in events],
    )

    pool: asyncpg.Pool = request.app.state.write_pool
    for attempt in range(4):
        try:
            inserted = await pool.fetchval(INGEST_SQL, *args)
            break
        except _RETRYABLE:
            if attempt == 3:
                raise
            await asyncio.sleep(0.01 * 2**attempt)
    return IngestResponse(received=len(events), inserted=inserted, duplicates=len(events) - inserted)


def _encode_cursor(ts: datetime, event_id: UUID) -> str:
    return base64.urlsafe_b64encode(f"{ts.isoformat()}|{event_id}".encode()).decode()


def _decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        ts, eid = base64.urlsafe_b64decode(cursor.encode()).decode().split("|")
        return datetime.fromisoformat(ts), UUID(eid)
    except Exception:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "invalid cursor")


_LIST_COLS = "event_id, event_type, quantity, occurred_at, properties, ingested_at"

LIST_FIRST_SQL = f"""
SELECT {_LIST_COLS}
FROM usage_events
WHERE tenant_id = $1
  AND occurred_at >= $2 AND occurred_at < $3
  AND ($4::text IS NULL OR event_type = $4)
ORDER BY occurred_at DESC, event_id DESC
LIMIT $5
"""

# The cursor also tightens the plain range bound (occurred_at < cursor + 1us). With only
# the row comparison, the planner misestimates its selectivity and picks Append + Sort,
# reading every row older than the cursor (105 ms on the biggest tenant). With the plain
# bound it keeps Merge Append + Limit and stops after `limit` rows (3 ms): page N costs
# the same as page 1. Measured in bench/explain.sql.
LIST_NEXT_SQL = f"""
SELECT {_LIST_COLS}
FROM usage_events
WHERE tenant_id = $1
  AND occurred_at >= $2 AND occurred_at < LEAST($3, $6::timestamptz + interval '1 microsecond')
  AND ($4::text IS NULL OR event_type = $4)
  AND (occurred_at, event_id) < ($6, $7)
ORDER BY occurred_at DESC, event_id DESC
LIMIT $5
"""


@router.get("", response_model=EventPage)
async def list_events(
    request: Request,
    start: AwareDatetime,
    end: AwareDatetime,
    event_type: str | None = None,
    limit: int = Query(100, ge=1, le=1000),
    cursor: str | None = None,
    tenant_id: int = Depends(current_tenant),
) -> EventPage:
    """Raw events, newest first, keyset-paginated (stable under concurrent inserts)."""
    if end <= start:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "end must be after start")
    pool = request.app.state.read_pool
    if cursor:
        c_ts, c_id = _decode_cursor(cursor)
        rows = await pool.fetch(LIST_NEXT_SQL, tenant_id, start, end, event_type, limit, c_ts, c_id)
    else:
        rows = await pool.fetch(LIST_FIRST_SQL, tenant_id, start, end, event_type, limit)
    data = [EventOut(**dict(r)) for r in rows]
    next_cursor = (
        _encode_cursor(rows[-1]["occurred_at"], rows[-1]["event_id"]) if len(rows) == limit else None
    )
    return EventPage(data=data, next_cursor=next_cursor)
