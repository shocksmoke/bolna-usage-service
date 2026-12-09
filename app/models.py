from datetime import datetime
from enum import Enum
from typing import Annotated, Any
from uuid import UUID

from pydantic import AfterValidator, BaseModel, Field, StringConstraints


def _aware(v: datetime) -> datetime:
    if v.tzinfo is None:
        raise ValueError("timestamp must include a timezone offset (e.g. ...Z)")
    return v


AwareDatetime = Annotated[datetime, AfterValidator(_aware)]
EventType = Annotated[
    str, StringConstraints(min_length=1, max_length=64, pattern=r"^[a-z0-9][a-z0-9_.:-]*$")
]


class EventIn(BaseModel):
    event_id: UUID = Field(description="Client-generated id; resending the same event is a no-op")
    event_type: EventType
    quantity: int = Field(default=1, ge=0, le=10**15)
    occurred_at: AwareDatetime
    properties: dict[str, Any] | None = None


class IngestRequest(BaseModel):
    events: list[EventIn] = Field(min_length=1)


class IngestResponse(BaseModel):
    received: int
    inserted: int
    duplicates: int


class Granularity(str, Enum):
    hour = "hour"
    day = "day"
    month = "month"


class UsagePoint(BaseModel):
    period: datetime
    event_type: str
    event_count: int
    quantity: int


class UsageResponse(BaseModel):
    start: datetime
    end: datetime
    granularity: Granularity
    data: list[UsagePoint]


class SummaryItem(BaseModel):
    event_type: str
    event_count: int
    quantity: int


class SummaryResponse(BaseModel):
    start: datetime
    end: datetime
    data: list[SummaryItem]


class EventOut(BaseModel):
    event_id: UUID
    event_type: str
    quantity: int
    occurred_at: datetime
    properties: dict[str, Any] | None
    ingested_at: datetime


class EventPage(BaseModel):
    data: list[EventOut]
    next_cursor: str | None


class TenantCreate(BaseModel):
    name: Annotated[str, StringConstraints(min_length=1, max_length=200)]


class TenantCreated(BaseModel):
    id: int
    name: str
    api_key: str
