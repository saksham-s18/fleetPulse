"""Query and response schemas for durable GPS telemetry history.

Historical queries read PostgreSQL only. The Redis live-location projection is
deliberately not involved, so these models contain no freshness fields.
"""

from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.schemas.common import MAX_PAGE

MAX_HISTORY_PAGE_SIZE = 200
DEFAULT_HISTORY_PAGE_SIZE = 50


class GpsHistorySort(StrEnum):
    """Supported ordering directions for historical telemetry."""

    ASC = "asc"
    DESC = "desc"


class GpsHistoryQuery(BaseModel):
    """Validated query parameters shared by both history endpoints."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    from_: datetime | None = Field(
        default=None,
        alias="from",
        description="Inclusive lower bound for recorded_at (ISO 8601 with timezone).",
    )
    to: datetime | None = Field(
        default=None,
        description="Inclusive upper bound for recorded_at (ISO 8601 with timezone).",
    )
    page: int = Field(
        default=1, ge=1, le=MAX_PAGE, description=f"1-based page number (at most {MAX_PAGE})."
    )
    page_size: int = Field(
        default=DEFAULT_HISTORY_PAGE_SIZE,
        ge=1,
        le=MAX_HISTORY_PAGE_SIZE,
        description="Items per page (1-200).",
    )
    sort: GpsHistorySort = Field(
        default=GpsHistorySort.DESC,
        description="Order by recorded_at, newest first (`desc`) or oldest first (`asc`).",
    )

    @field_validator("from_", "to")
    @classmethod
    def _normalise_timestamp(cls, value: datetime | None) -> datetime | None:
        """Reject naive timestamps and normalise aware values to UTC."""
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamps must include a timezone offset")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _validate_range(self) -> "GpsHistoryQuery":
        """Reject a lower bound that is later than the upper bound."""
        if self.from_ is not None and self.to is not None and self.from_ > self.to:
            raise ValueError("'from' must not be after 'to'")
        return self


class GpsTelemetryRead(BaseModel):
    """Public representation of one durable GPS observation."""

    model_config = ConfigDict(from_attributes=True)

    event_id: UUID
    vehicle_id: UUID
    shipment_id: UUID | None
    latitude: float
    longitude: float
    speed_kmh: float
    heading: float | None
    recorded_at: datetime
    received_at: datetime
    schema_version: str
