"""Replay job request and response schemas."""

from datetime import UTC, datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator

from app.models.enums import ReplayJobKind, ReplayJobStatus
from app.models.replay_job import ReplayJob
from app.schemas.common import RequestModel

MAX_JOB_BATCH_SIZE = 5000


def _require_aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must include a timezone offset")
    return value.astimezone(UTC)


class ReplayJobCreate(RequestModel):
    """Request to replay telemetry into Redis.

    ``incremental`` re-applies the selected telemetry to the active projection.
    ``rebuild`` builds a complete replacement projection in a shadow namespace
    and activates it atomically; it always covers all telemetry, so scope
    filters and ``max_events`` are rejected for it.
    """

    kind: ReplayJobKind = ReplayJobKind.INCREMENTAL
    vehicle_id: UUID | None = None
    shipment_id: UUID | None = None
    window_start: datetime | None = Field(
        default=None, description="Inclusive recorded_at lower bound."
    )
    window_end: datetime | None = Field(
        default=None, description="Inclusive recorded_at upper bound."
    )
    batch_size: int = Field(default=100, ge=1, le=MAX_JOB_BATCH_SIZE)
    max_events: int | None = Field(default=None, ge=1)

    _aware = field_validator("window_start", "window_end")(_require_aware)

    @model_validator(mode="after")
    def _validate_scope(self) -> Self:
        if self.vehicle_id is not None and self.shipment_id is not None:
            raise ValueError("vehicle_id and shipment_id are mutually exclusive")
        if (
            self.window_start is not None
            and self.window_end is not None
            and self.window_start > self.window_end
        ):
            raise ValueError("window_start must not be after window_end")
        if self.kind is ReplayJobKind.REBUILD and (
            self.vehicle_id is not None
            or self.shipment_id is not None
            or self.window_start is not None
            or self.window_end is not None
            or self.max_events is not None
        ):
            raise ValueError("a rebuild always covers all telemetry; remove the scope filters")
        return self


class ReplayCursorRead(BaseModel):
    recorded_at: datetime
    event_id: UUID


class ReplayProgress(BaseModel):
    """Counters and cursor persisted at the last checkpoint."""

    batches_done: int
    events_scanned: int
    events_applied: int
    events_unchanged: int
    events_stale: int
    events_rejected: int
    cursor: ReplayCursorRead | None
    last_checkpoint_at: datetime | None


class ReplayJobRead(BaseModel):
    id: UUID
    kind: ReplayJobKind
    status: ReplayJobStatus
    vehicle_id: UUID | None
    shipment_id: UUID | None
    window_start: datetime | None
    window_end: datetime | None
    batch_size: int
    max_events: int | None
    progress: ReplayProgress
    phase: str | None
    target_namespace: str | None
    previous_namespace: str | None
    watermark_at: datetime | None
    attempts: int
    cancel_requested: bool
    locked_by: str | None
    lease_expires_at: datetime | None
    error_code: str | None
    error_message: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    updated_at: datetime

    @classmethod
    def from_job(cls, job: ReplayJob) -> Self:
        cursor = (
            ReplayCursorRead(recorded_at=job.cursor_recorded_at, event_id=job.cursor_event_id)
            if job.cursor_recorded_at is not None and job.cursor_event_id is not None
            else None
        )
        return cls(
            id=job.id,
            kind=job.kind,
            status=job.status,
            vehicle_id=job.vehicle_id,
            shipment_id=job.shipment_id,
            window_start=job.window_start,
            window_end=job.window_end,
            batch_size=job.batch_size,
            max_events=job.max_events,
            progress=ReplayProgress(
                batches_done=job.batches_done,
                events_scanned=job.events_scanned,
                events_applied=job.events_applied,
                events_unchanged=job.events_unchanged,
                events_stale=job.events_stale,
                events_rejected=job.events_rejected,
                cursor=cursor,
                last_checkpoint_at=job.heartbeat_at,
            ),
            phase=job.phase,
            target_namespace=job.target_namespace,
            previous_namespace=job.previous_namespace,
            watermark_at=job.watermark_at,
            attempts=job.attempts,
            cancel_requested=job.cancel_requested,
            locked_by=job.locked_by,
            lease_expires_at=job.lease_expires_at,
            error_code=job.error_code,
            error_message=job.error_message,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            updated_at=job.updated_at,
        )
