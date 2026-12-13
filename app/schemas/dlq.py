"""Inspection, payload and controlled-replay schemas for the DLQ registry."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator

from app.models.dlq import DlqMessage, DlqReplay
from app.models.enums import (
    DlqFailureCategory,
    DlqMessageStatus,
    DlqReplayStatus,
)
from app.schemas.common import RequestModel

MAX_IDEMPOTENCY_KEY = 128
MAX_PAGE_SIZE = 100
MAX_REASON = 500


def _aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must include a timezone offset")
    return value.astimezone(UTC)


class CursorPage[T](BaseModel):
    """Opaque keyset page; no offset or total-count scan is performed."""

    items: list[T]
    next_cursor: str | None = None
    has_more: bool = False


class DlqMessageSummary(BaseModel):
    """Safe metadata; never contains payload bytes or the original key."""

    id: UUID
    consumer: str
    consumer_group: str
    original_topic: str
    original_partition: int
    original_offset: int
    original_timestamp_ms: int | None
    dlq_topic: str | None
    dlq_partition: int | None
    dlq_offset: int | None
    dlq_timestamp_ms: int | None
    event_id: UUID | None
    vehicle_id: UUID | None
    failure_category: DlqFailureCategory
    error_type: str
    error_message: str
    attempts: int
    failure_count: int
    payload_size: int
    payload_stored: bool
    payload_sha256: str | None
    payload_purged_at: datetime | None
    status: DlqMessageStatus
    replay_count: int
    last_replayed_at: datetime | None
    quarantined_at: datetime
    last_failure_at: datetime
    registered_at: datetime
    discarded_at: datetime | None
    discard_reason: str | None

    @classmethod
    def from_message(cls, message: DlqMessage) -> Self:
        return cls(
            id=message.id,
            consumer=message.consumer,
            consumer_group=message.consumer_group,
            original_topic=message.original_topic,
            original_partition=message.original_partition,
            original_offset=message.original_offset,
            original_timestamp_ms=message.original_timestamp_ms,
            dlq_topic=message.dlq_topic,
            dlq_partition=message.dlq_partition,
            dlq_offset=message.dlq_offset,
            dlq_timestamp_ms=message.dlq_timestamp_ms,
            event_id=message.event_id,
            vehicle_id=message.vehicle_id,
            failure_category=message.failure_category,
            error_type=message.error_type,
            error_message=message.error_message,
            attempts=message.attempts,
            failure_count=message.failure_count,
            payload_size=message.payload_size,
            payload_stored=message.payload_stored,
            payload_sha256=message.payload_sha256,
            payload_purged_at=message.payload_purged_at,
            status=message.status,
            replay_count=message.replay_count,
            last_replayed_at=message.last_replayed_at,
            quarantined_at=message.quarantined_at,
            last_failure_at=message.last_failure_at,
            registered_at=message.registered_at,
            discarded_at=message.discarded_at,
            discard_reason=message.discard_reason,
        )


class DlqReplaySummary(BaseModel):
    id: UUID
    message_id: UUID
    status: DlqReplayStatus
    idempotency_key: str
    target_topic: str
    partition_key: str | None
    correlation_id: str | None
    requested_by_label: str | None
    attempts: int
    max_attempts: int
    cancel_requested: bool
    published_at: datetime | None
    completed_at: datetime | None
    finished_at: datetime | None
    error_code: str | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_replay(cls, replay: DlqReplay) -> Self:
        return cls(
            id=replay.id,
            message_id=replay.message_id,
            status=replay.status,
            idempotency_key=replay.idempotency_key,
            target_topic=replay.target_topic,
            partition_key=replay.partition_key,
            correlation_id=replay.correlation_id,
            requested_by_label=replay.requested_by_label,
            attempts=replay.attempts,
            max_attempts=replay.max_attempts,
            cancel_requested=replay.cancel_requested,
            published_at=replay.published_at,
            completed_at=replay.completed_at,
            finished_at=replay.finished_at,
            error_code=replay.error_code,
            error_message=replay.error_message,
            created_at=replay.created_at,
            updated_at=replay.updated_at,
        )


class DlqMessageDetail(DlqMessageSummary):
    original_key_present: bool
    replays: list[DlqReplaySummary]


class DlqPayloadRead(BaseModel):
    message_id: UUID
    content: str
    encoding: str
    size: int
    sha256: str
    source: str


class DlqReplayCreate(RequestModel):
    """Explicit intent to re-publish one message."""

    confirm: bool = Field(
        default=False,
        description="Must be true to publish. Dry runs do not require it.",
    )
    dry_run: bool = Field(default=False, description="Validate and plan only.")
    reason: str | None = Field(default=None, max_length=MAX_REASON)
    idempotency_key: str | None = Field(
        default=None,
        min_length=8,
        max_length=MAX_IDEMPOTENCY_KEY,
        pattern=r"^[A-Za-z0-9._:\-]+$",
    )

    @model_validator(mode="after")
    def _require_confirmation(self) -> Self:
        if not self.dry_run and not self.confirm:
            raise ValueError("confirm must be true before a message is replayed")
        return self


class DlqReplayPlan(BaseModel):
    message_id: UUID
    eligible: bool
    target_topic: str
    partition_key: str | None
    payload_size: int
    payload_sha256: str | None
    payload_available: bool
    warnings: list[str]
    dry_run: bool = True


class DlqReplayRead(DlqReplaySummary):
    message: DlqMessageSummary


class DlqDiscardRequest(RequestModel):
    confirm: bool = False
    reason: str = Field(min_length=3, max_length=300)

    @model_validator(mode="after")
    def _require_confirmation(self) -> Self:
        if not self.confirm:
            raise ValueError("confirm must be true before a message is discarded")
        return self


class DlqTopicRead(BaseModel):
    dlq_topic: str
    original_topic: str
    consumer: str
    consumer_group: str
    messages: int
    earliest_quarantined_at: datetime
    latest_quarantined_at: datetime


class DlqStatsRead(BaseModel):
    total: int
    by_status: dict[str, int]
    by_category: dict[str, int]
    by_consumer: dict[str, int]
    oldest_quarantined_at: datetime | None
    newest_quarantined_at: datetime | None
    stored_payload_bytes: int
    replays_total: int
    replays_active: int
    replays_failed: int


class DlqMessageQuery(BaseModel):
    """Validated filter set shared by the API and the repository."""

    consumer: str | None = None
    topic: str | None = None
    group: str | None = None
    event_id: UUID | None = None
    failure_category: DlqFailureCategory | None = None
    status: DlqMessageStatus | None = None
    quarantined_from: datetime | None = None
    quarantined_to: datetime | None = None
    limit: int = Field(default=20, ge=1, le=MAX_PAGE_SIZE)
    cursor: str | None = None

    _aware = field_validator("quarantined_from", "quarantined_to")(_aware)

    @model_validator(mode="after")
    def _validate_range(self) -> Self:
        if (
            self.quarantined_from is not None
            and self.quarantined_to is not None
            and self.quarantined_from > self.quarantined_to
        ):
            raise ValueError("quarantined_from must not be after quarantined_to")
        return self


class DlqReplayQuery(BaseModel):
    message_id: UUID | None = None
    status: DlqReplayStatus | None = None
    limit: int = Field(default=20, ge=1, le=MAX_PAGE_SIZE)
    cursor: str | None = None
