"""Retention status, preview, run request and run progress schemas."""

from __future__ import annotations

from datetime import datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator

from app.models.enums import (
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
    RetentionTrigger,
)
from app.models.retention import RetentionRun, RetentionRunPolicy
from app.schemas.common import RequestModel

MAX_REASON = 300


class RetentionPolicyConfig(BaseModel):
    """The configured rule for one data set (from settings, read-only)."""

    policy: RetentionPolicyName
    enabled: bool = Field(description="Period > 0; scheduled runs also need RETENTION_ENABLED.")
    retention_days: int = Field(description="0 keeps the data forever.")
    action: str
    timestamp_column: str
    protections: list[str]


class RetentionStatusRead(BaseModel):
    retention_enabled: bool
    interval_seconds: int
    batch_size: int
    max_batches_per_policy: int
    dlq_payload_retention_days: int = Field(
        description="Inline DLQ payload bytes are purged by the DLQ replay worker after this age."
    )
    policies: list[RetentionPolicyConfig]
    active_run: RetentionRunSummary | None
    last_run: RetentionRunSummary | None
    last_successful_run: RetentionRunSummary | None
    last_success_by_policy: dict[str, datetime]


class RetentionPreviewItem(BaseModel):
    policy: RetentionPolicyName
    retention_days: int
    cutoff: datetime
    eligible: int = Field(description="Rows eligible right now (bounded count).")
    capped: bool = Field(description="True when at least `eligible` rows qualify (count capped).")
    oldest_candidate_at: datetime | None
    deferred_reason: str | None = None


class RetentionPreviewRead(BaseModel):
    generated_at: datetime
    cap: int
    items: list[RetentionPreviewItem]


class RetentionRunCreate(RequestModel):
    """Request a run. Dry runs are the default; deletion needs explicit consent."""

    dry_run: bool = True
    confirm: bool = Field(
        default=False,
        description="Must be true for a real (deleting) run.",
    )
    policies: list[RetentionPolicyName] | None = Field(
        default=None,
        description="Subset of enabled policies; default is every enabled policy.",
        max_length=len(RetentionPolicyName),
    )
    reason: str | None = Field(default=None, max_length=MAX_REASON)

    @field_validator("policies")
    @classmethod
    def _unique(cls, value: list[RetentionPolicyName] | None) -> list[RetentionPolicyName] | None:
        if value is not None and len(set(value)) != len(value):
            raise ValueError("policies must not repeat")
        if value is not None and not value:
            raise ValueError("policies must not be empty when given")
        return value

    @model_validator(mode="after")
    def _confirmation(self) -> Self:
        if not self.dry_run and not self.confirm:
            raise ValueError("a real retention run requires confirm=true")
        return self


class RetentionPolicyProgress(BaseModel):
    policy: RetentionPolicyName
    status: RetentionPolicyStatus
    retention_days: int
    action: str
    cutoff: datetime | None
    scanned: int
    eligible: int
    protected: int
    deleted: int
    archived: int
    cascaded: int
    batches: int
    duration_seconds: float
    detail: str | None
    error_code: str | None
    error_message: str | None
    started_at: datetime | None
    finished_at: datetime | None

    @classmethod
    def from_row(cls, row: RetentionRunPolicy) -> Self:
        return cls(
            policy=row.policy,
            status=row.status,
            retention_days=row.retention_days,
            action=row.action,
            cutoff=row.cutoff,
            scanned=row.scanned,
            eligible=row.eligible,
            protected=row.protected,
            deleted=row.deleted,
            archived=row.archived,
            cascaded=row.cascaded,
            batches=row.batches,
            duration_seconds=row.duration_seconds,
            detail=row.detail,
            error_code=row.error_code,
            error_message=row.error_message,
            started_at=row.started_at,
            finished_at=row.finished_at,
        )


class RetentionRunSummary(BaseModel):
    id: UUID
    status: RetentionRunStatus
    trigger: RetentionTrigger
    dry_run: bool
    reason: str | None
    requested_by_user_id: UUID | None
    requested_by_label: str | None
    correlation_id: str | None
    attempts: int
    cancel_requested: bool
    error_code: str | None
    error_message: str | None
    scanned: int
    eligible: int
    deleted: int
    archived: int
    cascaded: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    @classmethod
    def from_run(cls, run: RetentionRun) -> Self:
        policies = list(run.policies)
        return cls(
            id=run.id,
            status=run.status,
            trigger=run.trigger,
            dry_run=run.dry_run,
            reason=run.reason,
            requested_by_user_id=run.requested_by_user_id,
            requested_by_label=run.requested_by_label,
            correlation_id=run.correlation_id,
            attempts=run.attempts,
            cancel_requested=run.cancel_requested,
            error_code=run.error_code,
            error_message=run.error_message,
            scanned=sum(row.scanned for row in policies),
            eligible=sum(row.eligible for row in policies),
            deleted=sum(row.deleted for row in policies),
            archived=sum(row.archived for row in policies),
            cascaded=sum(row.cascaded for row in policies),
            created_at=run.created_at,
            started_at=run.started_at,
            finished_at=run.finished_at,
        )


class RetentionRunRead(RetentionRunSummary):
    worker: str | None
    lease_expires_at: datetime | None
    policies: list[RetentionPolicyProgress]

    @classmethod
    def from_run(cls, run: RetentionRun) -> Self:
        summary = RetentionRunSummary.from_run(run)
        return cls(
            **summary.model_dump(),
            worker=run.locked_by,
            lease_expires_at=run.lease_expires_at,
            policies=[RetentionPolicyProgress.from_row(row) for row in run.policies],
        )


class RetentionRunQuery(BaseModel):
    status: RetentionRunStatus | None = None
    dry_run: bool | None = None
    cursor: str | None = Field(default=None, max_length=512)
    limit: int = Field(default=20, ge=1, le=100)


RetentionStatusRead.model_rebuild()
