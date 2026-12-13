"""API-facing DLQ replay operations: plan, request, inspect, list, cancel."""

from __future__ import annotations

import logging
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context import get_correlation_id
from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.dlq import DlqMessage, DlqReplay
from app.models.enums import DlqMessageStatus, DlqReplayStatus
from app.observability.tracing import current_traceparent
from app.repositories.dlq import DlqRepository
from app.repositories.retention import hold_telemetry_retention_guard
from app.schemas.dlq import (
    CursorPage,
    DlqMessageSummary,
    DlqReplayCreate,
    DlqReplayPlan,
    DlqReplayQuery,
    DlqReplayRead,
    DlqReplaySummary,
)
from app.security.context import current_actor_label, current_actor_user_id
from app.services.audit import AuditAction, AuditService
from app.services.dlq_inspection import DlqInspectionService
from app.services.keyset_cursor import decode_cursor, encode_cursor
from app.services.transactions import commit_session

logger = logging.getLogger(__name__)

_ACTIVE_STATUSES = frozenset(
    {
        DlqReplayStatus.REQUESTED,
        DlqReplayStatus.PUBLISHING,
        DlqReplayStatus.PROCESSING,
    }
)


class DlqReplayService:
    def __init__(
        self,
        session: AsyncSession,
        *,
        inspection: DlqInspectionService,
        max_attempts: int,
    ) -> None:
        self._session = session
        self._repo = DlqRepository(session)
        self._inspection = inspection
        self._audit = AuditService(session)
        self._max_attempts = max_attempts

    async def plan(self, message_id: UUID) -> DlqReplayPlan:
        message = await self._repo.get_message(message_id)
        if message is None:
            raise NotFoundError("DLQ message not found.")
        payload_available = await self._inspection.payload_is_available(message)
        warnings: list[str] = []
        eligible = message.status is not DlqMessageStatus.DISCARDED
        if not eligible:
            warnings.append("The message was discarded and can no longer be replayed.")
        if not payload_available:
            warnings.append(
                "The payload is no longer available inline or in the DLQ; replay will fail."
            )
            eligible = False
        active = await self._repo.active_replay(message_id)
        if active is not None:
            warnings.append("An active replay already exists for this message.")
            eligible = False
        return DlqReplayPlan(
            message_id=message.id,
            eligible=eligible,
            target_topic=message.original_topic,
            partition_key=(str(message.vehicle_id) if message.vehicle_id else None),
            payload_size=message.payload_size,
            payload_sha256=message.payload_sha256,
            payload_available=payload_available,
            warnings=warnings,
        )

    async def create(
        self,
        message_id: UUID,
        data: DlqReplayCreate,
        *,
        header_idempotency_key: str | None,
    ) -> DlqReplayRead | DlqReplayPlan:
        if data.dry_run:
            plan = await self.plan(message_id)
            self._audit.record(
                AuditAction.DLQ_REPLAY_DRY_RUN,
                resource_type="dlq_message",
                resource_id=message_id,
                details={
                    "eligible": plan.eligible,
                    "payload_size": plan.payload_size,
                    "target_topic": plan.target_topic,
                },
            )
            await commit_session(self._session)
            return plan

        key = _resolve_idempotency_key(data.idempotency_key, header_idempotency_key)
        existing = await self._repo.replay_by_idempotency(message_id, key)
        if existing is not None:
            return self._read(existing)

        # Serialise with telemetry retention (which protects events that have an
        # active replay), then lock the message row (which DLQ retention locks
        # before deleting it).
        await hold_telemetry_retention_guard(self._session)
        message = await self._repo.get_message(message_id, for_update=True)
        if message is None:
            raise NotFoundError("DLQ message not found.")
        if message.status is DlqMessageStatus.DISCARDED:
            await self._session.rollback()
            raise ConflictError("The message was discarded and can no longer be replayed.")
        active = await self._repo.active_replay(message_id)
        if active is not None:
            active_id = active.id
            await self._session.rollback()
            raise ConflictError(
                "An active replay already exists for this message.",
                details={"replay_id": str(active_id)},
            )
        if not await self._inspection.payload_is_available(message):
            await self._session.rollback()
            raise ConflictError(
                "The payload is no longer available; the message cannot be replayed."
            )

        replay = DlqReplay(
            id=uuid4(),
            message_id=message.id,
            idempotency_key=key,
            status=DlqReplayStatus.REQUESTED,
            target_topic=message.original_topic,
            partition_key=(str(message.vehicle_id) if message.vehicle_id else None),
            payload_sha256=message.payload_sha256,
            correlation_id=get_correlation_id(),
            trace_parent=current_traceparent(),
            reason=data.reason,
            requested_by_user_id=current_actor_user_id(),
            requested_by_label=current_actor_label(),
            max_attempts=self._max_attempts,
        )
        self._repo.add_replay(replay)
        await self._repo.mark_replay_requested(message.id)
        self._audit.record(
            AuditAction.DLQ_REPLAY_REQUEST,
            resource_type="dlq_message",
            resource_id=message.id,
            details={
                "replay_id": str(replay.id),
                "target_topic": replay.target_topic,
                "idempotency_key": key,
                "reason": data.reason,
            },
        )
        try:
            await commit_session(self._session)
        except ConflictError:
            # A concurrent request with the same key won the unique constraint.
            existing = await self._repo.replay_by_idempotency(message_id, key)
            if existing is None:
                raise
            return self._read(existing)
        created = await self._repo.get_replay(replay.id)
        if created is None:  # pragma: no cover - committed row cannot vanish
            raise NotFoundError("DLQ replay not found.")
        return self._read(created)

    async def get(self, replay_id: UUID) -> DlqReplayRead:
        replay = await self._repo.get_replay(replay_id)
        if replay is None:
            raise NotFoundError("DLQ replay not found.")
        return self._read(replay)

    async def list(self, query: DlqReplayQuery) -> CursorPage[DlqReplaySummary]:
        rows, has_more = await self._repo.list_replays(query, before=decode_cursor(query.cursor))
        items = [DlqReplaySummary.from_replay(row) for row in rows]
        next_cursor = encode_cursor(rows[-1].created_at, rows[-1].id) if has_more and rows else None
        return CursorPage(items=items, next_cursor=next_cursor, has_more=has_more)

    async def cancel(self, replay_id: UUID) -> DlqReplayRead:
        replay = await self._repo.get_replay(replay_id, for_update=True)
        if replay is None:
            raise NotFoundError("DLQ replay not found.")
        if replay.status.is_terminal:
            state = replay.status.value
            await self._session.rollback()
            raise ConflictError(f"The replay is already {state}.")
        if replay.status not in (DlqReplayStatus.REQUESTED, DlqReplayStatus.PUBLISHING):
            await self._session.rollback()
            raise ConflictError("The publication is already acknowledged and cannot be cancelled.")
        queued = replay.status is DlqReplayStatus.REQUESTED
        message_id = replay.message_id
        await self._repo.cancel_queued_or_flag(replay_id)
        if queued:
            # A queued replay never reached the broker; return the message to
            # the inspectable backlog. An in-flight flag is resolved by the
            # worker, which owns the publication outcome.
            await self._repo.mark_replay_outcome(message_id, DlqMessageStatus.REGISTERED)
        self._audit.record(
            AuditAction.DLQ_REPLAY_CANCEL,
            resource_type="dlq_replay",
            resource_id=replay_id,
            details={"previous_status": replay.status.value},
        )
        await commit_session(self._session)
        self._session.expire_all()
        refreshed = await self._repo.get_replay(replay_id)
        if refreshed is None:  # pragma: no cover - row cannot vanish in this transaction
            raise NotFoundError("DLQ replay not found.")
        return self._read(refreshed)

    def _read(self, replay: DlqReplay) -> DlqReplayRead:
        summary = DlqReplaySummary.from_replay(replay)
        message: DlqMessage = replay.message
        return DlqReplayRead(
            **summary.model_dump(),
            message=DlqMessageSummary.from_message(message),
        )


def _resolve_idempotency_key(body_key: str | None, header_key: str | None) -> str:
    header = header_key.strip() if header_key is not None else None
    if body_key is not None and header is not None and body_key != header:
        raise BadRequestError("The Idempotency-Key header and body idempotency_key must match.")
    key = body_key or header
    if not key:
        raise BadRequestError(
            "An Idempotency-Key header (or idempotency_key) is required for replay."
        )
    if len(key) < 8:
        raise BadRequestError("The idempotency key must be at least 8 characters.")
    if len(key) > 128:
        raise BadRequestError("The idempotency key must be at most 128 characters.")
    return key


__all__ = ["DlqReplayService"]
