"""Read-only inspection and safe payload access for the DLQ registry."""

from __future__ import annotations

import base64
import hashlib
import logging
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import (
    ConflictError,
    NotFoundError,
    ServiceUnavailableError,
)
from app.infrastructure.kafka_dlq import (
    DlqPayloadFetchError,
    DlqPayloadUnavailableError,
    KafkaDlqPayloadReader,
    decode_dlq_payload,
)
from app.models.dlq import DlqMessage
from app.models.enums import DlqMessageStatus, DlqReplayStatus
from app.observability.metrics import (
    DLQ_OLDEST_MESSAGE_AGE,
    DLQ_PAYLOAD_INSPECTIONS,
    DLQ_REGISTRY_BACKLOG,
    DLQ_REPLAY_JOBS,
)
from app.repositories.dlq import DlqRepository
from app.schemas.dlq import (
    CursorPage,
    DlqMessageDetail,
    DlqMessageQuery,
    DlqMessageSummary,
    DlqPayloadRead,
    DlqReplaySummary,
    DlqStatsRead,
    DlqTopicRead,
)
from app.services.audit import AuditAction, AuditService
from app.services.keyset_cursor import decode_cursor, encode_cursor
from app.services.transactions import commit_session

logger = logging.getLogger(__name__)


async def publish_dlq_metrics(session: AsyncSession) -> None:
    """Refresh backlog, age and replay gauges from durable rows.

    Called by the replay worker's maintenance loop and by ``GET /stats``. The
    worker is the canonical exporter: alerts must not depend on somebody
    happening to call the stats endpoint.
    """
    repository = DlqRepository(session)
    statuses = await repository.status_counts_by_consumer()
    oldest = dict(await repository.oldest_unresolved_by_consumer())
    now = datetime.now(UTC)
    consumers = {consumer for consumer, _status, _count in statuses} | set(oldest)
    observed_counts = {(consumer, status): count for consumer, status, count in statuses}
    for consumer in consumers:
        # Publish every state, including zero. Otherwise a status that just
        # drained would keep its previous value forever, because a Gauge only
        # changes when it is set again.
        for message_status in DlqMessageStatus:
            DLQ_REGISTRY_BACKLOG.labels(consumer, message_status.value).set(
                observed_counts.get((consumer, message_status), 0)
            )
        observed = oldest.get(consumer)
        age = 0.0 if observed is None else max(0.0, (now - observed).total_seconds())
        DLQ_OLDEST_MESSAGE_AGE.labels(consumer).set(age)
    replay_counts = await repository.replay_status_counts()
    for replay_status in DlqReplayStatus:
        DLQ_REPLAY_JOBS.labels(replay_status.value).set(replay_counts.get(replay_status, 0))


class DlqInspectionService:
    """List, inspect, summarize and (explicitly) read registered payloads."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        payload_reader: KafkaDlqPayloadReader | None = None,
    ) -> None:
        self._session = session
        self._messages = DlqRepository(session)
        self._audit = AuditService(session)
        self._payload_reader = payload_reader

    async def list_messages(self, query: DlqMessageQuery) -> CursorPage[DlqMessageSummary]:
        rows, has_more = await self._messages.list_messages(
            query, before=decode_cursor(query.cursor)
        )
        items = [DlqMessageSummary.from_message(row) for row in rows]
        next_cursor = (
            encode_cursor(rows[-1].quarantined_at, rows[-1].id) if has_more and rows else None
        )
        return CursorPage(items=items, next_cursor=next_cursor, has_more=has_more)

    async def get_message(self, message_id: UUID) -> DlqMessageDetail:
        message = await self._messages.get_message(message_id)
        if message is None:
            raise NotFoundError("DLQ message not found.")
        replays = await self._messages.replays_for_message(message_id)
        summary = DlqMessageSummary.from_message(message)
        return DlqMessageDetail(
            **summary.model_dump(),
            original_key_present=message.original_key is not None,
            replays=[DlqReplaySummary.from_replay(replay) for replay in replays],
        )

    async def list_topics(self) -> list[DlqTopicRead]:
        rows = await self._messages.list_topics()
        return [
            DlqTopicRead(
                dlq_topic=str(row.dlq_topic),
                original_topic=str(row.original_topic),
                consumer=str(row.consumer),
                consumer_group=str(row.consumer_group),
                messages=int(row.messages),
                earliest_quarantined_at=row.earliest,
                latest_quarantined_at=row.latest,
            )
            for row in rows
        ]

    async def stats(self) -> DlqStatsRead:
        raw = await self._messages.stats()
        await publish_dlq_metrics(self._session)
        replay_counts: dict[str, int] = raw["replay_counts"]
        active = sum(
            replay_counts.get(name, 0) for name in ("requested", "publishing", "processing")
        )
        return DlqStatsRead(
            total=raw["total"],
            by_status=raw["by_status"],
            by_category=raw["by_category"],
            by_consumer=raw["by_consumer"],
            oldest_quarantined_at=raw["oldest"],
            newest_quarantined_at=raw["newest"],
            stored_payload_bytes=raw["payload_bytes"],
            replays_total=sum(replay_counts.values()),
            replays_active=active,
            replays_failed=replay_counts.get("failed", 0),
        )

    async def read_payload(self, message_id: UUID) -> DlqPayloadRead:
        """Return the original payload only through the explicit permission."""
        message = await self._messages.get_message(message_id)
        if message is None:
            raise NotFoundError("DLQ message not found.")
        try:
            payload, source = await self._resolve_payload(message)
        except DlqPayloadFetchError as exc:
            # The broker is unreachable right now; the payload is not lost.
            DLQ_PAYLOAD_INSPECTIONS.labels("fetch_error").inc()
            self._audit.record(
                AuditAction.DLQ_PAYLOAD_INSPECT,
                resource_type="dlq_message",
                resource_id=message.id,
                outcome="failed",
                details={"payload_size": message.payload_size, "reason": "broker_unavailable"},
            )
            await commit_session(self._session)
            raise ServiceUnavailableError(
                "The DLQ record could not be read from Kafka right now; retry later."
            ) from exc
        except DlqPayloadUnavailableError as exc:
            DLQ_PAYLOAD_INSPECTIONS.labels("unavailable").inc()
            self._audit.record(
                AuditAction.DLQ_PAYLOAD_INSPECT,
                resource_type="dlq_message",
                resource_id=message.id,
                outcome="unavailable",
                details={"payload_size": message.payload_size},
            )
            await commit_session(self._session)
            raise ConflictError(
                "The payload is no longer available in the registry or the DLQ."
            ) from exc

        digest = hashlib.sha256(payload).hexdigest()
        try:
            content = payload.decode("utf-8")
            encoding = "utf-8"
        except UnicodeDecodeError:
            content = base64.b64encode(payload).decode("ascii")
            encoding = "base64"
        DLQ_PAYLOAD_INSPECTIONS.labels("success").inc()
        self._audit.record(
            AuditAction.DLQ_PAYLOAD_INSPECT,
            resource_type="dlq_message",
            resource_id=message.id,
            details={
                "payload_size": len(payload),
                "payload_sha256": digest,
                "source": source,
            },
        )
        await commit_session(self._session)
        return DlqPayloadRead(
            message_id=message.id,
            content=content,
            encoding=encoding,
            size=len(payload),
            sha256=digest,
            source=source,
        )

    async def payload_is_available(self, message: DlqMessage) -> bool:
        if message.payload_stored and message.payload is not None:
            return True
        return (
            self._payload_reader is not None
            and message.dlq_topic is not None
            and message.dlq_partition is not None
            and message.dlq_offset is not None
        )

    async def resolve_payload(self, message: DlqMessage) -> bytes:
        payload, _source = await self._resolve_payload(message)
        return payload

    async def _resolve_payload(self, message: DlqMessage) -> tuple[bytes, str]:
        if message.payload_stored and message.payload is not None:
            return bytes(message.payload), "registry"
        if (
            self._payload_reader is None
            or message.dlq_topic is None
            or message.dlq_partition is None
            or message.dlq_offset is None
        ):
            raise DlqPayloadUnavailableError("no inline payload and no DLQ coordinates")
        envelope = await self._payload_reader.fetch(
            topic=message.dlq_topic,
            partition=message.dlq_partition,
            offset=message.dlq_offset,
        )
        return decode_dlq_payload(envelope), "dlq"

    async def discard(
        self,
        message_id: UUID,
        *,
        reason: str,
        actor_user_id: UUID | None,
    ) -> DlqMessageDetail:
        message = await self._messages.get_message(message_id, for_update=True)
        if message is None:
            raise NotFoundError("DLQ message not found.")
        active = await self._messages.active_replay(message_id)
        if active is not None:
            await self._session.rollback()
            raise ConflictError("An active replay must finish or be cancelled first.")
        await self._messages.discard(
            message_id,
            actor_user_id=actor_user_id,
            reason=reason,
        )
        self._audit.record(
            AuditAction.DLQ_MESSAGE_DISCARD,
            resource_type="dlq_message",
            resource_id=message_id,
            details={"reason": reason},
        )
        await commit_session(self._session)
        self._session.expire_all()
        return await self.get_message(message_id)


__all__ = [
    "DlqInspectionService",
    "decode_cursor",
    "encode_cursor",
    "publish_dlq_metrics",
]
