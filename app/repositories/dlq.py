"""PostgreSQL persistence and lease coordination for the DLQ registry."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.dlq import DlqMessage, DlqReplay
from app.models.enums import (
    DlqMessageStatus,
    DlqReplayStatus,
)
from app.observability.metrics import DLQ_REPLAY_LEASE_EXPIRATIONS
from app.schemas.dlq import DlqMessageQuery, DlqReplayQuery


class DlqLeaseLostError(Exception):
    """The worker no longer owns the replay (lease expired or taken over)."""


class DlqRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    # ------------------------------------------------------------------
    # Messages
    # ------------------------------------------------------------------
    async def get_message(self, message_id: UUID, *, for_update: bool = False) -> DlqMessage | None:
        statement = select(DlqMessage).where(DlqMessage.id == message_id)
        if for_update:
            statement = statement.with_for_update()
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def requarantined_message(self, replay_id: UUID, consumer_group: str) -> UUID | None:
        """The DLQ row a consumer group created when this replay failed again.

        Replayed records carry the replay id as a header; a consumer that
        quarantines such a record stores it (``dlq_messages.replay_id``).
        Scoped to one consumer group: a replay re-enters the topic and every
        group consumes it, but only the original group's failure says that
        *this* replay failed.
        """
        return (
            await self._session.execute(
                select(DlqMessage.id)
                .where(
                    DlqMessage.replay_id == replay_id,
                    DlqMessage.consumer_group == consumer_group,
                )
                .order_by(DlqMessage.quarantined_at)
                .limit(1)
            )
        ).scalar_one_or_none()

    async def list_messages(
        self,
        query: DlqMessageQuery,
        *,
        before: tuple[datetime, UUID] | None,
    ) -> tuple[list[DlqMessage], bool]:
        filters = _message_filters(query)
        if before is not None:
            timestamp, message_id = before
            filters.append(
                or_(
                    DlqMessage.quarantined_at < timestamp,
                    and_(
                        DlqMessage.quarantined_at == timestamp,
                        DlqMessage.id < message_id,
                    ),
                )
            )
        rows = list(
            (
                await self._session.execute(
                    select(DlqMessage)
                    .where(*filters)
                    .order_by(DlqMessage.quarantined_at.desc(), DlqMessage.id.desc())
                    .limit(query.limit + 1)
                )
            )
            .scalars()
            .all()
        )
        has_more = len(rows) > query.limit
        return rows[: query.limit], has_more

    async def list_topics(self) -> list[Any]:
        rows = await self._session.execute(
            select(
                DlqMessage.dlq_topic,
                DlqMessage.original_topic,
                DlqMessage.consumer,
                DlqMessage.consumer_group,
                func.count().label("messages"),
                func.min(DlqMessage.quarantined_at).label("earliest"),
                func.max(DlqMessage.quarantined_at).label("latest"),
            )
            .where(DlqMessage.dlq_topic.is_not(None))
            .group_by(
                DlqMessage.dlq_topic,
                DlqMessage.original_topic,
                DlqMessage.consumer,
                DlqMessage.consumer_group,
            )
            .order_by(DlqMessage.dlq_topic, DlqMessage.original_topic)
        )
        return list(rows.all())

    async def stats(self) -> dict[str, Any]:
        by_status = dict(
            (
                await self._session.execute(
                    select(DlqMessage.status, func.count()).group_by(DlqMessage.status)
                )
            ).all()
        )
        by_category = dict(
            (
                await self._session.execute(
                    select(DlqMessage.failure_category, func.count()).group_by(
                        DlqMessage.failure_category
                    )
                )
            ).all()
        )
        by_consumer = dict(
            (
                await self._session.execute(
                    select(DlqMessage.consumer, func.count()).group_by(DlqMessage.consumer)
                )
            ).all()
        )
        by_consumer_status = (
            await self._session.execute(
                select(DlqMessage.consumer, DlqMessage.status, func.count()).group_by(
                    DlqMessage.consumer, DlqMessage.status
                )
            )
        ).all()
        bounds = (
            await self._session.execute(
                select(
                    func.count(),
                    func.min(DlqMessage.quarantined_at),
                    func.max(DlqMessage.quarantined_at),
                    func.coalesce(func.sum(DlqMessage.payload_size), 0),
                )
            )
        ).one()
        replay_counts = dict(
            (
                await self._session.execute(
                    select(DlqReplay.status, func.count()).group_by(DlqReplay.status)
                )
            ).all()
        )
        return {
            "by_status": {str(key.value): value for key, value in by_status.items()},
            "by_category": {str(key.value): value for key, value in by_category.items()},
            "by_consumer": {str(key): value for key, value in by_consumer.items()},
            "by_consumer_status": {
                (str(consumer), str(status.value)): value
                for consumer, status, value in by_consumer_status
            },
            "total": int(bounds[0] or 0),
            "oldest": bounds[1],
            "newest": bounds[2],
            "payload_bytes": int(bounds[3] or 0),
            "replay_counts": {str(key.value): value for key, value in replay_counts.items()},
        }

    async def status_counts_by_consumer(
        self,
    ) -> list[tuple[str, DlqMessageStatus, int]]:
        rows = await self._session.execute(
            select(DlqMessage.consumer, DlqMessage.status, func.count()).group_by(
                DlqMessage.consumer, DlqMessage.status
            )
        )
        return [(str(consumer), status, int(count)) for consumer, status, count in rows.all()]

    async def oldest_unresolved_by_consumer(self) -> list[tuple[str, datetime | None]]:
        rows = await self._session.execute(
            select(DlqMessage.consumer, func.min(DlqMessage.quarantined_at))
            .where(
                DlqMessage.status.not_in((DlqMessageStatus.REPLAYED, DlqMessageStatus.DISCARDED))
            )
            .group_by(DlqMessage.consumer)
        )
        return [(str(consumer), oldest) for consumer, oldest in rows.all()]

    async def replay_status_counts(self) -> dict[DlqReplayStatus, int]:
        rows = await self._session.execute(
            select(DlqReplay.status, func.count()).group_by(DlqReplay.status)
        )
        return {status: int(count) for status, count in rows.all()}

    async def mark_replay_requested(self, message_id: UUID) -> None:
        await self._session.execute(
            update(DlqMessage)
            .where(
                DlqMessage.id == message_id,
                DlqMessage.status != DlqMessageStatus.DISCARDED,
            )
            .values(status=DlqMessageStatus.REPLAY_REQUESTED, updated_at=func.now())
            .execution_options(synchronize_session=False)
        )

    async def mark_replay_outcome(self, message_id: UUID, status: DlqMessageStatus) -> None:
        values: dict[str, Any] = {"status": status, "updated_at": func.now()}
        if status is DlqMessageStatus.REPLAYED:
            values["replay_count"] = DlqMessage.replay_count + 1
            values["last_replayed_at"] = func.now()
        await self._session.execute(
            update(DlqMessage)
            .where(DlqMessage.id == message_id)
            .values(**values)
            .execution_options(synchronize_session=False)
        )

    async def discard(
        self,
        message_id: UUID,
        *,
        actor_user_id: UUID | None,
        reason: str,
    ) -> None:
        await self._session.execute(
            update(DlqMessage)
            .where(DlqMessage.id == message_id)
            .values(
                status=DlqMessageStatus.DISCARDED,
                discarded_at=func.now(),
                discarded_by_user_id=actor_user_id,
                discard_reason=reason,
                payload=None,
                payload_stored=False,
                payload_purged_at=func.now(),
                updated_at=func.now(),
            )
            .execution_options(synchronize_session=False)
        )

    async def purge_expired_payloads(
        self,
        *,
        older_than: datetime,
        limit: int,
    ) -> int:
        active_replay = (
            select(DlqReplay.id)
            .where(
                DlqReplay.message_id == DlqMessage.id,
                DlqReplay.status.in_(
                    (
                        DlqReplayStatus.REQUESTED,
                        DlqReplayStatus.PUBLISHING,
                        DlqReplayStatus.PROCESSING,
                    )
                ),
            )
            .exists()
        )
        candidates = (
            select(DlqMessage.id)
            .where(
                DlqMessage.payload_stored.is_(True),
                DlqMessage.payload_purged_at.is_(None),
                DlqMessage.quarantined_at < older_than,
                ~active_replay,
            )
            .order_by(DlqMessage.quarantined_at)
            .limit(limit)
        )
        result = await self._session.execute(
            update(DlqMessage)
            .where(DlqMessage.id.in_(candidates))
            .values(
                payload=None,
                payload_stored=False,
                payload_purged_at=func.now(),
                updated_at=func.now(),
            )
            .execution_options(synchronize_session=False)
        )
        return int(getattr(result, "rowcount", 0) or 0)

    # ------------------------------------------------------------------
    # Replays
    # ------------------------------------------------------------------
    def add_replay(self, replay: DlqReplay) -> None:
        self._session.add(replay)

    async def get_replay(self, replay_id: UUID, *, for_update: bool = False) -> DlqReplay | None:
        statement = select(DlqReplay).where(DlqReplay.id == replay_id)
        if for_update:
            statement = statement.with_for_update()
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def replay_by_idempotency(
        self, message_id: UUID, idempotency_key: str
    ) -> DlqReplay | None:
        return (
            await self._session.execute(
                select(DlqReplay).where(
                    DlqReplay.message_id == message_id,
                    DlqReplay.idempotency_key == idempotency_key,
                )
            )
        ).scalar_one_or_none()

    async def active_replay(self, message_id: UUID) -> DlqReplay | None:
        return (
            await self._session.execute(
                select(DlqReplay).where(
                    DlqReplay.message_id == message_id,
                    DlqReplay.status.in_(
                        (
                            DlqReplayStatus.REQUESTED,
                            DlqReplayStatus.PUBLISHING,
                            DlqReplayStatus.PROCESSING,
                        )
                    ),
                )
            )
        ).scalar_one_or_none()

    async def list_replays(
        self,
        query: DlqReplayQuery,
        *,
        before: tuple[datetime, UUID] | None,
    ) -> tuple[list[DlqReplay], bool]:
        filters: list[ColumnElement[bool]] = []
        if query.message_id is not None:
            filters.append(DlqReplay.message_id == query.message_id)
        if query.status is not None:
            filters.append(DlqReplay.status == query.status)
        if before is not None:
            timestamp, replay_id = before
            filters.append(
                or_(
                    DlqReplay.created_at < timestamp,
                    and_(DlqReplay.created_at == timestamp, DlqReplay.id < replay_id),
                )
            )
        rows = list(
            (
                await self._session.execute(
                    select(DlqReplay)
                    .where(*filters)
                    .order_by(DlqReplay.created_at.desc(), DlqReplay.id.desc())
                    .limit(query.limit + 1)
                )
            )
            .scalars()
            .all()
        )
        has_more = len(rows) > query.limit
        return rows[: query.limit], has_more

    async def replays_for_message(self, message_id: UUID, *, limit: int = 20) -> list[DlqReplay]:
        return list(
            (
                await self._session.execute(
                    select(DlqReplay)
                    .where(DlqReplay.message_id == message_id)
                    .order_by(DlqReplay.created_at.desc(), DlqReplay.id.desc())
                    .limit(limit)
                )
            )
            .scalars()
            .all()
        )

    async def claim_publish(self, worker_id: str, lease_seconds: int) -> DlqReplay | None:
        """Claim a requested replay, or take over an expired publication."""
        result = await self._session.execute(
            select(DlqReplay)
            .where(
                or_(
                    and_(
                        DlqReplay.status == DlqReplayStatus.REQUESTED,
                        or_(
                            DlqReplay.not_before.is_(None),
                            DlqReplay.not_before <= func.now(),
                        ),
                    ),
                    and_(
                        DlqReplay.status == DlqReplayStatus.PUBLISHING,
                        DlqReplay.lease_expires_at < func.now(),
                    ),
                )
            )
            .order_by(DlqReplay.created_at, DlqReplay.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        replay = result.scalar_one_or_none()
        if replay is None:
            return None
        if replay.status is DlqReplayStatus.PUBLISHING:
            # Selected only because its lease already expired: a previous
            # worker stopped heartbeating (crash or partition).
            DLQ_REPLAY_LEASE_EXPIRATIONS.labels("publication").inc()
        replay.status = DlqReplayStatus.PUBLISHING
        replay.locked_by = worker_id
        replay.lease_expires_at = func.now() + timedelta(seconds=lease_seconds)
        replay.heartbeat_at = func.now()
        replay.attempts = replay.attempts + 1
        replay.not_before = None
        return replay

    async def claim_verify(self, worker_id: str, lease_seconds: int) -> DlqReplay | None:
        """Claim a published message whose downstream confirmation is pending."""
        result = await self._session.execute(
            select(DlqReplay)
            .where(
                DlqReplay.status == DlqReplayStatus.PROCESSING,
                or_(DlqReplay.not_before.is_(None), DlqReplay.not_before <= func.now()),
                or_(
                    DlqReplay.lease_expires_at.is_(None),
                    DlqReplay.lease_expires_at < func.now(),
                ),
            )
            .order_by(DlqReplay.not_before, DlqReplay.created_at)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        replay = result.scalar_one_or_none()
        if replay is None:
            return None
        if replay.lease_expires_at is not None:
            # A non-null lease that the claim could take over means the
            # verifier died between heartbeats.
            DLQ_REPLAY_LEASE_EXPIRATIONS.labels("verification").inc()
        replay.locked_by = worker_id
        replay.lease_expires_at = func.now() + timedelta(seconds=lease_seconds)
        replay.heartbeat_at = func.now()
        replay.attempts = replay.attempts + 1
        replay.not_before = None
        return replay

    def _fenced(self, replay_id: UUID, worker_id: str, attempt: int) -> ColumnElement[bool]:
        return and_(
            DlqReplay.id == replay_id,
            DlqReplay.locked_by == worker_id,
            DlqReplay.attempts == attempt,
        )

    async def heartbeat(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        lease_seconds: int,
        allowed_statuses: tuple[DlqReplayStatus, ...],
    ) -> bool:
        """Extend the lease and return ``cancel_requested``.

        Raises :class:`DlqLeaseLostError` when the fence no longer matches.
        """
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    self._fenced(replay_id, worker_id, attempt),
                    DlqReplay.status.in_(allowed_statuses),
                )
                .values(
                    lease_expires_at=func.now() + timedelta(seconds=lease_seconds),
                    heartbeat_at=func.now(),
                )
                .returning(DlqReplay.cancel_requested)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise DlqLeaseLostError("the DLQ replay is no longer owned by this worker")
        return bool(row[0])

    async def mark_published(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        status: DlqReplayStatus,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> bool:
        """Finish publication; return whether downstream confirmation is pending."""
        if status not in (DlqReplayStatus.PUBLISHED, DlqReplayStatus.COMPLETED):
            raise ValueError("mark_published requires published or completed")
        result = await self._session.execute(
            update(DlqReplay)
            .where(
                self._fenced(replay_id, worker_id, attempt),
                DlqReplay.status == DlqReplayStatus.PUBLISHING,
            )
            .values(
                status=status,
                published_at=func.now(),
                completed_at=func.now() if status is DlqReplayStatus.COMPLETED else None,
                finished_at=func.now(),
                locked_by=None,
                lease_expires_at=None,
                error_code=error_code,
                error_message=error_message[:500] if error_message else None,
                updated_at=func.now(),
            )
            .returning(DlqReplay.message_id)
            .execution_options(synchronize_session=False)
        )
        return result.first() is not None

    async def mark_processing(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        delay_seconds: float,
    ) -> None:
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    self._fenced(replay_id, worker_id, attempt),
                    DlqReplay.status == DlqReplayStatus.PUBLISHING,
                )
                .values(
                    status=DlqReplayStatus.PROCESSING,
                    published_at=func.now(),
                    not_before=func.now() + timedelta(seconds=delay_seconds),
                    locked_by=None,
                    lease_expires_at=None,
                    updated_at=func.now(),
                )
                .returning(DlqReplay.id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise DlqLeaseLostError("the DLQ replay is no longer owned by this worker")

    async def finish_verification(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        status: DlqReplayStatus,
        error_code: str | None = None,
        error_message: str | None = None,
        delay_seconds: float | None = None,
    ) -> None:
        values: dict[str, Any] = {
            "status": status,
            "locked_by": None,
            "lease_expires_at": None,
            "updated_at": func.now(),
            "error_code": error_code,
            "error_message": error_message[:500] if error_message else None,
        }
        if delay_seconds is not None:
            values["not_before"] = func.now() + timedelta(seconds=delay_seconds)
        if status.is_terminal:
            values["finished_at"] = func.now()
            values["not_before"] = None
        if status is DlqReplayStatus.COMPLETED:
            values["completed_at"] = func.now()
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    self._fenced(replay_id, worker_id, attempt),
                    DlqReplay.status == DlqReplayStatus.PROCESSING,
                )
                .values(**values)
                .returning(DlqReplay.message_id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise DlqLeaseLostError("the DLQ replay is no longer owned by this worker")

    async def fail(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        error_code: str,
        error_message: str,
        allowed_statuses: tuple[DlqReplayStatus, ...],
    ) -> UUID | None:
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    self._fenced(replay_id, worker_id, attempt),
                    DlqReplay.status.in_(allowed_statuses),
                )
                .values(
                    status=DlqReplayStatus.FAILED,
                    error_code=error_code,
                    error_message=error_message[:500],
                    finished_at=func.now(),
                    locked_by=None,
                    lease_expires_at=None,
                    updated_at=func.now(),
                )
                .returning(DlqReplay.message_id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        return None if row is None else row[0]

    async def requeue(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        delay_seconds: float,
        error_code: str | None,
        error_message: str | None,
    ) -> None:
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    self._fenced(replay_id, worker_id, attempt),
                    DlqReplay.status == DlqReplayStatus.PUBLISHING,
                )
                .values(
                    status=DlqReplayStatus.REQUESTED,
                    not_before=func.now() + timedelta(seconds=delay_seconds),
                    locked_by=None,
                    lease_expires_at=None,
                    error_code=error_code,
                    error_message=error_message[:500] if error_message else None,
                    updated_at=func.now(),
                )
                .returning(DlqReplay.id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise DlqLeaseLostError("the DLQ replay is no longer owned by this worker")

    async def mark_cancelled(
        self,
        replay_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        allowed_statuses: tuple[DlqReplayStatus, ...],
    ) -> UUID | None:
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    self._fenced(replay_id, worker_id, attempt),
                    DlqReplay.status.in_(allowed_statuses),
                )
                .values(
                    status=DlqReplayStatus.CANCELLED,
                    cancel_requested=True,
                    finished_at=func.now(),
                    locked_by=None,
                    lease_expires_at=None,
                    updated_at=func.now(),
                )
                .returning(DlqReplay.message_id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        return None if row is None else row[0]

    async def cancel_queued_or_flag(self, replay_id: UUID) -> UUID | None:
        """Cancel a queued replay, or flag an in-flight one for the worker.

        A publication already handed to the broker cannot be recalled; the
        worker does not claim otherwise. Processing/completed rows are rejected
        by the service before this method is reached.
        """
        row = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    DlqReplay.id == replay_id,
                    DlqReplay.status == DlqReplayStatus.REQUESTED,
                )
                .values(
                    status=DlqReplayStatus.CANCELLED,
                    cancel_requested=True,
                    finished_at=func.now(),
                    locked_by=None,
                    lease_expires_at=None,
                    updated_at=func.now(),
                )
                .returning(DlqReplay.message_id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is not None:
            return row[0]
        flagged = (
            await self._session.execute(
                update(DlqReplay)
                .where(
                    DlqReplay.id == replay_id,
                    DlqReplay.status == DlqReplayStatus.PUBLISHING,
                )
                .values(cancel_requested=True, updated_at=func.now())
                .returning(DlqReplay.message_id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        return None if flagged is None else flagged[0]


def _message_filters(query: DlqMessageQuery) -> list[ColumnElement[bool]]:
    filters: list[ColumnElement[bool]] = []
    if query.consumer is not None:
        filters.append(DlqMessage.consumer == query.consumer)
    if query.topic is not None:
        filters.append(DlqMessage.original_topic == query.topic)
    if query.group is not None:
        filters.append(DlqMessage.consumer_group == query.group)
    if query.event_id is not None:
        filters.append(DlqMessage.event_id == query.event_id)
    if query.failure_category is not None:
        filters.append(DlqMessage.failure_category == query.failure_category)
    if query.status is not None:
        filters.append(DlqMessage.status == query.status)
    if query.quarantined_from is not None:
        filters.append(DlqMessage.quarantined_at >= query.quarantined_from)
    if query.quarantined_to is not None:
        filters.append(DlqMessage.quarantined_at <= query.quarantined_to)
    return filters
