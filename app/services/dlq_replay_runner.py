"""Claim and execute controlled dead-letter replays.

One runner belongs to one worker process. Publication and downstream
confirmation are separate claims:

``requested`` -> (lease) ``publishing`` -> broker ack -> ``published``
                                         \\-> ``processing`` -> ``completed``

A Kafka acknowledgement can be ambiguous (the broker may have accepted the
record before the client timed out). Publication is therefore **at-least-once**
and safe only because the normal pipeline is idempotent by ``event_id``. No
exactly-once claim is made, and no global ordering is promised: the original
``vehicle_id`` key preserves per-vehicle order, not order across vehicles.
"""

from __future__ import annotations

import logging
import random
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context import correlation_scope
from app.infrastructure.kafka_dlq import (
    DlqPayloadFetchError,
    DlqPayloadUnavailableError,
    KafkaDlqPayloadReader,
    ReplayReceipt,
)
from app.models.dlq import DlqMessage
from app.models.enums import DlqMessageStatus, DlqReplayStatus
from app.observability.metrics import (
    DLQ_PAYLOADS_PURGED,
    DLQ_REPLAY_DURATION,
    DLQ_REPLAY_PUBLICATION_FAILURES,
    DLQ_REPLAYS,
    EVENT_TIME_REJECTIONS,
)
from app.observability.tracing import (
    context_from_traceparent,
    link_from_traceparent,
    start_span,
)
from app.repositories.dlq import DlqLeaseLostError, DlqRepository
from app.schemas.gps import GpsEvent
from app.services.audit import AuditAction, AuditService
from app.services.dlq_inspection import DlqInspectionService, publish_dlq_metrics
from app.services.event_time import (
    EventTimePolicy,
    configured_policy,
    trusted_received_at,
    utc_now,
)
from app.services.transactions import commit_session

logger = logging.getLogger(__name__)


class ReplayPublisher(Protocol):
    async def publish(
        self,
        *,
        topic: str,
        key: bytes,
        payload: bytes,
        correlation_id: str | None,
        dlq_message_id: UUID | None = None,
        replay_id: UUID | None = None,
        ingested_at: datetime | None = None,
    ) -> ReplayReceipt: ...


class ReplayCompletionVerifier(Protocol):
    """Optional downstream evidence that a replayed event was processed."""

    def supports(self, message: DlqMessage) -> bool: ...

    async def is_complete(self, session: AsyncSession, message: DlqMessage) -> bool: ...


class GpsTelemetryCompletionVerifier:
    """Confirm a GPS replay by finding its durable telemetry row."""

    def supports(self, message: DlqMessage) -> bool:
        return message.consumer == "gps" and message.event_id is not None

    async def is_complete(self, session: AsyncSession, message: DlqMessage) -> bool:
        from app.models.gps_telemetry import GpsTelemetry

        if message.event_id is None:  # pragma: no cover - guarded by supports
            return False
        return (
            await session.execute(
                select(GpsTelemetry.event_id).where(GpsTelemetry.event_id == message.event_id)
            )
        ).first() is not None


class DlqReplayRunner:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        publisher: ReplayPublisher,
        payload_reader: KafkaDlqPayloadReader | None,
        verifier: ReplayCompletionVerifier | None,
        worker_id: str,
        lease_seconds: int,
        max_attempts: int,
        backoff_seconds: float,
        backoff_max_seconds: float,
        confirmation_interval_seconds: float,
        confirmation_timeout_seconds: int,
        retention_days: int,
        should_stop: Callable[[], bool],
        random_source: Callable[[], float] = random.random,
        event_time_policy: EventTimePolicy | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._policy = event_time_policy if event_time_policy is not None else configured_policy()
        self._clock = clock
        self._publisher = publisher
        self._payload_reader = payload_reader
        self._verifier = verifier
        self._worker_id = worker_id
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._backoff_seconds = backoff_seconds
        self._backoff_max_seconds = backoff_max_seconds
        self._confirmation_interval = confirmation_interval_seconds
        self._confirmation_timeout = timedelta(seconds=confirmation_timeout_seconds)
        self._retention = timedelta(days=retention_days)
        self._should_stop = should_stop
        self._random = random_source

    def _backoff(self, attempt: int) -> float:
        base = min(
            self._backoff_seconds * (2 ** max(0, attempt - 1)),
            self._backoff_max_seconds,
        )
        # Full-ish jitter in [50%, 100%] avoids retry synchronisation between
        # workers without ever shortening the delay to zero.
        return float(base * (0.5 + self._random() / 2))

    async def run_next(self) -> bool:
        if await self._publish_next():
            return True
        return await self._verify_next()

    async def maintain(self) -> int:
        """Purge expired inline payloads, keeping every metadata row."""
        cutoff = datetime.now(UTC) - self._retention
        purged = 0
        async with self._session_factory() as session:
            repo = DlqRepository(session)
            await publish_dlq_metrics(session)
            while True:
                count = await repo.purge_expired_payloads(older_than=cutoff, limit=200)
                await commit_session(session)
                purged += count
                if count < 200:
                    break
        if purged:
            DLQ_PAYLOADS_PURGED.inc(purged)
            logger.info("Purged %d expired DLQ payload copies", purged)
        return purged

    # ------------------------------------------------------------------
    # Publication
    # ------------------------------------------------------------------
    async def _publish_next(self) -> bool:
        async with self._session_factory() as session:
            repo = DlqRepository(session)
            replay = await repo.claim_publish(self._worker_id, self._lease_seconds)
            if replay is None:
                return False
            replay_id = replay.id
            message_id = replay.message_id
            attempt = replay.attempts
            cancel_requested = replay.cancel_requested
            stored_correlation_id = replay.correlation_id
            stored_trace_parent = replay.trace_parent
            await commit_session(session)

            if cancel_requested:
                await self._cancel_claimed(session, repo, replay_id, message_id, attempt)
                return True

            message = await repo.get_message(message_id)
            if message is None:
                await self._fail(
                    session,
                    repo,
                    replay_id,
                    message_id=None,
                    attempt=attempt,
                    code="message_missing",
                    error="the registered message no longer exists",
                    allowed=(DlqReplayStatus.PUBLISHING,),
                )
                return True
            if message.status is DlqMessageStatus.DISCARDED:
                await self._fail(
                    session,
                    repo,
                    replay_id,
                    message_id=message.id,
                    attempt=attempt,
                    code="message_discarded",
                    error="the message was discarded",
                    allowed=(DlqReplayStatus.PUBLISHING,),
                )
                return True

            inspection = DlqInspectionService(session, payload_reader=self._payload_reader)
            try:
                payload = await inspection.resolve_payload(message)
            except DlqPayloadFetchError as exc:
                # The DLQ envelope exists but the broker could not serve it right
                # now: retry with backoff instead of declaring the payload lost.
                await self._retry_or_fail(
                    session,
                    repo,
                    replay_id=replay_id,
                    message_id=message.id,
                    attempt=attempt,
                    error=exc,
                )
                return True
            except DlqPayloadUnavailableError:
                await self._fail(
                    session,
                    repo,
                    replay_id,
                    message_id=message.id,
                    attempt=attempt,
                    code="payload_unavailable",
                    error="the payload is no longer available",
                    allowed=(DlqReplayStatus.PUBLISHING,),
                )
                return True

            try:
                event = GpsEvent.model_validate_json(payload)
            except ValidationError:
                await self._fail(
                    session,
                    repo,
                    replay_id,
                    message_id=message.id,
                    attempt=attempt,
                    code="invalid_payload",
                    error="the stored payload does not satisfy the GPS contract",
                    allowed=(DlqReplayStatus.PUBLISHING,),
                )
                return True

            # Re-validate event time against the *original* trusted receive
            # time, never the replay time: an event must not become valid just
            # because it waited in the DLQ. Rows registered before the column
            # existed fall back to the server-side first quarantine time.
            reference = trusted_received_at(
                message.original_ingested_at or message.quarantined_at, self._clock()
            )
            issue = self._policy.check_event(event, received_at=reference)
            if issue is not None:
                EVENT_TIME_REJECTIONS.labels("dlq_replay", issue.violation.value).inc()
                await self._fail(
                    session,
                    repo,
                    replay_id,
                    message_id=message.id,
                    attempt=attempt,
                    code=issue.violation.value,
                    error=issue.message,
                    allowed=(DlqReplayStatus.PUBLISHING,),
                )
                return True

            try:
                cancel_requested = await repo.heartbeat(
                    replay_id,
                    self._worker_id,
                    attempt,
                    lease_seconds=self._lease_seconds,
                    allowed_statuses=(DlqReplayStatus.PUBLISHING,),
                )
                await commit_session(session)
            except DlqLeaseLostError:
                await session.rollback()
                logger.warning("Lost the lease for DLQ replay %s before publication", replay_id)
                return True

            if cancel_requested:
                await self._cancel_claimed(session, repo, replay_id, message_id, attempt)
                return True
            if self._should_stop():
                await self._requeue(
                    session,
                    replay_id,
                    attempt,
                    delay=0.0,
                    code="worker_shutdown",
                    error="publication was deferred by a graceful shutdown",
                )
                return True

            # Re-bind the correlation id captured when the replay was requested
            # so the API request, the worker's log lines, the audit rows and the
            # re-published Kafka header can be tied together. A row created
            # before the field existed has no id; a deterministic fallback keeps
            # the trace joinable instead of inventing a per-attempt id.
            #
            # The span continues the trace of the API request that asked for the
            # replay (stored traceparent) and links to the trace in which the
            # message originally failed, so both are one click away.
            with (
                correlation_scope(
                    stored_correlation_id or f"dlq-replay-{replay_id}"
                ) as correlation_id,
                start_span(
                    "dlq.replay publish",
                    context=context_from_traceparent(stored_trace_parent),
                    links=[link_from_traceparent(message.trace_parent)],
                    attributes={
                        "fleetpulse.dlq.replay_id": str(replay_id),
                        "fleetpulse.dlq.message_id": str(message.id),
                        "fleetpulse.dlq.attempt": attempt,
                        "fleetpulse.event_id": str(event.event_id),
                        "messaging.consumer.group.name": message.consumer_group,
                    },
                ),
            ):
                started = datetime.now(UTC)
                try:
                    receipt = await self._publisher.publish(
                        topic=message.original_topic,
                        key=str(event.vehicle_id).encode("utf-8"),
                        payload=payload,
                        correlation_id=correlation_id,
                        dlq_message_id=message.id,
                        replay_id=replay_id,
                        ingested_at=reference,
                    )
                except Exception as exc:  # external broker boundary
                    # A DLQ replay publish failure is almost always transient
                    # (broker timeout). Validation and payload problems were
                    # classified above; anything else may be an ambiguous ack.
                    await self._retry_or_fail(
                        session,
                        repo,
                        replay_id=replay_id,
                        message_id=message.id,
                        attempt=attempt,
                        error=exc,
                    )
                    return True
                DLQ_REPLAY_DURATION.observe((datetime.now(UTC) - started).total_seconds())
                await self._published(session, repo, replay_id, message, attempt, receipt)
            return True

    async def _published(
        self,
        session: AsyncSession,
        repo: DlqRepository,
        replay_id: UUID,
        message: DlqMessage,
        attempt: int,
        receipt: ReplayReceipt,
    ) -> None:
        del receipt
        confirmed = False
        verification_supported = self._verifier is not None and self._verifier.supports(message)
        if verification_supported:
            try:
                assert self._verifier is not None
                confirmed = await self._verifier.is_complete(session, message)
            except SQLAlchemyError:
                confirmed = False
                logger.warning(
                    "Could not confirm downstream completion for DLQ replay %s; "
                    "leaving it in processing",
                    replay_id,
                )

        if confirmed:
            changed = await repo.mark_published(
                replay_id,
                self._worker_id,
                attempt,
                status=DlqReplayStatus.COMPLETED,
            )
            if not changed:
                await session.rollback()
                logger.warning("Lost the lease after publishing DLQ replay %s", replay_id)
                return
            await repo.mark_replay_outcome(message.id, DlqMessageStatus.REPLAYED)
            self._audit(session, AuditAction.DLQ_REPLAY_COMPLETED, replay_id, message.id)
            DLQ_REPLAYS.labels(DlqReplayStatus.COMPLETED.value).inc()
        elif verification_supported:
            try:
                await repo.mark_processing(
                    replay_id,
                    self._worker_id,
                    attempt,
                    delay_seconds=self._confirmation_interval,
                )
            except DlqLeaseLostError:
                await session.rollback()
                logger.warning("Lost the lease after publishing DLQ replay %s", replay_id)
                return
            await repo.mark_replay_outcome(message.id, DlqMessageStatus.REPLAYED)
            self._audit(session, AuditAction.DLQ_REPLAY_PUBLISHED, replay_id, message.id)
            DLQ_REPLAYS.labels(DlqReplayStatus.PROCESSING.value).inc()
        else:
            changed = await repo.mark_published(
                replay_id,
                self._worker_id,
                attempt,
                status=DlqReplayStatus.PUBLISHED,
            )
            if not changed:
                await session.rollback()
                logger.warning("Lost the lease after publishing DLQ replay %s", replay_id)
                return
            await repo.mark_replay_outcome(message.id, DlqMessageStatus.REPLAYED)
            self._audit(session, AuditAction.DLQ_REPLAY_PUBLISHED, replay_id, message.id)
            DLQ_REPLAYS.labels(DlqReplayStatus.PUBLISHED.value).inc()
        await commit_session(session)

    # ------------------------------------------------------------------
    # Confirmation
    # ------------------------------------------------------------------
    async def _verify_next(self) -> bool:
        async with self._session_factory() as session:
            repo = DlqRepository(session)
            replay = await repo.claim_verify(self._worker_id, self._lease_seconds)
            if replay is None:
                return False
            replay_id = replay.id
            attempt = replay.attempts
            published_at = replay.published_at
            await commit_session(session)

            message = await repo.get_message(replay.message_id)
            if message is None:
                await self._finish_verification(
                    session,
                    repo,
                    replay_id,
                    attempt,
                    status=DlqReplayStatus.PUBLISHED,
                    code="message_missing",
                    error="the registered message no longer exists",
                )
                return True
            if self._should_stop():
                await self._release_verification(session, repo, replay_id, attempt)
                return True

            # The original consumer group quarantined the replayed record again:
            # the replay failed downstream, whatever else the verifier sees.
            requarantined = await repo.requarantined_message(replay_id, message.consumer_group)
            if requarantined is not None:
                await self._finish_verification(
                    session,
                    repo,
                    replay_id,
                    attempt,
                    status=DlqReplayStatus.FAILED,
                    code="requarantined",
                    error=(
                        f"the replayed record failed again and was quarantined as DLQ "
                        f"message {requarantined}"
                    ),
                    message_id=message.id,
                    message_status=DlqMessageStatus.REPLAY_FAILED,
                )
                return True

            verifier = self._verifier
            if verifier is None or not verifier.supports(message):
                await self._finish_verification(
                    session,
                    repo,
                    replay_id,
                    attempt,
                    status=DlqReplayStatus.PUBLISHED,
                    code="confirmation_unavailable",
                    error="no downstream verifier supports this consumer",
                )
                return True

            deadline = (published_at or datetime.now(UTC)) + self._confirmation_timeout
            try:
                complete = await verifier.is_complete(session, message)
            except SQLAlchemyError:
                complete = False
                logger.warning("Downstream confirmation check failed for %s", replay_id)

            if complete:
                await self._finish_verification(
                    session,
                    repo,
                    replay_id,
                    attempt,
                    status=DlqReplayStatus.COMPLETED,
                    code=None,
                    error=None,
                )
            elif datetime.now(UTC) >= deadline:
                await self._finish_verification(
                    session,
                    repo,
                    replay_id,
                    attempt,
                    status=DlqReplayStatus.PUBLISHED,
                    code="confirmation_timeout",
                    error="delivery succeeded but downstream completion was not observed",
                )
            else:
                await self._release_verification(session, repo, replay_id, attempt)
            return True

    async def _finish_verification(
        self,
        session: AsyncSession,
        repo: DlqRepository,
        replay_id: UUID,
        attempt: int,
        *,
        status: DlqReplayStatus,
        code: str | None,
        error: str | None,
        message_id: UUID | None = None,
        message_status: DlqMessageStatus | None = None,
    ) -> None:
        try:
            await repo.finish_verification(
                replay_id,
                self._worker_id,
                attempt,
                status=status,
                error_code=code,
                error_message=error,
            )
            if message_id is not None and message_status is not None:
                await repo.mark_replay_outcome(message_id, message_status)
            if status is DlqReplayStatus.COMPLETED:
                action, outcome = AuditAction.DLQ_REPLAY_COMPLETED, "success"
            elif status is DlqReplayStatus.PUBLISHED:
                action, outcome = AuditAction.DLQ_REPLAY_PUBLISHED, "success"
            else:
                action, outcome = AuditAction.DLQ_REPLAY_FAILED, "failed"
            self._audit(
                session,
                action,
                replay_id,
                message_id,
                outcome=outcome,
                details={"error_code": code} if code else None,
            )
            await commit_session(session)
            DLQ_REPLAYS.labels(status.value).inc()
        except DlqLeaseLostError:
            await session.rollback()
            logger.warning("Lost the lease while confirming DLQ replay %s", replay_id)

    async def _release_verification(
        self,
        session: AsyncSession,
        repo: DlqRepository,
        replay_id: UUID,
        attempt: int,
    ) -> None:
        try:
            await repo.finish_verification(
                replay_id,
                self._worker_id,
                attempt,
                status=DlqReplayStatus.PROCESSING,
                delay_seconds=self._confirmation_interval,
            )
            await commit_session(session)
        except DlqLeaseLostError:
            await session.rollback()
            logger.warning("Lost the lease while releasing DLQ replay %s", replay_id)

    # ------------------------------------------------------------------
    # Failure helpers
    # ------------------------------------------------------------------
    async def _retry_or_fail(
        self,
        session: AsyncSession,
        repo: DlqRepository,
        *,
        replay_id: UUID,
        message_id: UUID,
        attempt: int,
        error: BaseException,
    ) -> None:
        name = type(error).__name__
        if attempt >= self._max_attempts:
            DLQ_REPLAY_PUBLICATION_FAILURES.labels("attempts_exhausted").inc()
            await self._fail(
                session,
                repo,
                replay_id,
                message_id=message_id,
                attempt=attempt,
                code="publication_attempts_exhausted",
                error=f"publication failed after {attempt} attempt(s) ({name})",
                allowed=(DlqReplayStatus.PUBLISHING,),
            )
            return
        DLQ_REPLAY_PUBLICATION_FAILURES.labels("transient").inc()
        await self._requeue(
            session,
            replay_id,
            attempt,
            delay=self._backoff(attempt),
            code="publication_transient_failure",
            error=f"publication failed ({name}); retry scheduled",
        )

    async def _requeue(
        self,
        session: AsyncSession,
        replay_id: UUID,
        attempt: int,
        *,
        delay: float,
        code: str,
        error: str,
    ) -> None:
        repo = DlqRepository(session)
        try:
            await repo.requeue(
                replay_id,
                self._worker_id,
                attempt,
                delay_seconds=delay,
                error_code=code,
                error_message=error,
            )
            await commit_session(session)
        except DlqLeaseLostError:
            await session.rollback()
            logger.warning("Lost the lease while requeueing DLQ replay %s", replay_id)

    async def _fail(
        self,
        session: AsyncSession,
        repo: DlqRepository,
        replay_id: UUID,
        *,
        message_id: UUID | None,
        attempt: int,
        code: str,
        error: str,
        allowed: tuple[DlqReplayStatus, ...],
    ) -> None:
        try:
            failed_message = await repo.fail(
                replay_id,
                self._worker_id,
                attempt,
                error_code=code,
                error_message=error,
                allowed_statuses=allowed,
            )
            if failed_message is None:
                await session.rollback()
                logger.warning("Lost the lease while failing DLQ replay %s", replay_id)
                return
            await repo.mark_replay_outcome(failed_message, DlqMessageStatus.REPLAY_FAILED)
            self._audit(
                session,
                AuditAction.DLQ_REPLAY_FAILED,
                replay_id,
                message_id,
                outcome="failed",
                details={"error_code": code, "attempts": attempt},
            )
            await commit_session(session)
            DLQ_REPLAYS.labels(DlqReplayStatus.FAILED.value).inc()
            DLQ_REPLAY_PUBLICATION_FAILURES.labels(code).inc()
            logger.warning(
                "DLQ replay %s failed permanently (%s) for message %s",
                replay_id,
                code,
                message_id,
            )
        except DlqLeaseLostError:
            await session.rollback()
            logger.warning("Lost the lease while failing DLQ replay %s", replay_id)

    async def _cancel_claimed(
        self,
        session: AsyncSession,
        repo: DlqRepository,
        replay_id: UUID,
        message_id: UUID,
        attempt: int,
    ) -> None:
        try:
            cancelled_message = await repo.mark_cancelled(
                replay_id,
                self._worker_id,
                attempt,
                allowed_statuses=(DlqReplayStatus.PUBLISHING,),
            )
            if cancelled_message is None:
                await session.rollback()
                logger.warning("Lost the lease while cancelling DLQ replay %s", replay_id)
                return
            await repo.mark_replay_outcome(cancelled_message, DlqMessageStatus.REGISTERED)
            self._audit(
                session,
                AuditAction.DLQ_REPLAY_CANCEL,
                replay_id,
                message_id,
                details={"previous_status": DlqReplayStatus.PUBLISHING.value},
            )
            await commit_session(session)
            DLQ_REPLAYS.labels(DlqReplayStatus.CANCELLED.value).inc()
        except DlqLeaseLostError:
            await session.rollback()
            logger.warning("Lost the lease while cancelling DLQ replay %s", replay_id)

    def _audit(
        self,
        session: AsyncSession,
        action: str,
        replay_id: UUID,
        message_id: UUID | None,
        *,
        outcome: str = "success",
        details: dict[str, object] | None = None,
    ) -> None:
        payload: dict[str, object] = {"worker": self._worker_id}
        payload.update(details or {})
        AuditService(session).record(
            action,
            resource_type="dlq_replay",
            resource_id=replay_id,
            outcome=outcome,
            details=payload,
            actor_label=f"worker:{self._worker_id}",
        )
        if message_id is not None and message_id != replay_id:
            AuditService(session).record(
                action,
                resource_type="dlq_message",
                resource_id=message_id,
                outcome=outcome,
                details=payload,
                actor_label=f"worker:{self._worker_id}",
            )
