"""Durable GPS telemetry persistence service.

PostgreSQL is the source of truth for historical GPS observations. This
service owns one shared session factory per worker process, commits before
reporting success, and translates database failures into a retryable error so
the Kafka offset is never advanced past an unpersisted event.
"""

import logging

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.shipment_association import ensure_shipment_association

logger = logging.getLogger(__name__)


class GpsTelemetryUnavailableError(Exception):
    """Raised when a GPS event cannot be committed to PostgreSQL.

    Messages stay safe for logs: no database URL, credentials or driver
    internals. The original exception is retained only as a cause.
    """


class GpsTelemetryService:
    """Persist GPS events idempotently through a shared session factory."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def persist(self, event: GpsEvent) -> GpsTelemetryOutcome:
        """Insert ``event`` and commit before returning its durable outcome.

        Repeated delivery of the same ``event_id`` returns
        :attr:`~app.schemas.gps.GpsTelemetryOutcome.DUPLICATE` without raising.
        Any database failure rolls the transaction back and raises
        :class:`GpsTelemetryUnavailableError` so the caller can retry. An event
        that names a shipment its vehicle does not carry raises
        :class:`~app.services.gps_consumer.GpsEventRejectedError` and is not stored.
        """
        try:
            async with self._session_factory() as session:
                try:
                    await ensure_shipment_association(session, event)
                    outcome = await GpsTelemetryRepository(session).insert_if_absent(event)
                    await session.commit()
                except (SQLAlchemyError, OSError, TimeoutError):
                    await session.rollback()
                    raise
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.warning(
                "GPS telemetry persistence failed for event %s (vehicle %s, %s)",
                event.event_id,
                event.vehicle_id,
                type(exc).__name__,
            )
            raise GpsTelemetryUnavailableError("telemetry persistence is unavailable") from exc

        logger.debug(
            "GPS telemetry %s for event %s (vehicle %s)",
            outcome.value,
            event.event_id,
            event.vehicle_id,
        )
        return outcome
