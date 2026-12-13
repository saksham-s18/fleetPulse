"""GPS handler that persists telemetry before updating Redis.

The required processing order is PostgreSQL first, Redis second. A PostgreSQL
failure aborts before the live projection is touched. A Redis failure after the
durable commit is retried by the consumer; the next attempt observes a
PostgreSQL duplicate and still repairs the projection.
"""

import logging

from app.observability.tracing import SpanKind, start_span
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import (
    GpsEventHandler,
    GpsHandlerError,
    GpsHandlerResult,
)
from app.services.gps_telemetry import GpsTelemetryService, GpsTelemetryUnavailableError

logger = logging.getLogger(__name__)


class DurableGpsEventHandler:
    """Persist to PostgreSQL, then project the same event into Redis."""

    def __init__(
        self,
        telemetry: GpsTelemetryService,
        live_location: GpsEventHandler,
    ) -> None:
        self._telemetry = telemetry
        self._live_location = live_location

    async def handle(self, event: GpsEvent) -> GpsHandlerResult:
        """Persist first, then update the live projection.

        Raises :class:`GpsHandlerError` with ``failure_kind="postgres"`` when
        the durable write fails, or preserves the live-location failure kind
        while carrying the telemetry outcome when Redis fails afterwards.
        """
        try:
            with start_span(
                "INSERT gps_telemetry",
                kind=SpanKind.CLIENT,
                attributes={
                    "db.system.name": "postgresql",
                    "db.operation.name": "INSERT",
                    "db.collection.name": "gps_telemetry",
                    "fleetpulse.event_id": str(event.event_id),
                },
            ) as span:
                telemetry_outcome = await self._telemetry.persist(event)
                span.set_attribute("fleetpulse.telemetry_outcome", telemetry_outcome.value)
        except GpsTelemetryUnavailableError as exc:
            raise GpsHandlerError(
                "telemetry persistence is unavailable",
                failure_kind="postgres",
            ) from exc

        try:
            with start_span(
                "live_location apply",
                kind=SpanKind.CLIENT,
                attributes={
                    "db.system.name": "redis",
                    "fleetpulse.event_id": str(event.event_id),
                },
            ):
                result = await self._live_location.handle(event)
        except Exception as exc:  # preserve the durable outcome across retries
            failure_kind = exc.failure_kind if isinstance(exc, GpsHandlerError) else "handler"
            message = str(exc) if isinstance(exc, GpsHandlerError) else type(exc).__name__
            logger.warning(
                "Live-location projection failed after telemetry %s for event %s (%s)",
                telemetry_outcome.value,
                event.event_id,
                failure_kind,
            )
            raise GpsHandlerError(
                message,
                failure_kind=failure_kind,
                telemetry_outcome=telemetry_outcome,
            ) from exc

        if result is None:
            raise GpsHandlerError(
                "live-location handler returned no result",
                failure_kind="handler",
                telemetry_outcome=telemetry_outcome,
            )

        logger.debug(
            "GPS event %s persisted (%s) and projected (%s)",
            event.event_id,
            telemetry_outcome.value,
            result.outcome.value,
        )
        return GpsHandlerResult(
            outcome=result.outcome,
            telemetry_outcome=telemetry_outcome,
        )
