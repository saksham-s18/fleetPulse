"""GPS handler of the evaluation worker: geofences and route deviation.

The evaluation worker is a Kafka consumer group of its own. It never touches
Redis and never writes telemetry; its only effects are geofence state and
alerts in PostgreSQL, and every one of them is idempotent for a redelivered
event (see :mod:`app.services.geofence_evaluation` and
:mod:`app.services.route_deviation`). Kafka's at-least-once delivery therefore
produces at most one alert per confirmed transition, without any claim of
exactly-once processing.

A database failure is raised as a retryable :class:`GpsHandlerError` of kind
``postgres``; after the configured attempts the consumer service dead-letters
the message to the evaluation DLQ, so a poison event cannot block the group.
"""

import logging
from typing import Protocol

from sqlalchemy.exc import SQLAlchemyError

from app.schemas.gps import GpsEvent
from app.services.geofence_evaluation import EvaluationResult
from app.services.gps_consumer import GpsHandlerError, GpsHandlerOutcome, GpsHandlerResult
from app.services.route_deviation import DeviationResult

logger = logging.getLogger(__name__)


class GeofenceEvaluating(Protocol):
    async def evaluate(self, event: GpsEvent) -> EvaluationResult: ...


class DeviationEvaluating(Protocol):
    async def evaluate(self, event: GpsEvent) -> DeviationResult: ...


class EvaluationGpsEventHandler:
    """Run geofence and route-deviation evaluation for one GPS event."""

    def __init__(
        self,
        geofences: GeofenceEvaluating,
        deviations: DeviationEvaluating | None = None,
    ) -> None:
        self._geofences = geofences
        self._deviations = deviations

    async def handle(self, event: GpsEvent) -> GpsHandlerResult:
        try:
            geofence_result = await self._geofences.evaluate(event)
            if self._deviations is not None:
                await self._deviations.evaluate(event)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            # Only the exception type is exposed: driver messages may carry
            # connection details and must not reach logs or the DLQ.
            raise GpsHandlerError(
                f"evaluation database failure ({type(exc).__name__})",
                failure_kind="postgres",
            ) from exc
        return GpsHandlerResult(outcome=_outcome(geofence_result))


def _outcome(result: EvaluationResult) -> GpsHandlerOutcome:
    if result.evaluated == 0 and result.duplicates > 0 and result.out_of_order == 0:
        return GpsHandlerOutcome.DUPLICATE
    if result.evaluated == 0 and result.out_of_order > 0:
        return GpsHandlerOutcome.STALE
    return GpsHandlerOutcome.APPLIED
