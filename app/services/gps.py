"""GPS event ingestion business rules.

Events are validated against the fleet domain — the vehicle must exist and
be active, and an optional shipment must sit on the vehicle's current active
assignment — and are then published to Kafka through the
:class:`~app.services.gps_publisher.GpsEventPublisher` protocol.

Ordering matters: publication happens only after every validation rule
passes, and ``202 Accepted`` is returned only once the broker acknowledges
the event. A delivery failure maps to ``503`` so a rejected publish can
never look successful.

GPS events are still not persisted in PostgreSQL, so the acknowledgement
keeps ``persisted: false``.
"""

import logging
from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import (
    ConflictError,
    InvalidEventError,
    NotFoundError,
    ServiceUnavailableError,
)
from app.models.enums import VehicleStatus
from app.observability.metrics import EVENT_TIME_REJECTIONS, GPS_INGEST
from app.repositories.assignment import AssignmentRepository
from app.repositories.shipment import ShipmentRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.gps import GpsEvent, GpsIngestAck
from app.services.event_time import (
    EventTimePolicy,
    EventTimeViolation,
    configured_policy,
    utc_now,
)
from app.services.gps_publisher import GpsEventPublisher, GpsPublishError

logger = logging.getLogger(__name__)


class GpsIngestService:
    """Validate GPS events and publish them to the ingestion pipeline."""

    def __init__(
        self,
        session: AsyncSession,
        publisher: GpsEventPublisher,
        *,
        event_time_policy: EventTimePolicy | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session = session
        self._publisher = publisher
        self._policy = event_time_policy if event_time_policy is not None else configured_policy()
        self._clock = clock
        self._vehicles = VehicleRepository(session)
        self._shipments = ShipmentRepository(session)
        self._assignments = AssignmentRepository(session)

    async def ingest(self, event: GpsEvent) -> GpsIngestAck:
        try:
            ack = await self._ingest(event)
        except (NotFoundError, ConflictError, InvalidEventError):
            GPS_INGEST.labels("rejected").inc()
            raise
        except ServiceUnavailableError:
            GPS_INGEST.labels("unavailable").inc()
            raise
        GPS_INGEST.labels("accepted").inc()
        return ack

    async def _ingest(self, event: GpsEvent) -> GpsIngestAck:
        # The receive time is the server clock, never a value from the payload.
        # Checked first: an implausible event is invalid whoever sent it.
        issue = self._policy.check_event(event, received_at=self._clock())
        if issue is not None:
            EVENT_TIME_REJECTIONS.labels("api", issue.violation.value).inc()
            logger.info(
                "Rejected GPS event %s for vehicle %s (%s)",
                event.event_id,
                event.vehicle_id,
                issue.violation.value,
            )
            raise InvalidEventError(
                issue.message,
                details=[
                    {
                        "location": [
                            "body",
                            "recorded_at"
                            if issue.violation is EventTimeViolation.FUTURE_TIMESTAMP
                            else "speed_kmph",
                        ],
                        "message": issue.message,
                        "type": issue.violation.value,
                    }
                ],
            )

        vehicle = await self._vehicles.get(event.vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        if vehicle.status != VehicleStatus.ACTIVE:
            raise ConflictError("Vehicle is not active and cannot report GPS events.")

        if event.shipment_id is not None:
            await self._validate_shipment(event.vehicle_id, event.shipment_id)

        await self._publish(event)

        logger.info(
            "Accepted GPS event %s for vehicle %s (published, not persisted)",
            event.event_id,
            event.vehicle_id,
        )
        return GpsIngestAck(
            event_id=event.event_id,
            vehicle_id=event.vehicle_id,
            shipment_id=event.shipment_id,
        )

    async def _validate_shipment(self, vehicle_id: UUID, shipment_id: UUID) -> None:
        shipment = await self._shipments.get(shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")

        assignment = await self._assignments.get_active_for_vehicle(vehicle_id)
        if assignment is None or assignment.shipment_id != shipment_id:
            raise ConflictError("Shipment is not on the vehicle's active assignment.")

    async def _publish(self, event: GpsEvent) -> None:
        """Hand the validated event to the publisher; never hide failures."""
        try:
            await self._publisher.publish(event)
        except GpsPublishError as exc:
            # Log the event id and exception type only: broker addresses and
            # raw client errors must not reach API clients.
            logger.warning(
                "GPS event %s was not accepted (%s)",
                event.event_id,
                type(exc).__name__,
            )
            raise ServiceUnavailableError(
                "GPS event delivery is unavailable; the event was not accepted."
            ) from exc
