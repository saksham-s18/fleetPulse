"""Which shipment a consumed GPS event may be attributed to.

The API refuses an event whose shipment is not on the vehicle's active
assignment, but a direct Kafka producer never passes the API. The workers
therefore decide for themselves, from PostgreSQL alone: the vehicle's persisted
organization is the tenant, and a declared shipment must belong to it and must
have been assigned to that vehicle.

The consumer runs later than the API, so the assignment need not be active any
more: it is enough that it had not ended when the position was recorded (device
clocks may run ahead by the configured skew). Lag, retries and replays therefore
never lose an event the API accepted.

A violation is permanent. The event is dead-lettered at once and nothing of it
is stored, projected or evaluated.
"""

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.assignment import AssignmentRepository
from app.schemas.gps import GpsEvent
from app.services.event_time import configured_policy
from app.services.gps_consumer import INVALID_SHIPMENT, GpsEventRejectedError


async def ensure_shipment_association(session: AsyncSession, event: GpsEvent) -> None:
    """Raise :class:`GpsEventRejectedError` unless the event may name its shipment."""
    if event.shipment_id is None:
        return
    if not await AssignmentRepository(session).vehicle_carried_shipment(
        event.vehicle_id,
        event.shipment_id,
        at=event.recorded_at - configured_policy().max_future_skew,
    ):
        # The same words for a foreign, an unassigned and a missing shipment.
        raise GpsEventRejectedError(INVALID_SHIPMENT, "the shipment is not assigned to the vehicle")


class ShipmentAssociationGuard:
    """The same check in a transaction of its own, for the evaluation worker."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def check(self, event: GpsEvent) -> None:
        if event.shipment_id is None:
            return
        async with self._session_factory() as session:
            await ensure_shipment_association(session, event)
