"""PostgreSQL persistence for durable GPS telemetry.

The repository deliberately uses PostgreSQL's ``INSERT ... ON CONFLICT DO
NOTHING`` instead of catching a duplicate-key exception: a conflict leaves the
transaction usable, so the consumer can continue and still repair Redis.
"""

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.gps_telemetry import GpsTelemetry
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome


class GpsTelemetryRepository:
    """Idempotent insert operations for the ``gps_telemetry`` table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_if_absent(self, event: GpsEvent) -> GpsTelemetryOutcome:
        """Insert ``event`` unless its ``event_id`` already exists.

        The contract field ``speed_kmph`` is mapped explicitly onto the
        database column ``speed_kmh``. ``received_at`` is intentionally omitted
        so PostgreSQL's server-side default records the ingestion time.
        """
        statement = (
            insert(GpsTelemetry)
            .values(
                event_id=event.event_id,
                vehicle_id=event.vehicle_id,
                shipment_id=event.shipment_id,
                latitude=event.latitude,
                longitude=event.longitude,
                speed_kmh=event.speed_kmph,
                heading=event.heading,
                recorded_at=event.recorded_at,
                schema_version=event.schema_version,
            )
            .on_conflict_do_nothing(index_elements=[GpsTelemetry.event_id])
            .returning(GpsTelemetry.event_id)
        )
        result = await self._session.execute(statement)
        if result.scalar_one_or_none() is None:
            return GpsTelemetryOutcome.DUPLICATE
        return GpsTelemetryOutcome.INSERTED
