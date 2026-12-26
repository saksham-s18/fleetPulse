"""Read-only GPS history business logic.

History is served exclusively from PostgreSQL; the Redis live-location
projection is intentionally not consulted. The service validates that the
referenced vehicle or shipment exists before running the telemetry queries.
"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError
from app.models.gps_telemetry import GpsTelemetry
from app.repositories.assignment import AssignmentRepository
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.shipment import ShipmentRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.common import Page
from app.schemas.gps_history import GpsHistoryQuery, GpsHistorySort, GpsTelemetryRead
from app.services.pagination import build_page


class GpsHistoryService:
    """Query durable GPS history for a vehicle or a shipment."""

    def __init__(self, session: AsyncSession) -> None:
        self._telemetry = GpsTelemetryRepository(session)
        self._vehicles = VehicleRepository(session)
        self._shipments = ShipmentRepository(session)
        self._assignments = AssignmentRepository(session)

    async def for_vehicle(
        self,
        vehicle_id: UUID,
        query: GpsHistoryQuery,
    ) -> Page[GpsTelemetryRead]:
        """Return a page of telemetry for an existing vehicle."""
        if await self._vehicles.get(vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")
        rows, total = await self._telemetry.list_for_vehicle(
            vehicle_id,
            start=query.from_,
            end=query.to,
            descending=query.sort == GpsHistorySort.DESC,
            offset=self._offset(query),
            limit=query.page_size,
        )
        return self._to_page(rows, total, query)

    async def for_shipment(
        self,
        shipment_id: UUID,
        query: GpsHistoryQuery,
    ) -> Page[GpsTelemetryRead]:
        """Return a page of telemetry for an existing shipment.

        That is what devices reported for it, and what the vehicles that carried it
        reported without naming a shipment.
        """
        if await self._shipments.get(shipment_id) is None:
            raise NotFoundError("Shipment not found.")
        rows, total = await self._telemetry.list_for_shipment(
            shipment_id,
            start=query.from_,
            end=query.to,
            descending=query.sort == GpsHistorySort.DESC,
            offset=self._offset(query),
            limit=query.page_size,
            carried=await self._assignments.carried_periods(shipment_id),
        )
        return self._to_page(rows, total, query)

    @staticmethod
    def _offset(query: GpsHistoryQuery) -> int:
        return (query.page - 1) * query.page_size

    @staticmethod
    def _to_page(
        rows: list[GpsTelemetry],
        total: int,
        query: GpsHistoryQuery,
    ) -> Page[GpsTelemetryRead]:
        items = [GpsTelemetryRead.model_validate(row) for row in rows]
        return build_page(items, total, query.page, query.page_size)
