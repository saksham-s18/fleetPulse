"""Vehicle assignment persistence queries."""

from collections.abc import Sequence
from datetime import datetime
from typing import NamedTuple
from uuid import UUID

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute, selectinload
from sqlalchemy.sql.elements import ColumnElement

from app.models.enums import ShipmentStatus
from app.models.shipment import Shipment
from app.models.status_change import StatusChange
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment


class CarriedPeriod(NamedTuple):
    """From ``start`` until just before ``end`` a vehicle was on its way with a shipment."""

    vehicle_id: UUID
    start: datetime
    end: datetime | None


class AssignmentRepository:
    """Reusable database queries for assignment history."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(
        self,
        assignment_id: UUID,
        *,
        with_relations: bool = True,
        for_update: bool = False,
    ) -> VehicleAssignment | None:
        query = select(VehicleAssignment).where(VehicleAssignment.id == assignment_id)
        if with_relations:
            query = query.options(
                selectinload(VehicleAssignment.vehicle),
                selectinload(VehicleAssignment.driver),
                selectinload(VehicleAssignment.shipment),
            ).execution_options(populate_existing=True)
        if for_update:
            query = query.with_for_update()
        result = await self._session.execute(query)
        return result.scalar_one_or_none()

    async def list(
        self,
        *,
        vehicle_id: UUID | None,
        driver_id: UUID | None,
        shipment_id: UUID | None,
        active: bool | None,
        offset: int,
        limit: int,
    ) -> tuple[list[VehicleAssignment], int]:
        filters: list[ColumnElement[bool]] = []
        if vehicle_id is not None:
            filters.append(VehicleAssignment.vehicle_id == vehicle_id)
        if driver_id is not None:
            filters.append(VehicleAssignment.driver_id == driver_id)
        if shipment_id is not None:
            filters.append(VehicleAssignment.shipment_id == shipment_id)
        if active is True:
            filters.append(VehicleAssignment.ended_at.is_(None))
        elif active is False:
            filters.append(VehicleAssignment.ended_at.is_not(None))

        total = await self._session.scalar(
            select(func.count()).select_from(VehicleAssignment).where(*filters)
        )
        result = await self._session.execute(
            select(VehicleAssignment)
            .where(*filters)
            .options(
                selectinload(VehicleAssignment.vehicle),
                selectinload(VehicleAssignment.driver),
                selectinload(VehicleAssignment.shipment),
            )
            .order_by(VehicleAssignment.assigned_at.desc(), VehicleAssignment.id)
            .offset(offset)
            .limit(limit)
        )
        return list(result.scalars().all()), int(total or 0)

    async def get_active_for_vehicle(self, vehicle_id: UUID) -> VehicleAssignment | None:
        """Return the vehicle's current assignment, if any.

        The partial unique index ``uq_vehicle_assignments_active_vehicle``
        guarantees at most one active row per vehicle.
        """
        result = await self._session.execute(
            select(VehicleAssignment).where(
                VehicleAssignment.vehicle_id == vehicle_id,
                VehicleAssignment.ended_at.is_(None),
            )
        )
        return result.scalar_one_or_none()

    async def get_active_for_driver(self, driver_id: UUID) -> VehicleAssignment | None:
        """Return the driver's current assignment, if any (at most one, as above)."""
        result = await self._session.execute(
            select(VehicleAssignment).where(
                VehicleAssignment.driver_id == driver_id,
                VehicleAssignment.ended_at.is_(None),
            )
        )
        return result.scalar_one_or_none()

    async def has_active_for_vehicle(self, vehicle_id: UUID) -> bool:
        return await self._has_active(VehicleAssignment.vehicle_id, vehicle_id)

    async def has_active_for_driver(self, driver_id: UUID) -> bool:
        return await self._has_active(VehicleAssignment.driver_id, driver_id)

    async def has_active_for_shipment(self, shipment_id: UUID) -> bool:
        return await self._has_active(VehicleAssignment.shipment_id, shipment_id)

    async def carried_periods(self, shipment_id: UUID) -> Sequence[CarriedPeriod]:
        """Which vehicles were on their way with the shipment, and when."""
        started_at = await self._session.scalar(
            select(func.min(StatusChange.changed_at)).where(
                StatusChange.shipment_id == shipment_id,
                StatusChange.to_status == ShipmentStatus.IN_TRANSIT.value,
            )
        )
        if started_at is None:
            return []
        rows = await self._session.execute(
            select(
                VehicleAssignment.vehicle_id,
                func.greatest(VehicleAssignment.assigned_at, started_at).label("start"),
                VehicleAssignment.ended_at,
            )
            .where(
                VehicleAssignment.shipment_id == shipment_id,
                or_(VehicleAssignment.ended_at.is_(None), VehicleAssignment.ended_at > started_at),
            )
            .order_by(VehicleAssignment.assigned_at)
        )
        return [CarriedPeriod(row.vehicle_id, row.start, row.ended_at) for row in rows]

    async def vehicle_carried_shipment(
        self, vehicle_id: UUID, shipment_id: UUID, *, at: datetime
    ) -> bool:
        """Whether one organization owns both and an assignment of them had not ended ``at``.

        There is no lower bound: devices upload positions they buffered before
        the assignment was entered.
        """
        result = await self._session.scalar(
            select(VehicleAssignment.id)
            .join(Vehicle, Vehicle.id == VehicleAssignment.vehicle_id)
            .join(
                Shipment,
                and_(
                    Shipment.id == VehicleAssignment.shipment_id,
                    Shipment.organization_id == Vehicle.organization_id,
                ),
            )
            .where(
                VehicleAssignment.vehicle_id == vehicle_id,
                VehicleAssignment.shipment_id == shipment_id,
                or_(VehicleAssignment.ended_at.is_(None), VehicleAssignment.ended_at >= at),
            )
            .limit(1)
        )
        return result is not None

    async def _has_active(
        self,
        column: InstrumentedAttribute[UUID],
        value: UUID,
    ) -> bool:
        result = await self._session.scalar(
            select(VehicleAssignment.id)
            .where(column == value, VehicleAssignment.ended_at.is_(None))
            .limit(1)
        )
        return result is not None

    def add(self, assignment: VehicleAssignment) -> None:
        self._session.add(assignment)
