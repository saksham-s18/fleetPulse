"""Vehicle persistence queries."""

from uuid import UUID

from sqlalchemy import exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.enums import FuelType, VehicleStatus
from app.models.fleet import Device, DriverVehicleAssignment
from app.models.vehicle import Vehicle


class VehicleRepository:
    """Reusable database queries for vehicles."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, vehicle_id: UUID) -> Vehicle | None:
        return await self._session.get(Vehicle, vehicle_id)

    async def lock(self, vehicle_id: UUID) -> Vehicle | None:
        """The current row, locked against other changes of the vehicle.

        ``NO KEY UPDATE``: telemetry and other rows referencing the vehicle
        can still be inserted meanwhile.
        """
        statement = (
            select(Vehicle)
            .where(Vehicle.id == vehicle_id)
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def lock_shared(self, vehicle_id: UUID) -> Vehicle | None:
        """The current row, which stays as it is until the transaction ends.

        For creating rows that depend on the vehicle's state: excludes
        :meth:`lock`, not other shared locks.
        """
        statement = (
            select(Vehicle)
            .where(Vehicle.id == vehicle_id)
            .with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def ids(self, only: UUID | None = None) -> frozenset[UUID]:
        """The current organization's vehicles, or just ``only`` if it is one of them."""
        statement = select(Vehicle.id)
        if only is not None:
            statement = statement.where(Vehicle.id == only)
        return frozenset(await self._session.scalars(statement))

    async def get_by_registration_number(self, registration_number: str) -> Vehicle | None:
        result = await self._session.execute(
            select(Vehicle).where(Vehicle.registration_number == registration_number)
        )
        return result.scalar_one_or_none()

    async def get_by_device_id(self, device_id: str) -> Vehicle | None:
        result = await self._session.execute(select(Vehicle).where(Vehicle.device_id == device_id))
        return result.scalar_one_or_none()

    async def list(
        self,
        *,
        status: VehicleStatus | None,
        vehicle_type: str | None,
        fuel_type: FuelType | None = None,
        min_capacity_kg: float | None = None,
        has_driver: bool | None = None,
        has_device: bool | None = None,
        search: str | None = None,
        offset: int,
        limit: int,
    ) -> tuple[list[Vehicle], int]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(Vehicle.status == status)
        if vehicle_type is not None:
            filters.append(func.lower(Vehicle.vehicle_type) == vehicle_type.lower())
        if fuel_type is not None:
            filters.append(Vehicle.fuel_type == fuel_type)
        if min_capacity_kg is not None:
            filters.append(Vehicle.capacity_kg >= min_capacity_kg)
        if has_driver is not None:
            paired = exists().where(
                DriverVehicleAssignment.vehicle_id == Vehicle.id,
                DriverVehicleAssignment.ended_at.is_(None),
            )
            filters.append(paired if has_driver else ~paired)
        if has_device is not None:
            fitted = exists().where(Device.vehicle_id == Vehicle.id)
            filters.append(fitted if has_device else ~fitted)
        if search is not None:
            filters.append(Vehicle.registration_number.icontains(search, autoescape=True))

        total = await self._session.scalar(
            select(func.count()).select_from(Vehicle).where(*filters)
        )
        result = await self._session.execute(
            select(Vehicle)
            .where(*filters)
            .order_by(Vehicle.created_at.desc(), Vehicle.id)
            .offset(offset)
            .limit(limit)
        )
        return list(result.scalars().all()), int(total or 0)

    def add(self, vehicle: Vehicle) -> None:
        self._session.add(vehicle)
