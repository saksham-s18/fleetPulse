"""Persistence queries for devices, driver pairings and maintenance."""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import ColumnElement, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.driver import Driver
from app.models.enums import DeviceStatus, MaintenanceStatus
from app.models.fleet import Device, DriverVehicleAssignment, MaintenanceRecord
from app.models.vehicle import Vehicle

type PairingRow = tuple[DriverVehicleAssignment, Vehicle, Driver]


_MAINTENANCE = select(MaintenanceRecord, Vehicle).join(
    Vehicle, Vehicle.id == MaintenanceRecord.vehicle_id
)


class PairingRepository:
    """Who usually drives which vehicle, now and in the past."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, pairing: DriverVehicleAssignment) -> None:
        self._session.add(pairing)

    async def lock_active(
        self, *, vehicle_id: UUID | None = None, driver_id: UUID | None = None
    ) -> DriverVehicleAssignment | None:
        """The open pairing of a vehicle or a driver, locked for closing it."""
        statement = (
            select(DriverVehicleAssignment)
            .where(DriverVehicleAssignment.ended_at.is_(None), *_subject(vehicle_id, driver_id))
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def active(
        self, *, vehicle_id: UUID | None = None, driver_id: UUID | None = None
    ) -> PairingRow | None:
        rows, _ = await self._rows(
            [DriverVehicleAssignment.ended_at.is_(None), *_subject(vehicle_id, driver_id)],
            offset=0,
            limit=1,
            count=False,
        )
        return rows[0] if rows else None

    async def history(
        self,
        *,
        vehicle_id: UUID | None = None,
        driver_id: UUID | None = None,
        offset: int,
        limit: int,
    ) -> tuple[list[PairingRow], int]:
        return await self._rows(_subject(vehicle_id, driver_id), offset=offset, limit=limit)

    async def _rows(
        self, filters: Sequence[ColumnElement[bool]], *, offset: int, limit: int, count: bool = True
    ) -> tuple[list[PairingRow], int]:
        total = 0
        if count:
            total = int(
                await self._session.scalar(
                    select(func.count()).select_from(DriverVehicleAssignment).where(*filters)
                )
                or 0
            )
        rows = await self._session.execute(
            select(DriverVehicleAssignment, Vehicle, Driver)
            .join(Vehicle, Vehicle.id == DriverVehicleAssignment.vehicle_id)
            .join(Driver, Driver.id == DriverVehicleAssignment.driver_id)
            .where(*filters)
            .order_by(DriverVehicleAssignment.assigned_at.desc(), DriverVehicleAssignment.id)
            .offset(offset)
            .limit(limit)
        )
        return [(row[0], row[1], row[2]) for row in rows], total


def _subject(vehicle_id: UUID | None, driver_id: UUID | None) -> list[ColumnElement[bool]]:
    if (vehicle_id is None) == (driver_id is None):
        raise ValueError("give exactly one of vehicle_id and driver_id")
    if vehicle_id is not None:
        return [DriverVehicleAssignment.vehicle_id == vehicle_id]
    return [DriverVehicleAssignment.driver_id == driver_id]


class MaintenanceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, record: MaintenanceRecord) -> None:
        self._session.add(record)

    async def get(self, record_id: UUID, *, for_update: bool = False) -> MaintenanceRecord | None:
        statement = select(MaintenanceRecord).where(MaintenanceRecord.id == record_id)
        if for_update:
            statement = statement.with_for_update().execution_options(populate_existing=True)
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def in_progress(self, vehicle_id: UUID) -> MaintenanceRecord | None:
        rows = await self._session.execute(
            select(MaintenanceRecord).where(
                MaintenanceRecord.vehicle_id == vehicle_id,
                MaintenanceRecord.status == MaintenanceStatus.IN_PROGRESS,
            )
        )
        return rows.scalar_one_or_none()

    async def next_scheduled(self, vehicle_id: UUID) -> MaintenanceRecord | None:
        rows = await self._session.execute(
            select(MaintenanceRecord)
            .where(
                MaintenanceRecord.vehicle_id == vehicle_id,
                MaintenanceRecord.status == MaintenanceStatus.SCHEDULED,
            )
            .order_by(
                MaintenanceRecord.scheduled_for.asc().nulls_last(),
                MaintenanceRecord.created_at,
                MaintenanceRecord.id,
            )
            .limit(1)
        )
        return rows.scalar_one_or_none()

    async def list_for_vehicle(
        self, vehicle_id: UUID, *, status: MaintenanceStatus | None, offset: int, limit: int
    ) -> tuple[list[MaintenanceRecord], int]:
        filters = [MaintenanceRecord.vehicle_id == vehicle_id]
        if status is not None:
            filters.append(MaintenanceRecord.status == status)
        total = await self._session.scalar(
            select(func.count()).select_from(MaintenanceRecord).where(*filters)
        )
        rows = await self._session.execute(
            select(MaintenanceRecord)
            .where(*filters)
            .order_by(MaintenanceRecord.created_at.desc(), MaintenanceRecord.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)

    async def with_vehicle(self, record_id: UUID) -> tuple[MaintenanceRecord, Vehicle] | None:
        rows = await self._session.execute(
            _MAINTENANCE.where(MaintenanceRecord.id == record_id).execution_options(
                populate_existing=True
            )
        )
        row = rows.one_or_none()
        return None if row is None else (row[0], row[1])

    async def list_page(
        self,
        filters: Sequence[ColumnElement[bool]],
        *,
        search: str | None,
        finished_first: bool,
        offset: int,
        limit: int,
    ) -> tuple[list[tuple[MaintenanceRecord, Vehicle]], int]:
        """Maintenance of the whole fleet with its vehicles."""
        conditions = list(filters)
        if search is not None:
            conditions.append(
                or_(
                    MaintenanceRecord.title.icontains(search, autoescape=True),
                    Vehicle.registration_number.icontains(search, autoescape=True),
                )
            )
        selected = _MAINTENANCE.where(*conditions)
        total = await self._session.scalar(
            selected.with_only_columns(func.count(), maintain_column_froms=True)
        )
        order = (
            MaintenanceRecord.finished_at.desc().nulls_last()
            if finished_first
            else MaintenanceRecord.scheduled_for.asc().nulls_last()
        )
        rows = await self._session.execute(
            selected.order_by(order, MaintenanceRecord.created_at, MaintenanceRecord.id)
            .offset(offset)
            .limit(limit)
        )
        return [(record, vehicle) for record, vehicle in rows], int(total or 0)

    async def count_each(self, **conditions: ColumnElement[bool]) -> dict[str, int]:
        """How many records meet each condition, counted in one pass."""
        row = (
            await self._session.execute(
                select(
                    *(
                        func.count().filter(condition).label(name)
                        for name, condition in conditions.items()
                    )
                )
                .select_from(MaintenanceRecord)
                .where(
                    MaintenanceRecord.status.in_(
                        [MaintenanceStatus.SCHEDULED, MaintenanceStatus.IN_PROGRESS]
                    )
                )
            )
        ).one()
        return {name: int(count) for name, count in row._mapping.items()}


class DeviceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, device: Device) -> None:
        self._session.add(device)

    async def get(self, device_id: UUID, *, for_update: bool = False) -> Device | None:
        statement = select(Device).where(Device.id == device_id)
        if for_update:
            statement = statement.with_for_update(key_share=True).execution_options(
                populate_existing=True
            )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def bound_to(self, vehicle_id: UUID) -> Device | None:
        rows = await self._session.execute(
            select(Device)
            .where(Device.vehicle_id == vehicle_id)
            .execution_options(populate_existing=True)
        )
        return rows.scalar_one_or_none()

    async def serial_number_exists(self, serial_number: str) -> bool:
        return (
            await self._session.scalar(
                select(Device.id).where(Device.serial_number == serial_number)
            )
        ) is not None

    async def list(
        self,
        *,
        status: DeviceStatus | None,
        vehicle_id: UUID | None,
        bound: bool | None,
        search: str | None,
        offset: int,
        limit: int,
    ) -> tuple[list[Device], int]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(Device.status == status)
        if vehicle_id is not None:
            filters.append(Device.vehicle_id == vehicle_id)
        if bound is not None:
            filters.append(Device.vehicle_id.is_not(None) if bound else Device.vehicle_id.is_(None))
        if search is not None:
            filters.append(
                or_(
                    Device.serial_number.icontains(search, autoescape=True),
                    Device.label.icontains(search, autoescape=True),
                    Device.model.icontains(search, autoescape=True),
                )
            )
        total = await self._session.scalar(select(func.count()).select_from(Device).where(*filters))
        rows = await self._session.execute(
            select(Device)
            .where(*filters)
            .order_by(Device.created_at.desc(), Device.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)


def later(*moments: datetime | None) -> datetime | None:
    """The latest of the given moments that exist."""
    return max((moment for moment in moments if moment is not None), default=None)
