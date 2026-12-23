"""Vehicle business logic."""

from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.enums import FuelType, VehicleStatus
from app.models.vehicle import Vehicle
from app.repositories.assignment import AssignmentRepository
from app.repositories.fleet import MaintenanceRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.common import Page
from app.schemas.vehicle import VehicleCreate, VehicleRead, VehicleUpdate
from app.services.audit import AuditAction, AuditService
from app.services.driver_pairing import DriverPairingService
from app.services.pagination import build_page
from app.services.transactions import commit_session


class VehicleService:
    """Create, query and update vehicles."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._vehicles = VehicleRepository(session)
        self._audit = AuditService(session)

    async def create(self, data: VehicleCreate) -> VehicleRead:
        await self._ensure_unique(data.registration_number, data.device_id)
        vehicle = Vehicle(
            id=uuid4(),
            **data.model_dump(),
        )
        self._vehicles.add(vehicle)
        self._audit.record(
            AuditAction.VEHICLE_CREATE,
            resource_type="vehicle",
            resource_id=vehicle.id,
            details={"registration_number": vehicle.registration_number},
        )
        await commit_session(self._session)
        await self._session.refresh(vehicle)
        return VehicleRead.model_validate(vehicle)

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        status: VehicleStatus | None = None,
        vehicle_type: str | None = None,
        fuel_type: FuelType | None = None,
        min_capacity_kg: float | None = None,
        has_driver: bool | None = None,
        has_device: bool | None = None,
        search: str | None = None,
    ) -> Page[VehicleRead]:
        offset = (page - 1) * page_size
        vehicles, total = await self._vehicles.list(
            status=status,
            vehicle_type=vehicle_type,
            fuel_type=fuel_type,
            min_capacity_kg=min_capacity_kg,
            has_driver=has_driver,
            has_device=has_device,
            search=search,
            offset=offset,
            limit=page_size,
        )
        items = [VehicleRead.model_validate(vehicle) for vehicle in vehicles]
        return build_page(items, total, page, page_size)

    async def get(self, vehicle_id: UUID) -> VehicleRead:
        vehicle = await self._get_entity(vehicle_id)
        return VehicleRead.model_validate(vehicle)

    async def update(self, vehicle_id: UUID, data: VehicleUpdate) -> VehicleRead:
        vehicle = await self._lock_entity(vehicle_id)
        changes: dict[str, Any] = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")

        for field in ("registration_number", "vehicle_type", "status"):
            if field in changes and changes[field] is None:
                raise BadRequestError(f"'{field}' cannot be null.")

        if "registration_number" in changes:
            await self._ensure_registration_available(str(changes["registration_number"]), vehicle)
        if "device_id" in changes and changes["device_id"] is not None:
            await self._ensure_device_available(str(changes["device_id"]), vehicle)

        if "status" in changes:
            await self._before_status(vehicle, changes["status"])
        for field, value in changes.items():
            setattr(vehicle, field, value)

        self._audit.record(
            AuditAction.VEHICLE_UPDATE,
            resource_type="vehicle",
            resource_id=vehicle.id,
            details={"fields": sorted(changes)},
        )
        await commit_session(self._session)
        await self._session.refresh(vehicle)
        return VehicleRead.model_validate(vehicle)

    async def update_status(self, vehicle_id: UUID, status: VehicleStatus) -> VehicleRead:
        vehicle = await self._lock_entity(vehicle_id)
        await self._before_status(vehicle, status)
        vehicle.status = status
        self._audit.record(
            AuditAction.VEHICLE_STATUS,
            resource_type="vehicle",
            resource_id=vehicle.id,
            details={"status": status.value},
        )
        await commit_session(self._session)
        await self._session.refresh(vehicle)
        return VehicleRead.model_validate(vehicle)

    async def deactivate(self, vehicle_id: UUID) -> VehicleRead:
        """Take the vehicle out of service; refused during a delivery.

        Its history and its device binding are kept: a parked or stolen vehicle
        should still be found.
        """
        vehicle = await self._lock_entity(vehicle_id)
        if vehicle.status == VehicleStatus.INACTIVE:
            raise ConflictError("The vehicle is already inactive.")
        if await AssignmentRepository(self._session).has_active_for_vehicle(vehicle_id):
            raise ConflictError("The vehicle has an active assignment; end it first.")
        await self._before_status(vehicle, VehicleStatus.INACTIVE)
        vehicle.status = VehicleStatus.INACTIVE
        self._audit.record(
            AuditAction.VEHICLE_DEACTIVATE, resource_type="vehicle", resource_id=vehicle.id
        )
        await commit_session(self._session)
        await self._session.refresh(vehicle)
        return VehicleRead.model_validate(vehicle)

    async def _before_status(self, vehicle: Vehicle, status: VehicleStatus) -> None:
        """Keep maintenance and driver pairing consistent with a new status."""
        if status == VehicleStatus.ACTIVE and (
            await MaintenanceRepository(self._session).in_progress(vehicle.id) is not None
        ):
            raise ConflictError(
                "Maintenance is in progress; complete or cancel it to reactivate the vehicle."
            )
        if status == VehicleStatus.INACTIVE:
            await DriverPairingService(self._session).close_open(
                vehicle_id=vehicle.id, reason="vehicle_deactivated"
            )

    async def _lock_entity(self, vehicle_id: UUID) -> Vehicle:
        vehicle = await self._vehicles.lock(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        return vehicle

    async def _get_entity(self, vehicle_id: UUID) -> Vehicle:
        vehicle = await self._vehicles.get(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        return vehicle

    async def _ensure_unique(
        self,
        registration_number: str,
        device_id: str | None,
    ) -> None:
        if await self._vehicles.get_by_registration_number(registration_number) is not None:
            raise ConflictError("A vehicle with this registration number already exists.")
        if device_id is not None and await self._vehicles.get_by_device_id(device_id) is not None:
            raise ConflictError("A vehicle with this device id already exists.")

    async def _ensure_registration_available(
        self,
        registration_number: str,
        vehicle: Vehicle,
    ) -> None:
        existing = await self._vehicles.get_by_registration_number(registration_number)
        if existing is not None and existing.id != vehicle.id:
            raise ConflictError("A vehicle with this registration number already exists.")

    async def _ensure_device_available(self, device_id: str, vehicle: Vehicle) -> None:
        existing = await self._vehicles.get_by_device_id(device_id)
        if existing is not None and existing.id != vehicle.id:
            raise ConflictError("A vehicle with this device id already exists.")
