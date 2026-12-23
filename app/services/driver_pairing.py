"""Standing driver-vehicle pairings: who usually drives which vehicle.

A vehicle has at most one driver and a driver at most one vehicle; partial
unique indexes guarantee it. Pairings are closed, never deleted.

Lock order, shared with deliveries, maintenance and devices:
vehicle, then driver, then the pairing.
"""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ConflictError, NotFoundError
from app.models.enums import DriverStatus, VehicleStatus
from app.models.fleet import DriverVehicleAssignment
from app.repositories.driver import DriverRepository
from app.repositories.fleet import PairingRepository, PairingRow
from app.repositories.vehicle import VehicleRepository
from app.schemas.common import Page
from app.schemas.fleet import PairingRead
from app.services.audit import AuditAction, AuditService
from app.services.driver_license import is_expired
from app.services.pagination import build_page
from app.services.transactions import commit_session, flush_session


def pairing_read(row: PairingRow) -> PairingRead:
    pairing, vehicle, driver = row
    return PairingRead.model_validate(
        {
            "id": pairing.id,
            "vehicle": vehicle,
            "driver": driver,
            "assigned_at": pairing.assigned_at,
            "ended_at": pairing.ended_at,
            "end_reason": pairing.end_reason,
        }
    )


class DriverPairingService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._pairings = PairingRepository(session)
        self._vehicles = VehicleRepository(session)
        self._drivers = DriverRepository(session)
        self._audit = AuditService(session)

    async def assign(self, vehicle_id: UUID, driver_id: UUID) -> PairingRead:
        """Make ``driver_id`` the vehicle's driver, replacing the current one."""
        vehicle = await self._vehicles.lock(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        driver = await self._drivers.lock(driver_id)
        if driver is None:
            raise NotFoundError("Driver not found.")
        current = await self._pairings.lock_active(vehicle_id=vehicle_id)
        if current is not None and current.driver_id == driver_id:
            return pairing_read((current, vehicle, driver))
        if vehicle.status == VehicleStatus.INACTIVE:
            raise ConflictError("The vehicle is inactive and cannot be given a driver.")
        if driver.status != DriverStatus.ACTIVE:
            raise ConflictError("The driver is not active and cannot be given a vehicle.")
        if is_expired(driver):
            raise ConflictError("The driver's license has expired.")
        if await self._pairings.lock_active(driver_id=driver_id) is not None:
            raise ConflictError("The driver already has a vehicle.")

        if current is not None:
            self._close(current, "replaced")
            # The partial unique index allows the new row only once this one is closed.
            await flush_session(self._session)
        pairing = DriverVehicleAssignment(
            id=uuid4(),
            organization_id=vehicle.organization_id,
            vehicle_id=vehicle_id,
            driver_id=driver_id,
            assigned_at=datetime.now(UTC),
        )
        self._pairings.add(pairing)
        self._audit.record(
            AuditAction.DRIVER_VEHICLE_ASSIGN,
            resource_type="driver_vehicle_assignment",
            resource_id=pairing.id,
            details={"vehicle_id": str(vehicle_id), "driver_id": str(driver_id)},
        )
        await commit_session(self._session)
        return pairing_read((pairing, vehicle, driver))

    async def release(self, vehicle_id: UUID) -> None:
        if await self._vehicles.lock(vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")
        if not await self.close_open(vehicle_id=vehicle_id, reason="released"):
            raise NotFoundError("The vehicle has no driver.")
        await commit_session(self._session)

    async def close_open(
        self, *, vehicle_id: UUID | None = None, driver_id: UUID | None = None, reason: str
    ) -> bool:
        """Close the open pairing in the caller's transaction, if there is one."""
        pairing = await self._pairings.lock_active(vehicle_id=vehicle_id, driver_id=driver_id)
        if pairing is None:
            return False
        self._close(pairing, reason)
        return True

    async def vehicle_history(
        self, vehicle_id: UUID, *, page: int, page_size: int
    ) -> Page[PairingRead]:
        if await self._vehicles.get(vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")
        rows, total = await self._pairings.history(
            vehicle_id=vehicle_id, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page([pairing_read(row) for row in rows], total, page, page_size)

    async def driver_history(
        self, driver_id: UUID, *, page: int, page_size: int
    ) -> Page[PairingRead]:
        if await self._drivers.get(driver_id) is None:
            raise NotFoundError("Driver not found.")
        rows, total = await self._pairings.history(
            driver_id=driver_id, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page([pairing_read(row) for row in rows], total, page, page_size)

    def _close(self, pairing: DriverVehicleAssignment, reason: str) -> None:
        pairing.ended_at = max(datetime.now(UTC), pairing.assigned_at)
        pairing.end_reason = reason
        self._audit.record(
            AuditAction.DRIVER_VEHICLE_RELEASE,
            resource_type="driver_vehicle_assignment",
            resource_id=pairing.id,
            details={
                "vehicle_id": str(pairing.vehicle_id),
                "driver_id": str(pairing.driver_id),
                "reason": reason,
            },
        )
