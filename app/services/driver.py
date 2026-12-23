"""Driver business logic."""

from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.driver import Driver
from app.models.enums import DriverAvailability, DriverStatus, LicenseStatus
from app.repositories.assignment import AssignmentRepository
from app.repositories.driver import DriverRepository
from app.schemas.common import Page
from app.schemas.driver import DriverCreate, DriverRead, DriverUpdate
from app.services.audit import AuditAction, AuditService
from app.services.driver_license import LicensePolicy
from app.services.driver_pairing import DriverPairingService
from app.services.pagination import build_page
from app.services.transactions import commit_session


class DriverService:
    """Create, query and update drivers."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._drivers = DriverRepository(session)
        self._audit = AuditService(session)

    async def create(self, data: DriverCreate) -> DriverRead:
        await self._ensure_unique(data.license_number, data.phone)
        driver = Driver(
            id=uuid4(),
            **data.model_dump(),
        )
        self._drivers.add(driver)
        self._audit.record(
            AuditAction.DRIVER_CREATE,
            resource_type="driver",
            resource_id=driver.id,
            details={"license_number": driver.license_number},
        )
        return await self._saved(driver)

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        status: DriverStatus | None = None,
        availability: DriverAvailability | None = None,
        license_status: LicenseStatus | None = None,
        search: str | None = None,
    ) -> Page[DriverRead]:
        offset = (page - 1) * page_size
        policy = await LicensePolicy.current(self._session)
        drivers, total = await self._drivers.list(
            status=status,
            availability=availability,
            license_filter=policy.clause(license_status) if license_status is not None else None,
            search=search,
            offset=offset,
            limit=page_size,
        )
        items = [
            DriverRead.build(driver, policy.status(driver.license_expires_on)) for driver in drivers
        ]
        return build_page(items, total, page, page_size)

    async def get(self, driver_id: UUID) -> DriverRead:
        driver = await self._get_entity(driver_id)
        policy = await LicensePolicy.current(self._session)
        return DriverRead.build(driver, policy.status(driver.license_expires_on))

    async def update(self, driver_id: UUID, data: DriverUpdate) -> DriverRead:
        driver = await self._lock_entity(driver_id)
        changes: dict[str, Any] = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")

        for field in ("full_name", "license_number", "status", "availability"):
            if field in changes and changes[field] is None:
                raise BadRequestError(f"'{field}' cannot be null.")

        if "license_number" in changes:
            await self._ensure_license_available(str(changes["license_number"]), driver)
        if "phone" in changes and changes["phone"] is not None:
            await self._ensure_phone_available(str(changes["phone"]), driver)

        if changes.get("status") == DriverStatus.INACTIVE:
            await self._end_pairing(driver_id)
        for field, value in changes.items():
            setattr(driver, field, value)

        self._audit.record(
            AuditAction.DRIVER_UPDATE,
            resource_type="driver",
            resource_id=driver.id,
            details={"fields": sorted(changes)},
        )
        return await self._saved(driver)

    async def update_status(self, driver_id: UUID, status: DriverStatus) -> DriverRead:
        driver = await self._lock_entity(driver_id)
        if status == DriverStatus.INACTIVE:
            await self._end_pairing(driver_id)
        driver.status = status
        self._audit.record(
            AuditAction.DRIVER_STATUS,
            resource_type="driver",
            resource_id=driver.id,
            details={"status": status.value},
        )
        return await self._saved(driver)

    async def set_availability(
        self, driver_id: UUID, availability: DriverAvailability
    ) -> DriverRead:
        """A driver who is not available gets no new deliveries; a running one continues."""
        driver = await self._lock_entity(driver_id)
        driver.availability = availability
        self._audit.record(
            AuditAction.DRIVER_AVAILABILITY,
            resource_type="driver",
            resource_id=driver.id,
            details={"availability": availability.value},
        )
        return await self._saved(driver)

    async def deactivate(self, driver_id: UUID) -> DriverRead:
        """Take the driver out of service; refused during a delivery."""
        driver = await self._lock_entity(driver_id)
        if driver.status == DriverStatus.INACTIVE:
            raise ConflictError("The driver is already inactive.")
        if await AssignmentRepository(self._session).has_active_for_driver(driver_id):
            raise ConflictError("The driver has an active assignment; end it first.")
        await self._end_pairing(driver_id)
        driver.status = DriverStatus.INACTIVE
        self._audit.record(
            AuditAction.DRIVER_DEACTIVATE, resource_type="driver", resource_id=driver.id
        )
        return await self._saved(driver)

    async def _end_pairing(self, driver_id: UUID) -> None:
        await DriverPairingService(self._session).close_open(
            driver_id=driver_id, reason="driver_deactivated"
        )

    async def _saved(self, driver: Driver) -> DriverRead:
        await commit_session(self._session)
        await self._session.refresh(driver)
        policy = await LicensePolicy.current(self._session)
        return DriverRead.build(driver, policy.status(driver.license_expires_on))

    async def _lock_entity(self, driver_id: UUID) -> Driver:
        driver = await self._drivers.lock(driver_id)
        if driver is None:
            raise NotFoundError("Driver not found.")
        return driver

    async def _get_entity(self, driver_id: UUID) -> Driver:
        driver = await self._drivers.get(driver_id)
        if driver is None:
            raise NotFoundError("Driver not found.")
        return driver

    async def _ensure_unique(self, license_number: str, phone: str | None) -> None:
        if await self._drivers.get_by_license_number(license_number) is not None:
            raise ConflictError("A driver with this license number already exists.")
        if phone is not None and await self._drivers.get_by_phone(phone) is not None:
            raise ConflictError("A driver with this phone number already exists.")

    async def _ensure_license_available(self, license_number: str, driver: Driver) -> None:
        existing = await self._drivers.get_by_license_number(license_number)
        if existing is not None and existing.id != driver.id:
            raise ConflictError("A driver with this license number already exists.")

    async def _ensure_phone_available(self, phone: str, driver: Driver) -> None:
        existing = await self._drivers.get_by_phone(phone)
        if existing is not None and existing.id != driver.id:
            raise ConflictError("A driver with this phone number already exists.")
