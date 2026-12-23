"""Combined read models: a vehicle or driver at a glance, and activity histories.

Everything comes from PostgreSQL, so the answers do not depend on the Redis
live-location projection being complete.
"""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError
from app.models.gps_telemetry import GpsTelemetry
from app.models.user import AuditEvent
from app.repositories.assignment import AssignmentRepository
from app.repositories.audit import ActivitySubject, AuditFilters, AuditRepository
from app.repositories.driver import DriverRepository
from app.repositories.fleet import DeviceRepository, MaintenanceRepository, PairingRepository
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.common import Page
from app.schemas.device import DeviceRead
from app.schemas.driver import DriverRead
from app.schemas.fleet import (
    ActiveDelivery,
    ActivityRead,
    DriverOverview,
    LastPosition,
    MaintenanceOverview,
    MaintenanceRead,
    PairedDriver,
    PairedVehicle,
    VehicleOverview,
)
from app.schemas.vehicle import VehicleRead
from app.services.driver_license import LicensePolicy
from app.services.organizations import organization_settings
from app.services.pagination import build_page


def last_position(
    telemetry: GpsTelemetry | None, *, now: datetime, stale_after_seconds: int
) -> LastPosition | None:
    if telemetry is None:
        return None
    age = max(0.0, (now - telemetry.recorded_at).total_seconds())
    return LastPosition(
        latitude=float(telemetry.latitude),
        longitude=float(telemetry.longitude),
        speed_kmh=float(telemetry.speed_kmh),
        recorded_at=telemetry.recorded_at,
        received_at=telemetry.received_at,
        age_seconds=round(age, 1),
        is_stale=age > stale_after_seconds,
    )


class FleetOverviewService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._pairings = PairingRepository(session)
        self._assignments = AssignmentRepository(session)

    async def vehicle(self, vehicle_id: UUID) -> VehicleOverview:
        vehicle = await VehicleRepository(self._session).get(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        settings = await organization_settings(self._session, vehicle.organization_id)
        pairing = await self._pairings.active(vehicle_id=vehicle_id)
        device = await DeviceRepository(self._session).bound_to(vehicle_id)
        records = MaintenanceRepository(self._session)
        current = await records.in_progress(vehicle_id)
        upcoming = await records.next_scheduled(vehicle_id)
        delivery = await self._assignments.get_active_for_vehicle(vehicle_id)
        telemetry = await GpsTelemetryRepository(self._session).newest_valid(vehicle_id)
        return VehicleOverview(
            vehicle=VehicleRead.model_validate(vehicle),
            driver=PairedDriver.model_validate(pairing[2]) if pairing else None,
            device=DeviceRead.model_validate(device) if device else None,
            last_position=last_position(
                telemetry,
                now=datetime.now(UTC),
                stale_after_seconds=settings.gps_stale_after_seconds,
            ),
            maintenance=MaintenanceOverview(
                current=MaintenanceRead.model_validate(current) if current else None,
                next_scheduled=MaintenanceRead.model_validate(upcoming) if upcoming else None,
            ),
            active_delivery=ActiveDelivery.of(delivery) if delivery else None,
        )

    async def driver(self, driver_id: UUID) -> DriverOverview:
        driver = await DriverRepository(self._session).get(driver_id)
        if driver is None:
            raise NotFoundError("Driver not found.")
        policy = await LicensePolicy.current(self._session)
        pairing = await self._pairings.active(driver_id=driver_id)
        delivery = await self._assignments.get_active_for_driver(driver_id)
        return DriverOverview(
            driver=DriverRead.build(driver, policy.status(driver.license_expires_on)),
            vehicle=PairedVehicle.model_validate(pairing[1]) if pairing else None,
            active_delivery=ActiveDelivery.of(delivery) if delivery else None,
        )

    async def vehicle_activity(
        self, vehicle_id: UUID, *, page: int, page_size: int, include_credentials: bool
    ) -> Page[ActivityRead]:
        vehicle = await VehicleRepository(self._session).get(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        return await activity(
            self._session,
            ActivitySubject("vehicle", vehicle_id),
            vehicle.organization_id,
            page=page,
            page_size=page_size,
            include_credentials=include_credentials,
        )

    async def driver_activity(
        self, driver_id: UUID, *, page: int, page_size: int
    ) -> Page[ActivityRead]:
        driver = await DriverRepository(self._session).get(driver_id)
        if driver is None:
            raise NotFoundError("Driver not found.")
        return await activity(
            self._session,
            ActivitySubject("driver", driver_id),
            driver.organization_id,
            page=page,
            page_size=page_size,
        )


def _activity_read(event: AuditEvent, include_credentials: bool) -> ActivityRead:
    read = ActivityRead.model_validate(event)
    if not include_credentials:
        read.details = {key: value for key, value in read.details.items() if key != "key_id"}
        if read.actor_label is not None and read.actor_label.startswith("device:"):
            read.actor_label = "device"  # The full label names the credential.
    return read


async def activity(
    session: AsyncSession,
    subject: ActivitySubject,
    organization_id: UUID,
    *,
    page: int,
    page_size: int,
    include_credentials: bool = True,
) -> Page[ActivityRead]:
    """Audit events about ``subject``, which the caller has verified to be the organization's.

    Events recorded before organizations existed have no owner; they are
    included because they name exactly this resource.
    """
    events, total = await AuditRepository(session).list_page(
        AuditFilters(
            organization_id=organization_id,
            include_platform_events=True,
            subject=subject,
            exclude_resource_type=None if include_credentials else "device_credential",
        ),
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    return build_page(
        [_activity_read(event, include_credentials) for event in events], total, page, page_size
    )
