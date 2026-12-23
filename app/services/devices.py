"""Device registry: the physical units that report GPS.

A device is bound to at most one vehicle. Authentication is unchanged from
per-vehicle credentials (:mod:`app.services.device_credentials`); this service
decides when a device may have one:

- provisioning binds a device and issues its first credential in one
  transaction, so a half-provisioned device cannot exist;
- unbinding, disabling and retiring a device revoke its credentials in the
  same transaction. A device can therefore never keep reporting for a vehicle
  it was removed from;
- enabling a device does not revive credentials: a new one has to be issued.

Credentials issued for a vehicle before it had a registered device belong to
no device and are not touched by any of this.

Lock order: vehicle, then device, then credentials.
"""

from collections import defaultdict
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.enums import DeviceStatus, VehicleStatus
from app.models.fleet import Device
from app.models.vehicle import Vehicle
from app.repositories.audit import ActivitySubject, AuditRepository, FailureCount
from app.repositories.device_credential import DeviceCredentialRepository
from app.repositories.fleet import DeviceRepository, later
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.common import Page
from app.schemas.device import (
    Connectivity,
    DeviceCreate,
    DeviceGps,
    DeviceHealth,
    DeviceProvision,
    DeviceProvisioned,
    DeviceRead,
    DeviceUpdate,
    SuspiciousDevice,
)
from app.schemas.device_credential import (
    DeviceCredentialIssue,
    DeviceCredentialIssued,
    DeviceCredentialRead,
)
from app.schemas.fleet import ActivityRead
from app.schemas.organization import OrganizationSettings
from app.security.tenancy import insert_organization_id
from app.services.audit import AuditAction, AuditService
from app.services.device_credentials import DeviceCredentialService
from app.services.fleet_overview import activity, last_position
from app.services.organizations import organization_settings
from app.services.pagination import build_page
from app.services.transactions import commit_session

DEVICE_NOT_FOUND = "Device not found."
SUSPICION_WINDOW = timedelta(hours=24)


class DeviceService:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._devices = DeviceRepository(session)
        self._vehicles = VehicleRepository(session)
        self._credentials = DeviceCredentialRepository(session)
        self._credential_service = DeviceCredentialService(session, settings)
        self._audit = AuditService(session)

    # -- registry ------------------------------------------------------------

    async def register(self, data: DeviceCreate) -> DeviceRead:
        if await self._devices.serial_number_exists(data.serial_number):
            raise ConflictError("A device with this serial number already exists.")
        device = Device(id=uuid4(), **data.model_dump())
        self._devices.add(device)
        self._record(AuditAction.DEVICE_REGISTER, device, {"serial_number": device.serial_number})
        return await self._saved(device)

    async def search(
        self,
        *,
        page: int,
        page_size: int,
        status: DeviceStatus | None = None,
        vehicle_id: UUID | None = None,
        bound: bool | None = None,
        text: str | None = None,
    ) -> Page[DeviceRead]:
        devices, total = await self._devices.list(
            status=status,
            vehicle_id=vehicle_id,
            bound=bound,
            search=text,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return build_page(
            [DeviceRead.model_validate(device) for device in devices], total, page, page_size
        )

    async def get(self, device_id: UUID) -> DeviceRead:
        return DeviceRead.model_validate(await self._get(device_id))

    async def update(self, device_id: UUID, data: DeviceUpdate) -> DeviceRead:
        changes = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")
        device = await self._devices.get(device_id, for_update=True)
        if device is None:
            raise NotFoundError(DEVICE_NOT_FOUND)
        for field, value in changes.items():
            setattr(device, field, value)
        self._record(AuditAction.DEVICE_UPDATE, device, {"fields": sorted(changes)})
        return await self._saved(device)

    # -- binding -------------------------------------------------------------

    async def bind(self, device_id: UUID, vehicle_id: UUID) -> DeviceRead:
        device, _ = await self._bind(device_id, vehicle_id)
        return await self._saved(device)

    async def provision(
        self, device_id: UUID, data: DeviceProvision, *, credential_id: UUID | None = None
    ) -> DeviceProvisioned:
        """Bind the device and issue its credential, or do neither."""
        device, vehicle = await self._bind(device_id, data.vehicle_id)
        issued = await self._credential_service.issue_locked(
            vehicle,
            device,
            DeviceCredentialIssue(label=data.label, expires_in_days=data.expires_in_days),
            credential_id=credential_id,
        )
        await self._session.refresh(device)
        return DeviceProvisioned(device=DeviceRead.model_validate(device), credential=issued)

    async def unbind(self, device_id: UUID) -> DeviceRead:
        device = await self._lock(device_id)
        if device.vehicle_id is None:
            raise ConflictError("The device is not bound to a vehicle.")
        await self._unbind(device, "device unbound")
        return await self._saved(device)

    # -- status ----------------------------------------------------------------

    async def disable(self, device_id: UUID, reason: str) -> DeviceRead:
        device = await self._lock(device_id)
        if device.status != DeviceStatus.ACTIVE:
            raise ConflictError("Only an active device can be disabled.")
        await self._credential_service.revoke_for_device(device, "device disabled")
        device.status = DeviceStatus.DISABLED
        self._record(AuditAction.DEVICE_DISABLE, device, {"reason": reason})
        return await self._saved(device)

    async def enable(self, device_id: UUID) -> DeviceRead:
        device = await self._lock(device_id)
        if device.status != DeviceStatus.DISABLED:
            raise ConflictError("Only a disabled device can be enabled.")
        device.status = DeviceStatus.ACTIVE
        self._record(AuditAction.DEVICE_ENABLE, device)
        return await self._saved(device)

    async def retire(self, device_id: UUID) -> DeviceRead:
        device = await self._lock(device_id)
        if device.status == DeviceStatus.RETIRED:
            raise ConflictError("The device is already retired.")
        if device.vehicle_id is not None:
            await self._unbind(device, "device retired")
        device.status = DeviceStatus.RETIRED
        self._record(AuditAction.DEVICE_RETIRE, device)
        return await self._saved(device)

    # -- credentials -------------------------------------------------------------

    async def issue_credential(
        self, device_id: UUID, data: DeviceCredentialIssue, *, credential_id: UUID | None = None
    ) -> DeviceCredentialIssued:
        vehicle_id = (await self._get(device_id)).vehicle_id
        if vehicle_id is None:
            raise ConflictError("The device is not bound to a vehicle.")
        vehicle = await self._vehicles.lock(vehicle_id)
        device = await self._devices.get(device_id, for_update=True)
        if device is None or vehicle is None or device.vehicle_id != vehicle_id:
            raise ConflictError("The device was changed by another request; try again.")
        return await self._credential_service.issue_locked(
            vehicle, device, data, credential_id=credential_id
        )

    async def list_credentials(self, device_id: UUID) -> list[DeviceCredentialRead]:
        await self._get(device_id)
        now = datetime.now(UTC)
        return [
            DeviceCredentialRead.from_credential(item, now)
            for item in await self._credentials.list_for_device(device_id)
        ]

    # -- monitoring --------------------------------------------------------------

    async def health(self, device_id: UUID) -> DeviceHealth:
        device = await self._get(device_id)
        settings = await organization_settings(self._session, device.organization_id)
        now = datetime.now(UTC)
        credentials = await self._credentials.list_for_device(device_id)
        usable = [item for item in credentials if item.is_usable(now)]
        heard = later(*(item.last_used_at for item in credentials))
        position = None
        if device.vehicle_id is not None and device.bound_at is not None:
            telemetry = GpsTelemetryRepository(self._session)
            # What the vehicle sent before this device was fitted is not its doing.
            received = await telemetry.last_received_at(device.vehicle_id, since=device.bound_at)
            if received is not None:
                heard = later(heard, received)
                position = last_position(
                    await telemetry.newest_valid(device.vehicle_id, received_since=device.bound_at),
                    now=now,
                    stale_after_seconds=settings.gps_stale_after_seconds,
                )
        failures = await self._failures(
            device.organization_id, key_ids=[item.key_id for item in credentials], now=now
        )
        events = sum(failure.count for failure in failures)
        return DeviceHealth(
            device_id=device.id,
            status=device.status,
            vehicle_id=device.vehicle_id,
            connectivity=_connectivity(device, heard, settings, now),
            last_communication_at=heard,
            last_gps=DeviceGps.model_validate(position) if position else None,
            active_credentials=len(usable),
            credentials_valid_until=later(*(item.expires_at for item in usable)),
            suspicious_events_24h=events,
            suspicious=events >= settings.suspicious_auth_failure_threshold,
        )

    async def suspicious(self) -> list[SuspiciousDevice]:
        """Credentials of the organization with unusually many refused uses."""
        organization_id = insert_organization_id()
        settings = await organization_settings(self._session, organization_id)
        by_key: dict[str, list[FailureCount]] = defaultdict(list)
        for failure in await self._failures(organization_id, now=datetime.now(UTC)):
            by_key[failure.key_id].append(failure)
        flagged = {
            key_id: failures
            for key_id, failures in by_key.items()
            if sum(item.count for item in failures) >= settings.suspicious_auth_failure_threshold
        }
        credentials = await self._credentials.by_key_ids(list(flagged))
        found = [
            SuspiciousDevice(
                key_id=item.key_id,
                credential_id=item.id,
                device_id=item.device_id,
                vehicle_id=item.vehicle_id,
                event_count=sum(failure.count for failure in flagged[item.key_id]),
                reasons={failure.reason: failure.count for failure in flagged[item.key_id]},
                first_seen_at=min(failure.first_at for failure in flagged[item.key_id]),
                last_seen_at=max(failure.last_at for failure in flagged[item.key_id]),
            )
            for item in credentials
        ]
        return sorted(found, key=lambda entry: (-entry.event_count, entry.key_id))

    async def activity(
        self, device_id: UUID, *, page: int, page_size: int, include_credentials: bool
    ) -> Page[ActivityRead]:
        device = await self._get(device_id)
        return await activity(
            self._session,
            ActivitySubject("device", device_id),
            device.organization_id,
            page=page,
            page_size=page_size,
            include_credentials=include_credentials,
        )

    # -- helpers -----------------------------------------------------------------

    async def _failures(
        self, organization_id: UUID, *, now: datetime, key_ids: list[str] | None = None
    ) -> list[FailureCount]:
        if key_ids == []:
            return []
        return await AuditRepository(self._session).device_failures(
            organization_id, since=now - SUSPICION_WINDOW, key_ids=key_ids
        )

    async def _get(self, device_id: UUID) -> Device:
        device = await self._devices.get(device_id)
        if device is None:
            raise NotFoundError(DEVICE_NOT_FOUND)
        return device

    async def _lock(self, device_id: UUID) -> Device:
        """Lock the device's vehicle (if any), then the device."""
        vehicle_id = (await self._get(device_id)).vehicle_id
        if vehicle_id is not None:
            await self._vehicles.lock(vehicle_id)
        device = await self._devices.get(device_id, for_update=True)
        if device is None:
            raise NotFoundError(DEVICE_NOT_FOUND)
        if device.vehicle_id != vehicle_id:
            raise ConflictError("The device was changed by another request; try again.")
        return device

    async def _bind(self, device_id: UUID, vehicle_id: UUID) -> tuple[Device, Vehicle]:
        vehicle = await self._vehicles.lock(vehicle_id)
        device = await self._devices.get(device_id, for_update=True)
        if device is None:
            raise NotFoundError(DEVICE_NOT_FOUND)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        if device.status != DeviceStatus.ACTIVE:
            raise ConflictError("Only an active device can be bound to a vehicle.")
        if device.vehicle_id is not None:
            raise ConflictError("The device is already bound to a vehicle; unbind it first.")
        if vehicle.status == VehicleStatus.INACTIVE:
            raise ConflictError("The vehicle is inactive.")
        if await self._devices.bound_to(vehicle_id) is not None:
            raise ConflictError("The vehicle already has a device.")
        device.vehicle_id = vehicle_id
        device.bound_at = datetime.now(UTC)
        self._record(AuditAction.DEVICE_BIND, device, {"vehicle_id": str(vehicle_id)})
        return device, vehicle

    async def _unbind(self, device: Device, reason: str) -> None:
        await self._credential_service.revoke_for_device(device, reason)
        self._record(
            AuditAction.DEVICE_UNBIND,
            device,
            {"vehicle_id": str(device.vehicle_id), "reason": reason},
        )
        device.vehicle_id = None
        device.bound_at = None

    def _record(
        self, action: str, device: Device, details: dict[str, object] | None = None
    ) -> None:
        self._audit.record(action, resource_type="device", resource_id=device.id, details=details)

    async def _saved(self, device: Device) -> DeviceRead:
        await commit_session(self._session)
        await self._session.refresh(device)
        return DeviceRead.model_validate(device)


def _connectivity(
    device: Device, heard: datetime | None, settings: OrganizationSettings, now: datetime
) -> Connectivity:
    if device.vehicle_id is None:
        return Connectivity.UNBOUND
    if heard is None:
        return Connectivity.NEVER_CONNECTED
    silence = (now - heard).total_seconds()
    if silence > settings.device_offline_after_seconds:
        return Connectivity.OFFLINE
    if silence > settings.gps_stale_after_seconds:
        return Connectivity.STALE
    return Connectivity.ONLINE
