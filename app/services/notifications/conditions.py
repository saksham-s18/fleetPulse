"""Events that nobody causes: they become true because time passes.

A sweep looks, organization by organization, for devices that went silent,
credentials that are refused unusually often, maintenance that is due and
licences that expire, and records each finding in ``intelligence_events``. The
event's ``dedupe_key`` names the *occurrence* (this maintenance at this date,
this licence with this expiry, this silence), so repeating a sweep, or running
it on several workers, records nothing twice.

Conditions that began long ago (:data:`LOOKBACK`) are history, not news: the
first sweep of an old installation must not announce years of it.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    ColumnElement,
    String,
    cast,
    exists,
    extract,
    func,
    literal,
    select,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import InstrumentedAttribute

from app.core.config import Settings
from app.models.alert import Alert
from app.models.device_credential import DeviceCredential
from app.models.driver import Driver
from app.models.enums import (
    AlertType,
    DeviceStatus,
    DriverStatus,
    LicenseStatus,
    MaintenanceStatus,
    OrganizationStatus,
    VehicleStatus,
)
from app.models.fleet import Device, MaintenanceRecord
from app.models.gps_telemetry import GpsTelemetry
from app.models.intelligence import IntelligenceEvent
from app.models.organization import Organization
from app.models.vehicle import Vehicle
from app.repositories.audit import AuditRepository
from app.schemas.organization import OrganizationSettings
from app.security.tenancy import tenant_scope
from app.services.driver_license import LicensePolicy, utc_today
from app.services.intelligence import events as ev
from app.services.intelligence.events import EventType, record_event
from app.services.organizations import settings_of

logger = logging.getLogger(__name__)

LOOKBACK = timedelta(days=30)
#: Longer than the organization's offline threshold, so that the alert monitor,
#: which judges the whole vehicle, speaks first.
DEVICE_GRACE = timedelta(minutes=5)
SUSPICION_WINDOW = timedelta(hours=24)
#: Findings per condition, organization and sweep; the next sweep continues.
LIMIT = 200


def _epoch(moment: ColumnElement[Any] | InstrumentedAttribute[Any]) -> ColumnElement[int]:
    return cast(extract("epoch", moment), BigInteger)


def _unrecorded(key: ColumnElement[str]) -> ColumnElement[bool]:
    return ~exists(select(literal(1)).where(IntelligenceEvent.dedupe_key == key))


class ConditionSweeper:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        should_stop: Callable[[], bool] = lambda: False,
    ) -> None:
        self._session_factory = session_factory
        self._due_within = timedelta(days=settings.notification_maintenance_due_days)
        self._device_max_silence = timedelta(seconds=settings.alert_inactivity_max_age_seconds)
        self._should_stop = should_stop

    async def run(self) -> int:
        """Sweep every active organization; returns the number of new events."""
        async with self._session_factory() as session:
            organizations = list(
                await session.scalars(
                    select(Organization.id)
                    .where(Organization.status == OrganizationStatus.ACTIVE)
                    .order_by(Organization.id)
                )
            )
        recorded = 0
        for organization_id in organizations:
            if self._should_stop():
                break
            recorded += await self.sweep(organization_id)
        if recorded:
            logger.info("Condition sweep recorded %d event(s)", recorded)
        return recorded

    async def sweep(self, organization_id: UUID) -> int:
        """One organization, in one transaction."""
        now = datetime.now(UTC)
        with tenant_scope(organization_id):
            async with self._session_factory() as session:
                organization = await session.get(Organization, organization_id)
                if organization is None or organization.status is not OrganizationStatus.ACTIVE:
                    return 0
                settings = settings_of(organization)
                recorded = await self._maintenance(session, now)
                recorded += await self._licenses(session, settings, now)
                recorded += await self._silent_devices(session, settings, now)
                recorded += await self._suspicious_credentials(
                    session, organization_id, settings, now
                )
                await session.commit()
        return recorded

    async def _maintenance(self, session: AsyncSession, now: datetime) -> int:
        recorded = 0
        scheduled = MaintenanceRecord.scheduled_for
        for event_type, since, until in (
            (EventType.MAINTENANCE_OVERDUE, now - LOOKBACK, now),
            (EventType.MAINTENANCE_DUE, now, now + self._due_within),
        ):
            key = (
                literal(f"{event_type.value}:")
                + cast(MaintenanceRecord.id, String)
                + literal(":")
                + cast(_epoch(scheduled), String)
            )
            rows = await session.execute(
                select(MaintenanceRecord.id, MaintenanceRecord.vehicle_id, scheduled, key)
                .where(
                    MaintenanceRecord.status == MaintenanceStatus.SCHEDULED,
                    scheduled > since,
                    scheduled <= until,
                    _unrecorded(key),
                )
                .order_by(scheduled)
                .limit(LIMIT)
            )
            for maintenance_id, vehicle_id, scheduled_for, dedupe_key in rows.all():
                recorded += await record_event(
                    session,
                    event_type=event_type,
                    dedupe_key=dedupe_key,
                    occurred_at=now,
                    payload=ev.MaintenanceReminder(
                        maintenance_id=maintenance_id, scheduled_for=scheduled_for
                    ),
                    vehicle_id=vehicle_id,
                    shipment_id=None,
                    correlation_id=f"maintenance:{maintenance_id}",
                )
        return recorded

    async def _licenses(
        self, session: AsyncSession, settings: OrganizationSettings, now: datetime
    ) -> int:
        recorded = 0
        policy = LicensePolicy(utc_today(), settings.license_expiry_warning_days)
        for event_type, status in (
            (EventType.LICENSE_EXPIRED, LicenseStatus.EXPIRED),
            (EventType.LICENSE_EXPIRING, LicenseStatus.EXPIRING),
        ):
            key = (
                literal(f"{event_type.value}:")
                + cast(Driver.id, String)
                + literal(":")
                + cast(Driver.license_expires_on, String)
            )
            rows = await session.execute(
                select(Driver.id, Driver.license_expires_on, key)
                .where(
                    Driver.status == DriverStatus.ACTIVE,
                    policy.clause(status),
                    Driver.license_expires_on > (now - LOOKBACK).date(),
                    _unrecorded(key),
                )
                .order_by(Driver.license_expires_on)
                .limit(LIMIT)
            )
            for driver_id, expires_on, dedupe_key in rows.all():
                assert expires_on is not None
                recorded += await record_event(
                    session,
                    event_type=event_type,
                    dedupe_key=dedupe_key,
                    occurred_at=now,
                    payload=ev.LicenseReminder(driver_id=driver_id, expires_on=expires_on),
                    vehicle_id=None,
                    shipment_id=None,
                    driver_id=driver_id,
                    correlation_id=f"license:{driver_id}",
                )
        return recorded

    async def _silent_devices(
        self, session: AsyncSession, settings: OrganizationSettings, now: datetime
    ) -> int:
        """Fitted devices that neither authenticated nor delivered a position."""
        used = (
            select(func.max(DeviceCredential.last_used_at))
            .where(DeviceCredential.device_id == Device.id)
            .correlate(Device)
            .scalar_subquery()
        )
        received = (
            select(func.max(GpsTelemetry.received_at))
            .where(
                GpsTelemetry.vehicle_id == Device.vehicle_id,
                GpsTelemetry.received_at >= Device.bound_at,
            )
            .correlate(Device)
            .scalar_subquery()
        )
        silent = (
            select(
                Device.id.label("device_id"),
                Device.vehicle_id.label("vehicle_id"),
                # greatest() ignores NULLs.
                func.greatest(used, received).label("heard"),
                func.greatest(Device.bound_at, used, received).label("since"),
            )
            .join(Vehicle, Vehicle.id == Device.vehicle_id)
            .where(Device.status == DeviceStatus.ACTIVE, Vehicle.status == VehicleStatus.ACTIVE)
            .subquery()
        )
        key = (
            literal("device.disconnected:")
            + cast(silent.c.device_id, String)
            + literal(":")
            + cast(_epoch(silent.c.since), String)
        )
        limit = timedelta(seconds=settings.device_offline_after_seconds)
        rows = await session.execute(
            select(silent, key.label("key"))
            .where(
                silent.c.since < now - limit - DEVICE_GRACE,
                silent.c.since > now - self._device_max_silence,
                # The same silence was already announced for the vehicle.
                ~exists(
                    select(literal(1)).where(
                        Alert.vehicle_id == silent.c.vehicle_id,
                        Alert.type == AlertType.VEHICLE_INACTIVE,
                        Alert.created_at > silent.c.since,
                    )
                ),
                _unrecorded(key),
            )
            .order_by(silent.c.since)
            .limit(LIMIT)
        )
        recorded = 0
        for row in rows.all():
            recorded += await record_event(
                session,
                event_type=EventType.DEVICE_DISCONNECTED,
                dedupe_key=row.key,
                occurred_at=now,
                payload=ev.DeviceDisconnected(
                    device_id=row.device_id,
                    last_heard_at=row.heard,
                    offline_after_seconds=settings.device_offline_after_seconds,
                ),
                vehicle_id=row.vehicle_id,
                shipment_id=None,
                correlation_id=f"device:{row.device_id}",
            )
        return recorded

    async def _suspicious_credentials(
        self,
        session: AsyncSession,
        organization_id: UUID,
        settings: OrganizationSettings,
        now: datetime,
    ) -> int:
        """Credentials refused as often as ``GET /devices/suspicious`` flags; once a day."""
        reasons: dict[str, dict[str, int]] = defaultdict(dict)
        for failure in await AuditRepository(session).device_failures(
            organization_id, since=now - SUSPICION_WINDOW
        ):
            reasons[failure.key_id][failure.reason] = failure.count
        flagged = {
            key_id: counts
            for key_id, counts in reasons.items()
            if sum(counts.values()) >= settings.suspicious_auth_failure_threshold
        }
        if not flagged:
            return 0
        credentials = await session.scalars(
            select(DeviceCredential)
            .join(Vehicle, Vehicle.id == DeviceCredential.vehicle_id)
            .where(DeviceCredential.key_id.in_(flagged), Vehicle.organization_id == organization_id)
        )
        recorded = 0
        for credential in credentials.all():
            key = f"device.suspicious:{credential.id}:{now:%Y-%m-%d}"
            counts = flagged[credential.key_id]
            recorded += await record_event(
                session,
                event_type=EventType.DEVICE_SUSPICIOUS,
                dedupe_key=key,
                occurred_at=now,
                payload=ev.DeviceSuspicious(
                    device_id=credential.device_id,
                    credential_id=credential.id,
                    failures=sum(counts.values()),
                    reasons=counts,
                ),
                vehicle_id=credential.vehicle_id,
                shipment_id=None,
                correlation_id=f"credential:{credential.id}",
            )
        return recorded
