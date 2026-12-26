"""What each event means to a person: category, severity and wording.

Texts carry names a member already sees in FleetPulse (registration, shipment
reference, driver name). They never contain coordinates, licence numbers,
credentials or key ids: an e-mail leaves the system for good.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, tzinfo
from typing import Any, cast
from uuid import UUID

from app.models.enums import AlertSeverity, DelayStatus, NotificationCategory
from app.security.permissions import OrganizationRole, Permission
from app.services.intelligence import events as ev
from app.services.intelligence.events import EventType

SEVERITY_RANK: dict[AlertSeverity, int] = {
    AlertSeverity.INFO: 0,
    AlertSeverity.WARNING: 1,
    AlertSeverity.CRITICAL: 2,
}


@dataclass(frozen=True, slots=True)
class CategoryRule:
    #: What a member must be allowed to read to be told about it at all.
    permission: Permission
    #: Whose job it is: the roles told by default.
    audience: frozenset[OrganizationRole]


_OPERATIONS = frozenset({OrganizationRole.DISPATCHER, OrganizationRole.FLEET_MANAGER})
_FLEET = frozenset({OrganizationRole.FLEET_MANAGER})
#: Told when nobody holds a role of the audience, so that no event is unseen.
FALLBACK_AUDIENCE = frozenset({OrganizationRole.ADMIN, OrganizationRole.OWNER})

CATEGORIES: dict[NotificationCategory, CategoryRule] = {
    NotificationCategory.SHIPMENT: CategoryRule(Permission.SHIPMENT_READ, _OPERATIONS),
    NotificationCategory.VEHICLE: CategoryRule(Permission.VEHICLE_READ, _OPERATIONS),
    NotificationCategory.DEVICE: CategoryRule(Permission.DEVICE_READ, _FLEET),
    NotificationCategory.MAINTENANCE: CategoryRule(Permission.VEHICLE_READ, _FLEET),
    NotificationCategory.DRIVER: CategoryRule(Permission.DRIVER_READ, _FLEET),
    NotificationCategory.SECURITY: CategoryRule(
        Permission.DEVICE_CREDENTIAL_READ, _FLEET | FALLBACK_AUDIENCE
    ),
    # Only the chosen recipients of a scheduled report are told, whatever their
    # role (see ``ReportRunner``); a preference of theirs still decides.
    NotificationCategory.REPORT: CategoryRule(Permission.ANALYTICS_READ, _FLEET),
}


#: Events about something that not every reader of a vehicle's or shipment's
#: history may read. The others describe that vehicle or shipment itself.
_RESTRICTED: dict[EventType, NotificationCategory] = {
    EventType.DEVICE_DISCONNECTED: NotificationCategory.DEVICE,
    EventType.DEVICE_SUSPICIOUS: NotificationCategory.SECURITY,
    EventType.MAINTENANCE_DUE: NotificationCategory.MAINTENANCE,
    EventType.MAINTENANCE_OVERDUE: NotificationCategory.MAINTENANCE,
    EventType.LICENSE_EXPIRING: NotificationCategory.DRIVER,
    EventType.LICENSE_EXPIRED: NotificationCategory.DRIVER,
}


def hidden_event_types(permissions: frozenset[Permission]) -> frozenset[EventType]:
    """What the event history must not show to a caller with these permissions."""
    return frozenset(
        event_type
        for event_type, category in _RESTRICTED.items()
        if CATEGORIES[category].permission not in permissions
    )


@dataclass(frozen=True, slots=True)
class Names:
    """How the subjects of one event are called, resolved in its organization."""

    timezone: tzinfo
    vehicle: str = "A vehicle"
    shipment: str = "A shipment"
    driver: str = "A driver"
    device: str = "A device"
    maintenance: str = "Maintenance"

    def time(self, value: datetime) -> str:
        return value.astimezone(self.timezone).strftime("%d %b %Y, %H:%M %Z")


@dataclass(frozen=True, slots=True)
class Content:
    category: NotificationCategory
    severity: AlertSeverity
    title: str
    body: str


def duration(seconds: float) -> str:
    minutes = max(1, round(seconds / 60))
    if minutes < 60:
        return f"{minutes} min"
    hours, minutes = divmod(minutes, 60)
    if hours < 48:
        return f"{hours} h {minutes} min" if minutes else f"{hours} h"
    return f"{hours // 24} days"


def _late(event: ev.DelayChanged, names: Names) -> str:
    parts = []
    if event.deadline is not None:
        parts.append(f"It was due by {names.time(event.deadline)}.")
    if event.eta is not None:
        parts.append(f"Estimated arrival: {names.time(event.eta)}.")
    if event.delay_seconds is not None and event.delay_seconds > 0:
        parts.append(f"Expected delay: {duration(event.delay_seconds)}.")
    return " ".join(parts) or "Its delivery window can no longer be met."


_LATE = (DelayStatus.DELAYED, DelayStatus.SEVERELY_DELAYED)


def _delayed(event: ev.DelayChanged, names: Names) -> Content | None:
    severe = event.status is DelayStatus.SEVERELY_DELAYED
    return Content(
        NotificationCategory.SHIPMENT,
        AlertSeverity.CRITICAL if severe else AlertSeverity.WARNING,
        f"Shipment {names.shipment} is {'severely ' if severe else ''}delayed",
        _late(event, names),
    )


def _recovered(event: ev.DelayChanged, names: Names) -> Content | None:
    if event.previous_status not in _LATE or event.status in _LATE:
        # Nobody was told that it was at risk, and "less late" is still late.
        return None
    body = "It is expected within its delivery window again."
    if event.eta is not None:
        body += f" Estimated arrival: {names.time(event.eta)}."
    return Content(
        NotificationCategory.SHIPMENT,
        AlertSeverity.INFO,
        f"Shipment {names.shipment} is back on schedule",
        body,
    )


def _delivered(event: ev.ShipmentDelivered, names: Names) -> Content | None:
    body = f"Delivered at {names.time(event.delivered_at)}"
    if event.deadline is not None:
        late = (event.delivered_at - event.deadline).total_seconds()
        body += f", {duration(late)} late" if late > 0 else ", on time"
    return Content(
        NotificationCategory.SHIPMENT,
        AlertSeverity.INFO,
        f"Shipment {names.shipment} was delivered",
        f"{body}.",
    )


def _deviation(event: ev.RouteDeviation, names: Names) -> Content | None:
    return Content(
        NotificationCategory.VEHICLE,
        AlertSeverity.WARNING,
        f"{names.vehicle} left its route",
        f"The vehicle is about {round(event.deviation_meters)} m from the planned route "
        f"(allowed: {round(event.threshold_meters)} m).",
    )


def _entered(event: ev.GeofenceCrossed, names: Names) -> Content | None:
    return Content(
        NotificationCategory.VEHICLE,
        AlertSeverity.INFO,
        f"{names.vehicle} entered {event.geofence_name}",
        "The vehicle crossed the boundary of this geofence.",
    )


def _left(event: ev.GeofenceCrossed, names: Names) -> Content | None:
    return Content(
        NotificationCategory.VEHICLE,
        AlertSeverity.WARNING,
        f"{names.vehicle} left {event.geofence_name}",
        "The vehicle crossed the boundary of this geofence.",
    )


def _stopped(event: ev.ProlongedStop, names: Names) -> Content | None:
    return Content(
        NotificationCategory.VEHICLE,
        AlertSeverity.WARNING,
        f"{names.vehicle} has been stopped for {duration(event.stopped_seconds)}",
        f"The vehicle has not moved since {names.time(event.started_at)}.",
    )


def _inactive(event: ev.VehicleInactive, names: Names) -> Content | None:
    return Content(
        NotificationCategory.VEHICLE,
        AlertSeverity.WARNING,
        f"{names.vehicle} stopped reporting its position",
        f"The last position was received at {names.time(event.last_seen_at)}.",
    )


def _disconnected(event: ev.DeviceDisconnected, names: Names) -> Content | None:
    heard = (
        f"Last contact: {names.time(event.last_heard_at)}."
        if event.last_heard_at is not None
        else "It has not reported since it was fitted."
    )
    return Content(
        NotificationCategory.DEVICE,
        AlertSeverity.WARNING,
        f"Device {names.device} on {names.vehicle} is offline",
        heard,
    )


def _suspicious(event: ev.DeviceSuspicious, names: Names) -> Content | None:
    return Content(
        NotificationCategory.SECURITY,
        AlertSeverity.CRITICAL,
        f"Suspicious use of the device credential of {names.vehicle}",
        f"FleetPulse refused it {event.failures} times in 24 hours. If the device is not being "
        "replaced or reconfigured, rotate or revoke its credential.",
    )


def _maintenance_due(event: ev.MaintenanceReminder, names: Names) -> Content | None:
    return Content(
        NotificationCategory.MAINTENANCE,
        AlertSeverity.INFO,
        f"Maintenance of {names.vehicle} is due soon",
        f"{names.maintenance} is scheduled for {names.time(event.scheduled_for)}.",
    )


def _maintenance_overdue(event: ev.MaintenanceReminder, names: Names) -> Content | None:
    return Content(
        NotificationCategory.MAINTENANCE,
        AlertSeverity.WARNING,
        f"Maintenance of {names.vehicle} is overdue",
        f"{names.maintenance} was scheduled for {names.time(event.scheduled_for)} "
        "and has not been started.",
    )


def _license_expiring(event: ev.LicenseReminder, names: Names) -> Content | None:
    return Content(
        NotificationCategory.DRIVER,
        AlertSeverity.WARNING,
        f"The driving licence of {names.driver} expires soon",
        f"It is valid until {event.expires_on:%d %b %Y}.",
    )


def _license_expired(event: ev.LicenseReminder, names: Names) -> Content | None:
    return Content(
        NotificationCategory.DRIVER,
        AlertSeverity.CRITICAL,
        f"The driving licence of {names.driver} has expired",
        f"It was valid until {event.expires_on:%d %b %Y}. "
        "The driver cannot be assigned until it is renewed.",
    )


_RENDERERS: dict[EventType, Callable[..., Content | None]] = {
    EventType.DELAYED: _delayed,
    EventType.SEVERELY_DELAYED: _delayed,
    EventType.DELAY_RECOVERED: _recovered,
    EventType.SHIPMENT_DELIVERED: _delivered,
    EventType.ROUTE_DEVIATION: _deviation,
    EventType.GEOFENCE_ENTERED: _entered,
    EventType.GEOFENCE_LEFT: _left,
    EventType.PROLONGED_STOP: _stopped,
    EventType.VEHICLE_INACTIVE: _inactive,
    EventType.DEVICE_DISCONNECTED: _disconnected,
    EventType.DEVICE_SUSPICIOUS: _suspicious,
    EventType.MAINTENANCE_DUE: _maintenance_due,
    EventType.MAINTENANCE_OVERDUE: _maintenance_overdue,
    EventType.LICENSE_EXPIRING: _license_expiring,
    EventType.LICENSE_EXPIRED: _license_expired,
}
assert _RENDERERS.keys() == ev.NOTIFIABLE

#: States that can flap. Entering the state people were last told about is not
#: news: each group is one state, and only a change of it is.
_STATES: tuple[frozenset[EventType], ...] = (
    frozenset({EventType.DELAYED, EventType.SEVERELY_DELAYED, EventType.DELAY_RECOVERED}),
    frozenset({EventType.ROUTE_DEVIATION}),
)


def state_group(event_type: EventType) -> frozenset[EventType]:
    """The events that replace each other's meaning; empty for one-off events."""
    return next((group for group in _STATES if event_type in group), frozenset())


def render(event_type: EventType, payload: dict[str, Any], names: Names) -> Content | None:
    """The notification's content, or ``None`` when the event is not notable."""
    event = ev.PAYLOADS[event_type].model_validate(payload)
    content = _RENDERERS[event_type](event, names)
    if content is None:
        return None
    return Content(
        content.category, content.severity, content.title[:200].strip(), content.body[:1000]
    )


def payload_id(payload: dict[str, Any], key: str) -> UUID | None:
    value = cast("str | None", payload.get(key))
    return UUID(value) if value else None
