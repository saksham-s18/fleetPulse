"""Wording, severity and defaults of notifications (no database)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import pytest

from app.models.enums import AlertSeverity, DelayStatus, NotificationCategory
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    OrganizationRole,
    Permission,
)
from app.services.intelligence import events as ev
from app.services.intelligence.events import EventType
from app.services.notifications.catalog import (
    CATEGORIES,
    Names,
    duration,
    hidden_event_types,
    render,
    state_group,
)
from app.services.notifications.recipients import Candidate, Directory
from app.services.notifications.templates import RenderedEmail, invitation_email

NOW = datetime(2026, 12, 24, 10, 0, tzinfo=UTC)
NAMES = Names(
    timezone(timedelta(hours=1), "CET"),
    vehicle="B-FP 100",
    shipment="SHP-1",
    driver="Dana Driver",
    device="Tracker 7",
    maintenance="Brake inspection",
)
POSITION = ev.Position(latitude=52.520008, longitude=13.404954)
DELAY = {
    "deadline": NOW,
    "eta": NOW + timedelta(minutes=90),
    "delay_seconds": 5400.0,
    "reasons": ["eta_after_deadline"],
}
SAMPLES: dict[EventType, Any] = {
    EventType.DELAYED: ev.DelayChanged(
        status=DelayStatus.DELAYED, previous_status=DelayStatus.ON_TIME, **DELAY
    ),
    EventType.SEVERELY_DELAYED: ev.DelayChanged(
        status=DelayStatus.SEVERELY_DELAYED, previous_status=DelayStatus.DELAYED, **DELAY
    ),
    EventType.DELAY_RECOVERED: ev.DelayChanged(
        status=DelayStatus.ON_TIME, previous_status=DelayStatus.DELAYED, **DELAY
    ),
    EventType.SHIPMENT_DELIVERED: ev.ShipmentDelivered(
        delivered_at=NOW, deadline=NOW - timedelta(minutes=20)
    ),
    EventType.ROUTE_DEVIATION: ev.RouteDeviation(
        route_revision_id=None,
        route_kind="planned",
        deviation_meters=812.4,
        threshold_meters=500,
        position=POSITION,
    ),
    EventType.GEOFENCE_ENTERED: ev.GeofenceCrossed(
        geofence_id=uuid4(), geofence_name="Depot North", position=POSITION, alert_id=uuid4()
    ),
    EventType.GEOFENCE_LEFT: ev.GeofenceCrossed(
        geofence_id=uuid4(), geofence_name="Depot North", position=POSITION, alert_id=uuid4()
    ),
    EventType.PROLONGED_STOP: ev.ProlongedStop(
        stop_id=uuid4(),
        started_at=NOW,
        stopped_seconds=2700,
        threshold_seconds=1800,
        position=POSITION,
    ),
    EventType.VEHICLE_INACTIVE: ev.VehicleInactive(last_seen_at=NOW, threshold_seconds=600),
    EventType.DEVICE_DISCONNECTED: ev.DeviceDisconnected(
        device_id=uuid4(), last_heard_at=NOW, offline_after_seconds=900
    ),
    EventType.DEVICE_SUSPICIOUS: ev.DeviceSuspicious(
        device_id=uuid4(), credential_id=uuid4(), failures=7, reasons={"revoked": 7}
    ),
    EventType.MAINTENANCE_DUE: ev.MaintenanceReminder(maintenance_id=uuid4(), scheduled_for=NOW),
    EventType.MAINTENANCE_OVERDUE: ev.MaintenanceReminder(
        maintenance_id=uuid4(), scheduled_for=NOW
    ),
    EventType.LICENSE_EXPIRING: ev.LicenseReminder(driver_id=uuid4(), expires_on=date(2027, 1, 10)),
    EventType.LICENSE_EXPIRED: ev.LicenseReminder(driver_id=uuid4(), expires_on=date(2026, 12, 20)),
}
EXPECTED = {
    EventType.DELAYED: ("shipment", "warning", "Shipment SHP-1 is delayed"),
    EventType.SEVERELY_DELAYED: ("shipment", "critical", "Shipment SHP-1 is severely delayed"),
    EventType.DELAY_RECOVERED: ("shipment", "info", "Shipment SHP-1 is back on schedule"),
    EventType.SHIPMENT_DELIVERED: ("shipment", "info", "Shipment SHP-1 was delivered"),
    EventType.ROUTE_DEVIATION: ("vehicle", "warning", "B-FP 100 left its route"),
    EventType.GEOFENCE_ENTERED: ("vehicle", "info", "B-FP 100 entered Depot North"),
    EventType.GEOFENCE_LEFT: ("vehicle", "warning", "B-FP 100 left Depot North"),
    EventType.PROLONGED_STOP: ("vehicle", "warning", "B-FP 100 has been stopped for 45 min"),
    EventType.VEHICLE_INACTIVE: ("vehicle", "warning", "B-FP 100 stopped reporting its position"),
    EventType.DEVICE_DISCONNECTED: ("device", "warning", "Device Tracker 7 on B-FP 100 is offline"),
    EventType.DEVICE_SUSPICIOUS: (
        "security",
        "critical",
        "Suspicious use of the device credential of B-FP 100",
    ),
    EventType.MAINTENANCE_DUE: ("maintenance", "info", "Maintenance of B-FP 100 is due soon"),
    EventType.MAINTENANCE_OVERDUE: ("maintenance", "warning", "Maintenance of B-FP 100 is overdue"),
    EventType.LICENSE_EXPIRING: (
        "driver",
        "warning",
        "The driving licence of Dana Driver expires soon",
    ),
    EventType.LICENSE_EXPIRED: (
        "driver",
        "critical",
        "The driving licence of Dana Driver has expired",
    ),
}


def test_every_notifiable_event_has_a_sample() -> None:
    assert SAMPLES.keys() == EXPECTED.keys() == ev.NOTIFIABLE


@pytest.mark.parametrize("event_type", SAMPLES, ids=str)
def test_content(event_type: EventType) -> None:
    payload = SAMPLES[event_type].model_dump(mode="json")
    content = render(event_type, payload, NAMES)
    assert content is not None
    assert (content.category.value, content.severity.value, content.title) == EXPECTED[event_type]
    text = f"{content.title} {content.body}"
    # Never a position, an identifier or a refusal reason.
    identifiers = [str(value) for key, value in payload.items() if key.endswith("_id") and value]
    for secret in ("52.5", "13.4", "revoked", *identifiers):
        assert secret not in text


def test_times_are_in_the_organizations_zone() -> None:
    content = render(
        EventType.VEHICLE_INACTIVE,
        SAMPLES[EventType.VEHICLE_INACTIVE].model_dump(mode="json"),
        NAMES,
    )
    assert content is not None and "24 Dec 2026, 11:00 CET" in content.body


def test_long_names_fit_the_columns() -> None:
    names = Names(UTC, shipment="S" * 500, vehicle="V" * 500)
    for event_type, sample in SAMPLES.items():
        content = render(event_type, sample.model_dump(mode="json"), names)
        assert content is not None and len(content.title) <= 200 and len(content.body) <= 1000


@pytest.mark.parametrize(
    ("seconds", "text"),
    [(5, "1 min"), (2700, "45 min"), (3600, "1 h"), (5400, "1 h 30 min"), (260_000, "3 days")],
)
def test_durations(seconds: float, text: str) -> None:
    assert duration(seconds) == text


def test_only_states_replace_each_other() -> None:
    assert EventType.SEVERELY_DELAYED in state_group(EventType.DELAYED)
    assert state_group(EventType.PROLONGED_STOP) == frozenset()


def test_every_audience_may_read_its_category() -> None:
    """A default recipient without the permission would silently never be told."""
    assert CATEGORIES.keys() == set(NotificationCategory)
    for rule in CATEGORIES.values():
        for role in rule.audience | {OrganizationRole.OWNER, OrganizationRole.ADMIN}:
            assert rule.permission in ORGANIZATION_ROLE_PERMISSIONS[role]


def test_history_restrictions_follow_the_categories() -> None:
    """The history endpoints hide exactly what the notification would not tell."""
    for event_type, sample in SAMPLES.items():
        content = render(event_type, sample.model_dump(mode="json"), NAMES)
        assert content is not None
        permission = CATEGORIES[content.category].permission
        everything = frozenset(Permission)
        assert event_type not in hidden_event_types(everything)
        restricted = event_type in hidden_event_types(everything - {permission})
        # Shipment and vehicle events were readable there before notifications existed.
        assert restricted == (
            event_type.value.split(".")[0] in {"device", "maintenance", "driver"}
        ), event_type


def test_choosing_recipients_reads_the_members_a_fixed_number_of_times() -> None:
    """Large organizations: the work per event must not grow with members squared."""
    passes = 0

    class Members(list[Candidate]):
        def __iter__(self) -> Iterator[Candidate]:
            nonlocal passes
            passes += 1
            return super().__iter__()

    role = OrganizationRole.ANALYST
    members = Members(
        Candidate(uuid4(), "a@example.test", frozenset({role}), ORGANIZATION_ROLE_PERMISSIONS[role])
        for _ in range(50)
    )
    directory = Directory(members, {})
    assert directory.recipients(NotificationCategory.SHIPMENT, AlertSeverity.INFO) == []
    assert passes <= 2


def test_an_info_event_is_never_mailed_by_default() -> None:
    members = [
        Candidate(uuid4(), f"{role}@x.test", frozenset({role}), ORGANIZATION_ROLE_PERMISSIONS[role])
        for role in OrganizationRole
    ]
    directory = Directory(members, {})
    for category in NotificationCategory:
        for severity in (AlertSeverity.INFO, AlertSeverity.WARNING):
            told = directory.recipients(category, severity)
            assert told and not any(email for _, _, email in told)
        # The analyst has no operational responsibility.
        assert all(
            OrganizationRole.ANALYST not in member.roles
            for member, _, _ in directory.recipients(category, AlertSeverity.CRITICAL)
        )


def test_an_invitation_opens_the_page_that_accepts_it() -> None:
    def email(url: str | None) -> RenderedEmail:
        return invitation_email(
            organization="Nordlicht & Co",
            role=OrganizationRole.FLEET_MANAGER,
            token="tok-en_1",
            valid_until="29 Dec 2026, 10:00 UTC",
            url=url,
        )

    # The code is in the fragment: browsers do not send it to a server or a proxy log.
    link = "https://fleet.example.com/invitation#code=tok-en_1"
    linked = email("https://fleet.example.com/")
    assert link in linked.text and f'href="{link}"' in linked.html
    assert "invited as fleet manager" in linked.text
    # Without a public address the code alone has to do.
    plain = email(None)
    assert "http" not in plain.text and "tok-en_1" in plain.text
