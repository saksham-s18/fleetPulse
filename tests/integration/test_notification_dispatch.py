"""From a recorded event to notifications: who, what, once, and never across tenants."""

from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import func, select

from app.models import (
    IntelligenceEvent,
    Notification,
    NotificationDelivery,
    Organization,
    OrganizationMembership,
    Shipment,
    User,
)
from app.models.enums import (
    AlertSeverity,
    DelayStatus,
    MembershipStatus,
    NotificationCategory,
    OrganizationStatus,
    ShipmentStatus,
)
from app.observability.metrics import REGISTRY
from app.security.permissions import OrganizationRole, Role
from app.security.tenancy import DEFAULT_ORGANIZATION_ID, tenant_scope
from app.services.intelligence.events import (
    DelayChanged,
    EventType,
    LicenseReminder,
    MaintenanceReminder,
)
from app.services.notifications.catalog import render
from app.services.notifications.dispatcher import NotificationDispatcher, requeue_failed_events
from app.services.notifications.recipients import load_candidates
from app.services.shipment import ShipmentService
from app.services.tenant_resolution import RequestedOrganization, resolve_principal
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import TenancyHarness, created, driver_body, vehicle_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, ADMIN = OrganizationRole.OWNER, OrganizationRole.ADMIN
MANAGER, DISPATCHER = OrganizationRole.FLEET_MANAGER, OrganizationRole.DISPATCHER
ANALYST = OrganizationRole.ANALYST


@pytest_asyncio.fixture
async def fleet(tenants: TenancyHarness) -> Fleet:
    return await build_fleet(tenants)


# ----------------------------------------------------------------- recipients
async def test_a_delay_reaches_operations_and_nobody_else(fleet: Fleet) -> None:
    event_id = await fleet.delay()
    result = await fleet.dispatch()

    assert result.outcomes["notified"] == 1
    assert await fleet.told() == {DISPATCHER, MANAGER}
    (one, other) = await fleet.notifications()
    assert one.title == f"Shipment {fleet.shipment['reference']} is delayed"
    assert one.body.endswith("Expected delay: 42 min.")
    assert (one.category, one.severity) == (NotificationCategory.SHIPMENT, AlertSeverity.WARNING)
    assert one.subject == {
        "shipment_id": str(fleet.shipment_id),
        "vehicle_id": str(fleet.vehicle_id),
    }
    assert {one.event_id, other.event_id} == {event_id}
    # A warning stays in the inbox by default.
    assert await fleet.deliveries() == []
    assert not (await fleet.event(event_id)).notification_pending


async def test_a_critical_event_is_mailed_to_the_responsible(fleet: Fleet) -> None:
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    result = await fleet.dispatch()
    assert result.deliveries == 2
    mailed = {item.notification_id for item in await fleet.deliveries()}
    assert mailed == {
        row.id for row in await fleet.notifications(fleet[DISPATCHER], fleet[MANAGER])
    }


async def test_each_category_has_its_own_audience(fleet: Fleet) -> None:
    owner = fleet[OWNER]
    driver = await created(await owner.post("/drivers", driver_body(full_name="Dana Driver")))
    await fleet.record(
        EventType.LICENSE_EXPIRED,
        LicenseReminder(driver_id=UUID(driver["id"]), expires_on=date(2026, 12, 1)),
        driver_id=UUID(driver["id"]),
    )
    await fleet.dispatch()
    assert await fleet.told() == {MANAGER}
    (notification,) = await fleet.notifications()
    assert notification.title == "The driving licence of Dana Driver has expired"
    assert driver["license_number"] not in f"{notification.title}{notification.body}"

    await fleet.suspicious()
    await fleet.dispatch()
    assert await fleet.told() == {MANAGER, ADMIN, OWNER}


async def test_without_anyone_responsible_the_administrators_are_told(
    tenants: TenancyHarness,
) -> None:
    fleet = await build_fleet(tenants, (OWNER, ANALYST))
    await fleet.delay()
    await fleet.dispatch()
    assert await fleet.told() == {OWNER}


async def test_preferences_override_the_role(fleet: Fleet) -> None:
    await fleet.prefer(DISPATCHER, "shipment", in_app=False, email=False)
    await fleet.prefer(ANALYST, "shipment", in_app=True, in_app_min_severity="warning")
    await fleet.prefer(OWNER, "shipment", in_app=False, email=True, email_min_severity="warning")
    await fleet.delay()
    await fleet.dispatch()

    assert await fleet.told() == {MANAGER, ANALYST, OWNER}
    (by_mail,) = await fleet.notifications(fleet[OWNER])
    assert not by_mail.in_app
    # An e-mail-only notification is not in the inbox.
    assert (await fleet[OWNER].get("/notifications")).json()["total"] == 0
    (delivery,) = await fleet.deliveries()
    assert delivery.notification_id == by_mail.id


async def test_minimum_severity_is_respected(fleet: Fleet) -> None:
    await fleet.prefer(DISPATCHER, "shipment", in_app=True, in_app_min_severity="critical")
    await fleet.delay()
    await fleet.dispatch()
    assert await fleet.told() == {MANAGER}


async def test_members_who_lost_access_are_not_told(fleet: Fleet) -> None:
    await fleet.change(
        OrganizationMembership,
        OrganizationMembership.user_id == fleet[DISPATCHER].user_id,
        status=MembershipStatus.DEACTIVATED,
        deactivated_at=datetime.now(UTC),
    )
    await fleet.change(User, User.id == fleet[MANAGER].user_id, is_active=False)
    await fleet.delay()
    await fleet.dispatch()
    assert await fleet.told() == {OWNER, ADMIN}  # the fallback


async def test_a_suspended_organization_gets_nothing(fleet: Fleet) -> None:
    await fleet.change(
        Organization,
        Organization.id == fleet.organization_id,
        status=OrganizationStatus.SUSPENDED,
    )
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    result = await fleet.dispatch()
    assert result.outcomes["no_recipient"] == 1
    assert await fleet.notifications() == [] and await fleet.deliveries() == []


async def test_who_can_be_told_is_exactly_who_could_sign_in(tenants: TenancyHarness) -> None:
    """Recipient resolution and request authorization must never disagree."""
    organization_id = await tenants.organization()
    actors = [await tenants.member(organization_id, role) for role in OrganizationRole]
    for role in Role:
        actors.append(await tenants.user(role.value, role))
    both = await tenants.user("both", Role.VIEWER)
    await tenants.join(both, DEFAULT_ORGANIZATION_ID, MANAGER)
    actors += [both, await tenants.user("nobody")]
    async with tenants.factory() as session:
        for where in (organization_id, DEFAULT_ORGANIZATION_ID):
            for actor in actors:
                user = await session.get(User, actor.user_id)
                assert user is not None
                try:
                    principal = await resolve_principal(
                        session, user, RequestedOrganization(where, in_path=False)
                    )
                except Exception:
                    principal = None
                found = await load_candidates(session, where, user_id=actor.user_id)
                if principal is None:
                    assert found == []
                else:
                    assert [item.permissions for item in found] == [principal.permissions]
    # Not deleted by the harness, which never touches the default organization.
    async with tenants.factory() as session:
        membership = await session.scalar(
            select(OrganizationMembership).where(OrganizationMembership.user_id == both.user_id)
        )
        await session.delete(membership)
        await session.commit()


async def test_queued_events_are_counted_where_they_are_written(fleet: Fleet) -> None:
    """The only signal that is left when no notification worker exists."""

    def queued() -> float:
        return REGISTRY.get_sample_value("fleetpulse_notification_events_queued_total") or 0.0

    before = queued()
    await fleet.delay(key="once")
    await fleet.delay(key="once")  # recorded already
    assert queued() == before + 1


# ------------------------------------------------------- meaningful transitions
async def test_recovery_is_told_once_and_is_not_a_delay(fleet: Fleet) -> None:
    await fleet.delay(ago=300)
    await fleet.delay(DelayStatus.ON_TIME, DelayStatus.DELAYED, ago=200)
    await fleet.dispatch()
    rows = await fleet.notifications(fleet[DISPATCHER])
    assert [row.severity for row in rows] == [AlertSeverity.WARNING, AlertSeverity.INFO]
    assert rows[1].title.endswith("is back on schedule")


@pytest.mark.parametrize(
    ("status", "previous"),
    [
        # Nobody was told it was at risk, so there is nothing to take back.
        (DelayStatus.ON_TIME, DelayStatus.AT_RISK),
        # Less late is still late.
        (DelayStatus.DELAYED, DelayStatus.SEVERELY_DELAYED),
    ],
)
async def test_a_recovery_that_changes_nothing_for_people_is_silent(
    fleet: Fleet, status: DelayStatus, previous: DelayStatus
) -> None:
    now = datetime.now(UTC)
    await fleet.record(
        EventType.DELAY_RECOVERED,
        DelayChanged(
            status=status,
            previous_status=previous,
            deadline=now,
            eta=now,
            delay_seconds=None,
            reasons=[],
        ),
        shipment_id=fleet.shipment_id,
    )
    result = await fleet.dispatch()
    assert result.outcomes["not_notable"] == 1
    assert await fleet.notifications() == []


async def test_a_flapping_delay_does_not_repeat_itself(fleet: Fleet) -> None:
    # delayed -> at risk (not told) -> delayed ... within minutes.
    for ago in (500, 400, 300, 200):
        await fleet.delay(ago=ago)
    result = await fleet.dispatch()
    assert (result.outcomes["notified"], result.outcomes["repeated"]) == (1, 3)
    assert len(await fleet.notifications(fleet[DISPATCHER])) == 1
    # An escalation is new information, and so is a delay after a recovery.
    await fleet.delay(DelayStatus.SEVERELY_DELAYED, DelayStatus.DELAYED, ago=100)
    await fleet.delay(DelayStatus.ON_TIME, DelayStatus.SEVERELY_DELAYED, ago=50)
    await fleet.delay()
    assert (await fleet.dispatch()).outcomes["notified"] == 3


async def test_a_state_that_returns_after_a_quiet_time_is_told_again(fleet: Fleet) -> None:
    await fleet.deviation(ago=3600)
    await fleet.deviation()
    assert (await fleet.dispatch()).outcomes["notified"] == 2


async def test_delivery_is_recorded_once_with_the_status_change(fleet: Fleet) -> None:
    async with fleet.tenants.factory() as session:
        with tenant_scope(fleet.organization_id):
            service = ShipmentService(session)
            for status in (ShipmentStatus.ASSIGNED, ShipmentStatus.IN_TRANSIT):
                await fleet.change(Shipment, Shipment.id == fleet.shipment_id, status=status)
            await service.update_status(fleet.shipment_id, ShipmentStatus.DELIVERED)
    await fleet.dispatch()
    titles = {row.title for row in await fleet.notifications()}
    assert titles == {f"Shipment {fleet.shipment['reference']} was delivered"}


async def test_old_events_are_not_news(fleet: Fleet) -> None:
    # A worker that was down for days, or a replay of historical positions.
    await fleet.delay(ago=25 * 3600)
    result = await fleet.dispatch()
    assert result.outcomes["stale"] == 1
    assert await fleet.notifications() == []


async def test_nothing_is_queued_while_notifications_are_disabled(
    fleet: Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    disabled = fleet.settings.model_copy(update={"notifications_enabled": False})
    monkeypatch.setattr("app.services.intelligence.events.get_settings", lambda: disabled)
    event_id = await fleet.delay()
    assert not (await fleet.event(event_id)).notification_pending
    # The event itself is history and is always written.
    assert (await fleet.event(event_id)).organization_id == fleet.organization_id


async def test_disabled_email_queues_no_messages(fleet: Fleet) -> None:
    await fleet.prefer(DISPATCHER, "shipment", in_app=False, email=True)
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    await fleet.dispatch(email_provider="disabled")
    assert await fleet.told() == {MANAGER}
    assert await fleet.deliveries() == []


# --------------------------------------------------- duplicates and concurrency
async def test_the_same_occurrence_is_recorded_and_told_once(fleet: Fleet) -> None:
    first = await fleet.delay(key="same-occurrence-" + fleet.tenants.prefix)
    again = await fleet.delay(key="same-occurrence-" + fleet.tenants.prefix)
    assert first == again
    await fleet.dispatch()
    # Even an event that is queued a second time creates nothing new.
    await fleet.change(IntelligenceEvent, IntelligenceEvent.id == first, notification_pending=True)
    assert (await fleet.dispatch()).outcomes["duplicate"] == 1
    assert len(await fleet.notifications()) == 2


async def test_concurrent_dispatchers_create_each_notification_once(fleet: Fleet) -> None:
    for _ in range(12):
        await fleet.delay(DelayStatus.SEVERELY_DELAYED, key=f"c:{uuid4()}", ago=0)
    # Different shipments would be realistic; repeats of one are suppressed.
    results = await asyncio.gather(*(fleet.dispatch(notification_batch_size=2) for _ in range(6)))
    assert sum(result.events for result in results) >= 12
    rows = await fleet.notifications()
    assert len({(row.event_id, row.user_id) for row in rows}) == len(rows)
    assert len(await fleet.deliveries()) == len(rows)


async def test_a_crash_before_commit_leaves_the_event_for_the_next_worker(
    fleet: Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    event_id = await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    original = NotificationDispatcher._handle

    async def killed(self: NotificationDispatcher, *args: object) -> str:
        await original(self, *args)  # type: ignore[arg-type]
        raise asyncio.CancelledError

    monkeypatch.setattr(NotificationDispatcher, "_handle", killed)
    with pytest.raises(asyncio.CancelledError):
        await fleet.dispatch()
    monkeypatch.undo()
    assert await fleet.notifications() == [] and await fleet.deliveries() == []
    assert (await fleet.event(event_id)).notification_pending
    await fleet.dispatch()
    assert len(await fleet.notifications()) == len(await fleet.deliveries()) == 2


async def test_a_poison_event_is_set_aside_and_can_be_queued_again(
    fleet: Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    poison = await fleet.delay()
    healthy = await fleet.deviation()

    def broken(event_type: EventType, *args: object) -> object:
        if event_type is EventType.DELAYED:
            raise RuntimeError("bug")
        return render(event_type, *args)  # type: ignore[arg-type]

    monkeypatch.setattr("app.services.notifications.dispatcher.render", broken)
    result = await fleet.dispatch(notification_event_max_attempts=3)
    # The others go on, and the failing one ends instead of looping forever.
    assert (result.outcomes["retry"], result.outcomes["dead"]) == (2, 1)
    assert {row.event_id for row in await fleet.notifications()} == {healthy}
    assert (await fleet.event(poison)).notification_attempts == 3

    monkeypatch.undo()
    settings = fleet.settings.model_copy(update={"notification_event_max_attempts": 3})
    assert await requeue_failed_events(fleet.tenants.factory, settings) >= 1
    await fleet.dispatch()
    assert poison in {row.event_id for row in await fleet.notifications()}


# --------------------------------------------------------------- tenant isolation
async def test_the_owner_comes_from_the_database_not_from_the_event(
    tenants: TenancyHarness,
) -> None:
    fleet, other = await build_fleet(tenants), await build_fleet(tenants)
    # Whatever organization happens to be bound where the event is written.
    with tenant_scope(other.organization_id):
        event_id = await fleet.delay()
    assert (await fleet.event(event_id)).organization_id == fleet.organization_id
    await fleet.dispatch()
    assert await fleet.told() == {DISPATCHER, MANAGER}
    assert await other.notifications() == []


async def test_an_event_that_mixes_organizations_is_refused(tenants: TenancyHarness) -> None:
    fleet, other = await build_fleet(tenants), await build_fleet(tenants)
    foreign_vehicle = UUID(
        (await created(await other[OWNER].post("/vehicles", vehicle_body())))["id"]
    )
    foreign_driver = UUID((await created(await other[OWNER].post("/drivers", driver_body())))["id"])
    now = datetime.now(UTC)
    forged = [
        # A shipment of one tenant on a vehicle of another.
        {"vehicle_id": fleet.vehicle_id, "shipment_id": other.shipment_id},
        {"vehicle_id": foreign_vehicle, "shipment_id": fleet.shipment_id},
    ]
    for ids in forged:
        await fleet.record(
            EventType.MAINTENANCE_DUE,
            MaintenanceReminder(maintenance_id=uuid4(), scheduled_for=now + timedelta(days=1)),
            **ids,  # type: ignore[arg-type]
        )
    # Ids inside the payload are checked as well.
    await fleet.record(
        EventType.LICENSE_EXPIRED,
        LicenseReminder(driver_id=foreign_driver, expires_on=now.date()),
        vehicle_id=fleet.vehicle_id,
    )
    # A row written by hand, naming another owner than its vehicle's.
    lying = await fleet.deviation()
    await fleet.change(
        IntelligenceEvent, IntelligenceEvent.id == lying, organization_id=other.organization_id
    )
    result = await fleet.dispatch()
    assert result.outcomes["ownership_mismatch"] == 4
    async with tenants.factory() as session:
        for model in (Notification, NotificationDelivery):
            count = await session.scalar(
                select(func.count())
                .select_from(model)
                .where(model.organization_id.in_([fleet.organization_id, other.organization_id]))
            )
            assert count == 0
    # Refused for good, but kept for the operator.
    assert (await fleet.event(lying)).notification_pending
    assert not (await fleet.dispatch()).events


async def test_an_event_without_an_owner_is_refused(fleet: Fleet) -> None:
    event_id = await fleet.deviation()
    await fleet.change(IntelligenceEvent, IntelligenceEvent.id == event_id, organization_id=None)
    assert (await fleet.dispatch()).outcomes["no_owner"] == 1
    assert await fleet.notifications() == []
