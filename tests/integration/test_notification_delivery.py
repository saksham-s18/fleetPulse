"""E-mail deliveries: at least once, fenced, and only to who may still be told."""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy.exc import OperationalError

from app.infrastructure.email import (
    OutgoingEmail,
    PermanentEmailError,
    Sender,
    SmtpEmailProvider,
    TemporaryEmailError,
)
from app.models import (
    Notification,
    NotificationDelivery,
    Organization,
    OrganizationMembership,
    User,
)
from app.models.enums import (
    AlertSeverity,
    DelayStatus,
    DeliveryStatus,
    MembershipStatus,
    OrganizationStatus,
)
from app.security.permissions import OrganizationRole
from app.services.notifications.delivery import DeliveryRunner
from app.services.notifications.templates import notification_email
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import API, PASSWORD, TenancyHarness, created
from tests.smtp_server import SmtpServer

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, ADMIN = OrganizationRole.OWNER, OrganizationRole.ADMIN
MANAGER, DISPATCHER = OrganizationRole.FLEET_MANAGER, OrganizationRole.DISPATCHER


@pytest_asyncio.fixture
async def fleet(tenants: TenancyHarness) -> Fleet:
    """One message is queued, for the dispatcher."""
    fleet = await build_fleet(tenants, (OWNER, DISPATCHER))
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    assert (await fleet.dispatch()).deliveries == 1
    return fleet


async def only(fleet: Fleet) -> NotificationDelivery:
    (delivery,) = await fleet.deliveries()
    return delivery


# ------------------------------------------------------------------ outcomes
async def test_acceptance_is_recorded_only_after_the_provider_accepted(fleet: Fleet) -> None:
    seen: list[DeliveryStatus] = []

    async def look(_message: OutgoingEmail) -> None:
        seen.append((await only(fleet)).status)

    fleet.mailbox.before_send = look
    assert (await only(fleet)).accepted_at is None
    await fleet.deliver()

    delivery = await only(fleet)
    assert seen == [DeliveryStatus.SENDING]
    assert (delivery.status, delivery.attempts) == (DeliveryStatus.ACCEPTED, 1)
    assert delivery.accepted_at is not None and delivery.provider == "test"
    (message,) = fleet.mailbox.sent
    assert message.to == fleet[DISPATCHER].email
    assert fleet.shipment["reference"] in message.subject and "Critical" in message.subject
    assert message.message_id == str(delivery.id)
    # Settled: nothing is sent again.
    await fleet.deliver()
    assert len(fleet.mailbox.sent) == 1


async def test_temporary_failures_are_retried_under_the_same_message_id(fleet: Fleet) -> None:
    fleet.mailbox.failures = [TemporaryEmailError("provider_unreachable")] * 3
    ids: list[str] = []

    async def note(message: OutgoingEmail) -> None:
        ids.append(message.message_id)

    fleet.mailbox.before_send = note
    for _ in range(4):
        await fleet.deliver()
        await asyncio.sleep(0.01)
    delivery = await only(fleet)
    assert (delivery.status, delivery.attempts) == (DeliveryStatus.ACCEPTED, 4)
    assert len(ids) == 4 and len(set(ids)) == 1
    assert len(fleet.mailbox.sent) == 1


async def test_retries_back_off_and_end_in_the_dead_state(fleet: Fleet) -> None:
    fleet.mailbox.failures = [TemporaryEmailError("message_deferred")] * 10
    slow = {"email_retry_backoff_seconds": 60.0, "email_retry_backoff_max_seconds": 200.0}
    waits = []
    for _ in range(4):
        await fleet.deliver(**slow, email_max_attempts=4)
        delivery = await only(fleet)
        waits.append((delivery.next_attempt_at - datetime.now(UTC)).total_seconds())
        await fleet.change(
            NotificationDelivery,
            NotificationDelivery.id == delivery.id,
            next_attempt_at=datetime.now(UTC),
        )
    # 60, 120, then capped at 200; up to a quarter less by jitter.
    for wait, full in zip(waits[:3], (60, 120, 200), strict=True):
        assert full * 0.7 < wait <= full
    delivery = await only(fleet)
    assert (delivery.status, delivery.last_error) == (DeliveryStatus.DEAD, "message_deferred")
    assert fleet.mailbox.sent == [] and delivery.accepted_at is None


async def test_a_permanent_failure_is_not_retried(fleet: Fleet) -> None:
    fleet.mailbox.failures = [PermanentEmailError("recipient_refused")]
    await fleet.deliver()
    delivery = await only(fleet)
    assert (delivery.status, delivery.attempts) == (DeliveryStatus.FAILED, 1)
    await fleet.deliver()
    assert fleet.mailbox.sent == []


async def test_an_address_that_cannot_exist_never_reaches_the_provider(fleet: Fleet) -> None:
    await fleet.change(
        User, User.id == fleet[DISPATCHER].user_id, email=f"{fleet.tenants.prefix} no address"
    )
    await fleet.deliver()
    delivery = await only(fleet)
    assert (delivery.status, delivery.last_error) == (DeliveryStatus.FAILED, "invalid_address")
    assert fleet.mailbox.sent == []


async def test_a_bug_in_the_provider_costs_attempts_not_the_worker(fleet: Fleet) -> None:
    fleet.mailbox.failures = [RuntimeError("bug")]
    await fleet.runner().run_batch()
    delivery = await only(fleet)
    assert (delivery.status, delivery.last_error) == (DeliveryStatus.PENDING, "internal_error")


async def test_a_failed_message_can_be_queued_again_by_an_administrator(fleet: Fleet) -> None:
    fleet.mailbox.failures = [PermanentEmailError("message_refused")]
    await fleet.deliver()
    owner, delivery = fleet[OWNER], await only(fleet)
    listed = (await owner.get("/notification-deliveries?status=failed")).json()
    assert [item["last_error"] for item in listed["items"]] == ["message_refused"]
    assert fleet[DISPATCHER].email not in str(listed)

    path = f"/notification-deliveries/{delivery.id}/retry"
    assert (await fleet[DISPATCHER].post(path)).status_code == 403
    assert (await owner.post(path)).json()["status"] == "pending"
    assert (await owner.post(path)).status_code == 409
    assert await fleet.tenants.audit_events(fleet.organization_id, "notification_delivery.retry")
    await fleet.deliver()
    assert (await only(fleet)).status is DeliveryStatus.ACCEPTED


# --------------------------------------------------- crashes and concurrency
async def test_a_worker_killed_while_sending_is_replaced_after_its_lease(fleet: Fleet) -> None:
    async def die(_message: OutgoingEmail) -> None:
        raise asyncio.CancelledError

    fleet.mailbox.before_send = die
    with pytest.raises(asyncio.CancelledError):
        await fleet.runner("killed").run_batch()
    fleet.mailbox.before_send = None
    delivery = await only(fleet)
    assert (delivery.status, delivery.locked_by) == (DeliveryStatus.SENDING, "killed")

    # Not before the lease ends: the first worker might still be alive.
    assert await fleet.runner("next").run_batch() == 0
    await expire_lease(fleet)
    assert await fleet.runner("next").run_batch() == 1
    delivery = await only(fleet)
    assert (delivery.status, delivery.attempts) == (DeliveryStatus.ACCEPTED, 2)


async def expire_lease(fleet: Fleet) -> None:
    await fleet.change(
        NotificationDelivery,
        NotificationDelivery.organization_id == fleet.organization_id,
        lease_expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )


async def test_a_message_that_kills_every_worker_ends(fleet: Fleet) -> None:
    async def die(_message: OutgoingEmail) -> None:
        raise asyncio.CancelledError

    fleet.mailbox.before_send = die
    for _ in range(3):
        with pytest.raises(asyncio.CancelledError):
            await fleet.runner(email_max_attempts=3).run_batch()
        await expire_lease(fleet)
    await fleet.runner(email_max_attempts=3).run_batch()
    delivery = await only(fleet)
    assert (delivery.status, delivery.last_error) == (DeliveryStatus.DEAD, "worker_lost")


async def test_a_worker_that_lost_its_lease_cannot_settle(fleet: Fleet) -> None:
    async def lose(_message: OutgoingEmail) -> None:
        fleet.mailbox.before_send = None
        await expire_lease(fleet)
        await fleet.runner("second").run_batch()

    fleet.mailbox.failures = []
    fleet.mailbox.before_send = lose
    first = fleet.runner("first")
    await first.run_batch()
    delivery = await only(fleet)
    # The second worker's result stands (attempt 2), not the first one's.
    assert (delivery.status, delivery.attempts) == (DeliveryStatus.ACCEPTED, 2)


async def test_the_lease_is_kept_while_a_slow_provider_answers(fleet: Fleet) -> None:
    other: list[int] = []

    async def slow(_message: OutgoingEmail) -> None:
        await asyncio.sleep(1.3)
        other.append(await fleet.runner("other", email_lease_seconds=1).run_batch())

    fleet.mailbox.before_send = slow
    await fleet.runner("slow", email_lease_seconds=1).run_batch()
    assert other == [0]
    assert len(fleet.mailbox.sent) == 1


async def test_concurrent_workers_send_each_message_once(tenants: TenancyHarness) -> None:
    fleet = await build_fleet(tenants)
    for ago in range(5):
        # Escalation, recovery, escalation ... : each one is news.
        severe = ago % 2 == 0
        await fleet.delay(
            DelayStatus.SEVERELY_DELAYED if severe else DelayStatus.ON_TIME,
            DelayStatus.ON_TIME if severe else DelayStatus.SEVERELY_DELAYED,
            ago=100 - 10 * ago,
        )
    queued = (await fleet.dispatch()).deliveries
    assert queued == 6

    async def drain(name: str) -> None:
        runner = fleet.runner(name)
        while await runner.run_batch():
            pass

    await asyncio.gather(*(drain(f"w{index}") for index in range(5)))
    assert len(fleet.mailbox.sent) == queued
    assert len({message.message_id for message in fleet.mailbox.sent}) == queued


async def test_a_database_outage_after_acceptance_does_not_send_twice(
    fleet: Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    write, failures = DeliveryRunner._write, [1, 2]

    async def flaky(self: DeliveryRunner, *args: object, **kwargs: object) -> bool:
        if failures:
            failures.pop()
            raise OperationalError("UPDATE", {}, ConnectionResetError())
        return await write(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(DeliveryRunner, "_write", flaky)
    await fleet.deliver()
    assert (await only(fleet)).status is DeliveryStatus.ACCEPTED
    assert len(fleet.mailbox.sent) == 1


async def test_an_accepted_message_is_recorded_after_a_long_database_outage(
    fleet: Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The result is known only here: giving up early would send the message twice."""
    write, sleep, waited = DeliveryRunner._write, asyncio.sleep, 0.0

    async def unavailable(self: DeliveryRunner, *args: object, **kwargs: object) -> bool:
        if waited < 60:
            raise OperationalError("UPDATE", {}, ConnectionResetError())
        return await write(self, *args, **kwargs)  # type: ignore[arg-type]

    async def skip(seconds: float) -> None:
        nonlocal waited
        waited += seconds
        await sleep(0)

    monkeypatch.setattr(DeliveryRunner, "_write", unavailable)
    monkeypatch.setattr("app.services.notifications.delivery._pause", skip)
    await fleet.deliver()
    assert (await only(fleet)).status is DeliveryStatus.ACCEPTED
    assert len(fleet.mailbox.sent) == 1
    assert 60 <= waited <= fleet.settings.email_lease_seconds


# -------------------------------------------- what changed since it was queued
async def suppressed(fleet: Fleet, reason: str) -> None:
    await fleet.deliver()
    delivery = await only(fleet)
    assert (delivery.status, delivery.last_error) == (DeliveryStatus.SUPPRESSED, reason)
    assert fleet.mailbox.sent == []


async def test_a_preference_changed_while_queued_is_respected(fleet: Fleet) -> None:
    await fleet.prefer(DISPATCHER, "shipment", email=False)
    await suppressed(fleet, "preference_disabled")


async def test_a_deactivated_member_gets_no_email(fleet: Fleet) -> None:
    await fleet.change(
        OrganizationMembership,
        OrganizationMembership.user_id == fleet[DISPATCHER].user_id,
        status=MembershipStatus.DEACTIVATED,
        deactivated_at=datetime.now(UTC),
    )
    await suppressed(fleet, "recipient_inactive")


async def test_a_deactivated_account_gets_no_email(fleet: Fleet) -> None:
    await fleet.change(User, User.id == fleet[DISPATCHER].user_id, is_active=False)
    await suppressed(fleet, "recipient_inactive")


async def test_a_suspended_organization_sends_no_email(fleet: Fleet) -> None:
    await fleet.change(
        Organization,
        Organization.id == fleet.organization_id,
        status=OrganizationStatus.SUSPENDED,
    )
    await suppressed(fleet, "organization_inactive")


async def test_a_role_without_the_permission_gets_no_email(tenants: TenancyHarness) -> None:
    fleet = await build_fleet(tenants, (OWNER, MANAGER))
    await fleet.prefer(OWNER, "security", in_app=False)
    await fleet.suspicious()
    await fleet.dispatch()
    await fleet.change(
        OrganizationMembership,
        OrganizationMembership.user_id == fleet[MANAGER].user_id,
        role=OrganizationRole.ANALYST,
    )
    await suppressed(fleet, "not_permitted")


async def test_yesterdays_news_is_not_mailed(fleet: Fleet) -> None:
    await fleet.change(
        Notification,
        Notification.organization_id == fleet.organization_id,
        occurred_at=datetime.now(UTC) - timedelta(hours=25),
    )
    await suppressed(fleet, "expired")


async def test_one_recipient_gets_a_bounded_number_of_messages(fleet: Fleet) -> None:
    await fleet.deliver(email_max_per_recipient_per_hour=1)
    await fleet.delay(DelayStatus.ON_TIME, DelayStatus.SEVERELY_DELAYED)
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    await fleet.dispatch()
    await fleet.deliver(email_max_per_recipient_per_hour=1)
    assert [item.last_error for item in await fleet.deliveries()] == [None, "rate_limited"]
    # It is still in the inbox.
    assert (await fleet[DISPATCHER].get("/notifications/unread-count")).json()["unread"] == 3


async def test_a_message_over_the_limit_appears_in_the_inbox_even_of_an_email_reader(
    fleet: Fleet,
) -> None:
    """Whoever switched the inbox off relies on e-mail: the excess must not vanish."""
    await fleet.deliver(email_max_per_recipient_per_hour=1)
    choice = {"in_app": False, "in_app_min_severity": "info"}
    await fleet.prefer(
        DISPATCHER, "shipment", **{**choice, "email": True, "email_min_severity": "critical"}
    )
    await fleet.delay(DelayStatus.ON_TIME, DelayStatus.SEVERELY_DELAYED)
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    await fleet.dispatch()
    unread = "/notifications/unread-count"
    before = (await fleet[DISPATCHER].get(unread)).json()["unread"]
    await fleet.deliver(email_max_per_recipient_per_hour=1)
    assert [item.last_error for item in await fleet.deliveries()] == [None, "rate_limited"]
    assert (await fleet[DISPATCHER].get(unread)).json()["unread"] == before + 1


async def test_impatient_administrators_queue_a_failed_message_once(fleet: Fleet) -> None:
    fleet.mailbox.failures = [PermanentEmailError("message_refused")]
    await fleet.deliver()
    path = f"/notification-deliveries/{(await only(fleet)).id}/retry"
    answers = await asyncio.gather(*(fleet[OWNER].post(path) for _ in range(6)))
    assert sorted(item.status_code for item in answers) == [200, 409, 409, 409, 409, 409]
    await fleet.deliver()
    assert len(fleet.mailbox.sent) == 1


async def test_a_manual_retry_does_not_reach_somebody_who_left(fleet: Fleet) -> None:
    fleet.mailbox.failures = [PermanentEmailError("message_refused")]
    await fleet.deliver()
    delivery = await only(fleet)
    await fleet.change(
        OrganizationMembership,
        OrganizationMembership.user_id == fleet[DISPATCHER].user_id,
        status=MembershipStatus.DEACTIVATED,
        deactivated_at=datetime.now(UTC),
    )
    response = await fleet[OWNER].post(f"/notification-deliveries/{delivery.id}/retry")
    assert response.status_code == 200
    await fleet.deliver()
    assert (await only(fleet)).last_error == "recipient_inactive"
    assert fleet.mailbox.sent == []


# ------------------------------------------------------------------- contents
async def test_templates_escape_and_carry_no_position(fleet: Fleet) -> None:
    hostile = notification_email(
        organization='Evil <script>alert("1")</script>',
        severity=AlertSeverity.CRITICAL,
        title="<img src=x onerror=alert(1)>",
        body="a & b",
        url="https://fleet.example.com",
    )
    assert "<script>" not in hostile.html and "<img" not in hostile.html
    assert "a &amp; b" in hostile.html and "a & b" in hostile.text

    await fleet.prefer(DISPATCHER, "vehicle", email=True, email_min_severity="info")
    await fleet.deviation()
    await fleet.dispatch()
    await fleet.deliver(app_public_url="https://fleet.example.com")
    message = fleet.mailbox.sent[-1]
    for text in (message.subject, message.text, message.html):
        assert "52.12" not in text and "13.65" not in text
        assert str(fleet.vehicle_id) not in text
    assert "https://fleet.example.com" in message.html
    assert "FleetPulse" in message.html and fleet.tenants.prefix in message.html


async def test_the_whole_way_through_a_real_smtp_server(fleet: Fleet) -> None:
    async with SmtpServer(replies={"RCPT": ["451 greylisted, try later"]}) as server:
        provider = SmtpEmailProvider(
            Sender("noreply@fleetpulse.example", "FleetPulse"),
            host="127.0.0.1",
            port=server.port,
            security="none",
            username=None,
            password=None,
            timeout_seconds=5,
        )
        fleet.mailbox = provider  # type: ignore[assignment]
        await fleet.deliver()
        first = await only(fleet)
        await asyncio.sleep(0.01)
        await fleet.deliver()
    assert first.last_error in ("recipient_deferred", None)
    (received,) = server.received
    assert received["Message-ID"] == f"<{first.id}@fleetpulse.example>"
    assert received["To"] == fleet[DISPATCHER].email
    assert (await only(fleet)).status is DeliveryStatus.ACCEPTED


# ----------------------------------------------------------------- invitations
def code(message: OutgoingEmail) -> str:
    found = re.search(r"^ {4}(\S+)$", message.text, re.MULTILINE)
    assert found is not None
    return found.group(1)


@pytest_asyncio.fixture
async def inviting(tenants: TenancyHarness) -> Fleet:
    fleet = await build_fleet(tenants, (OWNER, ADMIN))
    tenants.app.state.settings = fleet.settings
    return fleet


def invitee(fleet: Fleet, name: str = "new") -> str:
    return f"{fleet.tenants.prefix}-{name}-{uuid4().hex[:6]}@example.test"


async def invite(fleet: Fleet, email: str, **values: object) -> dict[str, object]:
    path = f"/organizations/{fleet.organization_id}/invitations"
    return await created(
        await fleet[OWNER].post(path, {"email": email, "role": "dispatcher", **values})
    )


async def preview(fleet: Fleet, token: str) -> int:
    response = await fleet.tenants.client.post(f"{API}/invitations/preview", json={"token": token})
    return int(response.status_code)


async def test_an_invitation_is_mailed_with_a_code_of_its_own(inviting: Fleet) -> None:
    email = invitee(inviting)
    issued = await invite(inviting, email, send_email=True)
    assert issued["email_queued"] is True
    await inviting.deliver()
    (message,) = inviting.mailbox.sent
    mailed, returned = code(message), str(issued["token"])
    assert message.to == email and mailed != returned
    # The inviter's token never leaves in a message, and no code is in a link.
    assert returned not in message.text + message.html
    assert "href" not in message.html or mailed not in message.html.split("href")[1][:200]
    assert await preview(inviting, returned) == 200
    assert await preview(inviting, mailed) == 200

    joined = await inviting.tenants.client.post(
        f"{API}/invitations/register", json={"token": mailed, "password": PASSWORD}
    )
    assert joined.status_code == 201, joined.text
    # One invitation, one use, whichever code was used.
    assert await preview(inviting, returned) == 404
    assert await preview(inviting, mailed) == 404


async def test_no_code_is_stored_queued_or_logged(
    inviting: Fleet, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("DEBUG")
    await invite(inviting, invitee(inviting), send_email=True)
    await inviting.deliver()
    mailed = code(inviting.mailbox.sent[0])
    assert mailed not in caplog.text
    (delivery,) = await inviting.deliveries()
    assert mailed not in str(vars(delivery))
    events = await inviting.tenants.audit_events(inviting.organization_id, "invitation.create")
    assert events[0].details["email_queued"] is True and mailed not in str(events[0].details)


async def test_revoking_stops_a_queued_invitation(inviting: Fleet) -> None:
    issued = await invite(inviting, invitee(inviting), send_email=True)
    path = f"/organizations/{inviting.organization_id}/invitations/{issued['id']}"
    assert (await inviting[OWNER].post(f"{path}/revoke")).status_code == 200
    await suppressed(inviting, "invitation_closed")


async def test_resending_replaces_both_codes(inviting: Fleet) -> None:
    issued = await invite(inviting, invitee(inviting), send_email=True)
    await inviting.deliver()
    path = f"/organizations/{inviting.organization_id}/invitations/{issued['id']}/resend"
    again = await inviting[OWNER].post(path, {"send_email": True})
    assert again.status_code == 200
    old = [str(issued["token"]), code(inviting.mailbox.sent[0])]
    assert [await preview(inviting, token) for token in old] == [404, 404]
    await inviting.deliver()
    assert await preview(inviting, code(inviting.mailbox.sent[1])) == 200
    # Without a body, as before this feature.
    assert (await inviting[OWNER].post(path)).json()["email_queued"] is False
    assert len(await inviting.deliveries()) == 2


async def test_email_invitations_are_refused_when_impossible_or_too_many(
    tenants: TenancyHarness, inviting: Fleet
) -> None:
    path = f"/organizations/{inviting.organization_id}/invitations"
    body = {"role": "analyst", "send_email": True}
    tenants.app.state.settings = inviting.settings.model_copy(
        update={"email_max_invitations_per_day": 1}
    )
    owner = inviting[OWNER]
    assert (await owner.post(path, {**body, "email": invitee(inviting)})).status_code == 201
    limited = await owner.post(path, {**body, "email": invitee(inviting)})
    assert limited.status_code == 429 and "Retry-After" in limited.headers

    tenants.app.state.settings = tenants.settings.model_copy(update={"email_provider": "disabled"})
    refused = invitee(inviting, "refused")
    assert (await owner.post(path, {**body, "email": refused})).status_code == 409
    # Refused as a whole: the invitation was not created silently.
    listed = (await owner.get(path)).json()["items"]
    assert refused not in {item["email"] for item in listed} and len(listed) == 1


async def test_an_admin_cannot_mail_an_invitation_above_their_role(inviting: Fleet) -> None:
    path = f"/organizations/{inviting.organization_id}/invitations"
    body = {"email": invitee(inviting), "role": "owner", "send_email": True}
    assert (await inviting[ADMIN].post(path, body)).status_code == 403
    assert await inviting.deliveries() == []


async def test_mailboxes_are_separate(tenants: TenancyHarness) -> None:
    """One worker serves every tenant; each message goes to its own members only."""
    first = await build_fleet(tenants, (OWNER, DISPATCHER))
    second = await build_fleet(tenants, (OWNER, DISPATCHER))
    second.mailbox = first.mailbox
    await first.delay(DelayStatus.SEVERELY_DELAYED)
    await second.delay(DelayStatus.SEVERELY_DELAYED)
    await first.dispatch()
    await first.deliver()
    for fleet in (first, second):
        (message,) = first.mailbox.to(fleet[DISPATCHER])
        assert fleet.shipment["reference"] in message.subject
    assert len(first.mailbox.sent) == 2
