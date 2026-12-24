"""The pipeline under random crashes, with several workers and two organizations.

The other tests stop a worker at one chosen moment. Here workers are cancelled at
arbitrary moments, also inside database calls, and the provider sometimes takes
a message although the answer is lost. What must hold afterwards does not depend
on the order of events, so it is checked at the end only.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
from collections import Counter
from datetime import timedelta

import pytest

from app.infrastructure.email import OutgoingEmail, TemporaryEmailError
from app.models.enums import DelayStatus, DeliveryStatus
from app.security.permissions import OrganizationRole
from app.services.notifications.delivery import DeliveryRunner
from app.services.notifications.dispatcher import NotificationDispatcher
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, DISPATCHER = OrganizationRole.OWNER, OrganizationRole.DISPATCHER
EVENTS = 12


class UnreliableProvider:
    """Refuses some messages, and loses the answer to some that it accepted."""

    name = "test"

    def __init__(self, chance: random.Random) -> None:
        self._chance = chance
        self.accepted: Counter[str] = Counter()
        self.recipients: dict[str, str] = {}

    async def send(self, message: OutgoingEmail) -> None:
        await asyncio.sleep(self._chance.random() * 0.02)
        luck = self._chance.random()
        if luck < 0.2:
            raise TemporaryEmailError("provider_unreachable")
        self.accepted[message.message_id] += 1
        self.recipients[message.message_id] = message.to
        if luck < 0.3:
            raise TemporaryEmailError("provider_error")


@pytest.mark.parametrize("seed", [1, 2, 3])
async def test_nothing_is_lost_or_mixed_up_whenever_workers_die(
    tenants: TenancyHarness, seed: int
) -> None:
    chance = random.Random(seed)
    fleets = [await build_fleet(tenants, (OWNER, DISPATCHER)) for _ in range(2)]
    expected: dict[str, Fleet] = {}
    for fleet in fleets:
        for _ in range(EVENTS):  # one state each, so none repeats another
            event_id = await fleet.suspicious()
            expected[str(event_id)] = fleet
        await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    settings = fleets[0].settings.model_copy(
        update={
            "notification_batch_size": 5,
            "email_max_attempts": 50,
            "email_max_per_recipient_per_hour": 10_000,
        }
    )
    provider = UnreliableProvider(chance)

    async def worker(number: int, *, mortal: bool) -> None:
        life = 0
        while True:
            life += 1
            dispatcher = NotificationDispatcher(tenants.factory, settings)
            runner = DeliveryRunner(
                tenants.factory, settings, provider, worker_id=f"w{number}-{life}"
            )
            # Shorter than the settings allow, so that dead workers are replaced soon.
            runner._lease = timedelta(seconds=1)

            async def work(
                dispatcher: NotificationDispatcher = dispatcher, runner: DeliveryRunner = runner
            ) -> None:
                while True:
                    await dispatcher.run_batch()
                    if not await runner.run_batch():
                        await asyncio.sleep(0.01)

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(work(), chance.uniform(0.01, 0.4) if mortal else None)

    async def settled() -> bool:
        open_states = {DeliveryStatus.PENDING, DeliveryStatus.SENDING}
        for fleet in fleets:
            rows = await fleet.notifications()
            mails = await fleet.deliveries()
            if len(rows) < EVENTS + 1 or any(mail.status in open_states for mail in mails):
                return False
        return True

    workers = [asyncio.create_task(worker(number, mortal=True)) for number in range(5)]
    await asyncio.sleep(4)
    workers.append(asyncio.create_task(worker(9, mortal=False)))
    try:
        async with asyncio.timeout(40):
            while not await settled():
                await asyncio.sleep(0.1)
    finally:
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

    for fleet in fleets:
        members = {actor.user_id for actor in fleet.members.values()}
        addresses = {actor.email for actor in fleet.members.values()}
        rows, mails = await fleet.notifications(), await fleet.deliveries()
        # Every event reached its recipients, once, inside its organization.
        told = Counter((row.event_id, row.user_id) for row in rows)
        assert set(told.values()) == {1}
        assert {row.user_id for row in rows} <= members
        security = [row for row in rows if row.event_type == "device.suspicious_activity"]
        assert {str(row.event_id) for row in security} == {
            event for event, owner in expected.items() if owner is fleet
        }
        assert len(mails) == len(rows)  # all of them critical
        # Every message was really accepted, and by nobody else's mailbox.
        for mail in mails:
            assert mail.status is DeliveryStatus.ACCEPTED, mail.last_error
            assert provider.accepted[str(mail.id)] >= 1
            assert provider.recipients[str(mail.id)] in addresses
