"""The notification worker as a process: outages, kills, shutdown and its CLI."""

from __future__ import annotations

import asyncio
import contextlib
import os
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy.engine import make_url

from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.models import IntelligenceEvent
from app.models.enums import DelayStatus, DeliveryStatus
from app.security.permissions import OrganizationRole
from app.workers.notification_worker import NotificationWorker
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import TenancyHarness
from tests.smtp_server import SmtpServer

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, DISPATCHER = OrganizationRole.OWNER, OrganizationRole.DISPATCHER


@pytest_asyncio.fixture
async def fleet(tenants: TenancyHarness) -> Fleet:
    return await build_fleet(tenants, (OWNER, DISPATCHER))


async def until(check: Callable[[], Awaitable[Any]], seconds: float = 20) -> Any:
    async with asyncio.timeout(seconds):
        while not (found := await check()):
            await asyncio.sleep(0.05)
    return found


class Proxy:
    """A TCP proxy to PostgreSQL that can be cut and restored."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.port = 0

    async def open(self) -> None:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def cut(self) -> None:
        assert self._server is not None
        self._server.close()
        for writer in list(self._writers):
            writer.transport.abort()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        upstream_reader, upstream = await asyncio.open_connection(*self._target)
        self._writers |= {writer, upstream}

        async def pump(source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
            with contextlib.suppress(OSError):
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()
            sink.close()

        await asyncio.gather(pump(reader, upstream), pump(upstream_reader, writer))
        self._writers -= {writer, upstream}


@contextlib.asynccontextmanager
async def running(
    fleet: Fleet, *, factory: Any = None, **overrides: Any
) -> AsyncIterator[list[bool]]:
    """The worker's loops in this process; yields the health it reports."""
    stop = asyncio.Event()
    health: list[bool] = []
    worker = NotificationWorker(
        factory or fleet.tenants.factory,
        fleet.settings.model_copy(update={"notification_poll_interval_seconds": 0.05, **overrides}),
        fleet.mailbox,
        worker_id="in-process",
        stop_event=stop,
        on_health=health.append,
    )
    task = asyncio.create_task(worker.run())
    try:
        yield health
    finally:
        stop.set()
        await asyncio.wait_for(task, 15)


async def statuses(fleet: Fleet) -> list[DeliveryStatus]:
    return [item.status for item in await fleet.deliveries()]


async def test_a_database_outage_is_survived_and_nothing_is_lost(fleet: Fleet) -> None:
    url = make_url(get_settings().database_url.get_secret_value())
    proxy = Proxy(url.host or "127.0.0.1", url.port or 5432)
    await proxy.open()
    through = url.set(host="127.0.0.1", port=proxy.port).render_as_string(hide_password=False)
    engine = create_engine(get_settings().model_copy(update={"database_url": SecretStr(through)}))
    try:
        async with running(fleet, factory=create_session_factory(engine)) as health:
            await until(lambda: asyncio.sleep(0, bool(health and health[-1])))
            await proxy.cut()
            await until(lambda: asyncio.sleep(0, not health[-1]))
            # The application goes on (another connection) while the worker cannot.
            await fleet.delay(DelayStatus.SEVERELY_DELAYED)
            await asyncio.sleep(0.3)
            assert await fleet.notifications() == []
            await proxy.open()
            await until(lambda: asyncio.sleep(0, len(fleet.mailbox.sent) == 1))
            await until(lambda: asyncio.sleep(0, health[-1]))
    finally:
        await engine.dispose()
        with contextlib.suppress(Exception):
            await proxy.cut()
    assert await statuses(fleet) == [DeliveryStatus.ACCEPTED]


async def test_a_hanging_provider_delays_neither_inbox_nor_shutdown(fleet: Fleet) -> None:
    entered, release = asyncio.Event(), asyncio.Event()

    async def hang(_message: object) -> None:
        entered.set()
        await release.wait()

    fleet.mailbox.before_send = hang
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    async with running(fleet):
        await asyncio.wait_for(entered.wait(), 20)
        await fleet.deviation()
        # The inbox is served although the provider holds a message.
        await until(lambda: _count(fleet, 2))
        assert await statuses(fleet) == [DeliveryStatus.SENDING]
        asyncio.get_running_loop().call_later(0.3, release.set)
    # Shutdown waited for the message in flight and recorded its result.
    assert await statuses(fleet) == [DeliveryStatus.ACCEPTED]


async def _count(fleet: Fleet, wanted: int) -> bool:
    return len(await fleet.notifications()) >= wanted


# ------------------------------------------------------------ separate process
def environment(smtp_port: int, **values: str) -> dict[str, str]:
    return {
        **os.environ,
        "EMAIL_PROVIDER": "smtp",
        "EMAIL_FROM_ADDRESS": "noreply@fleetpulse.example",
        "SMTP_HOST": "127.0.0.1",
        "SMTP_PORT": str(smtp_port),
        "SMTP_SECURITY": "none",
        "SMTP_TIMEOUT_SECONDS": "4",
        "EMAIL_LEASE_SECONDS": "10",
        "NOTIFICATION_POLL_INTERVAL_SECONDS": "0.1",
        "WORKER_METRICS_PORT": "0",
        **values,
    }


async def spawn(env: dict[str, str], *args: str) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.workers.notification_worker",
        *args,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )


async def test_a_killed_process_is_replaced_without_losing_or_repeating(fleet: Fleet) -> None:
    """Killed (not stopped) while the provider holds the message."""
    await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    async with SmtpServer(replies={"RCPT": ["hang"]}) as server:
        first = await spawn(environment(server.port), "--duration-seconds", "60")
        try:

            async def sending() -> bool:
                return await statuses(fleet) == [DeliveryStatus.SENDING] and bool(server.commands)

            await until(sending, 30)
            await until(lambda: asyncio.sleep(0, "RCPT" in server.commands), 10)
        finally:
            first.kill()
            await first.communicate()
        assert server.received == []
        assert await statuses(fleet) == [DeliveryStatus.SENDING]

        second = await spawn(environment(server.port), "--duration-seconds", "60")
        try:
            await until(lambda: asyncio.sleep(0, len(server.received) == 1), 40)

            async def settled() -> bool:
                return await statuses(fleet) == [DeliveryStatus.ACCEPTED]

            await until(settled)
        finally:
            second.kill()
            await second.communicate()
        (delivery,) = await fleet.deliveries()
        assert delivery.attempts == 2
        assert server.received[0]["Message-ID"] == f"<{delivery.id}@fleetpulse.example>"
    # The notifications were created once, by whichever process it was.
    assert len(await fleet.notifications()) == 1


async def test_once_and_requeue_from_the_command_line(fleet: Fleet) -> None:
    event_id = await fleet.delay(DelayStatus.SEVERELY_DELAYED)
    await fleet.change(IntelligenceEvent, IntelligenceEvent.id == event_id, notification_attempts=5)
    async with SmtpServer() as server:
        env = environment(server.port)

        async def run(*args: str) -> str:
            process = await spawn(env, *args)
            output, _ = await asyncio.wait_for(process.communicate(), 60)
            assert process.returncode == 0, output.decode()
            return output.decode()

        await run("--once")
        assert await fleet.notifications() == []  # set aside, all attempts used
        assert "Queued" in await run("--requeue-failed")
        output = await run("--once")
        assert await statuses(fleet) == [DeliveryStatus.ACCEPTED]
        assert len(server.received) == 1
    # Logs identify the work, never the person.
    assert fleet[DISPATCHER].email not in output
    assert fleet.shipment["reference"] not in output
