"""Worker heartbeats, liveness, bounded shutdown and Kafka connectivity."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
from aiokafka.errors import KafkaConnectionError

from app.core.config import Settings
from app.infrastructure import kafka_consumer
from app.infrastructure.kafka_consumer import KafkaGpsConsumer
from app.observability.metrics import KAFKA_CONNECTED, WORKER_HEARTBEAT, WORKER_UP
from app.observability.server import WorkerObservabilityServer
from app.workers.runtime import WorkerObservability, run_until_stopped


def observability(now: list[float], **settings: Any) -> WorkerObservability:
    return WorkerObservability(
        Settings(_env_file=None, worker_stall_seconds=60, **settings),
        "test-heartbeat",
        clock=lambda: now[0],
    )


def test_a_worker_that_stops_beating_is_neither_live_nor_ready() -> None:
    now = [100.0]
    worker = observability(now)
    assert worker.is_live()  # starting up: nothing to judge yet
    worker.set_ready(True)
    now[0] += 60
    assert worker.is_live() and worker.is_ready()
    now[0] += 1
    assert not worker.is_live() and not worker.is_ready()
    worker.beat()
    assert worker.is_live() and worker.is_ready()


def test_a_dependency_outage_makes_a_worker_unready_but_not_dead() -> None:
    now = [100.0]
    worker = observability(now)
    for _ in range(100):  # every retry reports, for much longer than the limit
        worker.set_ready(False)
        now[0] += 30
    assert worker.is_live()
    assert not worker.is_ready()
    assert WORKER_UP.labels("test-heartbeat")._value.get() == 0


def test_polling_for_a_stop_counts_as_progress() -> None:
    """Long jobs ask between batches whether to stop; that is their heartbeat."""
    now = [100.0]
    worker = observability(now)
    worker.set_ready(True)
    stop = asyncio.Event()
    should_stop = worker.stop_check(stop)
    for _ in range(5):
        now[0] += 50
        assert should_stop() is False
    assert worker.is_live()
    stop.set()
    assert should_stop() is True


def test_the_heartbeat_is_exported() -> None:
    worker = observability([1.0])
    WORKER_HEARTBEAT.labels("test-heartbeat").set(0)
    worker.beat()
    assert WORKER_HEARTBEAT.labels("test-heartbeat")._value.get() > 1_700_000_000


@pytest.mark.asyncio
async def test_the_liveness_endpoint_reports_a_wedged_loop() -> None:
    live = True
    server = WorkerObservabilityServer(
        host="127.0.0.1", port=0, readiness=lambda: True, liveness=lambda: live
    )
    await server.start()

    async def get(path: str) -> tuple[int, dict[str, str]]:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(f"GET {path} HTTP/1.1\r\n\r\n".encode())
        head, body = (await reader.read()).split(b"\r\n\r\n", 1)
        writer.close()
        return int(head.split()[1]), json.loads(body)

    try:
        assert await get("/health/live") == (200, {"status": "live"})
        live = False
        assert await get("/health/live") == (503, {"status": "stalled"})
    finally:
        await server.close()


# -------------------------------------------------------------- bounded shutdown
@pytest.mark.asyncio
async def test_work_in_flight_is_finished_after_a_stop() -> None:
    stop, done = asyncio.Event(), []

    async def work() -> int:
        await stop.wait()
        await asyncio.sleep(0.01)
        done.append("committed")
        return 7

    asyncio.get_running_loop().call_later(0.01, stop.set)
    assert await run_until_stopped(work(), stop, grace_seconds=5) == 7
    assert done == ["committed"]


@pytest.mark.asyncio
async def test_work_that_does_not_finish_in_time_is_abandoned() -> None:
    stop = asyncio.Event()
    cancelled = []

    async def stuck() -> int:
        try:
            await asyncio.sleep(3600)
            return 1
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    stop.set()
    assert await run_until_stopped(stuck(), stop, grace_seconds=0.01) is None
    assert cancelled == [True]


@pytest.mark.asyncio
async def test_a_failure_is_raised_before_and_after_a_stop() -> None:
    async def broken() -> None:
        raise RuntimeError("boom")

    stop = asyncio.Event()
    with pytest.raises(RuntimeError, match="boom"):
        await run_until_stopped(broken(), stop, grace_seconds=1)
    stop.set()
    with pytest.raises(RuntimeError, match="boom"):
        await run_until_stopped(broken(), stop, grace_seconds=1)


# ------------------------------------------------------------ Kafka connectivity
class FakeConsumer:
    """The broker side of one consumer: polls are empty, metadata may fail."""

    def __init__(self, stop: asyncio.Event, reachable: list[bool]) -> None:
        self._stop = stop
        self._reachable = reachable

    def __call__(self, *_: Any, **__: Any) -> FakeConsumer:
        return self

    async def getmany(self, **_: Any) -> dict[Any, Any]:
        await asyncio.sleep(0)
        return {}

    def assignment(self) -> set[Any]:
        return set()

    async def topics(self) -> set[str]:
        reachable = self._reachable.pop(0)
        if not self._reachable:
            self._stop.set()
        if not reachable:
            raise KafkaConnectionError("no broker")
        return {"gps.events"}


@pytest.mark.asyncio
async def test_the_consumer_reports_whether_it_can_reach_kafka(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = asyncio.Event()
    monkeypatch.setattr(
        kafka_consumer, "AIOKafkaConsumer", FakeConsumer(stop, [True, False, False, True])
    )
    consumer = KafkaGpsConsumer(
        bootstrap_servers="broker:9092",
        topic="gps.events",
        group_id="g",
        partitions=1,
        replication_factor=1,
        poll_timeout_seconds=0.01,
        service=None,  # type: ignore[arg-type]
        consumer_name="test-connectivity",
        connectivity_interval_seconds=0,
    )
    consumer._started = True
    seen: list[bool] = []

    await consumer.run(stop, on_health=seen.append)

    # An outage is reported on every poll, and never ends the worker.
    assert seen == [True, False, False, True]
    assert KAFKA_CONNECTED.labels("test-connectivity")._value.get() == 1


def test_one_wedged_loop_stops_the_heartbeat_of_the_notification_worker() -> None:
    from app.workers.notification_worker import LoopHealth

    reports: list[bool] = []
    health = LoopHealth(["dispatch", "deliver"], reports.append)
    health("dispatch", True)
    health("dispatch", True)
    assert reports == []  # "deliver" has not moved yet
    health("deliver", True)
    assert reports == [True]
    health("dispatch", True)
    health("dispatch", True)
    assert reports == [True]
    # A failing loop is reported at once, and readiness needs both again.
    health("deliver", False)
    assert reports == [True, False]
    health("dispatch", True)
    health("deliver", True)
    assert reports[-1] is True
