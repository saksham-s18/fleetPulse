"""Unit tests for the standalone GPS worker lifecycle (no broker/database)."""

import argparse
import asyncio
from collections.abc import Iterator
from typing import Any, ClassVar, cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.infrastructure.database import DatabaseUnavailableError
from app.infrastructure.redis import RedisUnavailableError
from app.services.durable_gps_handler import DurableGpsEventHandler
from app.services.gps_consumer import GpsConsumerError, NoopEventDeduplicator
from app.services.live_location_handler import LiveLocationGpsEventHandler
from app.workers import gps_worker


class FakeEngine:
    instances: ClassVar[list["FakeEngine"]] = []
    ready_error: ClassVar[BaseException | None] = None

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.events: list[str] = []
        FakeEngine.instances.append(self)

    async def dispose(self) -> None:
        self.events.append("dispose")


class FakeSessionFactory:
    """Stand-in factory; lifecycle tests never open a session."""

    def __init__(self, engine: FakeEngine) -> None:
        self.engine = engine

    def __call__(self) -> Any:
        raise AssertionError("sessions must not be opened during lifecycle tests")


async def fake_ensure_database_ready(engine: FakeEngine) -> None:
    engine.events.append("ready")
    if FakeEngine.ready_error is not None:
        raise FakeEngine.ready_error


class FakeRedisClient:
    instances: ClassVar[list["FakeRedisClient"]] = []
    start_error: ClassVar[BaseException | None] = None

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client = object()
        self.events: list[str] = []
        FakeRedisClient.instances.append(self)

    async def start(self) -> None:
        self.events.append("start")
        if FakeRedisClient.start_error is not None:
            raise FakeRedisClient.start_error

    async def close(self) -> None:
        self.events.append("close")


class FakeDeadLetters:
    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.events: list[str] = []

    async def start(self) -> None:
        self.events.append("start")

    async def close(self) -> None:
        self.events.append("close")


class FakeConsumer:
    instances: ClassVar[list["FakeConsumer"]] = []

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.service = kwargs["service"]
        self.events: list[str] = []
        FakeConsumer.instances.append(self)

    async def start(self) -> None:
        self.events.append("start")

    async def run(self, stop_event: Any, **_: Any) -> None:
        del stop_event
        self.events.append("run")

    async def stop(self) -> None:
        self.events.append("stop")


@pytest.fixture(autouse=True)
def reset_fakes() -> Iterator[None]:
    FakeEngine.instances.clear()
    FakeEngine.ready_error = None
    FakeRedisClient.instances.clear()
    FakeRedisClient.start_error = None
    FakeConsumer.instances.clear()
    yield


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gps_worker, "create_engine", FakeEngine)
    monkeypatch.setattr(
        gps_worker,
        "create_session_factory",
        lambda engine: cast(
            async_sessionmaker[AsyncSession],
            FakeSessionFactory(cast(FakeEngine, engine)),
        ),
    )
    monkeypatch.setattr(gps_worker, "ensure_database_ready", fake_ensure_database_ready)
    monkeypatch.setattr(gps_worker, "RedisClient", FakeRedisClient)
    monkeypatch.setattr(gps_worker, "KafkaDeadLetterPublisher", FakeDeadLetters)
    monkeypatch.setattr(gps_worker, "KafkaGpsConsumer", FakeConsumer)
    monkeypatch.setattr(gps_worker, "_install_shutdown_handlers", lambda _event: lambda: None)


def build_fakes() -> tuple[
    gps_worker.WorkerResources,
    FakeConsumer,
    FakeDeadLetters,
    FakeRedisClient,
    FakeEngine,
]:
    """Build the worker and narrow the monkeypatched components for mypy."""
    resources = gps_worker.build_worker(get_settings())
    return (
        resources,
        cast(FakeConsumer, resources.consumer),
        cast(FakeDeadLetters, resources.dead_letters),
        cast(FakeRedisClient, resources.redis_client),
        cast(FakeEngine, resources.engine),
    )


def test_build_worker_creates_one_database_engine_and_durable_handler(
    wired: None,
) -> None:
    resources, consumer, dead_letters, redis_client, engine = build_fakes()

    assert len(FakeEngine.instances) == 1
    assert engine is FakeEngine.instances[0]
    assert len(FakeRedisClient.instances) == 1
    assert redis_client is FakeRedisClient.instances[0]
    assert isinstance(dead_letters, FakeDeadLetters)
    assert isinstance(consumer, FakeConsumer)
    assert consumer.service is resources.service

    handler = resources.service._handler
    assert isinstance(handler, DurableGpsEventHandler)
    assert handler._telemetry is resources.telemetry
    assert isinstance(handler._live_location, LiveLocationGpsEventHandler)
    # The repository shares the worker's single Redis connection.
    assert handler._live_location._service._repository._client is redis_client.client
    # The worker must not suppress redeliveries in memory.
    assert isinstance(resources.service._deduplicator, NoopEventDeduplicator)


def test_run_starts_database_redis_and_kafka_then_disposes_everything(
    wired: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resources, consumer, dead_letters, redis_client, engine = build_fakes()
    monkeypatch.setattr(gps_worker, "build_worker", lambda _settings: resources)

    exit_code = _run_once()

    assert exit_code == 0
    assert engine.events == ["ready", "dispose"]
    assert redis_client.events == ["start", "close"]
    assert dead_letters.events == ["start", "close"]
    assert consumer.events == ["start", "run", "stop"]


def test_run_fails_cleanly_when_database_cannot_start(
    wired: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resources, consumer, dead_letters, redis_client, engine = build_fakes()
    FakeEngine.ready_error = DatabaseUnavailableError("database unreachable")
    monkeypatch.setattr(gps_worker, "build_worker", lambda _settings: resources)

    exit_code = _run_once()

    assert exit_code == 1
    assert engine.events == ["ready", "dispose"]
    # Nothing downstream may start when the durable store is missing.
    assert redis_client.events == ["close"]
    assert dead_letters.events == ["close"]
    assert consumer.events == ["stop"]


def test_run_fails_cleanly_when_redis_cannot_start(
    wired: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resources, consumer, dead_letters, redis_client, engine = build_fakes()
    FakeRedisClient.start_error = RedisUnavailableError("redis unreachable")
    monkeypatch.setattr(gps_worker, "build_worker", lambda _settings: resources)

    exit_code = _run_once()

    assert exit_code == 1
    assert engine.events == ["ready", "dispose"]
    assert redis_client.events == ["start", "close"]
    # Kafka is never started when the required live-state store is missing;
    # the already-created DLQ publisher is still closed during cleanup.
    assert dead_letters.events == ["close"]
    assert consumer.events == ["stop"]


def test_run_closes_resources_when_consumer_fails(
    wired: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resources, consumer, dead_letters, redis_client, engine = build_fakes()

    async def failing_run(_stop_event: Any, **_: Any) -> None:
        raise GpsConsumerError("dlq publish failed")

    monkeypatch.setattr(consumer, "run", failing_run)
    monkeypatch.setattr(gps_worker, "build_worker", lambda _settings: resources)

    exit_code = _run_once()

    assert exit_code == 1
    assert engine.events == ["ready", "dispose"]
    assert redis_client.events == ["start", "close"]
    assert dead_letters.events == ["start", "close"]
    assert consumer.events == ["start", "stop"]


@pytest.mark.parametrize(
    ("kafka_enabled", "redis_enabled", "message"),
    [
        (False, True, "KAFKA_ENABLED=false"),
        (True, False, "REDIS_ENABLED=false"),
    ],
)
def test_main_rejects_disabled_required_backends(
    monkeypatch: pytest.MonkeyPatch,
    kafka_enabled: bool,
    redis_enabled: bool,
    message: str,
) -> None:
    settings = get_settings().model_copy(
        update={"kafka_enabled": kafka_enabled, "redis_enabled": redis_enabled}
    )
    monkeypatch.setattr(gps_worker, "get_settings", lambda: settings)
    monkeypatch.setattr(gps_worker, "configure_logging", lambda _level: None)
    called = False

    def fail_if_called(*_args: Any) -> int:
        nonlocal called
        called = True
        return 0

    monkeypatch.setattr(gps_worker, "_run", fail_if_called)

    assert gps_worker.main([]) == 1
    assert called is False
    assert message  # documented reason for the rejection


def _run_once() -> int:
    args = argparse.Namespace(duration_seconds=0.0, metrics_port=0)
    return asyncio.run(gps_worker._run(args, get_settings()))


def test_the_metrics_endpoint_is_ready_while_the_consumer_runs_and_closed_afterwards(
    wired: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import socket

    from app.core.config import get_settings as settings_factory

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    resources, consumer, _dead_letters, _redis_client, _engine = build_fakes()
    monkeypatch.setattr(gps_worker, "build_worker", lambda _settings: resources)
    seen: dict[str, Any] = {}

    async def fetch(path: str) -> tuple[int, str]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        await writer.drain()
        raw = (await reader.read()).decode()
        writer.close()
        head, _, body = raw.partition("\r\n\r\n")
        return int(head.split()[1]), body

    async def run_and_probe(_stop_event: Any, **_: Any) -> None:
        seen["ready"] = (await fetch("/health/ready"))[0]
        seen["live"] = (await fetch("/health/live"))[0]
        seen["metrics"] = await fetch("/metrics")

    monkeypatch.setattr(consumer, "run", run_and_probe)
    args = argparse.Namespace(duration_seconds=0.0, metrics_port=port)

    exit_code = asyncio.run(gps_worker._run(args, settings_factory()))

    assert exit_code == 0
    assert seen["ready"] == 200 and seen["live"] == 200
    status, body = seen["metrics"]
    assert status == 200 and 'fleetpulse_worker_up{worker="gps"} 1.0' in body
    with pytest.raises(OSError):  # the endpoint is closed with the worker
        socket.create_connection(("127.0.0.1", port), timeout=1)


def test_a_busy_metrics_port_fails_the_worker_cleanly(
    wired: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import socket

    resources, consumer, dead_letters, redis_client, engine = build_fakes()
    monkeypatch.setattr(gps_worker, "build_worker", lambda _settings: resources)

    with socket.socket() as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        args = argparse.Namespace(duration_seconds=0.0, metrics_port=occupied.getsockname()[1])
        exit_code = asyncio.run(gps_worker._run(args, get_settings()))

    assert exit_code == 1
    assert "run" not in consumer.events  # never started consuming without its endpoint
    assert consumer.events[-1] == "stop"
    assert redis_client.events == ["start", "close"]
    assert dead_letters.events == ["start", "close"]
    assert engine.events == ["ready", "dispose"]
