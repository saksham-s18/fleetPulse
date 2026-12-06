"""Unit tests for the standalone GPS replay worker.

No PostgreSQL or Redis is touched: the repository, session factory and Redis
repository are replaced by in-memory fakes. The real cursor/ordering/Redis
guarantees are covered by ``tests/integration/test_gps_replay.py``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from types import TracebackType
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.infrastructure.database import DatabaseUnavailableError
from app.infrastructure.redis import RedisUnavailableError
from app.models.gps_telemetry import GpsTelemetry
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import (
    LiveLocationRejectedError,
    LiveLocationRepository,
    LiveLocationStoreError,
)
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome
from app.workers import gps_replay

BASE = datetime(2099, 1, 1, 12, 0, tzinfo=UTC)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["--vehicle-id", str(uuid4()), "--shipment-id", str(uuid4())],
        ["--vehicle-id", "not-a-uuid"],
        ["--from", "2099-01-02T00:00:00+00:00", "--to", "2099-01-01T00:00:00+00:00"],
        ["--from", "2099-01-01T00:00:00"],  # naive timestamp
        ["--to", "yesterday"],
        ["--batch-size", "0"],
        ["--batch-size", "abc"],
        ["--batch-size", str(gps_replay.MAX_BATCH_SIZE + 1)],
        ["--max-events", "0"],
        ["--max-events", "-5"],
        ["--max-events", "1.5"],
        ["--mode", "rebuild"],
        ["--log-level", "LOUD"],
    ],
)
def test_main_rejects_invalid_arguments(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        gps_replay.main(argv)
    assert exit_info.value.code == 2


def test_parser_defaults_and_option_mapping() -> None:
    vehicle_id = uuid4()
    args = gps_replay.build_parser().parse_args([])
    assert gps_replay.options_from_args(args) == gps_replay.ReplayOptions()

    args = gps_replay.build_parser().parse_args(
        [
            "--vehicle-id",
            str(vehicle_id),
            "--from",
            "2099-01-01T13:00:00+01:00",
            "--batch-size",
            "7",
            "--max-events",
            "9",
        ]
    )
    options = gps_replay.options_from_args(args)
    assert options.vehicle_id == vehicle_id
    assert options.start == BASE
    assert options.start is not None and options.start.tzinfo is UTC
    assert (options.end, options.batch_size, options.max_events) == (None, 7, 9)


def test_parse_timestamp_normalises_offsets_to_utc() -> None:
    parsed = gps_replay._parse_timestamp("2099-01-01T13:00:00+05:30")
    assert parsed == datetime(2099, 1, 1, 7, 30, tzinfo=UTC)
    assert parsed.utcoffset() == timedelta(0)
    assert parsed == datetime(2099, 1, 1, 13, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))


def test_main_requires_redis_to_be_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    disabled = get_settings().model_copy(update={"redis_enabled": False})
    monkeypatch.setattr(gps_replay, "get_settings", lambda: disabled)
    monkeypatch.setattr(gps_replay, "configure_logging", lambda _level: None)

    def fail_run(*_: object) -> None:
        raise AssertionError("must not run without Redis")

    monkeypatch.setattr(gps_replay, "_run", fail_run)

    assert gps_replay.main([]) == gps_replay.EXIT_FAILED


def test_main_returns_130_on_keyboard_interrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    enabled = get_settings().model_copy(update={"redis_enabled": True})
    monkeypatch.setattr(gps_replay, "get_settings", lambda: enabled)
    monkeypatch.setattr(gps_replay, "configure_logging", lambda _level: None)

    def interrupted(coroutine: Any) -> None:
        coroutine.close()
        raise KeyboardInterrupt

    monkeypatch.setattr(asyncio, "run", interrupted)

    assert gps_replay.main([]) == gps_replay.EXIT_INTERRUPTED


# ---------------------------------------------------------------------------
# Fakes for the replay core
# ---------------------------------------------------------------------------


def make_row(index: int, *, recorded_at: datetime | None = None, latitude: float = 50.0) -> Any:
    """A telemetry row stand-in with the attributes the worker reads."""
    return GpsTelemetry(
        event_id=UUID(int=index + 1),
        vehicle_id=UUID(int=10_000),
        shipment_id=None,
        latitude=latitude,
        longitude=10.0,
        speed_kmh=30.0,
        heading=None,
        recorded_at=recorded_at or BASE + timedelta(seconds=index),
        received_at=BASE,
        schema_version="1.0",
    )


class FakeSession:
    def __init__(self, tracker: FakeSessionFactory) -> None:
        self.tracker = tracker

    async def __aenter__(self) -> FakeSession:
        self.tracker.open += 1
        self.tracker.opened += 1
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.tracker.open -= 1


class FakeSessionFactory:
    def __init__(self) -> None:
        self.open = 0
        self.opened = 0

    def __call__(self) -> FakeSession:
        return FakeSession(self)


class FakeDatabase:
    """In-memory stand-in for ``list_replay_batch`` honouring the keyset cursor."""

    def __init__(self, rows: list[Any], factory: FakeSessionFactory) -> None:
        self.rows = sorted(rows, key=lambda row: (row.recorded_at, row.event_id))
        self.factory = factory
        self.calls: list[dict[str, Any]] = []
        self.fail_on_call: int | None = None

    async def list_replay_batch(self, **kwargs: Any) -> list[Any]:
        assert self.factory.open == 1, "a session must be open while reading"
        self.calls.append(kwargs)
        if self.fail_on_call == len(self.calls):
            raise OperationalError("SELECT", {}, Exception("boom"))
        after = (kwargs["after_recorded_at"], kwargs["after_event_id"])
        remaining = [
            row
            for row in self.rows
            if after[0] is None or (row.recorded_at, row.event_id) > (after[0], after[1])
        ]
        return remaining[: kwargs["limit"]]


class FakeLiveRepository:
    def __init__(self, factory: FakeSessionFactory) -> None:
        self.factory = factory
        self.applied: list[UUID] = []
        self.behaviour: Callable[[LiveLocationWrite], LocationUpdateOutcome] = lambda _write: (
            LocationUpdateOutcome.APPLIED
        )
        self.sessions_open_during_apply: list[int] = []

    async def apply(self, write: LiveLocationWrite) -> LocationUpdateOutcome:
        self.sessions_open_during_apply.append(self.factory.open)
        self.applied.append(write.event_id)
        return self.behaviour(write)


class Harness:
    def __init__(self, rows: list[Any], monkeypatch: pytest.MonkeyPatch) -> None:
        self.factory = FakeSessionFactory()
        self.db = FakeDatabase(rows, self.factory)
        self.live = FakeLiveRepository(self.factory)
        database = self.db

        async def list_replay_batch(_repo: object, **kwargs: Any) -> list[Any]:
            return await database.list_replay_batch(**kwargs)

        monkeypatch.setattr(GpsTelemetryRepository, "list_replay_batch", list_replay_batch)
        self.resources = cast(
            gps_replay.ReplayResources,
            type(
                "Resources",
                (),
                {
                    "session_factory": cast(async_sessionmaker[AsyncSession], self.factory),
                    "live_location": cast(LiveLocationRepository, self.live),
                },
            )(),
        )

    async def run(self, **options: Any) -> gps_replay.ReplayStats:
        stats = gps_replay.ReplayStats()
        await gps_replay.replay(
            self.resources, gps_replay.ReplayOptions(**options), stats, run_id="test"
        )
        return stats


def rows(count: int) -> list[Any]:
    return [make_row(index) for index in range(count)]


# ---------------------------------------------------------------------------
# Replay core
# ---------------------------------------------------------------------------


def test_cursor_refuses_to_stand_still_or_go_backwards() -> None:
    cursor = gps_replay.ReplayCursor()
    cursor.advance(make_row(1))
    cursor.advance(make_row(2))

    with pytest.raises(RuntimeError, match="did not advance"):
        cursor.advance(make_row(2))
    with pytest.raises(RuntimeError, match="did not advance"):
        cursor.advance(make_row(1))


@pytest.mark.asyncio
async def test_a_source_that_ignores_the_cursor_aborts_instead_of_looping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(3), monkeypatch)

    async def ignores_cursor(_repo: object, **kwargs: Any) -> list[Any]:
        return harness.db.rows[: kwargs["limit"]]

    monkeypatch.setattr(GpsTelemetryRepository, "list_replay_batch", ignores_cursor)

    with pytest.raises(RuntimeError, match="did not advance"):
        await harness.run(batch_size=2)


@pytest.mark.asyncio
async def test_replay_walks_all_rows_in_order_across_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(5), monkeypatch)

    stats = await harness.run(batch_size=2)

    assert harness.live.applied == [UUID(int=n) for n in range(1, 6)]
    # Batches of 2, 2, 1 and a final empty read that ends the run.
    assert [call["limit"] for call in harness.db.calls] == [2, 2, 2, 2]
    assert (stats.batches, stats.scanned, stats.applied) == (3, 5, 5)


@pytest.mark.asyncio
async def test_cursor_advances_to_the_last_row_of_each_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(4), monkeypatch)

    await harness.run(batch_size=2)

    first, second, third = harness.db.calls
    assert (first["after_recorded_at"], first["after_event_id"]) == (None, None)
    assert second["after_recorded_at"] == BASE + timedelta(seconds=1)
    assert second["after_event_id"] == UUID(int=2)
    assert third["after_event_id"] == UUID(int=4)


@pytest.mark.asyncio
async def test_equal_timestamps_are_not_skipped_or_repeated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    same_time = [make_row(index, recorded_at=BASE) for index in range(5)]
    harness = Harness(same_time, monkeypatch)

    await harness.run(batch_size=2)

    assert harness.live.applied == [UUID(int=n) for n in range(1, 6)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("total", "batch_size", "max_events", "expected_limits"),
    [
        (10, 100, 3, [3]),
        (10, 3, 3, [3]),  # cap on a batch boundary: no extra fetch
        (10, 4, 6, [4, 2]),
        (10, 2, 1, [1]),
        (3, 2, 99, [2, 2, 2]),
    ],
)
async def test_max_events_caps_the_fetch_limit_and_never_overruns(
    monkeypatch: pytest.MonkeyPatch,
    total: int,
    batch_size: int,
    max_events: int,
    expected_limits: list[int],
) -> None:
    harness = Harness(rows(total), monkeypatch)

    stats = await harness.run(batch_size=batch_size, max_events=max_events)

    expected = min(total, max_events)
    assert len(harness.live.applied) == expected == stats.scanned
    assert [call["limit"] for call in harness.db.calls] == expected_limits


@pytest.mark.asyncio
async def test_empty_dataset_finishes_with_zero_counters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness([], monkeypatch)

    stats = await harness.run()

    assert stats == gps_replay.ReplayStats()
    assert harness.live.applied == []


@pytest.mark.asyncio
async def test_each_batch_uses_its_own_session_closed_before_redis_is_touched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(5), monkeypatch)

    await harness.run(batch_size=2)

    assert harness.factory.opened == len(harness.db.calls) == 4
    assert harness.factory.open == 0
    assert set(harness.live.sessions_open_during_apply) == {0}


@pytest.mark.asyncio
async def test_outcomes_are_counted_and_scanned_is_their_sum(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(6), monkeypatch)
    cycle = [
        LocationUpdateOutcome.APPLIED,
        LocationUpdateOutcome.DUPLICATE,
        LocationUpdateOutcome.STALE,
    ]
    harness.live.behaviour = lambda write: cycle[(write.event_id.int - 1) % 3]

    stats = await harness.run(batch_size=4)

    assert (stats.applied, stats.unchanged, stats.stale, stats.rejected) == (2, 2, 2, 0)
    assert stats.scanned == 6
    assert stats.summary() == "batches=2 scanned=6 applied=2 unchanged=2 stale=2 rejected=0"


@pytest.mark.asyncio
async def test_rejected_events_are_skipped_counted_and_do_not_stop_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(4), monkeypatch)

    def behaviour(write: LiveLocationWrite) -> LocationUpdateOutcome:
        if write.event_id == UUID(int=2):
            raise LiveLocationRejectedError("latitude out of range")
        return LocationUpdateOutcome.APPLIED

    harness.live.behaviour = behaviour

    stats = await harness.run(batch_size=2)

    assert harness.live.applied == [UUID(int=n) for n in range(1, 5)]
    assert (stats.applied, stats.rejected, stats.scanned) == (3, 1, 4)


@pytest.mark.asyncio
async def test_redis_failure_propagates_and_stops_before_later_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(5), monkeypatch)

    def behaviour(write: LiveLocationWrite) -> LocationUpdateOutcome:
        if write.event_id == UUID(int=3):
            raise LiveLocationStoreError("redis down")
        return LocationUpdateOutcome.APPLIED

    harness.live.behaviour = behaviour
    stats = gps_replay.ReplayStats()

    with pytest.raises(LiveLocationStoreError):
        await gps_replay.replay(
            harness.resources, gps_replay.ReplayOptions(batch_size=2), stats, run_id="t"
        )

    assert harness.live.applied == [UUID(int=1), UUID(int=2), UUID(int=3)]
    assert stats.scanned == stats.applied == 2  # the failed event is not counted
    assert harness.factory.open == 0


@pytest.mark.asyncio
async def test_postgres_failure_propagates_and_closes_the_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(rows(4), monkeypatch)
    harness.db.fail_on_call = 2

    with pytest.raises(OperationalError):
        await harness.run(batch_size=2)

    assert harness.live.applied == [UUID(int=1), UUID(int=2)]
    assert harness.factory.open == 0


# ---------------------------------------------------------------------------
# Process lifecycle (_run)
# ---------------------------------------------------------------------------


class FakeEngine:
    def __init__(self, *, fail_dispose: bool = False) -> None:
        self.disposed = False
        self._fail_dispose = fail_dispose

    async def dispose(self) -> None:
        self.disposed = True
        if self._fail_dispose:
            raise RuntimeError("dispose failed")


class FakeRedisClient:
    def __init__(self, *, fail_start: bool = False) -> None:
        self.closed = False
        self._fail_start = fail_start

    async def start(self) -> None:
        if self._fail_start:
            raise RedisUnavailableError("redis://:hunter2@host:6379 is down")

    async def close(self) -> None:
        self.closed = True


class FakeResources:
    def __init__(self, *, fail_start: bool = False, fail_dispose: bool = False) -> None:
        self.engine = FakeEngine(fail_dispose=fail_dispose)
        self.redis_client = FakeRedisClient(fail_start=fail_start)
        self.session_factory = FakeSessionFactory()
        self.live_location = FakeLiveRepository(self.session_factory)


def install(
    monkeypatch: pytest.MonkeyPatch,
    resources: FakeResources,
    *,
    ready: Callable[[object], Any] | None = None,
    replay: Callable[..., Any] | None = None,
) -> None:
    async def default_ready(_: object) -> None:
        return None

    async def default_replay(*_: object, **__: object) -> None:
        return None

    monkeypatch.setattr(gps_replay, "build_resources", lambda _settings: resources)
    monkeypatch.setattr(gps_replay, "ensure_database_ready", ready or default_ready)
    monkeypatch.setattr(gps_replay, "replay", replay or default_replay)


def run(settings: Settings | None = None) -> int:
    return asyncio.run(gps_replay._run(gps_replay.ReplayOptions(), settings or get_settings()))


def test_run_succeeds_and_releases_resources(monkeypatch: pytest.MonkeyPatch) -> None:
    resources = FakeResources()
    install(monkeypatch, resources)

    assert run() == gps_replay.EXIT_OK
    assert resources.redis_client.closed and resources.engine.disposed


def test_run_reports_failure_when_events_were_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    resources = FakeResources()

    async def reject_one(_resources: object, _options: object, stats: Any, **_: object) -> None:
        stats.scanned = stats.rejected = 1

    install(monkeypatch, resources, replay=reject_one)

    assert run() == gps_replay.EXIT_FAILED
    assert resources.redis_client.closed and resources.engine.disposed


def test_run_redis_startup_failure_exits_1_and_releases_without_leaking_text(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    resources = FakeResources(fail_start=True)
    install(monkeypatch, resources)

    with caplog.at_level(logging.DEBUG):
        assert run() == gps_replay.EXIT_FAILED

    assert resources.redis_client.closed and resources.engine.disposed
    assert "hunter2" not in caplog.text


def test_run_postgres_startup_failure_exits_1_and_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resources = FakeResources()

    async def unavailable(_: object) -> None:
        raise DatabaseUnavailableError("postgresql://u:pw@h/db unreachable")

    install(monkeypatch, resources, ready=unavailable)

    assert run() == gps_replay.EXIT_FAILED
    assert resources.redis_client.closed and resources.engine.disposed


@pytest.mark.parametrize(
    "error",
    [
        LiveLocationStoreError("redis down"),
        OperationalError("SELECT", {}, Exception("pg down")),
        OSError("socket closed"),
        TimeoutError(),
        ValueError("unexpected"),
    ],
    ids=lambda error: type(error).__name__,
)
def test_run_maps_runtime_failures_to_exit_1_and_releases(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    resources = FakeResources()

    async def explode(*_: object, **__: object) -> None:
        raise error

    install(monkeypatch, resources, replay=explode)

    assert run() == gps_replay.EXIT_FAILED
    assert resources.redis_client.closed and resources.engine.disposed


def test_unexpected_error_text_is_not_logged_by_default(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    resources = FakeResources()

    async def explode(*_: object, **__: object) -> None:
        raise RuntimeError("postgresql://user:hunter2@db/prod")

    install(monkeypatch, resources, replay=explode)

    with caplog.at_level(logging.INFO, logger="app.workers.gps_replay"):
        assert run() == gps_replay.EXIT_FAILED

    assert "RuntimeError" in caplog.text
    assert "hunter2" not in caplog.text


@pytest.mark.asyncio
async def test_run_releases_resources_when_cancelled(monkeypatch: pytest.MonkeyPatch) -> None:
    resources = FakeResources()

    async def cancelled(*_: object, **__: object) -> None:
        raise asyncio.CancelledError

    install(monkeypatch, resources, replay=cancelled)

    with pytest.raises(asyncio.CancelledError):
        await gps_replay._run(gps_replay.ReplayOptions(), get_settings())

    assert resources.redis_client.closed and resources.engine.disposed


def test_engine_dispose_failure_does_not_mask_the_result(monkeypatch: pytest.MonkeyPatch) -> None:
    resources = FakeResources(fail_dispose=True)
    install(monkeypatch, resources)

    assert run() == gps_replay.EXIT_OK
    assert resources.redis_client.closed
