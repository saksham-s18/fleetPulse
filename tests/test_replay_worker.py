"""Unit tests for the replay worker's polling loop and shared worker runtime."""

import asyncio

import pytest
from sqlalchemy.exc import OperationalError

from app.core.config import Settings, get_settings
from app.workers import replay_worker
from app.workers.runtime import WorkerObservability, new_worker_id, sleep_or_stop


class ScriptedRunner:
    """Returns scripted ``run_next`` results; exceptions in the script are raised."""

    def __init__(self, script: list[bool | BaseException], stop: asyncio.Event | None = None):
        self._script = list(script)
        self._stop = stop
        self.calls = 0

    async def run_next(self) -> bool:
        self.calls += 1
        if not self._script:
            if self._stop is not None:
                self._stop.set()
            return False
        step = self._script.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step


def db_error() -> OperationalError:
    return OperationalError("SELECT 1", {}, Exception("connection refused"))


@pytest.mark.asyncio
async def test_once_drains_the_queue_then_returns() -> None:
    runner = ScriptedRunner([True, True, True, False])

    handled = await replay_worker.work_loop(
        runner, asyncio.Event(), poll_interval_seconds=60, once=True
    )

    assert handled == 3
    assert runner.calls == 4  # stops at the first empty poll without sleeping 60s


@pytest.mark.asyncio
async def test_idle_worker_sleeps_one_poll_interval_between_empty_polls() -> None:
    stop = asyncio.Event()
    runner = ScriptedRunner([False, False], stop=stop)

    started = asyncio.get_running_loop().time()
    handled = await replay_worker.work_loop(runner, stop, poll_interval_seconds=0.05)
    elapsed = asyncio.get_running_loop().time() - started

    assert handled == 0 and runner.calls == 3
    assert elapsed >= 0.09  # two full intervals were waited out


@pytest.mark.asyncio
async def test_a_stop_request_interrupts_the_idle_wait_immediately() -> None:
    stop = asyncio.Event()
    runner = ScriptedRunner([False] * 50)
    loop = asyncio.get_running_loop()
    loop.call_later(0.05, stop.set)

    started = loop.time()
    await asyncio.wait_for(
        replay_worker.work_loop(runner, stop, poll_interval_seconds=30), timeout=5
    )

    assert loop.time() - started < 2  # did not sit through the 30s interval


@pytest.mark.asyncio
async def test_no_job_is_claimed_once_stop_was_requested() -> None:
    stop = asyncio.Event()
    stop.set()
    runner = ScriptedRunner([True])

    assert await replay_worker.work_loop(runner, stop, poll_interval_seconds=1) == 0
    assert runner.calls == 0


@pytest.mark.asyncio
async def test_transient_failures_flip_readiness_and_the_worker_recovers() -> None:
    stop = asyncio.Event()
    runner = ScriptedRunner([db_error(), OSError("redis down"), True], stop=stop)
    health: list[bool] = []

    handled = await replay_worker.work_loop(
        runner, stop, poll_interval_seconds=0.01, on_health=health.append
    )

    assert handled == 1
    assert health[:2] == [False, False]  # not ready while failing...
    assert health[2] is True  # ...ready again after the first success


@pytest.mark.asyncio
async def test_once_mode_does_not_swallow_a_failure() -> None:
    runner = ScriptedRunner([db_error()])

    with pytest.raises(OperationalError):
        await replay_worker.work_loop(runner, asyncio.Event(), poll_interval_seconds=1, once=True)


@pytest.mark.asyncio
async def test_unexpected_programming_errors_are_not_hidden_by_the_loop() -> None:
    runner = ScriptedRunner([RuntimeError("bug")])

    with pytest.raises(RuntimeError, match="bug"):
        await replay_worker.work_loop(runner, asyncio.Event(), poll_interval_seconds=0.01)


def test_parser_defaults_and_options() -> None:
    parser = replay_worker.build_parser()

    defaults = parser.parse_args([])
    assert defaults.once is False
    assert defaults.duration_seconds == 0.0
    assert defaults.worker_id is None and defaults.metrics_port is None

    parsed = parser.parse_args(
        ["--once", "--worker-id", "w1", "--metrics-port", "9101", "--log-level", "DEBUG"]
    )
    assert (parsed.once, parsed.worker_id, parsed.metrics_port) == (True, "w1", 9101)
    with pytest.raises(SystemExit):
        parser.parse_args(["--log-level", "LOUD"])


def test_worker_ids_are_unique_and_log_safe() -> None:
    first, second = new_worker_id("replay"), new_worker_id("replay")

    assert first != second
    assert first.startswith("replay-")
    assert all(ch.isalnum() or ch in "-_" for ch in first)
    assert len(first) < 80


@pytest.mark.asyncio
async def test_sleep_or_stop_returns_at_the_deadline_or_on_stop() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    started = loop.time()
    await sleep_or_stop(stop, 0.05)
    assert 0.04 <= loop.time() - started < 1

    loop.call_later(0.02, stop.set)
    started = loop.time()
    await sleep_or_stop(stop, 30)
    assert loop.time() - started < 2


def settings_with(**overrides: object) -> Settings:
    return get_settings().model_copy(update={"worker_metrics_port": 0, **overrides})


@pytest.mark.asyncio
async def test_observability_is_disabled_without_a_port_or_when_metrics_are_off() -> None:
    assert WorkerObservability(settings_with(), "replay").server is None  # port defaults to 0
    assert (
        WorkerObservability(
            settings_with(metrics_enabled=False, worker_metrics_port=9100), "replay"
        ).server
        is None
    )
    disabled = WorkerObservability(settings_with(), "replay")
    await disabled.start()  # a no-op, not an error
    disabled.set_ready(True)
    await disabled.close()


@pytest.mark.asyncio
async def test_observability_endpoint_reports_readiness_and_metrics() -> None:
    observability = WorkerObservability(settings_with(), "replay-test", port=0)
    assert observability.server is None  # explicit 0 means disabled

    # Bind a real loopback endpoint on a free port and probe it over HTTP.
    import socket

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    observability = WorkerObservability(settings_with(), "replay-test", port=port)
    await observability.start()
    try:

        async def fetch(path: str) -> tuple[int, str]:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
            await writer.drain()
            raw = (await reader.read()).decode()
            writer.close()
            head, _, body = raw.partition("\r\n\r\n")
            return int(head.split()[1]), body

        assert (await fetch("/health/live"))[0] == 200
        assert (await fetch("/health/ready"))[0] == 503  # not ready until the worker says so
        observability.set_ready(True)
        assert (await fetch("/health/ready"))[0] == 200
        status, body = await fetch("/metrics")
        assert status == 200
        assert 'fleetpulse_worker_up{worker="replay-test"} 1.0' in body
        assert (await fetch("/nope"))[0] == 404
    finally:
        await observability.close()
