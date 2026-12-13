"""Unit tests for the standalone DLQ replay worker's polling loop.

The loop must keep publishing even while the queue is saturated, so retention
and metric refreshes are scheduled independently of an idle poll. A failing
maintenance pass is best-effort and must never stop replays.
"""

import asyncio

import pytest
from sqlalchemy.exc import OperationalError

from app.workers import dlq_replay_worker


class ScriptedRunner:
    def __init__(
        self,
        script: list[bool | BaseException],
        stop: asyncio.Event | None = None,
    ) -> None:
        self._script = list(script)
        self._stop = stop
        self.calls = 0
        self.maintenance = 0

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

    async def maintain(self) -> int:
        self.maintenance += 1
        return 0


class FailingMaintenanceRunner(ScriptedRunner):
    async def maintain(self) -> int:
        await super().maintain()
        raise OperationalError("SELECT 1", {}, Exception("database unavailable"))


@pytest.mark.asyncio
async def test_maintenance_runs_before_claims_even_when_the_queue_is_busy() -> None:
    runner = ScriptedRunner([True, True, True, False])

    handled = await dlq_replay_worker.work_loop(
        runner, asyncio.Event(), poll_interval_seconds=60, once=True
    )

    assert handled == 3
    assert runner.maintenance == 1  # scheduled at the start, not only when idle


@pytest.mark.asyncio
async def test_a_failing_maintenance_pass_does_not_stop_replays() -> None:
    runner = FailingMaintenanceRunner([True, False])

    handled = await dlq_replay_worker.work_loop(
        runner, asyncio.Event(), poll_interval_seconds=60, once=True
    )

    assert handled == 1
    assert runner.maintenance == 1
    assert runner.calls == 2


@pytest.mark.asyncio
async def test_maintenance_is_retried_at_the_configured_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(dlq_replay_worker, "MAINTENANCE_INTERVAL_SECONDS", 0.0)
    stop = asyncio.Event()
    runner = ScriptedRunner([False] * 100)
    loop = asyncio.get_running_loop()
    loop.call_later(0.05, stop.set)

    await asyncio.wait_for(
        dlq_replay_worker.work_loop(runner, stop, poll_interval_seconds=0.01),
        timeout=5,
    )

    assert runner.maintenance >= 2


@pytest.mark.asyncio
async def test_a_stop_request_skips_maintenance_and_claims() -> None:
    stop = asyncio.Event()
    stop.set()
    runner = ScriptedRunner([True])

    handled = await dlq_replay_worker.work_loop(runner, stop, poll_interval_seconds=1)

    assert handled == 0
    assert runner.calls == 0
    assert runner.maintenance == 0
