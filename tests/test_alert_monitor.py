"""Unit tests for the alert monitor's cycle loop and command line (no database)."""

import asyncio

import pytest
from sqlalchemy.exc import OperationalError

from app.services.inactivity_monitor import CycleResult
from app.services.intelligence.sweeper import SweepResult
from app.workers import alert_monitor


class ScriptedMonitor:
    """Returns scripted cycle results; exceptions in the script are raised."""

    def __init__(
        self, script: list[CycleResult | BaseException], stop: asyncio.Event | None = None
    ):
        self._script = list(script)
        self._stop = stop
        self.calls = 0

    async def run_cycle(self) -> CycleResult:
        self.calls += 1
        if not self._script:
            if self._stop is not None:
                self._stop.set()
            return CycleResult()
        step = self._script.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step


def db_error() -> OperationalError:
    return OperationalError("SELECT 1", {}, Exception("connection refused"))


@pytest.mark.asyncio
async def test_once_runs_a_single_cycle() -> None:
    monitor = ScriptedMonitor([CycleResult(inactive_vehicles=2, alerts_created=2)] * 5)

    cycles = await alert_monitor.monitor_loop(
        monitor, asyncio.Event(), interval_seconds=60, once=True
    )

    assert cycles == 1 and monitor.calls == 1


@pytest.mark.asyncio
async def test_cycles_repeat_every_interval_until_stopped() -> None:
    stop = asyncio.Event()
    monitor = ScriptedMonitor([CycleResult(), CycleResult()], stop=stop)

    started = asyncio.get_running_loop().time()
    cycles = await alert_monitor.monitor_loop(monitor, stop, interval_seconds=0.05)
    elapsed = asyncio.get_running_loop().time() - started

    assert cycles == 3 and monitor.calls == 3
    assert elapsed >= 0.09  # two full intervals were waited out


@pytest.mark.asyncio
async def test_a_stop_request_interrupts_the_wait_between_cycles() -> None:
    stop = asyncio.Event()
    monitor = ScriptedMonitor([CycleResult()] * 10)
    loop = asyncio.get_running_loop()
    loop.call_later(0.05, stop.set)

    started = loop.time()
    cycles = await alert_monitor.monitor_loop(monitor, stop, interval_seconds=60)

    assert cycles == 1
    assert loop.time() - started < 5


@pytest.mark.asyncio
async def test_no_cycle_starts_once_stop_was_requested() -> None:
    stop = asyncio.Event()
    stop.set()
    monitor = ScriptedMonitor([CycleResult()])

    assert await alert_monitor.monitor_loop(monitor, stop, interval_seconds=60) == 0
    assert monitor.calls == 0


@pytest.mark.asyncio
async def test_transient_failures_flip_readiness_and_the_monitor_recovers() -> None:
    stop = asyncio.Event()
    health: list[bool] = []
    monitor = ScriptedMonitor([db_error(), OSError("reset"), CycleResult()], stop=stop)

    cycles = await alert_monitor.monitor_loop(
        monitor, stop, interval_seconds=0.01, on_health=health.append
    )

    assert health[:3] == [False, False, True]
    assert cycles >= 1


@pytest.mark.asyncio
async def test_once_mode_does_not_swallow_a_failure() -> None:
    monitor = ScriptedMonitor([db_error()])

    with pytest.raises(OperationalError):
        await alert_monitor.monitor_loop(monitor, asyncio.Event(), interval_seconds=0.01, once=True)


@pytest.mark.asyncio
async def test_unexpected_programming_errors_are_not_hidden_by_the_loop() -> None:
    monitor = ScriptedMonitor([ValueError("bug")])

    with pytest.raises(ValueError, match="bug"):
        await alert_monitor.monitor_loop(monitor, asyncio.Event(), interval_seconds=0.01)


def test_parser_defaults_and_overrides() -> None:
    parser = alert_monitor.build_parser()

    defaults = parser.parse_args([])
    assert defaults.once is False
    assert defaults.inactivity_threshold_seconds is None and defaults.interval_seconds is None
    options = parser.parse_args(
        ["--once", "--inactivity-threshold-seconds", "120", "--interval-seconds", "2.5"]
    )
    assert options.once is True
    assert options.inactivity_threshold_seconds == 120 and options.interval_seconds == 2.5


@pytest.mark.parametrize(
    "argv",
    [
        ["--inactivity-threshold-seconds", "0"],
        ["--inactivity-threshold-seconds", "-5"],
        ["--inactivity-threshold-seconds", "soon"],
        ["--interval-seconds", "0"],
        ["--log-level", "LOUD"],
    ],
)
def test_parser_rejects_invalid_values(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        alert_monitor.build_parser().parse_args(argv)


class FakeSweeper:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.cycles = 0

    async def run_cycle(self) -> SweepResult:
        self.cycles += 1
        if self.error is not None:
            raise self.error
        return SweepResult(examined=2, evaluated=2, status_changes=1)


@pytest.mark.asyncio
async def test_the_intelligence_sweep_runs_after_each_inactivity_cycle() -> None:
    monitor = ScriptedMonitor([CycleResult(inactive_vehicles=3), CycleResult()])
    sweeper = FakeSweeper()
    cycle = alert_monitor.SweepingCycle(monitor, sweeper)  # type: ignore[arg-type]

    first = await cycle.run_cycle()
    await cycle.run_cycle()

    assert first.inactive_vehicles == 3  # the loop reports the inactivity result
    assert monitor.calls == sweeper.cycles == 2


@pytest.mark.asyncio
async def test_a_sweep_database_failure_is_handled_like_a_monitor_failure() -> None:
    cycle = alert_monitor.SweepingCycle(
        ScriptedMonitor([CycleResult()] * 100),
        FakeSweeper(db_error()),  # type: ignore[arg-type]
    )
    healthy: list[bool] = []
    stop = asyncio.Event()

    async def stop_soon() -> None:
        await asyncio.sleep(0.05)
        stop.set()

    stopper = asyncio.create_task(stop_soon())
    await alert_monitor.monitor_loop(cycle, stop, interval_seconds=0.01, on_health=healthy.append)
    await stopper
    assert healthy and not any(healthy)
