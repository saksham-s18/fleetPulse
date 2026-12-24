"""Standalone alert monitor: vehicle inactivity and the shipment intelligence sweep.

Run it with::

    python -m app.workers.alert_monitor

Every ``ALERT_MONITOR_INTERVAL_SECONDS`` the monitor raises a ``VEHICLE_INACTIVE``
alert for each active vehicle whose newest telemetry was received more than
``ALERT_INACTIVITY_THRESHOLD_SECONDS`` ago, and resolves the alerts of vehicles
that reported again. A cycle is idempotent, so several monitors may run at once
(or a cycle may be repeated) without creating duplicate alerts; see
:mod:`app.services.inactivity_monitor` for the episode semantics.

Each cycle then sweeps shipment intelligence (``INTELLIGENCE_SWEEP_ENABLED``):
shipments whose vehicles have gone quiet get their ETA and delay status
re-evaluated as of now, so a passed deadline makes them ``delayed`` even without
new GPS (:mod:`app.services.intelligence.sweeper`). The sweep honours the same
vehicle scope and ``--dry-run``.

It needs PostgreSQL only: no Kafka, no Redis.

Safe by default: the monitor refuses to start without an explicit scope,
either ``--vehicle-id`` (repeatable) / ``ALERT_MONITOR_VEHICLE_IDS`` or
``--fleet`` / ``ALERT_MONITOR_FLEET_SCOPE=true``. Vehicles silent for longer than
``ALERT_INACTIVITY_MAX_AGE_SECONDS`` are dormant and never alerted, and a freshly
started monitor waits ``ALERT_MONITOR_STARTUP_GRACE_SECONDS`` before raising its
first alerts. ``--dry-run`` reports what a cycle would do without writing.

Options: ``--once`` runs one cycle and exits (cron, CI, recovery; the startup
grace does not apply), ``--inactivity-threshold-seconds`` and
``--interval-seconds`` override the settings, ``--metrics-port`` serves
``/metrics`` and ``/health/*``. Exit codes: 0 ok, 1 runtime failure, 2 invalid
configuration, 130 interrupted.
"""

import argparse
import asyncio
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import (
    DatabaseUnavailableError,
    create_engine,
    create_session_factory,
    ensure_database_ready,
)
from app.observability.metrics import observe_task
from app.services.inactivity_monitor import CycleResult, InactivityMonitor
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.sweeper import IntelligenceSweeper
from app.workers.runtime import WorkerObservability, install_shutdown_handlers, sleep_or_stop

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "alert-monitor"

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130


class CycleRunner(Protocol):
    """The part of :class:`InactivityMonitor` the loop depends on."""

    async def run_cycle(self) -> CycleResult: ...


class SweepingCycle:
    """Run the inactivity cycle, then the intelligence sweep, as one cycle.

    A sweep failure propagates like an inactivity failure (the loop logs it and
    retries next interval); the inactivity result is what the loop reports.
    """

    def __init__(self, monitor: CycleRunner, sweeper: IntelligenceSweeper) -> None:
        self._monitor = monitor
        self._sweeper = sweeper

    async def run_cycle(self) -> CycleResult:
        result = await self._monitor.run_cycle()
        with observe_task("intelligence_sweep"):
            sweep = await self._sweeper.run_cycle()
        logger.log(
            logging.INFO if sweep.status_changes else logging.DEBUG,
            "Intelligence sweep%s: examined=%d evaluated=%d skipped_locked=%d "
            "delay_status_changes=%d",
            " (DRY RUN, nothing written)" if sweep.dry_run else "",
            sweep.examined,
            sweep.evaluated,
            sweep.skipped_locked,
            sweep.status_changes,
        )
        for shipment_id, old, new in sweep.changes:
            logger.info("Shipment %s delay status %s -> %s", shipment_id, old.value, new.value)
        return result


async def monitor_loop(
    monitor: CycleRunner,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float,
    once: bool = False,
    on_health: Callable[[bool], None] = lambda _healthy: None,
) -> int:
    """Run cycles until stopped (or after a single one with ``once``).

    A transient database failure never ends the worker: it is logged, reported
    through ``on_health(False)`` and retried after one interval (``once`` mode
    re-raises it instead, so a scheduler can see the failure). Returns the
    number of cycles that completed.
    """
    completed = 0
    while not stop_event.is_set():
        try:
            with observe_task("alert_monitor_cycle"):
                result = await monitor.run_cycle()
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            on_health(False)
            logger.warning(
                "Alert monitor cycle failed (%s); retrying in %.1fs",
                type(exc).__name__,
                interval_seconds,
            )
            if once:
                raise
            await sleep_or_stop(stop_event, interval_seconds)
            continue
        on_health(True)
        completed += 1
        logger.log(
            logging.INFO if result.alerts_created or result.alerts_resolved else logging.DEBUG,
            "Alert monitor cycle%s: inactive_vehicles=%d alerts_%s=%d alerts_%s=%d%s",
            " (DRY RUN, nothing written)" if result.dry_run else "",
            result.inactive_vehicles,
            "would_be_created" if result.dry_run else "created",
            result.alerts_created,
            "would_be_resolved" if result.dry_run else "resolved",
            result.alerts_resolved,
            " startup_grace_active" if result.in_grace else "",
        )
        if result.dry_run and result.would_alert:
            logger.info(
                "Dry run would alert vehicles (first %d): %s",
                len(result.would_alert),
                ", ".join(str(vehicle) for vehicle in result.would_alert),
            )
        if once:
            break
        await sleep_or_stop(stop_event, interval_seconds)
    return completed


class ConfigurationError(Exception):
    """The monitor's effective configuration is unsafe or inconsistent."""


@dataclass(frozen=True, slots=True)
class MonitorPlan:
    """The validated, effective configuration of one monitor process."""

    threshold_seconds: int
    interval_seconds: float
    max_age_seconds: int
    grace_seconds: int
    #: ``None`` = the whole fleet (only ever set by an explicit ``--fleet``).
    vehicle_scope: tuple[UUID, ...] | None
    dry_run: bool
    once: bool

    def describe(self) -> str:
        scope = "fleet" if self.vehicle_scope is None else f"{len(self.vehicle_scope)} vehicle(s)"
        return (
            f"scope={scope} threshold={self.threshold_seconds}s interval={self.interval_seconds}s "
            f"max_age={self.max_age_seconds}s grace={self.grace_seconds}s "
            f"dry_run={self.dry_run} once={self.once}"
        )


def build_plan(args: argparse.Namespace, settings: Settings) -> MonitorPlan:
    """Merge CLI and settings, refusing anything unsafe or ambiguous."""
    threshold = args.inactivity_threshold_seconds or settings.alert_inactivity_threshold_seconds
    interval = args.interval_seconds or settings.alert_monitor_interval_seconds
    if threshold < 60:
        raise ConfigurationError("the inactivity threshold must be at least 60 seconds")
    if interval >= threshold:
        raise ConfigurationError("the interval must be shorter than the inactivity threshold")
    max_age = args.max_age_seconds or settings.alert_inactivity_max_age_seconds
    if max_age <= threshold:
        raise ConfigurationError("the maximum silence age must exceed the inactivity threshold")

    cli_vehicles: list[UUID] = list(args.vehicle_id or [])
    vehicles = cli_vehicles or settings.monitor_vehicle_ids
    fleet = bool(args.fleet) or (not cli_vehicles and settings.alert_monitor_fleet_scope)
    if args.fleet and cli_vehicles:
        raise ConfigurationError("--fleet and --vehicle-id are mutually exclusive")
    if fleet and vehicles:
        raise ConfigurationError("choose either an explicit vehicle list or the whole fleet")
    if not fleet and not vehicles:
        raise ConfigurationError(
            "no scope: pass --vehicle-id (repeatable) or --fleet, or set "
            "ALERT_MONITOR_VEHICLE_IDS / ALERT_MONITOR_FLEET_SCOPE=true. Run with --dry-run "
            "first to see what would be alerted."
        )
    grace = (
        0
        if args.once
        else (
            settings.alert_monitor_startup_grace_seconds
            if args.startup_grace_seconds is None
            else args.startup_grace_seconds
        )
    )
    return MonitorPlan(
        threshold_seconds=threshold,
        interval_seconds=interval,
        max_age_seconds=max_age,
        grace_seconds=grace,
        vehicle_scope=None if fleet else tuple(dict.fromkeys(vehicles)),
        dry_run=bool(args.dry_run),
        once=bool(args.once),
    )


async def _run(args: argparse.Namespace, settings: Settings, plan: MonitorPlan) -> int:
    threshold, interval = plan.threshold_seconds, plan.interval_seconds
    engine = create_engine(settings)
    stop_event = asyncio.Event()
    restore_handlers = install_shutdown_handlers(stop_event)
    # Ready only while cycles keep completing: three missed intervals (plus slack
    # for a long scan) mean the loop is wedged even though the process is alive.
    observability = WorkerObservability(
        settings,
        ROLE,
        port=args.metrics_port,
        ready_ttl_seconds=3 * interval + 60,
        idle_seconds=interval,
    )

    duration_timer: asyncio.TimerHandle | None = None
    if args.duration_seconds > 0:
        duration_timer = asyncio.get_running_loop().call_later(
            args.duration_seconds, stop_event.set
        )

    exit_code = EXIT_OK
    try:
        await ensure_database_ready(engine)
        await observability.start()
        monitor = InactivityMonitor(
            create_session_factory(engine),
            threshold_seconds=threshold,
            vehicle_scope=plan.vehicle_scope,
            max_age_seconds=plan.max_age_seconds,
            startup_grace_seconds=plan.grace_seconds,
            dry_run=plan.dry_run,
            should_stop=observability.stop_check(stop_event),
        )
        runner: CycleRunner = monitor
        intelligence = IntelligenceConfig.from_settings(settings)
        if intelligence.enabled and intelligence.sweep_enabled:
            runner = SweepingCycle(
                monitor,
                IntelligenceSweeper(
                    create_session_factory(engine),
                    intelligence,
                    min_interval_seconds=interval,
                    vehicle_scope=plan.vehicle_scope,
                    dry_run=plan.dry_run,
                    should_stop=observability.stop_check(stop_event),
                ),
            )
        logger.info("Alert monitor starting: %s", plan.describe())
        observability.set_ready(True)
        cycles = await monitor_loop(
            runner,
            stop_event,
            interval_seconds=interval,
            once=args.once,
            on_health=observability.set_ready,
        )
        logger.info("Alert monitor stopping after %d cycle(s)", cycles)
    except DatabaseUnavailableError as exc:
        logger.error(
            "Alert monitor cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        logger.error("Alert monitor stopped after a failure (%s)", type(exc).__name__)
        exit_code = EXIT_FAILED
    finally:
        if duration_timer is not None:
            duration_timer.cancel()
        await observability.close()
        await engine.dispose()
        restore_handlers()
    return exit_code


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def _non_negative_int(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return number


def _positive_float(value: str) -> float:
    number = float(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.alert_monitor",
        description="Raise and resolve vehicle-inactivity alerts.",
    )
    parser.add_argument("--once", action="store_true", help="run one cycle, then exit")
    parser.add_argument(
        "--inactivity-threshold-seconds",
        type=_positive_int,
        default=None,
        metavar="SECONDS",
        help="override ALERT_INACTIVITY_THRESHOLD_SECONDS",
    )
    parser.add_argument(
        "--interval-seconds",
        type=_positive_float,
        default=None,
        metavar="SECONDS",
        help="override ALERT_MONITOR_INTERVAL_SECONDS",
    )
    parser.add_argument(
        "--vehicle-id",
        type=UUID,
        action="append",
        default=None,
        metavar="UUID",
        help="watch only this vehicle (repeatable); default ALERT_MONITOR_VEHICLE_IDS",
    )
    parser.add_argument(
        "--fleet",
        action="store_true",
        help="watch every active vehicle (explicit opt-in; or ALERT_MONITOR_FLEET_SCOPE=true)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="report what a cycle would create/resolve, write nothing",
    )
    parser.add_argument(
        "--max-age-seconds",
        type=_positive_int,
        default=None,
        metavar="SECONDS",
        help="never alert vehicles silent for longer than this; default "
        "ALERT_INACTIVITY_MAX_AGE_SECONDS",
    )
    parser.add_argument(
        "--startup-grace-seconds",
        type=_non_negative_int,
        default=None,
        metavar="SECONDS",
        help="raise no alerts for this long after start (ignored by --once); default "
        "ALERT_MONITOR_STARTUP_GRACE_SECONDS",
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=0.0,
        metavar="SECONDS",
        help="stop gracefully after N seconds; 0 runs until interrupted (default: 0)",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        metavar="PORT",
        help="serve /metrics and /health/* on this port (0 disables; default WORKER_METRICS_PORT)",
    )
    parser.add_argument("--log-level", default=None, choices=LOG_LEVELS, help="override LOG_LEVEL")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = get_settings()
    configure_logging(args.log_level or settings.log_level)
    try:
        plan = build_plan(args, settings)
    except ConfigurationError as exc:
        logger.error("Alert monitor configuration error: %s", exc)
        return EXIT_CONFIG
    try:
        return asyncio.run(_run(args, settings, plan))
    except KeyboardInterrupt:
        logger.info("Alert monitor interrupted")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
