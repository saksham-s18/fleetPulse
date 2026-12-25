"""Standalone notification worker: events to notifications, e-mails to a provider.

Run it with::

    python -m app.workers.notification_worker

Four loops share the process, so that neither a slow e-mail provider nor a long
report delays the inbox:

- *dispatch* turns pending events into notifications and queued e-mails;
- *deliver* hands due e-mails to ``EMAIL_PROVIDER`` (absent when ``disabled``);
- *maintain* looks for conditions that arise by themselves (silent devices, due
  maintenance, expiring licences) and publishes the queue gauges;
- *reports* produces scheduled analytics reports, one at a time.

It needs PostgreSQL only: no Kafka, no Redis. Any number may run at once: rows
are claimed with ``SKIP LOCKED``, creation is idempotent and deliveries are
fenced. GPS ingestion and evaluation never wait for it; while it is down, events
wait in ``intelligence_events``.

Readiness means that the database work of the loops succeeds. An unreachable
e-mail provider does not make the worker unready (restarting would not help and
the inbox works); it shows in the delivery metrics. The heartbeat requires
progress of *every* loop.

Options: ``--once`` processes what is due now and exits, ``--requeue-failed``
queues events again that were set aside after repeated errors, then exits. Exit
codes: 0 ok, 1 runtime failure, 2 invalid configuration, 130 interrupted.
"""

import argparse
import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import (
    DatabaseUnavailableError,
    create_engine,
    create_session_factory,
    ensure_database_ready,
)
from app.infrastructure.email import EmailProvider, email_provider
from app.observability.metrics import observe_task
from app.services.analytics.reports import ReportRunner
from app.services.notifications.conditions import ConditionSweeper
from app.services.notifications.delivery import DeliveryRunner
from app.services.notifications.dispatcher import NotificationDispatcher, requeue_failed_events
from app.services.notifications.monitoring import publish_queue_metrics
from app.workers.runtime import (
    WorkerObservability,
    install_shutdown_handlers,
    new_worker_id,
    run_until_stopped,
    sleep_or_stop,
    validate_worker_id,
)

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "notification"
GAUGE_INTERVAL_SECONDS = 15.0
REPORT_PURGE_INTERVAL_SECONDS = 3600.0

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130


class LoopHealth:
    """Combines several loops into one heartbeat and one readiness.

    The worker beats only after every loop reported since the last beat, so one
    wedged loop is noticed although the others go on.
    """

    def __init__(self, names: Sequence[str], report: Callable[[bool], None]) -> None:
        self._healthy = dict.fromkeys(names, True)
        self._waiting = set(names)
        self._report = report

    def __call__(self, name: str, healthy: bool) -> None:
        self._healthy[name] = healthy
        self._waiting.discard(name)
        if not self._waiting or not healthy:
            self._report(all(self._healthy.values()))
        if not self._waiting:
            self._waiting = set(self._healthy)


class NotificationWorker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        provider: EmailProvider | None,
        *,
        worker_id: str,
        stop_event: asyncio.Event,
        on_health: Callable[[bool], None] = lambda _healthy: None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings
        self._stop = stop_event
        self._poll = settings.notification_poll_interval_seconds
        self._dispatcher = NotificationDispatcher(session_factory, settings)
        self._delivery = (
            DeliveryRunner(session_factory, settings, provider, worker_id=worker_id)
            if provider is not None
            else None
        )
        self._reports = ReportRunner(session_factory, settings, worker_id=worker_id)
        self._loops: dict[str, Callable[[], Awaitable[bool]]] = {
            "dispatch": self._dispatch,
            "maintain": self._maintain,
            "reports": self._report,
        }
        if self._delivery is not None:
            self._loops["deliver"] = self._deliver
        self._health = LoopHealth(list(self._loops), on_health)
        self._sweeper = ConditionSweeper(
            session_factory, settings, should_stop=self._sweep_should_stop
        )
        self._next_sweep = 0.0
        self._next_gauges = 0.0
        self._next_purge = 0.0

    def _sweep_should_stop(self) -> bool:
        self._health("maintain", True)  # one more organization is done
        return self._stop.is_set()

    # Each step returns whether there may be more work right now.

    async def _dispatch(self) -> bool:
        with observe_task("notification_dispatch"):
            result = await self._dispatcher.run_batch()
        if result.notifications:
            logger.info(
                "Dispatched %d event(s): %d notification(s), %d e-mail(s) queued",
                result.events,
                result.notifications,
                result.deliveries,
            )
        return result.events >= self._settings.notification_batch_size

    async def _deliver(self) -> bool:
        assert self._delivery is not None
        return await self._delivery.run_batch() > 0

    async def _maintain(self) -> bool:
        now = asyncio.get_running_loop().time()
        if now >= self._next_gauges:
            self._next_gauges = now + GAUGE_INTERVAL_SECONDS
            await publish_queue_metrics(self._session_factory, self._settings)
        if now >= self._next_sweep and self._settings.notifications_enabled:
            self._next_sweep = now + self._settings.notification_sweep_interval_seconds
            with observe_task("notification_conditions"):
                await self._sweeper.run()
        return False

    async def _report(self) -> bool:
        now = asyncio.get_running_loop().time()
        if now >= self._next_purge:
            # First: a purge that fails is tried again later, not before every report.
            self._next_purge = now + REPORT_PURGE_INTERVAL_SECONDS
            with observe_task("report_purge"):
                await self._reports.purge()
        return await self._reports.run_batch()

    async def run(self) -> None:
        """Run every loop until stopped; a failing step is retried, never fatal."""
        async with asyncio.TaskGroup() as group:
            for name, step in self._loops.items():
                group.create_task(self._loop(name, step))

    async def _loop(self, name: str, step: Callable[[], Awaitable[bool]]) -> None:
        delay = self._poll
        while not self._stop.is_set():
            try:
                more = await step()
            except Exception as exc:
                # Database outages and bugs alike: neither may end the other
                # loops. The type only, messages can contain addresses.
                logger.warning(
                    "Notification %s step failed (%s); retrying in %.1fs",
                    name,
                    type(exc).__name__,
                    delay,
                )
                self._health(name, False)
                await sleep_or_stop(self._stop, delay)
                delay = min(delay * 2, max(30.0, self._poll))
                continue
            delay = self._poll
            self._health(name, True)
            if not more:
                await sleep_or_stop(self._stop, self._poll)

    async def run_once(self) -> None:
        """What is due now: conditions, events and reports, then e-mails."""
        self._next_sweep = self._next_gauges = 0.0
        await self._maintain()
        while await self._dispatch() and not self._stop.is_set():
            pass
        while await self._report() and not self._stop.is_set():
            pass
        if self._delivery is not None:
            while await self._deliver() and not self._stop.is_set():
                pass


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    if args.requeue_failed:
        try:
            await ensure_database_ready(engine)
            count = await requeue_failed_events(session_factory, settings)
            logger.info("Queued %d failed notification event(s) again", count)
            return EXIT_OK
        except (DatabaseUnavailableError, SQLAlchemyError) as exc:
            logger.error("Requeueing failed (%s)", type(exc).__name__)
            return EXIT_FAILED
        finally:
            await engine.dispose()

    worker_id = args.worker_id or new_worker_id(ROLE)
    stop_event = asyncio.Event()
    restore_handlers = install_shutdown_handlers(stop_event)
    observability = WorkerObservability(
        settings,
        ROLE,
        port=args.metrics_port,
        idle_seconds=settings.notification_poll_interval_seconds,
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
        worker = NotificationWorker(
            session_factory,
            settings,
            email_provider(settings),
            worker_id=worker_id,
            stop_event=stop_event,
            on_health=observability.set_ready,
        )
        logger.info(
            "Notification worker %s starting: enabled=%s email=%s poll=%.1fs sweep=%.0fs",
            worker_id,
            settings.notifications_enabled,
            settings.email_provider,
            settings.notification_poll_interval_seconds,
            settings.notification_sweep_interval_seconds,
        )
        observability.set_ready(True)
        await run_until_stopped(
            worker.run_once() if args.once else worker.run(),
            stop_event,
            grace_seconds=settings.worker_shutdown_grace_seconds,
        )
        logger.info("Notification worker %s stopping", worker_id)
    except DatabaseUnavailableError as exc:
        logger.error(
            "Notification worker cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        logger.error("Notification worker stopped after a failure (%s)", type(exc).__name__)
        exit_code = EXIT_FAILED
    finally:
        if duration_timer is not None:
            duration_timer.cancel()
        await observability.close()
        await engine.dispose()
        restore_handlers()
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.notification_worker",
        description="Create notifications from fleet events and deliver e-mails.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="process what is due now, then exit")
    mode.add_argument(
        "--requeue-failed",
        action="store_true",
        help="queue events again that were set aside after repeated errors, then exit",
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=0.0,
        metavar="SECONDS",
        help="stop gracefully after N seconds; 0 runs until interrupted (default: 0)",
    )
    parser.add_argument("--worker-id", default=None, help="override the generated worker id")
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
    if args.worker_id is not None:
        try:
            validate_worker_id(args.worker_id)
        except ValueError as exc:
            logger.error("Invalid --worker-id: %s", exc)
            return EXIT_CONFIG
    try:
        return asyncio.run(_run(args, settings))
    except KeyboardInterrupt:
        logger.info("Notification worker interrupted")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
