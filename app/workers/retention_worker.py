"""Standalone worker for data-lifecycle (retention) runs.

Run it with::

    python -m app.workers.retention_worker

The worker

- queues a *scheduled* run every ``RETENTION_INTERVAL_SECONDS`` when
  ``RETENTION_ENABLED=true`` (a transaction-level advisory lock and the partial
  unique index ``uq_retention_runs_active`` keep that to one run fleet-wide);
- claims queued runs, or runs whose lease expired, with ``FOR UPDATE SKIP
  LOCKED`` and executes them one bounded batch per transaction;
- refreshes the retention gauges.

Any number of workers may run: at most one run is active, and only its lease
holder deletes anything. ``SIGINT``/``SIGTERM`` finish the in-flight batch and
hand the run back as ``queued``; the next worker resumes from the persisted
cursor.

Operator commands (no HTTP access needed; each is audited with the
``cli:retention`` actor label):

- ``--preview``: print the dry-run counts as JSON and exit;
- ``--request dry-run``: queue a dry run and exit;
- ``--request execute --confirm``: queue a real run and exit;
- ``--once``: execute runnable runs, then exit (cron/CI/recovery).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from collections.abc import Callable, Sequence
from typing import Protocol

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.context import correlation_scope, new_correlation_id
from app.core.exceptions import FleetPulseError
from app.core.logging import configure_logging
from app.infrastructure.database import (
    DatabaseUnavailableError,
    create_engine,
    create_session_factory,
    ensure_database_ready,
)
from app.models.enums import RetentionPolicyName
from app.schemas.retention import RetentionRunCreate
from app.security.context import actor_scope
from app.services.retention import RetentionService
from app.services.retention_runner import RetentionRunner
from app.workers.runtime import (
    WorkerObservability,
    install_shutdown_handlers,
    new_worker_id,
    sleep_or_stop,
    validate_worker_id,
)

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "retention"
CLI_ACTOR = "cli:retention"
MAINTENANCE_INTERVAL_SECONDS = 60.0

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130


class Runner(Protocol):
    async def run_next(self) -> bool: ...

    async def schedule_if_due(self) -> object: ...

    async def publish_metrics(self) -> None: ...


async def work_loop(
    runner: Runner,
    stop_event: asyncio.Event,
    *,
    poll_interval_seconds: float,
    once: bool = False,
    on_health: Callable[[bool], None] = lambda _healthy: None,
) -> int:
    """Schedule and execute runs until stopped (or, with ``once``, until idle)."""
    handled = 0
    loop = asyncio.get_running_loop()
    next_maintenance = loop.time()
    while not stop_event.is_set():
        now = loop.time()
        if now >= next_maintenance and not once:
            try:
                await runner.schedule_if_due()
                await runner.publish_metrics()
            except (SQLAlchemyError, OSError, TimeoutError) as exc:
                logger.warning(
                    "Retention maintenance failed (%s); will retry next interval",
                    type(exc).__name__,
                )
            next_maintenance = now + MAINTENANCE_INTERVAL_SECONDS
        try:
            claimed = await runner.run_next()
            on_health(True)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            on_health(False)
            logger.warning(
                "Retention worker iteration failed (%s); retrying in %.1fs",
                type(exc).__name__,
                poll_interval_seconds,
            )
            if once:
                raise
            await sleep_or_stop(stop_event, poll_interval_seconds)
            continue
        if claimed:
            handled += 1
            continue
        if once:
            break
        await sleep_or_stop(stop_event, poll_interval_seconds)
    return handled


async def run_operator_command(
    args: argparse.Namespace,
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
) -> int:
    """``--preview`` / ``--request``: the CLI equivalent of the admin API."""
    with (
        correlation_scope(new_correlation_id()),
        actor_scope(user_id=None, label=CLI_ACTOR),
    ):
        async with session_factory() as session:
            service = RetentionService(session, settings=settings)
            try:
                if args.preview:
                    preview = await service.preview(args.policy or None)
                    sys.stdout.write(preview.model_dump_json(indent=2) + "\n")
                    return EXIT_OK
                run = await service.request_run(
                    RetentionRunCreate(
                        dry_run=args.request == "dry-run",
                        confirm=args.confirm,
                        policies=args.policy or None,
                        reason=args.reason,
                    )
                )
            except FleetPulseError as exc:
                logger.error("Retention request refused: %s", exc)
                return EXIT_CONFIG
    sys.stdout.write(
        json.dumps({"run_id": str(run.id), "status": run.status.value, "dry_run": run.dry_run})
        + "\n"
    )
    return EXIT_OK


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    if args.preview or args.request:
        try:
            await ensure_database_ready(engine)
            return await run_operator_command(args, settings, session_factory)
        except (DatabaseUnavailableError, SQLAlchemyError) as exc:
            logger.error("Retention command failed (%s)", type(exc).__name__)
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
        idle_seconds=settings.retention_poll_interval_seconds,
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
        runner = RetentionRunner(
            session_factory=session_factory,
            settings=settings,
            worker_id=worker_id,
            should_stop=observability.stop_check(stop_event),
        )
        logger.info(
            "Retention worker %s starting: enabled=%s interval=%ds batch=%d lease=%ds",
            worker_id,
            settings.retention_enabled,
            settings.retention_interval_seconds,
            settings.retention_batch_size,
            settings.retention_lease_seconds,
        )
        observability.set_ready(True)
        handled = await work_loop(
            runner,
            stop_event,
            poll_interval_seconds=settings.retention_poll_interval_seconds,
            once=args.once,
            on_health=observability.set_ready,
        )
        logger.info("Retention worker %s stopping after %d run(s)", worker_id, handled)
    except DatabaseUnavailableError as exc:
        logger.error(
            "Retention worker cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except SQLAlchemyError as exc:
        logger.error("Retention worker stopped after a database failure (%s)", type(exc).__name__)
        exit_code = EXIT_FAILED
    except OSError as exc:
        logger.error(
            "Retention worker could not open its metrics endpoint (%s)", type(exc).__name__
        )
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
        prog="python -m app.workers.retention_worker",
        description="Schedule and execute bounded data-retention runs.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="execute runnable runs, then exit")
    mode.add_argument(
        "--preview",
        action="store_true",
        help="print a bounded dry-run preview as JSON and exit (audited)",
    )
    mode.add_argument(
        "--request",
        choices=("dry-run", "execute"),
        default=None,
        help="queue a run and exit; 'execute' also needs --confirm (audited)",
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="confirm a real (deleting) run requested with --request execute",
    )
    parser.add_argument(
        "--policy",
        action="append",
        type=RetentionPolicyName,
        choices=list(RetentionPolicyName),
        metavar="POLICY",
        help="limit --preview/--request to a policy (repeatable): "
        + ", ".join(policy.value for policy in RetentionPolicyName),
    )
    parser.add_argument("--reason", default=None, help="free-text reason stored with the run")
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
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.request == "execute" and not args.confirm:
        parser.error("--request execute deletes data; add --confirm")
    if args.reason is not None and len(args.reason) > 300:
        parser.error("--reason is limited to 300 characters")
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
        logger.info("Retention worker interrupted")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
