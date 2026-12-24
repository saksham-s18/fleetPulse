"""Standalone replay job worker.

Executes the durable replay jobs created through ``/api/v1/replay-jobs``
(incremental replays and full projection rebuilds). Run it with::

    python -m app.workers.replay_worker

Any number of workers may run at once. Jobs are claimed from PostgreSQL with
``FOR UPDATE SKIP LOCKED`` under a time-limited lease, so a job is never
executed by two workers; a worker that dies simply stops renewing its lease
and another worker resumes the job from its last persisted checkpoint.

``SIGINT``/``SIGTERM`` stop the worker gracefully: the job in flight is
checkpointed and returned to the queue instead of being abandoned.

Options worth knowing:

- ``--once``: drain the queue, then exit (useful for cron, CI and recovery).
- ``--metrics-port``: serve ``/metrics`` and ``/health/{live,ready}`` on this
  port (bound to ``WORKER_METRICS_HOST``, loopback by default).
"""

import argparse
import asyncio
import logging
from collections.abc import Callable, Sequence
from typing import Protocol

from redis.asyncio import Redis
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
from app.infrastructure.redis import RedisClient, RedisUnavailableError
from app.services.projection_rebuild import RebuildSettings
from app.services.replay_runner import ReplayJobRunner
from app.workers.runtime import (
    WorkerObservability,
    install_shutdown_handlers,
    new_worker_id,
    sleep_or_stop,
    validate_worker_id,
)

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "replay"

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130


class JobSource(Protocol):
    """The part of :class:`ReplayJobRunner` the polling loop depends on."""

    async def run_next(self) -> bool: ...


async def work_loop(
    runner: JobSource,
    stop_event: asyncio.Event,
    *,
    poll_interval_seconds: float,
    once: bool = False,
    on_health: Callable[[bool], None] = lambda _healthy: None,
) -> int:
    """Run jobs until stopped (or, with ``once``, until the queue is empty).

    A transient PostgreSQL/Redis failure never ends the worker: it is logged,
    reported through ``on_health(False)`` (readiness probe) and retried after
    one poll interval. Returns the number of jobs this worker handled.
    """
    handled = 0
    while not stop_event.is_set():
        try:
            claimed = await runner.run_next()
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            on_health(False)
            logger.warning(
                "Replay worker iteration failed (%s); retrying in %.1fs",
                type(exc).__name__,
                poll_interval_seconds,
            )
            if once:
                raise
            await sleep_or_stop(stop_event, poll_interval_seconds)
            continue
        on_health(True)
        if claimed:
            handled += 1
            continue
        if once:
            break
        await sleep_or_stop(stop_event, poll_interval_seconds)
    return handled


def build_runner(
    settings: Settings,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    client: Redis,
    worker_id: str,
    should_stop: Callable[[], bool],
) -> ReplayJobRunner:
    """Create the job runner from settings."""
    return ReplayJobRunner(
        session_factory=session_factory,
        client=client,
        prefix=settings.redis_key_prefix,
        worker_id=worker_id,
        lease_seconds=settings.replay_job_lease_seconds,
        max_attempts=settings.replay_job_max_attempts,
        retry_backoff_seconds=settings.replay_job_retry_backoff_seconds,
        rebuild_settings=RebuildSettings(
            catchup_margin_seconds=settings.projection_catchup_margin_seconds,
            cleanup_grace_seconds=settings.projection_cleanup_grace_seconds,
        ),
        should_stop=should_stop,
    )


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    redis_client = RedisClient(settings)
    worker_id = args.worker_id or new_worker_id(ROLE)
    stop_event = asyncio.Event()
    restore_handlers = install_shutdown_handlers(stop_event)
    observability = WorkerObservability(
        settings,
        ROLE,
        port=args.metrics_port,
        idle_seconds=settings.replay_job_poll_interval_seconds,
    )

    duration_timer: asyncio.TimerHandle | None = None
    if args.duration_seconds > 0:
        duration_timer = asyncio.get_running_loop().call_later(
            args.duration_seconds, stop_event.set
        )

    exit_code = EXIT_OK
    try:
        await ensure_database_ready(engine)
        await redis_client.start()
        await observability.start()
        runner = build_runner(
            settings,
            session_factory=session_factory,
            client=redis_client.client,
            worker_id=worker_id,
            should_stop=observability.stop_check(stop_event),
        )
        logger.info(
            "Replay worker %s starting: lease=%ds poll=%.1fs max_attempts=%d redis_prefix=%s",
            worker_id,
            settings.replay_job_lease_seconds,
            settings.replay_job_poll_interval_seconds,
            settings.replay_job_max_attempts,
            settings.redis_key_prefix,
        )
        observability.set_ready(True)
        handled = await work_loop(
            runner,
            stop_event,
            poll_interval_seconds=settings.replay_job_poll_interval_seconds,
            once=args.once,
            on_health=observability.set_ready,
        )
        logger.info("Replay worker %s stopping after handling %d job(s)", worker_id, handled)
    except DatabaseUnavailableError as exc:
        logger.error(
            "Replay worker cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except RedisUnavailableError as exc:
        logger.error(
            "Replay worker cannot start because Redis is unavailable (%s); "
            "verify REDIS_URL and 'docker compose up -d redis'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        logger.error("Replay worker stopped after a failure (%s)", type(exc).__name__)
        exit_code = EXIT_FAILED
    finally:
        if duration_timer is not None:
            duration_timer.cancel()
        await observability.close()
        await redis_client.close()
        await engine.dispose()
        restore_handlers()
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.replay_worker",
        description="Execute durable replay and projection-rebuild jobs.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="process queued jobs until none is left, then exit",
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

    if not settings.redis_enabled:
        logger.error("REDIS_ENABLED=false: the replay worker requires Redis")
        return EXIT_FAILED
    if args.worker_id is not None:
        try:
            validate_worker_id(args.worker_id)
        except ValueError as exc:
            logger.error("Invalid --worker-id: %s", exc)
            return EXIT_CONFIG
    try:
        return asyncio.run(_run(args, settings))
    except KeyboardInterrupt:
        logger.info("Replay worker interrupted")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
