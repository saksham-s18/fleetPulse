"""Standalone worker for controlled dead-letter replays.

Run it with::

    python -m app.workers.dlq_replay_worker

The worker claims registered replays from PostgreSQL with ``FOR UPDATE SKIP
LOCKED`` under a time-limited lease, re-publishes the *original* payload to the
*original* topic with the ``vehicle_id`` key, and records the durable outcome.
It also confirms GPS replays against durable telemetry and purges expired
inline payload copies.

Any number of workers may run concurrently. A worker that dies stops renewing
its lease; another worker takes the replay over from its persisted state.
``SIGINT``/``SIGTERM`` stop publication before the next record; a message
already handed to the broker cannot be recalled.

Options worth knowing:

- ``--once``: drain runnable replays, then exit (cron/CI/recovery).
- ``--metrics-port``: serve ``/metrics`` and ``/health/{live,ready}``.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from collections.abc import Callable, Sequence
from typing import Protocol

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
from app.infrastructure.kafka_dlq import (
    KafkaDlqPayloadReader,
    KafkaDlqReplayPublisher,
)
from app.infrastructure.kafka_security import kafka_security_problem
from app.services.dlq_replay_runner import (
    DlqReplayRunner,
    GpsTelemetryCompletionVerifier,
)
from app.services.event_time import policy_from_settings
from app.workers.runtime import (
    WorkerObservability,
    install_shutdown_handlers,
    new_worker_id,
    sleep_or_stop,
    validate_worker_id,
)

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "dlq-replay"
MAINTENANCE_INTERVAL_SECONDS = 60.0

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130


class ReplayRunner(Protocol):
    """The two operations ``work_loop`` needs; keeps the loop testable."""

    async def run_next(self) -> bool: ...

    async def maintain(self) -> int: ...


def build_runner(
    settings: Settings,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    publisher: KafkaDlqReplayPublisher,
    worker_id: str,
    should_stop: Callable[[], bool],
) -> DlqReplayRunner:
    return DlqReplayRunner(
        session_factory=session_factory,
        publisher=publisher,
        payload_reader=KafkaDlqPayloadReader(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            timeout_seconds=settings.kafka_consumer_poll_timeout_seconds * 10,
            security=settings.kafka_security(),
        ),
        verifier=GpsTelemetryCompletionVerifier(),
        worker_id=worker_id,
        lease_seconds=settings.dlq_replay_lease_seconds,
        max_attempts=settings.dlq_replay_max_attempts,
        backoff_seconds=settings.dlq_replay_backoff_seconds,
        backoff_max_seconds=settings.dlq_replay_backoff_max_seconds,
        confirmation_interval_seconds=settings.dlq_replay_confirmation_interval_seconds,
        confirmation_timeout_seconds=settings.dlq_replay_confirmation_timeout_seconds,
        retention_days=settings.dlq_payload_retention_days,
        should_stop=should_stop,
        event_time_policy=policy_from_settings(settings),
    )


async def work_loop(
    runner: ReplayRunner,
    stop_event: asyncio.Event,
    *,
    poll_interval_seconds: float,
    once: bool = False,
    on_health: Callable[[bool], None] = lambda _healthy: None,
) -> int:
    """Run replays until stopped (or, with ``once``, until none is runnable)."""
    handled = 0
    loop = asyncio.get_running_loop()
    next_maintenance = loop.time()
    while not stop_event.is_set():
        now = loop.time()
        if now >= next_maintenance:
            # Maintenance (payload retention + metric gauges) must run even
            # while the queue is saturated, so it is checked before claiming
            # rather than only on an idle poll.
            try:
                await runner.maintain()
            except (SQLAlchemyError, OSError, TimeoutError) as exc:
                # Metrics and retention are best-effort: never stop replaying
                # because the maintenance pass failed once.
                logger.warning(
                    "DLQ replay maintenance failed (%s); will retry next interval",
                    type(exc).__name__,
                )
            next_maintenance = now + MAINTENANCE_INTERVAL_SECONDS
        try:
            claimed = await runner.run_next()
            on_health(True)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            on_health(False)
            logger.warning(
                "DLQ replay worker iteration failed (%s); retrying in %.1fs",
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


def replay_delivery_timeout(settings: Settings) -> float:
    """Acknowledgement wait for one replay publication, bounded by the lease.

    The lease is renewed immediately before publication and not during it. If
    the broker wait could outlast the lease, another worker would take the
    replay over while the first publication is still in flight and publish the
    same bytes again. That is safe (the pipeline is idempotent by event id) but
    should not be routine, so the wait is capped at half the lease.
    """
    bound = settings.dlq_replay_lease_seconds / 2
    if settings.kafka_delivery_timeout_seconds > bound:
        logger.warning(
            "KAFKA_DELIVERY_TIMEOUT_SECONDS (%.1fs) exceeds half of DLQ_REPLAY_LEASE_SECONDS; "
            "replay publications wait at most %.1fs",
            settings.kafka_delivery_timeout_seconds,
            bound,
        )
        return bound
    return settings.kafka_delivery_timeout_seconds


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    publisher = KafkaDlqReplayPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        delivery_timeout_seconds=replay_delivery_timeout(settings),
        security=settings.kafka_security(),
    )
    worker_id = args.worker_id or new_worker_id(ROLE)
    stop_event = asyncio.Event()
    restore_handlers = install_shutdown_handlers(stop_event)
    observability = WorkerObservability(
        settings,
        ROLE,
        port=args.metrics_port,
        idle_seconds=settings.dlq_replay_poll_interval_seconds,
    )

    duration_timer: asyncio.TimerHandle | None = None
    if args.duration_seconds > 0:
        duration_timer = asyncio.get_running_loop().call_later(
            args.duration_seconds, stop_event.set
        )

    exit_code = EXIT_OK
    try:
        await ensure_database_ready(engine)
        await publisher.start()
        await observability.start()
        runner = build_runner(
            settings,
            session_factory=session_factory,
            publisher=publisher,
            worker_id=worker_id,
            should_stop=observability.stop_check(stop_event),
        )
        logger.info(
            "DLQ replay worker %s starting: lease=%ds poll=%.1fs max_attempts=%d",
            worker_id,
            settings.dlq_replay_lease_seconds,
            settings.dlq_replay_poll_interval_seconds,
            settings.dlq_replay_max_attempts,
        )
        observability.set_ready(True)
        handled = await work_loop(
            runner,
            stop_event,
            poll_interval_seconds=settings.dlq_replay_poll_interval_seconds,
            once=args.once,
            on_health=observability.set_ready,
        )
        logger.info("DLQ replay worker %s stopping after %d replay(s)", worker_id, handled)
    except DatabaseUnavailableError as exc:
        logger.error(
            "DLQ replay worker cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except SQLAlchemyError as exc:
        logger.error("DLQ replay worker stopped after a database failure (%s)", type(exc).__name__)
        exit_code = EXIT_FAILED
    except OSError as exc:
        logger.error(
            "DLQ replay worker could not open its metrics endpoint (%s)",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    finally:
        if duration_timer is not None:
            duration_timer.cancel()
        await observability.close()
        await publisher.close()
        await engine.dispose()
        restore_handlers()
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.dlq_replay_worker",
        description="Replay registered dead-letter messages through the normal pipeline.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="drain runnable replays, then exit",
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

    if not settings.kafka_enabled:
        logger.error("KAFKA_ENABLED=false: the DLQ replay worker requires Kafka")
        return EXIT_FAILED
    if (problem := kafka_security_problem(settings)) is not None:
        logger.error("%s", problem)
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
        logger.info("DLQ replay worker interrupted")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
