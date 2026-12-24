"""Standalone Kafka GPS consumer worker.

Run it with::

    python -m app.workers.gps_worker

The worker is deliberately independent from the FastAPI process: it is never
started from the application lifespan. It joins ``KAFKA_CONSUMER_GROUP_ID``,
processes ``KAFKA_GPS_TOPIC`` sequentially and dead-letters messages that can
never be processed to ``KAFKA_GPS_DLQ_TOPIC``. ``Ctrl+C`` / ``SIGTERM`` request
a graceful stop after the record in flight has been finished and committed.
"""

import argparse
import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import (
    DatabaseUnavailableError,
    create_engine,
    create_session_factory,
    ensure_database_ready,
)
from app.infrastructure.kafka_consumer import (
    KafkaDeadLetterPublisher,
    KafkaGpsConsumer,
)
from app.infrastructure.kafka_security import kafka_security_problem
from app.infrastructure.kafka_topics import dlq_topic_policy, gps_topic_policy
from app.infrastructure.redis import RedisClient, RedisUnavailableError
from app.repositories.live_location import LiveLocationRepository
from app.services.dlq_registry import DlqMessageRegistry
from app.services.durable_gps_handler import DurableGpsEventHandler
from app.services.event_time import policy_from_settings
from app.services.gps_consumer import (
    GpsConsumerError,
    GpsConsumerService,
    NoopEventDeduplicator,
)
from app.services.gps_telemetry import GpsTelemetryService
from app.services.live_location import LiveLocationService
from app.services.live_location_handler import LiveLocationGpsEventHandler
from app.workers.runtime import WorkerObservability, run_until_stopped
from app.workers.runtime import install_shutdown_handlers as _install_shutdown_handlers

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "gps"


def build_parser() -> argparse.ArgumentParser:
    """Build the worker argument parser."""
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.gps_worker",
        description=(
            "Consume validated GPS events from Kafka, process them sequentially "
            "and dead-letter messages that cannot be handled."
        ),
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=0.0,
        dest="duration_seconds",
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
    parser.add_argument(
        "--log-level",
        default=None,
        choices=LOG_LEVELS,
        help="override LOG_LEVEL from settings",
    )
    return parser


@dataclass(slots=True)
class WorkerResources:
    """Long-lived resources owned by one GPS worker process."""

    consumer: KafkaGpsConsumer
    dead_letters: KafkaDeadLetterPublisher
    service: GpsConsumerService
    redis_client: RedisClient
    engine: AsyncEngine
    telemetry: GpsTelemetryService


def build_worker(settings: Settings) -> WorkerResources:
    """Wire Kafka, PostgreSQL, Redis and the processing service.

    Exactly one database engine/session factory, one ``RedisClient`` and one
    Kafka consumer are created for the worker process. The resources are
    returned so the worker can start, stop and dispose them independently of
    the FastAPI lifespan.
    """
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    telemetry = GpsTelemetryService(session_factory)

    registry = (
        DlqMessageRegistry(
            session_factory,
            max_payload_bytes=settings.dlq_payload_max_bytes,
        )
        if settings.dlq_registry_enabled
        else None
    )
    # One security posture for the consumer, the DLQ producer and topic admin.
    security = settings.kafka_security()
    dead_letters = KafkaDeadLetterPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_gps_dlq_topic,
        partitions=settings.kafka_gps_partitions,
        replication_factor=settings.kafka_gps_replication_factor,
        delivery_timeout_seconds=settings.kafka_delivery_timeout_seconds,
        registry=registry,
        consumer_name=ROLE,
        consumer_group=settings.kafka_consumer_group_id,
        security=security,
        topic_policy=dlq_topic_policy(settings),
    )
    redis_client = RedisClient(settings)
    live_location = LiveLocationService(
        LiveLocationRepository(
            redis_client.client,
            prefix=settings.redis_key_prefix,
            max_future_skew_seconds=settings.gps_max_future_skew_seconds,
        ),
        stale_after_seconds=settings.redis_location_stale_after_seconds,
    )
    service = GpsConsumerService(
        handler=DurableGpsEventHandler(
            telemetry,
            LiveLocationGpsEventHandler(live_location),
        ),
        dead_letter_publisher=dead_letters,
        # PostgreSQL and Redis are idempotent; suppressing redeliveries in
        # memory would prevent a missing Redis projection from being repaired.
        deduplicator=NoopEventDeduplicator(),
        max_attempts=settings.kafka_max_processing_attempts,
        retry_delay_seconds=settings.kafka_retry_delay_seconds,
        consumer_group=settings.kafka_consumer_group_id,
        event_time_policy=policy_from_settings(settings),
    )
    consumer = KafkaGpsConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_gps_topic,
        group_id=settings.kafka_consumer_group_id,
        partitions=settings.kafka_gps_partitions,
        replication_factor=settings.kafka_gps_replication_factor,
        poll_timeout_seconds=settings.kafka_consumer_poll_timeout_seconds,
        service=service,
        security=security,
        topic_policy=gps_topic_policy(settings),
    )
    return WorkerResources(
        consumer=consumer,
        dead_letters=dead_letters,
        service=service,
        redis_client=redis_client,
        engine=engine,
        telemetry=telemetry,
    )


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    resources = build_worker(settings)
    stop_event = asyncio.Event()
    restore_handlers = _install_shutdown_handlers(stop_event)
    observability = WorkerObservability(settings, ROLE, port=args.metrics_port)

    duration_timer: asyncio.TimerHandle | None = None
    if args.duration_seconds > 0:
        loop = asyncio.get_running_loop()
        duration_timer = loop.call_later(args.duration_seconds, stop_event.set)

    logger.info(
        "GPS worker starting: topic=%s group=%s dlq=%s attempts=%d redis_prefix=%s",
        settings.kafka_gps_topic,
        settings.kafka_consumer_group_id,
        settings.kafka_gps_dlq_topic,
        settings.kafka_max_processing_attempts,
        settings.redis_key_prefix,
    )

    exit_code = 0
    try:
        # Both durable and live stores must be ready before the first record is
        # fetched: a missing backend is a startup failure, not a per-message
        # surprise.
        await ensure_database_ready(resources.engine)
        await resources.redis_client.start()
        await resources.dead_letters.start()
        await resources.consumer.start()
        await observability.start()
        observability.set_ready(True)
        await run_until_stopped(
            resources.consumer.run(stop_event, on_health=observability.set_ready),
            stop_event,
            grace_seconds=settings.worker_shutdown_grace_seconds,
        )
    except DatabaseUnavailableError as exc:
        logger.error(
            "GPS worker cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = 1
    except GpsConsumerError as exc:
        logger.error("GPS worker stopped after a failure: %s", exc)
        exit_code = 1
    except RedisUnavailableError as exc:
        logger.error(
            "GPS worker cannot start because Redis is unavailable (%s); "
            "verify REDIS_URL and 'docker compose up -d redis'",
            type(exc).__name__,
        )
        exit_code = 1
    except OSError as exc:
        logger.error("GPS worker could not open its metrics endpoint (%s)", type(exc).__name__)
        exit_code = 1
    finally:
        if duration_timer is not None:
            duration_timer.cancel()
        await observability.close()
        await resources.consumer.stop()
        await resources.dead_letters.close()
        await resources.redis_client.close()
        await resources.engine.dispose()
        restore_handlers()
        logger.info("GPS worker finished: %s", resources.service.stats.summary())

    return exit_code


def main(argv: Sequence[str] | None = None) -> int:
    """Parse arguments, run the worker and return a process exit code."""
    args = build_parser().parse_args(argv)
    settings = get_settings()
    configure_logging(args.log_level or settings.log_level)

    if not settings.kafka_enabled:
        logger.error("KAFKA_ENABLED=false: the GPS consumer worker requires Kafka")
        return 1
    if not settings.redis_enabled:
        logger.error("REDIS_ENABLED=false: the GPS consumer worker requires Redis")
        return 1
    if (problem := kafka_security_problem(settings)) is not None:
        logger.error("%s", problem)
        return 1

    try:
        return asyncio.run(_run(args, settings))
    except KeyboardInterrupt:
        logger.info("GPS worker interrupted")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
