"""Standalone evaluation worker: geofences, route deviation and shipment intelligence.

Run it with::

    python -m app.workers.evaluation_worker

The worker is its own Kafka consumer group (``KAFKA_EVALUATION_CONSUMER_GROUP_ID``)
on the GPS topic, so it neither slows nor is slowed by the persistence/projection
worker (``KAFKA_CONSUMER_GROUP_ID``): each group keeps its own offsets and can be
scaled, stopped or replayed independently. It reads events, updates geofence
state and raises alerts in PostgreSQL, and needs no Redis.

Delivery is at-least-once. A redelivered event cannot raise a second alert (the
state machine ignores an event that is not newer than the stored one, and alerts
carry a deduplication key). A message that keeps failing is dead-lettered to
``KAFKA_EVALUATION_DLQ_TOPIC`` after ``KAFKA_MAX_PROCESSING_ATTEMPTS`` attempts,
so one poison event never blocks the group.

``Ctrl+C`` / ``SIGTERM`` stop the worker after the record in flight has been
finished and its offset committed.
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
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher, KafkaGpsConsumer
from app.infrastructure.kafka_security import kafka_security_problem
from app.infrastructure.kafka_topics import dlq_topic_policy, gps_topic_policy
from app.services.dlq_registry import DlqMessageRegistry
from app.services.evaluation_handler import EvaluationGpsEventHandler
from app.services.event_time import policy_from_settings
from app.services.geofence_evaluation import GeofenceEvaluator
from app.services.gps_consumer import (
    GpsConsumerError,
    GpsConsumerService,
    NoopEventDeduplicator,
)
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.engine import IntelligenceEngine
from app.services.route_deviation import RouteDeviationConfig, RouteDeviationEvaluator
from app.services.shipment_association import ShipmentAssociationGuard
from app.workers.runtime import (
    WorkerObservability,
    install_shutdown_handlers,
    run_until_stopped,
)

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
ROLE = "evaluation"
CLIENT_ID = "fleetpulse-evaluation-consumer"

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_INTERRUPTED = 130


@dataclass(slots=True)
class EvaluationResources:
    """Long-lived resources owned by one evaluation worker process."""

    consumer: KafkaGpsConsumer
    dead_letters: KafkaDeadLetterPublisher
    service: GpsConsumerService
    engine: AsyncEngine


def build_worker(settings: Settings) -> EvaluationResources:
    """Wire Kafka, PostgreSQL and the evaluators from ``settings``."""
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)

    deviations = RouteDeviationEvaluator(
        session_factory,
        RouteDeviationConfig(
            enabled=settings.route_deviation_enabled,
            threshold_meters=settings.route_deviation_threshold_meters,
            min_consecutive_events=settings.route_deviation_min_consecutive_events,
            clear_ratio=settings.route_deviation_clear_ratio,
        ),
        cache_ttl_seconds=settings.evaluation_cache_ttl_seconds,
    )
    handler = EvaluationGpsEventHandler(
        GeofenceEvaluator(
            session_factory,
            cache_ttl_seconds=settings.evaluation_cache_ttl_seconds,
            max_future_skew_seconds=settings.gps_max_future_skew_seconds,
        ),
        deviations,
        IntelligenceEngine(session_factory, IntelligenceConfig.from_settings(settings)),
        associations=ShipmentAssociationGuard(session_factory),
    )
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
        topic=settings.kafka_evaluation_dlq_topic,
        partitions=settings.kafka_gps_partitions,
        replication_factor=settings.kafka_gps_replication_factor,
        delivery_timeout_seconds=settings.kafka_delivery_timeout_seconds,
        registry=registry,
        consumer_name=ROLE,
        consumer_group=settings.kafka_evaluation_consumer_group_id,
        security=security,
        topic_policy=dlq_topic_policy(settings),
    )
    service = GpsConsumerService(
        handler=handler,
        dead_letter_publisher=dead_letters,
        # The handler is idempotent in PostgreSQL; an in-memory filter would only
        # hide redeliveries that should be re-evaluated after a crash.
        deduplicator=NoopEventDeduplicator(),
        max_attempts=settings.kafka_max_processing_attempts,
        retry_delay_seconds=settings.kafka_retry_delay_seconds,
        consumer_name=ROLE,
        consumer_group=settings.kafka_evaluation_consumer_group_id,
        event_time_policy=policy_from_settings(settings),
    )
    consumer = KafkaGpsConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_gps_topic,
        group_id=settings.kafka_evaluation_consumer_group_id,
        partitions=settings.kafka_gps_partitions,
        replication_factor=settings.kafka_gps_replication_factor,
        poll_timeout_seconds=settings.kafka_consumer_poll_timeout_seconds,
        service=service,
        security=security,
        topic_policy=gps_topic_policy(settings),
        client_id=CLIENT_ID,
        consumer_name=ROLE,
    )
    return EvaluationResources(
        consumer=consumer, dead_letters=dead_letters, service=service, engine=engine
    )


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    resources = build_worker(settings)
    stop_event = asyncio.Event()
    restore_handlers = install_shutdown_handlers(stop_event)
    observability = WorkerObservability(settings, ROLE, port=args.metrics_port)

    duration_timer: asyncio.TimerHandle | None = None
    if args.duration_seconds > 0:
        duration_timer = asyncio.get_running_loop().call_later(
            args.duration_seconds, stop_event.set
        )

    logger.info(
        "Evaluation worker starting: topic=%s group=%s dlq=%s attempts=%d route_deviation=%s",
        settings.kafka_gps_topic,
        settings.kafka_evaluation_consumer_group_id,
        settings.kafka_evaluation_dlq_topic,
        settings.kafka_max_processing_attempts,
        settings.route_deviation_enabled,
    )

    exit_code = EXIT_OK
    try:
        await ensure_database_ready(resources.engine)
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
            "Evaluation worker cannot start because PostgreSQL is unavailable (%s); "
            "verify DATABASE_URL and 'docker compose up -d postgres'",
            type(exc).__name__,
        )
        exit_code = EXIT_FAILED
    except GpsConsumerError as exc:
        logger.error("Evaluation worker stopped after a failure: %s", exc)
        exit_code = EXIT_FAILED
    finally:
        if duration_timer is not None:
            duration_timer.cancel()
        await observability.close()
        await resources.consumer.stop()
        await resources.dead_letters.close()
        await resources.engine.dispose()
        restore_handlers()
        logger.info("Evaluation worker finished: %s", resources.service.stats.summary())
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.evaluation_worker",
        description="Evaluate GPS events against geofences and routes and raise alerts.",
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

    if not settings.kafka_enabled:
        logger.error("KAFKA_ENABLED=false: the evaluation worker requires Kafka")
        return EXIT_FAILED
    if (problem := kafka_security_problem(settings)) is not None:
        logger.error("%s", problem)
        return EXIT_FAILED
    try:
        return asyncio.run(_run(args, settings))
    except KeyboardInterrupt:
        logger.info("Evaluation worker interrupted")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
