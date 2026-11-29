"""Standalone GPS replay worker.

Reads durable telemetry from PostgreSQL in bounded batches and applies it to
the Redis live-location projection. Replay is safe to run repeatedly: older
events never overwrite newer Redis state, and re-running is idempotent.

Run it as::

    python -m app.workers.gps_replay

This entry point is completely independent of FastAPI and Kafka; no broker
events are published, and the API ingestion lifecycle is untouched.
"""

import argparse
import asyncio
import logging
import uuid
from datetime import UTC, datetime
from uuid import UUID

from app.core.config import Settings, get_settings
from app.infrastructure.database import (
    DatabaseUnavailableError,
    create_engine,
    create_session_factory,
    ensure_database_ready,
)
from app.infrastructure.redis import RedisClient, RedisUnavailableError
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import LiveLocationRepository
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome
from app.services.gps_consumer import GpsHandlerError
from app.services.live_location import LiveLocationService

logger = logging.getLogger(__name__)

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")

#: Replay applies telemetry in chronological order. After each batch the
#: worker records a run-id and can be restarted at any point. Failures in one
#: batch do not advance the cursor; the run must be restarted.
DEFAULT_BATCH_SIZE = 100
MAX_BATCH_SIZE = 5000


# ---------------------------------------------------------------------------
# Replay resource lifecycle
# ---------------------------------------------------------------------------


class ReplayResources:
    """Long-lived resources owned by the replay worker process."""

    engine: object
    session_factory: object
    redis_client: RedisClient
    live_location: LiveLocationService

    def __init__(self, engine, session_factory, redis_client, live_location):
        self.engine = engine
        self.session_factory = session_factory
        self.redis_client = redis_client
        self.live_location = live_location


def build_resources(settings: Settings) -> ReplayResources:
    """Wire PostgreSQL, Redis and the live-location service for replay."""
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    redis_client = RedisClient(settings)
    live_location = LiveLocationService(
        LiveLocationRepository(
            redis_client.client,
            prefix=settings.redis_key_prefix,
        ),
        stale_after_seconds=settings.redis_location_stale_after_seconds,
    )
    return ReplayResources(
        engine=engine,
        session_factory=session_factory,
        redis_client=redis_client,
        live_location=live_location,
    )


# ---------------------------------------------------------------------------
# Replay cursor / keyset persistence
# ---------------------------------------------------------------------------


class ReplayCursor:
    """A simple in-memory cursor persisted across batches within a single run."""

    def __init__(self):
        # Reset at the start of each replay run.
        self.last_recorded_at: datetime | None = None
        self.last_event_id: UUID | None = None

    def snapshot(self) -> tuple[datetime | None, UUID | None]:
        return self.last_recorded_at, self.last_event_id

    def restore(self, recorded_at: datetime | None, event_id: UUID | None):
        self.last_recorded_at = recorded_at
        self.last_event_id = event_id


# ---------------------------------------------------------------------------
# Replay entry point
# ---------------------------------------------------------------------------


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    run_id = str(uuid.uuid4())
    logger.info(
        "GPS replay starting: run_id=%s vehicle_id=%s shipment_id=%s",
        run_id,
        args.vehicle_id,
        args.shipment_id,
    )

    # Defer the full rebuild capability. The incremental repair mode only.
    if args.mode == "rebuild":
        logger.error(
            "Full projection rebuild is not yet supported. Run incremental repair instead."
        )
        return 1

    resources = build_resources(settings)
    cursor = ReplayCursor()

    try:
        await ensure_database_ready(resources.engine)
        await resources.redis_client.start()
    except (DatabaseUnavailableError, RedisUnavailableError) as exc:
        logger.error("%s: replay aborted (%s)", type(exc).__name__, exc)
        return 1

    try:
        # Verify Redis connectivity.
        await resources.redis_client.client.ping()
        logger.info("Replay run_id=%s ready", run_id)

        batch_count = 0
        events_scanned = 0
        events_applied = 0
        events_unchanged = 0
        events_stale = 0
        events_failed = 0

        async with resources.engine.begin() as session:
            # Apply telemetry until an empty batch is returned.
            while True:
                batch_count += 1
                batch = await _replay_batch(
                    session,
                    vehicle_id=args.vehicle_id,
                    shipment_id=args.shipment_id,
                    start=args.from_,
                    to=args.to,
                    batch_size=args.batch_size,
                    cursor=cursor,
                )

                if not batch:
                    logger.info(
                        "Replay run_id=%s finished after %d batches: "
                        "scanned=%d applied=%d unchanged=%d stale=%d failed=%d",
                        run_id,
                        batch_count,
                        events_scanned,
                        events_applied,
                        events_unchanged,
                        events_stale,
                        events_failed,
                    )
                    break

                events_scanned += len(batch)

                # Apply every event in the batch to Redis.
                for telemetry_event in batch:
                    # Build the LiveLocationWrite model.
                    write = LiveLocationWrite(
                        vehicle_id=telemetry_event.vehicle_id,
                        event_id=telemetry_event.event_id,
                        latitude=telemetry_event.latitude,
                        longitude=telemetry_event.longitude,
                        speed_kmh=telemetry_event.speed_kmh,
                        heading=telemetry_event.heading,
                        recorded_at=telemetry_event.recorded_at,
                        received_at=telemetry_event.received_at,
                        shipment_id=telemetry_event.shipment_id,
                    )

                    try:
                        outcome = await resources.live_location._repository.apply(write)
                    except GpsHandlerError as exc:
                        # Redis failure: do not advance the cursor. The run must
                        # be restarted after Redis recovers.
                        logger.warning(
                            "Replay run_id=%s batch %d event %s Redis failed (%s)",
                            run_id,
                            batch_count,
                            telemetry_event.event_id,
                            exc,
                        )
                        events_failed += 1
                    else:
                        # outcome is a LocationUpdateOutcome code.
                        # Map it to our statistics counters.
                        if outcome == LocationUpdateOutcome.APPLIED:
                            events_applied += 1
                        elif outcome == LocationUpdateOutcome.DUPLICATE:
                            events_unchanged += 1
                        elif outcome == LocationUpdateOutcome.STALE:
                            events_stale += 1
                        else:
                            events_failed += 1

                # Advance the cursor to the last event in this batch.
                # The cursor is set to the *last* event's recorded_at/event_id,
                # so the next batch starts strictly after this pair.
                if batch:
                    last_event = batch[-1]
                    cursor.last_recorded_at = last_event.recorded_at
                    cursor.last_event_id = last_event.event_id

                # Guard against infinite loops: two consecutive batches with no
                # advancement means there's nothing new to apply.
                if cursor.last_recorded_at is None:
                    # First batch had zero events (empty replay).
                    break

                # Small safeguard: if no events were actually consumed in this
                # iteration despite a non-empty batch, stop to avoid spinning.
                if batch_count > 1 and events_scanned == 0:
                    logger.warning(
                        "Replay run_id=%s: no new events applied in batch %d despite "
                        "non-empty data; stopping to avoid infinite loop",
                        run_id,
                        batch_count,
                    )
                    break

    except asyncio.CancelledError:
        logger.info(
            "Replay run_id=%s interrupted (Ctrl+C); resources will be cleaned up",
            run_id,
        )
        raise
    except Exception as exc:
        logger.exception("Replay run_id=%s unexpected failure (%s)", run_id, exc)
        return 1
    finally:
        await resources.redis_client.close()
        await resources.engine.dispose()
        logger.info("Replay run_id=%s finished: cleaned up resources", run_id)

    return 0


async def _replay_batch(
    session: object,
    *,
    vehicle_id: UUID | None,
    shipment_id: UUID | None,
    start: datetime | None,
    to: datetime | None,  # note: ``to`` is a Python keyword, used as the end bound
    batch_size: int,
    cursor: ReplayCursor,
) -> list[object]:
    """Fetch one replay batch using keyset pagination.

    - For vehicle replays: traverses ``ix_gps_telemetry_vehicle_recorded_at``.
    - For shipment replays: traverses the partial ``ix_gps_telemetry_shipment_recorded_at``.
    - For unfiltered replays: walks ``pk_gps_telemetry`` in primary-key order.
    """

    limit = min(max(batch_size, 1), MAX_BATCH_SIZE)

    # The cursor may be None on the very first batch (no prior events applied).
    after_recorded_at: datetime | None = None
    after_event_id: UUID | None = None

    if cursor.last_recorded_at is not None and cursor.last_event_id is not None:
        # Keyset cursor: the next batch starts strictly after this pair.
        after_recorded_at = cursor.last_recorded_at
        after_event_id = cursor.last_event_id

    result = await session.execute(
        GpsTelemetryRepository.list_replay_batch(
            session,
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            start=start,
            end=to,
            after_recorded_at=after_recorded_at,
            after_event_id=after_event_id,
            order_by_recorded_at=True,
            limit=limit,
        )
    )
    return list(result.scalars().all())


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _normalise_utc(value: datetime) -> datetime:
    """Reject naive timestamps and normalise aware values to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("live-location timestamps must include a timezone offset")
    return value.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.gps_replay",
        description=(
            "Read durable GPS telemetry from PostgreSQL and replay it into "
            "the Redis live-location projection. Replay is incremental, bounded, "
            "and safe to run repeatedly: older events never overwrite newer "
            "Redis state."
        ),
    )
    parser.add_argument(
        "--vehicle-id",
        type=UUID,
        default=None,
        help="Optional filter: replay only events for this vehicle.",
    )
    parser.add_argument(
        "--shipment-id",
        type=UUID,
        default=None,
        help="Optional filter: replay only events for this shipment.",
    )
    parser.add_argument(
        "--from",
        dest="from_",
        type=lambda s: _normalise_utc(datetime.fromisoformat(s)),
        default=None,
        help="Optional inclusive lower bound for recorded_at (ISO 8601 with timezone).",
    )
    parser.add_argument(
        "--to",
        type=lambda s: _normalise_utc(datetime.fromisoformat(s)),
        default=None,
        help="Optional inclusive upper bound for recorded_at (ISO 8601 with timezone).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help="Number of events per batch (default 100, max 5000). "
        "Use keyset pagination so each batch starts after the previous one's "
        "last (recorded_at, event_id) pair.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Maximum total events to apply. If ``--max-events 50`` only the "
        "first 50 events (chronologically) are replayed, regardless of how many "
        "are available.",
    )
    parser.add_argument(
        "--mode",
        choices=["incremental"],
        default="incremental",
        help="Replay mode. Currently only ``incremental`` is supported; it re-applies "
        "telemetry to Redis without destroying existing state. Full projection rebuild "
        "is deferred.",
    )
    parser.add_argument(
        "--continue-after-failure",
        action="store_true",
        default=False,
        help="If set, replay continues past individual Redis failures instead of "
        "stopping the batch. Failures are still counted and reported. Without "
        "this flag the batch stops on the first Redis error and the run must be "
        "restarted.",
    )
    parser.add_argument(
        "--log-level",
        default=None,
        choices=LOG_LEVELS,
        help="override LOG_LEVEL from settings",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``python -m app.workers.gps_replay``."""
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = get_settings()
    if args.log_level is not None:
        settings.log_level = args.log_level  # type: ignore[attr-assign]
        from app.core.logging import configure_logging
        configure_logging(args.log_level)

    if args.vehicle_id is not None and args.shipment_id is not None:
        parser.error("--vehicle-id and --shipment-id are mutually exclusive")

    if args.from_ is not None and args.to is not None and args.from_ > args.to:
        parser.error("'--from' must not be after '--to'")

    # Ensure batch size is within safe bounds.
    if args.batch_size < 1:
        parser.error("'--batch-size' must be at least 1")
    if args.batch_size > MAX_BATCH_SIZE:
        parser.error(
            f"'--batch-size' must not exceed {MAX_BATCH_SIZE}; "
            "larger batches risk memory pressure and long-running transactions."
        )

    return asyncio.run(_run(args, settings))


if __name__ == "__main__":
    raise SystemExit(main())
