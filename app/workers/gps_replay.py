"""Standalone GPS replay worker.

Reads durable telemetry from PostgreSQL in bounded batches and re-applies it to
the Redis live-location projection. PostgreSQL is the source of truth; Redis
only holds the latest position per vehicle and can always be repaired from it.

Run it as::

    python -m app.workers.gps_replay

Guarantees and limits:

- Replay is **safe to rerun from the beginning**. Every write goes through the
  Redis compare-and-set script, so older telemetry never overwrites a newer
  live location and repeated runs change nothing.
- Replay does **not** resume. The ``(recorded_at, event_id)`` cursor lives in
  memory for one run only; a failed or interrupted run is repeated from the
  start of the selected window.
- A Redis outage or PostgreSQL read failure aborts the run (exit code 1).
- Telemetry Redis can never store (see ``LiveLocationRejectedError``) is
  skipped, counted and reported; the run then exits with code 1 because the
  projection is knowingly incomplete for those events.

The entry point is independent of FastAPI and Kafka: it publishes nothing and
does not touch consumer offsets.
"""

import argparse
import asyncio
import logging
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import (
    DatabaseUnavailableError,
    create_engine,
    create_session_factory,
    ensure_database_ready,
)
from app.infrastructure.redis import RedisClient, RedisUnavailableError
from app.models.gps_telemetry import GpsTelemetry
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import (
    LiveLocationRejectedError,
    LiveLocationRepository,
    LiveLocationStoreError,
)
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 100
MAX_BATCH_SIZE = 5000

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_INTERRUPTED = 130


# ---------------------------------------------------------------------------
# Resources
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, repr=False)
class ReplayResources:
    """Long-lived resources owned by one replay process.

    ``repr`` is disabled on purpose so engine and client details can never end
    up in a log line.
    """

    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    redis_client: RedisClient
    live_location: LiveLocationRepository


def build_resources(settings: Settings) -> ReplayResources:
    """Create the PostgreSQL engine, Redis client and live-location repository."""
    engine = create_engine(settings)
    redis_client = RedisClient(settings)
    return ReplayResources(
        engine=engine,
        session_factory=create_session_factory(engine),
        redis_client=redis_client,
        live_location=LiveLocationRepository(
            redis_client.client,
            prefix=settings.redis_key_prefix,
        ),
    )


# ---------------------------------------------------------------------------
# Replay core
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReplayOptions:
    """Selection and sizing of one replay run."""

    vehicle_id: UUID | None = None
    shipment_id: UUID | None = None
    start: datetime | None = None
    end: datetime | None = None
    batch_size: int = DEFAULT_BATCH_SIZE
    max_events: int | None = None


@dataclass(slots=True)
class ReplayStats:
    """Operational counters for one run.

    ``scanned`` counts events that received an outcome, so it always equals
    ``applied + unchanged + stale + rejected``. An event whose Redis write
    failed is not counted; it is reported by the abort log instead.
    """

    batches: int = 0
    scanned: int = 0
    applied: int = 0
    unchanged: int = 0
    stale: int = 0
    rejected: int = 0

    def summary(self) -> str:
        return (
            f"batches={self.batches} scanned={self.scanned} applied={self.applied} "
            f"unchanged={self.unchanged} stale={self.stale} rejected={self.rejected}"
        )


class ReplayCursor:
    """In-memory keyset cursor for one run (never persisted).

    It holds the ``(recorded_at, event_id)`` pair of the last fully applied
    row, so the next batch starts strictly after it.
    """

    def __init__(self) -> None:
        self.recorded_at: datetime | None = None
        self.event_id: UUID | None = None

    def advance(self, row: GpsTelemetry) -> None:
        """Move past ``row``; refuse to stand still or go backwards.

        A cursor that does not strictly advance would refetch the same rows
        forever, so it is treated as a bug and aborts the run.
        """
        if (
            self.recorded_at is not None
            and self.event_id is not None
            and (row.recorded_at, row.event_id) <= (self.recorded_at, self.event_id)
        ):
            raise RuntimeError("replay cursor did not advance")
        self.recorded_at = row.recorded_at
        self.event_id = row.event_id


def _to_live_write(row: GpsTelemetry) -> LiveLocationWrite:
    return LiveLocationWrite(
        vehicle_id=row.vehicle_id,
        event_id=row.event_id,
        latitude=row.latitude,
        longitude=row.longitude,
        speed_kmh=row.speed_kmh,
        heading=row.heading,
        recorded_at=row.recorded_at,
        received_at=row.received_at,
        shipment_id=row.shipment_id,
    )


async def _fetch_batch(
    session_factory: async_sessionmaker[AsyncSession],
    options: ReplayOptions,
    cursor: ReplayCursor,
    limit: int,
) -> list[GpsTelemetry]:
    """Read one batch in its own short-lived session.

    The session is closed (and its connection returned to the pool) before any
    Redis call, so a slow or failing Redis never pins a PostgreSQL connection
    or an open transaction.
    """
    async with session_factory() as session:
        return await GpsTelemetryRepository(session).list_replay_batch(
            vehicle_id=options.vehicle_id,
            shipment_id=options.shipment_id,
            start=options.start,
            end=options.end,
            after_recorded_at=cursor.recorded_at,
            after_event_id=cursor.event_id,
            limit=limit,
        )


async def replay(
    resources: ReplayResources,
    options: ReplayOptions,
    stats: ReplayStats,
    *,
    run_id: str,
) -> None:
    """Apply telemetry to Redis in ``(recorded_at, event_id)`` order.

    Memory is bounded by one batch. ``stats`` is updated in place so the caller
    can report accurate counters even when the run aborts. Redis failures and
    PostgreSQL errors propagate; cancellation propagates untouched.
    """
    cursor = ReplayCursor()
    while True:
        limit = options.batch_size
        if options.max_events is not None:
            # Never fetch more rows than the cap still allows.
            limit = min(limit, options.max_events - stats.scanned)
        if limit < 1:
            return

        batch = await _fetch_batch(resources.session_factory, options, cursor, limit)
        if not batch:
            return
        stats.batches += 1

        for row in batch:
            try:
                outcome = await resources.live_location.apply(_to_live_write(row))
            except LiveLocationRejectedError:
                stats.rejected += 1
                stats.scanned += 1
                logger.warning(
                    "Replay run_id=%s skipped event %s: Redis cannot store it", run_id, row.event_id
                )
                continue
            except LiveLocationStoreError:
                logger.error(
                    "Replay run_id=%s batch=%d aborting: Redis write failed for event %s",
                    run_id,
                    stats.batches,
                    row.event_id,
                )
                raise

            stats.scanned += 1
            if outcome is LocationUpdateOutcome.APPLIED:
                stats.applied += 1
            elif outcome is LocationUpdateOutcome.DUPLICATE:
                stats.unchanged += 1
            else:
                stats.stale += 1

        cursor.advance(batch[-1])
        logger.debug("Replay run_id=%s batch %d done: %s", run_id, stats.batches, stats.summary())


async def _run(options: ReplayOptions, settings: Settings) -> int:
    """Run one replay and always release every resource. Returns an exit code."""
    run_id = uuid.uuid4().hex[:12]
    logger.info(
        "Replay run_id=%s starting: vehicle_id=%s shipment_id=%s from=%s to=%s "
        "batch_size=%d max_events=%s",
        run_id,
        options.vehicle_id,
        options.shipment_id,
        options.start,
        options.end,
        options.batch_size,
        options.max_events,
    )

    resources = build_resources(settings)
    stats = ReplayStats()
    try:
        await ensure_database_ready(resources.engine)
        await resources.redis_client.start()
        await replay(resources, options, stats, run_id=run_id)
    except asyncio.CancelledError:
        logger.warning("Replay run_id=%s cancelled: %s", run_id, stats.summary())
        raise
    except DatabaseUnavailableError:
        logger.error("Replay run_id=%s aborted: PostgreSQL is unavailable", run_id)
        return EXIT_FAILED
    except RedisUnavailableError:
        logger.error("Replay run_id=%s aborted: Redis is unavailable", run_id)
        return EXIT_FAILED
    except LiveLocationStoreError as exc:
        logger.error(
            "Replay run_id=%s aborted by a Redis failure (%s): %s",
            run_id,
            type(exc).__name__,
            stats.summary(),
        )
        return EXIT_FAILED
    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        logger.error(
            "Replay run_id=%s aborted by a PostgreSQL failure (%s): %s",
            run_id,
            type(exc).__name__,
            stats.summary(),
        )
        return EXIT_FAILED
    except Exception as exc:
        # Log the type only: exception text from drivers can embed connection
        # details. The traceback is available at DEBUG.
        logger.error(
            "Replay run_id=%s aborted by an unexpected %s: %s",
            run_id,
            type(exc).__name__,
            stats.summary(),
            exc_info=logger.isEnabledFor(logging.DEBUG),
        )
        return EXIT_FAILED
    finally:
        await _release(resources)

    if stats.rejected:
        logger.error(
            "Replay run_id=%s finished with %d event(s) Redis cannot store: %s",
            run_id,
            stats.rejected,
            stats.summary(),
        )
        return EXIT_FAILED
    logger.info("Replay run_id=%s finished: %s", run_id, stats.summary())
    return EXIT_OK


async def _release(resources: ReplayResources) -> None:
    """Close Redis, then dispose the engine; one failure never skips the other."""
    await resources.redis_client.close()
    try:
        await resources.engine.dispose()
    except Exception as exc:  # best effort during shutdown
        logger.warning("PostgreSQL engine disposal failed (%s)", type(exc).__name__)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_timestamp(value: str) -> datetime:
    """Parse an ISO 8601 timestamp that carries a UTC offset."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not an ISO 8601 timestamp: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone offset")
    return parsed.astimezone(UTC)


def _int_between(minimum: int, maximum: int | None) -> Callable[[str], int]:
    def parse(value: str) -> int:
        try:
            number = int(value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"not an integer: {value!r}") from exc
        if number < minimum or (maximum is not None and number > maximum):
            bound = f">= {minimum}" if maximum is None else f"between {minimum} and {maximum}"
            raise argparse.ArgumentTypeError(f"must be {bound}, got {number}")
        return number

    return parse


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.gps_replay",
        description=(
            "Re-apply durable GPS telemetry from PostgreSQL to the Redis live-location "
            "projection. Safe to rerun from the beginning; it does not resume."
        ),
    )
    parser.add_argument("--vehicle-id", type=UUID, help="replay only this vehicle")
    parser.add_argument("--shipment-id", type=UUID, help="replay only this shipment")
    parser.add_argument(
        "--from",
        dest="start",
        type=_parse_timestamp,
        help="inclusive lower bound for recorded_at (ISO 8601 with offset)",
    )
    parser.add_argument(
        "--to",
        dest="end",
        type=_parse_timestamp,
        help="inclusive upper bound for recorded_at (ISO 8601 with offset)",
    )
    parser.add_argument(
        "--batch-size",
        type=_int_between(1, MAX_BATCH_SIZE),
        default=DEFAULT_BATCH_SIZE,
        help=f"rows per PostgreSQL batch, 1-{MAX_BATCH_SIZE} (default: {DEFAULT_BATCH_SIZE})",
    )
    parser.add_argument(
        "--max-events",
        type=_int_between(1, None),
        default=None,
        help="stop after this many events in (recorded_at, event_id) order; positive",
    )
    parser.add_argument(
        "--mode",
        choices=["incremental"],
        default="incremental",
        help="'incremental' re-applies telemetry without clearing Redis; full "
        "rebuild is not implemented",
    )
    parser.add_argument(
        "--log-level",
        default=None,
        choices=LOG_LEVELS,
        help="override LOG_LEVEL from settings",
    )
    return parser


def options_from_args(args: argparse.Namespace) -> ReplayOptions:
    """Map parsed CLI arguments onto :class:`ReplayOptions`."""
    return ReplayOptions(
        vehicle_id=args.vehicle_id,
        shipment_id=args.shipment_id,
        start=args.start,
        end=args.end,
        batch_size=args.batch_size,
        max_events=args.max_events,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``python -m app.workers.gps_replay``."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.vehicle_id is not None and args.shipment_id is not None:
        parser.error("--vehicle-id and --shipment-id are mutually exclusive")
    if args.start is not None and args.end is not None and args.start > args.end:
        parser.error("--from must not be after --to")

    settings = get_settings()
    configure_logging(args.log_level or settings.log_level)
    if not settings.redis_enabled:
        logger.error("REDIS_ENABLED=false: the replay worker requires Redis")
        return EXIT_FAILED

    try:
        return asyncio.run(_run(options_from_args(args), settings))
    except KeyboardInterrupt:
        logger.warning("Replay interrupted; rerun from the beginning to complete it")
        return EXIT_INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
