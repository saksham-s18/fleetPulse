"""Full Redis projection rebuild into a shadow namespace.

The active projection is never modified or deleted while a rebuild runs.

1. **Register** a fresh shadow namespace. From this instant every live write is
   applied to the active *and* the shadow namespace by one Lua script, so live
   events arriving during the rebuild are never lost.
2. **Replay** all durable telemetry into the shadow (pinned writes, same
   compare-and-set). Rows that existed when the shadow was registered are all
   visible to the scan; rows ingested later reach the shadow through dual writes.
3. **Catch up**: replay rows received since ``watermark - margin`` once more.
   This is defence in depth for any writer that did not dual-write, and is
   idempotent.
4. **Verify** before activation: the shadow must contain every vehicle that has
   telemetry, and for every vehicle in the active projection the shadow must be
   at least as new.
5. **Activate** atomically (a single Lua script switches the pointer and drops
   the shadow registration), wait the cleanup grace period so in-flight readers
   finish, then delete the superseded namespace.

A failed or cancelled rebuild discards only its shadow. Progress is persisted
per phase, so a crashed worker's job resumes; if the shadow registration was
lost, the rebuild restarts from scratch.
"""

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.observability.metrics import PROJECTION_ACTIVATIONS
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import LiveLocationRepository
from app.repositories.projection import ProjectionRepository
from app.schemas.replay_job import ReplayJobRead
from app.services.replay import ReplayCursor, ReplayOptions, ReplayStats, replay
from app.services.replay_context import JobContext

logger = logging.getLogger(__name__)

PHASE_REPLAY = "replay"
PHASE_CATCHUP = "catchup"
PHASE_VERIFY = "verify"
PHASE_ACTIVATE = "activate"
PHASE_CLEANUP = "cleanup"

#: Persisted when the superseded projection was the legacy (un-namespaced) one.
LEGACY_MARKER = "@legacy"  # not a valid namespace id, so it cannot collide


class RebuildError(Exception):
    """A rebuild failed in a way a retry will not fix. ``code`` is machine-readable."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class RebuildSettings:
    catchup_margin_seconds: int
    cleanup_grace_seconds: float


class RebuildExecutor:
    """Executes (or resumes) one rebuild job."""

    def __init__(
        self,
        *,
        ctx: JobContext,
        session_factory: async_sessionmaker[AsyncSession],
        client: Redis,
        prefix: str,
        settings: RebuildSettings,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._ctx = ctx
        self._session_factory = session_factory
        self._client = client
        self._prefix = prefix
        self._settings = settings
        self._sleep = sleep
        self._projection = ProjectionRepository(client, prefix=prefix)
        self.namespace: str | None = None
        self.activated = False

    def adopt(self, job: ReplayJobRead) -> None:
        """Remember the shadow namespace a previous attempt registered.

        Lets :meth:`abort` discard it even when the job ends (cancelled, retry
        budget exhausted) before :meth:`run` starts.
        """
        self.namespace = job.target_namespace

    async def abort(self) -> None:
        """Discard the shadow of an unsuccessful rebuild (never after activation)."""
        if self.namespace is not None and not self.activated:
            await self._projection.discard_shadow(self.namespace)
            logger.info("Rebuild job %s discarded shadow namespace", self._ctx.job_id)

    async def run(self, job: ReplayJobRead) -> ReplayStats:
        stats = ReplayStats(
            batches=job.progress.batches_done,
            scanned=job.progress.events_scanned,
            applied=job.progress.events_applied,
            unchanged=job.progress.events_unchanged,
            stale=job.progress.events_stale,
            rejected=job.progress.events_rejected,
        )
        cursor = (
            ReplayCursor(job.progress.cursor.recorded_at, job.progress.cursor.event_id)
            if job.progress.cursor is not None
            else ReplayCursor()
        )
        self.namespace = job.target_namespace
        phase = job.phase
        watermark = job.watermark_at

        active = await self._projection.active_namespace()
        if self.namespace is not None and active == self.namespace:
            # Crashed after the pointer switch: only cleanup is left.
            self.activated = True
            phase = PHASE_CLEANUP
        elif (
            self.namespace is None
            or phase is None
            or watermark is None
            or await self._projection.shadow_namespace() != self.namespace
        ):
            phase, stats, cursor, watermark = await self._start_fresh(job)
        else:
            logger.info("Rebuild job %s resuming in phase %s", job.id, phase)

        assert self.namespace is not None
        pinned = LiveLocationRepository(self._client, prefix=self._prefix, namespace=self.namespace)

        if phase == PHASE_REPLAY:
            await self._replay(
                pinned, ReplayOptions(batch_size=job.batch_size), stats, cursor, phase
            )
            phase, cursor = PHASE_CATCHUP, ReplayCursor()
            await self._ctx.save_progress(cursor, stats, phase=phase)

        if phase == PHASE_CATCHUP:
            assert watermark is not None
            since = watermark - timedelta(seconds=self._settings.catchup_margin_seconds)
            options = ReplayOptions(batch_size=job.batch_size, received_since=since)
            await self._replay(pinned, options, stats, cursor, phase)
            phase, cursor = PHASE_VERIFY, ReplayCursor()
            await self._ctx.save_progress(cursor, stats, phase=phase)

        if phase == PHASE_VERIFY:
            await self._verify()
            phase = PHASE_ACTIVATE
            await self._ctx.checkpoint({"phase": phase})

        if phase == PHASE_ACTIVATE:
            previous = await self._projection.active_namespace()
            await self._ctx.checkpoint({"previous_namespace": previous or LEGACY_MARKER})
            result = await self._projection.activate(self.namespace)
            self.activated = True
            PROJECTION_ACTIVATIONS.inc()
            if not result.already_active:
                previous = result.previous
            logger.info(
                "Rebuild job %s activated namespace %s (previous=%s)",
                job.id,
                self.namespace,
                previous or LEGACY_MARKER,
            )
            phase = PHASE_CLEANUP
            await self._ctx.checkpoint(
                {"phase": phase, "previous_namespace": previous or LEGACY_MARKER},
                interruptible=False,
            )

        if phase == PHASE_CLEANUP:
            await self._cleanup()
        return stats

    async def _start_fresh(
        self, job: ReplayJobRead
    ) -> tuple[str, ReplayStats, ReplayCursor, datetime]:
        """(Re)initialise: discard partial shadow state, register a new shadow."""
        if self.namespace is not None:
            await self._projection.discard_shadow(self.namespace)
        stale = await self._projection.shadow_namespace()
        if stale is not None:
            # Only one rebuild can be active (unique index), so any other
            # registered shadow was left behind by an abandoned rebuild.
            await self._projection.discard_shadow(stale)

        namespace = uuid.uuid4().hex[:16]
        stats, cursor = ReplayStats(), ReplayCursor()
        # Persist the namespace *before* registering it so a crash in between
        # still lets the next worker find and discard it.
        await self._ctx.save_progress(
            cursor, stats, phase=PHASE_REPLAY, target_namespace=namespace, watermark_at=None
        )
        self.namespace = namespace
        if not await self._projection.register_shadow(namespace):
            raise RebuildError("shadow_conflict", "another shadow projection is registered")
        async with self._session_factory() as session:
            watermark = await GpsTelemetryRepository(session).database_time()
        await self._ctx.checkpoint({"watermark_at": watermark})
        logger.info(
            "Rebuild job %s registered shadow namespace %s at watermark %s",
            job.id,
            namespace,
            watermark.isoformat(),
        )
        return PHASE_REPLAY, stats, cursor, watermark

    async def _replay(
        self,
        target: LiveLocationRepository,
        options: ReplayOptions,
        stats: ReplayStats,
        cursor: ReplayCursor,
        phase: str,
    ) -> None:
        async def on_batch(batch_cursor: ReplayCursor, batch_stats: ReplayStats) -> None:
            await self._ctx.save_progress(batch_cursor, batch_stats, phase=phase)

        await replay(
            self._session_factory,
            target,
            options,
            stats,
            run_id=f"{self._ctx.job_id.hex[:8]}:{phase}",
            cursor=cursor,
            on_batch=on_batch,
        )

    async def _verify(self) -> None:
        assert self.namespace is not None
        async with self._session_factory() as session:
            expected = await GpsTelemetryRepository(session).count_vehicles_with_telemetry()
        await self._ctx.checkpoint({"phase": PHASE_VERIFY})

        async def has_telemetry(vehicle_id: UUID) -> bool:
            async with self._session_factory() as session:
                return await GpsTelemetryRepository(session).has_telemetry(vehicle_id)

        result = await self._projection.verify(self.namespace, has_telemetry)
        logger.info(
            "Rebuild job %s verification: expected>=%d shadow=%d active=%d checked=%d "
            "missing=%d orphaned=%d regressed=%d poisoned=%d",
            self._ctx.job_id,
            expected,
            result.shadow_members,
            result.active_members,
            result.checked,
            result.missing,
            result.orphaned,
            result.regressed,
            result.poisoned,
        )
        if result.shadow_members < expected:
            raise RebuildError(
                "verification_failed",
                f"shadow projection has {result.shadow_members} vehicles, "
                f"expected at least {expected}",
            )
        if not result.ok:
            raise RebuildError(
                "verification_failed",
                f"shadow projection is behind the active one "
                f"(missing={result.missing}, regressed={result.regressed}; "
                f"examples: {', '.join(result.samples[:3])})",
            )

    async def _cleanup(self) -> None:
        """Wait out the grace period, then delete every superseded namespace.

        Sweeping "everything that is neither active nor the registered shadow"
        also removes the previous namespace (or the legacy layout) and any
        leftovers of earlier crashed rebuilds, and is safe to repeat.
        """
        remaining = self._settings.cleanup_grace_seconds
        step = max(0.05, min(remaining, self._ctx.lease_seconds / 3)) if remaining > 0 else 0
        while remaining > 0:
            await self._sleep(min(step, remaining))
            remaining -= step
            await self._ctx.checkpoint({}, interruptible=False)

        active = await self._projection.active_namespace()
        deleted = 0
        shadow = await self._projection.shadow_namespace()
        for orphan in await self._projection.list_namespaces():
            if orphan not in (active, shadow):
                deleted += await self._projection.delete_namespace(orphan)
        if active is not None and await self._projection.legacy_exists():
            deleted += await self._projection.delete_namespace(None)
        logger.info("Rebuild job %s removed %d superseded keys", self._ctx.job_id, deleted)
