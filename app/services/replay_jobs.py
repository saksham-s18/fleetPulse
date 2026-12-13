"""API-facing replay job operations: create, inspect, list, cancel."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ConflictError, NotFoundError
from app.models.enums import ReplayJobKind, ReplayJobStatus
from app.models.replay_job import ReplayJob
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.observability.tracing import current_traceparent
from app.repositories.replay_job import ReplayJobRepository
from app.repositories.retention import hold_telemetry_retention_guard
from app.schemas.common import Page
from app.schemas.replay_job import ReplayJobCreate, ReplayJobRead
from app.services.audit import AuditAction, AuditService
from app.services.pagination import build_page
from app.services.transactions import commit_session

REBUILD_SCOPE_KEY = "full"


def scope_key_for(data: ReplayJobCreate) -> str:
    """Canonical text of a job's scope; equal scopes cannot be active together."""
    if data.kind is ReplayJobKind.REBUILD:
        return REBUILD_SCOPE_KEY
    parts = [
        f"v={data.vehicle_id}" if data.vehicle_id else "v=*",
        f"s={data.shipment_id}" if data.shipment_id else "s=*",
        f"from={data.window_start.isoformat()}" if data.window_start else "from=*",
        f"to={data.window_end.isoformat()}" if data.window_end else "to=*",
    ]
    return "|".join(parts)


class ReplayJobService:
    """Create, query and cancel replay jobs. Execution lives in the worker."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._jobs = ReplayJobRepository(session)
        self._audit = AuditService(session)

    async def create(self, data: ReplayJobCreate) -> ReplayJobRead:
        # Serialise with telemetry retention: either the in-flight deletion
        # batch commits first, or retention sees this job and defers.
        await hold_telemetry_retention_guard(self._session)
        if (
            data.vehicle_id is not None
            and await self._session.get(Vehicle, data.vehicle_id) is None
        ):
            raise NotFoundError("Vehicle not found.")
        if (
            data.shipment_id is not None
            and await self._session.get(Shipment, data.shipment_id) is None
        ):
            raise NotFoundError("Shipment not found.")

        job = ReplayJob(
            id=uuid4(),
            kind=data.kind,
            status=ReplayJobStatus.QUEUED,
            scope_key=scope_key_for(data),
            vehicle_id=data.vehicle_id,
            shipment_id=data.shipment_id,
            window_start=data.window_start,
            window_end=data.window_end,
            batch_size=data.batch_size,
            max_events=data.max_events,
            trace_parent=current_traceparent(),
        )
        self._jobs.add(job)
        self._audit.record(
            AuditAction.REPLAY_CREATE,
            resource_type="replay_job",
            resource_id=job.id,
            details={"kind": job.kind.value, "scope_key": job.scope_key},
        )
        # The partial unique index turns a duplicate active scope into a 409.
        await commit_session(self._session)
        await self._session.refresh(job)
        return ReplayJobRead.from_job(job)

    async def get(self, job_id: UUID) -> ReplayJobRead:
        job = await self._jobs.get(job_id)
        if job is None:
            raise NotFoundError("Replay job not found.")
        return ReplayJobRead.from_job(job)

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        status: ReplayJobStatus | None = None,
        kind: ReplayJobKind | None = None,
    ) -> Page[ReplayJobRead]:
        jobs, total = await self._jobs.list(
            status=status, kind=kind, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page([ReplayJobRead.from_job(job) for job in jobs], total, page, page_size)

    async def cancel(self, job_id: UUID) -> ReplayJobRead:
        """Cancel a queued job immediately, or ask a running one to stop.

        A running job is cancelled by its worker at the next checkpoint, and
        immediately if the worker is gone. A rebuild past activation cannot be
        undone and completes instead.
        """
        job = await self._jobs.get(job_id, for_update=True)
        if job is None:
            raise NotFoundError("Replay job not found.")
        if job.status.is_terminal:
            state = job.status.value  # read before the rollback expires the entity
            await self._session.rollback()
            raise ConflictError(f"The replay job is already {state}.")
        if job.status is ReplayJobStatus.QUEUED:
            job.status = ReplayJobStatus.CANCELLED
            job.finished_at = datetime.now(UTC)
        job.cancel_requested = True
        self._audit.record(
            AuditAction.REPLAY_CANCEL,
            resource_type="replay_job",
            resource_id=job.id,
            details={"status": job.status.value},
        )
        await commit_session(self._session)
        await self._session.refresh(job)
        return ReplayJobRead.from_job(job)
