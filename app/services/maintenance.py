"""Vehicle maintenance: scheduled, in progress, then completed or cancelled.

Starting work puts the vehicle into ``maintenance`` (it can no longer be
assigned), finishing it makes the vehicle ``active`` again. While work is in
progress the vehicle's status cannot be set to ``active`` by hand.
"""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ConflictError, NotFoundError
from app.models.enums import MaintenanceStatus, VehicleStatus
from app.models.fleet import MaintenanceRecord
from app.models.vehicle import Vehicle
from app.repositories.assignment import AssignmentRepository
from app.repositories.fleet import MaintenanceRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.common import Page
from app.schemas.fleet import MaintenanceCreate, MaintenanceRead
from app.services.audit import AuditAction, AuditService
from app.services.pagination import build_page
from app.services.transactions import commit_session

NOT_FOUND = "Maintenance record not found."


class MaintenanceService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._records = MaintenanceRepository(session)
        self._vehicles = VehicleRepository(session)
        self._audit = AuditService(session)

    async def schedule(
        self, vehicle_id: UUID, data: MaintenanceCreate, *, record_id: UUID | None = None
    ) -> MaintenanceRead:
        vehicle = await self._vehicles.get(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        record = MaintenanceRecord(
            id=record_id or uuid4(),
            organization_id=vehicle.organization_id,
            vehicle_id=vehicle_id,
            **data.model_dump(),
        )
        self._records.add(record)
        return await self._saved(record, AuditAction.MAINTENANCE_SCHEDULE)

    async def get(self, record_id: UUID) -> MaintenanceRead:
        record = await self._records.get(record_id)
        if record is None:
            raise NotFoundError(NOT_FOUND)
        return MaintenanceRead.model_validate(record)

    async def list_for_vehicle(
        self, vehicle_id: UUID, *, status: MaintenanceStatus | None, page: int, page_size: int
    ) -> Page[MaintenanceRead]:
        if await self._vehicles.get(vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")
        records, total = await self._records.list_for_vehicle(
            vehicle_id, status=status, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page(
            [MaintenanceRead.model_validate(record) for record in records], total, page, page_size
        )

    async def start(self, record_id: UUID) -> MaintenanceRead:
        record, vehicle = await self._lock(record_id)
        if record.status != MaintenanceStatus.SCHEDULED:
            raise ConflictError("Only scheduled maintenance can be started.")
        if vehicle.status == VehicleStatus.INACTIVE:
            raise ConflictError("The vehicle is inactive.")
        if await self._records.in_progress(vehicle.id) is not None:
            raise ConflictError("The vehicle is already in maintenance.")
        if await AssignmentRepository(self._session).has_active_for_vehicle(vehicle.id):
            raise ConflictError("The vehicle has an active assignment; end it first.")
        record.status = MaintenanceStatus.IN_PROGRESS
        record.started_at = datetime.now(UTC)
        vehicle.status = VehicleStatus.MAINTENANCE
        return await self._saved(record, AuditAction.MAINTENANCE_START)

    async def complete(self, record_id: UUID, notes: str | None = None) -> MaintenanceRead:
        record, vehicle = await self._lock(record_id)
        if record.status != MaintenanceStatus.IN_PROGRESS:
            raise ConflictError("Only maintenance in progress can be completed.")
        self._finish(record, vehicle, MaintenanceStatus.COMPLETED, notes)
        return await self._saved(record, AuditAction.MAINTENANCE_COMPLETE)

    async def cancel(self, record_id: UUID, notes: str | None = None) -> MaintenanceRead:
        record, vehicle = await self._lock(record_id)
        if record.status not in {MaintenanceStatus.SCHEDULED, MaintenanceStatus.IN_PROGRESS}:
            raise ConflictError("This maintenance is already finished.")
        self._finish(record, vehicle, MaintenanceStatus.CANCELLED, notes)
        return await self._saved(record, AuditAction.MAINTENANCE_CANCEL)

    def _finish(
        self,
        record: MaintenanceRecord,
        vehicle: Vehicle,
        status: MaintenanceStatus,
        notes: str | None,
    ) -> None:
        in_progress = record.status == MaintenanceStatus.IN_PROGRESS
        # A vehicle deactivated in the meantime stays inactive.
        if in_progress and vehicle.status == VehicleStatus.MAINTENANCE:
            vehicle.status = VehicleStatus.ACTIVE
        now = datetime.now(UTC)
        record.status = status
        record.finished_at = max(now, record.started_at or now)
        if notes is not None:
            record.notes = notes

    async def _lock(self, record_id: UUID) -> tuple[MaintenanceRecord, Vehicle]:
        """Lock the vehicle, then the record (the order used everywhere)."""
        found = await self._records.get(record_id)
        if found is None:
            raise NotFoundError(NOT_FOUND)
        vehicle = await self._vehicles.lock(found.vehicle_id)
        record = await self._records.get(record_id, for_update=True)
        if vehicle is None or record is None:
            raise NotFoundError(NOT_FOUND)
        return record, vehicle

    async def _saved(self, record: MaintenanceRecord, action: str) -> MaintenanceRead:
        self._audit.record(
            action,
            resource_type="maintenance",
            resource_id=record.id,
            details={"vehicle_id": str(record.vehicle_id), "title": record.title},
        )
        await commit_session(self._session)
        await self._session.refresh(record)
        return MaintenanceRead.model_validate(record)
