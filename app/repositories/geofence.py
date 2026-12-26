"""PostgreSQL access for geofences and their per-vehicle state."""

from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.enums import GeofenceShape, ZoneState
from app.models.geofence import Geofence, GeofenceVehicleState


class GeofenceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, geofence: Geofence) -> None:
        self._session.add(geofence)

    async def get(self, geofence_id: UUID, *, for_update: bool = False) -> Geofence | None:
        statement = select(Geofence).where(Geofence.id == geofence_id)
        if for_update:
            statement = statement.with_for_update()
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def delete(self, geofence: Geofence) -> None:
        await self._session.delete(geofence)

    async def list_page(
        self,
        *,
        is_active: bool | None,
        vehicle_id: UUID | None,
        shape: GeofenceShape | None,
        search: str | None = None,
        offset: int,
        limit: int,
    ) -> tuple[list[Geofence], int]:
        filters: list[ColumnElement[bool]] = []
        if is_active is not None:
            filters.append(Geofence.is_active == is_active)
        if vehicle_id is not None:
            filters.append(Geofence.vehicle_id == vehicle_id)
        if shape is not None:
            filters.append(Geofence.shape == shape)
        if search is not None:
            filters.append(Geofence.name.icontains(search, autoescape=True))
        total = await self._session.scalar(
            select(func.count()).select_from(Geofence).where(*filters)
        )
        rows = await self._session.execute(
            select(Geofence)
            .where(*filters)
            .order_by(Geofence.created_at.desc(), Geofence.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)

    async def list_active(self) -> list[Geofence]:
        """Every active geofence (the evaluator filters per vehicle in memory)."""
        rows = await self._session.execute(
            select(Geofence).where(Geofence.is_active.is_(True)).order_by(Geofence.id)
        )
        return list(rows.scalars())

    async def reset_states(self, geofence_id: UUID) -> int:
        """Forget every vehicle's state for a geofence (its area changed)."""
        result = await self._session.execute(
            delete(GeofenceVehicleState).where(GeofenceVehicleState.geofence_id == geofence_id)
        )
        return int(getattr(result, "rowcount", 0) or 0)

    async def list_states(
        self,
        geofence_id: UUID,
        *,
        zone_state: ZoneState | None,
        offset: int,
        limit: int,
    ) -> tuple[list[GeofenceVehicleState], int]:
        filters: list[ColumnElement[bool]] = [GeofenceVehicleState.geofence_id == geofence_id]
        if zone_state is not None:
            filters.append(GeofenceVehicleState.zone_state == zone_state)
        total = await self._session.scalar(
            select(func.count()).select_from(GeofenceVehicleState).where(*filters)
        )
        rows = await self._session.execute(
            select(GeofenceVehicleState)
            .where(*filters)
            .order_by(GeofenceVehicleState.vehicle_id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)
