"""PostgreSQL persistence for durable GPS telemetry.

The repository deliberately uses PostgreSQL's ``INSERT ... ON CONFLICT DO
NOTHING`` instead of catching a duplicate-key exception: a conflict leaves the
transaction usable, so the consumer can continue and still repair Redis.

Historical reads are PostgreSQL-only. They never touch the Redis live-location
projection, which only stores the latest observation per vehicle.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.gps_telemetry import GpsTelemetry
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome


class GpsTelemetryRepository:
    """Idempotent inserts and history queries for ``gps_telemetry``."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_if_absent(self, event: GpsEvent) -> GpsTelemetryOutcome:
        """Insert ``event`` unless its ``event_id`` already exists.

        The contract field ``speed_kmph`` is mapped explicitly onto the
        database column ``speed_kmh``. ``received_at`` is intentionally omitted
        so PostgreSQL's server-side default records the ingestion time.
        """
        statement = (
            insert(GpsTelemetry)
            .values(
                event_id=event.event_id,
                vehicle_id=event.vehicle_id,
                shipment_id=event.shipment_id,
                latitude=event.latitude,
                longitude=event.longitude,
                speed_kmh=event.speed_kmph,
                heading=event.heading,
                recorded_at=event.recorded_at,
                schema_version=event.schema_version,
            )
            .on_conflict_do_nothing(index_elements=[GpsTelemetry.event_id])
            .returning(GpsTelemetry.event_id)
        )
        result = await self._session.execute(statement)
        if result.scalar_one_or_none() is None:
            return GpsTelemetryOutcome.DUPLICATE
        return GpsTelemetryOutcome.INSERTED

    async def list_for_vehicle(
        self,
        vehicle_id: UUID,
        *,
        start: datetime | None,
        end: datetime | None,
        descending: bool,
        offset: int,
        limit: int,
    ) -> tuple[list[GpsTelemetry], int]:
        """Return one page of history for ``vehicle_id`` plus the total count."""
        return await self._history_page(
            GpsTelemetry.vehicle_id == vehicle_id,
            start=start,
            end=end,
            descending=descending,
            offset=offset,
            limit=limit,
        )

    async def list_for_shipment(
        self,
        shipment_id: UUID,
        *,
        start: datetime | None,
        end: datetime | None,
        descending: bool,
        offset: int,
        limit: int,
    ) -> tuple[list[GpsTelemetry], int]:
        """Return one page of history for ``shipment_id`` plus the total count."""
        return await self._history_page(
            GpsTelemetry.shipment_id == shipment_id,
            start=start,
            end=end,
            descending=descending,
            offset=offset,
            limit=limit,
        )

    async def list_replay_batch(
        self,
        *,
        vehicle_id: UUID | None,
        shipment_id: UUID | None,
        start: datetime | None,
        end: datetime | None,
        after_recorded_at: datetime | None,
        after_event_id: UUID | None,
        order_by_recorded_at: bool,
        limit: int,
    ) -> list[GpsTelemetry]:
        """Return one replay batch using a strict keyset cursor.

        Filtered replays order by ``(recorded_at, event_id)`` so the existing
        vehicle and shipment history indexes can serve the traversal. An
        unfiltered replay has no matching time index, so it walks the primary
        key instead and never forces PostgreSQL to sort the whole table.
        """
        if limit < 1:
            raise ValueError("limit must be at least 1")

        filters: list[ColumnElement[bool]] = []
        if vehicle_id is not None:
            filters.append(GpsTelemetry.vehicle_id == vehicle_id)
        if shipment_id is not None:
            filters.append(GpsTelemetry.shipment_id == shipment_id)
        if start is not None:
            filters.append(GpsTelemetry.recorded_at >= start)
        if end is not None:
            filters.append(GpsTelemetry.recorded_at <= end)

        if order_by_recorded_at:
            if after_recorded_at is not None and after_event_id is not None:
                filters.append(
                    tuple_(GpsTelemetry.recorded_at, GpsTelemetry.event_id)
                    > tuple_(after_recorded_at, after_event_id)
                )
            ordering = (GpsTelemetry.recorded_at.asc(), GpsTelemetry.event_id.asc())
        else:
            if after_event_id is not None:
                filters.append(GpsTelemetry.event_id > after_event_id)
            ordering = (GpsTelemetry.event_id.asc,)  # type: ignore[assignment]

        result = await self._session.execute(
            select(GpsTelemetry).where(*filters).order_by(*ordering).limit(limit)
        )
        return list(result.scalars().all())

    async def _history_page(
        self,
        entity_filter: ColumnElement[bool],
        *,
        start: datetime | None,
        end: datetime | None,
        descending: bool,
        offset: int,
        limit: int,
    ) -> tuple[list[GpsTelemetry], int]:
        """Run the count and page queries with identical filters.

        Both bounds are inclusive. ``recorded_at`` is the primary ordering key
        and ``event_id`` breaks ties so pagination stays stable when several
        observations share a timestamp.
        """
        filters: list[ColumnElement[bool]] = [entity_filter]
        if start is not None:
            filters.append(GpsTelemetry.recorded_at >= start)
        if end is not None:
            filters.append(GpsTelemetry.recorded_at <= end)

        total_result = await self._session.execute(
            select(func.count()).select_from(GpsTelemetry).where(*filters)
        )
        total = int(total_result.scalar_one())

        if descending:
            ordering = (GpsTelemetry.recorded_at.desc(), GpsTelemetry.event_id.desc())
        else:
            ordering = (GpsTelemetry.recorded_at.asc(), GpsTelemetry.event_id.asc())

        page_result = await self._session.execute(
            select(GpsTelemetry).where(*filters).order_by(*ordering).offset(offset).limit(limit)
        )
        return list(page_result.scalars().all()), total
