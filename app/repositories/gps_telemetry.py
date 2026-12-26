"""PostgreSQL persistence for durable GPS telemetry.

The repository deliberately uses PostgreSQL's ``INSERT ... ON CONFLICT DO
NOTHING`` instead of catching a duplicate-key exception: a conflict leaves the
transaction usable, so the consumer can continue and still repair Redis.

Historical reads are PostgreSQL-only. They never touch the Redis live-location
projection, which only stores the latest observation per vehicle.
"""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import and_, func, or_, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.gps_telemetry import GpsTelemetry
from app.models.vehicle import Vehicle
from app.repositories.assignment import CarriedPeriod
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.event_time import configured_policy, valid_telemetry_clause


class GpsTelemetryRepository:
    """Idempotent inserts and history queries for ``gps_telemetry``.

    Every reader that decides "latest", feeds a projection or drives an alert
    ignores rows whose ``recorded_at`` is beyond ``received_at`` plus the
    configured skew (legacy rows written before event-time validation). History
    pages deliberately still show them until remediation quarantines them, so
    nothing disappears silently.
    """

    def __init__(
        self, session: AsyncSession, *, max_future_skew_seconds: int | None = None
    ) -> None:
        self._session = session
        skew = (
            configured_policy().max_future_skew_seconds
            if max_future_skew_seconds is None
            else max_future_skew_seconds
        )
        self._valid = valid_telemetry_clause(skew)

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
        carried: Sequence[CarriedPeriod] = (),
    ) -> tuple[list[GpsTelemetry], int]:
        """Return one page of history for ``shipment_id`` plus the total count.

        A device rarely knows what its vehicle carries. Positions that name no
        shipment belong to this one while a vehicle ``carried`` it.
        """
        on_the_way = [
            and_(
                GpsTelemetry.shipment_id.is_(None),
                GpsTelemetry.vehicle_id == period.vehicle_id,
                GpsTelemetry.recorded_at >= period.start,
                *([] if period.end is None else [GpsTelemetry.recorded_at < period.end]),
            )
            for period in carried
        ]
        return await self._history_page(
            or_(GpsTelemetry.shipment_id == shipment_id, *on_the_way),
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
        limit: int,
        received_since: datetime | None = None,
    ) -> list[GpsTelemetry]:
        """Return one replay batch in ``(recorded_at, event_id)`` order.

        ``received_since`` (inclusive) keeps only rows ingested at or after that
        instant; the projection rebuild uses it for its catch-up pass.

        The cursor is a strict tuple comparison on the same two columns used
        for ordering, so rows sharing a ``recorded_at`` are neither skipped nor
        repeated across batch boundaries. Vehicle and shipment replays are
        served by their history indexes; an unfiltered replay uses
        ``ix_gps_telemetry_recorded_at_event_id``.
        """
        if limit < 1:
            raise ValueError("limit must be at least 1")
        if (after_recorded_at is None) != (after_event_id is None):
            raise ValueError("after_recorded_at and after_event_id must be given together")

        filters: list[ColumnElement[bool]] = [self._valid]
        if vehicle_id is not None:
            filters.append(GpsTelemetry.vehicle_id == vehicle_id)
        if shipment_id is not None:
            filters.append(GpsTelemetry.shipment_id == shipment_id)
        if start is not None:
            filters.append(GpsTelemetry.recorded_at >= start)
        if end is not None:
            filters.append(GpsTelemetry.recorded_at <= end)
        if received_since is not None:
            filters.append(GpsTelemetry.received_at >= received_since)
        if after_recorded_at is not None and after_event_id is not None:
            filters.append(
                tuple_(GpsTelemetry.recorded_at, GpsTelemetry.event_id)
                > tuple_(after_recorded_at, after_event_id)
            )

        result = await self._session.execute(
            select(GpsTelemetry)
            .where(*filters)
            .order_by(GpsTelemetry.recorded_at.asc(), GpsTelemetry.event_id.asc())
            .limit(limit)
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

    async def count_vehicles_with_telemetry(self) -> int:
        """Number of vehicles that have at least one durable observation.

        This is the number of entries a complete live-location projection must
        contain, and is what a rebuild verifies against. It probes the
        ``(vehicle_id, recorded_at)`` index once per vehicle instead of
        scanning the telemetry table.
        """
        result = await self._session.execute(
            select(func.count())
            .select_from(Vehicle)
            .where(
                select(GpsTelemetry.event_id)
                .where(GpsTelemetry.vehicle_id == Vehicle.id, self._valid)
                .exists()
            )
        )
        return int(result.scalar_one())

    async def database_time(self) -> datetime:
        """The PostgreSQL wall clock, used as a rebuild watermark.

        ``received_at`` is assigned by PostgreSQL, so watermarks must come from
        the same clock rather than from a worker host.
        """
        result = await self._session.execute(select(func.clock_timestamp()))
        value: datetime = result.scalar_one()
        return value

    async def has_telemetry(self, vehicle_id: UUID) -> bool:
        """Whether ``vehicle_id`` has any durable observation."""
        result = await self._session.execute(
            select(GpsTelemetry.event_id)
            .where(GpsTelemetry.vehicle_id == vehicle_id, self._valid)
            .limit(1)
        )
        return result.first() is not None

    async def previous_positions(
        self, vehicle_id: UUID, shipment_id: UUID, *, before: datetime, limit: int
    ) -> list[tuple[float, float]]:
        """Positions reported strictly before ``before`` for one vehicle on one shipment.

        Newest first, at most ``limit``. Route deviation uses them to require
        several consecutive off-route observations.
        """
        rows = await self._session.execute(
            select(GpsTelemetry.latitude, GpsTelemetry.longitude)
            .where(
                GpsTelemetry.vehicle_id == vehicle_id,
                GpsTelemetry.shipment_id == shipment_id,
                GpsTelemetry.recorded_at < before,
                self._valid,
            )
            .order_by(GpsTelemetry.recorded_at.desc())
            .limit(limit)
        )
        return [(float(latitude), float(longitude)) for latitude, longitude in rows.all()]

    async def has_newer(self, vehicle_id: UUID, *, after: datetime) -> bool:
        """Whether the vehicle has a durable observation recorded after ``after``."""
        result = await self._session.execute(
            select(GpsTelemetry.event_id)
            .where(
                GpsTelemetry.vehicle_id == vehicle_id,
                GpsTelemetry.recorded_at > after,
                self._valid,
            )
            .limit(1)
        )
        return result.first() is not None

    async def last_received_at(self, vehicle_id: UUID, *, since: datetime) -> datetime | None:
        """When the vehicle's last observation arrived, ignoring those before ``since``."""
        value: datetime | None = await self._session.scalar(
            select(func.max(GpsTelemetry.received_at)).where(
                GpsTelemetry.vehicle_id == vehicle_id, GpsTelemetry.received_at >= since
            )
        )
        return value

    async def newest_valid(
        self, vehicle_id: UUID, *, received_since: datetime | None = None
    ) -> GpsTelemetry | None:
        """The vehicle's newest row that obeys the event-time rule, if any."""
        filters: list[ColumnElement[bool]] = [GpsTelemetry.vehicle_id == vehicle_id, self._valid]
        if received_since is not None:
            filters.append(GpsTelemetry.received_at >= received_since)
        result = await self._session.execute(
            select(GpsTelemetry)
            .where(*filters)
            .order_by(GpsTelemetry.recorded_at.desc(), GpsTelemetry.event_id.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()
