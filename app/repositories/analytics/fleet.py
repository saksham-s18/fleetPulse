"""Vehicles: what they are doing now, and how they were used in a window."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Integer,
    Subquery,
    and_,
    case,
    cast,
    exists,
    func,
    literal,
    select,
    true,
    union_all,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.expression import SQLColumnExpression
from sqlalchemy.sql.sqltypes import String

from app.models.enums import MaintenanceStatus, MovementState, VehicleStatus
from app.models.fleet import MaintenanceRecord
from app.models.gps_telemetry import GpsTelemetry
from app.models.intelligence import VehicleMovement, VehicleStop, VehicleTrip
from app.models.status_change import StatusChange
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment
from app.repositories.analytics.common import (
    STOP_OBSERVED,
    STOP_ON_THE_WAY,
    STOP_SECONDS,
    TRIP_COMPLETED,
    TRIP_SECONDS,
    Window,
    bucket_of,
    driver_conditions,
    number,
    seconds,
    trip_conditions,
    vehicle_conditions,
)
from app.schemas.analytics import VehicleState
from app.services.event_time import configured_policy, valid_telemetry_clause

_IN_SERVICE = VehicleStatus.ACTIVE.value


@dataclass(frozen=True, slots=True)
class ActivityRow:
    in_service: int
    in_service_seconds: float
    used: int
    trips: int
    unfinished: int
    distance_m: float
    trip_seconds: float
    stopped_seconds: float
    stops_not_observed: int
    prolonged_stops: int
    maintenance_completed: int


def service_spans(window: Window) -> Subquery:
    """When each vehicle was in service within the window, one row per span.

    In service means not deactivated; maintenance counts, because a vehicle in
    the workshop is capacity that was not used. The status at any time follows
    from the recorded changes. Before the first one it is what that change says
    it was, or active when that is not known.
    """
    until = min(window.end, window.now)
    owned = vehicle_conditions(window)
    numbered = (
        select(
            StatusChange.vehicle_id,
            StatusChange.from_status,
            func.row_number()
            .over(
                partition_by=StatusChange.vehicle_id,
                order_by=(StatusChange.changed_at, StatusChange.id),
            )
            .label("number"),
        )
        .where(
            StatusChange.organization_id == window.organization_id,
            StatusChange.vehicle_id.is_not(None),
        )
        .subquery("numbered")
    )
    first = select(numbered).where(numbered.c.number == 1).subquery("first_change")
    initial = (
        select(
            Vehicle.id.label("vehicle_id"),
            Vehicle.created_at.label("since"),
            literal(0, Integer).label("position"),
            case(
                (first.c.vehicle_id.is_(None), cast(Vehicle.status, String)),
                else_=func.coalesce(first.c.from_status, _IN_SERVICE),
            ).label("status"),
        )
        .outerjoin(first, first.c.vehicle_id == Vehicle.id)
        .where(*owned)
    )
    later = (
        select(
            StatusChange.vehicle_id,
            StatusChange.changed_at,
            literal(1, Integer),
            StatusChange.to_status,
        )
        .join(Vehicle, Vehicle.id == StatusChange.vehicle_id)
        .where(StatusChange.organization_id == window.organization_id, *owned)
    )
    known = union_all(initial, later).subquery("known")
    spans = select(
        known.c.vehicle_id,
        known.c.status,
        known.c.since,
        func.lead(known.c.since)
        .over(partition_by=known.c.vehicle_id, order_by=(known.c.since, known.c.position))
        .label("until"),
    ).subquery("spans")
    begins = func.greatest(spans.c.since, window.start)
    ends = func.least(func.coalesce(spans.c.until, until), until)
    return (
        select(spans.c.vehicle_id, begins.label("begins"), ends.label("ends"))
        .where(spans.c.status != VehicleStatus.INACTIVE.value, begins < ends)
        .subquery("in_service")
    )


class FleetAnalyticsRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    # -- now ------------------------------------------------------------

    def _states(self, window: Window, stale_after: timedelta) -> Subquery:
        """Exactly one state per vehicle, most certain reason first."""
        newest = (
            select(GpsTelemetry.recorded_at)
            .where(
                GpsTelemetry.vehicle_id == Vehicle.id,
                valid_telemetry_clause(configured_policy().max_future_skew_seconds),
            )
            .order_by(GpsTelemetry.recorded_at.desc())
            .limit(1)
            .correlate(Vehicle)
            .lateral("newest")
        )
        on_delivery = exists().where(
            VehicleAssignment.vehicle_id == Vehicle.id,
            VehicleAssignment.organization_id == window.organization_id,
            VehicleAssignment.ended_at.is_(None),
        )
        fresh_since = window.now - stale_after
        evaluated = VehicleMovement.last_recorded_at >= fresh_since
        state = case(
            (Vehicle.status == VehicleStatus.INACTIVE, VehicleState.OUT_OF_SERVICE.value),
            (Vehicle.status == VehicleStatus.MAINTENANCE, VehicleState.MAINTENANCE.value),
            (newest.c.recorded_at.is_(None), VehicleState.NEVER_REPORTED.value),
            (newest.c.recorded_at < fresh_since, VehicleState.GPS_STALE.value),
            (
                and_(evaluated, VehicleMovement.state == MovementState.MOVING),
                VehicleState.MOVING.value,
            ),
            (
                and_(evaluated, VehicleMovement.state == MovementState.STOPPED, on_delivery),
                VehicleState.STOPPED_ON_DELIVERY.value,
            ),
            (
                and_(evaluated, VehicleMovement.state == MovementState.STOPPED),
                VehicleState.IDLE.value,
            ),
            else_=VehicleState.MOVEMENT_UNKNOWN.value,
        )
        return (
            select(Vehicle.id, state.label("state"), newest.c.recorded_at)
            .outerjoin(newest, true())
            .outerjoin(VehicleMovement, VehicleMovement.vehicle_id == Vehicle.id)
            .where(*vehicle_conditions(window))
            .subquery("states")
        )

    async def states(self, window: Window, stale_after: timedelta) -> dict[VehicleState, int]:
        states = self._states(window, stale_after)
        rows: Any = await self._session.execute(
            select(states.c.state, func.count()).group_by(states.c.state)
        )
        found = {VehicleState(state): int(count) for state, count in rows}
        return {state: found.get(state, 0) for state in VehicleState}

    async def state_of_one(
        self, window: Window, stale_after: timedelta
    ) -> tuple[VehicleState, datetime | None]:
        states = self._states(window, stale_after)
        row = (await self._session.execute(select(states.c.state, states.c.recorded_at))).one()
        return VehicleState(row[0]), row[1]

    async def maintenance_outlook(self, window: Window, due_within: timedelta) -> tuple[int, int]:
        """``(due soon, overdue)`` scheduled work."""
        planned = MaintenanceRecord.scheduled_for
        row = (
            await self._session.execute(
                select(
                    func.count().filter(planned >= window.now),
                    func.count().filter(planned < window.now),
                )
                .select_from(MaintenanceRecord)
                .join(Vehicle, Vehicle.id == MaintenanceRecord.vehicle_id)
                .where(
                    MaintenanceRecord.organization_id == window.organization_id,
                    MaintenanceRecord.status == MaintenanceStatus.SCHEDULED,
                    planned < window.now + due_within,
                    *vehicle_conditions(window),
                )
            )
        ).one()
        return int(row[0]), int(row[1])

    # -- a window ------------------------------------------------------------

    async def activity(self, window: Window) -> ActivityRow:
        spans = service_spans(window)
        service = (
            await self._session.execute(
                select(
                    func.count(spans.c.vehicle_id.distinct()),
                    func.sum(seconds(spans.c.ends - spans.c.begins)),
                )
            )
        ).one()
        trips = (
            await self._session.execute(
                select(
                    func.count(VehicleTrip.vehicle_id.distinct()),
                    func.count().filter(TRIP_COMPLETED),
                    func.count().filter(~TRIP_COMPLETED),
                    func.sum(VehicleTrip.distance_m).filter(TRIP_COMPLETED),
                    func.sum(TRIP_SECONDS).filter(TRIP_COMPLETED),
                )
                .select_from(VehicleTrip)
                .join(Vehicle, Vehicle.id == VehicleTrip.vehicle_id)
                .where(*trip_conditions(window))
            )
        ).one()
        stops = (
            await self._session.execute(
                select(
                    func.sum(STOP_SECONDS).filter(STOP_OBSERVED),
                    func.count().filter(VehicleStop.gap_inferred),
                )
                .select_from(VehicleTrip)
                .join(Vehicle, Vehicle.id == VehicleTrip.vehicle_id)
                .join(VehicleStop, VehicleStop.trip_id == VehicleTrip.id)
                .where(*trip_conditions(window), TRIP_COMPLETED, STOP_ON_THE_WAY)
            )
        ).one()
        prolonged = sum((await self.prolonged_stops(window, [window.start])).values())
        maintained = await self._session.scalar(
            select(func.count())
            .select_from(MaintenanceRecord)
            .join(Vehicle, Vehicle.id == MaintenanceRecord.vehicle_id)
            .where(
                MaintenanceRecord.organization_id == window.organization_id,
                MaintenanceRecord.status == MaintenanceStatus.COMPLETED,
                window.covers(MaintenanceRecord.finished_at),
                *vehicle_conditions(window),
            )
        )
        return ActivityRow(
            in_service=int(service[0]),
            in_service_seconds=number(service[1]),
            used=int(trips[0]),
            trips=int(trips[1]),
            unfinished=int(trips[2]),
            distance_m=number(trips[3]),
            trip_seconds=number(trips[4]),
            stopped_seconds=number(stops[0]),
            stops_not_observed=int(stops[1]),
            prolonged_stops=prolonged,
            maintenance_completed=int(maintained or 0),
        )

    async def performance(
        self,
        window: Window,
        day_starts: Sequence[datetime],
        *,
        sort: str,
        descending: bool,
        limit: int,
        offset: int = 0,
        utilization_below: float | None = None,
    ) -> tuple[list[Any], int]:
        """One row per vehicle that was in service or used, and how many there are."""
        spans = service_spans(window)
        service = (
            select(
                spans.c.vehicle_id,
                func.sum(seconds(spans.c.ends - spans.c.begins)).label("seconds"),
            )
            .group_by(spans.c.vehicle_id)
            .subquery("service")
        )
        driven = (
            select(
                VehicleTrip.vehicle_id,
                func.count().filter(TRIP_COMPLETED).label("trips"),
                func.count(bucket_of(VehicleTrip.started_at, day_starts).distinct()).label("days"),
                func.sum(VehicleTrip.distance_m).filter(TRIP_COMPLETED).label("distance_m"),
                func.sum(TRIP_SECONDS).filter(TRIP_COMPLETED).label("seconds"),
            )
            .join(Vehicle, Vehicle.id == VehicleTrip.vehicle_id)
            .where(*trip_conditions(window))
            .group_by(VehicleTrip.vehicle_id)
            .subquery("driven")
        )
        stopped = (
            select(VehicleTrip.vehicle_id, func.sum(STOP_SECONDS).label("seconds"))
            .join(Vehicle, Vehicle.id == VehicleTrip.vehicle_id)
            .join(VehicleStop, VehicleStop.trip_id == VehicleTrip.id)
            .where(*trip_conditions(window), TRIP_COMPLETED, STOP_ON_THE_WAY, STOP_OBSERVED)
            .group_by(VehicleTrip.vehicle_id)
            .subquery("stopped")
        )
        available = func.coalesce(service.c.seconds, 0)
        busy = func.coalesce(driven.c.seconds, 0)
        utilization = busy / func.nullif(available, 0)
        columns: dict[str, SQLColumnExpression[Any]] = {
            "registration": Vehicle.registration_number,
            "distance": func.coalesce(driven.c.distance_m, 0),
            "trips": func.coalesce(driven.c.trips, 0),
            "operating_hours": busy,
            "utilization": utilization,
        }
        statement = (
            select(
                Vehicle.id,
                Vehicle.registration_number,
                Vehicle.vehicle_type,
                Vehicle.status,
                available.label("available"),
                func.coalesce(driven.c.trips, 0).label("trips"),
                func.coalesce(driven.c.days, 0).label("days"),
                func.coalesce(driven.c.distance_m, 0).label("distance_m"),
                busy.label("busy"),
                func.coalesce(stopped.c.seconds, 0).label("stopped"),
            )
            .outerjoin(service, service.c.vehicle_id == Vehicle.id)
            .outerjoin(driven, driven.c.vehicle_id == Vehicle.id)
            .outerjoin(stopped, stopped.c.vehicle_id == Vehicle.id)
            .where(
                *vehicle_conditions(window),
                service.c.vehicle_id.is_not(None) | driven.c.vehicle_id.is_not(None),
            )
        )
        if utilization_below is not None:
            statement = statement.where(utilization < utilization_below)
        key = columns[sort]
        ordered = statement.order_by(
            (key.desc() if descending else key.asc()).nulls_last(),
            Vehicle.registration_number,
            Vehicle.id,
        )
        rows = list(await self._session.execute(ordered.limit(limit).offset(offset)))
        if offset == 0 and len(rows) < limit:
            return rows, len(rows)
        total = await self._session.scalar(
            select(func.count()).select_from(statement.order_by(None).subquery())
        )
        return rows, int(total or 0)

    # -- trends ------------------------------------------------------------

    async def service_changes(
        self, window: Window, starts: Sequence[datetime]
    ) -> list[tuple[int, int]]:
        """``(bucket, change)`` of the number of vehicles in service at some time in it.

        The running sum is the number per bucket. A vehicle that leaves and
        returns within one bucket is counted once.
        """
        spans = service_spans(window)
        first = bucket_of(spans.c.begins, starts)
        last = bucket_of(spans.c.ends - timedelta(microseconds=1), starts)
        previous = func.lag(last).over(partition_by=spans.c.vehicle_id, order_by=spans.c.begins)
        visits = select(
            func.greatest(first, func.coalesce(previous, 0) + 1).label("first"),
            last.label("last"),
        ).subquery("visits")
        real = visits.c.first <= visits.c.last
        steps = union_all(
            select(visits.c.first.label("bucket"), literal(1, Integer).label("step")).where(real),
            select(visits.c.last + 1, literal(-1, Integer)).where(real),
        ).subquery("steps")
        rows: Any = await self._session.execute(
            select(steps.c.bucket, func.sum(steps.c.step)).group_by(steps.c.bucket)
        )
        return [(int(bucket), int(step)) for bucket, step in rows]

    async def trips_by_bucket(
        self, window: Window, starts: Sequence[datetime]
    ) -> dict[int, tuple[int, int, float, float]]:
        """``bucket: (vehicles used, trips, metres, seconds)``."""
        bucket = bucket_of(VehicleTrip.started_at, starts).label("bucket")
        rows = await self._session.execute(
            select(
                bucket,
                func.count(VehicleTrip.vehicle_id.distinct()),
                func.count().filter(TRIP_COMPLETED),
                func.sum(VehicleTrip.distance_m).filter(TRIP_COMPLETED),
                func.sum(TRIP_SECONDS).filter(TRIP_COMPLETED),
            )
            .select_from(VehicleTrip)
            .join(Vehicle, Vehicle.id == VehicleTrip.vehicle_id)
            .where(*trip_conditions(window))
            .group_by(bucket)
        )
        return {
            int(index): (int(used), int(trips), number(metres), number(busy))
            for index, used, trips, metres, busy in rows
        }

    async def prolonged_stops(self, window: Window, starts: Sequence[datetime]) -> dict[int, int]:
        """Long stops on the way, by the bucket in which they began."""
        bucket = bucket_of(VehicleStop.started_at, starts).label("bucket")
        rows = await self._session.execute(
            select(bucket, func.count())
            .select_from(VehicleStop)
            .join(Vehicle, Vehicle.id == VehicleStop.vehicle_id)
            .outerjoin(VehicleTrip, VehicleTrip.id == VehicleStop.trip_id)
            .where(
                *vehicle_conditions(window),
                *driver_conditions(window),
                window.covers(VehicleStop.started_at),
                VehicleStop.prolonged,
                STOP_ON_THE_WAY,
            )
            .group_by(bucket)
        )
        return {int(index): int(count) for index, count in rows}

    async def vehicle(self, organization_id: UUID, vehicle_id: UUID) -> Vehicle | None:
        found: Vehicle | None = await self._session.scalar(
            select(Vehicle).where(
                Vehicle.id == vehicle_id, Vehicle.organization_id == organization_id
            )
        )
        return found
