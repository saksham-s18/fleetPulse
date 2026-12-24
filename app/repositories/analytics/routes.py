"""Planned routes: use, punctuality, deviations and stops in a window."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, fields, replace
from datetime import datetime
from typing import Any

from sqlalchemy import (
    ColumnElement,
    Float,
    Numeric,
    Select,
    Subquery,
    and_,
    case,
    cast,
    func,
    select,
    true,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.expression import SQLColumnExpression
from sqlalchemy.sql.sqltypes import String

from app.models.enums import ShipmentStatus
from app.models.intelligence import IntelligenceEvent, VehicleStop, VehicleTrip
from app.models.route import Route, RouteRevision, ShipmentRouteAssignment
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.repositories.analytics.common import (
    LATE,
    LATENESS,
    ON_TIME,
    STOP_ON_THE_WAY,
    TRIP_COMPLETED,
    TRIP_SECONDS,
    Window,
    bucket_of,
    driver_conditions,
    last_route,
    number,
    shipment_conditions,
    vehicle_conditions,
)
from app.schemas.analytics import HotspotKind
from app.services.intelligence.events import EventType

#: Two decimals of a degree: about 1.1 km from north to south.
HOTSPOT_DECIMALS = 2
HOTSPOT_MINIMUM = 3


@dataclass(frozen=True, slots=True)
class RouteRow:
    planned: float = 0
    deliveries: float = 0
    on_time: float = 0
    late: float = 0
    late_seconds: float = 0
    planned_seconds: float = 0
    deviations: float = 0
    deviated: float = 0
    deviation_sum: float = 0
    deviation_max: float = 0
    trips: float = 0
    trip_seconds: float = 0
    stops: float = 0
    prolonged: float = 0


def _routes(window: Window) -> list[ColumnElement[bool]]:
    conditions: list[ColumnElement[bool]] = [Route.organization_id == window.organization_id]
    if window.filters.route_id is not None:
        conditions.append(Route.id == window.filters.route_id)
    return conditions


def _shipments(window: Window) -> list[ColumnElement[bool]]:
    """The vehicle and driver filters; the route is the caller's own to match."""
    return shipment_conditions(replace(window, filters=replace(window.filters, route_id=None)))


def _deviations(window: Window) -> Select[Any]:
    """Deviations from a planned route of this organization, with their revision."""
    return (
        select()
        .select_from(IntelligenceEvent)
        .join(
            RouteRevision,
            cast(RouteRevision.id, String) == IntelligenceEvent.payload["route_revision_id"].astext,
        )
        .join(Route, Route.id == RouteRevision.route_id)
        .join(Shipment, Shipment.id == IntelligenceEvent.shipment_id)
        .where(
            *_shipments(window),
            IntelligenceEvent.event_type == EventType.ROUTE_DEVIATION.value,
            window.covers(IntelligenceEvent.occurred_at),
            *_routes(window),
        )
    )


def _parts(window: Window) -> list[Subquery]:
    """One row per route each; joined to ``routes`` by the caller."""
    planned = (
        select(
            RouteRevision.route_id,
            func.count(ShipmentRouteAssignment.shipment_id.distinct()).label("planned"),
        )
        .select_from(ShipmentRouteAssignment)
        .join(RouteRevision, RouteRevision.id == ShipmentRouteAssignment.route_revision_id)
        .join(Route, Route.id == RouteRevision.route_id)
        .join(Shipment, Shipment.id == ShipmentRouteAssignment.shipment_id)
        .where(
            *_routes(window),
            *_shipments(window),
            window.covers(ShipmentRouteAssignment.assigned_at),
        )
        .group_by(RouteRevision.route_id)
        .subquery("planned")
    )
    route = last_route()
    delivered = (
        select(
            Shipment.id,
            route.c.route_id,
            route.c.duration_s,
            case((ON_TIME, 1), else_=0).label("on_time"),
            case((LATE, 1), else_=0).label("late"),
            LATENESS.label("lateness"),
        )
        .select_from(Shipment)
        .join(route, true())
        .where(
            *_shipments(window),
            Shipment.status == ShipmentStatus.DELIVERED,
            window.covers(Shipment.delivered_at),
        )
        .cte("delivered_on_route")
    )
    deliveries = (
        select(
            delivered.c.route_id,
            func.count().label("deliveries"),
            func.sum(delivered.c.on_time).label("on_time"),
            func.sum(delivered.c.late).label("late"),
            func.sum(delivered.c.lateness).filter(delivered.c.late == 1).label("late_seconds"),
            func.sum(delivered.c.duration_s).label("planned_seconds"),
        )
        .group_by(delivered.c.route_id)
        .subquery("deliveries")
    )
    trips = (
        select(
            delivered.c.route_id,
            func.count().label("trips"),
            func.sum(TRIP_SECONDS).label("trip_seconds"),
        )
        .select_from(delivered)
        .join(VehicleTrip, and_(VehicleTrip.shipment_id == delivered.c.id, TRIP_COMPLETED))
        .group_by(delivered.c.route_id)
        .subquery("trips")
    )
    stops = (
        select(
            delivered.c.route_id,
            func.count().label("stops"),
            func.count().filter(VehicleStop.prolonged).label("prolonged"),
        )
        .select_from(delivered)
        .join(VehicleTrip, and_(VehicleTrip.shipment_id == delivered.c.id, TRIP_COMPLETED))
        .join(VehicleStop, and_(VehicleStop.trip_id == VehicleTrip.id, STOP_ON_THE_WAY))
        .group_by(delivered.c.route_id)
        .subquery("stops")
    )
    meters = cast(IntelligenceEvent.payload["deviation_meters"].astext, Float)
    deviations = (
        _deviations(window)
        .add_columns(
            Route.id.label("route_id"),
            func.count().label("deviations"),
            func.count(IntelligenceEvent.shipment_id.distinct()).label("deviated"),
            func.sum(meters).label("deviation_sum"),
            func.max(meters).label("deviation_max"),
        )
        .group_by(Route.id)
        .subquery("deviations")
    )
    return [planned, deliveries, trips, stops, deviations]


class RouteAnalyticsRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def performance(
        self,
        window: Window,
        *,
        sort: str,
        descending: bool,
        limit: int,
        offset: int = 0,
        minimum: int = 1,
    ) -> tuple[list[tuple[Any, RouteRow]], int]:
        parts = _parts(window)
        found = {
            column.name: column for part in parts for column in part.c if column.name != "route_id"
        }
        names = [item.name for item in fields(RouteRow)]

        def value(name: str) -> ColumnElement[Any]:
            return func.coalesce(found[name], 0)

        measured = value("on_time") + value("late")
        columns: dict[str, SQLColumnExpression[Any]] = {
            "name": Route.name,
            "deliveries": value("deliveries"),
            "on_time_rate": case(
                (measured >= minimum, value("on_time") * 1.0 / func.nullif(measured, 0))
            ),
            "deviations": value("deviations"),
            "average_minutes_late": found["late_seconds"] / func.nullif(found["late"], 0),
        }
        key = columns[sort]
        statement = select(
            Route.id, Route.name, Route.is_active, *(value(name) for name in names)
        ).select_from(Route)
        for part in parts:
            statement = statement.outerjoin(part, part.c.route_id == Route.id)
        rows = await self._session.execute(
            statement.where(*_routes(window))
            .order_by((key.desc() if descending else key.asc()).nulls_last(), Route.name, Route.id)
            .limit(limit)
            .offset(offset)
        )
        result = [(row, RouteRow(*(float(item) for item in row[3:]))) for row in rows]
        if offset == 0 and len(result) < limit:
            return result, len(result)
        total = await self._session.scalar(
            select(func.count()).select_from(Route).where(*_routes(window))
        )
        return result, int(total or 0)

    async def totals(self, window: Window) -> RouteRow:
        parts = _parts(window)
        found = {
            column.name: column for part in parts for column in part.c if column.name != "route_id"
        }
        statement = select(
            *(
                func.max(found[item.name])
                if item.name == "deviation_max"
                else func.sum(found[item.name])
                for item in fields(RouteRow)
            )
        ).select_from(Route)
        for part in parts:
            statement = statement.outerjoin(part, part.c.route_id == Route.id)
        row = (await self._session.execute(statement.where(*_routes(window)))).one()
        return RouteRow(*(number(item) for item in row))

    async def hotspots(self, window: Window, *, limit: int) -> list[tuple[HotspotKind, Any]]:
        """Areas with repeated long stops on the way, or repeated deviations."""

        def area(value: Any) -> ColumnElement[Any]:
            return func.round(cast(value, Numeric), HOTSPOT_DECIMALS)

        def ranked(statement: Select[Any], latitude: Any, longitude: Any, vehicle: Any) -> Any:
            count = func.count()
            cell = (area(latitude), area(longitude))
            return (
                statement.add_columns(*cell, count, func.count(vehicle.distinct()))
                .group_by(*cell)
                .having(count >= HOTSPOT_MINIMUM)
                .order_by(count.desc(), *cell)
                .limit(limit)
            )

        stops = (
            select()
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
        )
        place = IntelligenceEvent.payload["position"]
        found = []
        if window.filters.route_id is None:  # a stop does not know its route
            rows = await self._session.execute(
                ranked(stops, VehicleStop.latitude, VehicleStop.longitude, VehicleStop.vehicle_id)
            )
            found += [(HotspotKind.PROLONGED_STOP, row) for row in rows]
        rows = await self._session.execute(
            ranked(
                _deviations(window),
                place["latitude"].astext,
                place["longitude"].astext,
                IntelligenceEvent.vehicle_id,
            )
        )
        found += [(HotspotKind.ROUTE_DEVIATION, row) for row in rows]
        return sorted(found, key=lambda item: -item[1][2])[:limit]

    async def deviations_by_bucket(
        self, window: Window, starts: Sequence[datetime]
    ) -> dict[int, int]:
        """All deviations of the window's shipments, with or without a stored plan."""
        bucket = bucket_of(IntelligenceEvent.occurred_at, starts).label("bucket")
        rows = await self._session.execute(
            select(bucket, func.count())
            .select_from(IntelligenceEvent)
            .join(Shipment, Shipment.id == IntelligenceEvent.shipment_id)
            .where(
                IntelligenceEvent.event_type == EventType.ROUTE_DEVIATION.value,
                window.covers(IntelligenceEvent.occurred_at),
                *shipment_conditions(window),
            )
            .group_by(bucket)
        )
        return {int(index): int(count) for index, count in rows}
