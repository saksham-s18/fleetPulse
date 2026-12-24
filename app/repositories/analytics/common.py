"""What analytics queries share: the window they look at and small expressions."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import (
    ColumnElement,
    DateTime,
    FromClause,
    and_,
    exists,
    func,
    literal,
    or_,
    select,
)
from sqlalchemy.dialects.postgresql import ARRAY

from app.models.enums import TripStatus, VehicleStatus
from app.models.intelligence import VehicleStop, VehicleTrip
from app.models.route import RouteRevision, ShipmentRouteAssignment
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment


@dataclass(frozen=True, slots=True)
class Filters:
    vehicle_id: UUID | None = None
    vehicle_type: str | None = None
    vehicle_status: VehicleStatus | None = None
    driver_id: UUID | None = None
    route_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class Window:
    """Whose data, and from when to when (``end`` excluded)."""

    organization_id: UUID
    start: datetime
    end: datetime
    now: datetime
    filters: Filters = field(default_factory=Filters)

    def covers(self, column: Any) -> ColumnElement[bool]:
        return and_(column >= self.start, column < self.end)


@dataclass(frozen=True, slots=True)
class Statistics:
    sample: int
    mean: float | None
    median: float | None
    p90: float | None


def bucket_of(column: Any, starts: Sequence[datetime]) -> ColumnElement[int]:
    """1-based index of the bucket an instant falls into; ``starts`` ascend."""
    boundaries = literal(list(starts), ARRAY(DateTime(timezone=True)))
    index: ColumnElement[int] = func.width_bucket(column, boundaries)
    return index


def seconds(interval: Any) -> ColumnElement[Any]:
    return func.extract("epoch", interval)


def statistics(value: Any) -> list[ColumnElement[Any]]:
    """Sample size, mean, median and p90; NULLs are not measured."""
    return [
        func.count(value),
        func.avg(value),
        func.percentile_cont(0.5).within_group(value),
        func.percentile_cont(0.9).within_group(value),
    ]


def as_statistics(values: Sequence[Any]) -> Statistics:
    sample, mean, median, p90 = values
    return Statistics(int(sample or 0), _float(mean), _float(median), _float(p90))


def _float(value: Any) -> float | None:
    return None if value is None else float(value)


def number(value: Any) -> float:
    return float(value or 0)


# -- vehicles and trips ------------------------------------------------------------


def vehicle_conditions(window: Window) -> list[ColumnElement[bool]]:
    filters = window.filters
    conditions: list[ColumnElement[bool]] = [Vehicle.organization_id == window.organization_id]
    if filters.vehicle_id is not None:
        conditions.append(Vehicle.id == filters.vehicle_id)
    if filters.vehicle_type is not None:
        conditions.append(Vehicle.vehicle_type == filters.vehicle_type)
    if filters.vehicle_status is not None:
        conditions.append(Vehicle.status == filters.vehicle_status)
    if filters.driver_id is not None:
        # The vehicles this driver had for a delivery at some time in the window.
        conditions.append(
            exists().where(
                VehicleAssignment.vehicle_id == Vehicle.id,
                VehicleAssignment.organization_id == window.organization_id,
                VehicleAssignment.driver_id == filters.driver_id,
                VehicleAssignment.assigned_at < window.end,
                or_(
                    VehicleAssignment.ended_at.is_(None),
                    VehicleAssignment.ended_at > window.start,
                ),
            )
        )
    return conditions


def trip_conditions(window: Window) -> list[ColumnElement[bool]]:
    """Trips of the window. A trip belongs, whole, to the day on which it started."""
    return [
        *vehicle_conditions(window),
        window.covers(VehicleTrip.started_at),
        *driver_conditions(window),
    ]


def driver_conditions(window: Window) -> list[ColumnElement[bool]]:
    """Restricts trips to the ones the filtered driver drove, if there is one."""
    if window.filters.driver_id is None:
        return []
    return [
        exists().where(
            VehicleAssignment.driver_id == window.filters.driver_id, *driven_by_assignee(window)
        )
    ]


def driven_by_assignee(window: Window) -> list[ColumnElement[bool]]:
    """The assignment that was in force when the trip started: who drove it."""
    return [
        VehicleAssignment.organization_id == window.organization_id,
        VehicleAssignment.vehicle_id == VehicleTrip.vehicle_id,
        VehicleAssignment.assigned_at <= VehicleTrip.started_at,
        or_(
            VehicleAssignment.ended_at.is_(None),
            VehicleAssignment.ended_at > VehicleTrip.started_at,
        ),
    ]


TRIP_COMPLETED = VehicleTrip.status == TripStatus.COMPLETED
TRIP_SECONDS = seconds(VehicleTrip.ended_at - VehicleTrip.started_at)

#: A trip ends with the stop at which the vehicle parked. That stop is not on
#: the way; it can last for days.
STOP_ON_THE_WAY = or_(VehicleTrip.ended_at.is_(None), VehicleStop.started_at < VehicleTrip.ended_at)
STOP_SECONDS = seconds(
    func.least(VehicleStop.ended_at, VehicleTrip.ended_at) - VehicleStop.started_at
)
#: The vehicle was seen standing; not merely found in the same place after a gap.
STOP_OBSERVED = and_(VehicleStop.ended_at.is_not(None), VehicleStop.gap_inferred.is_(False))


# -- shipments ------------------------------------------------------------

#: The same rule as ``DeliveryWindow.deadline``.
DEADLINE: ColumnElement[Any] = func.coalesce(
    Shipment.latest_delivery_at, Shipment.expected_delivery_at
)
LATENESS = seconds(Shipment.delivered_at - DEADLINE)
HAS_DEADLINE = DEADLINE.is_not(None)
ON_TIME = Shipment.delivered_at <= DEADLINE
LATE = Shipment.delivered_at > DEADLINE


def last_assignment(window: Window) -> FromClause:
    """Who had the shipment last: the one row that a shipment is counted under."""
    return (
        select(
            VehicleAssignment.vehicle_id,
            VehicleAssignment.driver_id,
            VehicleAssignment.assigned_at,
            VehicleAssignment.ended_at,
        )
        .where(
            VehicleAssignment.shipment_id == Shipment.id,
            VehicleAssignment.organization_id == window.organization_id,
        )
        .order_by(VehicleAssignment.assigned_at.desc(), VehicleAssignment.id)
        .limit(1)
        .correlate(Shipment)
        .lateral("last_assignment")
    )


def last_route() -> FromClause:
    """The plan the shipment followed last."""
    return (
        select(
            RouteRevision.route_id,
            RouteRevision.duration_s,
        )
        .join(
            ShipmentRouteAssignment, ShipmentRouteAssignment.route_revision_id == RouteRevision.id
        )
        .where(ShipmentRouteAssignment.shipment_id == Shipment.id)
        .order_by(ShipmentRouteAssignment.assigned_at.desc(), ShipmentRouteAssignment.id)
        .limit(1)
        .correlate(Shipment)
        .lateral("last_route")
    )


def shipment_conditions(window: Window) -> list[ColumnElement[bool]]:
    filters = window.filters
    conditions: list[ColumnElement[bool]] = [Shipment.organization_id == window.organization_id]
    if (
        filters.vehicle_id is not None
        or filters.driver_id is not None
        or filters.vehicle_type is not None
        or filters.vehicle_status is not None
    ):
        last = last_assignment(window)
        matching = select(literal(1)).select_from(last)
        if filters.vehicle_id is not None:
            matching = matching.where(last.c.vehicle_id == filters.vehicle_id)
        if filters.driver_id is not None:
            matching = matching.where(last.c.driver_id == filters.driver_id)
        if filters.vehicle_type is not None or filters.vehicle_status is not None:
            matching = matching.join(Vehicle, Vehicle.id == last.c.vehicle_id).where(
                Vehicle.organization_id == window.organization_id
            )
            if filters.vehicle_type is not None:
                matching = matching.where(Vehicle.vehicle_type == filters.vehicle_type)
            if filters.vehicle_status is not None:
                matching = matching.where(Vehicle.status == filters.vehicle_status)
        conditions.append(matching.correlate(Shipment).exists())
    if filters.route_id is not None:
        route = last_route()
        conditions.append(
            select(literal(1))
            .select_from(route)
            .where(route.c.route_id == filters.route_id)
            .correlate(Shipment)
            .exists()
        )
    return conditions


ETA_HORIZON = timedelta(minutes=60)
