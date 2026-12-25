"""Drivers: availability now, and deliveries and trips in a window.

A delivery is counted for the driver who had the shipment when it was
delivered. Its punctuality is counted for that driver only if nobody else ever
had the shipment and it was assigned before its deadline: otherwise a delay may
have been somebody else's.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    ColumnElement,
    Subquery,
    and_,
    case,
    exists,
    func,
    or_,
    select,
    true,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.expression import SQLColumnExpression

from app.models.driver import Driver
from app.models.enums import DriverAvailability, DriverStatus, LicenseStatus, ShipmentStatus
from app.models.intelligence import VehicleTrip
from app.models.shipment import Shipment
from app.models.vehicle_assignment import VehicleAssignment
from app.repositories.analytics.common import (
    DEADLINE,
    LATENESS,
    TRIP_COMPLETED,
    TRIP_SECONDS,
    Window,
    bucket_of,
    driven_by_assignee,
    last_assignment,
    number,
)
from app.services.driver_license import LicensePolicy


@dataclass(frozen=True, slots=True)
class DriverRow:
    assignments: int
    deliveries: int
    on_time: int
    late: int
    late_seconds: float
    trips: int
    distance_m: float
    trip_seconds: float


@dataclass(frozen=True, slots=True)
class NowRow:
    total: int
    active: int
    available: int
    assigned: int
    licenses: dict[LicenseStatus, int]


def _drivers(window: Window) -> list[ColumnElement[bool]]:
    conditions: list[ColumnElement[bool]] = [Driver.organization_id == window.organization_id]
    if window.filters.driver_id is not None:
        conditions.append(Driver.id == window.filters.driver_id)
    return conditions


def _delivered(window: Window) -> Subquery:
    last = last_assignment(window)
    others = exists().where(
        VehicleAssignment.shipment_id == Shipment.id,
        VehicleAssignment.organization_id == window.organization_id,
        VehicleAssignment.driver_id != last.c.driver_id,
    )
    attributable = and_(DEADLINE.is_not(None), last.c.assigned_at <= DEADLINE, ~others)
    return (
        select(
            last.c.driver_id,
            Shipment.delivered_at,
            case((attributable, LATENESS)).label("lateness"),
        )
        .select_from(Shipment)
        .join(last, true())
        .where(
            Shipment.organization_id == window.organization_id,
            Shipment.status == ShipmentStatus.DELIVERED,
            window.covers(Shipment.delivered_at),
            *([last.c.driver_id == window.filters.driver_id] if window.filters.driver_id else []),
            # Still the driver's at that moment; otherwise nobody knows whose.
            last.c.assigned_at <= Shipment.delivered_at,
            or_(last.c.ended_at.is_(None), last.c.ended_at >= Shipment.delivered_at),
        )
        .subquery("delivered")
    )


def _per_driver(window: Window) -> tuple[Subquery, Subquery, Subquery]:
    delivered = _delivered(window)
    lateness = delivered.c.lateness
    deliveries = (
        select(
            delivered.c.driver_id,
            func.count().label("deliveries"),
            func.count().filter(lateness <= 0).label("on_time"),
            func.count().filter(lateness > 0).label("late"),
            func.sum(lateness).filter(lateness > 0).label("late_seconds"),
        )
        .group_by(delivered.c.driver_id)
        .subquery("deliveries")
    )
    trips = (
        select(
            VehicleAssignment.driver_id,
            func.count().label("trips"),
            func.sum(VehicleTrip.distance_m).label("distance_m"),
            func.sum(TRIP_SECONDS).label("seconds"),
        )
        .select_from(VehicleTrip)
        .join(VehicleAssignment, and_(*driven_by_assignee(window)))
        .where(
            TRIP_COMPLETED,
            window.covers(VehicleTrip.started_at),
            VehicleAssignment.organization_id == window.organization_id,
        )
        .group_by(VehicleAssignment.driver_id)
        .subquery("trips")
    )
    assignments = (
        select(VehicleAssignment.driver_id, func.count().label("assignments"))
        .where(
            VehicleAssignment.organization_id == window.organization_id,
            window.covers(VehicleAssignment.assigned_at),
        )
        .group_by(VehicleAssignment.driver_id)
        .subquery("assignments")
    )
    return deliveries, trips, assignments


class DriverAnalyticsRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def now(self, window: Window, policy: LicensePolicy) -> NowRow:
        active = Driver.status == DriverStatus.ACTIVE
        assigned = exists().where(
            VehicleAssignment.driver_id == Driver.id,
            VehicleAssignment.organization_id == window.organization_id,
            VehicleAssignment.ended_at.is_(None),
        )
        row = (
            await self._session.execute(
                select(
                    func.count(),
                    func.count().filter(active),
                    func.count().filter(
                        active, Driver.availability == DriverAvailability.AVAILABLE
                    ),
                    func.count().filter(active, assigned),
                    *(
                        func.count().filter(active, policy.clause(status))
                        for status in LicenseStatus
                    ),
                ).where(*_drivers(window))
            )
        ).one()
        values = [int(value) for value in row]
        total, employed, available, busy, *licenses = values
        return NowRow(
            total, employed, available, busy, dict(zip(LicenseStatus, licenses, strict=True))
        )

    async def performance(
        self,
        window: Window,
        *,
        sort: str,
        descending: bool,
        limit: int,
        offset: int = 0,
        minimum: int = 1,
    ) -> tuple[list[tuple[Any, DriverRow]], int]:
        deliveries, trips, assignments = _per_driver(window)

        def value(column: ColumnElement[Any]) -> ColumnElement[Any]:
            return func.coalesce(column, 0)

        on_time, late = value(deliveries.c.on_time), value(deliveries.c.late)
        measured = on_time + late
        columns: dict[str, SQLColumnExpression[Any]] = {
            "name": Driver.full_name,
            "deliveries": value(deliveries.c.deliveries),
            # Too few deliveries give no rate, so they have no rank either.
            "on_time_rate": case((measured >= minimum, on_time * 1.0 / func.nullif(measured, 0))),
            "distance": value(trips.c.distance_m),
            "license_expires_on": Driver.license_expires_on,
        }
        key = columns[sort]
        statement = (
            select(
                Driver.id,
                Driver.full_name,
                Driver.status,
                Driver.availability,
                Driver.license_expires_on,
                value(assignments.c.assignments),
                value(deliveries.c.deliveries),
                on_time,
                late,
                value(deliveries.c.late_seconds),
                value(trips.c.trips),
                value(trips.c.distance_m),
                value(trips.c.seconds),
            )
            .outerjoin(deliveries, deliveries.c.driver_id == Driver.id)
            .outerjoin(trips, trips.c.driver_id == Driver.id)
            .outerjoin(assignments, assignments.c.driver_id == Driver.id)
            .where(*_drivers(window))
            .order_by(
                (key.desc() if descending else key.asc()).nulls_last(), Driver.full_name, Driver.id
            )
            .limit(limit)
            .offset(offset)
        )
        rows = [(row, _driver_row(row[5:])) for row in await self._session.execute(statement)]
        if offset == 0 and len(rows) < limit:
            return rows, len(rows)
        total = await self._session.scalar(
            select(func.count()).select_from(Driver).where(*_drivers(window))
        )
        return rows, int(total or 0)

    async def totals(self, window: Window) -> tuple[DriverRow, int]:
        """All drivers together, and how many of them delivered something."""
        deliveries, trips, assignments = _per_driver(window)
        row = (
            await self._session.execute(
                select(
                    func.sum(assignments.c.assignments),
                    func.sum(deliveries.c.deliveries),
                    func.sum(deliveries.c.on_time),
                    func.sum(deliveries.c.late),
                    func.sum(deliveries.c.late_seconds),
                    func.sum(trips.c.trips),
                    func.sum(trips.c.distance_m),
                    func.sum(trips.c.seconds),
                    func.count(deliveries.c.driver_id),
                )
                .select_from(Driver)
                .outerjoin(deliveries, deliveries.c.driver_id == Driver.id)
                .outerjoin(trips, trips.c.driver_id == Driver.id)
                .outerjoin(assignments, assignments.c.driver_id == Driver.id)
                .where(*_drivers(window))
            )
        ).one()
        return _driver_row(row[:8]), int(row[8])

    async def deliveries_by_bucket(
        self, window: Window, starts: Sequence[datetime]
    ) -> dict[int, tuple[int, int, int, int]]:
        """``bucket: (deliveries, on time, late, drivers)``, attributed as above."""
        delivered = _delivered(window)
        bucket = bucket_of(delivered.c.delivered_at, starts).label("bucket")
        rows = await self._session.execute(
            select(
                bucket,
                func.count(),
                func.count().filter(delivered.c.lateness <= 0),
                func.count().filter(delivered.c.lateness > 0),
                func.count(delivered.c.driver_id.distinct()),
            ).group_by(bucket)
        )
        return {int(index): (int(a), int(b), int(c), int(d)) for index, a, b, c, d in rows}

    async def driver(self, organization_id: UUID, driver_id: UUID) -> Driver | None:
        found: Driver | None = await self._session.scalar(
            select(Driver).where(Driver.id == driver_id, Driver.organization_id == organization_id)
        )
        return found

    async def is_assigned(self, organization_id: UUID, driver_id: UUID) -> bool:
        return bool(
            await self._session.scalar(
                select(
                    exists().where(
                        VehicleAssignment.driver_id == driver_id,
                        VehicleAssignment.organization_id == organization_id,
                        VehicleAssignment.ended_at.is_(None),
                    )
                )
            )
        )


def _driver_row(values: Any) -> DriverRow:
    assignments, deliveries, on_time, late, late_seconds, trips, distance, busy = values
    return DriverRow(
        assignments=int(assignments or 0),
        deliveries=int(deliveries or 0),
        on_time=int(on_time or 0),
        late=int(late or 0),
        late_seconds=number(late_seconds),
        trips=int(trips or 0),
        distance_m=number(distance),
        trip_seconds=number(busy),
    )
