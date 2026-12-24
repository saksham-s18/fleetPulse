"""Shipments: their status now, and what happened to them in a window."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    ColumnElement,
    DateTime,
    Float,
    and_,
    case,
    cast,
    exists,
    func,
    literal,
    or_,
    select,
    true,
)
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.driver import Driver
from app.models.enums import DelayStatus, ShipmentStatus, TripStatus
from app.models.intelligence import (
    IntelligenceEvent,
    ShipmentIntelligence,
    VehicleStop,
    VehicleTrip,
)
from app.models.route import Route
from app.models.shipment import Shipment
from app.models.status_change import StatusChange
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment
from app.repositories.analytics.common import (
    DEADLINE,
    ETA_HORIZON,
    HAS_DEADLINE,
    LATE,
    LATENESS,
    ON_TIME,
    STOP_ON_THE_WAY,
    Statistics,
    Window,
    as_statistics,
    bucket_of,
    last_assignment,
    last_route,
    number,
    seconds,
    shipment_conditions,
    statistics,
)
from app.services.intelligence.events import EventType

OPEN = Shipment.status.not_in((ShipmentStatus.DELIVERED, ShipmentStatus.CANCELLED))
#: Upper bounds, in minutes past the deadline, of the bands of the distribution.
DELAY_BANDS: tuple[tuple[str, int | None, int | None], ...] = (
    ("on time", None, 0),
    ("up to 15 min late", 0, 15),
    ("15 to 60 min late", 15, 60),
    ("1 to 4 h late", 60, 240),
    ("4 to 24 h late", 240, 1440),
    ("more than 24 h late", 1440, None),
)
DELAY_EVENTS = (EventType.AT_RISK, EventType.DELAYED, EventType.SEVERELY_DELAYED)


@dataclass(frozen=True, slots=True)
class DeliveryRow:
    delivered: int
    on_time: int
    late: int
    bands: tuple[int, ...]
    lead: Statistics
    planned: Statistics
    past_deadline: Statistics
    transit: Statistics


@dataclass(frozen=True, slots=True)
class DueRow:
    due: int
    on_time: int
    late: int
    overdue: int
    pending: int
    cancelled: int


@dataclass(frozen=True, slots=True)
class EtaRow:
    absolute: Statistics
    bias: float | None
    within_15: int
    within_30: int


def _band(lower: int | None, upper: int | None) -> ColumnElement[bool]:
    conditions: list[ColumnElement[bool]] = [HAS_DEADLINE]
    if lower is not None:
        conditions.append(lower * 60 < LATENESS)
    if upper is not None:
        conditions.append(upper * 60 >= LATENESS)
    return and_(*conditions)


def _delivered(window: Window) -> list[ColumnElement[bool]]:
    return [
        *shipment_conditions(window),
        Shipment.status == ShipmentStatus.DELIVERED,
        window.covers(Shipment.delivered_at),
    ]


def announced_eta(shipment_id: Any, delivered_at: Any) -> Any:
    """The arrival time that was announced ``ETA_HORIZON`` before the delivery."""
    announced = (
        select(IntelligenceEvent.payload["eta"].astext.label("eta"))
        .where(
            IntelligenceEvent.shipment_id == shipment_id,
            IntelligenceEvent.event_type == EventType.ETA_UPDATED.value,
            IntelligenceEvent.occurred_at <= delivered_at - ETA_HORIZON,
        )
        .order_by(IntelligenceEvent.occurred_at.desc(), IntelligenceEvent.created_at.desc())
        .limit(1)
        .correlate(Shipment)
        .lateral("announced")
    )
    return announced


class ShipmentAnalyticsRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    # -- now ------------------------------------------------------------

    async def by_status(self, window: Window) -> dict[ShipmentStatus, int]:
        rows = await self._session.execute(
            select(Shipment.status, func.count())
            .where(*shipment_conditions(window))
            .group_by(Shipment.status)
        )
        found = {status: int(count) for status, count in rows}
        return {status: found.get(status, 0) for status in ShipmentStatus}

    async def open_now(self, window: Window) -> tuple[dict[DelayStatus, int], int]:
        """Open shipments by last evaluated delay status, and those past their deadline."""
        status = func.coalesce(ShipmentIntelligence.delay_status, DelayStatus.UNKNOWN.value)
        rows = await self._session.execute(
            select(status, func.count(), func.count().filter(window.now > DEADLINE))
            .select_from(Shipment)
            .outerjoin(ShipmentIntelligence, ShipmentIntelligence.shipment_id == Shipment.id)
            .where(*shipment_conditions(window), OPEN)
            .group_by(status)
        )
        found: dict[DelayStatus, int] = {}
        overdue = 0
        for name, count, late in rows:
            found[DelayStatus(name)] = int(count)
            overdue += int(late)
        return {item: found.get(item, 0) for item in DelayStatus}, overdue

    # -- a window ------------------------------------------------------------

    async def created(self, window: Window) -> int:
        return sum((await self.created_by_bucket(window, [window.start])).values())

    async def deliveries(self, window: Window) -> DeliveryRow:
        departed = (
            select(func.max(StatusChange.changed_at).label("at"))
            .where(
                StatusChange.shipment_id == Shipment.id,
                StatusChange.organization_id == window.organization_id,
                StatusChange.to_status == ShipmentStatus.IN_TRANSIT.value,
                StatusChange.changed_at <= Shipment.delivered_at,
            )
            .correlate(Shipment)
            .lateral("departed")
        )
        planned = case((Shipment.created_at < DEADLINE, seconds(DEADLINE - Shipment.created_at)))
        row = (
            await self._session.execute(
                select(
                    func.count(),
                    func.count().filter(ON_TIME),
                    func.count().filter(LATE),
                    *(func.count().filter(_band(low, high)) for _, low, high in DELAY_BANDS),
                    *statistics(seconds(Shipment.delivered_at - Shipment.created_at)),
                    *statistics(planned),
                    *statistics(LATENESS),
                    *statistics(seconds(Shipment.delivered_at - departed.c.at)),
                )
                .select_from(Shipment)
                .outerjoin(departed, true())
                .where(*_delivered(window))
            )
        ).one()
        values = list(row)
        bands = 3 + len(DELAY_BANDS)
        measured = [
            as_statistics(values[start : start + 4]) for start in range(bands, bands + 16, 4)
        ]
        return DeliveryRow(
            int(values[0]),
            int(values[1]),
            int(values[2]),
            tuple(int(value) for value in values[3:bands]),
            *measured,
        )

    async def due(self, window: Window) -> DueRow:
        """What became of the shipments whose deadline lies in the window."""
        delivered = Shipment.status == ShipmentStatus.DELIVERED
        row = (
            await self._session.execute(
                select(
                    func.count(),
                    func.count().filter(delivered, ON_TIME),
                    func.count().filter(delivered, LATE),
                    func.count().filter(OPEN, window.now >= DEADLINE),
                    func.count().filter(OPEN, window.now < DEADLINE),
                    func.count().filter(Shipment.status == ShipmentStatus.CANCELLED),
                ).where(*shipment_conditions(window), window.covers(DEADLINE))
            )
        ).one()
        return DueRow(*(int(value) for value in row))

    async def eta_accuracy(self, window: Window) -> EtaRow:
        announced = announced_eta(Shipment.id, Shipment.delivered_at)
        eta = cast(announced.c.eta, DateTime(timezone=True))
        error = cast(seconds(Shipment.delivered_at - eta), Float)
        row = (
            await self._session.execute(
                select(
                    *statistics(func.abs(error)),
                    func.avg(error),
                    func.count().filter(func.abs(error) <= 15 * 60),
                    func.count().filter(func.abs(error) <= 30 * 60),
                )
                .select_from(Shipment)
                .join(announced, true())
                .where(*_delivered(window))
            )
        ).one()
        return EtaRow(
            as_statistics(row[:4]),
            None if row[4] is None else float(row[4]),
            int(row[5]),
            int(row[6]),
        )

    async def transitions(self, window: Window) -> list[tuple[str | None, str, int]]:
        count = func.count()
        rows = await self._session.execute(
            select(StatusChange.from_status, StatusChange.to_status, count)
            .join(Shipment, Shipment.id == StatusChange.shipment_id)
            .where(
                StatusChange.organization_id == window.organization_id,
                window.covers(StatusChange.changed_at),
                *shipment_conditions(window),
            )
            .group_by(StatusChange.from_status, StatusChange.to_status)
            .order_by(count.desc(), StatusChange.from_status, StatusChange.to_status)
        )
        return [(before, after, int(number)) for before, after, number in rows]

    async def became_late(self, window: Window) -> dict[EventType, int]:
        """Shipments (not events) that entered each delay status."""
        found = await self.delay_events_by_bucket(window, [window.start], DELAY_EVENTS)
        return {kind: found.get((1, kind), 0) for kind in DELAY_EVENTS}

    async def cancelled_without_date(self, window: Window) -> int:
        """Cancelled, but nobody recorded when: these are in no window."""
        dated = exists().where(
            StatusChange.shipment_id == Shipment.id,
            StatusChange.organization_id == window.organization_id,
            StatusChange.to_status == ShipmentStatus.CANCELLED.value,
        )
        count = await self._session.scalar(
            select(func.count())
            .select_from(Shipment)
            .where(
                *shipment_conditions(window), Shipment.status == ShipmentStatus.CANCELLED, ~dated
            )
        )
        return int(count or 0)

    # -- trends ------------------------------------------------------------

    async def created_by_bucket(self, window: Window, starts: Sequence[datetime]) -> dict[int, int]:
        bucket = bucket_of(Shipment.created_at, starts).label("bucket")
        rows = await self._session.execute(
            select(bucket, func.count())
            .where(*shipment_conditions(window), window.covers(Shipment.created_at))
            .group_by(bucket)
        )
        return {int(index): int(count) for index, count in rows}

    async def cancelled_by_bucket(
        self, window: Window, starts: Sequence[datetime]
    ) -> dict[int, int]:
        bucket = bucket_of(StatusChange.changed_at, starts).label("bucket")
        rows = await self._session.execute(
            select(bucket, func.count(StatusChange.shipment_id.distinct()))
            .select_from(StatusChange)
            .join(Shipment, Shipment.id == StatusChange.shipment_id)
            .where(
                StatusChange.organization_id == window.organization_id,
                StatusChange.to_status == ShipmentStatus.CANCELLED.value,
                window.covers(StatusChange.changed_at),
                *shipment_conditions(window),
            )
            .group_by(bucket)
        )
        return {int(index): int(count) for index, count in rows}

    async def delivered_by_bucket(
        self, window: Window, starts: Sequence[datetime]
    ) -> dict[int, tuple[int, int, int, int]]:
        """``bucket: (delivered, on time, late, drivers who delivered)``."""
        last = last_assignment(window)
        bucket = bucket_of(Shipment.delivered_at, starts).label("bucket")
        rows = await self._session.execute(
            select(
                bucket,
                func.count(),
                func.count().filter(ON_TIME),
                func.count().filter(LATE),
                func.count(last.c.driver_id.distinct()),
            )
            .select_from(Shipment)
            .outerjoin(last, true())
            .where(*_delivered(window))
            .group_by(bucket)
        )
        return {
            int(index): (int(total), int(on_time), int(late), int(drivers))
            for index, total, on_time, late, drivers in rows
        }

    async def delay_events_by_bucket(
        self, window: Window, starts: Sequence[datetime], kinds: Sequence[EventType]
    ) -> dict[tuple[int, EventType], int]:
        bucket = bucket_of(IntelligenceEvent.occurred_at, starts).label("bucket")
        rows = await self._session.execute(
            select(
                bucket,
                IntelligenceEvent.event_type,
                func.count(IntelligenceEvent.shipment_id.distinct()),
            )
            .select_from(IntelligenceEvent)
            .join(Shipment, Shipment.id == IntelligenceEvent.shipment_id)
            .where(
                IntelligenceEvent.event_type.in_([kind.value for kind in kinds]),
                window.covers(IntelligenceEvent.occurred_at),
                *shipment_conditions(window),
            )
            .group_by(bucket, IntelligenceEvent.event_type)
        )
        return {(int(index), EventType(kind)): int(count) for index, kind, count in rows}

    # -- lists, for the exports ---------------------------------------------------------

    async def closed(self, window: Window, limit: int) -> tuple[Sequence[Any], int]:
        """Shipments delivered or cancelled in the window; no rows if over ``limit``."""
        cancelled = (
            select(func.max(StatusChange.changed_at).label("cancelled_at"))
            .where(
                StatusChange.shipment_id == Shipment.id,
                StatusChange.organization_id == window.organization_id,
                StatusChange.to_status == ShipmentStatus.CANCELLED.value,
                Shipment.status == ShipmentStatus.CANCELLED,
                window.covers(StatusChange.changed_at),
            )
            .correlate(Shipment)
            .lateral("cancelled")
        )
        cancelled_then = select(StatusChange.shipment_id).where(
            StatusChange.organization_id == window.organization_id,
            StatusChange.shipment_id.is_not(None),
            StatusChange.to_status == ShipmentStatus.CANCELLED.value,
            window.covers(StatusChange.changed_at),
        )
        conditions = [
            *shipment_conditions(window),
            or_(
                and_(
                    Shipment.status == ShipmentStatus.DELIVERED,
                    window.covers(Shipment.delivered_at),
                ),
                and_(Shipment.status == ShipmentStatus.CANCELLED, Shipment.id.in_(cancelled_then)),
            ),
        ]
        return await self._listed(window, conditions, limit, [cancelled])

    async def late(self, window: Window, limit: int) -> tuple[Sequence[Any], int]:
        """Delivered late in the window, or due in it and still open after the deadline."""
        delayed = (
            select(func.min(IntelligenceEvent.occurred_at).label("delayed_at"))
            .where(
                IntelligenceEvent.shipment_id == Shipment.id,
                IntelligenceEvent.event_type == EventType.DELAYED.value,
            )
            .correlate(Shipment)
            .lateral("delayed")
        )
        deviations = (
            select(func.count().label("deviations"))
            .where(
                IntelligenceEvent.shipment_id == Shipment.id,
                IntelligenceEvent.event_type == EventType.ROUTE_DEVIATION.value,
            )
            .correlate(Shipment)
            .lateral("deviating")
        )
        stops = (
            select(func.count().label("prolonged_stops"))
            .select_from(VehicleTrip)
            .join(VehicleStop, VehicleStop.trip_id == VehicleTrip.id)
            .where(VehicleTrip.shipment_id == Shipment.id, STOP_ON_THE_WAY, VehicleStop.prolonged)
            .correlate(Shipment)
            .lateral("stopping")
        )
        conditions = [
            *shipment_conditions(window),
            or_(
                and_(
                    Shipment.status == ShipmentStatus.DELIVERED,
                    window.covers(Shipment.delivered_at),
                    LATE,
                ),
                and_(OPEN, window.covers(DEADLINE), window.now >= DEADLINE),
            ),
        ]
        return await self._listed(window, conditions, limit, [delayed, deviations, stops])

    async def _listed(
        self,
        window: Window,
        conditions: Sequence[ColumnElement[bool]],
        limit: int,
        extra: Sequence[Any],
    ) -> tuple[Sequence[Any], int]:
        # Counted first: what is refused for its length need not be collected.
        counted = select(func.count()).select_from(Shipment).where(*conditions)
        total = int(await self._session.scalar(counted) or 0)
        if not 0 < total <= limit:
            return [], total
        last, route = last_assignment(window), last_route()
        statement = (
            select(
                Shipment.reference,
                Shipment.status,
                Shipment.created_at,
                Shipment.delivered_at,
                DEADLINE.label("deadline"),
                Vehicle.registration_number.label("vehicle"),
                Driver.full_name.label("driver"),
                Route.name.label("route"),
                *(column for item in extra for column in item.c),
            )
            .select_from(Shipment)
            .outerjoin(last, true())
            .outerjoin(route, true())
        )
        for model, found in (
            (Vehicle, last.c.vehicle_id),
            (Driver, last.c.driver_id),
            (Route, route.c.route_id),
        ):
            statement = statement.outerjoin(
                model, and_(model.id == found, model.organization_id == window.organization_id)
            )
        for item in extra:
            statement = statement.outerjoin(item, true())
        rows = await self._session.execute(
            statement.where(*conditions).order_by(Shipment.reference, Shipment.id)
        )
        return rows.all(), total

    # -- one shipment ------------------------------------------------------------

    async def shipment(self, organization_id: UUID, shipment_id: UUID) -> Shipment | None:
        found: Shipment | None = await self._session.scalar(
            select(Shipment).where(
                Shipment.id == shipment_id, Shipment.organization_id == organization_id
            )
        )
        return found

    async def history(self, shipment: Shipment) -> list[StatusChange]:
        return list(
            await self._session.scalars(
                select(StatusChange)
                .where(
                    StatusChange.shipment_id == shipment.id,
                    StatusChange.organization_id == shipment.organization_id,
                )
                .order_by(StatusChange.changed_at, StatusChange.id)
                .limit(200)
            )
        )

    async def legs(self, shipment: Shipment) -> list[VehicleAssignment]:
        return list(
            await self._session.scalars(
                select(VehicleAssignment)
                .where(
                    VehicleAssignment.shipment_id == shipment.id,
                    VehicleAssignment.organization_id == shipment.organization_id,
                )
                .order_by(VehicleAssignment.assigned_at, VehicleAssignment.id)
                .limit(200)
            )
        )

    async def journey(self, shipment: Shipment) -> dict[str, float]:
        """Trips and stops of a shipment that the caller has already looked up."""
        trips = (
            await self._session.execute(
                select(
                    func.count(),
                    func.sum(VehicleTrip.distance_m).filter(
                        VehicleTrip.status == TripStatus.COMPLETED
                    ),
                ).where(VehicleTrip.shipment_id == shipment.id)
            )
        ).one()
        stops = (
            await self._session.execute(
                select(func.count(), func.count().filter(VehicleStop.prolonged))
                .select_from(VehicleTrip)
                .join(VehicleStop, VehicleStop.trip_id == VehicleTrip.id)
                .where(VehicleTrip.shipment_id == shipment.id, STOP_ON_THE_WAY)
            )
        ).one()
        kinds = (EventType.ROUTE_DEVIATION.value, EventType.ETA_UPDATED.value)
        events = {
            kind: int(count)
            for kind, count in await self._session.execute(
                select(IntelligenceEvent.event_type, func.count())
                .where(
                    IntelligenceEvent.shipment_id == shipment.id,
                    IntelligenceEvent.event_type.in_(kinds),
                )
                .group_by(IntelligenceEvent.event_type)
            )
        }
        return {
            "trips": trips[0],
            "distance_m": number(trips[1]),
            "stops": stops[0],
            "prolonged_stops": stops[1],
            "route_deviations": events.get(kinds[0], 0),
            "eta_updates": events.get(kinds[1], 0),
        }

    async def delay_status(self, shipment: Shipment) -> DelayStatus:
        found = await self._session.scalar(
            select(ShipmentIntelligence.delay_status).where(
                ShipmentIntelligence.shipment_id == shipment.id
            )
        )
        return found or DelayStatus.UNKNOWN

    async def eta_error_seconds(self, shipment: Shipment) -> float | None:
        if shipment.delivered_at is None:
            return None
        announced = announced_eta(literal(shipment.id), literal(shipment.delivered_at))
        eta = await self._session.scalar(
            select(cast(announced.c.eta, DateTime(timezone=True))).select_from(announced)
        )
        return None if eta is None else (shipment.delivered_at - eta).total_seconds()
