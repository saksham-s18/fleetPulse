"""Analytics answers: periods, comparison, caching and assembly of the figures.

The repositories count, this module says what the counts mean. The formulas are
documented in ``docs/analytics.md``.

One answer is computed in one ``REPEATABLE READ, READ ONLY`` transaction, so
its figures agree with each other even while the fleet is busy.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import InvalidQueryError, NotFoundError, ServiceUnavailableError
from app.models.driver import Driver
from app.models.enums import DriverStatus, ShipmentStatus, VehicleStatus
from app.models.vehicle import Vehicle
from app.observability.metrics import ANALYTICS_SECONDS
from app.repositories.analytics.common import ETA_HORIZON, Filters, Statistics, Window
from app.repositories.analytics.drivers import DriverAnalyticsRepository, DriverRow
from app.repositories.analytics.fleet import FleetAnalyticsRepository
from app.repositories.analytics.routes import RouteAnalyticsRepository, RouteRow
from app.repositories.analytics.shipments import (
    DELAY_BANDS,
    ShipmentAnalyticsRepository,
)
from app.schemas.analytics import (
    Change,
    DelayBand,
    Distribution,
    DriverActivity,
    DriverAnalytics,
    DriverPerformance,
    DriverRef,
    DriverReport,
    DriversActivity,
    DriversNow,
    DueShipments,
    EtaAccuracy,
    FleetActivity,
    FleetAnalytics,
    FleetNow,
    Hotspot,
    Overview,
    PeriodRead,
    Rate,
    Report,
    RouteActivity,
    RouteAnalytics,
    RoutePerformance,
    RouteRef,
    ShipmentAnalytics,
    ShipmentLeg,
    ShipmentOutcomes,
    ShipmentReport,
    ShipmentsNow,
    ShipmentStep,
    StatusTransition,
    TrendPoint,
    Trends,
    VehiclePerformance,
    VehicleRef,
    VehicleReport,
    VehicleState,
)
from app.schemas.organization import OrganizationSettings
from app.services.analytics.cache import AnalyticsCache
from app.services.analytics.periods import Interval, Period
from app.services.driver_license import LicensePolicy
from app.services.intelligence.engine import delivery_window
from app.services.intelligence.events import EventType
from app.services.organizations import organization_settings
from app.services.pagination import build_page

HOTSPOTS = 20
VEHICLE_SORTS = ("registration", "distance", "trips", "operating_hours", "utilization")
DRIVER_SORTS = ("name", "deliveries", "on_time_rate", "distance", "license_expires_on")
ROUTE_SORTS = ("name", "deliveries", "on_time_rate", "deviations", "average_minutes_late")
_HOUR = 3600


@dataclass(frozen=True, slots=True)
class AnalyticsQuery:
    """What a caller may ask for. Dates are local days, both included."""

    date_from: date | None = None
    date_to: date | None = None
    #: IANA name; the organization's time zone when omitted.
    timezone: str | None = None
    compare: bool = False
    interval: Interval = Interval.DAY
    vehicle_id: UUID | None = None
    vehicle_type: str | None = None
    vehicle_status: VehicleStatus | None = None
    driver_id: UUID | None = None
    route_id: UUID | None = None
    utilization_below: float | None = None
    sort: str | None = None
    page: int = 1
    page_size: int = 20

    @property
    def filters(self) -> Filters:
        return Filters(
            self.vehicle_id, self.vehicle_type, self.vehicle_status, self.driver_id, self.route_id
        )

    @property
    def offset(self) -> int:
        return (self.page - 1) * self.page_size


class AnalyticsGate:
    """Bounds how many answers one process computes at the same time."""

    def __init__(self, limit: int, wait_seconds: float) -> None:
        self._slots = asyncio.Semaphore(limit)
        self._wait = wait_seconds

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        try:
            await asyncio.wait_for(self._slots.acquire(), self._wait)
        except TimeoutError:
            raise ServiceUnavailableError(
                "Too many reports are being computed. Retry shortly.",
                headers={"Retry-After": "5"},
            ) from None
        try:
            yield
        finally:
            self._slots.release()


def sort_order(sort: str | None, allowed: tuple[str, ...], default: str) -> tuple[str, bool]:
    """``-name`` sorts descending."""
    wanted = sort or default
    name = wanted.removeprefix("-")
    if name not in allowed:
        raise InvalidQueryError(f"Cannot sort by '{name[:40]}'; use one of {', '.join(allowed)}.")
    return name, wanted.startswith("-")


def distribution(values: Statistics, unit: float) -> Distribution:
    def scaled(value: float | None) -> float | None:
        return None if value is None else value / unit

    return Distribution.of(
        values.sample, scaled(values.mean), scaled(values.median), scaled(values.p90)
    )


def _ratio(numerator: float, denominator: float, digits: int = 1) -> float | None:
    return round(numerator / denominator, digits) if denominator else None


def is_timeout(exc: BaseException) -> bool:
    return isinstance(exc, DBAPIError) and str(getattr(exc.orig, "sqlstate", None) or "") == "57014"


@dataclass(frozen=True, slots=True)
class Context:
    """One question, with everything that influences its answer."""

    organization_id: UUID
    query: AnalyticsQuery
    settings: OrganizationSettings
    period: Period
    now: datetime

    def window(self, period: Period | None = None) -> Window:
        chosen = period or self.period
        return Window(self.organization_id, chosen.start, chosen.end, self.now, self.query.filters)

    @property
    def stale_after(self) -> timedelta:
        return timedelta(seconds=self.settings.gps_stale_after_seconds)

    @property
    def licenses(self) -> LicensePolicy:
        return LicensePolicy(
            self.now.astimezone(UTC).date(), self.settings.license_expiry_warning_days
        )


class AnalyticsService:
    def __init__(
        self,
        session: AsyncSession,
        settings: Settings,
        organization_id: UUID,
        *,
        cache: AnalyticsCache | None = None,
        gate: AnalyticsGate | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._session = session
        self._settings = settings
        self._organization_id = organization_id
        self._cache = cache
        self._gate = gate
        self._clock = clock
        self._minimum = settings.analytics_min_sample_size
        self._due_within = timedelta(days=settings.notification_maintenance_due_days)
        self._fleet = FleetAnalyticsRepository(session)
        self._shipments = ShipmentAnalyticsRepository(session)
        self._drivers = DriverAnalyticsRepository(session)
        self._routes = RouteAnalyticsRepository(session)

    # -- the questions ---------------------------------------------------------------

    async def overview(self, query: AnalyticsQuery) -> Overview:
        return await self._answer("overview", Overview, query, self._overview)

    async def fleet(self, query: AnalyticsQuery) -> FleetAnalytics:
        sort_order(query.sort, VEHICLE_SORTS, "registration")
        return await self._answer("fleet", FleetAnalytics, query, self._fleet_report)

    async def shipments(self, query: AnalyticsQuery) -> ShipmentAnalytics:
        return await self._answer("shipments", ShipmentAnalytics, query, self._shipment_analytics)

    async def drivers(self, query: AnalyticsQuery) -> DriverAnalytics:
        sort_order(query.sort, DRIVER_SORTS, "name")
        return await self._answer("drivers", DriverAnalytics, query, self._driver_analytics)

    async def routes(self, query: AnalyticsQuery) -> RouteAnalytics:
        sort_order(query.sort, ROUTE_SORTS, "name")
        return await self._answer("routes", RouteAnalytics, query, self._route_analytics)

    async def trends(self, query: AnalyticsQuery) -> Trends:
        return await self._answer("trends", Trends, query, self._trends)

    async def vehicle(self, vehicle_id: UUID, query: AnalyticsQuery) -> VehicleReport:
        query = replace(query, vehicle_id=vehicle_id)
        return await self._answer("vehicle", VehicleReport, query, self._vehicle_report)

    async def driver(self, driver_id: UUID, query: AnalyticsQuery) -> DriverReport:
        query = replace(query, driver_id=driver_id)
        return await self._answer("driver", DriverReport, query, self._driver_report)

    async def shipment(
        self, shipment_id: UUID, query: AnalyticsQuery | None = None
    ) -> ShipmentReport:
        """The whole life of one shipment; there is no period to choose, or to cache."""
        async with self._measured("shipment"), self._snapshot():
            return await self._shipment_report(shipment_id)

    # -- how an answer is computed ---------------------------------------------------

    async def context(self, query: AnalyticsQuery) -> Context:
        settings = await organization_settings(self._session, self._organization_id)
        # Hand the connection back: what follows may wait for a slot.
        await self._session.rollback()
        now = self._clock()
        period = Period.resolve(
            query.date_from,
            query.date_to,
            timezone=query.timezone or settings.timezone,
            max_days=self._settings.analytics_max_range_days,
            now=now,
        )
        return Context(self._organization_id, query, settings, period, now)

    async def _answer[T: Report](
        self,
        name: str,
        model: type[T],
        query: AnalyticsQuery,
        compute: Callable[[Context], Awaitable[T]],
    ) -> T:
        context = await self.context(query)
        if self._cache is None:
            return await self.compute(name, context, compute)
        key = self._cache.key(
            self._organization_id,
            name,
            {
                **asdict(query),
                **asdict(context.period),
                "settings": context.settings.model_dump_json(),
                "minimum": self._minimum,
                "due_within": self._due_within.total_seconds(),
            },
        )
        found = await self._cache.get(key, model)
        if found is not None:
            return found.model_copy(update={"cached": True})
        answer = await self.compute(name, context, compute)
        await self._cache.put(key, answer)
        return answer

    async def compute[T](
        self, name: str, context: Context, compute: Callable[[Context], Awaitable[T]]
    ) -> T:
        async with self._measured(name), self._snapshot():
            return await compute(context)

    @asynccontextmanager
    async def _measured(self, name: str) -> AsyncIterator[None]:
        started = time.perf_counter()
        outcome = "error"
        try:
            yield
            outcome = "ok"
        except NotFoundError:
            outcome = "ok"
            raise
        except ServiceUnavailableError:
            outcome = "busy"
            raise
        except DBAPIError as exc:
            outcome = "timeout" if is_timeout(exc) else "error"
            raise
        finally:
            ANALYTICS_SECONDS.labels(name, outcome).observe(time.perf_counter() - started)

    @asynccontextmanager
    async def _snapshot(self) -> AsyncIterator[None]:
        """One slot, one bounded read-only transaction; the connection goes back at once."""
        if self._gate is None:
            async with self._transaction():
                yield
        else:
            async with self._gate.slot(), self._transaction():
                yield

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[None]:
        try:
            await self._session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            )
            limit = self._settings.analytics_statement_timeout_ms
            await self._session.execute(text(f"SET LOCAL statement_timeout = {int(limit)}"))
            yield
        finally:
            await self._session.rollback()

    def _about(self, context: Context) -> dict[str, Any]:
        period = context.period
        return {
            "period": PeriodRead(
                first_day=period.first_day,
                last_day=period.last_day,
                timezone=period.timezone,
                starts_at=period.start.astimezone(period.zone),
                ends_at=period.end.astimezone(period.zone),
                is_complete=period.is_complete(context.now),
            ),
            "generated_at": context.now,
        }

    async def _both[T](
        self, context: Context, measure: Callable[[Window], Awaitable[T]]
    ) -> dict[str, T | None]:
        return {
            "current": await measure(context.window()),
            "previous": (
                await measure(context.window(context.period.previous()))
                if context.query.compare
                else None
            ),
        }

    # -- fleet -----------------------------------------------------------------------

    async def _fleet_now(self, context: Context) -> FleetNow:
        window = context.window()
        states = await self._fleet.states(window, context.stale_after)
        due, overdue = await self._fleet.maintenance_outlook(window, self._due_within)
        total = sum(states.values())
        deactivated = states[VehicleState.OUT_OF_SERVICE]
        maintenance = states[VehicleState.MAINTENANCE]
        silent = states[VehicleState.NEVER_REPORTED]
        stale = states[VehicleState.GPS_STALE]
        active = total - deactivated - maintenance
        return FleetNow(
            as_of=context.now,
            total=total,
            active=active,
            in_maintenance=maintenance,
            deactivated=deactivated,
            gps_fresh=active - silent - stale,
            gps_stale=stale,
            gps_never_reported=silent,
            states=states,
            maintenance_due=due,
            maintenance_overdue=overdue,
        )

    async def _fleet_activity(self, window: Window) -> FleetActivity:
        row = await self._fleet.activity(window)
        return FleetActivity(
            vehicles_in_service=row.in_service,
            vehicles_used=row.used,
            vehicles_unused=max(0, row.in_service - row.used),
            active_vehicle_rate=Rate.of(row.used, row.in_service),
            utilization_rate=Rate.of(row.trip_seconds / _HOUR, row.in_service_seconds / _HOUR),
            trips_completed=row.trips,
            trips_unfinished=row.unfinished,
            distance_km=round(row.distance_m / 1000, 1),
            operating_hours=round(row.trip_seconds / _HOUR, 2),
            stopped_hours=round(row.stopped_seconds / _HOUR, 2),
            stops_not_observed=row.stops_not_observed,
            prolonged_stops=row.prolonged_stops,
            maintenance_completed=row.maintenance_completed,
        )

    async def vehicle_rows(
        self, context: Context, limit: int
    ) -> tuple[list[VehiclePerformance], int]:
        query = context.query
        name, descending = sort_order(query.sort, VEHICLE_SORTS, "registration")
        rows, total = await self._fleet.performance(
            context.window(),
            [bucket.start for bucket in context.period.buckets(Interval.DAY)],
            sort=name,
            descending=descending,
            limit=limit,
            offset=query.offset,
            utilization_below=query.utilization_below,
        )
        return [
            VehiclePerformance(
                vehicle=VehicleRef(
                    id=row.id,
                    registration_number=row.registration_number,
                    vehicle_type=row.vehicle_type,
                    status=row.status,
                ),
                in_service_hours=round(float(row.available) / _HOUR, 2),
                trips=row.trips,
                active_days=row.days,
                distance_km=round(float(row.distance_m) / 1000, 1),
                operating_hours=round(float(row.busy) / _HOUR, 2),
                stopped_hours=round(float(row.stopped) / _HOUR, 2),
                utilization_rate=Rate.of(float(row.busy) / _HOUR, float(row.available) / _HOUR),
            )
            for row in rows
        ], total

    async def _fleet_report(self, context: Context) -> FleetAnalytics:
        query = context.query
        vehicles, total = await self.vehicle_rows(context, query.page_size)
        return FleetAnalytics(
            **self._about(context),
            now=await self._fleet_now(context),
            **await self._both(context, self._fleet_activity),
            vehicles=build_page(vehicles, total, query.page, query.page_size),
        )

    # -- shipments -------------------------------------------------------------------

    async def _shipments_now(self, context: Context) -> ShipmentsNow:
        window = context.window()
        by_status = await self._shipments.by_status(window)
        delay, overdue = await self._shipments.open_now(window)
        closed = (ShipmentStatus.DELIVERED, ShipmentStatus.CANCELLED)
        return ShipmentsNow(
            as_of=context.now,
            total=sum(by_status.values()),
            by_status=by_status,
            open=sum(count for status, count in by_status.items() if status not in closed),
            open_by_delay_status=delay,
            open_past_deadline=overdue,
        )

    async def _outcomes(self, window: Window) -> ShipmentOutcomes:
        repository = self._shipments
        row = await repository.deliveries(window)
        due = await repository.due(window)
        eta = await repository.eta_accuracy(window)
        late = await repository.became_late(window)
        cancelled = sum((await repository.cancelled_by_bucket(window, [window.start])).values())
        measured = row.on_time + row.late
        return ShipmentOutcomes(
            created=await repository.created(window),
            delivered=row.delivered,
            cancelled=cancelled,
            success_rate=Rate.of(row.delivered, row.delivered + cancelled),
            on_time=row.on_time,
            late=row.late,
            delivered_without_deadline=row.delivered - measured,
            on_time_rate=Rate.of(row.on_time, measured),
            due=DueShipments(
                due=due.due,
                delivered_on_time=due.on_time,
                delivered_late=due.late,
                overdue=due.overdue,
                not_yet_due=due.pending,
                cancelled=due.cancelled,
                kept_rate=Rate.of(due.on_time, due.on_time + due.late + due.overdue),
            ),
            hours_to_delivery=distribution(row.lead, _HOUR),
            planned_hours=distribution(row.planned, _HOUR),
            transit_hours=distribution(row.transit, _HOUR),
            minutes_past_deadline=distribution(row.past_deadline, 60),
            delay_distribution=[
                DelayBand(label=label, from_minutes=low, to_minutes=high, shipments=count)
                for (label, low, high), count in zip(DELAY_BANDS, row.bands, strict=True)
            ],
            eta_accuracy=EtaAccuracy(
                horizon_minutes=round(ETA_HORIZON.total_seconds() / 60),
                absolute_error_minutes=distribution(eta.absolute, 60),
                bias_minutes=None if eta.bias is None else round(eta.bias / 60, 1),
                within_15_minutes=Rate.of(eta.within_15, eta.absolute.sample),
                within_30_minutes=Rate.of(eta.within_30, eta.absolute.sample),
            ),
            became_at_risk=late[EventType.AT_RISK],
            became_delayed=late[EventType.DELAYED],
            became_severely_delayed=late[EventType.SEVERELY_DELAYED],
            transitions=[
                StatusTransition(from_status=before, to_status=after, count=count)
                for before, after, count in await repository.transitions(window)
            ],
        )

    async def _shipment_analytics(self, context: Context) -> ShipmentAnalytics:
        return ShipmentAnalytics(
            **self._about(context),
            now=await self._shipments_now(context),
            **await self._both(context, self._outcomes),
            cancellations_without_date=await self._shipments.cancelled_without_date(
                context.window()
            ),
        )

    async def closed_shipment_rows(
        self, context: Context, limit: int
    ) -> tuple[list[tuple[Any, ...]], int]:
        """One row per shipment that was delivered or cancelled in the period."""

        def result(row: Any) -> str:
            if row.status is ShipmentStatus.CANCELLED:
                return "cancelled"
            if row.deadline is None:
                return "no_deadline"
            return "on_time" if row.delivered_at <= row.deadline else "late"

        rows, total = await self._shipments.closed(context.window(), limit)
        return [
            (
                row.reference,
                result(row),
                row.created_at,
                row.deadline,
                row.delivered_at,
                row.cancelled_at,
                _between(row.deadline, row.delivered_at, 60),
                _between(row.created_at, row.delivered_at, _HOUR),
                row.vehicle,
                row.driver,
                row.route,
            )
            for row in rows
        ], total

    async def delayed_shipment_rows(
        self, context: Context, limit: int
    ) -> tuple[list[tuple[Any, ...]], int]:
        """Delivered late in the period, or due in it and still not delivered."""
        rows, total = await self._shipments.late(context.window(), limit)
        return [
            (
                row.reference,
                row.status,
                row.deadline,
                row.delivered_at,
                _between(row.deadline, row.delivered_at or context.now, 60),
                row.delayed_at,
                row.deviations,
                row.prolonged_stops,
                row.vehicle,
                row.driver,
                row.route,
            )
            for row in rows
        ], total

    # -- drivers ---------------------------------------------------------------------

    async def _drivers_now(self, context: Context) -> DriversNow:
        row = await self._drivers.now(context.window(), context.licenses)
        return DriversNow(
            as_of=context.now,
            total=row.total,
            active=row.active,
            inactive=row.total - row.active,
            available=row.available,
            assigned=row.assigned,
            unassigned=row.active - row.assigned,
            licenses=row.licenses,
        )

    def _driver_figures(self, row: DriverRow, minimum: int) -> dict[str, Any]:
        measured = row.on_time + row.late
        return {
            "assignments": row.assignments,
            "deliveries": row.deliveries,
            "on_time": row.on_time,
            "late": row.late,
            "not_attributable": row.deliveries - measured,
            "on_time_rate": Rate.of(row.on_time, measured, minimum=minimum),
            "average_minutes_late": _ratio(row.late_seconds / 60, row.late),
            "trips": row.trips,
            "distance_km": round(row.distance_m / 1000, 1),
            "operating_hours": round(row.trip_seconds / _HOUR, 2),
        }

    async def _drivers_activity(self, window: Window) -> DriversActivity:
        row, delivering = await self._drivers.totals(window)
        return DriversActivity(**self._driver_figures(row, 1), drivers_with_deliveries=delivering)

    def _driver_ref(self, context: Context, driver: Any) -> DriverRef:
        return DriverRef(
            id=driver.id,
            full_name=driver.full_name,
            status=driver.status,
            availability=driver.availability,
            license_status=context.licenses.status(driver.license_expires_on),
            license_expires_on=driver.license_expires_on,
        )

    async def driver_rows(
        self, context: Context, limit: int
    ) -> tuple[list[DriverPerformance], int]:
        name, descending = sort_order(context.query.sort, DRIVER_SORTS, "name")
        rows, total = await self._drivers.performance(
            context.window(),
            sort=name,
            descending=descending,
            limit=limit,
            offset=context.query.offset,
            minimum=self._minimum,
        )
        return [
            DriverPerformance(
                driver=self._driver_ref(context, driver),
                activity=DriverActivity(**self._driver_figures(row, self._minimum)),
            )
            for driver, row in rows
        ], total

    async def _driver_analytics(self, context: Context) -> DriverAnalytics:
        query = context.query
        drivers, total = await self.driver_rows(context, query.page_size)
        return DriverAnalytics(
            **self._about(context),
            now=await self._drivers_now(context),
            **await self._both(context, self._drivers_activity),
            drivers=build_page(drivers, total, query.page, query.page_size),
        )

    # -- routes ----------------------------------------------------------------------

    def _route_figures(self, row: RouteRow, minimum: int) -> RouteActivity:
        measured = row.on_time + row.late
        return RouteActivity(
            shipments_planned=int(row.planned),
            deliveries=int(row.deliveries),
            on_time=int(row.on_time),
            late=int(row.late),
            on_time_rate=Rate.of(row.on_time, measured, minimum=minimum),
            average_minutes_late=_ratio(row.late_seconds / 60, row.late),
            deviations=int(row.deviations),
            shipments_deviated=int(row.deviated),
            average_deviation_meters=_ratio(row.deviation_sum, row.deviations),
            largest_deviation_meters=round(row.deviation_max, 1) if row.deviations else None,
            planned_trip_hours=_ratio(row.planned_seconds / _HOUR, row.deliveries, 2),
            average_trip_hours=_ratio(row.trip_seconds / _HOUR, row.trips, 2),
            stops_per_trip=_ratio(row.stops, row.trips, 2),
            prolonged_stops=int(row.prolonged),
        )

    async def _routes_activity(self, window: Window) -> RouteActivity:
        return self._route_figures(await self._routes.totals(window), 1)

    async def route_rows(self, context: Context, limit: int) -> tuple[list[RoutePerformance], int]:
        name, descending = sort_order(context.query.sort, ROUTE_SORTS, "name")
        rows, total = await self._routes.performance(
            context.window(),
            sort=name,
            descending=descending,
            limit=limit,
            offset=context.query.offset,
            minimum=self._minimum,
        )
        return [
            RoutePerformance(
                route=RouteRef(id=route.id, name=route.name, is_active=route.is_active),
                activity=self._route_figures(row, self._minimum),
            )
            for route, row in rows
        ], total

    async def _route_analytics(self, context: Context) -> RouteAnalytics:
        query = context.query
        routes, total = await self.route_rows(context, query.page_size)
        hotspots = await self._routes.hotspots(context.window(), limit=HOTSPOTS)
        return RouteAnalytics(
            **self._about(context),
            **await self._both(context, self._routes_activity),
            routes=build_page(routes, total, query.page, query.page_size),
            hotspots=[
                Hotspot(
                    kind=kind,
                    latitude=float(row[0]),
                    longitude=float(row[1]),
                    count=row[2],
                    vehicles=row[3],
                )
                for kind, row in hotspots
            ],
        )

    # -- overview and trends ---------------------------------------------------------

    async def _headline(self, window: Window) -> dict[str, float | None]:
        fleet = await self._fleet_activity(window)
        shipments = await self._outcomes(window)
        _, delivering = await self._drivers.totals(window)
        deviations = await self._routes.deviations_by_bucket(window, [window.start])
        return {
            "shipments_created": shipments.created,
            "shipments_delivered": shipments.delivered,
            "shipments_cancelled": shipments.cancelled,
            "success_rate": shipments.success_rate.value,
            "on_time_rate": shipments.on_time_rate.value,
            "kept_rate": shipments.due.kept_rate.value,
            "average_hours_to_delivery": shipments.hours_to_delivery.mean,
            "became_delayed": shipments.became_delayed,
            "vehicles_used": fleet.vehicles_used,
            "active_vehicle_rate": fleet.active_vehicle_rate.value,
            "utilization_rate": fleet.utilization_rate.value,
            "trips": fleet.trips_completed,
            "distance_km": fleet.distance_km,
            "operating_hours": fleet.operating_hours,
            "prolonged_stops": fleet.prolonged_stops,
            "route_deviations": sum(deviations.values()),
            "drivers_with_deliveries": delivering,
        }

    async def _overview(self, context: Context) -> Overview:
        current = await self._headline(context.window())
        previous = await self._headline(context.window(context.period.previous()))
        return Overview(
            **self._about(context),
            fleet=await self._fleet_now(context),
            shipments=await self._shipments_now(context),
            drivers=await self._drivers_now(context),
            kpis={name: Change.of(value, previous[name]) for name, value in current.items()},
        )

    async def _points(self, context: Context, period: Period) -> list[TrendPoint]:
        window = context.window(period)
        buckets = period.buckets(context.query.interval)
        starts = [bucket.start for bucket in buckets]
        created = await self._shipments.created_by_bucket(window, starts)
        cancelled = await self._shipments.cancelled_by_bucket(window, starts)
        # A driver's trend blames the driver no more than the totals do.
        deliveries = self._drivers if window.filters.driver_id else self._shipments
        delivered = (
            await deliveries.deliveries_by_bucket(window, starts)
            if isinstance(deliveries, DriverAnalyticsRepository)
            else await deliveries.delivered_by_bucket(window, starts)
        )
        delayed = await self._shipments.delay_events_by_bucket(window, starts, [EventType.DELAYED])
        trips = await self._fleet.trips_by_bucket(window, starts)
        stops = await self._fleet.prolonged_stops(window, starts)
        deviations = await self._routes.deviations_by_bucket(window, starts)
        in_service, steps = 0, dict(await self._fleet.service_changes(window, starts))
        points = []
        for index, bucket in enumerate(buckets, start=1):
            in_service += steps.get(index, 0)
            total, on_time, late, drivers = delivered.get(index, (0, 0, 0, 0))
            used, completed, metres, busy = trips.get(index, (0, 0, 0.0, 0.0))
            points.append(
                TrendPoint(
                    first_day=bucket.first_day,
                    last_day=bucket.last_day,
                    is_complete=bucket.end <= context.now,
                    shipments_created=created.get(index, 0),
                    shipments_delivered=total,
                    shipments_cancelled=cancelled.get(index, 0),
                    delivered_on_time=on_time,
                    delivered_late=late,
                    on_time_rate=Rate.of(on_time, on_time + late),
                    became_delayed=delayed.get((index, EventType.DELAYED), 0),
                    vehicles_in_service=in_service,
                    vehicles_used=used,
                    active_vehicle_rate=Rate.of(used, in_service),
                    trips=completed,
                    distance_km=round(metres / 1000, 1),
                    operating_hours=round(busy / _HOUR, 2),
                    drivers_delivering=drivers,
                    route_deviations=deviations.get(index, 0),
                    prolonged_stops=stops.get(index, 0),
                )
            )
        return points

    async def _trends(self, context: Context) -> Trends:
        previous = context.period.previous() if context.query.compare else None
        return Trends(
            **self._about(context),
            interval=context.query.interval.value,
            points=await self._points(context, context.period),
            previous=None if previous is None else await self._points(context, previous),
        )

    # -- one vehicle, driver or shipment ---------------------------------------------

    async def _vehicle_report(self, context: Context) -> VehicleReport:
        assert context.query.vehicle_id is not None
        vehicle: Vehicle | None = await self._fleet.vehicle(
            self._organization_id, context.query.vehicle_id
        )
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        state, last_seen = await self._fleet.state_of_one(context.window(), context.stale_after)
        return VehicleReport(
            **self._about(context),
            vehicle=VehicleRef.model_validate(vehicle, from_attributes=True),
            state=state,
            last_position_at=last_seen,
            **await self._both(context, self._fleet_activity),
            deliveries=await self._outcomes(context.window()),
            trend=await self._points(context, context.period),
        )

    async def _driver_report(self, context: Context) -> DriverReport:
        driver_id = context.query.driver_id
        assert driver_id is not None
        driver: Driver | None = await self._drivers.driver(self._organization_id, driver_id)
        if driver is None:
            raise NotFoundError("Driver not found.")

        async def activity(window: Window) -> DriverActivity:
            row, _ = await self._drivers.totals(window)
            return DriverActivity(**self._driver_figures(row, self._minimum))

        return DriverReport(
            **self._about(context),
            driver=self._driver_ref(context, driver),
            is_assigned=driver.status is DriverStatus.ACTIVE
            and await self._drivers.is_assigned(self._organization_id, driver_id),
            **await self._both(context, activity),
            trend=await self._points(context, context.period),
        )

    async def _shipment_report(self, shipment_id: UUID) -> ShipmentReport:
        repository, now = self._shipments, self._clock()
        shipment = await repository.shipment(self._organization_id, shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")
        history = await repository.history(shipment)
        journey = await repository.journey(shipment)
        eta_error = await repository.eta_error_seconds(shipment)
        deadline, delivered = delivery_window(shipment).deadline, shipment.delivered_at
        measured_at = now if shipment.status not in _CLOSED else delivered
        departures = [
            step.changed_at
            for step in history
            if step.to_status == ShipmentStatus.IN_TRANSIT.value
            and delivered is not None
            and step.changed_at <= delivered
        ]
        # Every step starts where the one before ended, from creation to today.
        states = [ShipmentStatus.CREATED.value, *(step.to_status for step in history)]
        complete = states[-1] == shipment.status.value and all(
            step.from_status == before for step, before in zip(history, states, strict=False)
        )
        return ShipmentReport(
            generated_at=now,
            shipment_id=shipment.id,
            reference=shipment.reference,
            status=shipment.status,
            created_at=shipment.created_at,
            deadline=deadline,
            delivered_at=delivered,
            minutes_past_deadline=_between(deadline, measured_at, 60),
            delay_status=await repository.delay_status(shipment),
            hours_to_delivery=_between(shipment.created_at, delivered, _HOUR),
            planned_hours=_between(shipment.created_at, deadline, _HOUR),
            transit_hours=_between(departures[-1], delivered, _HOUR) if departures else None,
            history=[ShipmentStep.model_validate(step, from_attributes=True) for step in history],
            history_is_complete=complete,
            legs=[
                ShipmentLeg.model_validate(leg, from_attributes=True)
                for leg in await repository.legs(shipment)
            ],
            trips=int(journey["trips"]),
            distance_km=round(journey["distance_m"] / 1000, 1),
            stops=int(journey["stops"]),
            prolonged_stops=int(journey["prolonged_stops"]),
            route_deviations=int(journey["route_deviations"]),
            eta_updates=int(journey["eta_updates"]),
            eta_error_minutes=None if eta_error is None else round(eta_error / 60, 1),
        )


_CLOSED = (ShipmentStatus.DELIVERED, ShipmentStatus.CANCELLED)


def _between(start: datetime | None, end: datetime | None, unit: float) -> float | None:
    if start is None or end is None:
        return None
    return round((end - start).total_seconds() / unit, 2 if unit == _HOUR else 1)
