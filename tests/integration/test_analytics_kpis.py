"""Every key figure against numbers worked out by hand (see ``analytics_support``)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import date, timedelta
from typing import Any

import pytest
import pytest_asyncio

from app.models.enums import DelayStatus, LicenseStatus, ShipmentStatus, VehicleStatus
from app.schemas.analytics import DataStatus, HotspotKind, Rate, VehicleState
from app.security.permissions import OrganizationRole
from app.security.tenancy import tenant_scope
from app.services.analytics.periods import Interval
from app.services.analytics.service import AnalyticsQuery, AnalyticsService
from tests.integration.analytics_support import (
    FIRST_DAY,
    LAST_DAY,
    NOW,
    World,
    at,
    build_world,
)
from tests.integration.tenancy_support import TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


class Analytics:
    """The service as a request sees it: one organization, one transaction each."""

    def __init__(self, tenants: TenancyHarness, world: World) -> None:
        self.tenants, self.world = tenants, world

    async def ask(self, what: str, *args: Any, **query: Any) -> Any:
        query = {"date_from": FIRST_DAY, "date_to": LAST_DAY, "min_sample": 1, **query}
        minimum = query.pop("min_sample")
        settings = self.tenants.settings.model_copy(update={"analytics_min_sample_size": minimum})
        async with self.tenants.factory() as session:
            with tenant_scope(self.world.organization_id):
                service = AnalyticsService(
                    session, settings, self.world.organization_id, clock=lambda: NOW
                )
                return await getattr(service, what)(*args, AnalyticsQuery(**query))


@pytest_asyncio.fixture
async def analytics(tenants: TenancyHarness) -> AsyncIterator[Analytics]:
    """The world, and the same one again in another organization: it must not count."""
    for _ in range(2):
        world = build_world(await tenants.organization())
        await world.save(tenants.factory)
    yield Analytics(tenants, world)


def counts(rate: Rate) -> tuple[float, float]:
    return rate.numerator, rate.denominator


async def test_the_fleet_now(analytics: Analytics) -> None:
    now = (await analytics.ask("fleet")).now
    assert (now.total, now.active, now.in_maintenance, now.deactivated) == (5, 3, 0, 2)
    assert (now.gps_fresh, now.gps_stale, now.gps_never_reported) == (1, 1, 1)
    # Inactive, silent and standing still are three different things.
    assert {state: count for state, count in now.states.items() if count} == {
        VehicleState.OUT_OF_SERVICE: 2,
        VehicleState.STOPPED_ON_DELIVERY: 1,
        VehicleState.GPS_STALE: 1,
        VehicleState.NEVER_REPORTED: 1,
    }
    assert (now.maintenance_due, now.maintenance_overdue) == (1, 1)


async def test_fleet_utilization_in_a_week(analytics: Analytics) -> None:
    week = (await analytics.ask("fleet")).current
    # V3 left service on Thursday; V4 came later and V5 had left before.
    assert (week.vehicles_in_service, week.vehicles_used, week.vehicles_unused) == (3, 2, 1)
    assert counts(week.active_vehicle_rate) == (2, 3)
    assert week.utilization_rate.value == round(7 / 408, 4)
    assert counts(week.utilization_rate) == (7, 408)
    assert (week.trips_completed, week.trips_unfinished) == (3, 1)
    assert (week.distance_km, week.operating_hours) == (350, 7)
    # 10 + 30 minutes; not the parking after T1, nor the stop across a GPS gap.
    assert (week.stopped_hours, week.stops_not_observed) == (0.67, 1)
    assert week.prolonged_stops == 1
    assert week.maintenance_completed == 1


async def test_the_previous_period_is_the_week_before(analytics: Analytics) -> None:
    report = await analytics.ask("fleet", compare=True)
    before = report.previous
    assert (before.vehicles_in_service, before.vehicles_used) == (3, 1)
    assert (before.trips_completed, before.distance_km) == (1, 40)
    assert (await analytics.ask("fleet")).previous is None


async def test_vehicle_performance_and_the_underused_ones(analytics: Analytics) -> None:
    page = (await analytics.ask("fleet", sort="-distance")).vehicles
    assert [row.vehicle.registration_number for row in page.items] == ["V2", "V1", "V3"]
    best, second, unused = page.items
    assert (best.distance_km, best.trips, best.active_days) == (200, 1, 2)
    assert (second.operating_hours, second.stopped_hours, second.active_days) == (3, 0.17, 2)
    assert counts(second.utilization_rate) == (3, 168)
    assert (unused.in_service_hours, unused.trips, unused.utilization_rate.value) == (72, 0, 0)

    low = (await analytics.ask("fleet", utilization_below=0.01)).vehicles
    assert [row.vehicle.registration_number for row in low.items] == ["V3"]
    pages = [
        (await analytics.ask("fleet", page=page, page_size=2, sort="registration")).vehicles
        for page in (1, 2)
    ]
    assert [[row.vehicle.registration_number for row in p.items] for p in pages] == [
        ["V1", "V2"],
        ["V3"],
    ]
    assert pages[0].total == 3 and pages[0].pages == 2


async def test_fleet_filters(analytics: Analytics) -> None:
    truck = await analytics.ask("fleet", vehicle_type="truck")
    assert (truck.now.total, truck.current.distance_km) == (1, 200)
    one = await analytics.ask("fleet", vehicle_id=analytics.world["V1"])
    assert (one.current.vehicles_in_service, one.current.distance_km) == (1, 150)
    deactivated = await analytics.ask("fleet", vehicle_status=VehicleStatus.INACTIVE)
    assert (deactivated.now.total, deactivated.current.vehicles_in_service) == (2, 1)
    # D1 drove V1 all along and had V2 on Tuesday, but not during its trip.
    driven = await analytics.ask("fleet", driver_id=analytics.world["D1"])
    assert driven.current.distance_km == 150
    assert driven.current.vehicles_in_service == 2


async def test_shipments_now(analytics: Analytics) -> None:
    now = (await analytics.ask("shipments")).now
    assert now.total == 9
    assert now.by_status == {
        ShipmentStatus.CREATED: 1,
        ShipmentStatus.ASSIGNED: 0,
        ShipmentStatus.IN_TRANSIT: 1,
        ShipmentStatus.DELIVERED: 5,
        ShipmentStatus.CANCELLED: 2,
    }
    assert (now.open, now.open_past_deadline) == (2, 1)
    # S1 is delivered, so its row says nothing about open shipments.
    assert {k: v for k, v in now.open_by_delay_status.items() if v} == {
        DelayStatus.UNKNOWN: 1,
        DelayStatus.SEVERELY_DELAYED: 1,
    }


async def test_shipment_outcomes_in_a_week(analytics: Analytics) -> None:
    report = await analytics.ask("shipments")
    week = report.current
    assert (week.created, week.delivered, week.cancelled) == (6, 4, 1)
    # Open shipments are neither successes nor hidden: they are in `due`.
    assert counts(week.success_rate) == (4, 5)
    assert (week.on_time, week.late, week.delivered_without_deadline) == (1, 2, 1)
    assert counts(week.on_time_rate) == (1, 3)
    # S9 was cancelled, nobody knows when: it is in no period and says so.
    assert report.cancellations_without_date == 1

    due = week.due
    assert (due.due, due.delivered_on_time, due.delivered_late) == (5, 1, 2)
    assert (due.overdue, due.cancelled, due.not_yet_due) == (1, 1, 0)
    assert counts(due.kept_rate) == (1, 4)


async def test_durations_and_delays(analytics: Analytics) -> None:
    week = (await analytics.ask("shipments")).current
    # Creation to delivery: 25.75, 25.5, 28 and 24 hours.
    assert week.hours_to_delivery.sample == 4
    assert week.hours_to_delivery.mean == 25.8 and week.hours_to_delivery.median == 25.6
    # Planned: 26, 25 and 26 hours; S4 had no deadline.
    assert (week.planned_hours.sample, week.planned_hours.mean) == (3, 25.7)
    # Transit: 1.75, 1.5, 4 and 4 hours.
    assert (week.transit_hours.sample, week.transit_hours.mean) == (4, 2.8)
    # 15 minutes early, 30 and 120 late.
    past = week.minutes_past_deadline
    assert (past.sample, past.mean, past.median) == (3, 45, 30)
    bands = {band.label: band.shipments for band in week.delay_distribution if band.shipments}
    assert bands == {"on time": 1, "15 to 60 min late": 1, "1 to 4 h late": 1}
    assert sum(band.shipments for band in week.delay_distribution) == 3


async def test_eta_accuracy_uses_the_announcement_an_hour_before(analytics: Analytics) -> None:
    eta = (await analytics.ask("shipments")).current.eta_accuracy
    # S1 5 and S2 30 minutes late; S3's was withdrawn, S4 never had one.
    assert eta.horizon_minutes == 60
    assert (eta.absolute_error_minutes.sample, eta.absolute_error_minutes.mean) == (2, 17.5)
    assert eta.bias_minutes == 17.5
    assert counts(eta.within_15_minutes) == (1, 2)
    assert counts(eta.within_30_minutes) == (2, 2)


async def test_delay_events_count_shipments_not_events(analytics: Analytics) -> None:
    week = (await analytics.ask("shipments")).current
    assert (week.became_at_risk, week.became_delayed, week.became_severely_delayed) == (1, 2, 1)
    assert {(t.from_status, t.to_status): t.count for t in week.transitions} == {
        ("assigned", "in_transit"): 5,
        ("in_transit", "delivered"): 4,
        ("created", "cancelled"): 1,
    }


async def test_shipment_filters(analytics: Analytics) -> None:
    world = analytics.world
    by_vehicle = (await analytics.ask("shipments", vehicle_id=world["V1"])).current
    assert (by_vehicle.delivered, by_vehicle.on_time) == (2, 1)
    # S3 changed hands: it belongs to whoever had it last.
    assert (await analytics.ask("shipments", driver_id=world["D1"])).current.delivered == 2
    assert (await analytics.ask("shipments", driver_id=world["D2"])).current.delivered == 2
    by_route = (await analytics.ask("shipments", route_id=world["R1"])).current
    assert (by_route.delivered, by_route.late) == (2, 1)
    assert (await analytics.ask("shipments", vehicle_type="truck")).current.delivered == 2


async def test_drivers_now(analytics: Analytics) -> None:
    now = (await analytics.ask("drivers")).now
    assert (now.total, now.active, now.inactive, now.available) == (3, 2, 1, 1)
    assert (now.assigned, now.unassigned) == (1, 1)
    # Only active drivers: an expired licence of somebody who left needs no action.
    assert {k: v for k, v in now.licenses.items() if v} == {
        LicenseStatus.EXPIRING: 1,
        LicenseStatus.UNKNOWN: 1,
    }


async def test_driver_performance_blames_nobody_for_a_shared_delivery(
    analytics: Analytics,
) -> None:
    report = await analytics.ask("drivers", sort="name")
    assert (report.current.deliveries, report.current.drivers_with_deliveries) == (4, 2)
    assert counts(report.current.on_time_rate) == (1, 2)
    first, second, third = report.drivers.items
    assert first.driver.full_name == "Driver D1"
    assert (first.activity.deliveries, first.activity.on_time, first.activity.late) == (2, 1, 1)
    assert first.activity.average_minutes_late == 30
    assert (first.activity.trips, first.activity.distance_km) == (2, 150)
    assert (first.activity.assignments, first.activity.not_attributable) == (4, 0)
    # S3 was started by D1, S4 had no deadline: neither says anything about D2.
    assert (second.activity.deliveries, second.activity.not_attributable) == (2, 2)
    assert second.activity.on_time_rate.status is DataStatus.INSUFFICIENT_DATA
    assert (second.activity.trips, second.activity.distance_km) == (1, 200)
    assert third.activity.deliveries == 0 and third.driver.license_status == "expired"


async def test_small_samples_give_no_rate(analytics: Analytics) -> None:
    report = await analytics.ask("drivers", sort="name", min_sample=5)
    rate = report.drivers.items[0].activity.on_time_rate
    assert (rate.value, counts(rate)) == (None, (1, 2))
    assert rate.status is DataStatus.INSUFFICIENT_DATA
    # The organization as a whole is not compared with anybody.
    assert report.current.on_time_rate.value == 0.5


async def test_route_performance(analytics: Analytics) -> None:
    report = await analytics.ask("routes", sort="name")
    first, second = report.routes.items
    assert (first.route.name, second.route.name) == ("R1", "R2")
    one, two = first.activity, second.activity
    assert (one.shipments_planned, one.deliveries, one.on_time, one.late) == (2, 2, 1, 1)
    assert counts(one.on_time_rate) == (1, 2)
    assert (one.deviations, one.shipments_deviated, one.average_deviation_meters) == (1, 1, 800)
    assert (one.planned_trip_hours, one.average_trip_hours) == (1.5, 1.5)
    assert (one.stops_per_trip, one.prolonged_stops) == (0.5, 0)
    assert (two.deviations, two.shipments_deviated) == (2, 1)
    assert (two.average_deviation_meters, two.largest_deviation_meters) == (400, 500)
    assert (two.average_minutes_late, two.average_trip_hours) == (120, 4)
    assert (two.stops_per_trip, two.prolonged_stops) == (2, 1)
    assert (report.current.deliveries, report.current.deviations) == (3, 3)
    delayed = (await analytics.ask("routes", sort="on_time_rate")).routes.items
    assert delayed[0].route.name == "R2"


async def test_hotspots_need_repetition(analytics: Analytics) -> None:
    (spot,) = (await analytics.ask("routes")).hotspots
    assert spot.kind is HotspotKind.ROUTE_DEVIATION
    assert (spot.count, spot.vehicles, spot.latitude, spot.longitude) == (3, 2, 52.6, 13.5)


async def test_trends_by_day(analytics: Analytics) -> None:
    points = (await analytics.ask("trends", interval=Interval.DAY)).points
    assert [point.first_day for point in points] == [date(2026, 3, day) for day in range(2, 9)]
    assert [point.shipments_created for point in points] == [1, 2, 2, 0, 0, 0, 1]
    assert [point.shipments_delivered for point in points] == [1, 1, 1, 1, 0, 0, 0]
    assert [point.shipments_cancelled for point in points] == [0, 0, 0, 1, 0, 0, 0]
    assert [point.delivered_late for point in points] == [0, 1, 1, 0, 0, 0, 0]
    assert [point.on_time_rate.value for point in points] == [1, 0, 0, None, None, None, None]
    assert [point.became_delayed for point in points] == [0, 1, 1, 0, 0, 0, 0]
    assert [point.vehicles_in_service for point in points] == [3, 3, 3, 2, 2, 2, 2]
    assert [point.vehicles_used for point in points] == [1, 1, 1, 0, 1, 0, 0]
    assert [point.distance_km for point in points] == [100, 50, 200, 0, 0, 0, 0]
    assert [point.drivers_delivering for point in points] == [1, 1, 1, 1, 0, 0, 0]
    assert [point.route_deviations for point in points] == [0, 1, 2, 0, 0, 0, 0]
    assert [point.prolonged_stops for point in points] == [0, 0, 1, 0, 0, 0, 0]


@pytest.mark.parametrize("interval", list(Interval))
async def test_trend_totals_equal_the_period(analytics: Analytics, interval: Interval) -> None:
    span = {"date_from": date(2026, 2, 1), "date_to": date(2026, 3, 10)}
    points = (await analytics.ask("trends", interval=interval, **span)).points
    whole = (await analytics.ask("shipments", **span)).current
    fleet = (await analytics.ask("fleet", **span)).current
    assert sum(point.shipments_created for point in points) == whole.created
    assert sum(point.shipments_delivered for point in points) == whole.delivered == 5
    assert sum(point.delivered_on_time for point in points) == whole.on_time
    assert sum(point.distance_km for point in points) == fleet.distance_km == 390
    assert max(point.vehicles_in_service for point in points) == fleet.vehicles_in_service == 3


async def test_days_follow_the_requested_time_zone(analytics: Analytics) -> None:
    """S7 was created on Sunday 23:30 UTC, which is Monday in Berlin."""
    utc = (await analytics.ask("shipments")).current
    berlin = (await analytics.ask("shipments", timezone="Europe/Berlin")).current
    assert (utc.created, berlin.created) == (6, 5)
    points = (await analytics.ask("trends", timezone="Asia/Kolkata")).points
    assert points[0].is_complete


async def test_the_overview_compares_with_the_period_before(analytics: Analytics) -> None:
    overview = await analytics.ask("overview")
    kpis = overview.kpis
    assert (kpis["shipments_delivered"].current, kpis["shipments_delivered"].previous) == (4, 1)
    assert kpis["shipments_delivered"].change_ratio == 3
    assert kpis["on_time_rate"].change == round(1 / 3 - 1, 4)
    assert kpis["distance_km"].previous == 40
    assert overview.fleet.total == 5 and overview.drivers.total == 3


async def test_an_empty_organization_has_no_rates(tenants: TenancyHarness) -> None:
    empty = Analytics(tenants, World(await tenants.organization()))
    overview = await empty.ask("overview")
    assert overview.fleet.total == overview.shipments.total == 0
    assert overview.kpis["on_time_rate"].current is None
    assert overview.kpis["shipments_delivered"].current == 0
    shipments = (await empty.ask("shipments")).current
    assert shipments.success_rate.status is DataStatus.INSUFFICIENT_DATA
    assert shipments.hours_to_delivery.mean is None
    assert (await empty.ask("fleet")).vehicles.items == []
    assert (await empty.ask("routes")).hotspots == []
    assert len((await empty.ask("trends")).points) == 7


async def test_status_history_not_the_current_status_decides(analytics: Analytics) -> None:
    """V3 is deactivated today, but it was in service in February; V4 did not exist."""
    span = {"date_from": date(2026, 2, 2), "date_to": date(2026, 2, 8)}
    february = (await analytics.ask("fleet", **span)).current
    assert february.vehicles_in_service == 3
    assert february.utilization_rate.denominator == 3 * 168
    january = {"date_from": date(2026, 1, 5), "date_to": date(2026, 1, 11)}
    assert (await analytics.ask("fleet", **january)).current.vehicles_in_service == 4


async def test_a_running_period_counts_only_elapsed_time(analytics: Analytics) -> None:
    today = NOW.date()
    report = await analytics.ask(
        "fleet", date_from=today, date_to=today, vehicle_id=analytics.world["V1"]
    )
    assert report.period.is_complete is False
    assert report.current.utilization_rate.denominator == 12  # it is noon


async def test_one_vehicle(analytics: Analytics) -> None:
    report = await analytics.ask("vehicle", analytics.world["V2"], compare=True)
    assert report.vehicle.registration_number == "V2"
    assert report.state is VehicleState.GPS_STALE
    assert report.last_position_at == NOW - timedelta(days=1)
    assert (report.current.distance_km, report.previous.distance_km) == (200, 0)
    assert (report.deliveries.delivered, report.deliveries.late) == (2, 1)
    assert sum(point.distance_km for point in report.trend) == 200


async def test_one_driver(analytics: Analytics) -> None:
    report = await analytics.ask("driver", analytics.world["D1"], compare=True)
    assert report.is_assigned and report.driver.license_status is LicenseStatus.EXPIRING
    assert (report.current.deliveries, report.current.distance_km) == (2, 150)
    assert (report.previous.deliveries, report.previous.distance_km) == (1, 40)
    assert sum(point.shipments_delivered for point in report.trend) == 2


async def test_one_shipment(analytics: Analytics) -> None:
    world = analytics.world
    late = await analytics.ask("shipment", world["S2"])
    assert (late.minutes_past_deadline, late.eta_error_minutes) == (30, 30)
    assert (late.hours_to_delivery, late.planned_hours, late.transit_hours) == (25.5, 25, 1.5)
    assert [step.to_status for step in late.history] == ["in_transit", "delivered"]
    assert late.history_is_complete is False, "the assignment itself was not recorded"
    assert (late.trips, late.distance_km, late.route_deviations) == (1, 50, 1)
    shared = await analytics.ask("shipment", world["S3"])
    assert [leg.driver_id for leg in shared.legs] == [world["D1"], world["D2"]]
    assert (shared.stops, shared.prolonged_stops, shared.eta_error_minutes) == (2, 1, None)
    # Open and overdue: measured until now.
    running = await analytics.ask("shipment", world["S6"])
    assert running.minutes_past_deadline == 13 * 24 * 60
    assert running.hours_to_delivery is None and running.legs[0].assigned_at == at(6, 7)


async def test_names_of_the_roles_that_may_read_analytics() -> None:
    from app.security.permissions import ORGANIZATION_ROLE_PERMISSIONS, Permission

    assert all(
        Permission.ANALYTICS_READ in ORGANIZATION_ROLE_PERMISSIONS[role]
        for role in OrganizationRole
    )
    managers = {
        role
        for role in OrganizationRole
        if Permission.REPORT_MANAGE in ORGANIZATION_ROLE_PERMISSIONS[role]
    }
    assert managers == {
        OrganizationRole.OWNER,
        OrganizationRole.ADMIN,
        OrganizationRole.FLEET_MANAGER,
    }


# -- cases that the shared week does not contain -----------------------------------


async def test_route_figures_follow_the_vehicle_and_driver_filters(analytics: Analytics) -> None:
    def figures(report: Any) -> list[tuple[int, int, int]]:
        return [
            (row.activity.shipments_planned, row.activity.deliveries, row.activity.deviations)
            for row in report.routes.items
        ]

    assert figures(await analytics.ask("routes")) == [(2, 2, 1), (1, 1, 2)]
    vehicle = await analytics.ask("routes", vehicle_id=analytics.world["V1"])
    assert figures(vehicle) == [(2, 2, 1), (0, 0, 0)]
    assert (vehicle.current.deliveries, vehicle.current.deviations) == (2, 1)
    assert vehicle.hotspots == []  # one deviation is no pattern
    driver = await analytics.ask("routes", driver_id=analytics.world["D2"])
    assert figures(driver) == [(0, 0, 0), (1, 1, 2)]
    trucks = await analytics.ask("routes", vehicle_type="truck")
    assert figures(trucks) == [(0, 0, 0), (1, 1, 2)]


async def test_a_stop_counts_until_the_trip_ends(analytics: Analytics) -> None:
    world, before = analytics.world, (await analytics.ask("fleet")).current.stopped_hours
    world.trip("T5", "V1", at(7, 8), at(7, 9), 10)
    world.stop("V1", "T5", at(7, 8, 30), at(7, 12))
    await world.save(analytics.tenants.factory)
    after = (await analytics.ask("fleet")).current.stopped_hours
    assert (before, after) == (0.67, 1.17)


async def test_a_vehicle_back_on_the_same_day_is_counted_once(analytics: Analytics) -> None:
    world = analytics.world
    world.vehicle("V6", at(1, month=1))
    world.change("V6", "active", "inactive", at(4, 10))
    world.change("V6", "inactive", "active", at(4, 15))
    await world.save(analytics.tenants.factory)
    points = (await analytics.ask("trends")).points
    assert [point.vehicles_in_service for point in points] == [4, 4, 4, 3, 3, 3, 3]
    report = await analytics.ask("fleet")
    assert report.current.vehicles_in_service == 4
    assert report.current.utilization_rate.denominator == 408 + 168 - 5


async def test_a_shipment_handed_over_too_late_is_not_the_drivers_fault(
    analytics: Analytics,
) -> None:
    world = analytics.world
    world.shipment("S10", at(5, 6), ShipmentStatus.DELIVERED, delivered=at(6, 12), latest=at(6, 9))
    world.assign("S10", "V1", "D1", at(6, 10), at(6, 13))
    await world.save(analytics.tenants.factory)
    first = (await analytics.ask("drivers", sort="name")).drivers.items[0].activity
    assert (first.deliveries, first.on_time, first.late, first.not_attributable) == (3, 1, 1, 1)
