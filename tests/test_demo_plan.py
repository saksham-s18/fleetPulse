"""The demo fleet on paper: complete, connected, and driven as real vehicles drive."""

from collections import Counter
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from uuid import uuid4

import pytest

from app.schemas.device import DeviceCreate
from app.schemas.driver import DriverCreate
from app.schemas.fleet import MaintenanceCreate
from app.schemas.geofence import GeofenceCreate
from app.schemas.route import RouteCreate
from app.schemas.vehicle import VehicleCreate
from app.services.geometry import haversine_meters
from app.services.intelligence.route_geometry import RouteGeometry
from simulator.demo import fleet
from simulator.demo.journeys import Drive, drives, position_reports

ANCHOR = datetime(2026, 12, 26, 9, 30, tzinfo=UTC)
RUN = "0123abcd"


@pytest.fixture(scope="module")
def plan() -> list[Drive]:
    return drives(ANCHOR)


def test_the_fleet_has_the_size_that_was_asked_for() -> None:
    assert len(fleet.VEHICLES) == 10
    assert len({item.body["vehicle_type"] for item in fleet.VEHICLES}) >= 6
    assert len(fleet.DRIVERS) == 8
    assert len({item.device["serial_number"] for item in fleet.VEHICLES}) == 10
    assert len(fleet.SHIPMENTS) == 20
    assert len(fleet.ROUTES) == 5
    assert all(len(route.stops) >= 3 for route in fleet.ROUTES)
    assert len(fleet.GEOFENCES) == 4


def test_every_state_of_a_shipment_and_of_maintenance_occurs() -> None:
    shipments = Counter(item.outcome for item in fleet.SHIPMENTS)
    assert shipments == {
        "delivered": 11, "in_transit": 5, "assigned": 1, "created": 2, "cancelled": 1,
    }  # fmt: skip
    late = [
        item for item in fleet.SHIPMENTS if item.outcome == "delivered" and item.spare_minutes < 0
    ]
    assert 2 <= len(late) <= 5
    assert {item.outcome for item in fleet.MAINTENANCE} == {
        "completed", "in_progress", "scheduled", "cancelled",
    }  # fmt: skip


def test_the_api_accepts_every_record() -> None:
    for vehicle in fleet.VEHICLES:
        VehicleCreate.model_validate(vehicle.body)
        DeviceCreate.model_validate(vehicle.device)
    for driver in fleet.DRIVERS:
        DriverCreate.model_validate(driver.body(ANCHOR))
        # Reserved for fiction: nobody is called or written to by accident.
        assert driver.body(ANCHOR)["phone"].startswith("+49 30 23125")
        assert driver.body(ANCHOR)["email"].endswith("@example.com")
    for route in fleet.ROUTES:
        RouteCreate.model_validate(route.body)
    for geofence in fleet.GEOFENCES:
        GeofenceCreate.model_validate(geofence.body)
    for work in fleet.MAINTENANCE:
        MaintenanceCreate.model_validate(work.body(ANCHOR))


def test_records_refer_to_records_that_exist() -> None:
    vehicles = {item.key for item in fleet.VEHICLES}
    drivers = {item.key for item in fleet.DRIVERS}
    routes = {item.key for item in fleet.ROUTES}
    for shipment in fleet.SHIPMENTS:
        assert shipment.route in routes
        if shipment.outcome in ("created", "cancelled"):
            assert shipment.vehicle is None and shipment.driver is None
        else:
            assert shipment.vehicle in vehicles and shipment.driver in drivers
    assert {item.vehicle for item in fleet.MAINTENANCE} <= vehicles
    paired = [item.driver for item in fleet.VEHICLES if item.driver]
    assert set(paired) <= drivers and len(paired) == len(set(paired))


def test_nobody_and_nothing_is_in_two_places_at_once(plan: list[Drive]) -> None:
    drivers = {item.reference: item.driver for item in fleet.SHIPMENTS}
    for key in [item.key for item in fleet.VEHICLES]:
        own = [drive for drive in plan if drive.vehicle == key]
        assert all(first.ends < second.starts for first, second in pairwise(own))
    for name in [item.key for item in fleet.DRIVERS]:
        own = [drive for drive in plan if drive.shipment and drivers[drive.shipment] == name]
        own.sort(key=lambda drive: drive.starts)
        assert all(first.ends < second.starts for first, second in pairwise(own))


def test_vehicles_drive_along_their_route_at_believable_speeds(plan: list[Drive]) -> None:
    routes = {item.key: RouteGeometry.from_points(item.path) for item in fleet.ROUTES}
    for drive in plan:
        fixes = [(fix.at, (fix.latitude, fix.longitude)) for fix in drive.fixes]
        assert len(fixes) > 10
        for (before, start), (after, end) in pairwise(fixes):
            hours = (after - before).total_seconds() / 3600
            assert hours > 0
            assert haversine_meters(start, end) / 1000 / hours < 110
        off = [routes[drive.route].project(point).distance_m for _, point in fixes]
        if drive.leaves_route:
            assert sum(distance > 2000 for distance in off) >= 3
            assert max(off[-3:]) < 100, "it is back on the route in the end"
        else:
            assert max(off) < 100


def test_each_vehicle_starts_where_it_was_last_seen(plan: list[Drive]) -> None:
    for key in {drive.vehicle for drive in plan}:
        own = [drive for drive in plan if drive.vehicle == key]
        for first, second in pairwise(own):
            left, found = first.fixes[-1], second.fixes[0]
            assert (
                haversine_meters((left.latitude, left.longitude), (found.latitude, found.longitude))
                < 30
            )


def test_the_past_is_past_and_the_present_ends_now(plan: list[Drive]) -> None:
    assert all(fix.at <= ANCHOR for drive in plan for fix in drive.fixes)
    current = [drive for drive in plan if drive.under_way]
    assert len(current) == 5
    for drive in current:
        assert drive.fixes[-1].at == ANCHOR
        assert drive.fixes[-1].speed_kmph > 5
        route = next(item for item in fleet.ROUTES if item.key == drive.route)
        assert 0.15 < drive.progress_km / route.length_km < 0.85, drive.vehicle


def test_there_is_a_month_of_deliveries(plan: list[Drive]) -> None:
    days = {(ANCHOR - drive.starts).days for drive in plan if drive.shipment}
    assert max(days) >= 20 and len(days) >= 8


def test_reports_are_the_same_every_time_and_unique_to_a_run(plan: list[Drive]) -> None:
    vehicle, shipment = uuid4(), uuid4()
    first = position_reports(plan[0], run=RUN, vehicle_id=vehicle, shipment_id=shipment)
    again = position_reports(drives(ANCHOR)[0], run=RUN, vehicle_id=vehicle, shipment_id=shipment)
    other = position_reports(plan[0], run="ffffffff", vehicle_id=vehicle, shipment_id=shipment)
    assert first == again
    assert len({event.event_id for event in first}) == len(first)
    assert not {event.event_id for event in first} & {event.event_id for event in other}
    assert all(event.shipment_id == shipment for event in first)
    moving = [event for event in first if event.speed_kmph > 5]
    assert all(event.heading is not None for event in moving)


def test_a_seed_takes_minutes_not_hours(plan: list[Drive]) -> None:
    """A device may send two positions a second."""
    per_vehicle = Counter[str]()
    for drive in plan:
        per_vehicle[drive.vehicle] += len(drive.fixes)
    assert max(per_vehicle.values()) / 2 < 5 * 60


def test_the_records_are_older_than_what_happened_to_them(plan: list[Drive]) -> None:
    begin = min(drive.starts for drive in plan)
    assert begin - timedelta(days=5) > ANCHOR - fleet.IN_USE_SINCE
