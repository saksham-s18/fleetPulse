"""Unit tests for the route-deviation baseline and configuration (no I/O)."""

import math

import pytest

from app.models.enums import ShipmentStatus
from app.models.shipment import Shipment
from app.services.geometry import EARTH_RADIUS_METERS, haversine_meters
from app.services.route_deviation import (
    RouteBaseline,
    RouteDeviationConfig,
    baseline_from_shipment,
)


def shipment(origin: object, destination: object, status: ShipmentStatus) -> Shipment:
    return Shipment(
        reference="SHP-UNIT",
        origin=origin,
        destination=destination,
        status=status,
    )


def test_baseline_reads_coordinates_and_transit_state() -> None:
    baseline = baseline_from_shipment(
        shipment(
            {"name": "A", "latitude": 52.52, "longitude": 13.405},
            {"city": "B", "latitude": 53.551, "longitude": 9.993},  # extra keys are ignored
            ShipmentStatus.IN_TRANSIT,
        )
    )

    assert baseline is not None
    assert baseline.origin == (52.52, 13.405) and baseline.destination == (53.551, 9.993)
    assert baseline.in_transit is True


@pytest.mark.parametrize(
    "status", [ShipmentStatus.CREATED, ShipmentStatus.ASSIGNED, ShipmentStatus.DELIVERED]
)
def test_only_in_transit_shipments_are_in_transit(status: ShipmentStatus) -> None:
    baseline = baseline_from_shipment(
        shipment({"latitude": 1, "longitude": 2}, {"latitude": 3, "longitude": 4}, status)
    )
    assert baseline is not None and baseline.in_transit is False


@pytest.mark.parametrize(
    "bad",
    [
        {},
        {"latitude": 1},
        {"latitude": "1", "longitude": "2"},
        {"latitude": True, "longitude": False},
        {"latitude": 91, "longitude": 0},
        {"latitude": 0, "longitude": -181},
        {"latitude": None, "longitude": 5},
        "not a dict",
        None,
    ],
)
def test_unusable_origins_and_destinations_give_no_baseline(bad: object) -> None:
    good = {"latitude": 10.0, "longitude": 10.0}
    assert baseline_from_shipment(shipment(bad, good, ShipmentStatus.IN_TRANSIT)) is None
    assert baseline_from_shipment(shipment(good, bad, ShipmentStatus.IN_TRANSIT)) is None


def test_deviation_is_the_distance_to_the_origin_destination_segment() -> None:
    baseline = RouteBaseline((0.0, 0.0), (0.0, 1.0), in_transit=True)
    side = math.radians(0.01) * EARTH_RADIUS_METERS

    assert baseline.deviation_meters((0.0, 0.5)) == pytest.approx(0.0, abs=1e-6)
    assert baseline.deviation_meters((0.01, 0.5)) == pytest.approx(side, abs=0.01)
    # Beyond the destination the vehicle is measured from the destination itself.
    assert baseline.deviation_meters((0.0, 1.01)) == pytest.approx(
        haversine_meters((0.0, 1.01), (0.0, 1.0)), abs=0.01
    )


def test_config_defaults_and_validation() -> None:
    config = RouteDeviationConfig()
    assert (config.threshold_meters, config.min_consecutive_events, config.clear_ratio) == (
        2000.0,
        3,
        0.8,
    )
    for kwargs in (
        {"threshold_meters": 0},
        {"threshold_meters": -1},
        {"min_consecutive_events": 0},
        {"clear_ratio": 0},
        {"clear_ratio": 1.1},
    ):
        with pytest.raises(ValueError):
            RouteDeviationConfig(**kwargs)
    assert RouteDeviationConfig(clear_ratio=1.0).clear_ratio == 1.0  # no hysteresis is allowed
