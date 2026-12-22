"""Unit tests for the intelligence glue that needs no database.

Snapshot persistence, deterministic ids, event payload contracts, settings
mapping, delivery-window validation, route plan schemas and the route-aware
deviation baseline.
"""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.models.enums import DelayStatus, MovementState
from app.schemas.route import RouteCreate, RoutePlan
from app.schemas.shipment import ShipmentCreate, ShipmentRead
from app.services.intelligence import events as ev
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.engine import (
    entity_id,
    snapshot_from_json,
    snapshot_to_json,
)
from app.services.intelligence.movement import MovementSnapshot
from app.services.intelligence.route_geometry import RouteGeometry
from app.services.route_deviation import RouteBaseline

T0 = datetime(2026, 3, 1, 8, 0, tzinfo=UTC)
ENV = ".env.example"


def test_snapshot_round_trips_through_json() -> None:
    snapshot = MovementSnapshot(
        state=MovementState.STOPPED,
        state_since=T0,
        last_event_id=uuid4(),
        last_recorded_at=T0 + timedelta(minutes=5),
        last_point=(52.5, 13.4),
        rest_point=(52.5, 13.4),
        rest_since=T0,
        rest_gap_inferred=True,
        trip_active=True,
        trip_started_at=T0 - timedelta(hours=1),
        trip_distance_m=12_345.6,
        stop_active=True,
        stop_started_at=T0,
        stop_point=(52.5, 13.4),
        speed_kmph=42.0,
        speed_samples=7,
    )
    data = snapshot_to_json(snapshot)
    assert data["v"] == 1
    assert snapshot_from_json(data) == snapshot


def test_snapshot_from_json_tolerates_missing_and_unknown_keys() -> None:
    assert snapshot_from_json(None) == MovementSnapshot()
    restored = snapshot_from_json({"v": 9, "state": "moving", "future_field": 1})
    assert restored.state is MovementState.MOVING
    assert restored.trip_distance_m == 0.0


def test_trip_and_stop_ids_are_deterministic_per_vehicle_and_start() -> None:
    vehicle = uuid4()
    assert entity_id("trip", vehicle, T0) == entity_id("trip", vehicle, T0)
    assert entity_id("trip", vehicle, T0) != entity_id("stop", vehicle, T0)
    assert entity_id("trip", vehicle, T0) != entity_id("trip", uuid4(), T0)
    assert entity_id("trip", vehicle, T0) != entity_id("trip", vehicle, T0 + timedelta(seconds=1))


def test_every_event_type_has_a_payload_schema() -> None:
    assert set(ev.PAYLOADS) == set(ev.EventType)
    for event_type in ev.EventType:
        assert ev.payload_schema(event_type)["type"] == "object"


def test_event_payloads_reject_unknown_fields_and_bad_positions() -> None:
    with pytest.raises(ValidationError):
        ev.Position(latitude=91, longitude=0)
    with pytest.raises(ValidationError):
        ev.TripStarted(
            trip_id=uuid4(),
            started_at=T0,
            position=ev.Position(latitude=1, longitude=2),
            surprise=True,  # type: ignore[call-arg]
        )


def test_delay_events_cover_every_worsening_status() -> None:
    assert set(ev.DELAY_EVENT_BY_STATUS) == {
        DelayStatus.AT_RISK,
        DelayStatus.DELAYED,
        DelayStatus.SEVERELY_DELAYED,
    }


def test_settings_map_onto_engine_configuration() -> None:
    settings = Settings(_env_file=ENV, intelligence_prolonged_stop_seconds=900)
    config = IntelligenceConfig.from_settings(settings)
    assert config.movement.prolonged_stop_seconds == 900
    assert config.eta.default_speed_kmph == settings.intelligence_planning_speed_kmph
    assert config.delay.severe_delay_seconds == settings.intelligence_severe_delay_seconds
    # The plausibility filter never accepts more than ingest considers possible.
    assert config.movement.max_plausible_speed_kmph <= settings.gps_max_speed_kmh


@pytest.mark.parametrize(
    "overrides",
    [
        {"intelligence_stop_min_seconds": 2000},  # >= prolonged stop
        {"intelligence_eta_fresh_seconds": 4000},  # >= stale
        {"intelligence_planning_speed_kmph": 5},  # below the minimum ETA speed
    ],
)
def test_inconsistent_intelligence_settings_fail_at_startup(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError, match="INTELLIGENCE"):
        Settings(_env_file=ENV, **overrides)


def _location(name: str, latitude: float) -> dict[str, object]:
    return {"name": name, "latitude": latitude, "longitude": 13.4}


def test_shipment_delivery_window_must_be_ordered_and_zoned() -> None:
    base = {
        "reference": "W-1",
        "origin": _location("A", 52.5),
        "destination": _location("B", 52.4),
    }
    ok = ShipmentCreate.model_validate(
        {
            **base,
            "earliest_delivery_at": "2026-03-01T08:00:00Z",
            "expected_delivery_at": "2026-03-01T09:00:00Z",
            "latest_delivery_at": "2026-03-01T10:00:00Z",
        }
    )
    assert ok.latest_delivery_at == datetime(2026, 3, 1, 10, tzinfo=UTC)
    with pytest.raises(ValidationError, match="earliest_delivery_at must not be after"):
        ShipmentCreate.model_validate(
            {
                **base,
                "earliest_delivery_at": "2026-03-01T11:00:00Z",
                "latest_delivery_at": "2026-03-01T10:00:00Z",
            }
        )
    with pytest.raises(ValidationError, match="expected_delivery_at must not be after"):
        ShipmentCreate.model_validate(
            {
                **base,
                "expected_delivery_at": "2026-03-01T12:00:00Z",
                "latest_delivery_at": "2026-03-01T10:00:00Z",
            }
        )
    with pytest.raises(ValidationError, match="latest_delivery_at must include a timezone"):
        ShipmentCreate.model_validate({**base, "latest_delivery_at": "2026-03-01T10:00:00"})


def test_shipment_read_exposes_window_and_delivery_time() -> None:
    fields = ShipmentRead.model_fields
    assert {"earliest_delivery_at", "latest_delivery_at", "delivered_at"} <= set(fields)


def test_route_plan_schema_bounds() -> None:
    stop = {"latitude": 52.5, "longitude": 13.4}
    with pytest.raises(ValidationError):
        RoutePlan.model_validate({"stops": [stop]})  # one stop is not a route
    with pytest.raises(ValidationError):
        RoutePlan.model_validate({"stops": [stop, {"latitude": 95, "longitude": 0}]})
    with pytest.raises(ValidationError):
        RouteCreate.model_validate({"name": "   ", "stops": [stop, stop]})
    with pytest.raises(ValidationError):
        RoutePlan.model_validate({"stops": [stop, stop], "extra": 1})
    plan = RoutePlan.model_validate(
        {"stops": [stop, {"latitude": 52.4, "longitude": 13.0}], "geometry": [[52.5, 13.4]] * 2}
    )
    assert plan.geometry is not None and len(plan.geometry) == 2


def test_deviation_baseline_follows_the_planned_path() -> None:
    # A dog-leg route: east, then north. A point on the second leg is far from
    # the straight origin-destination line but on the planned path.
    origin, corner, destination = (52.0, 13.0), (52.0, 14.0), (53.0, 14.0)
    on_second_leg = (52.5, 14.0)
    straight = RouteBaseline(origin, destination, in_transit=True)
    planned = RouteBaseline(
        origin,
        destination,
        in_transit=True,
        path=RouteGeometry.from_points([origin, corner, destination]),
        route_revision_id=uuid4(),
    )
    assert straight.deviation_meters(on_second_leg) > 20_000
    assert planned.deviation_meters(on_second_leg) < 1
    assert planned.route_kind == "planned_route"
    assert straight.route_kind == "straight_line"
