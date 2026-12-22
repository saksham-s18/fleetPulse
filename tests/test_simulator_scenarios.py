"""The demo scenarios reach their documented outcomes (no network, no database).

Each timeline is replayed through the same pure modules the engine uses -
movement state machine, route projection, ETA, delay classification and the
deviation distance - wired the way :mod:`app.services.intelligence.engine`
wires them. End-to-end runs through the real API and workers are covered by
the integration suite; this test keeps the scenario *design* honest.
"""

import itertools
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from app.core.config import Settings
from app.models.enums import DelayStatus, MovementState
from app.schemas.gps import GpsEvent
from app.services.geometry import haversine_meters
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.delay import DeliveryWindow, classify
from app.services.intelligence.eta import EtaInputs, RouteKind, estimate, stabilise
from app.services.intelligence.movement import (
    MovementSnapshot,
    Observation,
    TransitionKind,
    advance,
)
from app.services.intelligence.route_geometry import RouteGeometry
from simulator import scenarios
from simulator.scenario_runner import Manifest, ScenarioRunner, cleanup

CONFIG = IntelligenceConfig.from_settings(Settings(_env_file=None))
SETTINGS = Settings(_env_file=None)
T0 = datetime(2026, 5, 4, 6, 0, tzinfo=UTC)

_EVENT_FOR = {
    TransitionKind.TRIP_STARTED: "vehicle.trip_started",
    TransitionKind.TRIP_COMPLETED: "vehicle.trip_completed",
    TransitionKind.STOP_STARTED: "vehicle.stop_started",
    TransitionKind.PROLONGED_STOP: "vehicle.prolonged_stop",
    TransitionKind.STOP_COMPLETED: "vehicle.stop_completed",
}
_DELAY_EVENT = {
    DelayStatus.AT_RISK: "shipment.at_risk",
    DelayStatus.DELAYED: "shipment.delayed",
    DelayStatus.SEVERELY_DELAYED: "shipment.severely_delayed",
}


@dataclass
class Replay:
    status: DelayStatus = DelayStatus.UNKNOWN
    vehicle_events: list[str] = field(default_factory=list)
    shipment_events: list[str] = field(default_factory=list)
    alerts: set[str] = field(default_factory=set)
    resolved: set[str] = field(default_factory=set)
    snapshot: MovementSnapshot = field(default_factory=MovementSnapshot)
    gap_inferred_stop: bool = False


def replay(journey: scenarios.Journey, *, sweep_at: datetime | None = None) -> Replay:
    route = RouteGeometry.from_points(list(journey.stops))
    planned_duration = route.total_m / (CONFIG.planning_speed_kmph / 3.6)
    window = DeliveryWindow(
        expected=None
        if journey.expected_offset_s is None
        else T0 + timedelta(seconds=journey.expected_offset_s),
        latest=None
        if journey.latest_offset_s is None
        else T0 + timedelta(seconds=journey.latest_offset_s),
    )
    result = Replay()
    eta = None
    along = None
    off_route_streak = 0
    deviating = False
    threshold = SETTINGS.route_deviation_threshold_meters
    for fix in journey.fixes:
        at = T0 + timedelta(seconds=fix.offset_s)
        point = (fix.latitude, fix.longitude)
        step = advance(
            result.snapshot,
            Observation(
                uuid4(),
                at,
                point,
                fix.speed_kmph,
                at_destination=haversine_meters(point, route.destination)
                <= CONFIG.movement.arrival_radius_m,
            ),
            CONFIG.movement,
        )
        result.snapshot = step.snapshot
        for transition in step.transitions:
            result.vehicle_events.append(_EVENT_FOR[transition.kind])
            if transition.kind is TransitionKind.PROLONGED_STOP:
                result.alerts.add("PROLONGED_STOP")
            if transition.kind is TransitionKind.STOP_COMPLETED and "PROLONGED_STOP" in (
                result.alerts
            ):
                result.resolved.add("PROLONGED_STOP")
            if transition.kind is TransitionKind.STOP_STARTED and transition.details.get(
                "gap_inferred"
            ):
                result.gap_inferred_stop = True

        projection = route.project(point, hint_along_m=along)
        along = projection.along_m
        # Route deviation (threshold, consecutive fixes, clear ratio).
        if projection.distance_m > threshold:
            off_route_streak += 1
            if off_route_streak >= SETTINGS.route_deviation_min_consecutive_events and not (
                deviating
            ):
                deviating = True
                result.vehicle_events.append("vehicle.route_deviation")
                result.alerts.add("ROUTE_DEVIATION")
        elif projection.distance_m <= threshold * SETTINGS.route_deviation_clear_ratio:
            off_route_streak = 0
            if deviating:
                deviating = False
                result.vehicle_events.append("vehicle.route_rejoined")
                result.resolved.add("ROUTE_DEVIATION")

        snapshot = result.snapshot
        estimate_ = estimate(
            EtaInputs(
                as_of=at,
                position_at=at,
                remaining_m=projection.remaining_m,
                route_kind=RouteKind.PLANNED,
                planned_distance_m=route.total_m,
                planned_duration_s=planned_duration,
                observed_speed_kmph=snapshot.speed_kmph,
                speed_samples=snapshot.speed_samples,
                movement_state=snapshot.state,
                stopped_since=snapshot.rest_since
                if snapshot.state is MovementState.STOPPED
                else None,
                transit_started_at=snapshot.trip_started_at,
            ),
            CONFIG.eta,
        )
        eta = stabilise(eta, estimate_.eta, CONFIG.eta)
        _classify(result, window, eta, estimate_.confidence, at)

    if sweep_at is not None:
        last = journey.fixes[-1]
        last_at = T0 + timedelta(seconds=last.offset_s)
        point = (last.latitude, last.longitude)
        projection = route.project(point, hint_along_m=along)
        swept = estimate(
            EtaInputs(
                as_of=sweep_at,
                position_at=last_at,
                remaining_m=projection.remaining_m,
                route_kind=RouteKind.PLANNED,
                planned_distance_m=route.total_m,
                planned_duration_s=planned_duration,
                observed_speed_kmph=result.snapshot.speed_kmph,
                speed_samples=result.snapshot.speed_samples,
                movement_state=result.snapshot.state,
            ),
            CONFIG.eta,
        )
        eta = stabilise(eta, swept.eta, CONFIG.eta)
        _classify(result, window, eta, swept.confidence, sweep_at)
    return result


def _classify(result: Replay, window: DeliveryWindow, eta, confidence, at) -> None:  # type: ignore[no-untyped-def]
    assessment = classify(
        as_of=at,
        window=window,
        eta=eta,
        confidence=confidence,
        delivered_at=None,
        previous=result.status,
        config=CONFIG.delay,
    )
    if assessment.status is not result.status and assessment.status in _DELAY_EVENT:
        result.shipment_events.append(_DELAY_EVENT[assessment.status])
        if assessment.status in (DelayStatus.DELAYED, DelayStatus.SEVERELY_DELAYED):
            result.alerts.add("SHIPMENT_DELAY")
    result.status = assessment.status


def _contains_in_order(actual: list[str], expected: Sequence[str]) -> bool:
    iterator = iter(actual)
    return all(any(item == wanted for item in iterator) for wanted in expected)


@pytest.mark.parametrize("name", list(scenarios.NAMES))
def test_every_scenario_reaches_its_documented_outcome(name: str) -> None:
    scenario = scenarios.build(name, seed=7, fleet_size=3)
    for journey in scenario.journeys:
        expectation = journey.expectation
        sweep_at = T0 + timedelta(seconds=journey.span_s) if expectation.needs_monitor else None
        outcome = replay(journey, sweep_at=sweep_at)
        if expectation.delay_status == "delivered":
            # Delivery is an API call; before it the shipment is on time.
            assert outcome.status is DelayStatus.ON_TIME
        elif expectation.delay_status is not None:
            assert outcome.status.value == expectation.delay_status, outcome
        vehicle_events = [
            event for event in expectation.vehicle_events if not event.startswith("vehicle.route")
        ]
        assert _contains_in_order(outcome.vehicle_events, vehicle_events), outcome.vehicle_events
        route_events = [e for e in expectation.vehicle_events if e.startswith("vehicle.route")]
        assert [e for e in outcome.vehicle_events if e.startswith("vehicle.route")] == route_events
        delay_events = [e for e in expectation.shipment_events if e != "shipment.eta.updated"]
        assert _contains_in_order(outcome.shipment_events, tuple(delay_events)), (
            outcome.shipment_events
        )
        open_alerts = outcome.alerts - outcome.resolved
        assert set(expectation.alerts) <= open_alerts, outcome
        assert set(expectation.resolved_alerts) <= outcome.resolved, outcome


def test_gps_recovery_back_dates_the_stop_across_the_gap() -> None:
    (journey,) = scenarios.build("gps_recovery", seed=7).journeys
    assert replay(journey).gap_inferred_stop


def test_gps_interruption_never_invents_a_stop() -> None:
    (journey,) = scenarios.build("gps_interruption", seed=7).journeys
    outcome = replay(journey)
    assert "vehicle.stop_started" not in outcome.vehicle_events
    assert outcome.vehicle_events.count("vehicle.trip_started") == 1


def test_scenarios_are_deterministic_per_seed_and_copy() -> None:
    first = scenarios.build("long_stop", seed=11)
    assert first == scenarios.build("long_stop", seed=11)
    assert first != scenarios.build("long_stop", seed=12)
    assert first != scenarios.build("long_stop", seed=11, copy=1)


def test_timelines_are_physically_plausible_for_ingest() -> None:
    for name in scenarios.NAMES:
        for journey in scenarios.build(name, seed=3, fleet_size=2).journeys:
            fixes = journey.fixes
            assert all(b.offset_s > a.offset_s for a, b in itertools.pairwise(fixes))
            for a, b in itertools.pairwise(fixes):
                meters = haversine_meters((a.latitude, a.longitude), (b.latitude, b.longitude))
                kmph = meters / (b.offset_s - a.offset_s) * 3.6
                assert kmph < SETTINGS.gps_max_speed_kmh / 2, (name, a, b)


def test_unknown_scenarios_and_fleet_sizes_are_rejected() -> None:
    with pytest.raises(ValueError, match="unknown scenario"):
        scenarios.build("teleport", seed=1)
    with pytest.raises(ValueError):
        scenarios.build("multi_vehicle", seed=1, fleet_size=0)
    assert len(scenarios.build("multi_vehicle", seed=1, fleet_size=4).journeys) == 4


# ---------------------------------------------------------------------------
# runner (fake API; the real flow is covered by the integration suite)
# ---------------------------------------------------------------------------
class FakeApi:
    """Records calls and answers like the FleetPulse API."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, Any] | None]] = []
        self.last_fix: str | None = None
        self.alerts: list[dict[str, str]] = []

    async def request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        self.calls.append((method, path, body))
        if method == "POST" and path.endswith(("/vehicles", "/drivers", "/routes", "/shipments")):
            return {"id": str(uuid4())}
        if method == "POST" and path.endswith("/assignments"):
            return {"id": str(uuid4())}
        if method == "GET" and path.endswith("/intelligence"):
            return {"last_recorded_at": self.last_fix}
        if method == "GET" and path == "/api/v1/alerts":
            status = (query or {}).get("status")
            return {"items": [a for a in self.alerts if a["status"] == status]}
        return {}


class RecordingPublisher:
    def __init__(self, api: FakeApi) -> None:
        self.api = api
        self.events: list[GpsEvent] = []

    async def publish(self, event: GpsEvent) -> None:
        self.events.append(event)
        self.api.last_fix = event.recorded_at.isoformat()

    async def close(self) -> None:
        return None


@pytest.mark.asyncio
async def test_runner_creates_demo_objects_through_the_api_and_back_fills_gps(
    tmp_path: Path,
) -> None:
    api = FakeApi()
    publisher = RecordingPublisher(api)
    now = datetime(2026, 5, 4, 9, 0, tzinfo=UTC)
    runner = ScenarioRunner(
        api,  # type: ignore[arg-type]
        publisher,
        api_url="http://api.test",
        seed=7,
        now=now,
    )
    manifest_path = tmp_path / "manifest.json"

    manifest = await runner.run(["completed_delivery"], manifest=manifest_path)

    (record,) = manifest.journeys
    paths = [(method, path) for method, path, _ in api.calls]
    assert ("POST", "/api/v1/vehicles") in paths and ("POST", "/api/v1/assignments") in paths
    bodies = {path: body for _, path, body in api.calls if body}
    assert bodies["/api/v1/vehicles"]["registration_number"].startswith("DEMO-")
    assert bodies["/api/v1/shipments"]["reference"].startswith("DEMO-")
    assert bodies["/api/v1/routes"]["name"].startswith("DEMO ")
    statuses = [body["status"] for _, path, body in api.calls if path.endswith("/status") and body]
    assert statuses == ["in_transit", "delivered"]
    # GPS is back-filled: every fix is in the past and declares the shipment.
    assert publisher.events and all(e.recorded_at < now for e in publisher.events)
    assert {str(e.shipment_id) for e in publisher.events} == {record.shipment_id}
    assert record.delivered
    assert Manifest.load(manifest_path) == manifest

    api.calls.clear()
    assert await cleanup(api, manifest) == []  # type: ignore[arg-type]
    cleaned = [(method, path) for method, path, _ in api.calls]
    assert ("POST", f"/api/v1/assignments/{record.assignment_id}/end") in cleaned
    assert ("PATCH", f"/api/v1/vehicles/{record.vehicle_id}/status") in cleaned
    # A delivered shipment is history: it is not cancelled.
    assert ("PATCH", f"/api/v1/shipments/{record.shipment_id}/status") not in cleaned


@pytest.mark.asyncio
async def test_cleanup_resolves_the_open_alerts_of_demo_vehicles(tmp_path: Path) -> None:
    api = FakeApi()
    now = datetime(2026, 5, 4, 9, 0, tzinfo=UTC)
    runner = ScenarioRunner(api, RecordingPublisher(api), api_url="http://a.test", seed=7, now=now)  # type: ignore[arg-type]
    manifest = await runner.run(["long_stop"], manifest=tmp_path / "m.json")
    api.alerts = [
        {"id": "a-open", "status": "open"},
        {"id": "a-ack", "status": "acknowledged"},
        {"id": "a-done", "status": "resolved"},
    ]
    api.calls.clear()

    assert await cleanup(api, manifest) == []  # type: ignore[arg-type]

    resolved = [path for method, path, _ in api.calls if path.endswith("/resolve")]
    assert resolved == ["/api/v1/alerts/a-open/resolve", "/api/v1/alerts/a-ack/resolve"]
    # Alerts are resolved after the vehicle is retired, so nothing re-raises them.
    paths = [path for _, path, _ in api.calls]
    (record,) = manifest.journeys
    assert paths.index(f"/api/v1/vehicles/{record.vehicle_id}/status") < paths.index(resolved[0])


@pytest.mark.asyncio
async def test_event_ids_are_deterministic_per_run_so_a_resend_is_deduplicated(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 5, 4, 9, 0, tzinfo=UTC)
    ids = []
    for _ in range(2):
        api = FakeApi()
        publisher = RecordingPublisher(api)
        runner = ScenarioRunner(api, publisher, api_url="http://a.test", seed=7, now=now)  # type: ignore[arg-type]
        await runner.run(["at_risk"], manifest=tmp_path / "m.json")
        ids.append([event.event_id for event in publisher.events])
    assert ids[0] == ids[1]
