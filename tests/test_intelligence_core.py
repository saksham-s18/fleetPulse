"""Unit tests for the pure shipment-intelligence core (no I/O)."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from app.models.enums import DelayStatus, EtaBasis, EtaConfidence, MovementState
from app.services.geometry import GeometryError, haversine_meters, project_to_segment
from app.services.intelligence.delay import (
    DelayConfig,
    DeliveryWindow,
    classify,
)
from app.services.intelligence.eta import (
    EtaConfig,
    EtaInputs,
    RouteKind,
    estimate,
    is_significant_change,
    stabilise,
)
from app.services.intelligence.movement import (
    MovementConfig,
    MovementSnapshot,
    Observation,
    ObservationOutcome,
    TransitionKind,
    advance,
)
from app.services.intelligence.route_geometry import RouteGeometry, validate_point
from app.services.intelligence.route_provider import (
    StraightLineRouteProvider,
    plan_from_geometry,
)

T0 = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
BERLIN = (52.5200, 13.4050)
POTSDAM = (52.3906, 13.0645)
HAMBURG = (53.5511, 9.9937)
MUNICH = (48.1351, 11.5820)


# --------------------------------------------------------------------------
# geometry
# --------------------------------------------------------------------------
def test_project_to_segment_matches_segment_distance_and_position() -> None:
    midpoint = (52.4553, 13.2348)
    distance, along = project_to_segment(midpoint, BERLIN, POTSDAM)
    length = haversine_meters(BERLIN, POTSDAM)
    assert distance < 300
    assert along == pytest.approx(length / 2, rel=0.02)
    behind, along_behind = project_to_segment((52.6, 13.6), BERLIN, POTSDAM)
    assert along_behind == 0.0
    assert behind == pytest.approx(haversine_meters((52.6, 13.6), BERLIN))
    beyond, along_beyond = project_to_segment((52.30, 12.85), BERLIN, POTSDAM)
    assert along_beyond == pytest.approx(length)
    assert beyond == pytest.approx(haversine_meters((52.30, 12.85), POTSDAM))


def test_route_length_is_the_sum_of_great_circle_legs() -> None:
    geometry = RouteGeometry.from_points([BERLIN, HAMBURG, MUNICH])
    expected = haversine_meters(BERLIN, HAMBURG) + haversine_meters(HAMBURG, MUNICH)
    assert geometry.total_m == pytest.approx(expected)
    # Berlin-Hamburg is about 255 km on the great circle.
    assert 250_000 < haversine_meters(BERLIN, HAMBURG) < 260_000


def test_long_segments_project_exactly_on_the_great_circle() -> None:
    geometry = RouteGeometry.from_points([HAMBURG, MUNICH])
    for fraction in (0.1, 0.5, 0.9):
        point = geometry.point_at(geometry.total_m * fraction)
        projection = geometry.project(point)
        assert projection.distance_m < 1.0
        assert projection.progress == pytest.approx(fraction, abs=1e-4)


def test_route_geometry_validation() -> None:
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN])
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN, BERLIN])  # not two distinct points
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN, (91.0, 0.0)])
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN, (0.0, 181.0)])
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN, (math.nan, 0.0)])
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN, (1.0, 2.0, 3.0)])
    with pytest.raises(GeometryError):
        RouteGeometry.from_points([BERLIN, POTSDAM, HAMBURG], max_points=2)
    with pytest.raises(GeometryError):
        validate_point(True, 1.0)
    # Consecutive duplicate vertices are merged, order is preserved.
    geometry = RouteGeometry.from_points([BERLIN, BERLIN, POTSDAM, HAMBURG])
    assert geometry.points == (BERLIN, POTSDAM, HAMBURG)


def test_projection_hint_keeps_progress_on_out_and_back_routes() -> None:
    # Berlin -> Potsdam -> Berlin: the same road twice.
    geometry = RouteGeometry.from_points([BERLIN, POTSDAM, BERLIN])
    leg = haversine_meters(BERLIN, POTSDAM)
    near_berlin = geometry.point_at(leg * 0.2)
    first = geometry.project(near_berlin)
    assert first.along_m == pytest.approx(leg * 0.2, rel=0.01)
    # On the way back the vehicle passes the same place: with the hint the
    # return leg is chosen and progress does not jump backwards.
    back = geometry.project(near_berlin, hint_along_m=leg * 1.7)
    assert back.along_m == pytest.approx(leg * 1.8, rel=0.01)
    assert back.remaining_m == pytest.approx(leg * 0.2, rel=0.02)


@pytest.mark.asyncio
async def test_straight_line_provider_is_deterministic() -> None:
    provider = StraightLineRouteProvider(planning_speed_kmph=60)
    first = await provider.plan([BERLIN, POTSDAM])
    second = await provider.plan([BERLIN, POTSDAM])
    assert first == second
    assert first.duration_s == round(first.distance_m / (60 / 3.6))
    assert first.provider == "straight_line"


def test_supplied_geometry_must_match_the_stops() -> None:
    via = (52.45, 13.20)
    stops = [BERLIN, via, POTSDAM]
    planned = plan_from_geometry(
        stops, [BERLIN, (52.48, 13.30), via, POTSDAM], planning_speed_kmph=50
    )
    assert planned.provider == "supplied"
    with pytest.raises(GeometryError, match="start"):
        plan_from_geometry(stops, [HAMBURG, via, POTSDAM], planning_speed_kmph=50)
    with pytest.raises(GeometryError, match="end"):
        plan_from_geometry(stops, [BERLIN, via, HAMBURG], planning_speed_kmph=50)
    with pytest.raises(GeometryError, match="waypoint 1"):
        plan_from_geometry(stops, [BERLIN, (52.30, 13.60), POTSDAM], planning_speed_kmph=50)


# --------------------------------------------------------------------------
# movement state machine
# --------------------------------------------------------------------------
CONFIG = MovementConfig(
    stop_min_seconds=180,
    prolonged_stop_seconds=1200,
    trip_end_stop_seconds=3600,
    max_gap_seconds=900,
)


def _obs(
    seconds: float, point: tuple[float, float], speed: float, *, at_destination: bool = False
) -> Observation:
    return Observation(
        uuid4(), T0 + timedelta(seconds=seconds), point, speed, at_destination=at_destination
    )


def _offset(point: tuple[float, float], meters_north: float) -> tuple[float, float]:
    return point[0] + meters_north / 111_195.0, point[1]


def _run(
    observations: list[Observation], snapshot: MovementSnapshot | None = None
) -> tuple[MovementSnapshot, list[tuple[TransitionKind, datetime]], list[ObservationOutcome]]:
    state = snapshot or MovementSnapshot()
    transitions: list[tuple[TransitionKind, datetime]] = []
    outcomes: list[ObservationOutcome] = []
    for observation in observations:
        result = advance(state, observation, CONFIG)
        state = result.snapshot
        outcomes.append(result.outcome)
        transitions.extend((item.kind, item.at) for item in result.transitions)
    return state, transitions, outcomes


def _drive(start_s: float, count: int, step_s: float = 30, kmph: float = 60.0) -> list[Observation]:
    meters = kmph / 3.6 * step_s
    return [
        _obs(start_s + i * step_s, _offset(BERLIN, meters * (i + 1)), kmph) for i in range(count)
    ]


def test_gps_noise_while_parked_never_starts_a_trip() -> None:
    jitter = [0, 15, -20, 30, -10, 25, -30, 10]
    observations = [
        _obs(i * 30, _offset(BERLIN, meters), 0.0 if i % 3 else 7.0)
        for i, meters in enumerate(jitter)
    ]
    state, transitions, _ = _run(observations)
    assert not any(kind is TransitionKind.TRIP_STARTED for kind, _ in transitions)
    assert state.state is MovementState.STOPPED
    assert not state.trip_active


def test_trip_starts_at_the_first_moving_observation_once_confirmed() -> None:
    parked = [_obs(i * 60, BERLIN, 0.0) for i in range(4)]
    state, transitions, _ = _run(parked + _drive(240, 4))
    starts = [at for kind, at in transitions if kind is TransitionKind.TRIP_STARTED]
    assert starts == [T0 + timedelta(seconds=240)]
    assert state.state is MovementState.MOVING
    assert state.trip_active
    assert state.speed_kmph == pytest.approx(60.0)


def test_single_outlier_fix_does_not_start_a_trip() -> None:
    parked = [_obs(i * 60, BERLIN, 0.0) for i in range(4)]
    spike = [_obs(250, _offset(BERLIN, 400), 40.0)]
    back = [_obs(300 + i * 60, BERLIN, 0.0) for i in range(3)]
    state, transitions, _ = _run(parked + spike + back)
    assert transitions == []
    assert state.state is MovementState.STOPPED


def test_stop_prolonged_stop_and_stop_completion_during_a_trip() -> None:
    drive = _drive(0, 5)
    stop_point = drive[-1].point
    stopped = [_obs(150 + i * 120, stop_point, 0.0) for i in range(12)]  # 22 min stationary
    resume_at = 150 + 12 * 120
    resume = [_obs(resume_at + i * 30, _offset(stop_point, 500 * (i + 1)), 60.0) for i in range(3)]
    state, transitions, _ = _run(drive + stopped + resume)
    kinds = [kind for kind, _ in transitions]
    assert kinds == [
        TransitionKind.TRIP_STARTED,
        TransitionKind.STOP_STARTED,
        TransitionKind.PROLONGED_STOP,
        TransitionKind.STOP_COMPLETED,
    ]
    stop_started = dict(transitions)[TransitionKind.STOP_STARTED]
    assert stop_started == T0 + timedelta(seconds=150)
    assert state.state is MovementState.MOVING
    assert state.trip_active  # one trip across the stop


def test_traffic_crawl_beyond_the_radius_is_movement_not_a_stop() -> None:
    drive = _drive(0, 4)
    start = drive[-1].point
    crawl = [_obs(120 + i * 60, _offset(start, 50 * (i + 1)), 3.0) for i in range(8)]
    state, transitions, _ = _run(drive + crawl)
    assert TransitionKind.STOP_STARTED not in [kind for kind, _ in transitions]
    assert state.state is MovementState.MOVING


def test_trip_completes_after_a_long_parked_stop_dated_at_the_stop_start() -> None:
    drive = _drive(0, 4)
    point = drive[-1].point
    parked = [_obs(120 + i * 300, point, 0.0) for i in range(14)]  # 65 min
    state, transitions, _ = _run(drive + parked)
    completed = [at for kind, at in transitions if kind is TransitionKind.TRIP_COMPLETED]
    assert completed == [T0 + timedelta(seconds=120)]
    assert not state.trip_active
    assert state.state is MovementState.STOPPED


def test_trip_completes_on_arrival_without_a_prolonged_stop() -> None:
    drive = _drive(0, 4)
    point = drive[-1].point
    arrived = [_obs(120 + i * 60, point, 0.0, at_destination=True) for i in range(5)]
    _, transitions, _ = _run(drive + arrived)
    kinds = [kind for kind, _ in transitions]
    assert kinds == [
        TransitionKind.TRIP_STARTED,
        TransitionKind.STOP_STARTED,
        TransitionKind.TRIP_COMPLETED,
    ]


def test_silence_never_ends_a_trip_or_creates_a_stop() -> None:
    drive = _drive(0, 4)
    state, transitions, _ = _run(drive)
    # No more data: the snapshot is unchanged, the trip is still open.
    assert state.trip_active
    assert state.state is MovementState.MOVING
    assert [kind for kind, _ in transitions] == [TransitionKind.TRIP_STARTED]


def test_long_gap_at_the_same_place_counts_as_rest_since_the_last_fix() -> None:
    drive = _drive(0, 4)
    point = drive[-1].point
    after_gap = [_obs(90 + 2400 + i * 60, point, 0.0) for i in range(2)]  # 40 min gap
    state, transitions, _ = _run(drive + after_gap)
    stop = [at for kind, at in transitions if kind is TransitionKind.STOP_STARTED]
    assert stop == [T0 + timedelta(seconds=90)]
    assert TransitionKind.PROLONGED_STOP in [kind for kind, _ in transitions]
    assert state.rest_gap_inferred


def test_long_gap_with_movement_is_not_back_dated() -> None:
    drive = _drive(0, 4)
    elsewhere = _offset(drive[-1].point, 20_000)
    after_gap = [_obs(90 + 2400 + i * 30, _offset(elsewhere, 500 * i), 60.0) for i in range(3)]
    _, transitions, _ = _run(drive + after_gap)
    assert [kind for kind, _ in transitions] == [TransitionKind.TRIP_STARTED]


def test_out_of_order_and_duplicate_observations_change_nothing() -> None:
    drive = _drive(0, 4)
    state, _, _ = _run(drive)
    late = advance(state, _obs(30, BERLIN, 0.0), CONFIG)
    assert late.outcome is ObservationOutcome.OUT_OF_ORDER
    assert late.snapshot == state
    duplicate = advance(state, drive[-1], CONFIG)
    assert duplicate.outcome is ObservationOutcome.OUT_OF_ORDER


def test_implausible_jump_is_ignored_until_confirmed() -> None:
    drive = _drive(0, 4)
    state, _, _ = _run(drive)
    far = _offset(drive[-1].point, 50_000)  # 50 km in 30 s
    jump = advance(state, _obs(120, far, 60.0), CONFIG)
    assert jump.outcome is ObservationOutcome.IMPLAUSIBLE
    assert jump.snapshot.last_point == state.last_point
    # A second fix consistent with the jump re-anchors the vehicle.
    confirm = advance(jump.snapshot, _obs(150, _offset(far, 500), 60.0), CONFIG)
    assert confirm.outcome is ObservationOutcome.APPLIED
    assert confirm.snapshot.last_point == _offset(far, 500)
    # The relocation is not counted as trip distance.
    assert confirm.snapshot.trip_distance_m < 10_000


def test_a_redelivered_implausible_fix_does_not_confirm_itself() -> None:
    # Kafka is at-least-once: the redelivered outlier (same place, same time)
    # must never count as the confirming second fix.
    drive = _drive(0, 4)
    state, _, _ = _run(drive)
    outlier = _obs(120, _offset(drive[-1].point, 50_000), 60.0)
    first = advance(state, outlier, CONFIG)
    again = advance(first.snapshot, outlier, CONFIG)
    assert again.outcome is ObservationOutcome.IMPLAUSIBLE
    assert again.snapshot.last_point == state.last_point


def test_movement_config_rejects_inconsistent_thresholds() -> None:
    with pytest.raises(ValueError):
        MovementConfig(prolonged_stop_seconds=4000, trip_end_stop_seconds=3600)
    with pytest.raises(ValueError):
        MovementConfig(moving_speed_kmph=0)


# --------------------------------------------------------------------------
# ETA
# --------------------------------------------------------------------------
ETA = EtaConfig()


def _eta(**overrides: object) -> EtaInputs:
    values: dict[str, object] = {
        "as_of": T0,
        "position_at": T0,
        "remaining_m": 60_000.0,
        "route_kind": RouteKind.PLANNED,
        "planned_distance_m": 100_000.0,
        "planned_duration_s": 6_000.0,  # 60 km/h planned
        "observed_speed_kmph": 80.0,
        "speed_samples": 10,
        "movement_state": MovementState.MOVING,
    }
    values.update(overrides)
    return EtaInputs(**values)  # type: ignore[arg-type]


def test_moving_vehicle_blends_observed_and_planned_speed() -> None:
    result = estimate(_eta(), ETA)
    expected_speed = 0.7 * 80 + 0.3 * 60
    assert result.basis is EtaBasis.BLENDED
    assert result.confidence is EtaConfidence.HIGH
    assert result.speed_kmph == pytest.approx(expected_speed)
    assert result.eta == T0 + timedelta(seconds=60_000 / (expected_speed / 3.6))
    assert "blended_speed" in [factor.code for factor in result.factors]


def test_stationary_vehicle_resumes_at_cruise_speed_with_reduced_confidence() -> None:
    later = T0 + timedelta(minutes=2)
    result = estimate(
        _eta(as_of=later, movement_state=MovementState.STOPPED, stopped_since=T0), ETA
    )
    assert result.confidence is EtaConfidence.MEDIUM
    assert result.eta is not None and result.eta > later
    assert "vehicle_stopped" in [factor.code for factor in result.factors]


def test_aging_gps_lowers_confidence_and_stale_gps_gives_no_eta() -> None:
    aging = estimate(_eta(as_of=T0 + timedelta(minutes=10)), ETA)
    assert aging.confidence is EtaConfidence.LOW
    # The vehicle is not assumed to have kept moving: ETA counts from now.
    assert aging.eta is not None and aging.eta >= T0 + timedelta(minutes=10)
    stale = estimate(_eta(as_of=T0 + timedelta(hours=1)), ETA)
    assert stale.eta is None
    assert stale.confidence is EtaConfidence.UNKNOWN
    assert [factor.code for factor in stale.factors] == ["gps_stale"]


def test_missing_gps_uses_the_schedule_only_when_one_exists() -> None:
    nothing = estimate(EtaInputs(as_of=T0), ETA)
    assert nothing.eta is None and nothing.confidence is EtaConfidence.UNKNOWN
    scheduled = estimate(EtaInputs(as_of=T0, planned_duration_s=3600, transit_started_at=T0), ETA)
    assert scheduled.basis is EtaBasis.PLANNED_SCHEDULE
    assert scheduled.confidence is EtaConfidence.LOW
    assert scheduled.eta == T0 + timedelta(hours=1)


def test_sudden_speed_spike_is_bounded() -> None:
    spike = estimate(_eta(observed_speed_kmph=300.0), ETA)
    assert spike.speed_kmph == ETA.max_speed_kmph
    assert "speed_clamped" in [factor.code for factor in spike.factors]
    crawl = estimate(_eta(observed_speed_kmph=1.0, planned_duration_s=None), ETA)
    assert crawl.speed_kmph == ETA.min_speed_kmph


def test_long_distance_route() -> None:
    result = estimate(
        _eta(remaining_m=800_000.0, planned_distance_m=900_000.0, planned_duration_s=36_000.0),
        ETA,
    )
    assert result.eta is not None
    hours = (result.eta - T0).total_seconds() / 3600
    assert 8 < hours < 12


def test_destination_reached() -> None:
    result = estimate(_eta(remaining_m=100.0), ETA)
    assert result.basis is EtaBasis.ARRIVED
    assert result.eta == T0
    assert result.travel_seconds == 0.0


def test_missing_route_uses_straight_line_with_detour_and_medium_confidence() -> None:
    result = estimate(
        _eta(route_kind=RouteKind.STRAIGHT_LINE, planned_distance_m=None, planned_duration_s=None),
        ETA,
    )
    assert result.basis is EtaBasis.OBSERVED_SPEED
    assert result.confidence is EtaConfidence.MEDIUM
    assert result.remaining_m == pytest.approx(60_000 * 1.25)
    assert "straight_line_route" in [factor.code for factor in result.factors]


def test_no_speed_information_falls_back_to_default_with_low_confidence() -> None:
    result = estimate(_eta(observed_speed_kmph=None, speed_samples=0, planned_duration_s=None), ETA)
    assert result.basis is EtaBasis.DEFAULT_SPEED
    assert result.confidence is EtaConfidence.LOW


def test_few_samples_weigh_the_plan_more() -> None:
    result = estimate(_eta(speed_samples=1), ETA)
    weight = 0.7 / 3
    assert result.speed_kmph == pytest.approx(weight * 80 + (1 - weight) * 60)
    assert result.confidence is EtaConfidence.MEDIUM


def test_stabilise_and_change_detection() -> None:
    assert stabilise(T0, T0 + timedelta(seconds=30), ETA) == T0
    assert stabilise(T0, T0 + timedelta(seconds=120), ETA) == T0 + timedelta(seconds=120)
    assert not is_significant_change(T0, T0 + timedelta(seconds=200), ETA)
    assert is_significant_change(T0, T0 + timedelta(seconds=400), ETA)
    assert is_significant_change(None, T0, ETA)
    assert not is_significant_change(None, None, ETA)


def test_eta_config_validation() -> None:
    with pytest.raises(ValueError):
        EtaConfig(min_speed_kmph=60, default_speed_kmph=50)
    with pytest.raises(ValueError):
        EtaConfig(fresh_seconds=2000, stale_seconds=1800)


# --------------------------------------------------------------------------
# delay classification
# --------------------------------------------------------------------------
DELAY = DelayConfig(at_risk_margin_seconds=900, severe_delay_seconds=3600, hysteresis_seconds=300)
WINDOW = DeliveryWindow(expected=T0 + timedelta(hours=2), latest=T0 + timedelta(hours=3))


def _classify(
    eta_offset_s: float | None,
    *,
    previous: DelayStatus | None = None,
    as_of: datetime = T0,
    confidence: EtaConfidence = EtaConfidence.HIGH,
    window: DeliveryWindow = WINDOW,
    delivered_at: datetime | None = None,
) -> DelayStatus:
    deadline = window.deadline or T0
    eta = None if eta_offset_s is None else deadline + timedelta(seconds=eta_offset_s)
    return classify(
        as_of=as_of,
        window=window,
        eta=eta,
        confidence=confidence,
        delivered_at=delivered_at,
        previous=previous,
        config=DELAY,
    ).status


def test_classification_thresholds_use_the_latest_delivery_time() -> None:
    assert _classify(-3600) is DelayStatus.ON_TIME
    assert _classify(-600) is DelayStatus.AT_RISK
    assert _classify(0) is DelayStatus.AT_RISK
    assert _classify(60) is DelayStatus.DELAYED
    assert _classify(4000) is DelayStatus.SEVERELY_DELAYED


def test_expected_time_is_the_deadline_without_a_latest_time() -> None:
    window = DeliveryWindow(expected=T0 + timedelta(hours=1))
    assert _classify(120, window=window) is DelayStatus.DELAYED


def test_improvement_needs_the_hysteresis_margin() -> None:
    # Delayed by 60 s, then ETA improves to 10 s early: stays delayed.
    assert _classify(-10, previous=DelayStatus.DELAYED) is DelayStatus.DELAYED
    # 400 s early is beyond the 300 s margin: at risk.
    assert _classify(-400, previous=DelayStatus.DELAYED) is DelayStatus.AT_RISK
    # Worsening is immediate.
    assert _classify(60, previous=DelayStatus.ON_TIME) is DelayStatus.DELAYED
    # Recovering to on-time from at-risk needs margin + hysteresis.
    assert _classify(-1000, previous=DelayStatus.AT_RISK) is DelayStatus.AT_RISK
    assert _classify(-1300, previous=DelayStatus.AT_RISK) is DelayStatus.ON_TIME


def test_missing_or_unknown_eta_is_unknown_but_a_passed_deadline_is_certain() -> None:
    assert _classify(None) is DelayStatus.UNKNOWN
    assert _classify(-3600, confidence=EtaConfidence.UNKNOWN) is DelayStatus.UNKNOWN
    after_deadline = T0 + timedelta(hours=3, minutes=10)
    assert _classify(None, as_of=after_deadline) is DelayStatus.DELAYED
    much_later = T0 + timedelta(hours=5)
    assert _classify(None, as_of=much_later) is DelayStatus.SEVERELY_DELAYED


def test_no_window_and_delivered() -> None:
    assert _classify(0, window=DeliveryWindow()) is DelayStatus.UNKNOWN
    assessment = classify(
        as_of=T0,
        window=WINDOW,
        eta=None,
        confidence=EtaConfidence.UNKNOWN,
        delivered_at=T0 + timedelta(hours=4),
        previous=DelayStatus.DELAYED,
        config=DELAY,
    )
    assert assessment.status is DelayStatus.DELIVERED
    assert assessment.delay_seconds == pytest.approx(3600)
    assert assessment.reasons[0]["code"] == "delivered_late"


def test_early_arrival_is_reported_but_does_not_change_the_status() -> None:
    window = DeliveryWindow(earliest=T0 + timedelta(hours=2), expected=T0 + timedelta(hours=3))
    assessment = classify(
        as_of=T0,
        window=window,
        eta=T0 + timedelta(hours=1),
        confidence=EtaConfidence.HIGH,
        delivered_at=None,
        previous=None,
        config=DELAY,
    )
    assert assessment.status is DelayStatus.ON_TIME
    assert "early_arrival" in [reason["code"] for reason in assessment.reasons]


def test_a_stop_that_goes_silent_is_reported_prolonged_only_when_gps_returns() -> None:
    """Prolonged stops need observations; silence is VEHICLE_INACTIVE's job.

    The engine reacts only to fixes, so nothing happens during the silence.
    The first fix back, at the same place, reports the whole stop at once:
    started back-dated to when the vehicle came to rest, prolonged with the
    full duration, and the trip ended as parked. Each happens exactly once,
    and the next moving fix completes the stop (which resolves the alert).
    """
    drive = _drive(0, 6)
    rest = drive[-1].point
    parked = [_obs(180, rest, 0.0), _obs(240, rest, 0.0)]
    back = _obs(240 + 7200, rest, 0.0)
    leave = [_obs(7470 + i * 30, _offset(rest, 500.0 * i), 60.0) for i in range(1, 4)]

    state, transitions, _ = _run([*drive, *parked])
    assert [kind for kind, _ in transitions] == [TransitionKind.TRIP_STARTED]

    state, transitions, _ = _run([back], state)
    assert transitions == [
        (TransitionKind.STOP_STARTED, parked[0].recorded_at),
        (TransitionKind.PROLONGED_STOP, back.recorded_at),
        (TransitionKind.TRIP_COMPLETED, parked[0].recorded_at),
    ]
    # Redelivering the same fix reports nothing a second time.
    assert _run([back], state)[1] == []

    _, transitions, _ = _run(leave, state)
    kinds = [kind for kind, _ in transitions]
    assert kinds.count(TransitionKind.STOP_COMPLETED) == 1
    assert TransitionKind.PROLONGED_STOP not in kinds
