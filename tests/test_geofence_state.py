"""Unit tests for the geofence transition state machine (no I/O)."""

import random
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from app.models.enums import AlertType, ZoneState
from app.services.geofence_state import (
    Advance,
    SkipReason,
    ZoneSnapshot,
    advance,
)

T0 = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)


def eid(number: int) -> UUID:
    return UUID(int=number)


def step(
    snapshot: ZoneSnapshot, inside: bool, seconds: float, number: int, dwell: int = 0
) -> Advance:
    return advance(
        snapshot,
        inside=inside,
        recorded_at=T0 + timedelta(seconds=seconds),
        event_id=eid(number),
        dwell_seconds=dwell,
    )


def test_a_vehicle_first_seen_outside_raises_nothing() -> None:
    result = step(ZoneSnapshot.initial(), False, 0, 1)

    assert result.transition is None and result.skipped is None
    assert result.snapshot.zone_state is ZoneState.OUTSIDE
    assert result.snapshot.pending_state is None
    assert result.snapshot.last_event_id == eid(1)


def test_a_vehicle_first_seen_inside_enters_immediately_without_dwell() -> None:
    result = step(ZoneSnapshot.initial(), True, 0, 1)

    assert result.transition is not None
    assert result.transition.alert_type is AlertType.GEOFENCE_ENTER
    assert result.transition.first_seen_at == T0
    assert result.snapshot.zone_state is ZoneState.INSIDE
    assert result.snapshot.state_changed_at == T0


def test_enter_then_exit_then_enter_again() -> None:
    snapshot = ZoneSnapshot.initial()
    kinds: list[AlertType] = []
    for index, inside in enumerate([True, True, False, False, True]):
        result = step(snapshot, inside, index, index + 1)
        snapshot = result.snapshot
        if result.transition is not None:
            kinds.append(result.transition.alert_type)

    assert kinds == [AlertType.GEOFENCE_ENTER, AlertType.GEOFENCE_EXIT, AlertType.GEOFENCE_ENTER]


def test_staying_on_one_side_never_repeats_a_transition() -> None:
    snapshot = step(ZoneSnapshot.initial(), True, 0, 1).snapshot
    for index in range(2, 20):
        result = step(snapshot, True, index, index)
        assert result.transition is None
        snapshot = result.snapshot


def test_a_redelivered_event_is_skipped_and_changes_nothing() -> None:
    first = step(ZoneSnapshot.initial(), True, 5, 7)
    again = step(first.snapshot, True, 5, 7)

    assert again.skipped is SkipReason.DUPLICATE
    assert again.transition is None
    assert again.snapshot == first.snapshot


def test_a_late_event_is_skipped_and_cannot_flip_the_state() -> None:
    inside = step(ZoneSnapshot.initial(), True, 10, 2).snapshot

    late = step(inside, False, 3, 1)

    assert late.skipped is SkipReason.OUT_OF_ORDER
    assert late.transition is None
    assert late.snapshot.zone_state is ZoneState.INSIDE


def test_equal_timestamps_are_ordered_by_event_id() -> None:
    after_low = step(ZoneSnapshot.initial(), False, 5, 1).snapshot

    higher = step(after_low, True, 5, 2)
    assert higher.skipped is None and higher.transition is not None

    lower = step(higher.snapshot, False, 5, 1)  # same instant, smaller id: older
    assert lower.skipped is SkipReason.OUT_OF_ORDER


def test_dwell_requires_continuous_presence_and_reports_the_first_sighting() -> None:
    snapshot = ZoneSnapshot.initial()

    first = step(snapshot, True, 0, 1, dwell=30)
    assert first.transition is None
    assert first.snapshot.pending_state is ZoneState.INSIDE and first.snapshot.pending_since == T0

    still = step(first.snapshot, True, 29, 2, dwell=30)
    assert still.transition is None
    assert still.snapshot.pending_since == T0  # the clock keeps running from the first sighting

    confirmed = step(still.snapshot, True, 30, 3, dwell=30)
    assert confirmed.transition is not None
    assert confirmed.transition.alert_type is AlertType.GEOFENCE_ENTER
    assert confirmed.transition.first_seen_at == T0
    assert confirmed.snapshot.pending_state is None
    assert confirmed.snapshot.state_changed_at == T0 + timedelta(seconds=30)


def test_flapping_across_the_boundary_restarts_the_dwell_clock() -> None:
    snapshot = step(ZoneSnapshot.initial(), True, 0, 1, dwell=30).snapshot  # pending since 0
    snapshot = step(snapshot, False, 10, 2, dwell=30).snapshot  # back outside: cancelled
    assert snapshot.pending_state is None

    snapshot = step(snapshot, True, 20, 3, dwell=30).snapshot  # new pending since 20
    assert step(snapshot, True, 49, 4, dwell=30).transition is None
    confirmed = step(snapshot, True, 50, 5, dwell=30)
    assert confirmed.transition is not None
    assert confirmed.transition.first_seen_at == T0 + timedelta(seconds=20)


def test_exit_also_waits_for_the_dwell_time_and_can_be_cancelled() -> None:
    inside = step(ZoneSnapshot.initial(), True, 0, 1).snapshot

    leaving = step(inside, False, 10, 2, dwell=20)
    assert leaving.transition is None
    assert leaving.snapshot.zone_state is ZoneState.INSIDE
    assert leaving.snapshot.pending_state is ZoneState.OUTSIDE

    back = step(leaving.snapshot, True, 15, 3, dwell=20)
    assert back.transition is None and back.snapshot.pending_state is None

    leaving_again = step(back.snapshot, False, 40, 4, dwell=20)
    exited = step(leaving_again.snapshot, False, 60, 5, dwell=20)
    assert exited.transition is not None
    assert exited.transition.alert_type is AlertType.GEOFENCE_EXIT
    assert exited.transition.first_seen_at == T0 + timedelta(seconds=40)


def test_a_sparse_stream_confirms_on_the_first_event_after_the_dwell() -> None:
    first = step(ZoneSnapshot.initial(), True, 0, 1, dwell=30).snapshot

    confirmed = step(first, True, 600, 2, dwell=30)  # next ping is ten minutes later

    assert confirmed.transition is not None


def test_a_duplicate_during_a_pending_dwell_does_not_advance_the_clock() -> None:
    pending = step(ZoneSnapshot.initial(), True, 0, 1, dwell=30)
    duplicate = step(pending.snapshot, True, 0, 1, dwell=30)

    assert duplicate.skipped is SkipReason.DUPLICATE
    assert duplicate.snapshot == pending.snapshot


@pytest.mark.parametrize("seed", range(5))
@pytest.mark.parametrize("dwell", [0, 25])
def test_redeliveries_and_late_events_never_change_the_outcome(seed: int, dwell: int) -> None:
    """Interleaving duplicates and stale copies into a stream yields the same transitions."""
    rng = random.Random(seed)
    clean = [(index * 10, rng.random() < 0.5, index + 1) for index in range(120)]

    def run(stream: list[tuple[int, bool, int]]) -> list[tuple[AlertType, datetime]]:
        snapshot = ZoneSnapshot.initial()
        transitions: list[tuple[AlertType, datetime]] = []
        for seconds, inside, number in stream:
            result = step(snapshot, inside, seconds, number, dwell=dwell)
            snapshot = result.snapshot
            if result.transition is not None:
                transitions.append((result.transition.alert_type, result.transition.first_seen_at))
        return transitions

    noisy: list[tuple[int, bool, int]] = []
    for position, item in enumerate(clean):
        noisy.append(item)
        if rng.random() < 0.3:
            noisy.append(item)  # immediate redelivery
        if position > 5 and rng.random() < 0.2:
            noisy.append(clean[rng.randrange(position)])  # a stale copy from the past

    assert run(noisy) == run(clean)
