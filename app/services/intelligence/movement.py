"""Vehicle movement intelligence: a deterministic trip and stop state machine.

:func:`advance` applies one GPS observation to a :class:`MovementSnapshot` and
returns the new snapshot plus the transitions it caused. It is pure: the
caller persists the snapshot and the transitions, so a worker restart, a Kafka
redelivery or a replay of the same events reaches exactly the same result.

States
------
``unknown``  no usable observation yet.
``moving``   movement confirmed (see *trip start* below).
``stopped``  stationary for at least ``stop_min_seconds``.

"Stale" is deliberately *not* a state: it depends on the wall clock, not on
the observations, and is derived when state is read (``last_recorded_at``
older than the freshness threshold). A vehicle whose GPS went quiet is never
reported as stopped, and a trip never ends because data stopped arriving.

Rules
-----
* **Ordering.** Only observations strictly newer than the last applied one are
  used; late, duplicate and equal-time events change nothing.
* **Implausible jumps.** A position that implies more than
  ``max_plausible_speed_kmph`` from the previous fix (and is further than the
  stationary radius) is ignored, unless the *next* fix confirms it: two
  consistent fixes in a row re-anchor the vehicle (a real relocation, e.g.
  after a tunnel, is accepted one observation later).
* **Stationary vs moving.** An observation is stationary when the reported
  speed is below ``moving_speed_kmph`` *and* it lies within
  ``stationary_radius_m`` of where the vehicle came to rest. Creeping in
  traffic is therefore movement as soon as the vehicle leaves the radius.
* **Stop start.** After ``stop_min_seconds`` stationary, the vehicle is
  ``stopped``; the stop starts when it came to rest. Stops are recorded only
  while a trip is active (a parked vehicle between trips has no "stop").
* **Prolonged stop.** A stop lasting ``prolonged_stop_seconds`` is flagged
  once.
* **Trip start.** From ``stopped``/``unknown`` a trip starts only after at least
  two moving observations *and* ``trip_start_min_distance_m`` of displacement
  from the rest position, so GPS jitter cannot start a trip. The trip (and the
  end of the current stop) is dated at the first moving observation.
* **Trip completion.** A trip completes when its current stop has lasted
  ``trip_end_stop_seconds`` (parked), or as soon as the vehicle is stopped at
  the shipment destination (arrived). It is dated at the start of that stop.
* **Gaps.** After more than ``max_gap_seconds`` without data, a vehicle found
  within the stationary radius is assumed to have stayed there for the whole
  gap (its rest started at the last fix before the gap, flagged
  ``gap_inferred``); a vehicle found elsewhere moved at an unknown time, so
  nothing is back-dated.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from app.models.enums import MovementState
from app.services.geometry import Point, haversine_meters


class TransitionKind(StrEnum):
    TRIP_STARTED = "trip_started"
    TRIP_COMPLETED = "trip_completed"
    STOP_STARTED = "stop_started"
    PROLONGED_STOP = "prolonged_stop"
    STOP_COMPLETED = "stop_completed"


class ObservationOutcome(StrEnum):
    APPLIED = "applied"
    OUT_OF_ORDER = "out_of_order"
    IMPLAUSIBLE = "implausible"


@dataclass(frozen=True, slots=True)
class MovementConfig:
    moving_speed_kmph: float = 5.0
    stationary_radius_m: float = 75.0
    stop_min_seconds: float = 180.0
    trip_start_min_distance_m: float = 200.0
    prolonged_stop_seconds: float = 1_200.0
    trip_end_stop_seconds: float = 3_600.0
    max_gap_seconds: float = 900.0
    max_plausible_speed_kmph: float = 250.0
    arrival_radius_m: float = 250.0
    speed_smoothing: float = 0.3

    def __post_init__(self) -> None:
        positive = {
            "moving_speed_kmph": self.moving_speed_kmph,
            "stationary_radius_m": self.stationary_radius_m,
            "stop_min_seconds": self.stop_min_seconds,
            "trip_start_min_distance_m": self.trip_start_min_distance_m,
            "prolonged_stop_seconds": self.prolonged_stop_seconds,
            "trip_end_stop_seconds": self.trip_end_stop_seconds,
            "max_gap_seconds": self.max_gap_seconds,
            "max_plausible_speed_kmph": self.max_plausible_speed_kmph,
            "arrival_radius_m": self.arrival_radius_m,
        }
        for name, value in positive.items():
            if not value > 0:
                raise ValueError(f"{name} must be positive")
        if not self.stop_min_seconds < self.prolonged_stop_seconds < self.trip_end_stop_seconds:
            raise ValueError(
                "thresholds must satisfy stop_min < prolonged_stop < trip_end_stop seconds"
            )
        if not 0 < self.speed_smoothing <= 1:
            raise ValueError("speed_smoothing must be in (0, 1]")


@dataclass(frozen=True, slots=True)
class Observation:
    event_id: UUID
    recorded_at: datetime
    point: Point
    speed_kmph: float
    #: Set by the caller when the position is within the arrival radius of the
    #: destination of the shipment the vehicle carries.
    at_destination: bool = False


@dataclass(frozen=True, slots=True)
class Transition:
    kind: TransitionKind
    at: datetime
    point: Point
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class MovementSnapshot:
    """Everything the state machine needs between observations (persisted)."""

    state: MovementState = MovementState.UNKNOWN
    state_since: datetime | None = None
    last_event_id: UUID | None = None
    last_recorded_at: datetime | None = None
    last_point: Point | None = None
    # Where and since when the vehicle has been at rest (None while moving).
    rest_point: Point | None = None
    rest_since: datetime | None = None
    rest_gap_inferred: bool = False
    # Candidate movement while stopped/unknown.
    move_since: datetime | None = None
    move_point: Point | None = None
    move_samples: int = 0
    # Open trip and stop.
    trip_active: bool = False
    trip_started_at: datetime | None = None
    trip_distance_m: float = 0.0
    stop_active: bool = False
    stop_started_at: datetime | None = None
    stop_point: Point | None = None
    stop_prolonged: bool = False
    # Smoothed moving speed and consecutive rejected fixes.
    speed_kmph: float | None = None
    speed_samples: int = 0
    rejected_point: Point | None = None
    rejected_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class Advance:
    snapshot: MovementSnapshot
    outcome: ObservationOutcome
    transitions: tuple[Transition, ...] = ()


def _seconds(later: datetime, earlier: datetime) -> float:
    return (later - earlier).total_seconds()


def _implied_kmph(distance_m: float, seconds: float) -> float:
    return float("inf") if seconds <= 0 else distance_m / seconds * 3.6


def advance(
    snapshot: MovementSnapshot, observation: Observation, config: MovementConfig
) -> Advance:
    """Apply one observation (see the module docstring for the rules)."""
    last_at = snapshot.last_recorded_at
    if last_at is not None and observation.recorded_at <= last_at:
        return Advance(snapshot, ObservationOutcome.OUT_OF_ORDER)

    point = observation.point
    gap = False
    if snapshot.last_point is not None and last_at is not None:
        elapsed = _seconds(observation.recorded_at, last_at)
        displacement = haversine_meters(snapshot.last_point, point)
        gap = elapsed > config.max_gap_seconds
        if (
            not gap
            and displacement > config.stationary_radius_m
            and _implied_kmph(displacement, elapsed) > config.max_plausible_speed_kmph
        ):
            # Confirmation needs a *later* fix: a redelivered outlier (same
            # time, same place) must not confirm itself.
            confirmed = (
                snapshot.rejected_point is not None
                and snapshot.rejected_at is not None
                and observation.recorded_at > snapshot.rejected_at
                and _implied_kmph(
                    haversine_meters(snapshot.rejected_point, point),
                    _seconds(observation.recorded_at, snapshot.rejected_at),
                )
                <= config.max_plausible_speed_kmph
            )
            if not confirmed:
                return Advance(
                    replace(
                        snapshot,
                        rejected_point=point,
                        rejected_at=observation.recorded_at,
                    ),
                    ObservationOutcome.IMPLAUSIBLE,
                )
            # Two consistent fixes: accept the relocation, without counting the
            # jump as trip distance or speed.
            snapshot = replace(snapshot, last_point=point, rest_point=None, rest_since=None)

    machine = _Machine(snapshot, observation, config, gap=gap)
    machine.run()
    return Advance(machine.snapshot, ObservationOutcome.APPLIED, tuple(machine.transitions))


class _Machine:
    def __init__(
        self,
        snapshot: MovementSnapshot,
        observation: Observation,
        config: MovementConfig,
        *,
        gap: bool,
    ) -> None:
        self.s = snapshot
        self.o = observation
        self.c = config
        self.gap = gap
        self.transitions: list[Transition] = []

    @property
    def snapshot(self) -> MovementSnapshot:
        return self.s

    def emit(self, kind: TransitionKind, at: datetime, point: Point, **details: Any) -> None:
        self.transitions.append(Transition(kind, at, point, details))

    def run(self) -> None:
        o, c = self.o, self.c
        previous_point = self.s.last_point
        reference = self.s.rest_point
        # Silence after movement: if the vehicle is where we last saw it, it has
        # been at rest since then.
        if (
            self.gap
            and previous_point is not None
            and reference is None
            and haversine_meters(previous_point, o.point) <= c.stationary_radius_m
        ):
            self.s = replace(
                self.s,
                rest_point=previous_point,
                rest_since=self.s.last_recorded_at,
                rest_gap_inferred=True,
            )
            reference = previous_point
        slow = o.speed_kmph < c.moving_speed_kmph
        if reference is None:
            # Not at rest yet: a slow fix starts a rest, a fast one is movement.
            stationary = slow
        else:
            stationary = slow and haversine_meters(reference, o.point) <= c.stationary_radius_m

        if stationary:
            self._stationary()
        else:
            self._moving(previous_point)

        self.s = replace(
            self.s,
            last_event_id=o.event_id,
            last_recorded_at=o.recorded_at,
            last_point=o.point,
            rejected_point=None,
            rejected_at=None,
        )

    # -- stationary ---------------------------------------------------------
    def _stationary(self) -> None:
        o, c = self.o, self.c
        if self.s.rest_point is None or self.s.rest_since is None:
            self.s = replace(
                self.s, rest_point=o.point, rest_since=o.recorded_at, rest_gap_inferred=False
            )
        # Any pending movement was noise.
        self.s = replace(self.s, move_since=None, move_point=None, move_samples=0)
        rest_since = self.s.rest_since
        rest_point = self.s.rest_point
        assert rest_since is not None and rest_point is not None
        at_rest = _seconds(o.recorded_at, rest_since)

        if self.s.state is not MovementState.STOPPED and at_rest >= c.stop_min_seconds:
            self.s = replace(self.s, state=MovementState.STOPPED, state_since=rest_since)
            if self.s.trip_active and not self.s.stop_active:
                self.s = replace(
                    self.s,
                    stop_active=True,
                    stop_started_at=rest_since,
                    stop_point=rest_point,
                    stop_prolonged=False,
                )
                self.emit(
                    TransitionKind.STOP_STARTED,
                    rest_since,
                    rest_point,
                    gap_inferred=self.s.rest_gap_inferred,
                )

        if self.s.state is not MovementState.STOPPED or not self.s.trip_active:
            return
        if (
            self.s.stop_active
            and not self.s.stop_prolonged
            and at_rest >= c.prolonged_stop_seconds
            and not o.at_destination
        ):
            self.s = replace(self.s, stop_prolonged=True)
            self.emit(
                TransitionKind.PROLONGED_STOP,
                o.recorded_at,
                rest_point,
                stop_started_at=rest_since.isoformat(),
                duration_seconds=round(at_rest),
                threshold_seconds=c.prolonged_stop_seconds,
            )
        reason = None
        if o.at_destination:
            reason = "arrived"
        elif at_rest >= c.trip_end_stop_seconds:
            reason = "parked"
        if reason is not None:
            self.emit(
                TransitionKind.TRIP_COMPLETED,
                rest_since,
                rest_point,
                reason=reason,
                distance_m=round(self.s.trip_distance_m, 1),
            )
            self.s = replace(self.s, trip_active=False, trip_started_at=None)

    # -- moving -------------------------------------------------------------
    def _moving(self, previous_point: Point | None) -> None:
        o, c = self.o, self.c
        step = 0.0 if previous_point is None else haversine_meters(previous_point, o.point)
        if self.s.state is MovementState.MOVING:
            self.s = replace(
                self.s,
                rest_point=None,
                rest_since=None,
                trip_distance_m=self.s.trip_distance_m + (step if self.s.trip_active else 0.0),
            )
            self._smooth_speed()
            return

        start_point = self.s.rest_point or self.s.move_point or previous_point or o.point
        move_since = self.s.move_since or o.recorded_at
        samples = self.s.move_samples + 1
        moved = haversine_meters(start_point, o.point)
        self.s = replace(
            self.s, move_since=move_since, move_point=start_point, move_samples=samples
        )
        if samples < 2 or moved < c.trip_start_min_distance_m:
            return

        # Movement confirmed.
        if self.s.stop_active and self.s.stop_started_at is not None:
            assert self.s.stop_point is not None
            self.emit(
                TransitionKind.STOP_COMPLETED,
                move_since,
                self.s.stop_point,
                duration_seconds=round(_seconds(move_since, self.s.stop_started_at)),
                prolonged=self.s.stop_prolonged,
            )
        trip_started = not self.s.trip_active
        self.s = replace(
            self.s,
            state=MovementState.MOVING,
            state_since=move_since,
            rest_point=None,
            rest_since=None,
            rest_gap_inferred=False,
            move_since=None,
            move_point=None,
            move_samples=0,
            stop_active=False,
            stop_started_at=None,
            stop_point=None,
            stop_prolonged=False,
            trip_active=True,
            trip_started_at=move_since if trip_started else self.s.trip_started_at,
            trip_distance_m=moved if trip_started else self.s.trip_distance_m + moved,
        )
        if trip_started:
            self.emit(TransitionKind.TRIP_STARTED, move_since, start_point)
        self._smooth_speed()

    def _smooth_speed(self) -> None:
        speed = self.o.speed_kmph
        if speed < self.c.moving_speed_kmph or speed > self.c.max_plausible_speed_kmph:
            return
        current = self.s.speed_kmph
        alpha = self.c.speed_smoothing
        smoothed = speed if current is None else alpha * speed + (1 - alpha) * current
        self.s = replace(self.s, speed_kmph=smoothed, speed_samples=self.s.speed_samples + 1)
