"""Explainable, deterministic ETA estimation.

The estimate is ``remaining distance / expected speed``, where both inputs are
chosen by explicit rules and every rule that fires is reported as a *factor*,
so an operator can see why an ETA is what it is and how far to trust it.

Inputs and rules
----------------
* **Remaining distance** comes from projecting the latest position onto the
  shipment's planned route. Without a planned route the straight line to the
  destination is used, multiplied by ``straight_line_detour_factor`` because
  roads are longer than straight lines (factor ``straight_line_route``).
* **Expected speed**:

  - with at least ``min_speed_samples`` smoothed moving-speed observations and
    a planned route speed (planned distance / planned duration): a blend,
    ``observed_weight`` x observed + the rest x planned (basis ``blended``);
  - with fewer samples the observed weight is scaled down by the number of
    samples (factor ``few_speed_samples``);
  - without observations: the planned speed (basis ``planned_speed``), or
    ``default_speed_kmph`` when there is no plan either (basis
    ``default_speed``, factor ``no_speed_information``);
  - the result is clamped to ``[min_speed_kmph, max_speed_kmph]`` (factor
    ``speed_clamped``), which bounds how much GPS noise can move the ETA.

  The observed speed is an exponentially smoothed *moving* speed, so stops do
  not drag it to zero; a stopped vehicle is assumed to resume at its cruising
  speed now (factor ``vehicle_stopped``) rather than "never".
* **Start time**: the position time when GPS is fresh; ``as_of`` otherwise (a
  vehicle that went quiet is not assumed to have kept moving).
* **Arrival**: within ``arrival_radius_m`` of the destination the ETA is the
  position time (basis ``arrived``).
* **No usable position**: if the shipment is in transit with a planned
  duration, the schedule (transit start + planned duration) is returned with
  low confidence (basis ``planned_schedule``); otherwise there is no ETA.
* **Stale GPS** (older than ``stale_seconds``): no ETA (confidence
  ``unknown``). An estimate from a position that old would look precise and
  mean nothing.

Confidence starts ``high`` and is capped by every weakness: straight-line
route, few samples or a stopped vehicle (``medium``), default speed or GPS
older than ``fresh_seconds`` (``low``).

Stability: :func:`stabilise` keeps the previous ETA when the new one moves by
less than ``deadband_seconds``; speed smoothing does the rest. Consumers are
notified only of changes of at least ``change_event_seconds``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from app.models.enums import EtaBasis, EtaConfidence, MovementState

_RANK = {
    EtaConfidence.HIGH: 3,
    EtaConfidence.MEDIUM: 2,
    EtaConfidence.LOW: 1,
    EtaConfidence.UNKNOWN: 0,
}


def _cap(current: EtaConfidence, ceiling: EtaConfidence) -> EtaConfidence:
    return current if _RANK[current] <= _RANK[ceiling] else ceiling


class RouteKind(StrEnum):
    PLANNED = "planned_route"
    STRAIGHT_LINE = "straight_line"


@dataclass(frozen=True, slots=True)
class EtaConfig:
    default_speed_kmph: float = 50.0
    min_speed_kmph: float = 10.0
    max_speed_kmph: float = 110.0
    observed_weight: float = 0.7
    min_speed_samples: int = 3
    fresh_seconds: float = 300.0
    stale_seconds: float = 1_800.0
    straight_line_detour_factor: float = 1.25
    arrival_radius_m: float = 250.0
    deadband_seconds: float = 60.0
    change_event_seconds: float = 300.0

    def __post_init__(self) -> None:
        if not 0 < self.min_speed_kmph <= self.default_speed_kmph <= self.max_speed_kmph:
            raise ValueError("speeds must satisfy 0 < min <= default <= max")
        if not 0 <= self.observed_weight <= 1:
            raise ValueError("observed_weight must be in [0, 1]")
        if self.min_speed_samples < 1:
            raise ValueError("min_speed_samples must be at least 1")
        if not 0 < self.fresh_seconds < self.stale_seconds:
            raise ValueError("fresh_seconds must be positive and below stale_seconds")
        if self.straight_line_detour_factor < 1:
            raise ValueError("straight_line_detour_factor must be at least 1")
        if self.arrival_radius_m <= 0:
            raise ValueError("arrival_radius_m must be positive")
        if self.deadband_seconds < 0 or self.change_event_seconds < 0:
            raise ValueError("deadband and change thresholds must not be negative")


@dataclass(frozen=True, slots=True)
class Factor:
    code: str
    message: str

    def as_dict(self) -> dict[str, str]:
        return {"code": self.code, "message": self.message}


@dataclass(frozen=True, slots=True)
class EtaInputs:
    as_of: datetime
    position_at: datetime | None = None
    remaining_m: float | None = None
    route_kind: RouteKind | None = None
    planned_distance_m: float | None = None
    planned_duration_s: float | None = None
    observed_speed_kmph: float | None = None
    speed_samples: int = 0
    movement_state: MovementState = MovementState.UNKNOWN
    stopped_since: datetime | None = None
    transit_started_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class EtaResult:
    eta: datetime | None
    computed_at: datetime
    confidence: EtaConfidence
    basis: EtaBasis
    remaining_m: float | None = None
    travel_seconds: float | None = None
    speed_kmph: float | None = None
    gps_age_seconds: float | None = None
    factors: tuple[Factor, ...] = field(default_factory=tuple)

    def explanation(self) -> dict[str, Any]:
        return {
            "basis": self.basis.value,
            "confidence": self.confidence.value,
            "speed_kmph": None if self.speed_kmph is None else round(self.speed_kmph, 1),
            "remaining_m": None if self.remaining_m is None else round(self.remaining_m, 1),
            "travel_seconds": None if self.travel_seconds is None else round(self.travel_seconds),
            "gps_age_seconds": None
            if self.gps_age_seconds is None
            else round(self.gps_age_seconds),
            "factors": [factor.as_dict() for factor in self.factors],
        }


def planned_speed_kmph(distance_m: float | None, duration_s: float | None) -> float | None:
    if not distance_m or not duration_s or distance_m <= 0 or duration_s <= 0:
        return None
    return distance_m / duration_s * 3.6


def estimate(inputs: EtaInputs, config: EtaConfig) -> EtaResult:
    """Estimate the arrival time (see the module docstring)."""
    factors: list[Factor] = []
    as_of = inputs.as_of
    planned_kmph = planned_speed_kmph(inputs.planned_distance_m, inputs.planned_duration_s)

    if inputs.remaining_m is None or inputs.position_at is None:
        factors.append(Factor("no_gps", "No usable GPS position for the carrying vehicle."))
        if inputs.transit_started_at is not None and inputs.planned_duration_s:
            eta = inputs.transit_started_at + timedelta(seconds=inputs.planned_duration_s)
            factors.append(
                Factor(
                    "planned_schedule",
                    "ETA is the transit start plus the planned route duration.",
                )
            )
            return EtaResult(
                eta=max(eta, as_of),
                computed_at=as_of,
                confidence=EtaConfidence.LOW,
                basis=EtaBasis.PLANNED_SCHEDULE,
                factors=tuple(factors),
            )
        return EtaResult(
            eta=None,
            computed_at=as_of,
            confidence=EtaConfidence.UNKNOWN,
            basis=EtaBasis.NONE,
            factors=tuple(factors),
        )

    age = max(0.0, (as_of - inputs.position_at).total_seconds())
    if age > config.stale_seconds:
        factors.append(
            Factor(
                "gps_stale",
                f"The last GPS position is {round(age)} s old (limit "
                f"{round(config.stale_seconds)} s); no ETA is estimated.",
            )
        )
        return EtaResult(
            eta=None,
            computed_at=as_of,
            confidence=EtaConfidence.UNKNOWN,
            basis=EtaBasis.NONE,
            remaining_m=inputs.remaining_m,
            gps_age_seconds=age,
            factors=tuple(factors),
        )

    confidence = EtaConfidence.HIGH
    if age > config.fresh_seconds:
        confidence = _cap(confidence, EtaConfidence.LOW)
        factors.append(
            Factor(
                "gps_aging",
                f"The last GPS position is {round(age)} s old; the vehicle is assumed to "
                "be where it was last seen.",
            )
        )

    remaining = inputs.remaining_m
    if remaining <= config.arrival_radius_m:
        factors.append(Factor("arrived", "The vehicle is at the destination."))
        return EtaResult(
            eta=inputs.position_at,
            computed_at=as_of,
            confidence=confidence,
            basis=EtaBasis.ARRIVED,
            remaining_m=remaining,
            travel_seconds=0.0,
            gps_age_seconds=age,
            factors=tuple(factors),
        )

    if inputs.route_kind is RouteKind.STRAIGHT_LINE:
        remaining *= config.straight_line_detour_factor
        confidence = _cap(confidence, EtaConfidence.MEDIUM)
        factors.append(
            Factor(
                "straight_line_route",
                "No planned route: the straight-line distance is increased by "
                f"{config.straight_line_detour_factor:g}x for roads.",
            )
        )

    observed = inputs.observed_speed_kmph
    samples = inputs.speed_samples
    if observed is not None and samples > 0:
        weight = config.observed_weight * min(1.0, samples / config.min_speed_samples)
        if samples < config.min_speed_samples:
            confidence = _cap(confidence, EtaConfidence.MEDIUM)
            factors.append(
                Factor(
                    "few_speed_samples",
                    f"Only {samples} moving-speed observation(s) so far.",
                )
            )
        if planned_kmph is not None:
            speed = weight * observed + (1 - weight) * planned_kmph
            basis = EtaBasis.BLENDED
            factors.append(
                Factor(
                    "blended_speed",
                    f"Observed speed {observed:.0f} km/h blended with planned speed "
                    f"{planned_kmph:.0f} km/h (observed weight {weight:.2f}).",
                )
            )
        else:
            speed = observed
            basis = EtaBasis.OBSERVED_SPEED
            factors.append(
                Factor("observed_speed", f"Smoothed observed speed {observed:.0f} km/h.")
            )
    elif planned_kmph is not None:
        speed = planned_kmph
        basis = EtaBasis.PLANNED_SPEED
        factors.append(
            Factor("planned_speed", f"No observed speed yet; planned speed {speed:.0f} km/h.")
        )
    else:
        speed = config.default_speed_kmph
        basis = EtaBasis.DEFAULT_SPEED
        confidence = _cap(confidence, EtaConfidence.LOW)
        factors.append(
            Factor(
                "no_speed_information",
                f"No observed or planned speed; default {speed:.0f} km/h is assumed.",
            )
        )

    clamped = min(max(speed, config.min_speed_kmph), config.max_speed_kmph)
    if clamped != speed:
        factors.append(
            Factor(
                "speed_clamped",
                f"Speed {speed:.0f} km/h was limited to {clamped:.0f} km/h.",
            )
        )
    speed = clamped

    if inputs.movement_state is MovementState.STOPPED:
        confidence = _cap(confidence, EtaConfidence.MEDIUM)
        since = (
            ""
            if inputs.stopped_since is None
            else f" since {inputs.stopped_since.isoformat(timespec='seconds')}"
        )
        factors.append(
            Factor(
                "vehicle_stopped",
                f"The vehicle is stopped{since}; it is assumed to resume now.",
            )
        )

    travel = remaining / (speed / 3.6)
    start = (
        inputs.position_at
        if age <= config.fresh_seconds and inputs.movement_state is not MovementState.STOPPED
        else as_of
    )
    return EtaResult(
        eta=start + timedelta(seconds=travel),
        computed_at=as_of,
        confidence=confidence,
        basis=basis,
        remaining_m=remaining,
        travel_seconds=travel,
        speed_kmph=speed,
        gps_age_seconds=age,
        factors=tuple(factors),
    )


def stabilise(
    previous: datetime | None, current: datetime | None, config: EtaConfig
) -> datetime | None:
    """Keep ``previous`` when ``current`` moved by less than the deadband."""
    if previous is None or current is None:
        return current
    if abs((current - previous).total_seconds()) < config.deadband_seconds:
        return previous
    return current


def is_significant_change(
    previous: datetime | None, current: datetime | None, config: EtaConfig
) -> bool:
    """Whether consumers should be told about the change."""
    if (previous is None) != (current is None):
        return True
    if previous is None or current is None:
        return False
    return abs((current - previous).total_seconds()) >= config.change_event_seconds
