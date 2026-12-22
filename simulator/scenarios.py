"""Deterministic shipment-intelligence demo scenarios.

Each scenario is a *timeline*: GPS fixes at offsets (seconds) from the start of
the scenario, a planned route and a delivery window, plus the outcome the
intelligence engine is expected to reach. Nothing here talks to the network;
:mod:`simulator.scenario_runner` turns a scenario into real API calls and real
GPS ingestion.

Timelines end in the past (the runner anchors them so the last fix is just
before "now"): the ingest API accepts past fixes, and the engine evaluates
each fix as of its own ``recorded_at``, so an hour-long journey is replayed in
seconds with exactly the outcome it would have had live.

Every value derives from ``(scenario name, seed, copy)``, so a run is
reproducible.
"""

from __future__ import annotations

import itertools
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from random import Random

EARTH_RADIUS_M = 6_371_008.8
#: Region the demo journeys are placed in (rural northern Germany).
REGION = ((52.6, 53.4), (9.5, 12.5))

Point = tuple[float, float]


@dataclass(frozen=True, slots=True)
class Fix:
    offset_s: float
    latitude: float
    longitude: float
    speed_kmph: float


@dataclass(frozen=True, slots=True)
class Expectation:
    """What the engine should conclude once every fix has been processed."""

    delay_status: str | None = None
    shipment_status: str = "in_transit"
    vehicle_events: tuple[str, ...] = ()
    shipment_events: tuple[str, ...] = ()
    alerts: tuple[str, ...] = ()
    resolved_alerts: tuple[str, ...] = ()
    #: Reached only through the alert monitor's sweep (GPS alone cannot tell).
    needs_monitor: bool = False
    notes: str = ""


@dataclass(frozen=True, slots=True)
class Journey:
    """One vehicle carrying one shipment through one timeline."""

    stops: tuple[Point, ...]
    fixes: tuple[Fix, ...]
    #: Offsets (s) of the delivery window from the scenario start; None = unset.
    expected_offset_s: float | None
    latest_offset_s: float | None
    #: Silence after the last fix before "now" (s): the runner anchors on it.
    tail_s: float = 30.0
    deliver: bool = False
    #: Seconds to wait between fixes when publishing (see the deviation scenarios).
    pace_s: float = 0.0
    expectation: Expectation = field(default_factory=Expectation)

    @property
    def span_s(self) -> float:
        return (self.fixes[-1].offset_s if self.fixes else 0.0) + self.tail_s


@dataclass(frozen=True, slots=True)
class Scenario:
    name: str
    description: str
    journeys: tuple[Journey, ...]


# ---------------------------------------------------------------------------
# geometry
# ---------------------------------------------------------------------------
def offset(point: Point, north_m: float = 0.0, east_m: float = 0.0) -> Point:
    dlat = math.degrees(north_m / EARTH_RADIUS_M)
    dlon = math.degrees(east_m / (EARTH_RADIUS_M * math.cos(math.radians(point[0]))))
    return point[0] + dlat, point[1] + dlon


def _distance(a: Point, b: Point) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(min(1.0, h)))


class Path:
    """A polyline that can be walked by distance (linear interpolation: short legs)."""

    def __init__(self, points: tuple[Point, ...]) -> None:
        self.points = points
        self.cumulative = [0.0]
        for a, b in itertools.pairwise(points):
            self.cumulative.append(self.cumulative[-1] + _distance(a, b))

    @property
    def length(self) -> float:
        return self.cumulative[-1]

    def at(self, along_m: float) -> Point:
        along = min(max(along_m, 0.0), self.length)
        for index in range(1, len(self.cumulative)):
            if along <= self.cumulative[index] or index == len(self.cumulative) - 1:
                start, end = self.points[index - 1], self.points[index]
                leg = self.cumulative[index] - self.cumulative[index - 1]
                fraction = 0.0 if leg == 0 else (along - self.cumulative[index - 1]) / leg
                return (
                    start[0] + (end[0] - start[0]) * fraction,
                    start[1] + (end[1] - start[1]) * fraction,
                )
        return self.points[-1]


class Timeline:
    """Builds fixes: parked periods, drives along a path, detours and gaps."""

    def __init__(self, rng: Random) -> None:
        self.rng = rng
        self.t = 0.0
        self.fixes: list[Fix] = []
        self.position: Point | None = None

    def _fix(self, point: Point, speed: float) -> None:
        # Sub-meter jitter keeps fixes realistic without moving anything.
        jitter = offset(point, self.rng.uniform(-3, 3), self.rng.uniform(-3, 3))
        self.fixes.append(Fix(round(self.t, 1), jitter[0], jitter[1], round(speed, 1)))
        self.position = point

    def park(self, point: Point, seconds: float, *, every_s: float = 120.0) -> Timeline:
        end = self.t + seconds
        if self.fixes and self.fixes[-1].offset_s >= round(self.t, 1):
            self.t += every_s  # a fix already exists at this instant (end of a drive)
        while self.t < end:
            self._fix(point, 0.0)
            self.t += every_s
        self.t = end
        return self

    def drive(
        self,
        path: Path,
        *,
        from_m: float,
        to_m: float,
        kmph: float,
        every_s: float = 60.0,
    ) -> Timeline:
        step = kmph / 3.6 * every_s
        along = from_m
        while along < to_m - 1e-6:
            moved = min(step, to_m - along)
            along += moved
            self.t += every_s * moved / step
            self._fix(path.at(along), kmph * self.rng.uniform(0.95, 1.05))
        return self

    def gap(self, seconds: float) -> Timeline:
        self.t += seconds
        return self

    def build(self) -> tuple[Fix, ...]:
        return tuple(self.fixes)


# ---------------------------------------------------------------------------
# scenarios
# ---------------------------------------------------------------------------
def _layout(rng: Random) -> tuple[tuple[Point, ...], Path]:
    """Depot -> waypoint 15 km east -> customer 15 km north (30 km planned)."""
    (lat_lo, lat_hi), (lon_lo, lon_hi) = REGION
    depot = (rng.uniform(lat_lo, lat_hi), rng.uniform(lon_lo, lon_hi))
    waypoint = offset(depot, 0, 15_000)
    customer = offset(waypoint, 15_000, 0)
    stops = (depot, waypoint, customer)
    return stops, Path(stops)


MINUTE = 60.0
PRELUDE_S = 5 * MINUTE  # parked at the depot before departure


def normal_delivery(rng: Random) -> Journey:
    stops, path = _layout(rng)
    fixes = (
        Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=18_000, kmph=60).build()
    )
    return Journey(
        stops,
        fixes,
        expected_offset_s=PRELUDE_S + 60 * MINUTE,
        latest_offset_s=PRELUDE_S + 90 * MINUTE,
        expectation=Expectation(
            delay_status="on_time",
            vehicle_events=("vehicle.trip_started",),
            shipment_events=("shipment.eta.updated",),
            notes="En route, well inside the window.",
        ),
    )


def at_risk(rng: Random) -> Journey:
    stops, path = _layout(rng)
    fixes = (
        Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=8_000, kmph=50).build()
    )
    return Journey(
        stops,
        fixes,
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 44 * MINUTE,  # ETA ~36 min after departure
        expectation=Expectation(
            delay_status="at_risk",
            shipment_events=("shipment.at_risk",),
            notes="ETA a few minutes before the deadline (inside the at-risk margin).",
        ),
    )


def delayed(rng: Random) -> Journey:
    stops, path = _layout(rng)
    fixes = (
        Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=8_000, kmph=50).build()
    )
    return Journey(
        stops,
        fixes,
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 25 * MINUTE,
        expectation=Expectation(
            delay_status="delayed",
            shipment_events=("shipment.delayed",),
            alerts=("SHIPMENT_DELAY",),
            notes="ETA about ten minutes after the deadline.",
        ),
    )


def severe_delay(rng: Random) -> Journey:
    stops, _ = _layout(rng)
    fixes = Timeline(rng).park(stops[0], 100 * MINUTE).build()
    return Journey(
        stops,
        fixes,
        expected_offset_s=None,
        latest_offset_s=20 * MINUTE,
        expectation=Expectation(
            delay_status="severely_delayed",
            shipment_events=("shipment.severely_delayed",),
            alerts=("SHIPMENT_DELAY",),
            notes="Never left the depot; the deadline passed more than an hour ago.",
        ),
    )


def _detour(rng: Random, *, rejoin: bool) -> Journey:
    stops, path = _layout(rng)
    timeline = Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=8_000, kmph=60)
    leave = path.at(8_000)
    away = Path((leave, offset(leave, -3_500, 1_500), offset(leave, -3_500, 5_000)))
    timeline.drive(away, from_m=0, to_m=away.length, kmph=50)
    if rejoin:
        back = Path((away.points[-1], path.at(13_000)))
        timeline.drive(back, from_m=0, to_m=back.length, kmph=50)
        timeline.drive(path, from_m=13_000, to_m=18_000, kmph=60)
    expectation = (
        Expectation(
            vehicle_events=("vehicle.route_deviation", "vehicle.route_rejoined"),
            resolved_alerts=("ROUTE_DEVIATION",),
            notes="Left the planned route for a 3.5 km detour, then rejoined it.",
        )
        if rejoin
        else Expectation(
            vehicle_events=("vehicle.route_deviation",),
            alerts=("ROUTE_DEVIATION",),
            notes="Still 3.5 km off the planned route.",
        )
    )
    return Journey(
        stops,
        timeline.build(),
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 3 * 60 * MINUTE,
        # Deviation needs the persisted history of earlier fixes (the GPS worker
        # is a separate consumer group): publish slowly enough for it to keep up.
        pace_s=0.5,
        expectation=expectation,
    )


def deviation(rng: Random) -> Journey:
    return _detour(rng, rejoin=False)


def rejoin(rng: Random) -> Journey:
    return _detour(rng, rejoin=True)


def long_stop(rng: Random) -> Journey:
    stops, path = _layout(rng)
    timeline = Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=10_000, kmph=60)
    timeline.park(path.at(10_000), 26 * MINUTE, every_s=60)
    timeline.drive(path, from_m=10_000, to_m=15_000, kmph=60)
    return Journey(
        stops,
        timeline.build(),
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 3 * 60 * MINUTE,
        expectation=Expectation(
            vehicle_events=(
                "vehicle.stop_started",
                "vehicle.prolonged_stop",
                "vehicle.stop_completed",
            ),
            resolved_alerts=("PROLONGED_STOP",),
            notes="A 26 minute stop mid-route (prolonged after 20), then onwards.",
        ),
    )


def inactivity(rng: Random) -> Journey:
    stops, path = _layout(rng)
    fixes = (
        Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=8_000, kmph=60).build()
    )
    return Journey(
        stops,
        fixes,
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 40 * MINUTE,
        tail_s=70 * MINUTE,
        expectation=Expectation(
            delay_status="delayed",
            shipment_events=("shipment.at_risk", "shipment.delayed"),
            alerts=("SHIPMENT_DELAY",),
            needs_monitor=True,
            notes=(
                "The device went silent 70 minutes ago. The alert monitor's sweep marks "
                "the shipment delayed once the deadline passes (needs the monitor "
                "running); VEHICLE_INACTIVE follows ALERT_INACTIVITY_THRESHOLD_SECONDS "
                "of real time after ingestion."
            ),
        ),
    )


def gps_interruption(rng: Random) -> Journey:
    stops, path = _layout(rng)
    timeline = Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=8_000, kmph=60)
    timeline.gap(18 * MINUTE)  # tunnel / dead zone while driving 18 km
    timeline.drive(path, from_m=26_000, to_m=28_000, kmph=60)
    return Journey(
        stops,
        timeline.build(),
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 90 * MINUTE,
        expectation=Expectation(
            delay_status="on_time",
            vehicle_events=("vehicle.trip_started",),
            notes="An 18 minute blackout while driving: one trip, no invented stop.",
        ),
    )


def gps_recovery(rng: Random) -> Journey:
    stops, path = _layout(rng)
    timeline = Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=10_000, kmph=60)
    # The device dies as the vehicle pulls up and wakes 30 minutes later at the
    # same place: the stop is back-dated to the last fix before the gap.
    rest = path.at(10_000)
    timeline.gap(30 * MINUTE).park(rest, 4 * MINUTE, every_s=60)
    timeline.drive(path, from_m=10_000, to_m=14_000, kmph=60)
    return Journey(
        stops,
        timeline.build(),
        expected_offset_s=None,
        latest_offset_s=PRELUDE_S + 3 * 60 * MINUTE,
        expectation=Expectation(
            vehicle_events=(
                "vehicle.stop_started",
                "vehicle.prolonged_stop",
                "vehicle.stop_completed",
            ),
            notes=(
                "Device off for 30 minutes while parked; the stop is back-dated across "
                "the gap (gap_inferred) and the trip continues."
            ),
        ),
    )


def completed_delivery(rng: Random) -> Journey:
    stops, path = _layout(rng)
    timeline = (
        Timeline(rng).park(stops[0], PRELUDE_S).drive(path, from_m=0, to_m=path.length, kmph=60)
    )
    timeline.park(stops[-1], 8 * MINUTE, every_s=60)
    return Journey(
        stops,
        timeline.build(),
        expected_offset_s=PRELUDE_S + 45 * MINUTE,
        latest_offset_s=PRELUDE_S + 60 * MINUTE,
        deliver=True,
        expectation=Expectation(
            delay_status="delivered",
            shipment_status="delivered",
            vehicle_events=("vehicle.trip_started", "vehicle.trip_completed"),
            notes="Arrives, parks at the customer (trip completes on arrival), delivered.",
        ),
    )


def multi_vehicle(rng: Random, fleet_size: int) -> tuple[Journey, ...]:
    journeys = []
    for _ in range(fleet_size):
        stops, path = _layout(rng)
        speed = rng.uniform(45, 70)
        distance = rng.uniform(8_000, 20_000)
        fixes = (
            Timeline(rng)
            .park(stops[0], PRELUDE_S + rng.uniform(0, 10) * MINUTE)
            .drive(path, from_m=0, to_m=distance, kmph=speed)
            .build()
        )
        journeys.append(
            Journey(
                stops,
                fixes,
                expected_offset_s=None,
                latest_offset_s=PRELUDE_S + 2 * 60 * MINUTE,
                expectation=Expectation(
                    delay_status="on_time",
                    vehicle_events=("vehicle.trip_started",),
                ),
            )
        )
    return tuple(journeys)


SINGLE: dict[str, tuple[Callable[[Random], Journey], str]] = {
    "normal_delivery": (normal_delivery, "On-time journey in progress."),
    "at_risk": (at_risk, "ETA inside the at-risk margin of the deadline."),
    "delayed": (delayed, "ETA after the deadline."),
    "severe_delay": (severe_delay, "Deadline passed more than an hour ago."),
    "deviation": (deviation, "Off the planned route."),
    "rejoin": (rejoin, "Off the planned route, then back on it."),
    "long_stop": (long_stop, "Prolonged stop mid-route."),
    "inactivity": (inactivity, "Device silent; deadline passes without news."),
    "gps_interruption": (gps_interruption, "GPS blackout while driving."),
    "gps_recovery": (gps_recovery, "GPS off while parked, then recovers."),
    "completed_delivery": (completed_delivery, "Arrival and delivery."),
}
NAMES = (*SINGLE, "multi_vehicle")


def _rng(name: str, seed: int, copy: int) -> Random:
    # String seeds are hashed deterministically by Random (not by hash()).
    return Random(f"{name}:{seed}:{copy}")


def build(name: str, *, seed: int, copy: int = 0, fleet_size: int = 5) -> Scenario:
    if name == "multi_vehicle":
        if fleet_size < 1:
            raise ValueError("fleet_size must be at least 1")
        return Scenario(
            name,
            f"{fleet_size} vehicles on staggered on-time journeys.",
            multi_vehicle(_rng(name, seed, copy), fleet_size),
        )
    if name not in SINGLE:
        raise ValueError(f"unknown scenario {name!r}; choose from {', '.join(NAMES)}")
    factory, description = SINGLE[name]
    return Scenario(name, description, (factory(_rng(name, seed, copy)),))
