"""What the demo vehicles' trackers recorded until now.

Built with the timelines of :mod:`simulator.scenarios`. The same anchor always gives
the same positions, and a position keeps its event id within one seed, so sending
them again after an interruption stores nothing twice.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from random import Random
from uuid import NAMESPACE_URL, UUID, uuid5

from app.schemas.gps import GpsEvent
from simulator.demo import fleet
from simulator.geo import haversine_km, initial_bearing_degrees
from simulator.scenarios import Path, Timeline, offset

MINUTE = 60.0
#: Parked before departure and after arrival, with the tracker on.
PRELUDE_S = 6 * MINUTE
ARRIVAL_S = 8 * MINUTE
#: From the arrival to the journey home.
UNLOADING = timedelta(minutes=50)

#: (km/h, seconds between two positions)
_PACE = {
    "hamburg": (78.0, 180.0),
    "leipzig": (74.0, 150.0),
    "dresden": (72.0, 150.0),
    "oder": (66.0, 120.0),
    "city": (27.0, 60.0),
}
#: The refrigerated truck's bad day, in km along the route and minutes.
_BREAKDOWN_KM, _BREAKDOWN_MIN = 30.0, 45.0
_DETOUR_KM = (75.0, 92.0)


@dataclass(frozen=True, slots=True)
class PositionFix:
    at: datetime
    latitude: float
    longitude: float
    speed_kmph: float


@dataclass(frozen=True, slots=True)
class Drive:
    """One journey of one vehicle, with a shipment or empty."""

    vehicle: str
    route: str
    #: The shipment's reference.
    shipment: str | None
    departs: datetime
    fixes: tuple[PositionFix, ...]
    #: Distance covered along the route at the last position.
    progress_km: float
    under_way: bool = False
    leaves_route: bool = False

    @property
    def starts(self) -> datetime:
        return self.fixes[0].at

    @property
    def ends(self) -> datetime:
        return self.fixes[-1].at

    @property
    def arrived(self) -> datetime:
        """When it reached the end: the last moment at which it moved."""
        return max(fix.at for fix in self.fixes if fix.speed_kmph > 0)


def drives(anchor: datetime) -> list[Drive]:
    """Every journey, each vehicle's in the order in which it drove them."""
    found: list[Drive] = []
    for shipment in fleet.SHIPMENTS:
        if shipment.outcome == "in_transit":
            found.append(_under_way(shipment, anchor))
        elif shipment.outcome == "delivered":
            there = _whole(shipment, anchor)
            found.append(there)
            if shipment.returns:
                found.append(_home(there))
    return sorted(found, key=lambda drive: (drive.vehicle, drive.starts))


def _timeline(name: str) -> Timeline:
    return Timeline(Random(f"fleetpulse-demo:{name}"))


def _fixes(timeline: Timeline, starts: datetime) -> tuple[PositionFix, ...]:
    return tuple(
        PositionFix(
            starts + timedelta(seconds=fix.offset_s),
            round(fix.latitude, 6),
            round(fix.longitude, 6),
            fix.speed_kmph,
        )
        for fix in timeline.build()
    )


def _whole(shipment: fleet.DemoShipment, anchor: datetime) -> Drive:
    assert shipment.vehicle is not None
    departs = anchor - shipment.before
    path = Path(fleet.route(shipment.route).path)
    speed, every = _PACE[shipment.route]
    timeline = _timeline(shipment.reference).park(path.points[0], PRELUDE_S)
    timeline.drive(path, from_m=0, to_m=path.length, kmph=speed, every_s=every)
    timeline.park(path.points[-1], ARRIVAL_S)
    return Drive(
        shipment.vehicle,
        shipment.route,
        shipment.reference,
        departs,
        _fixes(timeline, departs - timedelta(seconds=PRELUDE_S)),
        path.length / 1000,
    )


def _home(there: Drive) -> Drive:
    """Back to the depot, empty; after an hour there the trip is over."""
    path = Path(tuple(reversed(fleet.route(there.route).path)))
    speed, every = _PACE[there.route]
    timeline = _timeline(f"{there.shipment}:home").park(path.points[0], PRELUDE_S)
    timeline.drive(path, from_m=0, to_m=path.length, kmph=speed * 1.05, every_s=every)
    timeline.park(path.points[-1], ARRIVAL_S).gap(65 * MINUTE).park(path.points[-1], 1)
    departs = there.arrived + UNLOADING
    fixes = _fixes(timeline, departs - timedelta(seconds=PRELUDE_S))
    return replace(there, shipment=None, departs=departs, fixes=fixes, progress_km=0.0)


def _under_way(shipment: fleet.DemoShipment, anchor: datetime) -> Drive:
    assert shipment.vehicle is not None
    departs = anchor - shipment.before
    path = Path(fleet.route(shipment.route).path)
    speed, every = _PACE[shipment.route]
    total = PRELUDE_S + shipment.before.total_seconds()
    timeline = _timeline(shipment.reference).park(path.points[0], PRELUDE_S)
    along = 0.0
    troubled = shipment.vehicle == "v03"
    if troubled:
        along = _bad_day(timeline, path, speed, every)
    # What is left of the time decides how far it came.
    goal = along + speed / 3.6 * (total - timeline.t)
    timeline.drive(path, from_m=along, to_m=goal, kmph=speed, every_s=every)
    return Drive(
        shipment.vehicle,
        shipment.route,
        shipment.reference,
        departs,
        _fixes(timeline, departs - timedelta(seconds=PRELUDE_S)),
        goal / 1000,
        under_way=True,
        leaves_route=troubled,
    )


def _bad_day(timeline: Timeline, path: Path, speed: float, every: float) -> float:
    """A breakdown, then a diversion around a closed road; returns the distance covered."""
    stop = _BREAKDOWN_KM * 1000
    leave, rejoin = (km * 1000 for km in _DETOUR_KM)
    timeline.drive(path, from_m=0, to_m=stop, kmph=speed, every_s=every)
    timeline.park(path.at(stop), _BREAKDOWN_MIN * MINUTE)
    timeline.drive(path, from_m=stop, to_m=leave, kmph=speed, every_s=every)
    aside = Path(
        (
            path.at(leave),
            offset(path.at(leave + 3000), east_m=5000),
            offset(path.at(rejoin - 3000), east_m=5000),
            path.at(rejoin),
        )
    )
    timeline.drive(aside, from_m=0, to_m=aside.length, kmph=55, every_s=every)
    return rejoin


def position_reports(
    drive: Drive, *, run: str, vehicle_id: UUID, shipment_id: UUID | None
) -> list[GpsEvent]:
    """The journey as its tracker reports it."""
    return [
        GpsEvent(
            event_id=uuid5(NAMESPACE_URL, f"fleetpulse-demo:{run}:{vehicle_id}:{fix.at}"),
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            latitude=fix.latitude,
            longitude=fix.longitude,
            speed_kmph=fix.speed_kmph,
            heading=_heading(drive.fixes, index),
            recorded_at=fix.at,
        )
        for index, fix in enumerate(drive.fixes)
    ]


def _heading(fixes: Sequence[PositionFix], index: int) -> float | None:
    """Where it came from tells where it is going; a parked tracker does not know."""
    if index == 0 or fixes[index].speed_kmph == 0:
        return None
    a, b = fixes[index - 1], fixes[index]
    ends = (a.latitude, a.longitude, b.latitude, b.longitude)
    if haversine_km(*ends) < 0.02:
        return None
    return round(initial_bearing_degrees(*ends), 1)
