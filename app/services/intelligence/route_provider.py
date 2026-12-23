"""Route planning behind a provider interface.

FleetPulse does not depend on a mapping service. A route is planned from its
ordered stops (origin, waypoints, destination) by a :class:`RouteProvider`:

* :class:`StraightLineRouteProvider` (the default and the only one shipped)
  joins the stops with great-circle segments and derives the planned duration
  from a configured planning speed. It is deterministic and works offline;
  it underestimates road distance, which the ETA engine reports as a factor.
* A road-network provider (OSRM, Valhalla, a commercial API, ...) can be added
  by implementing :class:`RouteProvider`. Nothing in the domain depends on a
  provider: routes store the planned geometry, distance and duration they were
  created with, so changing providers never rewrites history.

A client may also submit its own geometry (for example from a planning tool).
:func:`plan_from_geometry` then only *checks* it: it must start at the origin,
end at the destination and pass every waypoint in order.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from app.services.geometry import GeometryError, Point, haversine_meters
from app.services.intelligence.route_geometry import RouteGeometry

#: How close a supplied geometry must pass to each stop.
DEFAULT_STOP_TOLERANCE_METERS = 1_000.0


@dataclass(frozen=True, slots=True)
class PlannedRoute:
    geometry: RouteGeometry
    distance_m: float
    duration_s: int
    provider: str


class RouteProvider(Protocol):
    """Plans a route through ordered stops."""

    name: str

    async def plan(self, stops: Sequence[Point]) -> PlannedRoute: ...


def _duration_s(distance_m: float, speed_kmph: float) -> int:
    if speed_kmph <= 0:
        raise ValueError("planning speed must be positive")
    return max(1, round(distance_m / (speed_kmph / 3.6)))


class StraightLineRouteProvider:
    """Great-circle segments between the stops; duration from a planning speed."""

    name = "straight_line"

    def __init__(self, *, planning_speed_kmph: float) -> None:
        if planning_speed_kmph <= 0:
            raise ValueError("planning_speed_kmph must be positive")
        self._speed = planning_speed_kmph

    async def plan(self, stops: Sequence[Point]) -> PlannedRoute:
        geometry = RouteGeometry.from_points(stops)
        return PlannedRoute(
            geometry=geometry,
            distance_m=geometry.total_m,
            duration_s=_duration_s(geometry.total_m, self._speed),
            provider=self.name,
        )


def plan_from_geometry(
    stops: Sequence[Point],
    geometry_points: Sequence[Sequence[float]],
    *,
    planning_speed_kmph: float,
    tolerance_m: float = DEFAULT_STOP_TOLERANCE_METERS,
) -> PlannedRoute:
    """Validate a client-supplied geometry against the ordered stops."""
    geometry = RouteGeometry.from_points(geometry_points)
    if haversine_meters(geometry.origin, stops[0]) > tolerance_m:
        raise GeometryError(
            f"the route geometry must start within {tolerance_m:.0f} m of the origin"
        )
    if haversine_meters(geometry.destination, stops[-1]) > tolerance_m:
        raise GeometryError(
            f"the route geometry must end within {tolerance_m:.0f} m of the destination"
        )
    along = 0.0
    for index, stop in enumerate(stops[1:-1], start=1):
        projection = geometry.project(stop, hint_along_m=along, backtrack_tolerance_m=0.0)
        if projection.distance_m > tolerance_m or projection.along_m < along:
            raise GeometryError(
                f"the route geometry must pass waypoint {index} (within "
                f"{tolerance_m:.0f} m) after the previous stops"
            )
        along = projection.along_m
    return PlannedRoute(
        geometry=geometry,
        distance_m=geometry.total_m,
        duration_s=_duration_s(geometry.total_m, planning_speed_kmph),
        provider="supplied",
    )
