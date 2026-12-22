"""Route polylines: validation, length and projection of a position.

A route geometry is an ordered list of ``(latitude, longitude)`` vertices. Each
edge is a great-circle segment, so lengths and distances are exact on the
spherical Earth model of :mod:`app.services.geometry` (below 0.5 % from
WGS-84), independent of how long a segment is.

Projection answers "where on the route is this vehicle?": the closest point of
the polyline, how far it is (cross-track distance) and how far along the route
it lies. Routes can pass the same place twice (loops, out-and-back legs), so a
caller may pass the previously known progress as a *hint*: segments that would
move the vehicle more than ``backtrack_tolerance_m`` backwards are only used
when no other segment matches at all.
"""

from __future__ import annotations

import itertools
import math
from collections.abc import Sequence
from dataclasses import dataclass

from app.services.geometry import (
    EARTH_RADIUS_METERS,
    GeometryError,
    Point,
    haversine_meters,
    project_to_segment,
)

MAX_ROUTE_POINTS = 10_000
#: Consecutive vertices closer than this are merged (GPS-trace style input).
DUPLICATE_VERTEX_METERS = 0.5
#: Segments whose distance to a position differs by less than this are a tie.
AMBIGUITY_METERS = 25.0


def validate_point(latitude: object, longitude: object) -> Point:
    """Return a checked ``(lat, lon)`` or raise :class:`GeometryError`."""
    if isinstance(latitude, bool) or isinstance(longitude, bool):
        raise GeometryError("coordinates must be numbers")
    if not isinstance(latitude, int | float) or not isinstance(longitude, int | float):
        raise GeometryError("coordinates must be numbers")
    lat, lon = float(latitude), float(longitude)
    if not (math.isfinite(lat) and math.isfinite(lon)):
        raise GeometryError("coordinates must be finite")
    if not -90.0 <= lat <= 90.0:
        raise GeometryError("latitude must be between -90 and 90")
    if not -180.0 <= lon <= 180.0:
        raise GeometryError("longitude must be between -180 and 180")
    return lat, lon


@dataclass(frozen=True, slots=True)
class RouteProjection:
    """Where a position lies relative to a route."""

    #: Shortest distance from the position to the route polyline.
    distance_m: float
    #: Distance from the route start to the closest point, along the route.
    along_m: float
    #: Remaining distance along the route from the closest point.
    remaining_m: float
    #: ``along_m / total``, between 0 and 1.
    progress: float
    #: Index of the matched segment (vertex ``i`` to ``i + 1``).
    segment_index: int


@dataclass(frozen=True, slots=True)
class RouteGeometry:
    """An immutable, validated route polyline with cumulative distances."""

    points: tuple[Point, ...]
    cumulative_m: tuple[float, ...]

    @classmethod
    def from_points(
        cls, points: Sequence[Sequence[float]], *, max_points: int = MAX_ROUTE_POINTS
    ) -> RouteGeometry:
        """Validate and build a geometry.

        Raises :class:`GeometryError` for fewer than two distinct vertices,
        too many vertices or an invalid coordinate.
        """
        if len(points) > max_points:
            raise GeometryError(f"a route may have at most {max_points} points")
        cleaned: list[Point] = []
        for raw in points:
            if len(raw) != 2:
                raise GeometryError("each route point must be [latitude, longitude]")
            point = validate_point(raw[0], raw[1])
            if cleaned and haversine_meters(cleaned[-1], point) < DUPLICATE_VERTEX_METERS:
                continue
            cleaned.append(point)
        if len(cleaned) < 2:
            raise GeometryError("a route needs at least two distinct points")
        cumulative = [0.0]
        for start, end in itertools.pairwise(cleaned):
            cumulative.append(cumulative[-1] + haversine_meters(start, end))
        return cls(tuple(cleaned), tuple(cumulative))

    @property
    def total_m(self) -> float:
        return self.cumulative_m[-1]

    @property
    def origin(self) -> Point:
        return self.points[0]

    @property
    def destination(self) -> Point:
        return self.points[-1]

    def point_at(self, along_m: float) -> Point:
        """Interpolated position ``along_m`` meters from the start (clamped)."""
        along = min(max(along_m, 0.0), self.total_m)
        for index in range(len(self.points) - 1):
            start_m, end_m = self.cumulative_m[index], self.cumulative_m[index + 1]
            if along <= end_m or index == len(self.points) - 2:
                span = end_m - start_m
                fraction = 0.0 if span == 0 else (along - start_m) / span
                return _interpolate(self.points[index], self.points[index + 1], fraction)
        return self.destination  # pragma: no cover - loop always returns

    def project(
        self,
        point: Point,
        *,
        hint_along_m: float | None = None,
        backtrack_tolerance_m: float = 500.0,
    ) -> RouteProjection:
        """Project ``point`` onto the route (see the module docstring)."""
        floor = None if hint_along_m is None else hint_along_m - backtrack_tolerance_m
        candidates: list[tuple[float, float, int]] = []
        for index in range(len(self.points) - 1):
            distance, along = project_to_segment(point, self.points[index], self.points[index + 1])
            candidates.append((distance, self.cumulative_m[index] + along, index))
        eligible = [c for c in candidates if floor is None or c[1] >= floor] or candidates
        nearest = min(c[0] for c in eligible)
        # Segments matching (almost) equally well - the same road travelled
        # twice - are a tie, broken by continuity with the previous progress
        # (or by the earliest position when there is none).
        tied = [c for c in eligible if c[0] <= nearest + AMBIGUITY_METERS]
        reference = 0.0 if hint_along_m is None else hint_along_m
        distance, along_total, index = min(tied, key=lambda c: (abs(c[1] - reference), c[1]))
        total = self.total_m
        return RouteProjection(
            distance_m=distance,
            along_m=along_total,
            remaining_m=max(0.0, total - along_total),
            progress=0.0 if total == 0 else min(1.0, along_total / total),
            segment_index=index,
        )


def _interpolate(start: Point, end: Point, fraction: float) -> Point:
    """Great-circle interpolation between two points."""
    if fraction <= 0:
        return start
    if fraction >= 1:
        return end
    lat1, lon1 = math.radians(start[0]), math.radians(start[1])
    lat2, lon2 = math.radians(end[0]), math.radians(end[1])
    delta = haversine_meters(start, end) / EARTH_RADIUS_METERS
    if delta == 0:
        return start
    a = math.sin((1 - fraction) * delta) / math.sin(delta)
    b = math.sin(fraction * delta) / math.sin(delta)
    x = a * math.cos(lat1) * math.cos(lon1) + b * math.cos(lat2) * math.cos(lon2)
    y = a * math.cos(lat1) * math.sin(lon1) + b * math.cos(lat2) * math.sin(lon2)
    z = a * math.sin(lat1) + b * math.sin(lat2)
    return (
        math.degrees(math.atan2(z, math.hypot(x, y))),
        math.degrees(math.atan2(y, x)),
    )
