"""Pure geometry for geofences and route deviation. No I/O, no framework imports.

Conventions
-----------
- A point is ``(latitude, longitude)`` in decimal degrees.
- Distances are meters on a spherical Earth (mean radius). The haversine error
  against the WGS-84 ellipsoid is below 0.5 %, far below GPS noise for the
  distances geofencing cares about.
- **Circles** use great-circle distance and are *inclusive*: a point exactly
  ``radius`` meters from the center is inside.
- **Polygons** treat latitude/longitude as planar coordinates: edges are
  straight lines on an equirectangular map, not geodesics. That is the usual
  definition for administrative zones and is exact for the zone sizes
  geofences have (up to some tens of kilometers). Polygon boundaries are
  *inclusive*: vertices and points on an edge are inside.
- Polygons that would cross the antimeridian are rejected (longitude span
  above 180 degrees) instead of being silently mis-evaluated.
"""

import math
from collections.abc import Sequence

EARTH_RADIUS_METERS = 6_371_008.8

Point = tuple[float, float]  # (latitude, longitude)

_EPSILON = 1e-12
#: Circle bounding boxes are widened by this many degrees (about 1 cm) so that
#: floating-point rounding can never put a point of the circle outside its box.
_BOX_MARGIN_DEGREES = 1e-7


class GeometryError(ValueError):
    """The shape is not valid geometry; the message is safe to show to API clients."""


def haversine_meters(first: Point, second: Point) -> float:
    """Great-circle distance between two points in meters."""
    lat1, lon1 = math.radians(first[0]), math.radians(first[1])
    lat2, lon2 = math.radians(second[0]), math.radians(second[1])
    half_dlat = (lat2 - lat1) / 2
    half_dlon = (lon2 - lon1) / 2
    a = math.sin(half_dlat) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(half_dlon) ** 2
    return 2 * EARTH_RADIUS_METERS * math.asin(min(1.0, math.sqrt(a)))


def point_in_circle(point: Point, center: Point, radius_meters: float) -> bool:
    """Whether ``point`` is within ``radius_meters`` of ``center`` (boundary inclusive)."""
    return haversine_meters(point, center) <= radius_meters


def circle_bounding_box(center: Point, radius_meters: float) -> tuple[float, float, float, float]:
    """``(min_lat, max_lat, min_lon, max_lon)`` that contains the circle.

    The box is a conservative pre-filter: it is widened by a hair against
    rounding, and a circle touching a pole or crossing the antimeridian gets the
    full longitude range.
    """
    latitude, longitude = center
    angular = radius_meters / EARTH_RADIUS_METERS
    delta_lat = math.degrees(angular) + _BOX_MARGIN_DEGREES
    min_lat, max_lat = latitude - delta_lat, latitude + delta_lat
    if min_lat <= -90 or max_lat >= 90:
        return max(min_lat, -90.0), min(max_lat, 90.0), -180.0, 180.0
    ratio = min(1.0, math.sin(angular) / math.cos(math.radians(latitude)))
    delta_lon = math.degrees(math.asin(ratio)) + _BOX_MARGIN_DEGREES
    min_lon, max_lon = longitude - delta_lon, longitude + delta_lon
    if min_lon < -180 or max_lon > 180:
        return min_lat, max_lat, -180.0, 180.0
    return min_lat, max_lat, min_lon, max_lon


def polygon_bounding_box(vertices: Sequence[Point]) -> tuple[float, float, float, float]:
    """``(min_lat, max_lat, min_lon, max_lon)`` of a polygon."""
    latitudes = [vertex[0] for vertex in vertices]
    longitudes = [vertex[1] for vertex in vertices]
    return min(latitudes), max(latitudes), min(longitudes), max(longitudes)


def in_bounding_box(point: Point, box: tuple[float, float, float, float]) -> bool:
    min_lat, max_lat, min_lon, max_lon = box
    return min_lat <= point[0] <= max_lat and min_lon <= point[1] <= max_lon


def _cross(origin: Point, first: Point, second: Point) -> float:
    """Z component of (first - origin) x (second - origin), in (lon, lat) plane."""
    return (first[1] - origin[1]) * (second[0] - origin[0]) - (first[0] - origin[0]) * (
        second[1] - origin[1]
    )


def _on_segment(start: Point, end: Point, point: Point) -> bool:
    """Whether ``point`` lies on the closed segment ``start``-``end``."""
    if abs(_cross(start, end, point)) > _EPSILON * max(
        1.0, abs(end[0] - start[0]) + abs(end[1] - start[1])
    ):
        return False
    return (
        min(start[0], end[0]) - _EPSILON <= point[0] <= max(start[0], end[0]) + _EPSILON
        and min(start[1], end[1]) - _EPSILON <= point[1] <= max(start[1], end[1]) + _EPSILON
    )


def point_in_polygon(point: Point, vertices: Sequence[Point]) -> bool:
    """Even-odd ray casting; vertices and edges count as inside."""
    inside = False
    count = len(vertices)
    for index in range(count):
        start, end = vertices[index], vertices[(index + 1) % count]
        if _on_segment(start, end, point):
            return True
        # Cast a ray towards +longitude and count crossings of this edge.
        if (start[0] > point[0]) != (end[0] > point[0]):
            crossing = start[1] + (point[0] - start[0]) * (end[1] - start[1]) / (end[0] - start[0])
            if point[1] < crossing:
                inside = not inside
    return inside


def _segments_intersect(a: Point, b: Point, c: Point, d: Point) -> bool:
    """Whether closed segments ``a-b`` and ``c-d`` share at least one point."""
    d1, d2 = _cross(c, d, a), _cross(c, d, b)
    d3, d4 = _cross(a, b, c), _cross(a, b, d)
    if ((d1 > 0 > d2) or (d1 < 0 < d2)) and ((d3 > 0 > d4) or (d3 < 0 < d4)):
        return True
    return (
        _on_segment(c, d, a) or _on_segment(c, d, b) or _on_segment(a, b, c) or _on_segment(a, b, d)
    )


def _all_collinear(ring: Sequence[Point]) -> bool:
    """Whether every vertex lies on one straight line (a polygon with no area)."""
    origin = ring[0]
    anchor = next((vertex for vertex in ring if vertex != origin), None)
    if anchor is None:
        return True
    scale = max(1.0, abs(anchor[0] - origin[0]) + abs(anchor[1] - origin[1]))
    return all(abs(_cross(origin, anchor, vertex)) <= _EPSILON * scale for vertex in ring)


def normalise_polygon(vertices: Sequence[Point]) -> list[Point]:
    """Drop a repeated closing vertex (``first == last``) if present."""
    ring = list(vertices)
    if len(ring) > 1 and ring[0] == ring[-1]:
        ring.pop()
    return ring


def validate_polygon(vertices: Sequence[Point], *, max_vertices: int) -> list[Point]:
    """Return the open ring of a valid simple polygon or raise :class:`GeometryError`.

    Rejected: fewer than three distinct vertices, more than ``max_vertices``,
    repeated consecutive vertices, zero area, self-intersections (including
    edges that touch or overlap), and rings spanning more than 180 degrees of
    longitude (an antimeridian crossing cannot be evaluated on a planar map).
    """
    ring = normalise_polygon(vertices)
    if len(ring) < 3:
        raise GeometryError("a polygon needs at least 3 distinct vertices")
    if len(ring) > max_vertices:
        raise GeometryError(f"a polygon may have at most {max_vertices} vertices")
    for index, vertex in enumerate(ring):
        if not (-90 <= vertex[0] <= 90 and -180 <= vertex[1] <= 180):
            raise GeometryError("polygon coordinates are out of range")
        if vertex == ring[(index + 1) % len(ring)]:
            raise GeometryError("a polygon must not repeat a vertex consecutively")
    longitudes = [vertex[1] for vertex in ring]
    if max(longitudes) - min(longitudes) > 180:
        raise GeometryError(
            "polygons spanning more than 180 degrees of longitude (for example across the "
            "antimeridian) are not supported"
        )
    if _all_collinear(ring):
        raise GeometryError("the polygon has no area (all vertices are collinear)")

    count = len(ring)
    for first in range(count):
        a, b = ring[first], ring[(first + 1) % count]
        for second in range(first + 1, count):
            adjacent = second == first + 1 or (first == 0 and second == count - 1)
            c, d = ring[second], ring[(second + 1) % count]
            if adjacent:
                # Neighbouring edges legitimately share one vertex; they must not
                # fold back onto each other (a zero-width spike).
                shared, tip_a, tip_c = (b, a, d) if second == first + 1 else (a, b, c)
                if abs(_cross(shared, tip_a, tip_c)) <= _EPSILON and (
                    (tip_a[0] - shared[0]) * (tip_c[0] - shared[0])
                    + (tip_a[1] - shared[1]) * (tip_c[1] - shared[1])
                    > 0
                ):
                    raise GeometryError("the polygon has overlapping edges")
                continue
            if _segments_intersect(a, b, c, d):
                raise GeometryError("the polygon edges intersect each other")
    return ring


def _bearing(start: Point, end: Point) -> float:
    lat1, lat2 = math.radians(start[0]), math.radians(end[0])
    dlon = math.radians(end[1] - start[1])
    y = math.sin(dlon) * math.cos(lat2)
    x = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon)
    return math.atan2(y, x)


def distance_to_segment_meters(point: Point, start: Point, end: Point) -> float:
    """Shortest distance from ``point`` to the great-circle *segment* ``start``-``end``.

    This is the cross-track distance while the point projects onto the segment,
    and the distance to the nearer endpoint otherwise, so a vehicle that
    overshoots the destination is measured from the destination instead of
    from the infinite great circle.
    """
    if start == end:
        return haversine_meters(point, start)
    angular_start_point = haversine_meters(start, point) / EARTH_RADIUS_METERS
    angular_start_end = haversine_meters(start, end) / EARTH_RADIUS_METERS
    bearing_delta = _bearing(start, point) - _bearing(start, end)
    if math.cos(bearing_delta) < 0:  # the point lies "behind" the start
        return angular_start_point * EARTH_RADIUS_METERS
    cross_track = math.asin(
        max(-1.0, min(1.0, math.sin(angular_start_point) * math.sin(bearing_delta)))
    )
    cos_cross = math.cos(cross_track)
    along_track = (
        math.acos(max(-1.0, min(1.0, math.cos(angular_start_point) / cos_cross)))
        if cos_cross > _EPSILON
        else 0.0
    )
    if along_track > angular_start_end:  # beyond the end
        return haversine_meters(point, end)
    return abs(cross_track) * EARTH_RADIUS_METERS


def project_to_segment(point: Point, start: Point, end: Point) -> tuple[float, float]:
    """Project ``point`` onto the great-circle segment ``start``-``end``.

    Returns ``(distance_meters, along_meters)``: the shortest distance from the
    point to the segment (the same value as :func:`distance_to_segment_meters`)
    and how far along the segment, from ``start``, the closest point lies
    (``0`` behind the start, the segment length beyond the end).
    """
    length = haversine_meters(start, end)
    if length == 0.0:
        return haversine_meters(point, start), 0.0
    angular_start_point = haversine_meters(start, point) / EARTH_RADIUS_METERS
    bearing_delta = _bearing(start, point) - _bearing(start, end)
    if math.cos(bearing_delta) < 0:
        return angular_start_point * EARTH_RADIUS_METERS, 0.0
    cross_track = math.asin(
        max(-1.0, min(1.0, math.sin(angular_start_point) * math.sin(bearing_delta)))
    )
    cos_cross = math.cos(cross_track)
    along_track = (
        math.acos(max(-1.0, min(1.0, math.cos(angular_start_point) / cos_cross)))
        if cos_cross > _EPSILON
        else 0.0
    ) * EARTH_RADIUS_METERS
    if along_track > length:
        return haversine_meters(point, end), length
    return abs(cross_track) * EARTH_RADIUS_METERS, along_track
