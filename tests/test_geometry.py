"""Unit tests for the pure geometry used by geofencing and route deviation."""

import math

import pytest

from app.services.geometry import (
    EARTH_RADIUS_METERS,
    GeometryError,
    Point,
    circle_bounding_box,
    distance_to_segment_meters,
    haversine_meters,
    in_bounding_box,
    normalise_polygon,
    point_in_circle,
    point_in_polygon,
    polygon_bounding_box,
    validate_polygon,
)

ONE_DEGREE_METERS = math.radians(1) * EARTH_RADIUS_METERS  # ~111 195 m
BERLIN: Point = (52.5200, 13.4050)
PARIS: Point = (48.8566, 2.3522)
MUNICH: Point = (48.1351, 11.5820)


def metres_north(point: Point, meters: float) -> Point:
    return (point[0] + math.degrees(meters / EARTH_RADIUS_METERS), point[1])


def test_haversine_matches_known_distances() -> None:
    assert haversine_meters((0.0, 0.0), (1.0, 0.0)) == pytest.approx(ONE_DEGREE_METERS, abs=0.01)
    assert haversine_meters((0.0, 0.0), (0.0, 1.0)) == pytest.approx(ONE_DEGREE_METERS, abs=0.01)
    assert haversine_meters(BERLIN, PARIS) == pytest.approx(877_500, rel=0.005)
    assert haversine_meters(BERLIN, BERLIN) == 0.0
    # Symmetric, and antimeridian-safe.
    assert haversine_meters(BERLIN, PARIS) == pytest.approx(haversine_meters(PARIS, BERLIN))
    assert haversine_meters((0.0, 179.5), (0.0, -179.5)) == pytest.approx(
        ONE_DEGREE_METERS, abs=0.01
    )
    # Antipodes are half the circumference (and must not blow up asin's domain).
    assert haversine_meters((0.0, 0.0), (0.0, 180.0)) == pytest.approx(
        math.pi * EARTH_RADIUS_METERS, rel=1e-9
    )


def test_circle_boundary_is_inclusive_and_sharp() -> None:
    center = (52.0, 13.0)
    radius = 500.0
    on_edge = metres_north(center, radius)
    assert haversine_meters(center, on_edge) == pytest.approx(radius, abs=1e-6)

    assert point_in_circle(center, center, radius)
    assert point_in_circle(metres_north(center, radius - 0.5), center, radius)
    assert not point_in_circle(metres_north(center, radius + 0.5), center, radius)
    # Exactly on the boundary (distance computed from the very same expression).
    assert point_in_circle(on_edge, center, haversine_meters(center, on_edge))


@pytest.mark.parametrize("center", [(0.0, 0.0), (52.0, 13.0), (-33.9, 151.2), (89.0, 10.0)])
def test_circle_bounding_box_contains_the_circle(center: Point) -> None:
    radius = 25_000.0
    box = circle_bounding_box(center, radius)
    assert box[0] <= box[1] and box[2] <= box[3]
    for bearing in range(0, 360, 15):
        theta = math.radians(bearing)
        angular = radius / EARTH_RADIUS_METERS
        lat1, lon1 = math.radians(center[0]), math.radians(center[1])
        lat2 = math.asin(
            math.sin(lat1) * math.cos(angular)
            + math.cos(lat1) * math.sin(angular) * math.cos(theta)
        )
        lon2 = lon1 + math.atan2(
            math.sin(theta) * math.sin(angular) * math.cos(lat1),
            math.cos(angular) - math.sin(lat1) * math.sin(lat2),
        )
        edge = (math.degrees(lat2), (math.degrees(lon2) + 540) % 360 - 180)
        assert in_bounding_box(edge, box), (center, bearing)


def test_circle_bounding_box_is_generous_near_poles_and_the_antimeridian() -> None:
    assert circle_bounding_box((89.9, 0.0), 50_000)[2:] == (-180.0, 180.0)  # contains the pole
    assert circle_bounding_box((0.0, 179.9), 50_000)[2:] == (-180.0, 180.0)  # crosses ±180
    assert circle_bounding_box((10.0, 10.0), 1_000)[2] > 9.9  # an ordinary circle stays tight


SQUARE: list[Point] = [(0.0, 0.0), (0.0, 10.0), (10.0, 10.0), (10.0, 0.0)]
# A "U": the notch (lat 4..10, lon 3..7) is outside the polygon.
U_SHAPE: list[Point] = [
    (0.0, 0.0),
    (0.0, 10.0),
    (10.0, 10.0),
    (10.0, 7.0),
    (4.0, 7.0),
    (4.0, 3.0),
    (10.0, 3.0),
    (10.0, 0.0),
]


@pytest.mark.parametrize(
    ("point", "expected"),
    [
        ((5.0, 5.0), True),
        ((0.1, 0.1), True),
        ((9.999, 9.999), True),
        ((-0.001, 5.0), False),
        ((10.001, 5.0), False),
        ((5.0, -0.001), False),
        ((5.0, 10.001), False),
        ((0.0, 0.0), True),  # vertex
        ((10.0, 10.0), True),  # vertex
        ((0.0, 5.0), True),  # on an edge
        ((5.0, 10.0), True),  # on an edge
        ((10.0, 3.0), True),  # on an edge
        ((5.0, 20.0), False),  # ray passes the whole polygon
        ((5.0, -5.0), False),  # to the left, ray crosses two edges
    ],
)
def test_point_in_square_including_boundary(point: Point, expected: bool) -> None:
    assert point_in_polygon(point, SQUARE) is expected


@pytest.mark.parametrize(
    ("point", "expected"),
    [
        ((2.0, 5.0), True),  # the base of the U
        ((8.0, 1.0), True),  # left arm
        ((8.0, 9.0), True),  # right arm
        ((8.0, 5.0), False),  # inside the notch
        ((6.0, 5.0), False),  # inside the notch
        ((4.0, 5.0), True),  # on the notch floor (boundary)
        ((8.0, 3.0), True),  # on the notch wall (boundary)
        ((4.0, 3.0), True),  # reflex vertex
        ((11.0, 5.0), False),
    ],
)
def test_point_in_concave_polygon(point: Point, expected: bool) -> None:
    assert point_in_polygon(point, U_SHAPE) is expected


def test_ray_through_a_vertex_is_counted_once() -> None:
    # A diamond: the horizontal ray from the left passes exactly through two vertices.
    diamond: list[Point] = [(0.0, 5.0), (5.0, 10.0), (10.0, 5.0), (5.0, 0.0)]
    assert point_in_polygon((5.0, 4.0), diamond)  # inside, ray hits the right vertex's level
    assert point_in_polygon((5.0, 5.0), diamond)
    assert not point_in_polygon((5.0, -1.0), diamond)
    assert not point_in_polygon((0.0, 4.0), diamond)  # level of the bottom-most vertex, outside


def test_winding_direction_does_not_matter() -> None:
    clockwise = list(reversed(SQUARE))
    for point in [(5.0, 5.0), (11.0, 5.0), (0.0, 5.0)]:
        assert point_in_polygon(point, SQUARE) == point_in_polygon(point, clockwise)


def test_polygon_bounding_box() -> None:
    assert polygon_bounding_box(U_SHAPE) == (0.0, 10.0, 0.0, 10.0)
    assert in_bounding_box((5.0, 5.0), (0.0, 10.0, 0.0, 10.0))
    assert not in_bounding_box((5.0, 10.5), (0.0, 10.0, 0.0, 10.0))


def test_closing_vertex_is_removed() -> None:
    closed = [*SQUARE, SQUARE[0]]
    assert normalise_polygon(closed) == SQUARE
    assert validate_polygon(closed, max_vertices=10) == SQUARE
    assert normalise_polygon(SQUARE) == SQUARE


def test_valid_polygons_are_accepted() -> None:
    assert validate_polygon(SQUARE, max_vertices=4) == SQUARE
    assert validate_polygon(U_SHAPE, max_vertices=8) == U_SHAPE
    assert validate_polygon(list(reversed(U_SHAPE)), max_vertices=8)  # either winding
    # Longitude span exactly 180 is the largest accepted.
    assert validate_polygon([(0.0, -90.0), (0.0, 90.0), (10.0, 0.0)], max_vertices=3)


@pytest.mark.parametrize(
    ("vertices", "fragment"),
    [
        ([(0.0, 0.0), (1.0, 1.0)], "at least 3"),
        ([(0.0, 0.0), (0.0, 0.0), (0.0, 0.0)], "at least 3"),
        ([(0.0, 0.0), (0.0, 0.0), (1.0, 1.0), (2.0, 0.0)], "repeat a vertex"),
        ([(0.0, 0.0), (1.0, 1.0), (2.0, 2.0)], "collinear"),
        ([(0.0, 0.0), (10.0, 10.0), (0.0, 10.0), (10.0, 0.0)], "intersect"),  # bow-tie
        (
            # T-junction: the vertex (0, 5) lies on the interior of the non-adjacent edge
            # (0, 0)-(0, 10).
            [(0.0, 0.0), (0.0, 10.0), (10.0, 10.0), (10.0, 0.0), (0.0, 5.0)],
            "intersect",
        ),
        (
            # Pinched figure-eight: the vertex (5, 5) is visited twice.
            [(0.0, 0.0), (0.0, 10.0), (5.0, 5.0), (10.0, 10.0), (10.0, 0.0), (5.0, 5.0)],
            "intersect",
        ),
        ([(0.0, 0.0), (0.0, 10.0), (0.0, 5.0), (10.0, 5.0)], "overlapping"),  # folded spike
        ([(0.0, -100.0), (0.0, 100.0), (10.0, 0.0)], "180 degrees"),
        ([(0.0, 179.0), (0.0, -179.0), (1.0, 180.0)], "180 degrees"),
        ([(91.0, 0.0), (0.0, 1.0), (1.0, 0.0)], "out of range"),
        ([(0.0, 181.0), (0.0, 1.0), (1.0, 0.0)], "out of range"),
    ],
)
def test_invalid_polygons_are_rejected(vertices: list[Point], fragment: str) -> None:
    with pytest.raises(GeometryError, match=fragment):
        validate_polygon(vertices, max_vertices=50)


def test_too_many_vertices_are_rejected() -> None:
    ring = [
        (10.0 * math.sin(2 * math.pi * i / 12), 10.0 * math.cos(2 * math.pi * i / 12))
        for i in range(12)
    ]
    assert validate_polygon(ring, max_vertices=12)
    with pytest.raises(GeometryError, match="at most 11"):
        validate_polygon(ring, max_vertices=11)


def test_a_valid_notched_polygon_is_not_mistaken_for_self_touching() -> None:
    notched: list[Point] = [
        (0.0, 0.0),
        (0.0, 10.0),
        (10.0, 10.0),
        (5.0, 5.0),
        (10.0, 0.0),
        (5.0, 0.0),
    ]
    assert validate_polygon(notched, max_vertices=50) == notched
    assert point_in_polygon((2.0, 5.0), notched)
    assert not point_in_polygon((8.0, 5.0), notched)  # inside the notch
    assert point_in_polygon((8.0, 8.0), notched)  # exactly on the notch's diagonal edge


# ---------------------------------------------------------------------------
# Distance to a great-circle segment
# ---------------------------------------------------------------------------


def great_circle_points(start: Point, end: Point, samples: int) -> list[Point]:
    """Dense, independent sampling of the great-circle segment (spherical lerp)."""

    def vector(point: Point) -> tuple[float, float, float]:
        lat, lon = math.radians(point[0]), math.radians(point[1])
        return math.cos(lat) * math.cos(lon), math.cos(lat) * math.sin(lon), math.sin(lat)

    a, b = vector(start), vector(end)
    omega = math.acos(max(-1.0, min(1.0, sum(x * y for x, y in zip(a, b, strict=True)))))
    points: list[Point] = []
    for index in range(samples + 1):
        t = index / samples
        weights = (
            math.sin((1 - t) * omega) / math.sin(omega),
            math.sin(t * omega) / math.sin(omega),
        )
        x, y, z = (weights[0] * a[i] + weights[1] * b[i] for i in range(3))
        points.append(
            (math.degrees(math.atan2(z, math.hypot(x, y))), math.degrees(math.atan2(y, x)))
        )
    return points


def test_distance_to_segment_on_the_equator() -> None:
    start, end = (0.0, 0.0), (0.0, 1.0)
    side = 0.01 * ONE_DEGREE_METERS  # 0.01 degrees of latitude

    assert distance_to_segment_meters((0.0, 0.5), start, end) == pytest.approx(0.0, abs=1e-6)
    assert distance_to_segment_meters((0.0, 0.0), start, end) == pytest.approx(0.0, abs=1e-6)
    assert distance_to_segment_meters((0.0, 1.0), start, end) == pytest.approx(0.0, abs=1e-6)
    # Perpendicular offsets on both sides of the segment.
    assert distance_to_segment_meters((0.01, 0.5), start, end) == pytest.approx(side, abs=0.01)
    assert distance_to_segment_meters((-0.01, 0.5), start, end) == pytest.approx(side, abs=0.01)
    # Past either end the distance is measured from the nearer endpoint, not from the line.
    assert distance_to_segment_meters((0.0, 1.01), start, end) == pytest.approx(side, abs=0.01)
    assert distance_to_segment_meters((0.0, -0.01), start, end) == pytest.approx(side, abs=0.01)
    assert distance_to_segment_meters((0.01, 1.01), start, end) == pytest.approx(
        haversine_meters((0.01, 1.01), end), abs=0.01
    )


def test_distance_to_a_degenerate_segment_is_the_point_distance() -> None:
    assert distance_to_segment_meters((1.0, 0.0), (0.0, 0.0), (0.0, 0.0)) == pytest.approx(
        ONE_DEGREE_METERS, abs=0.01
    )


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (BERLIN, MUNICH),
        (MUNICH, PARIS),
        ((-33.9, 151.2), (-37.8, 145.0)),
        ((60.0, 5.0), (60.0, 25.0)),
    ],
)
def test_distance_to_segment_matches_brute_force_sampling(start: Point, end: Point) -> None:
    samples = great_circle_points(start, end, 40_000)
    offsets = [(0.0, 0.0), (0.03, 0.0), (-0.03, 0.01), (0.2, -0.1), (-0.3, 0.4)]
    for fraction in (0.0, 0.1, 0.5, 0.9, 1.0):
        anchor = samples[int(fraction * 40_000)]
        for dlat, dlon in offsets:
            point = (anchor[0] + dlat, anchor[1] + dlon)
            expected = min(haversine_meters(point, sample) for sample in samples)
            assert distance_to_segment_meters(point, start, end) == pytest.approx(
                expected, abs=max(1.0, expected * 1e-3)
            ), (start, end, fraction, dlat, dlon)


def test_points_beyond_the_ends_of_a_long_route_use_the_endpoints() -> None:
    far_behind = (BERLIN[0] + 1.0, BERLIN[1] - 3.0)
    far_beyond = (MUNICH[0] - 1.0, MUNICH[1] + 3.0)
    assert distance_to_segment_meters(far_behind, BERLIN, MUNICH) == pytest.approx(
        haversine_meters(far_behind, BERLIN), rel=1e-9
    )
    assert distance_to_segment_meters(far_beyond, BERLIN, MUNICH) == pytest.approx(
        haversine_meters(far_beyond, MUNICH), rel=1e-9
    )
