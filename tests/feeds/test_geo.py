"""Tests for circular-zone geometry."""

import decimal
import itertools
import math
import random
import sys
import time
import tracemalloc
import types
from collections.abc import Callable
from fractions import Fraction
from typing import Any
from unittest.mock import patch

import pytest
from hypothesis import assume, example, given, settings
from hypothesis import strategies as st

from aiomobilitydatabase import BoundingBox
from aiomobilitydatabase._geo import (
    _EARTH_RADIUS_M,
    _M_PER_DEG_LAT,
    _place,
    _wrapped_longitude,
    distance_to_box_m,
)
from aiomobilitydatabase.feeds import geo
from aiomobilitydatabase.feeds.geo import (
    Circle,
    PointGrid,
    _exact_rings,
    _interior_disconnected,
    _orientation,
    _touch,
    great_circle_m,
    in_circle,
    polygon_is_valid,
    polygon_overlaps_circle,
)
from aiomobilitydatabase.feeds.models import FlexPolygon

LA = (34.0522, -118.2437)


def test_great_circle_known_distance() -> None:
    # LA City Hall to a nearby point is roughly 650 m
    dist = great_circle_m(34.0537, -118.2428, 34.0562, -118.2365)
    assert 550 < dist < 700  # sanity band for this short hop


@pytest.mark.parametrize(
    ("zone", "point"),
    [
        (Circle(0.0, math.inf, 1000.0), (0.0, 0.0)),
        (Circle(math.nan, 0.0, math.inf), (0.0, 0.0)),
        (Circle(math.inf, 0.0, math.inf), (0.0, 0.0)),
        (Circle(0.0, -math.inf, math.inf), (0.0, 0.0)),
        (Circle(0.0, 0.0, 1000.0), (0.0, math.inf)),
        (Circle(0.0, 0.0, math.inf), (-math.inf, 0.0)),
        (Circle(0.0, 0.0, math.inf), (math.nan, 0.0)),
    ],
)
def test_in_circle_holds_no_point_that_is_not_finite(
    zone: Circle, point: tuple[float, float]
) -> None:
    """No place, centre or point, is in a circle -- even one holding the
    whole globe -- and nothing raises."""
    assert not in_circle(zone, *point)


@pytest.mark.parametrize(
    "coordinates",
    [
        (0.0, 0.0, 0.0, math.inf),
        (0.0, -math.inf, 0.0, 0.0),
        (math.inf, 0.0, 0.0, 0.0),
        (0.0, 0.0, -math.inf, 0.0),
        (math.nan, 0.0, 0.0, 0.0),
        (0.0, 0.0, 0.0, math.nan),
    ],
)
def test_great_circle_of_a_coordinate_that_is_not_finite_is_nan(
    coordinates: tuple[float, float, float, float],
) -> None:
    assert math.isnan(great_circle_m(*coordinates))


def test_in_circle_inside_and_outside() -> None:
    zone = Circle(latitude=LA[0], longitude=LA[1], radius_m=1000.0)
    assert in_circle(zone, LA[0] + 0.001, LA[1])  # ~111 m north
    assert not in_circle(zone, LA[0] + 0.1, LA[1])  # ~11 km north


def test_in_circle_bbox_prefilter_excludes_cheaply() -> None:
    zone = Circle(latitude=0.0, longitude=0.0, radius_m=1000.0)
    # Far outside the enclosing bbox: must be rejected (by prefilter or distance).
    assert not in_circle(zone, 1.0, 1.0)


def test_in_circle_edge_on_boundary() -> None:
    zone = Circle(latitude=0.0, longitude=0.0, radius_m=111_320.0)
    # 1.00056 deg north is ~111,257 m away: inside the radius, and inside the
    # narrow band where an under-sized prefilter box wrongly excludes points.
    assert in_circle(zone, 1.00056, 0.0)
    assert not in_circle(zone, 1.01, 0.0)


def test_in_circle_boundary_high_latitude() -> None:
    zone = Circle(latitude=89.0, longitude=0.0, radius_m=50_000.0)
    # Same-latitude point ~49,620 m away (true great-circle distance): inside.
    assert in_circle(zone, 89.0, 25.786)
    assert not in_circle(zone, 89.0, 27.0)


def test_near_antipodal_distance_is_not_saturated() -> None:
    """Haversine saturates at half the circumference near the antipode.

    (0, 0) and (1e-06, 180) are 1e-06 degrees of latitude short of exactly
    antipodal -- about 0.111 m. Haversine's asin(sqrt(a)) has a -> 1 there,
    where asin's derivative diverges, so it reports exactly half the
    circumference and loses that 0.111 m. The consequence is not just
    imprecision: the reported distance EXCEEDS the true one, which breaks
    the triangle inequality (pinned by the metric-law property).
    """
    half_circumference = math.pi * _EARTH_RADIUS_M
    measured = great_circle_m(0.0, 0.0, 1e-06, 180.0)
    assert measured < half_circumference
    # The shortfall is the 1e-06 degrees of latitude separating the points
    # from a true antipode.
    assert half_circumference - measured == pytest.approx(0.111, abs=1e-3)


def test_matches_haversine_at_transit_scale() -> None:
    """Switching formulas must not move any distance this library queries.

    Haversine is accurate for short separations; the atan2 form was chosen
    for the far end of the range, so the near end has to be unchanged.
    """
    for lat, lon, dlat, dlon in (
        (34.05, -118.25, 0.01, 0.0),
        (34.05, -118.25, 0.0, 0.01),
        (59.91, 10.75, 0.3, 0.4),
        (-33.87, 151.21, 0.45, -0.45),
    ):
        a = (lat + dlat) / 1  # keep the arithmetic explicit
        phi1, phi2 = math.radians(lat), math.radians(a)
        dphi, dlambda = math.radians(dlat), math.radians(dlon)
        inner = (
            math.sin(dphi / 2) ** 2
            + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
        )
        haversine = 2 * _EARTH_RADIUS_M * math.asin(math.sqrt(inner))
        assert great_circle_m(lat, lon, lat + dlat, lon + dlon) == pytest.approx(
            haversine, abs=1e-6
        )


# -- Polygon validity (GTFS-Flex: OGC Simple Features 6.1.11) -----------------


def _ring(*points: tuple[float, float]) -> list[tuple[float, float]]:
    return [*points, points[0]]


_SQUARE = _ring((0, 0), (4, 0), (4, 4), (0, 4))


@pytest.mark.parametrize(
    ("rings", "valid"),
    [
        pytest.param([_SQUARE], True, id="square"),
        pytest.param([_SQUARE[::-1]], True, id="square, other winding"),
        pytest.param(
            [_ring((0, 0), (4, 0), (4, 0), (4, 4), (0, 4))], True, id="repeated point"
        ),
        pytest.param([_ring((0, 0), (4, 4), (4, 0), (0, 4))], False, id="bowtie"),
        pytest.param(
            [_ring((0, 0), (2, 2), (4, 0), (4, 4), (2, 2), (0, 4))],
            False,
            id="ring touching itself at a vertex",
        ),
        pytest.param(
            [_ring((0, 0), (4, 0), (6, 0), (4, 0), (4, 4), (0, 4))],
            False,
            id="spike",
        ),
        pytest.param([_ring((0, 0), (2, 0), (4, 0))], False, id="collinear"),
        pytest.param([_ring((0, 0), (4, 0))], False, id="two vertices"),
        pytest.param(
            [_SQUARE, _ring((1, 1), (1, 2), (2, 2), (2, 1))], True, id="hole inside"
        ),
        pytest.param(
            [_SQUARE, _ring((5, 5), (5, 6), (6, 6), (6, 5))], False, id="hole outside"
        ),
        pytest.param(
            [_SQUARE, _ring((3, 1), (3, 2), (5, 2), (5, 1))],
            False,
            id="hole crossing the exterior",
        ),
        pytest.param(
            [_SQUARE, _ring((0, 1), (1, 1), (1, 2), (0, 2))],
            False,
            id="hole along the exterior",
        ),
        pytest.param(
            [_SQUARE, _ring((0, 0), (1, 2), (2, 1))],
            True,
            id="hole meeting the exterior at a shared vertex",
        ),
        pytest.param(
            [_SQUARE, _ring((0, 2), (1, 3), (1, 1))],
            False,
            id="hole touching an exterior edge's middle (refused, see docstring)",
        ),
        pytest.param(
            [_SQUARE, _ring((1, 1), (4, 4), (5, 2))],
            False,
            id="hole leaving through an exterior vertex",
        ),
        pytest.param(
            [
                _SQUARE,
                _ring((1, 1), (1, 3), (2, 3), (2, 1)),
                _ring((1.5, 1.5), (1.5, 2.5), (3, 2.5), (3, 1.5)),
            ],
            False,
            id="overlapping holes",
        ),
        pytest.param(
            [
                _SQUARE,
                _ring((0.5, 0.5), (0.5, 3.5), (3.5, 3.5), (3.5, 0.5)),
                _ring((1, 1), (1, 2), (2, 2), (2, 1)),
            ],
            False,
            id="a hole inside a hole",
        ),
        pytest.param(
            [
                _SQUARE,
                _ring((1, 1), (1, 2), (2, 2), (2, 1)),
                _ring((2, 2), (2, 3), (3, 3), (3, 2)),
            ],
            True,
            id="holes meeting at a shared vertex",
        ),
        pytest.param([_SQUARE, _SQUARE], False, id="hole over the exterior"),
        pytest.param(
            [_SQUARE, _ring((0, 0), (4, 4), (3, 1))],
            False,
            id="hole meeting the exterior twice (interior cut in two)",
        ),
        pytest.param(
            [
                _SQUARE,
                _ring((0, 0), (2, 1), (1, 2)),
                _ring((2, 1), (4, 4), (3, 1)),
            ],
            False,
            id="holes chained from the exterior and back (interior cut)",
        ),
        pytest.param(
            [
                _SQUARE,
                _ring((0, 0), (2, 1), (1, 2)),
                _ring((2, 1), (3, 3), (3, 1)),
            ],
            True,
            id="holes chained from the exterior, not back",
        ),
        pytest.param([], False, id="no rings"),
        pytest.param(
            [
                _ring((-10, -10), (10, -10), (10, 10), (-10, 10)),
                _ring((1, 1), (2, 1.5), (1.5, 2)),
                _ring((1, 1), (3, 1), (3, 3), (1, 3)),
            ],
            False,
            id="a hole inside a hole listed after it, same leftmost x",
        ),
        pytest.param(
            [
                _ring((-10, -10), (10, -10), (10, 10), (-10, 10)),
                _ring((0, 0), (2, 0), (2, 2), (1, 5), (0, 2)),
                _ring((0, 0), (2, 2), (3, -1)),
            ],
            False,
            id="holes crossing at two shared vertices, boxes not nested",
        ),
        pytest.param(
            [
                _ring((1.1, 1.3), (4.1, 4.3), (4.1, -1.6999999999999995)),
                _ring(
                    (1.1, 1.3), (2.0999999999999996, 2.3), (0.10000000000000009, 3.3)
                ),
            ],
            False,
            id="hole just outside, its float midpoint just inside",
        ),
        pytest.param(
            [
                _ring(
                    (-5.752656294961473e-155, 1.3720070901607009e-155),
                    (1.9413805967715086e-155, -3.709526842205869e-155),
                    (-2.8819125348167282e-155, -5.239783377203719e-156),
                    (-5.422679501000013e-155, -4.370996783586863e-155),
                )
            ],
            False,
            id="bowtie at 1e-155 (float products underflow)",
        ),
        pytest.param(
            [_ring((1, 1), (1, 2), (2, 2), (2, 1)), _SQUARE],
            False,
            id="hole around the exterior",
        ),
    ],
)
def test_polygon_validity(rings: list[list[tuple[float, float]]], valid: bool) -> None:
    assert polygon_is_valid(rings) is valid


def _circle(count: int, radius: float = 1.0) -> list[tuple[float, float]]:
    return _ring(
        *(
            (
                radius * math.cos(2 * math.pi * k / count),
                radius * math.sin(2 * math.pi * k / count),
            )
            for k in range(count)
        )
    )


def _cleaned(rings: list[list[tuple[float, float]]]) -> list[list[tuple[int, int]]]:
    """The rings as polygon_is_valid reads them: exact, repeats dropped."""
    cleaned = []
    for ring in _exact_rings(rings):
        points = [p for i, p in enumerate(ring) if i == 0 or p != ring[i - 1]]
        assume(len(points) >= 4 and points[0] == points[-1])
        cleaned.append(points)
    return cleaned


def _wrong_by_brute_force(rings: list[list[tuple[int, int]]]) -> bool:
    """Whether any two edges meet as no polygon's may, every pair judged."""
    edges = [
        (r, i, ring[i], ring[i + 1])
        for r, ring in enumerate(rings)
        for i in range(len(ring) - 1)
    ]
    return any(
        not geo._meet_allowed(rings, first, second)
        for first, second in itertools.combinations(edges, 2)
    )


def _orientations(rings: list[list[tuple[float, float]]]) -> tuple[bool, int]:
    """polygon_is_valid's answer, and the orientations it took to give it."""
    real = geo._orientation
    calls = 0

    def counted(a: tuple[int, int], b: tuple[int, int], c: tuple[int, int]) -> int:
        nonlocal calls
        calls += 1
        return real(a, b, c)

    with patch.object(geo, "_orientation", counted):
        answer = polygon_is_valid(rings)
    return answer, calls


def _n_log_n(rings: list[list[tuple[float, float]]]) -> float:
    edges = sum(len(ring) - 1 for ring in rings)
    return edges * math.log2(edges)


def test_a_large_zone_validates_in_n_log_n_steps() -> None:
    """A 20,000-vertex ring: each edge placed on the sweep line by
    bisection, a few orientations a level."""
    rings = [_circle(20_000)]
    answer, steps = _orientations(rings)
    assert answer
    assert steps < 8 * _n_log_n(rings)


def test_coarse_holes_in_a_detailed_exterior_stay_n_log_n() -> None:
    """Long hole edges among short exterior ones are only compared with
    the edges beside them on the sweep line."""
    holes = [
        _ring(
            (x / 10, -0.05),
            (x / 10 + 0.05, -0.05),
            (x / 10 + 0.05, 0.05),
            (x / 10, 0.05),
        )
        for x in range(-5, 5)
    ]
    rings = [_circle(20_000), *holes]
    answer, steps = _orientations(rings)
    assert answer
    assert steps < 8 * _n_log_n(rings)


def _slivers(count: int) -> list[list[tuple[float, float]]]:
    """``count`` tall thin holes side by side, each as tall as the zone."""
    height, width = 10.0 * count, 4.0 * count + 4
    exterior = _ring((0, 0), (width, 0), (width, height + 2), (0, height + 2))
    holes = [
        _ring(
            (4 * i + 2, 1),
            (4 * i + 3, 1),
            (4 * i + 3, height + 1),
            (4 * i + 2, height + 1),
        )
        for i in range(count)
    ]
    return [exterior, *holes]


@pytest.mark.parametrize(
    "ring",
    [
        [(0.5, -0.5), (0, -1.5), (0, -2), (1, -1), (0.5, 0), (1.5, 0), (0, -0.5)],
        [(-2.5, 2), (-2, 2), (-1, 1.5), (-1, 2.5), (0, 2.5)],
    ],
)
def test_edges_side_by_side_once_one_between_ends_are_judged(
    ring: list[tuple[float, float]],
) -> None:
    """Two edges that cross come side by side on the sweep line only when
    the edge between them ends, no edge starting there: judged then."""
    assert not polygon_is_valid([_ring(*ring)])
    assert geo._edges_meet_wrongly(_exact_rings([_ring(*ring)]))


def _lines_run(rings: list[list[tuple[float, float]]]) -> tuple[bool, int]:
    """polygon_is_valid's answer, and how many lines of geo.py it ran.

    A count of the work whatever the algorithm does it with, unlike the
    wall clock of a shared machine: arithmetic inlined in a loop is lines
    run too.
    """
    monitoring = sys.monitoring
    tool = next(i for i in (3, 4) if monitoring.get_tool(i) is None)
    lines = 0

    def line(code: types.CodeType, _number: int) -> None:
        nonlocal lines
        if code.co_filename == geo.__file__:
            lines += 1

    monitoring.use_tool_id(tool, "geo line count")
    try:
        monitoring.register_callback(tool, monitoring.events.LINE, line)
        monitoring.set_events(tool, monitoring.events.LINE)
        answer = polygon_is_valid(rings)
    finally:
        monitoring.free_tool_id(tool)
    return answer, lines


def test_a_thousand_long_parallel_edges_run_n_log_n_lines() -> None:
    """1,000 holes as tall as the zone, side by side: a grid shares every
    cell among them, running hundreds of lines per edge and log of edges,
    more the more there are; the sweep, a few dozen at any size."""
    rings = _slivers(1000)
    answer, lines = _lines_run(rings)
    assert answer
    assert lines < 80 * _n_log_n(rings)


@pytest.mark.parametrize("count", [250, 1000, 4000])
def test_long_parallel_edges_validate_in_n_log_n_steps(count: int) -> None:
    """Thousands of edges side by side along the whole zone (quadratic for
    a grid, whose every cell they share) cost the sweep what any edges do."""
    rings = _slivers(count)
    answer, steps = _orientations(rings)
    assert answer
    assert steps < 8 * _n_log_n(rings)


_COORDINATES = st.one_of(
    st.floats(-1e3, 1e3, allow_nan=False), st.integers(-4, 4).map(float)
)
_POINTS = st.tuples(_COORDINATES, _COORDINATES)


_TINY_POINTS = st.tuples(_POINTS, st.integers(0, 320)).map(
    lambda point_scale: (
        point_scale[0][0] * 10.0 ** -point_scale[1],
        point_scale[0][1] * 10.0 ** -point_scale[1],
    )
)


def _exact_sign(
    a: tuple[float, float], b: tuple[float, float], c: tuple[float, float]
) -> int:
    ax, ay = Fraction(a[0]), Fraction(a[1])
    det = (Fraction(b[0]) - ax) * (Fraction(c[1]) - ay) - (Fraction(b[1]) - ay) * (
        Fraction(c[0]) - ax
    )
    return (det > 0) - (det < 0)


@given(
    a=st.one_of(_POINTS, _TINY_POINTS),
    b=st.one_of(_POINTS, _TINY_POINTS),
    t=st.floats(-2, 2),
    jitter=st.sampled_from([0.0, 1e-15, -1e-12, 1e-300]),
)
@settings(max_examples=300)
def test_orientation_is_exact(
    a: tuple[float, float], b: tuple[float, float], t: float, jitter: float
) -> None:
    """Scaled to integers, a triple orients as its exact rationals do: for a
    point computed onto (or a rounding error off) the line through a and b,
    and at scales where float products underflow."""
    c = (a[0] + t * (b[0] - a[0]) + jitter, a[1] + t * (b[1] - a[1]))
    [[ia, ib, ic]] = _exact_rings([[a, b, c]])
    assert _orientation(ia, ib, ic) == _exact_sign(a, b, c)


@given(
    rings=st.lists(
        st.lists(st.one_of(_POINTS, _TINY_POINTS), min_size=3, max_size=8),
        min_size=1,
        max_size=3,
    ),
    flat=st.booleans(),
)
@settings(max_examples=300)
def test_the_sweep_finds_a_wrong_meeting_wherever_every_pair_does(
    rings: list[list[tuple[float, float]]], flat: bool
) -> None:
    """On rings of any and of vanishing scale, and with every edge on one
    vertical line (no width to shear by), the sweep finds two edges meeting
    wrongly exactly when judging every pair of edges does."""
    if flat:
        rings = [[(0.0, y) for _x, y in ring] for ring in rings]
    cleaned = _cleaned([[*ring, ring[0]] for ring in rings])
    assert geo._edges_meet_wrongly(cleaned) is _wrong_by_brute_force(cleaned)


def _int_cross(o: tuple[int, int], a: tuple[int, int], b: tuple[int, int]) -> int:
    return (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0])


def _int_on(p: tuple[int, int], a: tuple[int, int], b: tuple[int, int]) -> bool:
    return (
        _int_cross(a, b, p) == 0
        and min(a[0], b[0]) <= p[0] <= max(a[0], b[0])
        and min(a[1], b[1]) <= p[1] <= max(a[1], b[1])
    )


def _int_meet(
    a: tuple[int, int], b: tuple[int, int], c: tuple[int, int], d: tuple[int, int]
) -> bool:
    d1, d2 = _int_cross(a, b, c), _int_cross(a, b, d)
    d3, d4 = _int_cross(c, d, a), _int_cross(c, d, b)
    if ((d1 > 0) != (d2 > 0) and d1 * d2 != 0) and (
        (d3 > 0) != (d4 > 0) and d3 * d4 != 0
    ):
        return True
    return _int_on(c, a, b) or _int_on(d, a, b) or _int_on(a, c, d) or _int_on(b, c, d)


def _simple_by_brute_force(points: list[tuple[int, int]]) -> bool:
    """An independent oracle on integer rings: a simple ring has three or
    more distinct vertices, neighbours meeting only at their shared vertex,
    and other edges not meeting at all."""
    ring = [p for i, p in enumerate(points) if i == 0 or p != points[i - 1]]
    if ring[-1] == ring[0]:
        ring.pop()
    n = len(ring)
    if n < 3 or len(set(ring)) < n:
        return False
    edges = [(ring[i], ring[(i + 1) % n]) for i in range(n)]
    for i in range(n):
        for j in range(i + 1, n):
            (a, b), (c, d) = edges[i], edges[j]
            if j == i + 1 or (i == 0 and j == n - 1):
                shared, u, v = (b, a, d) if j == i + 1 else (a, b, c)
                # neighbours: collinear and the same way from the shared vertex
                if (
                    _int_cross(shared, u, v) == 0
                    and (u[0] - shared[0]) * (v[0] - shared[0])
                    + (u[1] - shared[1]) * (v[1] - shared[1])
                    > 0
                ):
                    return False
            elif _int_meet(a, b, c, d):
                return False
    return True


_SMALL = st.tuples(st.integers(0, 4), st.integers(0, 4))


@given(points=st.lists(_SMALL, min_size=3, max_size=8), shift=st.integers(0, 7))
@settings(max_examples=400)
def test_a_ring_is_valid_iff_it_is_simple(
    points: list[tuple[int, int]], shift: int
) -> None:
    """On small integer rings (crowded with touches and collinear runs),
    the check equals a brute-force simplicity oracle, whatever the start
    vertex or winding."""
    if points[0] != points[-1]:
        points = [*points, points[0]]
    expected = _simple_by_brute_force(points)
    floats = [(float(x), float(y)) for x, y in points]
    body = floats[:-1]
    shift %= len(body)
    rotated = body[shift:] + body[:shift]
    for ring in ([*rotated, rotated[0]], [*rotated[::-1], rotated[-1]]):
        assert polygon_is_valid([ring]) is expected


@given(
    count=st.integers(3, 12),
    scale=st.floats(0.05, 0.5),
    turn=st.floats(0, 2 * math.pi),
)
def test_a_star_with_a_shrunk_copy_inside_is_valid_and_around_it_is_not(
    count: int, scale: float, turn: float
) -> None:
    """A regular polygon is valid; with a copy shrunk about its centre as a
    hole still valid; with a copy grown about it as the hole, not."""
    corners = [
        (
            math.cos(turn + 2 * math.pi * k / count),
            math.sin(turn + 2 * math.pi * k / count),
        )
        for k in range(count)
    ]
    exterior = _ring(*corners)
    inner = _ring(*((x * scale, y * scale) for x, y in corners))
    outer = _ring(*((x * 2, y * 2) for x, y in corners))
    assert polygon_is_valid([exterior])
    assert polygon_is_valid([exterior, inner])
    assert not polygon_is_valid([exterior, outer])


@given(a=_SMALL, b=_SMALL, c=_SMALL, d=_SMALL)
@settings(max_examples=500)
def test_touch_equals_the_integer_oracle(
    a: tuple[int, int], b: tuple[int, int], c: tuple[int, int], d: tuple[int, int]
) -> None:
    """Closed segments meet -- crossing, an end on the other, or overlapping
    -- exactly as exact integer arithmetic says, whichever order they come in."""
    expected = _int_meet(a, b, c, d)
    assert _touch(a, b, c, d) is expected
    assert _touch(c, d, a, b) is expected


def test_vanishingly_short_edges_beside_long_ones_validate() -> None:
    """Edges a subnormal long, most of them, scale with the rest exactly:
    the zone is valid, in a handful of steps."""
    tiny = [(k * 5e-324, 0.0) for k in range(6)]
    ring = _ring(*tiny, (1.0, 0.0), (1.0, 1.0), (0.0, 1.0))
    answer, steps = _orientations([ring])
    assert answer
    assert steps < 8 * _n_log_n([ring])


@given(
    rings=st.lists(
        st.lists(st.one_of(_POINTS, _TINY_POINTS), min_size=1, max_size=5),
        min_size=1,
        max_size=3,
    )
)
@settings(max_examples=200)
def test_exact_rings_are_even_integers_in_proportion(
    rings: list[list[tuple[float, float]]],
) -> None:
    """Every coordinate scales to an even integer (so midpoints stay exact)
    by one common factor, exactly."""
    exact = _exact_rings(rings)
    pairs = [
        (value, scaled)
        for ring, scaled_ring in zip(rings, exact, strict=True)
        for point, scaled_point in zip(ring, scaled_ring, strict=True)
        for value, scaled in zip(point, scaled_point, strict=True)
    ]
    assert all(isinstance(scaled, int) and scaled % 2 == 0 for _, scaled in pairs)
    nonzero = [(value, scaled) for value, scaled in pairs if value]
    if nonzero:
        factor = Fraction(nonzero[0][1]) / Fraction(nonzero[0][0])
        assert all(
            Fraction(scaled) == Fraction(value) * factor for value, scaled in pairs
        )


def test_many_holes_are_compared_by_sweep_not_all_pairs() -> None:
    """A lattice of 2,500 holes checks in well under a second each way:
    each edge is compared only with those beside it on the sweep line."""
    side = 50
    holes = [
        _ring(
            (i + 0.25, j + 0.25),
            (i + 0.75, j + 0.25),
            (i + 0.75, j + 0.75),
            (i + 0.25, j + 0.75),
        )
        for i in range(side)
        for j in range(side)
    ]
    exterior = _ring((0, 0), (side, 0), (side, side), (0, side))
    started = time.perf_counter()
    assert polygon_is_valid([exterior, *holes])
    assert time.perf_counter() - started < 10


def _crescent(count: int) -> list[tuple[float, float]]:
    """A detailed crescent of radius 9 to 10, open on the east."""
    outer = [
        (10 * math.cos(math.radians(a)), 10 * math.sin(math.radians(a)))
        for a in (10 + 340 * k / count for k in range(count + 1))
    ]
    inner = [
        (9 * math.cos(math.radians(a)), 9 * math.sin(math.radians(a)))
        for a in (350 - 340 * k / count for k in range(count + 1))
    ]
    return _ring(*outer, *inner)


def test_small_holes_around_a_detailed_hole_are_placed_against_it() -> None:
    """400 small holes inside a 20,000-edge crescent's box, though outside
    the crescent, are valid; one more inside the crescent's band is not."""
    side = 20
    holes = [
        _ring(
            (-6 + 12 * i / side, -6 + 12 * j / side),
            (-6 + 12 * i / side + 0.01, -6 + 12 * j / side),
            (-6 + 12 * i / side + 0.01, -6 + 12 * j / side + 0.01),
            (-6 + 12 * i / side, -6 + 12 * j / side + 0.01),
        )
        for i in range(side)
        for j in range(side)
    ]
    exterior = _ring((-20, -20), (20, -20), (20, 20), (-20, 20))
    assert polygon_is_valid([exterior, _crescent(10_000), *holes])
    band = _ring((9.4, -0.01), (9.5, -0.01), (9.5, 0.01), (9.4, 0.01))
    rotated = [(-x, y) for x, y in band]
    assert not polygon_is_valid([exterior, _crescent(10_000), *holes, rotated])


def _comb_hole(teeth: int) -> list[list[tuple[float, float]]]:
    """A hole with ``teeth`` teeth reaching across a square zone, and a
    small hole in every gap between two teeth."""
    width = 4.0 * teeth + 10
    exterior = _ring((0, 0), (width, 0), (width, 1000), (0, 1000))
    comb = [(1.0, 1.0), (4.0 * teeth + 3, 1.0), (4.0 * teeth + 3, 2.0)]
    for k in range(teeth - 1, -1, -1):
        comb += [(4 * k + 2.0, 2.0), (4 * k + 2.0, 999.0)]
        comb += [(4 * k + 1.0, 999.0), (4 * k + 1.0, 2.0)]
    comb += [(1.0, 2.0), (1.0, 1.0)]
    small = [
        _ring(
            (4 * k + 3.0, 500),
            (4 * k + 3.5, 500),
            (4 * k + 3.5, 500.5),
            (4 * k + 3.0, 500.5),
        )
        for k in range(teeth - 1)
    ]
    return [exterior, comb, *small]


def _comb_exterior(teeth: int) -> list[list[tuple[float, float]]]:
    """A zone shaped as a comb of ``teeth`` teeth, a small hole in each."""
    exterior = [(0.0, 0.0), (4.0 * teeth - 2, 0.0)]
    for k in range(teeth - 1, -1, -1):
        exterior += [(4 * k + 2.0, 1000.0), (4 * k + 0.0, 1000.0)]
        if k:
            exterior += [(4 * k + 0.0, 1.0), (4 * k - 2.0, 1.0)]
    exterior.append((0.0, 0.0))
    small = [
        _ring(
            (4 * k + 0.5, 500),
            (4 * k + 1.0, 500),
            (4 * k + 1.0, 500.5),
            (4 * k + 0.5, 500.5),
        )
        for k in range(teeth)
    ]
    return [exterior, *small]


@pytest.mark.parametrize("shape", [_comb_hole, _comb_exterior])
def test_a_comb_places_its_holes_in_near_linear_work(
    shape: Callable[[int], list[list[tuple[float, float]]]],
) -> None:
    """Every small hole lies beside every tooth's height, so placing points
    ring by ring tests each tooth's edges against each hole: work growing
    as the square of the teeth. Placed by one sweep, each edge is ordered
    among the edges a line crosses once, by bisection: the exact
    orientation tests per edge stay flat as the comb grows fourfold."""
    per_edge = []
    orientation = geo._orientation
    for teeth in (250, 1000):
        rings = shape(teeth)
        calls = 0

        def counted(a: Any, b: Any, c: Any) -> int:
            nonlocal calls
            calls += 1
            return orientation(a, b, c)

        with patch.object(geo, "_orientation", counted):
            assert polygon_is_valid(rings)
        per_edge.append(calls / sum(len(ring) - 1 for ring in rings))
    assert per_edge[1] < 1.5 * per_edge[0]
    assert per_edge[1] < 100


def test_the_sweep_line_keeps_its_edges_in_order_in_bounded_blocks() -> None:
    """Edges inserted in any order come out left to right, each insertion
    naming the edge left of it; no block outgrows twice its size, so an
    insertion or removal moves a block at most, whatever the line holds."""
    count = 5 * geo._BLOCK
    order = random.Random(7).sample(range(count), count)
    edges = {x: geo._SweepEdge((2 * x, 0), (2 * x, 2), 1, x) for x in range(count)}
    line = geo._SweepLine()
    placed: list[int] = []
    for x in order:
        left = line.insert(edges[x])
        below = [p for p in placed if p < x]
        assert (left.key if left else None) == (max(below) if below else None)
        placed.append(x)
    blocks = line._blocks
    assert all(len(block) <= 2 * geo._BLOCK for block in blocks)
    assert [edge.key for block in blocks for edge in block] == list(range(count))
    for x in order:
        line.remove(edges[x])
    assert line._blocks == []


def test_a_hole_out_of_place_only_along_a_flat_run_cuts_the_interior() -> None:
    """The hole spans the exterior's notch: only its bottom edge, flat,
    lies outside the exterior, so no edge the sweep reads is out of place.
    The run reaches the exterior at both ends, at vertices both rings
    have, so they cut the interior apart, and the zone is refused."""
    exterior = [(1, 4), (4, 3), (5, 1), (4, 0), (3, 1), (2, 0), (1, 1), (0, 1)]
    exterior += [(0, 2), (1, 2), (1, 4)]
    hole = [(2, 2), (4, 2), (4, 0), (2, 0), (2, 2)]
    rings = _exact_rings([exterior, hole])
    assert not geo._holes_misplaced(rings)  # its flat edge is not read
    assert _interior_disconnected(rings)
    assert not polygon_is_valid([exterior, hole])


def test_holes_overlapping_between_shared_vertices_overlap() -> None:
    """Each hole's first edge lies outside the other, but the diagonal of
    the triangle, between the two corners it shares with the square, runs
    through the square: a hole is placed beside every edge. (Holes
    sharing two vertices also cut the interior apart, which
    polygon_is_valid refuses anyway; the overlap test stands alone.)"""
    exterior = [(-9, -9), (9, -9), (9, 9), (-9, 9), (-9, -9)]
    square = [(4, 4), (0, 4), (0, 0), (4, 0), (4, 4)]
    triangle = [(4, 4), (5, -1), (0, 0), (4, 4)]
    assert geo._holes_misplaced(_exact_rings([exterior, square, triangle]))
    assert geo._holes_misplaced(_exact_rings([exterior, triangle, square]))
    assert not geo._holes_misplaced(_exact_rings([exterior, square]))
    assert not geo._holes_misplaced(_exact_rings([exterior, triangle]))


def test_fine_detail_in_a_coarse_zone_stays_n_log_n() -> None:
    """A dense run of tiny edges among long ones costs what any edges do."""
    coarse, fine = 3000, 2000
    points = [
        (10 * math.cos(math.pi * k / coarse), 10 * math.sin(math.pi * k / coarse))
        for k in range(coarse + 1)
    ]
    points += [(-0.005, -0.001)]
    points += [
        (-0.005 + 0.01 * k / fine, -0.001 - (0.0005 if k % 2 else 0))
        for k in range(fine)
    ]
    points += [(0.005, -0.001)]
    ring = [*points, points[0]]
    answer, steps = _orientations([ring])
    assert answer
    assert steps < 8 * _n_log_n([ring])


_WIDE = st.tuples(st.integers(0, 300), st.integers(0, 300))


@given(
    rings=st.lists(
        st.lists(st.one_of(_SMALL, _WIDE), min_size=3, max_size=12),
        min_size=1,
        max_size=4,
    ),
    shared=st.lists(st.tuples(st.integers(0, 99), st.integers(0, 99)), max_size=4),
)
@settings(max_examples=500)
def test_the_sweep_judges_integer_rings_as_every_pair_does(
    rings: list[list[tuple[int, int]]], shared: list[tuple[int, int]]
) -> None:
    """Small and wide integer rings, crowded with crossings, touches,
    collinear runs and vertices of one ring copied into another: the sweep
    answers as judging every pair of edges does."""
    points = [p for ring in rings for p in ring]
    for target, source in shared:
        ring = rings[target % len(rings)]
        ring[target % len(ring)] = points[source % len(points)]
    floats = [[(float(x), float(y)) for x, y in [*ring, ring[0]]] for ring in rings]
    cleaned = _cleaned(floats)
    assert geo._edges_meet_wrongly(cleaned) is _wrong_by_brute_force(cleaned)


def _zigzag(edges: int, gap: float) -> list[tuple[float, float]]:
    """Teeth of height 1, ``gap`` apart, closed by a square base below."""
    points = [(k * gap, float(k % 2)) for k in range(edges - 2)]
    return _ring(*points, ((edges - 3) * gap, -1.0), (0.0, -1.0))


def _star(spikes: int, inner: float) -> list[tuple[float, float]]:
    """Spikes reaching radius 1, their valleys at radius ``inner``."""
    points: list[tuple[float, float]] = []
    for k in range(spikes):
        tip, valley = 2 * math.pi * k / spikes, 2 * math.pi * (k + 0.5) / spikes
        points += [
            (math.cos(tip), math.sin(tip)),
            (inner * math.cos(valley), inner * math.sin(valley)),
        ]
    return _ring(*points)


@pytest.mark.parametrize(
    "ring",
    [
        pytest.param(_zigzag(66, 1e-8), id="66-edge zigzag, teeth 1e-8 apart"),
        pytest.param(_zigzag(68, 1e-8), id="68-edge zigzag, teeth 1e-8 apart"),
        pytest.param(_zigzag(10_000, 1e-8), id="10,000-edge zigzag"),
        pytest.param(_star(400, 1e-3), id="400-spike star, valleys at 1e-3"),
        pytest.param(_star(400, 1e-30), id="400-spike star, valleys at 1e-30"),
        pytest.param(_star(400, 2.0**-1000), id="400-spike star, valleys at 2**-1000"),
    ],
)
def test_near_degenerate_zones_validate_in_n_log_n_steps(
    ring: list[tuple[float, float]],
) -> None:
    """Long, nearly parallel edges, or edges converging on a point, at
    every level of the coordinates' precision: no more steps than any."""
    answer, steps = _orientations([ring])
    assert answer
    assert steps < 8 * _n_log_n([ring])


_TINY = st.integers(0, 1074).map(lambda k: 2.0**-k)
_NEAR_DEGENERATE_RINGS = st.one_of(
    st.builds(_zigzag, st.integers(5, 80), _TINY),
    st.builds(_star, st.integers(3, 50), _TINY),
    st.builds(_circle, st.integers(3, 120), _TINY),
)


@given(
    ring=_NEAR_DEGENERATE_RINGS,
    dent=st.none() | st.tuples(st.integers(0, 10**6), st.integers(0, 10**6)),
)
@settings(max_examples=300, deadline=None)
def test_the_answer_equals_checking_every_pair(
    ring: list[tuple[float, float]], dent: tuple[int, int] | None
) -> None:
    """On zigzags, stars and polygons scaled down to the last float bit,
    one vertex optionally moved onto another (a touch), the sweep answers
    exactly as judging every pair of edges does."""
    if dent is not None:
        body = ring[:-1]
        body[dent[0] % len(body)] = body[dent[1] % len(body)]
        ring = _ring(*body)
    cleaned = _cleaned([ring])
    assert geo._edges_meet_wrongly(cleaned) is _wrong_by_brute_force(cleaned)


@given(
    offsets=st.lists(
        st.tuples(st.integers(-3, 3), st.integers(-3, 3)), min_size=2, max_size=40
    ),
    tiny=_TINY,
)
@settings(max_examples=300, deadline=None)
def test_nearly_parallel_long_edges_are_judged_as_every_pair_is(
    offsets: list[tuple[int, int]], tiny: float
) -> None:
    """A ring of long edges a few ``tiny`` apart at each end, crossing,
    touching or overlapping where their offsets cross or tie: the sweep
    answers as judging every pair of edges does."""
    points = [
        point
        for left, right in offsets
        for point in ((0.0, left * tiny), (1.0, 1.0 + right * tiny))
    ]
    cleaned = _cleaned([[*points, points[0]]])
    assert geo._edges_meet_wrongly(cleaned) is _wrong_by_brute_force(cleaned)


def _bundle(edges: int, gap: float) -> list[tuple[float, float]]:
    """Parallel diagonal edges ``gap`` apart, zigzagging up, closed below."""
    teeth = [(float(k % 2), k % 2 + k * gap) for k in range(edges - 4 + (edges % 2))]
    top = teeth[-1][1]
    return _ring(*teeth, (2.0, top), (2.0, -1.0), (-1.0, -1.0), (-1.0, 0.0))


def test_a_bundle_validates_in_n_log_n_steps() -> None:
    """Hundreds of long edges 1e-12 apart, every one beside the next."""
    ring = _bundle(600, 1e-12)
    answer, steps = _orientations([ring])
    assert answer
    assert steps < 8 * _n_log_n([ring])


def test_a_bundle_validates_in_linear_memory() -> None:
    """No set of pairs is kept: a thousand edges whose boxes all overlap
    (half a million pairs) peak at a few megabytes."""
    ring = _bundle(1000, 1e-12)
    tracemalloc.start()
    try:
        assert polygon_is_valid([ring])
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 8_000_000


def _inside_by_brute_force(p: tuple[int, int], ring: list[tuple[int, int]]) -> bool:
    """Whether a point off the ring is inside it: a ray to +x crosses it an
    odd number of times (an edge counted from its lower end up)."""
    inside = False
    for a, b in itertools.pairwise(ring):
        if (a[1] > p[1]) != (b[1] > p[1]) and (_orientation(a, b, p) > 0) == (
            b[1] > a[1]
        ):
            inside = not inside
    return inside


def _valid_by_brute_force(rings: list[list[tuple[int, int]]]) -> bool:
    """An oracle on integer rings, every pair of edges and every point
    against every ring: each ring simple; two rings meeting only at
    vertices both have; the middle of every hole edge inside the exterior
    and outside every other hole; the interior connected."""
    doubled = [
        [
            (2 * x, 2 * y)
            for i, (x, y) in enumerate(ring)
            if i == 0 or (x, y) != ring[i - 1]
        ]
        for ring in rings
    ]
    if not all(_simple_by_brute_force(ring) for ring in doubled):
        return False
    for r, ring in enumerate(doubled):
        for other in doubled[r + 1 :]:
            for a, b in itertools.pairwise(ring):
                for c, d in itertools.pairwise(other):
                    if _int_meet(a, b, c, d) and not (
                        {a, b} & {c, d} and _orientation_differs(a, b, c, d)
                    ):
                        return False
    # No ring touches another's edge between its ends: every middle is off
    # every other ring.
    for h, hole in enumerate(doubled[1:], start=1):
        for a, b in itertools.pairwise(hole):
            middle = ((a[0] + b[0]) // 2, (a[1] + b[1]) // 2)
            if not _inside_by_brute_force(middle, doubled[0]):
                return False
            if any(
                _inside_by_brute_force(middle, other)
                for o, other in enumerate(doubled[1:], start=1)
                if o != h
            ):
                return False
    return not _interior_disconnected(doubled)


def _orientation_differs(
    a: tuple[int, int], b: tuple[int, int], c: tuple[int, int], d: tuple[int, int]
) -> bool:
    """Whether two edges sharing an end meet only there: not along a line."""
    shared = ({a, b} & {c, d}).pop()
    u = b if a == shared else a
    v = d if c == shared else c
    if _orientation(shared, u, v):
        return True
    return (u[0] - shared[0]) * (v[0] - shared[0]) + (u[1] - shared[1]) * (
        v[1] - shared[1]
    ) < 0


_EXTERIORS = [
    [(0, 0), (6, 0), (6, 6), (0, 6), (0, 0)],
    [(0, 0), (6, 0), (0, 6), (0, 0)],
    [(0, 0), (6, 0), (6, 3), (3, 3), (3, 6), (0, 6), (0, 0)],
    [(0, 0), (6, 0), (6, 6), (4, 6), (4, 2), (2, 2), (2, 6), (0, 6), (0, 0)],
    # A notch up from the bottom, to (3, 1): a hole over it spans it flat.
    [
        *((1, 4), (4, 3), (5, 1), (4, 0), (3, 1), (2, 0)),
        *((1, 1), (0, 1), (0, 2), (1, 2), (1, 4)),
    ],
]
_GRID = st.tuples(st.integers(0, 6), st.integers(0, 6))


def _box_hole(
    x: int, y: int, width: int, height: int, cut: int
) -> list[tuple[int, int]]:
    """A box, or with corner ``cut`` (of 4) cut off, the triangle left."""
    corners = [(x, y), (x + width, y), (x + width, y + height), (x, y + height)]
    kept = corners[:cut] + corners[cut + 1 :]
    return [*kept, kept[0]]


_HOLES = st.one_of(
    st.lists(_GRID, min_size=3, max_size=4).map(lambda ring: [*ring, ring[0]]),
    st.builds(
        _box_hole,
        st.integers(-1, 6),
        st.integers(-1, 6),
        st.integers(1, 3),
        st.integers(1, 3),
        st.integers(0, 4),
    ),
)


@given(
    exterior=st.sampled_from(_EXTERIORS),
    reverse=st.booleans(),
    holes=st.lists(_HOLES, min_size=1, max_size=4),
    flips=st.lists(st.booleans(), min_size=4, max_size=4),
)
@example(  # a hole out of place only along its horizontal bottom edge
    exterior=_EXTERIORS[4],
    reverse=False,
    holes=[_box_hole(2, 0, 2, 2, 4)],
    flips=[True, False, False, False],
)
@example(  # a hole inside another, both inside the exterior
    exterior=_EXTERIORS[0],
    reverse=False,
    holes=[_box_hole(1, 1, 3, 3, 4), _box_hole(2, 2, 1, 1, 4)],
    flips=[False, True, False, False],
)
@example(  # holes meeting at a vertex, one also at the exterior's corner
    exterior=_EXTERIORS[0],
    reverse=True,
    holes=[_box_hole(0, 0, 2, 2, 0), _box_hole(2, 2, 2, 2, 4)],
    flips=[False, False, False, False],
)
@settings(max_examples=3000)
def test_holes_are_placed_as_point_by_point_casts_place_them(
    exterior: list[tuple[int, int]],
    reverse: bool,
    holes: list[list[tuple[int, int]]],
    flips: list[bool],
) -> None:
    """On small integer zones crowded with holes touching, nested, outside
    and overlapping, in either winding, the check equals an oracle that
    casts a ray from the middle of every hole edge against every ring."""
    rings = [exterior[::-1] if reverse else exterior]
    rings += [
        hole[::-1] if flip else hole for hole, flip in zip(holes, flips, strict=False)
    ]
    expected = _valid_by_brute_force(rings)
    floats = [[(float(x), float(y)) for x, y in ring] for ring in rings]
    assert polygon_is_valid(floats) is expected


# -- Circle and polygon overlap (GTFS-Flex zones) ------------------------------

_M_PER_DEG = _EARTH_RADIUS_M * math.pi / 180.0


def _metres_to_degrees(
    lat0: float, lon0: float, ring: list[tuple[float, float]]
) -> tuple[tuple[float, float], ...]:
    """(east, north) metres around (lat0, lon0) as closed (lat, lon) ring."""
    scale = _M_PER_DEG * math.cos(math.radians(lat0))
    points = [(lat0 + north / _M_PER_DEG, lon0 + east / scale) for east, north in ring]
    return (*points, points[0])


def _square(lat0: float, lon0: float, half: float) -> FlexPolygon:
    corners = [(-half, -half), (half, -half), (half, half), (-half, half)]
    return FlexPolygon(exterior=_metres_to_degrees(lat0, lon0, corners), holes=())


def _at(lat0: float, lon0: float, east: float, north: float, radius: float) -> Circle:
    scale = _M_PER_DEG * math.cos(math.radians(lat0))
    return Circle(lat0 + north / _M_PER_DEG, lon0 + east / scale, radius)


_BASE = (41.0, -87.0)
# A U: a 400 m square with its top-middle 200 x 300 m cut out.
_U = FlexPolygon(
    exterior=_metres_to_degrees(
        *_BASE,
        [
            (-200, -200),
            (200, -200),
            (200, 200),
            (100, 200),
            (100, -100),
            (-100, -100),
            (-100, 200),
            (-200, 200),
        ],
    ),
    holes=(),
)
_HOLED = FlexPolygon(
    exterior=_square(*_BASE, 500).exterior,
    holes=(_square(*_BASE, 200).exterior,),
)


# 359 degrees wide, unsplit: a strip along the equator from 179.5 W, up a
# meridian, and a strip at 39-40 N to 179.5 E. Just east of 180 at the
# equator only the copy a turn east reaches (its west end); just west of 180
# at 39.5 N only the copy a turn west (its east end).
_Z_BAND = FlexPolygon(
    exterior=(
        (0, -179.5),
        (0, 1),
        (39, 1),
        (39, 179.5),
        (40, 179.5),
        (40, 0),
        (1, 0),
        (1, -179.5),
        (0, -179.5),
    ),
    holes=(),
)


@pytest.mark.parametrize(
    ("polygon", "zone", "overlaps"),
    [
        pytest.param(
            _square(*_BASE, 100), _at(*_BASE, 0, 0, 1), True, id="centre inside"
        ),
        pytest.param(
            _square(*_BASE, 100), _at(*_BASE, 0, 0, 0), True, id="radius 0 inside"
        ),
        pytest.param(
            _square(*_BASE, 100), _at(*_BASE, 100, 0, 0), True, id="radius 0 on an edge"
        ),
        pytest.param(
            _square(*_BASE, 100), _at(*_BASE, 150, 0, 49), False, id="49 m short"
        ),
        pytest.param(
            _square(*_BASE, 100), _at(*_BASE, 150, 0, 51), True, id="edge within 51 m"
        ),
        pytest.param(_square(*_BASE, 100), _at(*_BASE, 5000, 0, 100), False, id="far"),
        pytest.param(_U, _at(*_BASE, 0, 100, 50), False, id="in a concave notch"),
        pytest.param(_U, _at(*_BASE, 0, 100, 150), True, id="notch, reaching the U"),
        pytest.param(_HOLED, _at(*_BASE, 0, 0, 100), False, id="in a hole"),
        pytest.param(
            _HOLED, _at(*_BASE, 0, 0, 250), True, id="hole, reaching its edge"
        ),
        pytest.param(_HOLED, _at(*_BASE, 300, 0, 10), True, id="between hole and edge"),
        pytest.param(
            _square(0.0, -179.999, 50),
            Circle(0.0, 179.9995, 150.0),
            True,
            id="just across the antimeridian",
        ),
        pytest.param(
            _square(0.0, 179.9995, 20),
            Circle(0.0, -179.999, 50.0),
            False,
            id="across the antimeridian, out of reach",
        ),
        pytest.param(
            FlexPolygon(
                exterior=((0, -179), (0, 179), (1, 179), (1, -179), (0, -179)),
                holes=(),
            ),
            Circle(0.5, 179.5, 60_000.0),
            True,
            id="an unsplit band the long way round, its 179 edge in reach",
        ),
        pytest.param(
            FlexPolygon(
                exterior=((0, 179), (1, 179), (1, -179), (0, -179), (0, 179)),
                holes=(),
            ),
            Circle(0.5, 179.5, 60_000.0),
            True,
            id="the same band from another start vertex",
        ),
        pytest.param(
            FlexPolygon(
                exterior=((0, 179.5), (0, -179.5), (1, -179.5), (1, 179.5), (0, 179.5)),
                holes=(),
            ),
            Circle(0.5, -179.9, 50_000.0),
            True,
            id="an unsplit band reaching the circle from the copy a turn east",
        ),
        pytest.param(
            FlexPolygon(
                exterior=(
                    (0, -179.5),
                    (1, -179.5),
                    (1, 179.5),
                    (0, 179.5),
                    (0, -179.5),
                ),
                holes=(),
            ),
            Circle(0.5, -179.9, 50_000.0),
            True,
            id="the same band from another start vertex, east copy",
        ),
        pytest.param(
            FlexPolygon(
                exterior=((0, 0), (0, 179.9), (1, 179.9), (1, 0), (0, 0)),
                holes=(),
            ),
            Circle(0.5, -179.95, 20_000.0),
            True,
            id="a zone nearly half a turn wide, its far edge across the antimeridian",
        ),
        pytest.param(
            _Z_BAND,
            Circle(0.5, 179.9, 70_000.0),
            True,
            id="a Z band reached only by its copy a turn east",
        ),
        pytest.param(
            _Z_BAND,
            Circle(39.5, -179.9, 70_000.0),
            True,
            id="a Z band reached only by its copy a turn west",
        ),
        pytest.param(
            _square(80.0, 10.0, 100),
            _at(80.0, 10.0, 150, 0, 51),
            True,
            id="at 80 N, edge within 51 m",
        ),
        pytest.param(
            _square(80.0, 10.0, 100),
            _at(80.0, 10.0, 150, 0, 49),
            False,
            id="at 80 N, 49 m short",
        ),
    ],
)
def test_polygon_overlaps_circle(
    polygon: FlexPolygon, zone: Circle, overlaps: bool
) -> None:
    assert polygon_overlaps_circle(polygon, zone) is overlaps


_LATS = st.floats(-70, 70)
_LONS = st.floats(-179, 179)
_METRES = st.floats(-2000, 2000)


@given(
    lat0=_LATS,
    lon0=_LONS,
    corner=st.tuples(_METRES, _METRES),
    size=st.tuples(st.floats(2, 2000), st.floats(2, 2000)),
    point=st.tuples(_METRES, _METRES),
)
def test_radius_zero_on_a_rectangle_is_its_bounds_check(
    lat0: float,
    lon0: float,
    corner: tuple[float, float],
    size: tuple[float, float],
    point: tuple[float, float],
) -> None:
    """A zero-radius circle overlaps an axis-aligned rectangle exactly when
    its centre lies within the rectangle's bounds."""
    west, south = corner
    east, north = west + size[0], south + size[1]
    x, y = point
    # Clear of the boundary, where either answer is within float error.
    assume(min(abs(x - west), abs(x - east), abs(y - south), abs(y - north)) > 1e-3)
    rectangle = FlexPolygon(
        exterior=_metres_to_degrees(
            lat0, lon0, [(west, south), (east, south), (east, north), (west, north)]
        ),
        holes=(),
    )
    inside = west < x < east and south < y < north
    assert polygon_overlaps_circle(rectangle, _at(lat0, lon0, x, y, 0)) is inside


@given(
    south=st.floats(-70, 69),
    height=st.floats(1e-6, 1),
    west=st.floats(-180, 179),
    reach=st.floats(1e-9, 1),
    side=st.sampled_from(["south", "north", "west", "east"]),
    along=st.floats(0, 1),
)
def test_a_point_on_a_rectangle_edge_overlaps_at_radius_zero(  # noqa: PLR0917
    south: float,
    height: float,
    west: float,
    reach: float,
    side: str,
    along: float,
) -> None:
    """The boundary belongs to the zone: a zero-radius circle on any edge of
    an axis-aligned rectangle overlaps it, wherever on the edge -- next to
    either end too -- and however far east the edge lies (up to 180)."""
    north, east = south + height, west + reach * (180 - west)
    assume(west < east <= 180)
    rectangle = _box(south, west, north, east)
    width = east - west
    lat, lon = {
        "south": (south, west + along * width),
        "north": (north, west + along * width),
        "west": (south + along * height, west),
        "east": (south + along * height, east),
    }[side]
    assume(south <= lat <= north and west <= lon <= east)
    assert polygon_overlaps_circle(rectangle, Circle(lat, lon, 0.0))


def _box(
    south: float,
    west: float,
    north: float,
    east: float,
    holes: tuple[tuple[tuple[float, float], ...], ...] = (),
) -> FlexPolygon:
    return FlexPolygon(
        exterior=(
            (south, west),
            (south, east),
            (north, east),
            (north, west),
            (south, west),
        ),
        holes=holes,
    )


_PLANE = st.floats(-1e6, 1e6)


@given(
    a=st.tuples(_PLANE, _PLANE),
    direction=st.tuples(st.floats(-1, 1), st.floats(-1, 1)),
    length=st.floats(1e-6, 1e3),
    offset=st.floats(-1e-3, 1e-3),
)
def test_segment_distance_is_within_rounding_of_exact(
    a: tuple[float, float],
    direction: tuple[float, float],
    length: float,
    offset: float,
) -> None:
    """Against the exact distance in rationals, within a few ulps of the
    nearer vertex's magnitude -- including short edges far away with the
    origin near their line, where a cross product from the far vertex
    (``a x b``) is off by hundreds."""
    norm = math.hypot(*direction)
    assume(norm > 1e-3)
    ux, uy = direction[0] / norm, direction[1] / norm
    # Shift the edge so the origin lies near its line: a short edge far away.
    ax, ay = a[0] + offset * -uy, a[1] + offset * ux
    ax, ay = ax - (ax * ux + ay * uy) * ux, ay - (ax * ux + ay * uy) * uy
    start = (ax - ux * length / 2, ay - uy * length / 2)
    end = (ax + ux * length / 2, ay + uy * length / 2)
    exact = _exact_segment_distance(start, end)
    got = geo._segment_distance(start, end)
    scale = min(math.hypot(*start), math.hypot(*end)) + length
    assert abs(got - exact) <= 4 * sys.float_info.epsilon * scale


def _exact_segment_distance(a: tuple[float, float], b: tuple[float, float]) -> float:
    """The distance from the origin to ab, exactly in rationals, then rounded."""
    ax, ay, bx, by = map(Fraction, (*a, *b))
    dx, dy = bx - ax, by - ay
    length = dx * dx + dy * dy
    t = 0 if length == 0 else min(1, max(0, -(ax * dx + ay * dy) / length))
    x, y = ax + t * dx, ay + t * dy
    squared = x * x + y * y
    with decimal.localcontext() as context:
        context.prec = 80
        root = (
            decimal.Decimal(squared.numerator) / decimal.Decimal(squared.denominator)
        ).sqrt()
    return float(root)


@pytest.mark.parametrize(
    ("polygon", "zone"),
    [
        pytest.param(
            _box(0.0, 0.0, 1.0, 170.0),
            Circle(0.046875, 170.0, 0.0),
            id="east edge of a 170-degree zone",
        ),
        pytest.param(
            _box(0.0, 0.0, 1.0, 1.0),
            Circle(1.0, 4.12e-263, 0.0),
            id="next to the far end of the north edge",
        ),
        pytest.param(
            _box(51.4, -0.1278, 51.6, 0.5),
            Circle(51.6, math.nextafter(-0.1278, 1), 0.0),
            id="one ulp from a London-sized zone's corner",
        ),
        pytest.param(
            _box(51.0, 0.001, 51.1, 0.011),
            Circle(51.1, math.nextafter(0.001, 1), 0.0),
            id="one ulp east of a small zone's corner",
        ),
        pytest.param(
            _box(-1.0, 0.0, 2.0, 2.0, holes=(_box(0.0, 0.5, 1.0, 1.5).exterior,)),
            Circle(0.109375, 0.5, 0.0),
            id="on a hole's west edge, where crossings say inside the hole",
        ),
        pytest.param(
            _box(0.0, 179.0, 1.0, 180.0),
            Circle(0.046875, -180.0, 0.0),
            id="on an edge at 180, from -180",
        ),
        pytest.param(
            _box(0.0, 0.0, 1.0, 1e-12),
            Circle(1.0, 5e-324, 0.0),
            id="a dot product underflowing to zero",
        ),
    ],
)
def test_a_boundary_point_overlaps_at_radius_zero(
    polygon: FlexPolygon, zone: Circle
) -> None:
    """Rounding never moves a boundary point out. Main's foot-of-the-
    perpendicular step missed the 170-degree edge, the hole's west edge and
    the antimeridian copy; an end test read off the far vertex missed the
    three next to an edge's end; a non-strict end test missed the
    underflowing dot product."""
    assert polygon_overlaps_circle(polygon, zone)


@given(
    south=st.integers(-60 * 1024, 60 * 1024),
    west=st.integers(-170 * 1024, 170 * 1024),
    rise=st.integers(-4000, 4000).filter(bool),
    run=st.integers(-4000, 4000).filter(bool),
    eighths=st.integers(1, 7),
    side=st.sampled_from([1, -1]),
    radius=st.sampled_from([5e-324, 1e-13, 1e-11, 1e-10, 1e-6]),
)
@example(
    south=int(45.9912109375 * 1024),
    west=int(-130.4033203125 * 1024),
    rise=int((44.021484375 - 45.9912109375) * 1024),
    run=int((-132.8720703125 + 130.4033203125) * 1024),
    eighths=3,
    side=1,
    radius=1e-11,
)
@settings(max_examples=500)
def test_a_tiny_circle_centred_on_a_diagonal_edge_overlaps(  # noqa: PLR0917
    south: int, west: int, rise: int, run: int, eighths: int, side: int, radius: float
) -> None:
    """Centred exactly on an edge, a circle reaches it at any radius, on
    either side of the polygon: a float distance off by a rounding residue
    of about 1e-11 m once missed a smaller circle."""
    lat_a, lon_a = south / 1024, west / 1024
    dlat, dlon = rise / 1024, run / 1024
    centre = (lat_a + dlat * eighths / 8, lon_a + dlon * eighths / 8)
    third = (lat_a + dlat / 2 - side * dlon, lon_a + dlon / 2 + side * dlat)
    triangle = FlexPolygon(
        exterior=((lat_a, lon_a), (lat_a + dlat, lon_a + dlon), third, (lat_a, lon_a)),
        holes=(),
    )
    assert polygon_overlaps_circle(triangle, Circle(*centre, radius))


@pytest.mark.parametrize("ulps", [1, 3, 1000])
def test_a_tiny_circle_beside_an_edge_reaches_it_only_as_far_as_its_radius(
    ulps: int,
) -> None:
    """Near the boundary the answer is the exact distance's: a circle a
    few ulps of latitude north of an edge (some 1e-11 m) reaches it at a
    radius of that gap, and not at the double just below it."""
    lat = 1.0 + ulps * math.ulp(1.0)
    gap = (Fraction(lat) - 1) * Fraction(_M_PER_DEG_LAT)
    polygon = _box(0.0, 0.0, 1.0, 1.0)
    above = float(gap) if Fraction(float(gap)) >= gap else math.nextafter(float(gap), 1)
    below = math.nextafter(above, 0)
    assert Fraction(below) < gap <= Fraction(above)
    assert not polygon_overlaps_circle(polygon, Circle(lat, 0.5, below))
    assert polygon_overlaps_circle(polygon, Circle(lat, 0.5, above))


@given(
    origin=st.tuples(_LATS, _LONS),
    count=st.integers(3, 9),
    radius=st.floats(50, 2000),
    turn=st.floats(0, 2 * math.pi),
    point=st.tuples(_METRES, _METRES),
)
def test_radius_zero_on_a_convex_polygon_is_the_half_plane_test(
    origin: tuple[float, float],
    count: int,
    radius: float,
    turn: float,
    point: tuple[float, float],
) -> None:
    """For a convex polygon (counterclockwise), containment is being left of
    every edge."""
    lat0, lon0 = origin
    corners = [
        (
            radius * math.cos(turn + 2 * math.pi * k / count),
            radius * math.sin(turn + 2 * math.pi * k / count),
        )
        for k in range(count)
    ]
    sides = [(a, b) for a, b in zip(corners, [*corners[1:], corners[0]], strict=True)]
    x, y = point
    crosses = [
        (b[0] - a[0]) * (y - a[1]) - (b[1] - a[1]) * (x - a[0]) for a, b in sides
    ]
    assume(all(abs(cross) > 1e-3 for cross in crosses))
    polygon = FlexPolygon(exterior=_metres_to_degrees(lat0, lon0, corners), holes=())
    assert polygon_overlaps_circle(polygon, _at(lat0, lon0, x, y, 0)) is all(
        cross > 0 for cross in crosses
    )


@pytest.mark.parametrize(
    "polygon",
    [
        # A repeated vertex at the centre: an edge of no length, no error.
        FlexPolygon(((0.0, 0.0), (0.0, 0.0), (1.0, 0.0), (0.0, 1.0), (0.0, 0.0)), ()),
        FlexPolygon(((0.0, 0.0), (1.0, 0.0), (0.0, 1.0), (0.0, 0.0)), ()),
        FlexPolygon(
            ((-50.0, 120.0), (-49.0, 120.0), (-50.0, 121.0), (-50.0, 120.0)), ()
        ),
    ],
)
def test_an_infinite_radius_overlaps_every_polygon(polygon: FlexPolygon) -> None:
    """A circle of infinite radius holds the whole globe, so it overlaps
    every polygon -- answered, not an OverflowError from measuring an edge
    against an infinite reach."""
    assert polygon_overlaps_circle(polygon, Circle(0.0, 0.0, math.inf))


@given(
    lat0=_LATS, lon0=_LONS, point=st.tuples(st.floats(-190, 190), st.floats(-190, 190))
)
def test_a_point_in_a_hole_is_never_contained(
    lat0: float, lon0: float, point: tuple[float, float]
) -> None:
    """Strictly inside a hole (clear of its edges), a zero-radius circle
    meets no part of the polygon."""
    holed = FlexPolygon(
        exterior=_square(lat0, lon0, 500).exterior,
        holes=(_square(lat0, lon0, 200).exterior,),
    )
    assert not polygon_overlaps_circle(holed, _at(lat0, lon0, *point, 0))


@given(
    lat0=_LATS,
    lon0=_LONS,
    point=st.tuples(_METRES, _METRES),
    radius=st.floats(0, 3000),
    more=st.floats(0, 3000),
)
def test_overlap_grows_with_the_radius(
    lat0: float, lon0: float, point: tuple[float, float], radius: float, more: float
) -> None:
    """Overlapping at one radius, a circle overlaps at every larger one."""
    polygon = (
        _U
        if (lat0, lon0) == _BASE
        else FlexPolygon(
            exterior=_metres_to_degrees(
                lat0,
                lon0,
                [
                    (-200, -200),
                    (200, -200),
                    (200, 200),
                    (100, 200),
                    (100, -100),
                    (-100, -100),
                    (-100, 200),
                    (-200, 200),
                ],
            ),
            holes=(_square(lat0, lon0, 50).exterior,),
        )
    )
    if polygon_overlaps_circle(polygon, _at(lat0, lon0, *point, radius)):
        assert polygon_overlaps_circle(polygon, _at(lat0, lon0, *point, radius + more))


@given(
    lat0=_LATS,
    lon0=_LONS,
    point=st.tuples(st.floats(-20_000, 20_000), st.floats(-20_000, 20_000)),
    radius=st.floats(0, 5000),
)
def test_disjoint_bounding_boxes_never_overlap(
    lat0: float, lon0: float, point: tuple[float, float], radius: float
) -> None:
    """A circle whose bounding box misses the polygon's misses the polygon."""
    polygon = _square(lat0, lon0, 300)
    x, y = point
    if abs(x) > 300 + radius * 1.01 or abs(y) > 300 + radius * 1.01:
        assert not polygon_overlaps_circle(polygon, _at(lat0, lon0, x, y, radius))


@given(
    lat0=_LATS,
    lon0=_LONS,
    bearing=st.floats(0, 2 * math.pi),
    distance=st.floats(10, 5000),
)
def test_reach_matches_great_circle_distance_within_one_percent(
    lat0: float, lon0: float, bearing: float, distance: float
) -> None:
    """A tiny zone ``distance`` away (by great circle) is reached by a radius
    1% over it and missed by one 1% under -- the planar scaling's stated
    accuracy within a few kilometres outside polar latitudes."""
    east, north = distance * math.sin(bearing), distance * math.cos(bearing)
    zone = _square(lat0, lon0, 0.5)
    centre = _at(lat0, lon0, east, north, 0)
    true = great_circle_m(centre.latitude, centre.longitude, lat0, lon0)
    reach = Circle(centre.latitude, centre.longitude, true * 1.01 + 1)
    short = Circle(centre.latitude, centre.longitude, max(0.0, true * 0.99 - 1))
    assert polygon_overlaps_circle(zone, reach)
    assert not polygon_overlaps_circle(zone, short)


@given(
    origin=st.tuples(st.floats(-80, 80), st.floats(-180, 180)),
    count=st.integers(3, 9),
    size=st.floats(50, 2000),
    shift=st.integers(0, 8),
    circle=st.tuples(_METRES, _METRES, st.floats(0, 3000)),
)
# A point within rounding of a vertex: each edge's tests rounded differently
# with its direction, so the ring's winding changed the answer.
@example(
    origin=(0.0, 0.0), count=7, size=60.0, shift=0, circle=(60.0, 1.175494351e-38, 0.0)
)
@example(
    origin=(0.0, 0.0), count=7, size=1801.0, shift=3, circle=(1801.0, 7.68e-185, 0.0)
)
def test_the_answer_ignores_the_start_vertex_and_winding(
    origin: tuple[float, float],
    count: int,
    size: float,
    shift: int,
    circle: tuple[float, float, float],
) -> None:
    """A ring names the same zone from any start vertex, either way round --
    near the antimeridian too."""
    lat0, lon0 = origin
    corners = [
        (
            size * math.cos(2 * math.pi * k / count),
            size * math.sin(2 * math.pi * k / count),
        )
        for k in range(count)
    ]
    body = list(_metres_to_degrees(lat0, lon0, corners)[:-1])
    shift %= len(body)
    zone = _at(lat0, lon0, *circle)
    answers = set()
    for ring in (body[shift:] + body[:shift], (body[shift:] + body[:shift])[::-1]):
        polygon = FlexPolygon(exterior=(*ring, ring[0]), holes=())
        answers.add(polygon_overlaps_circle(polygon, zone))
    reference = FlexPolygon(exterior=(*body, body[0]), holes=())
    answers.add(polygon_overlaps_circle(reference, zone))
    assert len(answers) == 1


def _rectangle_reach(
    south: float, north: float, west: float, east: float, zone: Circle
) -> bool:
    """Whether a longitude/latitude rectangle meets a circle, in the scaled
    plane, over every copy of it within two turns: axis-aligned there, its
    distance from the centre is a clamp per axis.

    Each copy's edge (``east + turn``) is formed first, as the library moves
    the polygon: ``zone.longitude - east - turn`` rounded -179.99999999999997
    - 180 onto -360, reading a centre 3e-14 degrees outside as on the edge.
    """
    scale = _M_PER_DEG * math.cos(math.radians(zone.latitude))
    dy = max(south - zone.latitude, 0.0, zone.latitude - north) * _M_PER_DEG
    return any(
        math.hypot(
            max((west + turn) - zone.longitude, 0.0, zone.longitude - (east + turn))
            * scale,
            dy,
        )
        <= zone.radius_m
        for turn in (-720.0, -360.0, 0.0, 360.0, 720.0)
    )


@given(
    west=st.floats(-180, 10),
    span=st.floats(170, 359),
    corner=st.integers(0, 3),
    circle=st.tuples(st.floats(-0.5, 1.5), st.floats(-180, 180), st.floats(0, 100_000)),
)
@example(west=0.0, span=180.0, corner=0, circle=(0.0, -179.99999999999997, 0.0))
def test_a_wide_zone_answers_as_its_nearest_copy_from_every_start(
    west: float, span: float, corner: int, circle: tuple[float, float, float]
) -> None:
    """Zones 170 to 359 degrees wide, around the antimeridian: from any
    start corner, the answer is whether any copy a turn or two away
    reaches the circle (computed independently, by clamping)."""
    east = west + span
    assume(east <= 180)
    corners = [(0.0, west), (0.0, east), (1.0, east), (1.0, west)]
    rotated = corners[corner:] + corners[:corner]
    polygon = FlexPolygon(exterior=(*rotated, rotated[0]), holes=())
    zone = Circle(*circle)
    assert polygon_overlaps_circle(polygon, zone) is _rectangle_reach(
        0.0, 1.0, west, east, zone
    )


# -- in_circle is great_circle_m within the radius, whatever the zone -----------


def _destination(
    lat: float, lon: float, bearing: float, distance_m: float
) -> tuple[float, float]:
    """The point ``distance_m`` from (lat, lon) along ``bearing`` (radians)
    on the same sphere great_circle_m measures."""
    delta = distance_m / _EARTH_RADIUS_M
    phi1, lambda1 = math.radians(lat), math.radians(lon)
    phi2 = math.asin(
        math.sin(phi1) * math.cos(delta)
        + math.cos(phi1) * math.sin(delta) * math.cos(bearing)
    )
    lambda2 = lambda1 + math.atan2(
        math.sin(bearing) * math.sin(delta) * math.cos(phi1),
        math.cos(delta) - math.sin(phi1) * math.sin(phi2),
    )
    lon2 = (math.degrees(lambda2) + 180.0) % 360.0 - 180.0
    return math.degrees(phi2), lon2


@given(
    zone_lat=st.floats(-90, 90),
    zone_lon=st.floats(-180, 180),
    radius=st.sampled_from(
        [1.0, 500.0, 50_000.0, 500_000.0, 3_000_000.0, 1.5e7, 2.1e7]
    ).flatmap(lambda scale: st.floats(0, scale)),
    bearing=st.floats(0, 2 * math.pi),
    reach=st.floats(0, 1.5),
)
@settings(max_examples=2000)
def test_in_circle_is_the_great_circle_distance_within_the_radius(
    zone_lat: float,
    zone_lon: float,
    radius: float,
    bearing: float,
    reach: float,
) -> None:
    """The prefilter only saves work: it never turns away a point the
    distance keeps. Points are drawn around the edge in every direction --
    the poleward bulge of a large or high-latitude circle included, where a
    box ``radius / cos(lat)`` wide falls short."""
    zone = Circle(zone_lat, zone_lon, radius)
    lat, lon = _destination(zone_lat, zone_lon, bearing, radius * reach)
    expected = great_circle_m(zone_lat, zone_lon, lat, lon) <= radius
    assert in_circle(zone, lat, lon) is expected


def _past_a_pole(latitude: float, longitude: float, form: int) -> tuple[float, float]:
    """Write a point as given, or as one past a pole (over it, round again)."""
    over = longitude + 180.0
    return [
        (latitude, longitude),
        (180.0 - latitude, over),
        (-180.0 - latitude, over),
        (latitude + 360.0, longitude),
        (latitude - 720.0, longitude + 360.0),
    ][form]


@given(
    zone_lat=st.floats(-90, 90),
    zone_lon=st.floats(-180, 180),
    radius=st.sampled_from([1.0, 500.0, 50_000.0, 3_000_000.0]).flatmap(
        lambda scale: st.floats(0, scale)
    )
    | st.just(math.inf),
    bearing=st.floats(0, 2 * math.pi),
    reach=st.floats(0, 1.5),
    zone_form=st.integers(0, 4),
    point_form=st.integers(0, 4),
)
@example(
    zone_lat=89.9999,
    zone_lon=180.0,
    radius=0.0,
    bearing=0.0,
    reach=0.0,
    zone_form=1,
    point_form=0,
)
@settings(max_examples=1000)
def test_in_circle_and_great_circle_m_agree_past_a_pole(  # noqa: PLR0917
    zone_lat: float,
    zone_lon: float,
    radius: float,
    bearing: float,
    reach: float,
    zone_form: int,
    point_form: int,
) -> None:
    """A centre or a point past a pole is no place: great_circle_m gives
    it no distance and in_circle holds nothing there, however large the
    circle (once, a centre just past 90 was measured by one and refused by
    the other). Any other point is held exactly when its distance is
    within the radius, and the grid and the boxes find it."""
    lat, lon = _destination(zone_lat, zone_lon, bearing, min(radius, 2e7) * reach)
    centre = _past_a_pole(zone_lat, zone_lon, zone_form)
    point = _past_a_pole(lat, lon, point_form)
    zone = Circle(*centre, radius)
    held = in_circle(zone, *point)
    distance = great_circle_m(*centre, *point)
    assert held is (distance <= radius)
    if _place(*centre) is None or _place(*point) is None:
        assert math.isnan(distance)
        assert not held
        if _place(*centre) is None:
            assert zone.bounding_boxes() == []
            assert PointGrid([point]).candidates(zone) == []
        return
    if held:
        candidates = PointGrid([point]).candidates(zone)
        assert candidates is None or candidates == [0]
        place = _place(*point)
        assert place is not None
        assert any(
            box.minimum_latitude <= place[0] <= box.maximum_latitude
            and box.minimum_longitude <= place[1] <= box.maximum_longitude
            for box in zone.bounding_boxes()
            if box.minimum_latitude is not None
            and box.maximum_latitude is not None
            and box.minimum_longitude is not None
            and box.maximum_longitude is not None
        )


@pytest.mark.parametrize("pole", [90.0, -90.0])
@pytest.mark.parametrize(
    ("lon1", "lon2"), [(0.0, 100.0), (-180.0, 77.0), (12.5, 1e300), (180.0, -0.0)]
)
def test_a_pole_is_one_place_at_every_longitude(
    pole: float, lon1: float, lon2: float
) -> None:
    """The same pole at two longitudes is no distance apart, and a
    zero-radius circle there holds it; from a pole, a point's distance
    doesn't depend on either longitude."""
    assert great_circle_m(pole, lon1, pole, lon2) == 0.0
    assert in_circle(Circle(pole, lon1, 0.0), pole, lon2)
    assert PointGrid([(pole, lon2)]).candidates(Circle(pole, lon1, 0.0)) in (
        None,
        [0],
    )
    assert great_circle_m(pole, lon1, 45.0, 30.0) == great_circle_m(
        pole, lon2, 45.0, 30.0
    )
    assert great_circle_m(45.0, 30.0, pole, lon1) == great_circle_m(
        pole, lon2, 45.0, 30.0
    )
    assert great_circle_m(pole, lon1, -pole, lon2) == great_circle_m(
        pole, 0.0, -pole, 0.0
    )


_PAST_A_POLE = [
    math.nextafter(90.0, 91.0),
    math.nextafter(-90.0, -91.0),
    90.000001,
    -100.0,
    180.0,
    450.0,
    9e306,
    1e308,
    -1.7e308,
    math.inf,
    -math.inf,
    math.nan,
]


@pytest.mark.parametrize("latitude", _PAST_A_POLE)
def test_a_latitude_past_a_pole_is_no_place(latitude: float) -> None:
    """Past a pole (or not finite), a latitude is no place, however large:
    no distance, in no zone, the centre of none, in no cell of the grid
    (no overflow) and searched from by nothing."""
    assert _place(latitude, 7.0) is None
    assert math.isnan(great_circle_m(latitude, 7.0, 0.0, 0.0))
    assert math.isnan(great_circle_m(0.0, 0.0, latitude, 7.0))
    assert not in_circle(Circle(0.0, 0.0, math.inf), latitude, 7.0)
    assert not in_circle(Circle(latitude, 7.0, math.inf), 0.0, 0.0)
    assert not in_circle(Circle(latitude, 7.0, math.inf), latitude, 7.0)
    zone = Circle(latitude, 7.0, 1e7)
    assert zone.bounding_boxes() == []
    whole = BoundingBox(
        minimum_latitude=-90.0,
        maximum_latitude=90.0,
        minimum_longitude=-180.0,
        maximum_longitude=180.0,
    )
    assert distance_to_box_m(zone, whole) is None
    assert not polygon_overlaps_circle(_box(-1.0, -1.0, 1.0, 1.0), zone)
    grid = PointGrid([(latitude, 7.0), (0.0, 0.0)])
    assert grid.candidates(zone) == []
    assert grid.candidates(Circle(89.0, 7.0, 10.0)) in ([], None)
    flat = [p for batch, _bound in grid.widening(0.0, 0.0) for p in batch]
    assert flat == [1]
    assert list(grid.widening(latitude, 7.0)) == []


@pytest.mark.parametrize(
    ("given", "place"),
    [
        ((90.0, 200.0), (90.0, -160.0)),
        ((-90.0, -180.0), (-90.0, -180.0)),
        ((10.0, 540.0), (10.0, -180.0)),
        ((-45.0, 30.0), (-45.0, 30.0)),
        ((100.0, 10.0), None),
        ((-90.5, 0.0), None),
        ((0.0, math.inf), None),
        ((0.0, math.nan), None),
    ],
)
def test_a_point_s_place(
    given: tuple[float, float], place: tuple[float, float] | None
) -> None:
    assert _place(*given) == place


@pytest.mark.parametrize(
    ("zone", "point"),
    [
        # 3000 km around 60N reaches 65 degrees of longitude either side,
        # at 76N; a box r / cos(60N) wide stops at 54.5.
        (Circle(60.0, 0.0, 3_000_000.0), (76.0, 63.0)),
        # A circle holding the north pole holds every longitude near it.
        (Circle(85.0, 0.0, 1_000_000.0), (89.5, 179.0)),
        (Circle(-85.0, 10.0, 1_000_000.0), (-89.5, -170.0)),
    ],
)
def test_in_circle_keeps_points_past_the_centre_parallel_box(
    zone: Circle, point: tuple[float, float]
) -> None:
    assert great_circle_m(zone.latitude, zone.longitude, *point) <= zone.radius_m
    assert in_circle(zone, *point)


def _exactly_inside_or_on(ring: list[tuple[Fraction, Fraction]]) -> bool:
    """Whether the origin is inside a closed ring or on it, in rationals."""
    inside = False
    for (x1, y1), (x2, y2) in itertools.pairwise(ring):
        if (
            x1 * y2 == x2 * y1
            and min(x1, x2) <= 0 <= max(x1, x2)
            and min(y1, y2) <= 0 <= max(y1, y2)
        ):
            return True
        if (y1 > 0) != (y2 > 0) and (x1 * y2 - x2 * y1) / (y2 - y1) > 0:
            inside = not inside
    return inside


_OFFSET = st.floats(-2, 2).filter(lambda value: value == 0 or abs(value) > 1e-3)


@given(
    latitude=st.floats(-60, 60),
    longitude=st.floats(-170, 170),
    offsets=st.lists(st.tuples(_OFFSET, _OFFSET), min_size=2, max_size=4),
    vertex=st.integers(0, 4),
    steps=st.integers(-3, 3),
    east=st.booleans(),
)
@example(  # a step east of the eastmost vertex: the crossing rounded inside
    latitude=56.0,
    longitude=-1.0,
    offsets=[(0.0, 0.0), (1.01171875, 0.0), (0.83984375, 0.9375)],
    vertex=3,
    steps=1,
    east=True,
)
@example(  # a step off a vertex at 0: other vertices' offsets lose it
    latitude=0.0,
    longitude=0.0,
    offsets=[(1.0, 1.0), (-1.0, -1.0)],
    vertex=0,
    steps=1,
    east=False,
)
@example(  # by a pole a degree of longitude is under a metre: the step
    # east of the vertex underflows to 0.0 m, on the edge running west
    latitude=89.9999,
    longitude=0.0,
    offsets=[(0.0, -1.0), (-1.0, 0.0)],
    vertex=0,
    steps=1,
    east=True,
)
@settings(max_examples=500)
def test_a_zero_radius_zone_overlaps_exactly_when_inside_or_on_the_polygon(  # noqa: PLR0917
    latitude: float,
    longitude: float,
    offsets: list[tuple[float, float]],
    vertex: int,
    steps: int,
    east: bool,
) -> None:
    """A zone a few float steps from a vertex: overlapping iff its centre is
    inside the polygon or on its boundary in the exact plane. The crossing
    test's rounding put a point one step outside a vertex in, and the
    centre's offset from the other vertices could round away."""
    points = [(latitude, longitude)] + [
        (latitude + north, longitude + across) for north, across in offsets
    ]
    ring = (*points, points[0])
    centre_lat, centre_lon = points[vertex % len(points)]
    for _ in range(abs(steps)):
        toward = math.copysign(math.inf, steps)
        if east:
            centre_lon = math.nextafter(centre_lon, toward)
        else:
            centre_lat = math.nextafter(centre_lat, toward)
    zone = Circle(centre_lat, centre_lon, 0.0)
    # Inside and on are unchanged by the plane's positive scales: degrees.
    exact = [
        (Fraction(lon) - Fraction(centre_lon), Fraction(lat) - Fraction(centre_lat))
        for lat, lon in ring
    ]
    polygon = FlexPolygon(exterior=ring, holes=())
    assert polygon_overlaps_circle(polygon, zone) is _exactly_inside_or_on(exact)


def test_distance_helpers_are_exported_from_the_package() -> None:
    from aiomobilitydatabase import feeds  # noqa: PLC0415

    assert feeds.great_circle_m is geo.great_circle_m
    assert feeds.in_circle is geo.in_circle
    assert {"great_circle_m", "in_circle"} <= set(feeds.__all__)


def _equivalent_longitude(longitude: float) -> float:
    """The longitude in [-180, 180) naming the same meridian, exactly."""
    turn = Fraction(longitude) % 360
    return float(turn if turn < 180 else turn - 360)


# Far past 180, where a float's spacing (2**-7 degrees at 3.6e13, 2 degrees
# at 1.1e16) dwarfs a metre.
_FAR_LONGITUDES = [3.6e13, 3.6e13 + 45.5, 1.1e16, -1.1e16, 1.1e16 + 6]
_OFFSETS = [0.3, 0.7, 1.1, -0.3, -0.7, -1.1]  # degrees east of the centre


@pytest.mark.parametrize("longitude", _FAR_LONGITUDES)
@pytest.mark.parametrize("offset", _OFFSETS)
def test_a_polygon_meets_a_far_centre_as_its_in_range_equivalent(
    longitude: float, offset: float
) -> None:
    centre = _equivalent_longitude(longitude)
    west, east = sorted((centre + offset, centre + offset + math.copysign(0.2, offset)))
    polygon = FlexPolygon(
        exterior=(
            (9.99, west),
            (9.99, east),
            (10.01, east),
            (10.01, west),
            (9.99, west),
        ),
        holes=(),
    )
    reach = abs(offset) * 111_000 * math.cos(math.radians(10.0))
    for radius in (0.0, reach * 0.98, reach * 1.02, reach + 30_000):
        far, near = Circle(10.0, longitude, radius), Circle(10.0, centre, radius)
        assert polygon_overlaps_circle(polygon, far) == polygon_overlaps_circle(
            polygon, near
        )


@pytest.mark.parametrize("longitude", _FAR_LONGITUDES)
@pytest.mark.parametrize("offset", _OFFSETS)
def test_a_feed_box_is_as_far_from_a_far_centre_as_from_its_equivalent(
    longitude: float, offset: float
) -> None:
    centre = _equivalent_longitude(longitude)
    west, east = sorted((centre + offset, centre + offset + math.copysign(0.2, offset)))
    box = BoundingBox(
        minimum_latitude=9.99,
        maximum_latitude=10.01,
        minimum_longitude=west,
        maximum_longitude=east,
    )
    assert distance_to_box_m(Circle(10.0, longitude, 0.0), box) == distance_to_box_m(
        Circle(10.0, centre, 0.0), box
    )


@pytest.mark.parametrize(
    "longitude",
    [180.0, -180.0, math.nextafter(180.0, 0), -179.99, 0.0, -0.0, 179.5],
)
def test_an_in_range_longitude_is_untouched(longitude: float) -> None:
    """[-180, 180] is the identity range, both ends included."""
    wrapped = _wrapped_longitude(longitude)
    assert wrapped == longitude
    assert math.copysign(1, wrapped) == math.copysign(1, longitude)


@pytest.mark.parametrize(
    ("longitude", "expected"),
    [
        (540.0, -180.0),
        (-540.0, -180.0),
        (360.5, 0.5),
        (-180.5, 179.5),
        (180.5, -179.5),
        (math.nextafter(180.0, math.inf), -180.0 + (math.nextafter(180.0, 1e3) - 180)),
    ],
)
def test_a_longitude_outside_wraps_onto_minus_180_up_to_180(
    longitude: float, expected: float
) -> None:
    assert _wrapped_longitude(longitude) == expected


def _measured_as_given(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """great_circle_m's formula on the longitudes as given, no wrap."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dlambda = math.radians(lon2 - lon1)
    numerator = math.hypot(
        math.cos(phi2) * math.sin(dlambda),
        math.cos(phi1) * math.sin(phi2)
        - math.sin(phi1) * math.cos(phi2) * math.cos(dlambda),
    )
    denominator = math.sin(phi1) * math.sin(phi2) + math.cos(phi1) * math.cos(
        phi2
    ) * math.cos(dlambda)
    return _EARTH_RADIUS_M * math.atan2(numerator, denominator)


@pytest.mark.parametrize(
    ("lat1", "lon1", "lat2", "lon2"),
    [(10.0, 179.9, 20.0, 180.0), (-35.0, 180.0, -36.0, 179.3), (0.0, 0.0, 1.0, 180.0)],
)
def test_a_longitude_at_180_is_measured_as_given(
    lat1: float, lon1: float, lat2: float, lon2: float
) -> None:
    """180 is in range: it isn't moved to -180 before the difference."""
    assert great_circle_m(lat1, lon1, lat2, lon2) == _measured_as_given(
        lat1, lon1, lat2, lon2
    )


@pytest.mark.parametrize("latitude", [0.0, 10.0, -45.5, 89.0])
def test_180_and_minus_180_are_one_meridian(latitude: float) -> None:
    """A zero-radius circle at 180 holds a point at -180, and the other way
    round; the grid, the boxes and a feed box's distance agree."""
    assert great_circle_m(latitude, 180.0, latitude, -180.0) == 0.0
    assert great_circle_m(latitude, -180.0, latitude, 180.0) == 0.0
    for centre, point in ((180.0, -180.0), (-180.0, 180.0)):
        zone = Circle(latitude, centre, 0.0)
        assert in_circle(zone, latitude, point)
        grid = PointGrid([(latitude, point), (latitude, 0.0)])
        candidates = grid.candidates(zone)
        assert candidates is None or 0 in candidates
        boxes = zone.bounding_boxes()
        assert any(
            box.minimum_longitude is not None
            and box.maximum_longitude is not None
            and box.minimum_longitude <= point <= box.maximum_longitude
            for box in boxes
        )
        west = BoundingBox(
            minimum_latitude=latitude - 1,
            maximum_latitude=latitude + 1,
            minimum_longitude=-180.0,
            maximum_longitude=-179.0,
        )
        east = BoundingBox(
            minimum_latitude=latitude - 1,
            maximum_latitude=latitude + 1,
            minimum_longitude=179.0,
            maximum_longitude=180.0,
        )
        assert distance_to_box_m(zone, west) == 0.0
        assert distance_to_box_m(zone, east) == 0.0


@given(
    lat1=st.floats(-90, 90),
    lat2=st.floats(-90, 90),
    longitude=st.floats(-540, 540),
)
@example(lat1=-0.8216843234506257, lat2=-9.091608338027143, longitude=-88.1751507338082)
@example(lat1=8.783777049867538, lat2=36.547337171813666, longitude=-117.71733543154167)
@settings(max_examples=500)
def test_180_and_minus_180_measure_alike_from_any_point(
    lat1: float, lat2: float, longitude: float
) -> None:
    """One meridian, one distance, to the last bit: the difference past
    180 is turned exactly, not rounded twice (once by the subtraction,
    again by the turn)."""
    for lat_a, lon_a, lat_b, lon_b in (
        (lat1, 180.0, lat2, longitude),
        (lat2, longitude, lat1, 180.0),
    ):
        flipped = (
            (lat_a, -180.0, lat_b, lon_b)
            if lon_a == 180.0
            else (lat_a, lon_a, lat_b, -180.0)
        )
        assert great_circle_m(lat_a, lon_a, lat_b, lon_b) == great_circle_m(*flipped)
