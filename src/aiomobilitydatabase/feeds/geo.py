"""Zone geometry: circles (from :mod:`.._geo`), point grids, polygons."""

from __future__ import annotations

import bisect
import functools
import itertools
import math
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Sequence
from fractions import Fraction
from typing import NamedTuple

# Defined beside the catalog client (see .._geo), and public here.
from .._geo import (
    _BBOX_PAD_M,
    _BBOX_SAFETY,
    _EARTH_RADIUS_M,
    _FULL_TURN_DEG,
    _HALF_TURN_DEG,
    _M_PER_DEG_LAT,
    _QUARTER_TURN_DEG,
    Circle,
    _centre,
    _longitude_half_width,
    _place,
    _wrapped_longitude,
    great_circle_m,
    in_circle,
)
from .models import FlexPolygon

__all__ = [
    "Circle",
    "PointGrid",
    "great_circle_m",
    "in_circle",
    "polygon_is_valid",
    "polygon_overlaps_circle",
]

# PointGrid's cells: 0.05 degrees (about 5.5 km of latitude) on a side.
_GRID_CELL_DEG = 0.05
_GRID_ROWS = 3600  # 180 degrees of latitude
_GRID_COLUMNS = 7200  # 360 degrees of longitude, wrapping
# PointGrid.widening's slack on its bound: a nanodegree on each gap to a cell
# edge (a coordinate's division into its cell rounds by ~1e-13 degrees), and
# a centimetre on the distance (great_circle_m and the bound's trigonometry
# round by ~1e-7 m at the antipode).
_CELL_SLACK_DEG = 1e-9
_DISTANCE_SLACK_M = 0.01


def _grid_row(latitude: float) -> int:
    """Return the cell row of a latitude, clamped to the grid (poles included)."""
    row = math.floor((latitude + 90.0) / _GRID_CELL_DEG)
    return min(max(row, 0), _GRID_ROWS - 1)


def _grid_column(longitude: float) -> int:
    """Return the cell column of a longitude, any longitude wrapped onto the grid.

    Wrapped exactly first (see :func:`_wrapped_longitude`): far past 180,
    adding the half turn would round away the meridian it names.
    """
    wrapped = _wrapped_longitude(longitude)
    return math.floor((wrapped + _HALF_TURN_DEG) / _GRID_CELL_DEG) % _GRID_COLUMNS


class PointGrid:
    """Points bucketed into 0.05-degree cells: a circle's candidates, fast.

    Built once (off the event loop) from points given in order; a circle's
    candidates are the positions of the points in the cells covering the
    padded bounding box :func:`in_circle` prefilters with, so every point
    the circle holds is among them. A point with no place (see
    :func:`_place`: a coordinate that isn't finite, a latitude past a
    pole) is in no cell: it is in no circle either. Any other point is in
    the cell of its place, as :func:`in_circle` reads it: far past 180,
    its meridian.
    :meth:`widening` reads the same cells outward from a centre, for the
    points nearest it.
    """

    def __init__(self, points: Iterable[tuple[float, float]]) -> None:
        """Bucket ``points``; their positions are their indexes in the iterable."""
        cells: defaultdict[tuple[int, int], list[int]] = defaultdict(list)
        for position, (latitude, longitude) in enumerate(points):
            place = _place(latitude, longitude)
            if place is not None:
                cells[_grid_row(place[0]), _grid_column(place[1])].append(position)
        self._cells = {cell: tuple(found) for cell, found in cells.items()}
        by_row: defaultdict[int, list[tuple[int, tuple[int, ...]]]] = defaultdict(list)
        for (row, column), found in sorted(self._cells.items()):
            by_row[row].append((column, found))
        # Each occupied row's columns, ascending, and their points: a run of
        # columns is two bisections away, however many cells it spans.
        self._rows = {
            row: ([column for column, _ in entries], [kept for _, kept in entries])
            for row, entries in by_row.items()
        }

    def candidates(self, zone: Circle) -> list[int] | None:
        """Return the positions of the points ``zone`` may hold, ascending.

        ``[]`` for a zone whose values describe no circle (a centre that is
        no place, a radius NaN or negative): it holds nothing, so there
        is nothing to scan. None (scan every point) when the zone holds a
        pole (its box spans every longitude), its radius is infinite, or it
        covers more cells than hold a point -- reading every point is then
        no slower. The centre is read at its place first, as each point is
        (see :func:`_place`): far past 180 a float can't resolve the box's
        metre of padding, and the box would shrink to the centre's column.
        The padded box encloses the circle by a metre or more; it is still
        widened by a cell on each side, so the rounding of the division
        that turns a longitude or latitude into its cell never
        decides, at a cell's edge, whether a point is a candidate --
        however small the padding is against that edge.
        """
        centre = _centre(zone)
        if centre is None:
            return []
        padded_m = zone.radius_m * _BBOX_SAFETY + _BBOX_PAD_M
        if not math.isfinite(padded_m):
            return None
        latitude, longitude = centre
        dlon_deg = _longitude_half_width(latitude, padded_m)
        if dlon_deg is None:
            return None
        dlat_deg = padded_m / _M_PER_DEG_LAT
        rows = range(
            _grid_row(latitude - dlat_deg) - 1,
            _grid_row(latitude + dlat_deg) + 2,
        )
        first = math.floor((longitude - dlon_deg + _HALF_TURN_DEG) / _GRID_CELL_DEG)
        last = math.floor((longitude + dlon_deg + _HALF_TURN_DEG) / _GRID_CELL_DEG)
        columns = {column % _GRID_COLUMNS for column in range(first - 1, last + 2)}
        if len(rows) * len(columns) > len(self._cells):
            return None
        found = [
            position
            for row in rows
            for column in columns
            for position in self._cells.get((row, column), ())
        ]
        found.sort()
        return found

    def widening(
        self, latitude: float, longitude: float
    ) -> Iterator[tuple[list[int], float]]:
        """Yield the points outward from a centre, a batch at a time, with a bound.

        Each batch is the positions of the points first reached (in no
        particular order), and a distance in meters that every point not
        yet yielded is farther from the centre than, as
        :func:`great_circle_m` measures it: so a caller holding enough
        points nearer than the bound may stop. The last batch's bound is
        ``math.inf``, once every point has been yielded. A point with no
        place (see :func:`_place`) is never yielded: it has no distance.

        The batches grow outward over the cells: rows ``2**k`` cells either
        side of the centre's, and the columns covering a circle of that
        many cells of latitude (every column once the circle would hold a
        pole), so the cost follows the area searched, not the number of
        points. The bound is a lower bound on the great-circle distance to
        any cell not yet visited, read from the visited rectangle itself:

        - A point in a row not visited is beyond the visited rows' edge
          parallel; no point is nearer than its latitude difference
          (``cos d <= cos(lat1 - lat2)``).
        - A point in a column not visited differs in longitude by ``g`` at
          least (the gap from the centre to the visited columns' nearer
          edge, read modulo 360, so across the antimeridian too). A path to
          it crosses the meridian ``g`` away or passes a pole, so it is no
          nearer than that meridian: ``asin(cos lat0 sin g)`` for ``g`` up to
          90 degrees, else the pole, ``90 - |lat0|`` away; computed as
          ``atan2(cos lat0 sin g, hypot(sin lat0, cos lat0 cos g))``, which
          stays accurate where ``asin`` nears 1.

        The bound is the least of these (an edge of the grid, or every
        column, bounds nothing), less a slack for rounding: a nanodegree on
        each gap, for a coordinate's division into its cell, and a
        centimetre on the distance, for the trigonometry on both sides --
        each orders of magnitude more than they round by. So every point
        not yet yielded measures strictly more than the bound, and a caller
        may stop on a distance equal to it: no point left could tie.

        A centre with no place (a coordinate that isn't finite, a latitude
        past a pole) yields nothing: no point is near it. Otherwise its
        longitude is brought exactly into range first (see :func:`_place`).
        """
        centre = _place(latitude, longitude)
        if centre is None:
            return iter(())
        return self._widening(*centre)

    def _widening(
        self, latitude: float, longitude: float
    ) -> Iterator[tuple[list[int], float]]:
        """:meth:`widening` for a valid centre, its longitude in range."""
        centre_row, centre_column = _grid_row(latitude), _grid_column(longitude)
        batch: list[int] = []
        # The visited rectangle: rows south..north (none yet), and columns
        # ``half`` either side of the centre's (-1: none; None: every one).
        visited_south, visited_north = centre_row + 1, centre_row
        visited_half: int | None = -1
        reach = 1
        while True:
            south = max(0, centre_row - reach)
            north = min(_GRID_ROWS - 1, centre_row + reach)
            # Never narrower than visited: the half-width grows with reach,
            # and a circle holding a pole holds it at any larger reach.
            half = _column_reach(latitude, reach)
            for row in range(south, north + 1):
                entry = self._rows.get(row)
                if entry is None:
                    continue
                seen = visited_half if visited_south <= row <= visited_north else -1
                for start, length in _new_columns(centre_column, seen, half):
                    _gather(entry, start, length, batch)
            visited_south, visited_north, visited_half = south, north, half
            bound = _beyond_m(latitude, longitude, south, north, half)
            yield batch, bound
            if bound == math.inf:
                return
            batch = []
            reach *= 2


def _column_reach(latitude: float, reach: int) -> int | None:
    """Return the columns either side of the centre's covering a circle.

    The circle about the centre whose radius is ``reach`` cells of
    latitude: the columns its longitude half-width spans (see
    :func:`_longitude_half_width`). Enough, with no column to spare: the
    centre is in its own column, so the gap to the columns beyond is at
    least ``half`` columns, the half-width at least, and the meridian that
    far is at least the radius away -- no nearer than the rows beyond.
    None for every column: the circle holds a pole, or the columns would
    wrap the globe.
    """
    half_width = _longitude_half_width(
        latitude, reach * _GRID_CELL_DEG * _M_PER_DEG_LAT
    )
    if half_width is None:
        return None
    half = math.ceil(half_width / _GRID_CELL_DEG)
    return None if 2 * half + 1 >= _GRID_COLUMNS else half


def _beyond_m(
    latitude: float, longitude: float, south: int, north: int, half: int | None
) -> float:
    """Return a distance every point outside a block of cells is farther than.

    The block: rows ``south`` to ``north``, and the columns ``half`` either
    side of the centre's (None: every column); the centre is in it, its
    longitude in range. The derivation is :meth:`PointGrid.widening`'s: the
    least of the latitude gaps to the rows outside, and the distance to the
    meridian the column gap away (or to the pole), less the slack;
    ``math.inf`` when nothing is outside.
    """
    arcs = [math.inf]
    if south > 0:
        edge = south * _GRID_CELL_DEG - _QUARTER_TURN_DEG
        arcs.append(math.radians(latitude - edge - _CELL_SLACK_DEG))
    if north < _GRID_ROWS - 1:
        edge = (north + 1) * _GRID_CELL_DEG - _QUARTER_TURN_DEG
        arcs.append(math.radians(edge - latitude - _CELL_SLACK_DEG))
    if half is not None:
        across = longitude + _HALF_TURN_DEG
        # The centre's place across its column, about [0, 0.05) degrees
        # (its column unwrapped: 180 is past the last column's start).
        offset = across - math.floor(across / _GRID_CELL_DEG) * _GRID_CELL_DEG
        gap = min(offset + half * _GRID_CELL_DEG, (half + 1) * _GRID_CELL_DEG - offset)
        g = math.radians(min(gap - _CELL_SLACK_DEG, _QUARTER_TURN_DEG))
        phi = math.radians(latitude)
        sin_phi, cos_phi = abs(math.sin(phi)), math.cos(phi)
        arcs.append(
            math.atan2(
                cos_phi * math.sin(g), math.hypot(sin_phi, cos_phi * math.cos(g))
            )
        )
    arc = min(arcs)
    return math.inf if arc == math.inf else arc * _EARTH_RADIUS_M - _DISTANCE_SLACK_M


def _new_columns(
    centre: int, seen: int | None, half: int | None
) -> list[tuple[int, int]]:
    """Return the runs of columns, ``(start, length)``, ``half`` reaches anew.

    Columns ``half`` either side of ``centre`` that are not ``seen`` either
    side of it (-1: none seen; None: every column, as for ``half``). A
    start may fall off the grid's ends: :func:`_gather` reads it modulo
    the columns. ``half`` is never narrower than ``seen``.
    """
    if seen is None:
        return []
    if half is None:
        if seen < 0:
            return [(0, _GRID_COLUMNS)]
        return [(centre + seen + 1, _GRID_COLUMNS - 2 * seen - 1)]
    if seen < 0:
        return [(centre - half, 2 * half + 1)]
    grown = half - seen
    return [(centre - half, grown), (centre + seen + 1, grown)]


def _gather(
    row: tuple[list[int], list[tuple[int, ...]]],
    start: int,
    length: int,
    found: list[int],
) -> None:
    """Add the points of a row's columns ``start`` on, ``length`` of them.

    The run wraps past the last column to the first (``length`` is at most
    every column): at most two ranges of the row's sorted columns.
    """
    columns, members = row
    start %= _GRID_COLUMNS
    end = start + length
    for low, high in ((start, min(end, _GRID_COLUMNS)), (0, end - _GRID_COLUMNS)):
        for index in range(
            bisect.bisect_left(columns, low), bisect.bisect_left(columns, high)
        ):
            found.extend(members[index])


# -- Circle and polygon overlap ------------------------------------------------

type _Plane = tuple[float, float]


def _segment_distance(a: _Plane, b: _Plane) -> float:
    """Return the distance from the origin to the segment ab (planar).

    Past either end it is that end's distance, each end judged from its
    own vertex (``a . d > 0`` past a, ``b . d < 0`` past b), so a far
    vertex's magnitude never swamps a near one's. Alongside the segment it
    is the cross product ``p x d`` over the length, ``p`` the nearer vertex
    (the product is the same from either): exactly zero for an origin on an
    edge along an axis, where stepping to the foot of the perpendicular
    would leave a rounding residue that a zero radius misses, and as
    precise as the nearer vertex and ``d`` allow. A dot product of exactly
    zero (or one underflowing to zero) falls through to the cross product,
    which is then exact at a vertex too.
    """
    dx, dy = b[0] - a[0], b[1] - a[1]
    if dx == 0 and dy == 0:
        return math.hypot(*a)
    if a[0] * dx + a[1] * dy > 0:
        return math.hypot(*a)
    if b[0] * dx + b[1] * dy < 0:
        return math.hypot(*b)
    p = a if a[0] * a[0] + a[1] * a[1] <= b[0] * b[0] + b[1] * b[1] else b
    return abs(p[0] * dy - p[1] * dx) / math.hypot(dx, dy)


def _edges(ring: Sequence[_Vertex]) -> Iterator[tuple[_Vertex, _Vertex]]:
    """Yield a closed ring's edges, each with its ends in a fixed order.

    The tests below round differently with an edge's direction (the
    crossing point ``x1 + (x2 - x1) * ...`` and the nearer-end tie), which
    matters only for a centre within rounding of the boundary -- but there
    a ring's start vertex or winding would change the answer. With each
    edge judged the same way round, the answer depends on the polygon's
    edges alone, not on how its ring is written.
    """
    for a, b in itertools.pairwise(ring):
        yield (a, b) if a <= b else (b, a)


# A float's rounding unit: every operation below errs by at most this much
# of its result, so of the sum of its operands' magnitudes.
_UNIT = 2.0**-53
_TINY = 2.0**-960  # below this a product may have lost bits to underflow


class _Vertex(NamedTuple):
    """A polygon position in the circle's plane.

    ``(x, y)`` are metres east and north of the centre, as floats, each
    within ``(ex, ey)`` of its exact value, which :meth:`offsets` gives up
    to the plane's (positive) scales.
    """

    x: float
    y: float
    ex: float
    ey: float
    sources: tuple[float, float, float, float, float]  # lon, shift, clon, lat, clat

    def offsets(self) -> tuple[Fraction, Fraction]:
        """Return the exact degrees east and north of the centre."""
        lon, shift, clon, lat, clat = self.sources
        return (
            Fraction(lon) + Fraction(shift) - Fraction(clon),
            Fraction(lat) - Fraction(clat),
        )


def _sign(value: Fraction | float) -> int:
    """Return -1, 0 or 1 by the sign of ``value``."""
    return (value > 0) - (value < 0)


def _cross_sign(a: _Vertex, b: _Vertex) -> int:
    """Return the sign of ``a x b`` (``ax * by - bx * ay``) in the exact plane.

    From the floats when the result is further from zero than everything
    they and the products can be off by; else from the exact offsets (the
    plane's scales are positive, so they keep every sign). A point a
    rounding error from a line is on the side it is, not the one the
    rounding says.
    """
    left, right = a.x * b.y, b.x * a.y
    estimate = left - right
    bound = (
        abs(a.x) * b.ey
        + abs(b.y) * a.ex
        + a.ex * b.ey
        + abs(b.x) * a.ey
        + abs(a.y) * b.ex
        + b.ex * a.ey
        + 4 * _UNIT * (abs(left) + abs(right))
    )
    if abs(estimate) > 2 * bound and bound > _TINY:
        return _sign(estimate)
    (ax, ay), (bx, by) = a.offsets(), b.offsets()
    return _sign(ax * by - bx * ay)


def _axis_sign(vertex: _Vertex, axis: int) -> int:
    """Return the exact sign of a vertex's x (axis 0) or y (axis 1)."""
    value, error = (vertex.x, vertex.ex) if axis == 0 else (vertex.y, vertex.ey)
    if abs(value) > 2 * error and error > _TINY:
        return _sign(value)
    return _sign(vertex.offsets()[axis])


def _reaches(
    a: _Vertex, b: _Vertex, scales: tuple[float, float], radius: float
) -> bool:
    """Return whether the segment ab comes within ``radius`` of the origin.

    In the exact plane (each vertex's exact offsets times the plane's
    scales, see :class:`_Vertex`), so a circle centred on an edge, however
    small, reaches it, and one a rounding error off it does not. From the
    floats when their distance is further from the radius than everything
    it can be off by: the vertices' own errors (the distance moves no more
    than its ends do) and :func:`_segment_distance`'s rounding, a few ulps
    of the vertices' magnitudes. Else from the exact offsets, in rationals.
    """
    distance = _segment_distance(a[:2], b[:2])
    bound = (
        a.ex
        + a.ey
        + b.ex
        + b.ey
        + 16 * _UNIT * (abs(a.x) + abs(a.y) + abs(b.x) + abs(b.y))
    )
    if abs(distance - radius) > 2 * bound and bound > _TINY:
        return distance <= radius
    sx, sy = Fraction(scales[0]), Fraction(scales[1])
    (ax, ay), (bx, by) = a.offsets(), b.offsets()
    ax, ay, bx, by = ax * sx, ay * sy, bx * sx, by * sy
    dx, dy = bx - ax, by - ay
    reach = Fraction(radius) ** 2
    if ax * dx + ay * dy >= 0:  # the foot is at a or before it (or no length)
        return ax * ax + ay * ay <= reach
    if bx * dx + by * dy <= 0:  # at b or past it
        return bx * bx + by * by <= reach
    cross = ax * dy - ay * dx
    return cross * cross <= reach * (dx * dx + dy * dy)


def _encloses_origin(ring: Sequence[_Vertex]) -> bool:
    """Return whether the origin is inside a closed planar ring (crossings).

    An edge straddling the x axis crosses it at ``(x1*y2 - x2*y1) / (y2 -
    y1)``: right of the origin when the two have one sign. Compared by
    exact sign (:func:`_cross_sign`) rather than by computing the
    crossing, whose rounding put a point a few ulps outside a vertex in.
    """
    inside = False
    for a, b in _edges(ring):
        above_a, above_b = _axis_sign(a, 1) > 0, _axis_sign(b, 1) > 0
        if above_a != above_b and _cross_sign(a, b) == (1 if above_b else -1):
            inside = not inside
    return inside


def polygon_overlaps_circle(polygon: FlexPolygon, zone: Circle) -> bool:
    """Return whether a GTFS-Flex polygon and a circular zone share any point.

    GeoJSON joins positions with "a straight Cartesian line" in longitude
    and latitude, so the test runs in that plane, scaled to metres around
    the circle's centre (a degree of latitude is ``_M_PER_DEG_LAT``, of
    longitude that times the cosine of the centre's latitude). They overlap
    when the centre lies inside the polygon (inside its exterior and no
    hole) or any of its edges, holes' included, comes within the radius --
    so a boundary touching the circle counts, decided exactly where
    rounding could (a circle centred on an edge reaches it at any radius).
    The scaling is exact at the
    centre and drifts with distance from it: well under 1% within a few
    kilometres outside polar latitudes.

    The polygon is moved whole by multiples of 360 degrees of longitude,
    so a zone just across the antimeridian is found without bending any
    edge: the copy whose middle is nearest the circle is tested, and for a
    zone over 180 degrees wide (such as one crossing the antimeridian
    unsplit, which RFC 7946 reads as spanning the long way) its neighbours
    a turn either way too.

    Meant for circles of up to a few hundred kilometres that do not reach a
    pole; beyond that the plane bends too far from the sphere. (Unlike
    :func:`in_circle`, which measures on the sphere at any radius.) The
    centre is read at its place first, as :func:`in_circle` reads it (see
    :func:`_place`): far past 180, its meridian, wrapped exactly. A zone
    whose values describe no circle (a centre that is no place, a radius
    NaN or negative) overlaps nothing, as it holds no point (see
    :func:`in_circle`); one of infinite radius holds the whole globe, and
    overlaps every polygon.
    """
    placed = _centre(zone)
    if placed is None:
        return False
    radius = zone.radius_m
    if radius == math.inf:
        return True  # no reach to measure an edge against
    # Far past 180, the shift and the plane's differences would round away
    # the meridian the centre names.
    centre_lat, centre = placed
    dlat = radius * _BBOX_SAFETY / _M_PER_DEG_LAT
    latitudes = [lat for lat, _lon in polygon.exterior]
    if max(latitudes) < centre_lat - dlat or min(latitudes) > centre_lat + dlat:
        return False  # wholly north or south of the circle
    scale = _M_PER_DEG_LAT * math.cos(math.radians(centre_lat))
    longitudes = [lon for _lat, lon in polygon.exterior]
    # Anchored on the zone's middle longitude, not any one vertex: within
    # half a turn wide, every other copy then lies a quarter turn or more
    # from the circle, out of its reach.
    middle = (max(longitudes) + min(longitudes)) / 2
    nearest = _FULL_TURN_DEG * round((centre - middle) / _FULL_TURN_DEG)

    def overlaps(shift: float) -> bool:
        def plane(ring: Sequence[tuple[float, float]]) -> list[_Vertex]:
            # Each step errs by at most _UNIT of its operands' magnitudes.
            east = (abs(shift) + abs(centre)) * scale
            return [
                _Vertex(
                    (lon + shift - centre) * scale,
                    (lat - centre_lat) * _M_PER_DEG_LAT,
                    4 * _UNIT * (abs(lon) * scale + east),
                    4 * _UNIT * (abs(lat) + abs(centre_lat)) * _M_PER_DEG_LAT,
                    (lon, shift, centre, lat, centre_lat),
                )
                for lat, lon in ring
            ]

        rings = [plane(polygon.exterior), *(plane(hole) for hole in polygon.holes)]
        # Exact near the boundary, at any radius: a distance rounded below
        # the radius is no reach, nor one rounded above it a miss.
        scales = (scale, _M_PER_DEG_LAT)
        if any(
            _reaches(a, b, scales, radius) for ring in rings for a, b in _edges(ring)
        ):
            return True
        return _encloses_origin(rings[0]) and not any(
            _encloses_origin(hole) for hole in rings[1:]
        )

    # A zone wider than half a turn may reach the circle from either
    # neighbouring copy too.
    turns = (
        (0.0,)
        if max(longitudes) - min(longitudes) <= _HALF_TURN_DEG
        else (0.0, -_FULL_TURN_DEG, _FULL_TURN_DEG)
    )
    return any(overlaps(nearest + turn) for turn in turns)


# -- Polygon validity ----------------------------------------------------------

type Point = tuple[float, float]
# Points scaled to exact integers (see _exact_rings): every decision below is
# integer arithmetic, so no rounding can move a point across a line.
type _IntPoint = tuple[int, int]
type _Edge = tuple[int, int, _IntPoint, _IntPoint]


def _exact_rings(rings: Sequence[Sequence[Point]]) -> list[list[_IntPoint]]:
    """Return the rings with every coordinate scaled to an even integer.

    Each float is a fraction with a power-of-two denominator, so scaling by
    twice their common denominator is exact and keeps every orientation,
    and makes every edge midpoint an integer too.
    """
    exact = [[(Fraction(x), Fraction(y)) for x, y in ring] for ring in rings]
    scale = 2 * math.lcm(
        *(value.denominator for ring in exact for point in ring for value in point)
    )
    return [[(int(x * scale), int(y * scale)) for x, y in ring] for ring in exact]


def _orientation(a: _IntPoint, b: _IntPoint, c: _IntPoint) -> int:
    """Return the sign of ``(b - a) x (c - a)``: 1, 0 or -1."""
    det = (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])
    return (det > 0) - (det < 0)


def _within_box(p: _IntPoint, a: _IntPoint, b: _IntPoint) -> bool:
    return min(a[0], b[0]) <= p[0] <= max(a[0], b[0]) and min(a[1], b[1]) <= p[
        1
    ] <= max(a[1], b[1])


def _touch(a: _IntPoint, b: _IntPoint, c: _IntPoint, d: _IntPoint) -> bool:
    """Return whether the closed segments ab and cd share any point."""
    o1, o2 = _orientation(a, b, c), _orientation(a, b, d)
    if o1 * o2 > 0:
        return False  # c and d strictly on one side of ab's line
    o3, o4 = _orientation(c, d, a), _orientation(c, d, b)
    if o3 * o4 > 0:
        return False
    if o1 * o2 < 0 and o3 * o4 < 0:
        return True
    return (
        (o1 == 0 and _within_box(c, a, b))
        or (o2 == 0 and _within_box(d, a, b))
        or (o3 == 0 and _within_box(a, c, d))
        or (o4 == 0 and _within_box(b, c, d))
    )


def _meet_only_at_a_shared_end(
    a: _IntPoint, b: _IntPoint, c: _IntPoint, d: _IntPoint
) -> bool:
    """Return whether ab and cd meet in exactly one point, an end of both."""
    if a == c:
        p, u, v = a, b, d
    elif a == d:
        p, u, v = a, b, c
    elif b == c:
        p, u, v = b, a, d
    elif b == d:
        p, u, v = b, a, c
    else:
        return False
    if u == v:
        return False  # the same segment
    # Sharing p, they meet again only lying along one line the same way from
    # p; along one line, the coordinate signs from p are equal or opposite.
    return _orientation(p, u, v) != 0 or (
        _sign(u[0] - p[0]),
        _sign(u[1] - p[1]),
    ) == (-_sign(v[0] - p[0]), -_sign(v[1] - p[1]))


class _SweepEdge(NamedTuple):
    """A ring's edge that isn't horizontal, its ends ordered by y."""

    low: _IntPoint
    high: _IntPoint
    weight: int  # what crossing it adds to the weighted winding number
    key: int  # its index in the sweep's own tables


def _left_of(e: _SweepEdge, f: _SweepEdge) -> bool:
    """Return whether ``e`` lies left of ``f`` along the sweep line.

    Both are active at a common height, and no two edges meet wrongly
    below it (:func:`_edges_meet_wrongly` stops at the first, and the
    hole sweep runs once there is none), so their order is the same at
    every height both span: read at the later of their lower ends, which
    lies in the other's span. The later lower end, if not shared, is not
    on the other edge either (they would touch), so its side decides;
    sharing it, the upper ends part (they would overlap otherwise).
    """
    if e.low[1] >= f.low[1]:
        side = _orientation(f.low, f.high, e.low) or _orientation(f.low, f.high, e.high)
        return side > 0
    return _orientation(e.low, e.high, f.low) < 0


def _sweep_order(e: _SweepEdge, f: _SweepEdge) -> int:
    """Order two edges starting at one height, as :func:`_left_of` does."""
    return -1 if _left_of(e, f) else 1


_BLOCK = 256


class _SweepLine:
    """The edges a horizontal line crosses, left to right.

    Held in blocks of at most ``2 * _BLOCK``, found by bisection over the
    blocks' last edges, then within one block: a search costs O(log n)
    comparisons, and an insertion or removal moves at most a block.
    """

    def __init__(self) -> None:
        self._blocks: list[list[_SweepEdge]] = []

    def _first(self, right: Callable[[_SweepEdge], bool]) -> tuple[int, int]:
        """Return where the first edge ``right`` holds for is (monotone)."""
        blocks = self._blocks
        low, high = 0, len(blocks)
        while low < high:
            middle = (low + high) // 2
            if right(blocks[middle][-1]):
                high = middle
            else:
                low = middle + 1
        if low == len(blocks):
            return low, 0
        block = blocks[low]
        first, last = 0, len(block) - 1
        while first < last:
            middle = (first + last) // 2
            if right(block[middle]):
                last = middle
            else:
                first = middle + 1
        return low, first

    def _previous(self, block: int, index: int) -> _SweepEdge | None:
        """Return the edge before a position, if any."""
        if index:
            return self._blocks[block][index - 1]
        return self._blocks[block - 1][-1] if block else None

    def around(self, point: _IntPoint) -> tuple[_SweepEdge | None, _SweepEdge | None]:
        """Return the edge just left of ``point`` and the first not left of it.

        Each edge on the line spans ``point``'s height, so the first edge
        ``point`` isn't right of is where it lies: on that edge, or left of it.
        """
        block, index = self._first(
            lambda other: _orientation(other.low, other.high, point) >= 0
        )
        blocks = self._blocks
        right = blocks[block][index] if block < len(blocks) else None
        return self._previous(block, index), right

    def insert(self, edge: _SweepEdge) -> _SweepEdge | None:
        """Insert ``edge`` in its place; return the edge left of it, if any."""
        blocks = self._blocks
        block, index = self._first(lambda other: _left_of(edge, other))
        left = self._previous(block, index)
        if block == len(blocks):  # rightmost: at the end of the last block
            if not blocks:
                blocks.append([])
            block = len(blocks) - 1
            index = len(blocks[block])
        blocks[block].insert(index, edge)
        if len(blocks[block]) > 2 * _BLOCK:
            whole = blocks[block]
            blocks[block : block + 1] = [whole[:_BLOCK], whole[_BLOCK:]]
        return left

    def remove(self, edge: _SweepEdge) -> None:
        """Remove ``edge``, which is on the line."""
        block, index = self._first(lambda other: not _left_of(other, edge))
        del self._blocks[block][index]
        if not self._blocks[block]:
            del self._blocks[block]


def _meet_allowed(rings: list[list[_IntPoint]], first: _Edge, second: _Edge) -> bool:
    """Return whether two edges meet, if at all, only as a polygon's may.

    Neighbours in a ring only at their shared vertex, and not folding back
    along each other; other edges of one ring not at all; edges of two
    rings only at a vertex both have. The same either way round.
    """
    r1, i1, a, b = first
    r2, i2, c, d = second
    if r1 != r2:
        return not _touch(a, b, c, d) or _meet_only_at_a_shared_end(a, b, c, d)
    count = len(rings[r1]) - 1
    if (i2 - i1) % count in (1, count - 1):
        return _meet_only_at_a_shared_end(a, b, c, d)
    return not _touch(a, b, c, d)


def _edges_meet_wrongly(rings: list[list[_IntPoint]]) -> bool:
    """Return whether any two of the rings' edges meet as no polygon's may.

    See :func:`_meet_allowed`. Every meeting allowed is at a vertex of both
    edges, with no overlap; and two edges of one ring that aren't
    neighbours share a vertex exactly when the ring passes a point twice,
    which is looked for first. The rest is one sweep upward (Shamos and
    Hoey's), judging with :func:`_meet_allowed` each two edges that come
    side by side on the line: O(n log n) for n edges, however they lie.

    The plane is sheared first, ``(x, y)`` to ``(x, k y + x)`` with ``k``
    past the width: exactly, in integers, keeping every side of every
    line, so every meeting. No edge is then horizontal, and points are met
    in order of ``(y, x)``, one height for each.

    Take the lowest point where two edges meet wrongly (the lowest of the
    points they share), and two such edges. Below it no edges meet
    wrongly, so the line's order holds up to it. If it is a vertex of
    both, they overlap upward from it, both starting there along one
    direction, or are one ring's, through the point twice. If edges start
    there and it is inside another edge, that edge is the first on the
    line not left of the point (:meth:`_SweepLine.around`), judged with
    the rightmost edge starting there. Otherwise two edges meeting wrongly
    there are on the line just below it -- each through the point, or
    ending there -- and side by side among those: an edge between them
    would reach the point too, no vertex lying between. They came side by
    side at a vertex below, and were judged there.
    """
    if any(len(set(ring)) < len(ring) - 1 for ring in rings):
        return True  # a ring through a point twice
    edges: list[_Edge] = [
        (r, i, ring[i], ring[i + 1])
        for r, ring in enumerate(rings)
        for i in range(len(ring) - 1)
    ]
    xs = [x for ring in rings for x, _y in ring]
    lean = max(xs) - min(xs) + 1
    starts: defaultdict[_IntPoint, list[_SweepEdge]] = defaultdict(list)
    ends: defaultdict[_IntPoint, list[_SweepEdge]] = defaultdict(list)
    for key, (_r, _i, (ax, ay), (bx, by)) in enumerate(edges):
        a, b = (ax, lean * ay + ax), (bx, lean * by + bx)
        low, high = (a, b) if a[1] < b[1] else (b, a)
        edge = _SweepEdge(low, high, 0, key)
        starts[low].append(edge)
        ends[high].append(edge)

    def wrong(e: _SweepEdge | None, f: _SweepEdge | None) -> bool:
        if e is None or f is None:
            return False
        return not _meet_allowed(rings, edges[e.key], edges[f.key])

    line = _SweepLine()
    for point in sorted(starts.keys() | ends.keys(), key=lambda p: p[1]):
        for edge in ends.get(point, ()):
            line.remove(edge)
        left, right = line.around(point)
        rising = starts.get(point, [])
        headings = set()
        for edge in rising:
            dx, dy = edge.high[0] - point[0], edge.high[1] - point[1]
            step = math.gcd(dx, dy)
            headings.add((dx // step, dy // step))
        if len(headings) < len(rising):
            return True  # two edges overlapping upward from here
        if not rising:
            if wrong(left, right):
                return True
            continue
        rising.sort(key=functools.cmp_to_key(_sweep_order))
        if wrong(left, rising[0]) or wrong(rising[-1], right):
            return True
        for edge in rising:
            line.insert(edge)
    return False


def _ring_orientation(ring: Sequence[_IntPoint]) -> int:
    """Return 1 for a closed simple ring wound anticlockwise, -1 clockwise."""
    area = sum(a[0] * b[1] - b[0] * a[1] for a, b in itertools.pairwise(ring))
    return 1 if area > 0 else -1


def _holes_misplaced(rings: list[list[_IntPoint]]) -> bool:
    """Return whether a hole lies outside the exterior or inside another hole.

    For rings that meet only at vertices both have. Each ring is weighted
    so that the weighted winding number about a point (the rings about it,
    each counted with its weight) is 1 inside the exterior, less 1 for
    each hole it is inside: the polygon's interior is exactly where it is
    1. A hole is in place exactly when, beside every one of its edges, on
    the side away from its own inside, the number is 1: inside the
    exterior and no other hole. (No ring touches an edge between its ends,
    so that side is in one region of the other rings, and the hole's own
    weight there is 0.)

    Only the edges that aren't horizontal are read. A horizontal edge out
    of place changes no answer of :func:`polygon_is_valid`: its hole's
    straight horizontal run through it lies, from the edge each way, in
    the region the edge is wrongly in -- outside the exterior, or inside
    another hole -- until it meets that ring, at a vertex both have (rings
    meet nowhere else), or turns, where its next edge isn't horizontal and
    is out of place too (each stretch between vertices shared with other
    rings lies on one side of each). Meeting it both ways, the hole and
    that ring share two vertices, which cut the interior apart
    (:func:`_interior_disconnected`).

    One sweep upward finds the number beside every edge. The rings don't
    cross, so the edges a horizontal line meets keep their order as it
    moves; the number just left of an edge is the number just right of
    the edge before it (0 with none), and crossing an edge rightward takes
    its weight off. O(n log n) for n edges: each edge is placed among the
    others once, by bisection.
    """
    starts: defaultdict[int, list[_SweepEdge]] = defaultdict(list)
    ends: defaultdict[int, list[_SweepEdge]] = defaultdict(list)
    # A hole's other edge, and whether its side away from the hole is -x.
    beside: list[tuple[_SweepEdge, bool]] = []
    count = 0  # edges keyed so far
    for r, ring in enumerate(rings):
        anticlockwise = _ring_orientation(ring) > 0  # inside left of each edge
        weight = (1 if anticlockwise else -1) * (1 if r == 0 else -1)
        for a, b in itertools.pairwise(ring):
            if a[1] == b[1]:
                continue  # crossed by no line the sweep reads (see above)
            up = b[1] > a[1]
            low, high = (a, b) if up else (b, a)
            edge = _SweepEdge(low, high, weight if up else -weight, count)
            count += 1
            starts[low[1]].append(edge)
            ends[high[1]].append(edge)
            if r:  # away from the hole is left exactly when its inside is
                # right; the left of an edge heading up is -x
                beside.append((edge, anticlockwise != up))
    left_number = [0] * count  # the number just -x of each edge
    line = _SweepLine()
    for y in sorted(starts.keys() | ends.keys()):
        for edge in ends.get(y, ()):
            line.remove(edge)
        for edge in sorted(starts.get(y, ()), key=functools.cmp_to_key(_sweep_order)):
            before = line.insert(edge)
            if before is not None:
                left_number[edge.key] = left_number[before.key] - before.weight
    return any(
        (left_number[edge.key] if minus_x else left_number[edge.key] - edge.weight) != 1
        for edge, minus_x in beside
    )


def _interior_disconnected(rings: list[list[_IntPoint]]) -> bool:
    """Return whether rings meeting at shared vertices cut the interior apart.

    With rings meeting only at vertices, the interior is disconnected
    exactly when rings and the points they share form a cycle (a hole
    touching the exterior twice, or holes chained from it and back): found
    by union-find over ring-point incidences.
    """
    owners: defaultdict[_IntPoint, list[int]] = defaultdict(list)
    for r, ring in enumerate(rings):
        for point in set(ring):
            owners[point].append(r)
    parent: dict[tuple[str, object], tuple[str, object]] = {}

    def find(node: tuple[str, object]) -> tuple[str, object]:
        parent.setdefault(node, node)
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    for point, members in owners.items():
        if len(members) < 2:  # noqa: PLR2004
            continue
        for r in members:
            first, second = find(("point", point)), find(("ring", r))
            if first == second:
                return True
            parent[first] = second
    return False


def polygon_is_valid(rings: Sequence[Sequence[Point]]) -> bool:
    """Return whether a polygon (exterior ring, then holes) is valid.

    GTFS-Flex: "Each polygon must be valid by the definition of the OpenGIS
    Simple Features Specification, section 6.1.11". Checked, on closed
    rings of planar points (consecutive repeats ignored), in exact integer
    arithmetic:

    - each ring is simple: three or more distinct vertices, no edge
      touching another except a neighbour at their shared vertex, and no
      neighbour folding back along it;
    - rings do not cross: two rings meet only at vertices both have;
    - every hole lies inside the exterior, and no two holes overlap;
    - the interior is connected: rings meeting at shared vertices form no
      cycle.

    Stricter than 6.1.11 in one case: a ring touching another along an
    edge's middle (a tangent there is valid) is refused.
    """
    if not rings:
        return False
    cleaned: list[list[_IntPoint]] = []
    for ring in _exact_rings(rings):
        points = [p for i, p in enumerate(ring) if i == 0 or p != ring[i - 1]]
        if len(points) < 4 or points[0] != points[-1]:  # noqa: PLR2004
            return False
        cleaned.append(points)
    return not (
        _edges_meet_wrongly(cleaned)
        or _holes_misplaced(cleaned)
        or _interior_disconnected(cleaned)
    )
