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


def _cells(
    a: _IntPoint,
    b: _IntPoint,
    origin: _IntPoint,
    size: int,
    limit: int | None = None,
) -> list[tuple[int, int]]:
    """Return every grid cell the closed segment ab passes through.

    Column by column: the segment's y-range over each column's closed slab,
    computed exactly, gives the rows. A point of the segment lies in the
    cell of its own floor coordinates, which this always returns. With
    ``limit``, only cells with both indices in ``[0, limit)`` are walked.
    """
    (x1, y1), (x2, y2) = (a, b) if a <= b else (b, a)
    x0, y0 = origin
    top = None if limit is None else limit - 1
    if x1 == x2:
        column = (x1 - x0) // size
        first, last = (y1 - y0) // size, (y2 - y0) // size
        if top is not None:
            if not 0 <= column <= top:
                return []
            first, last = max(first, 0), min(last, top)
        return [(column, row) for row in range(first, last + 1)]
    dx, dy = x2 - x1, y2 - y1
    # floor((y(x) - y0) / size) with y(x) = y1 + dy (x - x1) / dx, exactly
    base, unit = (y1 - y0) * dx, dx * size
    first, last = (x1 - x0) // size, (x2 - x0) // size
    if top is not None:
        first, last = max(first, 0), min(last, top)
    cells = []
    for column in range(first, last + 1):
        left = x0 + column * size
        low = (base + dy * (max(x1, left) - x1)) // unit
        high = (base + dy * (min(x2, left + size) - x1)) // unit
        if low > high:
            low, high = high, low
        if top is not None:
            low, high = max(low, 0), min(high, top)
        cells += [(column, row) for row in range(low, high + 1)]
    return cells


# A cell holding more edges than this is split into a finer grid of its own
# (each side cut in _SUBDIVISION): detail clustered in a few cells of an
# otherwise coarse zone stays near-linear. Splitting stops at unit cells,
# _MAX_DEPTH levels down, where long edges run together, or once a crowded
# cell of the top grid has spent _BUDGET steps per pair of its edges; the
# edges of a cell not split are box-swept instead (see _split_pairs).
_CROWDED = 64
_SUBDIVISION = 8
_MAX_DEPTH = 12
_BUDGET = 4

type _Cell = tuple[int, int]
# A half-open box [x0, x1) x [y0, y1): a cell clipped to its ancestors.
type _Region = tuple[int, int, int, int]


def _pair_count(count: int) -> int:
    return count * (count - 1) // 2


class _Budget:
    """Steps left to split one crowded cell of the top grid."""

    __slots__ = ("left",)

    def __init__(self, left: float) -> None:
        self.left = left

    def spend(self, steps: int) -> None:
        self.left -= steps

    @property
    def spent(self) -> bool:
        return self.left < 0


def _meeting_point(
    a: _IntPoint, b: _IntPoint, c: _IntPoint, d: _IntPoint
) -> _IntPoint | None:
    """Return the floor of the one point where ab and cd meet, if any.

    For segments not parallel, their lines' crossing ``a + (b - a) t``
    (the only point they can share); along one line, the first (lowest x,
    then y) point of both, or None if they are apart there; None for
    parallel lines apart. Floored exactly, the crossing places the pair in
    the half-open cell holding it. Whether the segments really meet is left
    to the caller.
    """
    dx1, dy1 = b[0] - a[0], b[1] - a[1]
    dx2, dy2 = d[0] - c[0], d[1] - c[1]
    den = dx1 * dy2 - dy1 * dx2
    if den:
        num = (c[0] - a[0]) * dy2 - (c[1] - a[1]) * dx2
        return a[0] + dx1 * num // den, a[1] + dy1 * num // den
    if _orientation(a, b, c) or _orientation(c, d, a):
        return None
    first, last = max(min(a, b), min(c, d)), min(max(a, b), max(c, d))
    return first if first <= last else None


def _within(point: _IntPoint, region: _Region) -> bool:
    return region[0] <= point[0] < region[2] and region[1] <= point[1] < region[3]


def _buckets(
    edges: list[_Edge],
    members: Iterable[int],
    origin: _IntPoint,
    size: int,
    limit: int | None,
) -> tuple[dict[_Cell, list[int]], dict[int, list[_Cell]]]:
    """Return the ``members`` in each cell they cross, and each one's cells."""
    buckets: defaultdict[_Cell, list[int]] = defaultdict(list)
    cells_of: dict[int, list[_Cell]] = {}
    for index in members:
        _r, _i, a, b = edges[index]
        cells_of[index] = cells = _cells(a, b, origin, size, limit)
        for cell in cells:
            buckets[cell].append(index)
    return buckets, cells_of


def _cell_of(
    point: _IntPoint, origin: _IntPoint, size: int, clip: _Region | None
) -> _Cell | None:
    """Return the cell of this grid holding ``point``, if within ``clip``."""
    if clip is not None and not _within(point, clip):
        return None
    return (point[0] - origin[0]) // size, (point[1] - origin[1]) // size


def _meets(edges: list[_Edge], first: int, second: int) -> _IntPoint | None:
    """Return two edges' meeting point (floored), or None if they do not meet."""
    _r, _i, a, b = edges[first]
    _r, _i, c, d = edges[second]
    return _meeting_point(a, b, c, d) if _touch(a, b, c, d) else None


def _leaf_pairs(
    edges: list[_Edge],
    buckets: dict[_Cell, list[int]],
    cells_of: dict[int, list[_Cell]],
    leaves: set[_Cell],
    grid: tuple[_IntPoint, int, _Region | None],
    *,
    budget: _Budget | None,
) -> Iterator[tuple[int, int]]:
    """Yield the pairs meeting in a leaf cell (one not split) of this grid.

    Each edge walks its leaf cells, marking each partner the first time it
    is met (``partner``, linear in the edges), so a pair sharing many
    cells is weighed once here.
    """
    partner: dict[int, int] = {}
    steps = 0
    for i, cells in cells_of.items():
        _r, _i, (ax, ay), (bx, by) = edges[i]
        dx, dy = bx - ax, by - ay
        for cell in cells:
            if cell not in leaves:
                continue
            inside = buckets[cell]  # ascending, as the members
            later = inside[bisect.bisect_right(inside, i) :]
            steps += len(later) + 1
            for j in later:
                if partner.get(j) == i:
                    continue
                partner[j] = i
                # _touch's first test, inline: j wholly to one side of i's line
                _r, _i, (cx, cy), (ex, ey) = edges[j]
                o1 = dx * (cy - ay) - dy * (cx - ax)
                o2 = dx * (ey - ay) - dy * (ex - ax)
                if (o1 > 0 and o2 > 0) or (o1 < 0 and o2 < 0):
                    continue
                point = _meets(edges, i, j)
                if point is not None and _cell_of(point, *grid) in leaves:
                    yield i, j
    if budget is not None:
        budget.spend(steps)


def _swept_pairs(
    edges: list[_Edge],
    boxes: list[_Region],
    members: Iterable[int],
    accept: Callable[[_IntPoint], bool],
    budget: _Budget | None = None,
) -> Iterator[tuple[int, int]]:
    """Yield the pairs of ``members`` meeting at a point ``accept`` takes.

    Swept by box: sorted by left side, each edge is
    compared with those not yet ended to its left. Edges that meet share a
    point, so their boxes overlap. O(m log m) plus the comparisons, at most
    one per pair: near-linear for long thin edges side by side (a fine
    zigzag), quadratic only where the boxes themselves pile up.
    """
    steps = 0
    active: list[int] = []
    for k in sorted(members, key=lambda k: boxes[k][0]):
        x0, y0, _x1, y1 = boxes[k]
        _r, _i, (ax, ay), (bx, by) = edges[k]
        dx, dy = bx - ax, by - ay
        active = [g for g in active if boxes[g][2] >= x0]
        steps += len(active) + 1
        for g in active:
            if boxes[g][1] > y1 or y0 > boxes[g][3]:
                continue
            # _touch's first test, inline: g wholly to one side of k's line
            _r, _i, (cx, cy), (ex, ey) = edges[g]
            o1 = dx * (cy - ay) - dy * (cx - ax)
            o2 = dx * (ey - ay) - dy * (ex - ax)
            if (o1 > 0 and o2 > 0) or (o1 < 0 and o2 < 0):
                continue
            point = _meets(edges, g, k)
            if point is not None and accept(point):
                yield (g, k) if g < k else (k, g)
        active.append(k)
    if budget is not None:
        budget.spend(steps)


class _OutOfBudgetError(Exception):
    """A crowded cell's split ran out of budget (see _split_pairs)."""


# One level of a split in progress: its grid, its sub-cells done (meeting
# points there all yielded), and the sub-cell being split, if any.
type _Level = tuple[tuple[_IntPoint, int, _Region], set[_Cell], list[_Cell | None]]


def _done(point: _IntPoint, path: list[_Level]) -> bool:
    """Return whether the split had yielded the pairs meeting at ``point``."""
    for grid, done, current in path:
        cell = _cell_of(point, *grid)
        if cell in done:
            return True
        if cell != current[0]:
            return False
    return False


def _split_pairs(  # noqa: PLR0917
    edges: list[_Edge],
    boxes: list[_Region],
    members: list[int],
    corner: _IntPoint,
    size: int,
    clip: _Region,
    budget: _Budget,
    path: list[_Level],
) -> Iterator[tuple[int, int]]:
    """Yield the pairs of a crowded cell's ``members`` meeting in ``clip``.

    The cell (``size`` wide at ``corner``) is re-bucketed on a finer grid;
    two edges meeting in the cell meet in the sub-cell holding that point.
    A crowded sub-cell is split again, unless it is a unit cell,
    ``_MAX_DEPTH`` levels down, or one of several sub-cells each holding
    over half of this cell's edges: long, nearly parallel edges running
    together, which every finer grid would split the same way again,
    multiplying the work at each level. (One such sub-cell alone is split:
    edges converging on a point, a sunburst, separate further in.) The
    sub-cells not split are box-swept together, once.

    Every step is charged to ``budget``; once it is spent, the next split
    or sweep raises _OutOfBudgetError instead, leaving ``path`` to tell
    which sub-cells are done.
    """
    sub = -(-size // _SUBDIVISION)
    grid = (corner, sub, clip)
    buckets, cells_of = _buckets(edges, members, corner, sub, -(-size // sub))
    budget.spend(sum(len(cells) for cells in cells_of.values()))
    leaves = {cell for cell, inside in buckets.items() if len(inside) <= _CROWDED}
    current: list[_Cell | None] = [None]
    path.append((grid, set(leaves), current))
    yield from _leaf_pairs(edges, buckets, cells_of, leaves, grid, budget=budget)
    done = path[-1][1]
    dominant = sum(1 for inside in buckets.values() if 2 * len(inside) > len(members))
    swept: set[_Cell] = set()
    for (column, row), inside in buckets.items():
        x, y = corner[0] + column * sub, corner[1] + row * sub
        region = (
            max(clip[0], x),
            max(clip[1], y),
            min(clip[2], x + sub),
            min(clip[3], y + sub),
        )
        if (column, row) in leaves or region[0] >= region[2] or region[1] >= region[3]:
            continue
        if not (
            sub > 1
            and len(path) < _MAX_DEPTH
            and (dominant == 1 or 2 * len(inside) <= len(members))
        ):
            swept.add((column, row))
            continue
        if budget.spent:
            raise _OutOfBudgetError
        current[0] = column, row
        yield from _split_pairs(edges, boxes, inside, (x, y), sub, region, budget, path)
        current[0] = None
        done.add((column, row))
    if swept:
        if budget.spent:
            raise _OutOfBudgetError
        members_swept = {k for cell in swept for k in buckets[cell]}
        yield from _swept_pairs(
            edges,
            boxes,
            members_swept,
            lambda point: _cell_of(point, *grid) in swept,
            budget,
        )
    path.pop()


def _crowded_pairs(
    edges: list[_Edge], boxes: list[_Region], members: list[int], region: _Region
) -> Iterator[tuple[int, int]]:
    """Yield the pairs of a crowded top-grid cell's ``members`` meeting in it.

    Split (_split_pairs) within a budget of ``_BUDGET * m * (m - 1) / 2``
    steps for m edges -- cell visits, partners weighed, box comparisons --
    and, if that runs out, finished by one box sweep of the whole cell,
    which yields only the pairs meeting where the split had not got to.
    The step that spends the budget overruns it by one sweep at most, so
    the cell costs O(m^2) in all, whatever the coordinates' magnitude or
    precision.
    """
    budget = _Budget(_BUDGET * _pair_count(len(members)))
    path: list[_Level] = []
    size = region[2] - region[0]
    try:
        yield from _split_pairs(
            edges, boxes, members, region[:2], size, region, budget, path
        )
    except _OutOfBudgetError:
        yield from _swept_pairs(
            edges,
            boxes,
            members,
            lambda point: _within(point, region) and not _done(point, path),
        )


def _candidate_pairs(edges: list[_Edge]) -> Iterator[tuple[int, int]]:
    """Yield index pairs ``(i, j)``, ``i < j``, of the edges that meet.

    Each meeting pair exactly once, and no other. Edges are bucketed on a
    grid, each in just the cells its line crosses; a crowded cell is split
    finer or box-swept (_split_pairs). Two edges that meet share the cell
    holding their meeting point (_meeting_point, one per pair) and are
    yielded from that cell alone, so no set of pairs is kept.

    Cells are the size of the median edge, coarsened so the edges cover
    about 8n cells in all and so no more than about 4n fit across the zone:
    memory stays linear in the edge count (a split holds only the cells of
    the one cell it splits, at most _MAX_DEPTH deep). Time is about the
    edge count for evenly spread vertices, with or without a few long
    edges or a cluster of fine detail. It is more where many edges converge
    on one point (a sunburst of spikes) or run together (a bundle of
    nearly parallel edges), which no grid separates: up to quadratic --
    seconds for a few thousand such edges, minutes for tens of thousands
    -- but no worse. A crowded cell of m edges costs O(m^2)
    (_crowded_pairs), and the cells' m^2 sum to O(n^2) over the O(n) cell
    memberships.
    """
    xs = [x for _r, _i, a, b in edges for x in (a[0], b[0])]
    ys = [y for _r, _i, a, b in edges for y in (a[1], b[1])]
    extents = sorted(max(abs(b[0] - a[0]), abs(b[1] - a[1])) for *_, a, b in edges)
    span = max(max(xs) - min(xs), max(ys) - min(ys))
    travel = sum(abs(b[0] - a[0]) + abs(b[1] - a[1]) for *_, a, b in edges)
    size = max(
        extents[len(extents) // 2],
        span // (4 * len(edges)),
        travel // (6 * len(edges)),
        1,
    )
    origin = (min(xs), min(ys))
    grid = (origin, size, None)
    boxes = [_box((a, b)) for *_, a, b in edges]
    buckets, cells_of = _buckets(edges, range(len(edges)), origin, size, None)
    leaves = {cell for cell, inside in buckets.items() if len(inside) <= _CROWDED}
    yield from _leaf_pairs(edges, buckets, cells_of, leaves, grid, budget=None)
    swept: set[_Cell] = set()
    for (column, row), inside in buckets.items():
        if (column, row) in leaves:
            continue
        if size == 1:
            swept.add((column, row))
            continue
        x, y = origin[0] + column * size, origin[1] + row * size
        yield from _crowded_pairs(edges, boxes, inside, (x, y, x + size, y + size))
    if swept:
        members = {k for cell in swept for k in buckets[cell]}
        yield from _swept_pairs(
            edges,
            boxes,
            members,
            lambda point: _cell_of(point, *grid) in swept,
        )


def _box(ring: Sequence[_IntPoint]) -> tuple[int, int, int, int]:
    return (
        min(p[0] for p in ring),
        min(p[1] for p in ring),
        max(p[0] for p in ring),
        max(p[1] for p in ring),
    )


class _SweepEdge(NamedTuple):
    """A ring's edge that isn't horizontal, its ends ordered by y."""

    low: _IntPoint
    high: _IntPoint
    weight: int  # what crossing it adds to the weighted winding number
    key: int  # its index in the sweep's winding tables


def _left_of(e: _SweepEdge, f: _SweepEdge) -> bool:
    """Return whether ``e`` lies left of ``f`` along the sweep line.

    Both are active at a common height, and no two edges cross (the sweep
    runs once the rings are known not to), so their order is the same at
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


def _right_of(point: _IntPoint) -> Callable[[_SweepEdge], bool]:
    """Return a test of whether an edge passes right of ``point``."""
    return lambda edge: _orientation(edge.low, edge.high, point) > 0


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

    def before(self, right: Callable[[_SweepEdge], bool]) -> _SweepEdge | None:
        """Return the last edge ``right`` doesn't hold for, if any."""
        return self._previous(*self._first(right))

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

    One sweep upward finds the number beside every edge. The rings don't
    cross, so the edges a horizontal line meets keep their order as it
    moves; the number just left of an edge is the number just right of
    the edge before it (0 with none), and crossing an edge rightward takes
    its weight off. A horizontal edge reads the number just above its
    middle from the edge before that point. O(n log n) for n edges: each
    edge is placed among the others once, by bisection.
    """
    starts: defaultdict[int, list[_SweepEdge]] = defaultdict(list)
    ends: defaultdict[int, list[_SweepEdge]] = defaultdict(list)
    # A horizontal hole edge: its middle, and whether its hole is above it.
    flats: defaultdict[int, list[tuple[_IntPoint, bool]]] = defaultdict(list)
    # A hole's other edge, and whether its side away from the hole is -x.
    beside: list[tuple[_SweepEdge, bool]] = []
    count = 0  # edges keyed so far
    for r, ring in enumerate(rings):
        anticlockwise = _ring_orientation(ring) > 0  # inside left of each edge
        weight = (1 if anticlockwise else -1) * (1 if r == 0 else -1)
        for a, b in itertools.pairwise(ring):
            if a[1] == b[1]:
                if r:  # the left of an edge heading +x is above it
                    middle = ((a[0] + b[0]) // 2, a[1])
                    flats[a[1]].append((middle, (b[0] > a[0]) == anticlockwise))
                continue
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
    for y in sorted(starts.keys() | ends.keys() | flats.keys()):
        for edge in ends.get(y, ()):
            line.remove(edge)
        for edge in sorted(starts.get(y, ()), key=functools.cmp_to_key(_sweep_order)):
            before = line.insert(edge)
            if before is not None:
                left_number[edge.key] = left_number[before.key] - before.weight
        for middle, hole_above in flats.get(y, ()):
            # No edge passes through the middle of another: it is off them.
            before = line.before(_right_of(middle))
            above = 0 if before is None else left_number[before.key] - before.weight
            if above + hole_above != 1:  # less the hole's own -1 above
                return True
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
    edges: list[_Edge] = [
        (r, i, ring[i], ring[i + 1])
        for r, ring in enumerate(cleaned)
        for i in range(len(ring) - 1)
    ]
    for first, second in _candidate_pairs(edges):
        r1, i1, a, b = edges[first]
        r2, i2, c, d = edges[second]
        count = len(cleaned[r1]) - 1
        if r1 != r2:
            ok = not _touch(a, b, c, d) or _meet_only_at_a_shared_end(a, b, c, d)
        elif (i2 - i1) % count in (1, count - 1):
            ok = _meet_only_at_a_shared_end(a, b, c, d)
        else:
            ok = not _touch(a, b, c, d)
        if not ok:
            return False
    return not _holes_misplaced(cleaned) and not _interior_disconnected(cleaned)
