"""Circle geometry: the zone type, great-circle distance, membership.

Here, beside the catalog client, so the client can take a :class:`Circle`
without importing the feeds layer (which imports the client). The feeds
layer re-exports every public name from :mod:`aiomobilitydatabase.feeds.geo`.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from typing import NamedTuple, Protocol

from .models import BoundingBox

_EARTH_RADIUS_M = 6_371_000.0
# Derived from _EARTH_RADIUS_M so it stays consistent with great_circle_m forever.
_M_PER_DEG_LAT = _EARTH_RADIUS_M * math.pi / 180.0
# The bbox prefilter must strictly enclose the circle. A slightly generous box
# only costs a few extra distance calls; a tight box wrongly rejects boundary
# points (e.g. the cos(lat) linearization under-sizes the box at high latitude).
_BBOX_SAFETY = 1.01
# ... and by a metre more, for great_circle_m's own rounding: a zero radius
# scaled by any factor is still zero, but the distance to a point a few ulps
# from the centre can round to 0.0.
_BBOX_PAD_M = 1.0
_QUARTER_TURN_DEG = 90.0
_HALF_TURN_DEG = 180.0
_FULL_TURN_DEG = 360.0


@dataclass(frozen=True)
class Circle:
    """A circular geographic zone (matches HA zone entities)."""

    latitude: float
    longitude: float
    radius_m: float

    def bounding_boxes(self) -> list[BoundingBox]:
        """Return latitude/longitude boxes that together cover the circle.

        For the catalog's ``dataset_latitudes``/``dataset_longitudes``
        filters. A feed box with area meets the circle only if it passes
        ``partially_enclosed`` or ``completely_enclosed`` (the API's
        default) for a box: the first leaves out a feed box the query box
        covers, the second one that crosses its edge; a box of zero width
        or height may pass neither (the API client's ``get_gtfs_feeds_in``
        also asks each box's latitude and longitude bands for those). The
        catalog clients' ``get_gtfs_feeds_in`` and ``get_gbfs_feeds_in``
        find every feed box meeting a box, a feed found more than once
        being one feed, and test each against the circle itself.

        Padded as :func:`in_circle`'s prefilter, so every point the circle
        holds is in a box: one box, or two split at the antimeridian,
        longitudes within [-180, 180]; latitudes clamped to [-90, 90], and
        every longitude once the circle holds a pole. A circle that holds no
        point has no box (:func:`_centre`): a centre that is no place
        (a coordinate that isn't finite, a latitude past a pole), a radius
        that is no number or negative.
        """
        centre = _centre(self)
        if centre is None:
            return []
        latitude, longitude = centre
        padded_m = self.radius_m * _BBOX_SAFETY + _BBOX_PAD_M
        dlat_deg = padded_m / _M_PER_DEG_LAT
        south = max(-90.0, latitude - dlat_deg)
        north = min(90.0, latitude + dlat_deg)

        def box(west: float, east: float) -> BoundingBox:
            return BoundingBox(
                minimum_latitude=south,
                maximum_latitude=north,
                minimum_longitude=west,
                maximum_longitude=east,
            )

        dlon_deg = _longitude_half_width(latitude, padded_m)
        if dlon_deg is None:
            return [box(-_HALF_TURN_DEG, _HALF_TURN_DEG)]
        west, east = longitude - dlon_deg, longitude + dlon_deg
        if west < -_HALF_TURN_DEG:
            return [
                box(west + _FULL_TURN_DEG, _HALF_TURN_DEG),
                box(-_HALF_TURN_DEG, east),
            ]
        if east > _HALF_TURN_DEG:
            return [
                box(west, _HALF_TURN_DEG),
                box(-_HALF_TURN_DEG, east - _FULL_TURN_DEG),
            ]
        return [box(west, east)]


def _centre(zone: Circle) -> tuple[float, float] | None:
    """Return a zone's centre at its place, or None when it holds nothing.

    A zone holds nothing when its values describe no circle: a centre that
    is no place (:func:`_place`: a coordinate that isn't finite, a latitude
    past a pole) is no centre, and a radius that is NaN or negative is no
    radius (an infinite one holds the whole globe; -0.0 is zero). Such a
    zone holds no point and meets no box or polygon, whatever they are:
    every zone test answers so from this one rule, before any comparison
    or trigonometry -- :func:`in_circle`, :meth:`Circle.bounding_boxes`
    (and so :func:`feeds_in`), :func:`distance_to_box_m`,
    ``PointGrid.candidates`` and ``polygon_overlaps_circle``. Otherwise
    the centre is read at its place, as every distance reads it.
    """
    if not zone.radius_m >= 0:
        return None
    return _place(zone.latitude, zone.longitude)


def _wrapped_longitude(longitude: float) -> float:
    """Return ``longitude`` in range, exactly: [-180, 180] as it is.

    One in [-180, 180] -- both ends, which name one meridian -- is returned
    as it is, as is one that isn't finite; one outside is wrapped onto
    [-180, 180). ``math.fmod`` is exact, and so is the one turn then added
    or taken (its operands are within a factor of two of each other), so a
    longitude far past 180 -- where a float's spacing dwarfs a metre --
    lands on the very meridian it names, which ``(x + 180) % 360 - 180``
    rounds. Whoever compares two longitudes reads them modulo 360 (see
    :func:`great_circle_m`).
    """
    if -_HALF_TURN_DEG <= longitude <= _HALF_TURN_DEG or not math.isfinite(longitude):
        return longitude
    wrapped = math.fmod(longitude, _FULL_TURN_DEG)
    if wrapped >= _HALF_TURN_DEG:
        return wrapped - _FULL_TURN_DEG
    if wrapped < -_HALF_TURN_DEG:
        return wrapped + _FULL_TURN_DEG
    return wrapped


def _place(latitude: float, longitude: float) -> tuple[float, float] | None:
    """Return a point's place on the globe, or None for a point with none.

    Every zone test and distance reads a point through this, so all of
    them agree on which points have a place and where it is. A point has
    none when a coordinate isn't finite or its latitude is past a pole
    (outside [-90, 90], which WGS 84 and GTFS require): no place to measure
    from or to hold. Otherwise its latitude is kept as it is, and its
    longitude brought into range exactly (see :func:`_wrapped_longitude`):
    far past 180 it names its meridian. A pole is one place at every
    longitude: the longitude is kept, and :func:`great_circle_m` ignores it
    there.
    """
    if not (
        -_QUARTER_TURN_DEG <= latitude <= _QUARTER_TURN_DEG and math.isfinite(longitude)
    ):
        return None  # a NaN latitude fails the range test too
    return latitude, _wrapped_longitude(longitude)


def _position(
    latitude: float | None, longitude: float | None
) -> tuple[float, float] | None:
    """Return a published position as given, or None when it is none.

    Each source's coordinate pair is read through this, so a model never
    holds a position that :func:`_place` says is no place. None when a
    coordinate is missing (half a position is no position) or the pair is
    no place: a coordinate that isn't finite, a latitude past a pole.
    Otherwise the pair as published, not wrapped: a longitude far past 180
    is still the meridian it names wherever it is measured.
    """
    if latitude is None or longitude is None or _place(latitude, longitude) is None:
        return None
    return latitude, longitude


def great_circle_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in meters.

    The atan2 (Vincenty-sphere) form rather than haversine. Haversine
    computes ``asin(sqrt(a))``, and asin's derivative diverges as a -> 1,
    so near-antipodal pairs lose all precision: a and (0, 0) to
    (1e-06, 180) saturates at exactly half the circumference, reporting
    the two points 0.111 m further apart than they are and VIOLATING the
    triangle inequality. The atan2 form is conditioned well at both ends
    of the range, costs the same, and agrees with haversine to float
    precision over the short distances this library actually queries.
    Each point is read at its place (see :func:`_place`): a longitude past
    180, however far, is its meridian, wrapped exactly before the
    difference, which is read modulo 360 (180 and -180 are one meridian);
    and at a pole the longitude is no difference. A point with no place --
    a coordinate that isn't finite, a latitude past a pole -- has no
    distance: NaN.
    """
    first, second = _place(lat1, lon1), _place(lat2, lon2)
    if first is None or second is None:
        return math.nan
    # Each placed first, exactly: a longitude far past 180 is still its
    # meridian, which the difference of two such floats would round away.
    (lat1, lon1), (lat2, lon2) = first, second
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    # At a pole every longitude is one place, so no difference: measured,
    # it would leave a rounding residue (cos of the pole's radians isn't 0).
    at_pole = abs(lat1) == _QUARTER_TURN_DEG or abs(lat2) == _QUARTER_TURN_DEG
    difference = 0.0 if at_pole else lon2 - lon1
    # Read modulo 360, onto [-180, 180]: 180 and -180 are one meridian, a
    # zero difference. The turn is taken from the exact difference, rounded
    # once (fsum): taken from the rounded one, it rounds again, and 180 and
    # -180 would measure differently from one point.
    if difference > _HALF_TURN_DEG:
        difference = math.fsum((lon2, -lon1, -_FULL_TURN_DEG))
    elif difference < -_HALF_TURN_DEG:
        difference = math.fsum((lon2, -lon1, _FULL_TURN_DEG))
    dlambda = math.radians(difference)
    sin_dlambda, cos_dlambda = math.sin(dlambda), math.cos(dlambda)
    cos_phi1, sin_phi1 = math.cos(phi1), math.sin(phi1)
    cos_phi2, sin_phi2 = math.cos(phi2), math.sin(phi2)
    numerator = math.hypot(
        cos_phi2 * sin_dlambda,
        cos_phi1 * sin_phi2 - sin_phi1 * cos_phi2 * cos_dlambda,
    )
    denominator = sin_phi1 * sin_phi2 + cos_phi1 * cos_phi2 * cos_dlambda
    return _EARTH_RADIUS_M * math.atan2(numerator, denominator)


def in_circle(zone: Circle, latitude: float, longitude: float) -> bool:
    """Return True if the point lies within the zone.

    That is, within ``radius_m`` of its centre by :func:`great_circle_m`. A
    cheap bounding-box prefilter rejects most points before the
    trigonometry runs; the box is padded (``_BBOX_SAFETY``, ``_BBOX_PAD_M``)
    so it strictly encloses the circle. Its latitude half-height is the radius along a
    meridian. Its longitude half-width is the spherical cap's own,
    ``asin(sin r / cos lat)`` for an angular radius ``r``: wider than the
    radius over the centre's parallel (``r / cos lat``, which leaves out
    the cap's poleward bulge) for a large or high-latitude circle, and
    every longitude once the circle reaches a pole. The longitude
    comparison wraps around the antimeridian: a naive linear delta treats a
    zone near +180 and a point near -180 (or vice versa) as ~360 degrees
    apart, when the true angular separation may be a fraction of a degree.

    A zone whose values describe no circle (:func:`_centre`: a centre
    that is no place, a radius NaN or negative) holds no point, as it has
    no box (:meth:`Circle.bounding_boxes`); nor is a point with no place --
    a coordinate that isn't finite, a latitude past a pole -- in any zone,
    however large (:func:`great_circle_m` gives it no distance). Both are
    decided before any comparison or trigonometry. The centre and the point
    are each read at their place (see :func:`_place`), as
    :func:`great_circle_m` reads them, before the prefilter compares them:
    so a centre or a point far past 180 is held exactly when its distance
    is within the radius.
    """
    centre, point = _centre(zone), _place(latitude, longitude)
    if centre is None or point is None:
        return False
    (centre_lat, centre_lon), (latitude, longitude) = centre, point
    padded_m = zone.radius_m * _BBOX_SAFETY + _BBOX_PAD_M
    dlat_deg = padded_m / _M_PER_DEG_LAT
    if latitude < centre_lat - dlat_deg or latitude > centre_lat + dlat_deg:
        return False
    dlon_deg = _longitude_half_width(centre_lat, padded_m)
    if dlon_deg is not None:
        dlon = abs(longitude - centre_lon)
        if dlon > _HALF_TURN_DEG:
            dlon = _FULL_TURN_DEG - dlon
        if dlon > dlon_deg:
            return False
    distance = great_circle_m(centre_lat, centre_lon, latitude, longitude)
    return distance <= zone.radius_m


def _longitude_half_width(latitude_deg: float, radius_m: float) -> float | None:
    """Return a circle's longitude half-width in degrees.

    None when it holds a pole (and so every longitude): its angular radius
    reaches past the centre's colatitude.
    """
    angular = radius_m / _EARTH_RADIUS_M
    latitude = math.radians(latitude_deg)
    if angular >= math.pi / 2 - abs(latitude):
        return None
    ratio = math.sin(angular) / math.cos(latitude)
    return None if ratio >= 1 else math.degrees(math.asin(ratio))


# -- A catalog feed's bounding box against a circle -----------------------------


class _Box(NamedTuple):
    """A bounding box's four bounds, all finite, each minimum at most its maximum."""

    south: float
    north: float
    west: float
    east: float


def _box_of(box: BoundingBox | None) -> _Box | None:
    """Return the box's bounds; None for no box.

    None as well for a box with a bound missing or not finite, or a minimum
    above its maximum: the export's reader keeps no such box (see
    ``feeds._catalog_csv``), so the API's is dropped alike. A latitude past
    a pole is no place (see :func:`_place`): a box reaching past one is
    read only as far as the pole, and a box wholly past one is none. (The
    catalog's filter is asked about boxes within [-90, 90], so a box meets
    one of them clamped or not.)
    """
    if box is None:
        return None
    south, north = box.minimum_latitude, box.maximum_latitude
    west, east = box.minimum_longitude, box.maximum_longitude
    if south is None or north is None or west is None or east is None:
        return None
    if not all(map(math.isfinite, (south, north, west, east))):
        return None
    if south > north or west > east:
        return None
    south, north = max(south, -_QUARTER_TURN_DEG), min(north, _QUARTER_TURN_DEG)
    if south > north:
        return None  # wholly past a pole
    return _Box(south, north, west, east)


def _meridian_m(latitude: float, longitude: float, box: _Box, edge: float) -> float:
    """Return the distance to the box's side along the meridian ``edge``.

    Along a great circle the distance from a point falls to the foot of
    the perpendicular from it and rises past it, so a stretch of the
    meridian is nearest at the foot, clamped to the stretch's latitudes,
    or at an end. The foot is ``atan2(sin lat, cos lat cos dlon)``; one on
    the meridian's other half (``cos dlon < 0``) clamps to an end. Both
    ends are measured as well.
    """
    phi = math.radians(latitude)
    dlon = math.radians(edge - longitude)
    foot = math.degrees(math.atan2(math.sin(phi), math.cos(phi) * math.cos(dlon)))
    nearest = min(max(foot, box.south), box.north)
    return min(
        great_circle_m(latitude, longitude, candidate, edge)
        for candidate in (box.south, box.north, nearest)
    )


def _distance_m(latitude: float, longitude: float, box: _Box) -> float:
    """Return the great-circle distance from a point to the box's nearest point.

    The box is the catalog's: latitudes from ``south`` to ``north``, and
    longitudes from ``west`` east to ``east`` (a feed across the
    antimeridian is stored spanning nearly every longitude), any longitude
    read modulo 360, so -180 and 180 are one meridian.

    For a point whose meridian crosses the box, the nearest point is on
    that meridian: at any latitude, a smaller longitude difference is
    nearer. So it is 0 inside the box, else the way to the nearer parallel.
    A pole is on every meridian (measured from it, the trigonometry would
    leave a box reaching the pole a rounding residue away).
    Otherwise the nearest point is on a meridian side, the one nearer in
    longitude by the same argument (both are measured). The point is a
    place (see :func:`_place`), its longitude in range; the box's latitudes
    are within [-90, 90] (see :func:`_box_of`).
    """
    if (
        abs(latitude) == _QUARTER_TURN_DEG  # a pole: on every meridian
        or (longitude - box.west) % _FULL_TURN_DEG <= box.east - box.west
    ):
        if latitude < box.south:
            return great_circle_m(latitude, longitude, box.south, longitude)
        if latitude > box.north:
            return great_circle_m(latitude, longitude, box.north, longitude)
        return 0.0
    return min(
        _meridian_m(latitude, longitude, box, box.west),
        _meridian_m(latitude, longitude, box, box.east),
    )


def distance_to_box_m(zone: Circle, box: BoundingBox | None) -> float | None:
    """Return the distance from the zone's centre to the box, in meters.

    The great-circle distance (:func:`great_circle_m`) to the box's nearest
    point: 0 when the centre is inside it or on its edge. None for no box:
    none at all, a bound missing or not finite, a minimum above its
    maximum, or wholly past a pole (see :func:`_box_of`); and None for a
    zone whose values describe no circle (:func:`_centre`): no zone
    to measure from.
    """
    found, centre = _box_of(box), _centre(zone)
    if found is None or centre is None:
        return None
    return _distance_m(*centre, found)


def _meet(a: _Box, b: _Box) -> bool:
    """Whether two boxes share a point, read in the plane as the catalog does."""
    return (
        a.south <= b.north
        and b.south <= a.north
        and a.west <= b.east
        and b.west <= a.east
    )


class _Boxed(Protocol):
    """A catalog feed with a bounding box: the API's or the export's."""

    @property
    def id(self) -> str | None:
        """The feed's id."""

    @property
    def bounding_box(self) -> BoundingBox | None:
        """The feed's bounding box."""


def feeds_in[FeedT: _Boxed](zone: Circle, feeds: Iterable[FeedT]) -> list[FeedT]:
    """Return the feeds whose bounding box meets the zone, nearest first.

    A feed is in the zone when its box comes within ``radius_m`` of the
    centre (:func:`distance_to_box_m`), so a box reaching into the circle,
    or holding all of it, is in, and one that only meets the circle's
    bounding boxes is not. Its box must also meet one of
    :meth:`Circle.bounding_boxes` (the boxes the catalog API is asked
    about), as the API's filter has it, in the plane: true of every box in
    range the circle reaches, so this only leaves out what the API can't
    return, a box wholly past 180 degrees of longitude or wholly past a
    pole (a box reaching past a pole is read to it, see :func:`_box_of`).
    So the API client and the public catalog give the same answer for the
    same data, except where the public catalog's differences apply
    (unpublished GBFS systems), and for one kind of box: a box of zero
    width or height is the segment or point it covers, for both, but one
    reaching past a pole (along a meridian) or past 180 degrees (along a
    parallel) lies in none of the bands the API client asks about, so the
    API returns it only where its GEOS finds a flat box crossing the
    query box (see ``client._zone_queries``), while the public catalog
    finds it here. A feed with no box is in no zone, and a zone holding no
    point (no bounding box) holds no feed.

    Ordered by that distance, then by id (code point order; a feed without
    one after those with one, in the order given).
    """
    centre = _centre(zone)
    if centre is None:
        return []
    queried = [box for box in map(_box_of, zone.bounding_boxes()) if box is not None]
    found: list[tuple[float, FeedT]] = []
    for feed in feeds:
        box = _box_of(feed.bounding_box)
        if box is None or not any(_meet(box, query) for query in queried):
            continue
        distance = _distance_m(*centre, box)
        if distance <= zone.radius_m:
            found.append((distance, feed))
    found.sort(key=lambda pair: (pair[0], pair[1].id is None, pair[1].id or ""))
    return [feed for _distance, feed in found]
