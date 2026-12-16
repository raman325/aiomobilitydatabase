"""A catalog feed's box against a circle: distance, membership, order."""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase import BoundingBox
from aiomobilitydatabase._geo import (
    Circle,
    distance_to_box_m,
    feeds_in,
    great_circle_m,
)


def _box(south: float, north: float, west: float, east: float) -> BoundingBox:
    return BoundingBox(
        minimum_latitude=south,
        maximum_latitude=north,
        minimum_longitude=west,
        maximum_longitude=east,
    )


@dataclass(frozen=True)
class _Feed:
    id: str | None
    bounding_box: BoundingBox | None


# -- Distance from a centre to a box -----------------------------------------------


def test_a_centre_inside_the_box_is_at_distance_zero() -> None:
    assert distance_to_box_m(Circle(0.5, 0.5, 0.0), _box(0, 1, 0, 1)) == 0.0


@pytest.mark.parametrize(
    "zone",
    [
        Circle(0.5, math.inf, 0.0),
        Circle(0.5, -math.inf, 1000.0),
        Circle(math.nan, 0.5, 0.0),
        Circle(0.5, math.nan, 0.0),
        Circle(math.inf, 0.5, 0.0),
        Circle(0.5, 0.5, math.nan),
        Circle(0.5, 0.5, -1.0),
    ],
)
def test_a_zone_describing_no_circle_has_no_distance(zone: Circle) -> None:
    """None, as for no box -- not a raise, and not 0.0 (inside) for a
    centre or radius that is no value -- and so it meets no feed."""
    assert distance_to_box_m(zone, _box(0, 1, 0, 1)) is None
    assert feeds_in(zone, [_Feed("f", _box(0, 1, 0, 1))]) == []


def test_a_centre_on_the_boxs_edge_is_at_distance_zero() -> None:
    assert distance_to_box_m(Circle(1.0, 0.5, 0.0), _box(0, 1, 0, 1)) == 0.0
    assert distance_to_box_m(Circle(0.5, 0.0, 0.0), _box(0, 1, 0, 1)) == 0.0


def test_a_centre_due_north_is_its_latitude_away() -> None:
    got = distance_to_box_m(Circle(3.0, 0.5, 0.0), _box(0, 1, 0, 1))
    assert got == great_circle_m(3.0, 0.5, 1.0, 0.5)


def test_a_centre_due_east_on_the_equator_is_its_longitude_away() -> None:
    got = distance_to_box_m(Circle(0.0, 2.0, 0.0), _box(-1, 1, -1, 1))
    assert got == pytest.approx(great_circle_m(0.0, 2.0, 0.0, 1.0), rel=1e-12)


def test_the_nearest_point_of_an_edge_is_poleward_of_the_centre() -> None:
    """At 60 degrees north, 10 degrees east of a meridian edge, the edge's
    nearest point is the foot of the great circle through the centre at
    right angles to it: north of the centre's own parallel."""
    zone = Circle(60.0, 10.0, 0.0)
    got = distance_to_box_m(zone, _box(50, 70, -10, 0))
    foot = math.degrees(
        math.atan(math.tan(math.radians(60)) / math.cos(math.radians(10)))
    )
    assert 60.0 < foot < 70.0
    assert got == pytest.approx(great_circle_m(60.0, 10.0, foot, 0.0), rel=1e-9)
    assert got is not None and got < great_circle_m(60.0, 10.0, 60.0, 0.0)


def test_the_nearest_point_of_an_edge_can_be_across_the_pole() -> None:
    zone = Circle(89.9, 0.0, 0.0)
    got = distance_to_box_m(zone, _box(89.6, 89.7, 100, 110))
    assert got == pytest.approx(great_circle_m(89.9, 0.0, 89.7, 100.0), rel=1e-9)


def test_from_the_equator_the_far_end_of_a_far_edge_can_be_nearest() -> None:
    """On the equator, more than a quarter turn from a meridian side, the
    side's end farther from the equator is its nearest point."""
    zone = Circle(0.0, 0.0, 0.0)
    got = distance_to_box_m(zone, _box(-80, -10, 120, 130))
    assert got == pytest.approx(great_circle_m(0.0, 0.0, -80.0, 120.0), rel=1e-12)
    assert got is not None and got < great_circle_m(0.0, 0.0, -10.0, 120.0)


def test_a_box_across_the_antimeridian_is_measured_the_short_way() -> None:
    zone = Circle(0.0, 179.95, 0.0)
    got = distance_to_box_m(zone, _box(-1, 1, -179.9, -179.8))
    assert got == pytest.approx(great_circle_m(0.0, 179.95, 0.0, -179.9), rel=1e-9)
    assert got is not None and got < 20_000


def test_a_centre_on_the_antimeridian_is_inside_a_box_from_minus_180() -> None:
    assert distance_to_box_m(Circle(0.0, 180.0, 0.0), _box(-1, 1, -180, -170)) == 0.0
    assert distance_to_box_m(Circle(0.0, -180.0, 0.0), _box(-1, 1, 170, 180)) == 0.0


def test_a_box_stored_the_long_way_round_holds_the_antimeridian() -> None:
    """The catalog's box of a feed across the antimeridian runs from its
    minimum longitude east to its maximum: nearly every longitude."""
    box = _box(-1, 1, -179.99, 179.99)
    assert distance_to_box_m(Circle(0.0, 179.98, 0.0), box) == 0.0
    assert distance_to_box_m(Circle(0.0, -179.98, 0.0), box) == 0.0
    # Only the gap between its ends is outside it.
    gap = distance_to_box_m(Circle(0.0, 179.995, 0.0), box)
    assert gap == pytest.approx(great_circle_m(0.0, 179.995, 0.0, 179.99), rel=1e-9)


def test_a_pole_inside_a_box_reaching_it_is_at_distance_zero() -> None:
    assert distance_to_box_m(Circle(90.0, 0.0, 0.0), _box(80, 90, 100, 110)) == 0.0


@pytest.mark.parametrize(
    "box",
    [
        pytest.param(None, id="none"),
        pytest.param(BoundingBox(), id="empty"),
        pytest.param(
            BoundingBox(minimum_latitude=0, maximum_latitude=1, minimum_longitude=0),
            id="incomplete",
        ),
        pytest.param(_box(1, 0, 0, 1), id="latitudes-inverted"),
        pytest.param(_box(0, 1, 1, 0), id="longitudes-inverted"),
        pytest.param(_box(0, math.inf, 0, 1), id="infinite"),
        pytest.param(_box(0, 1, math.nan, 1), id="nan"),
    ],
)
def test_no_box_has_no_distance(box: BoundingBox | None) -> None:
    assert distance_to_box_m(Circle(0.5, 0.5, 1e9), box) is None


_LATITUDES = st.floats(-90, 90)
_LONGITUDES = st.floats(-180, 180)


@st.composite
def _boxes(draw: st.DrawFn) -> BoundingBox:
    south, north = sorted((draw(_LATITUDES), draw(_LATITUDES)))
    west, east = sorted((draw(_LONGITUDES), draw(_LONGITUDES)))
    return _box(south, north, west, east)


def _edge_minimum(distance: Callable[[float], float], low: float, high: float) -> float:
    """The least distance along one edge: a dense sample, then refined.

    Along an edge (a meridian's arc or a parallel's) the distance has at
    most one interior minimum, so the least of the sample and its two
    neighbours bracket it, and a golden-section search there finds it.
    """
    steps = 400
    samples = [low + (high - low) * i / steps for i in range(steps + 1)]
    best = min(range(steps + 1), key=lambda i: distance(samples[i]))
    a, b = samples[max(best - 1, 0)], samples[min(best + 1, steps)]
    ratio = (math.sqrt(5) - 1) / 2
    for _ in range(80):
        c, d = b - ratio * (b - a), a + ratio * (b - a)
        if distance(c) < distance(d):
            b = d
        else:
            a = c
    return min(distance(samples[best]), distance((a + b) / 2))


def _reference_distance(zone: Circle, box: BoundingBox) -> float:
    """The least distance to the box: 0 inside, else to its nearest edge."""
    south, north = box.minimum_latitude or 0.0, box.maximum_latitude or 0.0
    west, east = box.minimum_longitude or 0.0, box.maximum_longitude or 0.0
    if south <= zone.latitude <= north and west <= zone.longitude <= east:
        return 0.0

    def at(lat: float, lon: float) -> float:
        return great_circle_m(zone.latitude, zone.longitude, lat, lon)

    return min(
        _edge_minimum(lambda lat: at(lat, west), south, north),
        _edge_minimum(lambda lat: at(lat, east), south, north),
        _edge_minimum(lambda lon: at(south, lon), west, east),
        _edge_minimum(lambda lon: at(north, lon), west, east),
    )


@given(latitude=_LATITUDES, longitude=_LONGITUDES, box=_boxes())
@settings(max_examples=300, deadline=None, derandomize=True)
def test_the_distance_is_the_least_to_any_point_of_the_box(
    latitude: float, longitude: float, box: BoundingBox
) -> None:
    zone = Circle(latitude, longitude, 0.0)
    got = distance_to_box_m(zone, box)
    assert got is not None
    assert abs(got - _reference_distance(zone, box)) < 1e-3


# -- Membership and order ----------------------------------------------------------


def test_a_feed_meeting_the_circles_box_but_not_the_circle_is_out() -> None:
    zone = Circle(0.0, 0.0, 10_000.0)
    corner = _Feed("mdb-1", _box(0.07, 0.2, 0.07, 0.2))  # corner 11.0 km away
    assert great_circle_m(0, 0, 0.07, 0.07) > zone.radius_m
    (padded,) = zone.bounding_boxes()
    assert padded.maximum_latitude is not None and padded.maximum_latitude > 0.07
    assert feeds_in(zone, [corner]) == []


def test_a_feed_whose_box_holds_the_whole_circle_is_in() -> None:
    zone = Circle(0.0, 0.0, 1000.0)
    around = _Feed("mdb-1", _box(-1, 1, -1, 1))
    assert feeds_in(zone, [around]) == [around]


def test_a_feed_reaching_into_the_circle_is_in() -> None:
    zone = Circle(0.0, 0.0, 10_000.0)
    edge = _Feed("mdb-1", _box(-1, 1, 0.08, 1))  # 8.9 km east
    assert feeds_in(zone, [edge]) == [edge]


def test_feeds_without_a_box_are_in_no_zone() -> None:
    zone = Circle(0.0, 0.0, 1e9)
    feeds = [
        _Feed("mdb-1", None),
        _Feed("mdb-2", BoundingBox()),
        _Feed("mdb-3", BoundingBox(minimum_latitude=-1, maximum_latitude=1)),
    ]
    assert feeds_in(zone, feeds) == []


def test_an_inverted_box_is_no_box() -> None:
    """The export's reader drops such a box; the API's feed with one is
    dropped alike, so both clients agree."""
    zone = Circle(0.0, 0.0, 100_000.0)
    feeds = [
        _Feed("mdb-1", _box(-0.5, 0.5, 0.5, -0.5)),
        _Feed("mdb-2", _box(0.5, -0.5, -0.5, 0.5)),
    ]
    assert feeds_in(zone, feeds) == []


@pytest.mark.parametrize(
    "zone",
    [
        pytest.param(Circle(0.0, 0.0, -1.0), id="negative-radius"),
        pytest.param(Circle(0.0, 0.0, math.nan), id="nan-radius"),
        pytest.param(Circle(math.nan, 0.0, 1e9), id="nan-centre"),
        pytest.param(Circle(95.0, 0.0, 100_000.0), id="off-the-globe"),
        pytest.param(Circle(-90.5, 0.0, math.inf), id="past-the-south-pole"),
        pytest.param(Circle(1e300, 0.0, 1e9), id="huge-latitude"),
    ],
)
def test_a_circle_holding_no_point_holds_no_feed(zone: Circle) -> None:
    assert zone.bounding_boxes() == []
    assert feeds_in(zone, [_Feed("mdb-1", _box(-90, 90, -180, 180))]) == []


def test_a_centre_past_a_pole_holds_no_feed_and_has_no_distance() -> None:
    """A centre past a pole is no place: no feed is in its zone, however
    near the pole, and no box has a distance from it."""
    zone = Circle(91.0, 0.0, 300_000.0)
    near_pole = _Feed("mdb-1", _box(87.5, 90.0, 175, 179))
    assert math.isnan(great_circle_m(91.0, 0.0, 88.0, 177.0))
    assert feeds_in(zone, [near_pole]) == []
    assert distance_to_box_m(zone, near_pole.bounding_box) is None


def test_a_feed_box_past_a_pole_is_read_to_the_pole() -> None:
    """Latitudes past a pole are no place: a box reaching past one is read
    as far as the pole, and one wholly past it is no box."""
    zone = Circle(89.0, 0.0, 200_000.0)
    reaching = _Feed("mdb-1", _box(89.5, 95.0, -10, 10))
    past = _Feed("mdb-2", _box(90.5, 95.0, -10, 10))
    whole = _Feed("mdb-3", _box(-95.0, 95.0, -200, 200))
    under = _Feed("mdb-4", _box(-95.0, -90.5, -10, 10))
    assert feeds_in(zone, [reaching, past, whole, under]) == [whole, reaching]
    assert distance_to_box_m(zone, reaching.bounding_box) == distance_to_box_m(
        zone, _box(89.5, 90.0, -10, 10)
    )
    assert distance_to_box_m(zone, past.bounding_box) is None
    assert distance_to_box_m(zone, under.bounding_box) is None
    assert distance_to_box_m(zone, whole.bounding_box) == 0.0


def test_a_box_past_180_degrees_is_out_as_the_catalogs_filter_has_it() -> None:
    """The API filters in the plane: a box at 187..188 degrees east meets
    none of the boxes asked about around -172.5, so neither client has it,
    though read modulo 360 it holds the centre."""
    zone = Circle(0.0, -172.5, 50_000.0)
    past = _Feed("mdb-1", _box(-0.5, 0.5, 187, 188))
    assert distance_to_box_m(zone, past.bounding_box) == 0.0
    assert feeds_in(zone, [past]) == []
    within = _Feed("mdb-2", _box(-0.5, 0.5, -173, -172))
    assert feeds_in(zone, [past, within]) == [within]


def test_feeds_are_nearest_first_then_by_id() -> None:
    zone = Circle(0.0, 0.0, 100_000.0)
    far_east = _Feed("mdb-1", _box(-1, 1, 0.5, 1))
    near_west = _Feed("mdb-9", _box(-1, 1, -1, -0.2))
    near_east = _Feed("mdb-3", _box(-1, 1, 0.2, 1))  # ties near_west exactly
    holding_b = _Feed("mdb-2", _box(-1, 1, -1, 1))
    holding_a = _Feed("mdb-10", _box(-0.1, 0.1, -0.1, 0.1))
    got = feeds_in(zone, [far_east, near_west, near_east, holding_b, holding_a])
    # Distance 0 first ("mdb-10" before "mdb-2" by code point), then the
    # exact tie by id, then the farther feed.
    assert got == [holding_a, holding_b, near_east, near_west, far_east]
    assert distance_to_box_m(zone, near_east.bounding_box) == distance_to_box_m(
        zone, near_west.bounding_box
    )


def test_a_feed_without_an_id_follows_those_with_one_at_its_distance() -> None:
    zone = Circle(0.0, 0.0, 100_000.0)
    nameless = _Feed(None, _box(-1, 1, -1, 1))
    named = _Feed("mdb-1", _box(-1, 1, -1, 1))
    assert feeds_in(zone, [nameless, named]) == [named, nameless]


def test_every_feed_in_is_within_the_radius() -> None:
    zone = Circle(10.0, 10.0, 50_000.0)
    feeds = [
        _Feed(f"mdb-{i}", _box(10 + i / 10, 11 + i / 10, 10 + i / 10, 11 + i / 10))
        for i in range(-10, 10)
    ]
    got = feeds_in(zone, feeds)
    assert got
    for feed in got:
        distance = distance_to_box_m(zone, feed.bounding_box)
        assert distance is not None and distance <= zone.radius_m
    left_out = [feed for feed in feeds if feed not in got]
    assert left_out
    for feed in left_out:
        distance = distance_to_box_m(zone, feed.bounding_box)
        assert distance is not None and distance > zone.radius_m


def test_across_the_antimeridian_both_sides_are_in() -> None:
    zone = Circle(0.0, 179.95, 20_000.0)
    west_side = _Feed("mdb-1", _box(-0.1, 0.1, 179.5, 179.9))  # 5.6 km
    east_side = _Feed("mdb-2", _box(-0.1, 0.1, -179.9, -179.8))  # 16.7 km
    too_far = _Feed("mdb-3", _box(-0.1, 0.1, -179.7, -179.6))  # 38.9 km
    assert feeds_in(zone, [too_far, east_side, west_side]) == [west_side, east_side]


def test_around_a_pole_feeds_across_it_are_in() -> None:
    zone = Circle(89.9, 0.0, 50_000.0)
    across = _Feed("mdb-1", _box(89.6, 89.7, 100, 110))  # 36.9 km
    in_box_not_circle = _Feed("mdb-2", _box(89.5, 89.52, 170, 175))  # 64 km
    assert feeds_in(zone, [in_box_not_circle, across]) == [across]
