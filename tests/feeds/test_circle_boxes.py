"""Circle.bounding_boxes: catalog filter boxes that cover a circle."""

from __future__ import annotations

import math

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase import BoundingBox, BoundingFilterMethod
from aiomobilitydatabase.feeds import Circle, in_circle
from aiomobilitydatabase.feeds._bounds import Box, matches


def _contains(box: BoundingBox, latitude: float, longitude: float) -> bool:
    assert box.minimum_latitude is not None and box.maximum_latitude is not None
    assert box.minimum_longitude is not None and box.maximum_longitude is not None
    return (
        box.minimum_latitude <= latitude <= box.maximum_latitude
        and box.minimum_longitude <= longitude <= box.maximum_longitude
    )


def _well_formed(box: BoundingBox) -> bool:
    """Every bound set and finite, each minimum at most its maximum, in range."""
    bounds = (
        box.minimum_latitude,
        box.maximum_latitude,
        box.minimum_longitude,
        box.maximum_longitude,
    )
    if not all(bound is not None and math.isfinite(bound) for bound in bounds):
        return False
    south, north, west, east = (float(bound or 0.0) for bound in bounds)
    return -90.0 <= south <= north <= 90.0 and -180.0 <= west <= east <= 180.0


def test_a_small_circle_has_one_box_around_it() -> None:
    (box,) = Circle(34.05, -118.25, 5000.0).bounding_boxes()
    assert box.minimum_latitude == pytest.approx(34.05 - 0.04542, abs=1e-4)
    assert box.maximum_latitude == pytest.approx(34.05 + 0.04542, abs=1e-4)
    assert box.minimum_longitude is not None and box.maximum_longitude is not None
    assert box.minimum_longitude < -118.25 < box.maximum_longitude


def test_a_circle_across_the_antimeridian_is_split() -> None:
    west, east = Circle(0.0, 179.99, 5000.0).bounding_boxes()
    assert west.maximum_longitude == 180.0
    assert east.minimum_longitude == -180.0
    assert east.maximum_longitude is not None and east.maximum_longitude < -179.9


def test_a_circle_across_the_antimeridian_from_the_west_is_split() -> None:
    west, east = Circle(0.0, -179.99, 5000.0).bounding_boxes()
    assert west.minimum_longitude is not None and west.minimum_longitude > 179.9
    assert west.maximum_longitude == 180.0
    assert east.minimum_longitude == -180.0


def test_a_centre_on_the_antimeridian_is_split() -> None:
    # Just below -180 wraps to +180 exactly (the float modulo rounds up).
    boxes = Circle(0.0, -180.00000000000003, 1000.0).bounding_boxes()
    assert [(b.minimum_longitude, b.maximum_longitude) for b in boxes] == [
        (pytest.approx(179.991, abs=1e-3), 180.0),
        (-180.0, pytest.approx(-179.991, abs=1e-3)),
    ]


def test_a_circle_holding_a_pole_spans_every_longitude() -> None:
    (box,) = Circle(89.99, 0.0, 5000.0).bounding_boxes()
    assert box.maximum_latitude == 90.0
    assert (box.minimum_longitude, box.maximum_longitude) == (-180.0, 180.0)


def test_a_circle_holding_the_south_pole_spans_every_longitude() -> None:
    (box,) = Circle(-89.99, 120.0, 5000.0).bounding_boxes()
    assert box.minimum_latitude == -90.0
    assert (box.minimum_longitude, box.maximum_longitude) == (-180.0, 180.0)


def test_a_circle_on_a_pole_with_no_radius_spans_every_longitude() -> None:
    (box,) = Circle(90.0, 45.0, 0.0).bounding_boxes()
    assert box.maximum_latitude == 90.0
    assert box.minimum_latitude is not None and box.minimum_latitude < 90.0
    assert (box.minimum_longitude, box.maximum_longitude) == (-180.0, 180.0)


def test_a_circle_with_no_radius_still_has_a_box_around_its_centre() -> None:
    (box,) = Circle(10.0, 20.0, 0.0).bounding_boxes()
    assert box.minimum_latitude is not None and box.maximum_latitude is not None
    assert box.minimum_longitude is not None and box.maximum_longitude is not None
    assert box.minimum_latitude < 10.0 < box.maximum_latitude
    assert box.minimum_longitude < 20.0 < box.maximum_longitude


@pytest.mark.parametrize("radius", [20_037_509.0, 1e12, math.inf])
def test_a_circle_past_half_the_earth_is_the_whole_globe(radius: float) -> None:
    assert Circle(12.0, 34.0, radius).bounding_boxes() == [
        BoundingBox(
            minimum_latitude=-90.0,
            maximum_latitude=90.0,
            minimum_longitude=-180.0,
            maximum_longitude=180.0,
        )
    ]


def test_the_centre_s_longitude_is_normalized() -> None:
    (box,) = Circle(0.0, 200.0, 1000.0).bounding_boxes()
    assert box.minimum_longitude is not None and box.maximum_longitude is not None
    assert box.minimum_longitude < -160.0 < box.maximum_longitude


@pytest.mark.parametrize(
    ("longitude", "equivalent"),
    [
        # 1.1e11 turns: spaced 8 degrees apart, where adding a half turn
        # before the modulo would round the centre off its meridian.
        (360.0 * 111_111_111_111_112, 0.0),
        (360.0 * 111_111_111_111_112 + 120.0, 120.0),
        (-360.0 * 111_111_111_111_112 - 40.0, -40.0),
    ],
)
def test_a_centre_far_past_180_has_its_in_range_equivalent_s_boxes(
    longitude: float, equivalent: float
) -> None:
    zone = Circle(10.0, longitude, 1000.0)
    assert zone.bounding_boxes() == Circle(10.0, equivalent, 1000.0).bounding_boxes()


@pytest.mark.parametrize(
    "zone",
    [
        Circle(math.nan, 0.0, 1000.0),
        Circle(math.inf, 0.0, 1000.0),
        Circle(0.0, math.nan, 1000.0),
        Circle(0.0, -math.inf, 1000.0),
        Circle(0.0, 0.0, math.nan),
        Circle(0.0, 0.0, -1000.0),
        Circle(0.0, 0.0, -math.inf),
    ],
)
def test_a_circle_that_holds_no_point_has_no_box(zone: Circle) -> None:
    assert zone.bounding_boxes() == []


@pytest.mark.parametrize(
    ("zone", "place"),
    [
        (Circle(100.0, 0.0, 1000.0), Circle(80.0, 180.0, 1000.0)),
        (Circle(-100.0, 10.0, 1000.0), Circle(-80.0, -170.0, 1000.0)),
        (Circle(90.0001, 0.0, 5.0), Circle(89.9999, 180.0, 5.0)),
        (Circle(370.0, 20.0, 1000.0), Circle(10.0, 20.0, 1000.0)),
        (Circle(9e306, 0.0, 1000.0), Circle(56.0, 0.0, 1000.0)),
    ],
)
def test_a_centre_past_a_pole_has_the_boxes_of_its_place(
    zone: Circle, place: Circle
) -> None:
    """Past a pole, a centre is the point over it, as in_circle and
    great_circle_m read it: so are its boxes."""
    assert zone.bounding_boxes() == place.bounding_boxes()
    assert zone.bounding_boxes()


def test_a_centre_past_a_pole_keeps_the_points_it_holds() -> None:
    # in_circle holds (89.99, 7.0) for this centre: so must a box.
    zone = Circle(91.0, 0.0, 300_000.0)
    assert in_circle(zone, 89.99, 7.0)
    assert any(_contains(box, 89.99, 7.0) for box in zone.bounding_boxes())


def _destination(
    zone: Circle, bearing_deg: float, distance_m: float
) -> tuple[float, float]:
    """Return the point ``distance_m`` from the centre along ``bearing_deg``."""
    phi1, lambda1 = math.radians(zone.latitude), math.radians(zone.longitude)
    theta, delta = math.radians(bearing_deg), distance_m / 6_371_000.0
    phi2 = math.asin(
        math.sin(phi1) * math.cos(delta)
        + math.cos(phi1) * math.sin(delta) * math.cos(theta)
    )
    lambda2 = lambda1 + math.atan2(
        math.sin(theta) * math.sin(delta) * math.cos(phi1),
        math.cos(delta) - math.sin(phi1) * math.sin(phi2),
    )
    longitude = (math.degrees(lambda2) + 180.0) % 360.0 - 180.0
    return math.degrees(phi2), longitude


@pytest.mark.parametrize(
    "zone",
    [
        Circle(80.0, 0.0, 500_000.0),
        Circle(-70.0, 179.0, 1_500_000.0),
        Circle(60.0, -179.5, 300_000.0),
        Circle(45.0, 90.0, 4_000_000.0),
        Circle(0.0, 0.0, 9_000_000.0),
    ],
)
def test_the_circle_s_edge_is_in_a_box(zone: Circle) -> None:
    """Even the cap's poleward bulge, past the radius over its parallel."""
    boxes = zone.bounding_boxes()
    for tenth in range(3600):
        latitude, longitude = _destination(zone, tenth / 10, zone.radius_m * 0.9999)
        assert in_circle(zone, latitude, longitude)
        assert any(_contains(box, latitude, longitude) for box in boxes)


_LATITUDES = st.floats(-90.0, 90.0)
_LONGITUDES = st.floats(-360.0, 360.0)


@settings(max_examples=300, deadline=None)
@given(
    latitude=_LATITUDES,
    longitude=_LONGITUDES,
    radius=st.floats(0.0, 300_000.0),
    du=st.floats(-1.0, 1.0),
    dv=st.floats(-1.0, 1.0),
)
def test_every_point_in_the_circle_is_in_a_box(
    latitude: float, longitude: float, radius: float, du: float, dv: float
) -> None:
    zone = Circle(latitude, longitude, radius)
    point_lat = min(90.0, max(-90.0, latitude + 3.0 * du))
    point_lon = longitude + 3.0 * dv
    if not in_circle(zone, point_lat, point_lon):
        return
    normalized = (point_lon + 180.0) % 360.0 - 180.0
    assert any(_contains(box, point_lat, normalized) for box in zone.bounding_boxes())


@settings(max_examples=300, deadline=None)
@given(
    latitude=_LATITUDES,
    longitude=_LONGITUDES,
    radius=st.floats(0.0, 21_000_000.0),
    point_lat=_LATITUDES,
    point_lon=st.floats(-180.0, 180.0),
)
def test_every_point_of_a_large_circle_is_in_a_box(
    latitude: float, longitude: float, radius: float, point_lat: float, point_lon: float
) -> None:
    zone = Circle(latitude, longitude, radius)
    boxes = zone.bounding_boxes()
    assert 1 <= len(boxes) <= 2
    assert all(_well_formed(box) for box in boxes)
    if in_circle(zone, point_lat, point_lon):
        assert any(_contains(box, point_lat, point_lon) for box in boxes)


def _query(box: BoundingBox) -> Box:
    assert box.minimum_latitude is not None and box.maximum_latitude is not None
    assert box.minimum_longitude is not None and box.maximum_longitude is not None
    return Box(
        box.minimum_latitude,
        box.maximum_latitude,
        box.minimum_longitude,
        box.maximum_longitude,
    )


@settings(max_examples=300, deadline=None)
@given(
    latitude=_LATITUDES,
    longitude=_LONGITUDES,
    radius=st.floats(0.0, 300_000.0),
    offset=st.tuples(st.floats(-1.0, 1.0), st.floats(-1.0, 1.0)),
    reach=st.tuples(*[st.floats(0.0001, 20.0)] * 4),
)
def test_a_feed_box_meeting_the_circle_passes_a_documented_filter(
    latitude: float,
    longitude: float,
    radius: float,
    offset: tuple[float, float],
    reach: tuple[float, float, float, float],
) -> None:
    """A feed whose box holds a point of the circle is found, as documented.

    By the API's ``partially_enclosed`` or ``completely_enclosed`` filter
    on one of the boxes: ``partially_enclosed`` alone misses a feed box the
    query box covers, ``completely_enclosed`` alone one crossing its edge.
    """
    zone = Circle(latitude, longitude, radius)
    du, dv = offset
    point_lat = min(90.0, max(-90.0, latitude + 3.0 * du))
    point_lon = (longitude + 3.0 * dv + 180.0) % 360.0 - 180.0
    if not in_circle(zone, point_lat, point_lon):
        return
    south, north, west, east = reach
    feed = Box(
        max(-90.0, point_lat - south),
        min(90.0, point_lat + north),
        max(-180.0, point_lon - west),
        min(180.0, point_lon + east),
    )
    assert any(
        matches(method, feed, _query(box))
        for box in zone.bounding_boxes()
        for method in (
            BoundingFilterMethod.PARTIALLY_ENCLOSED,
            BoundingFilterMethod.COMPLETELY_ENCLOSED,
        )
    )
