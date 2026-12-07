"""stations_near and the grid behind stops_in."""

from __future__ import annotations

import io
import math
import zipfile
from collections.abc import AsyncGenerator
from fractions import Fraction

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase._geo import _BBOX_PAD_M, _BBOX_SAFETY, _M_PER_DEG_LAT
from aiomobilitydatabase.feeds import (
    Circle,
    MobilityFeedsClient,
    NearbyStation,
    StationGroup,
    great_circle_m,
    in_circle,
)
from aiomobilitydatabase.feeds.geo import PointGrid
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import _FILES, build_gtfs_zip_bytes
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"
# The fixture: S1 (34.05, -118.25), S2 (34.06, -118.24), S3 (34.07, -118.23)
# under station ST1 (34.0705, -118.2295).
AROUND_S1 = Circle(34.05, -118.25, 5000.0)

# Stops around (0, 0) appended to the fixture's, for GTFS's stop hierarchy:
# columns stop_id, stop_name, stop_lat, stop_lon, parent_station,
# location_type.
_HIERARCHY_ROWS = (
    # A station without coordinates of its own; its platform is inside.
    "STA,Station A,,,,1\n"
    "P1,Platform 1,0.0,0.001,STA,0\n"
    # An entrance, a generic node without coordinates and a boarding area
    # (location_type 2, 3, 4): never boarding stops of their own.
    "E1,Entrance,0.0,0.0005,STA,2\n"
    "N1,Node,,,STA,3\n"
    "B1,Boarding area,0.0,0.0001,P1,4\n"
    # A platform whose parent_station names no stop.
    "P2,Lonely platform,0.0,0.002,GHOST,0\n"
    # A parent_station cycle between two platforms: each chain ends at the
    # other (as StaticIndex.stops resolves it), never looping.
    "C1,Loop one,0.0,0.003,C2,0\n"
    "C2,Loop two,0.0,0.004,C1,0\n"
    # A station far outside the zone; its platform is inside.
    "FAR,Far Station,1.0,1.0,,1\n"
    "FP,Far platform,0.0,0.005,FAR,0\n"
    # Two parentless platforms the same distance either side of (0, 0), and
    # one station with two platforms the same distance: each pair named so
    # that name order differs from id order.
    "L2,East,0.0,-0.01,,0\n"
    "L1,West,0.0,0.01,,0\n"
    "TW,Twin,0.0,0.03,,1\n"
    "T2,Twin a,-0.02,0.0,TW,0\n"
    "T1,Twin b,0.02,0.0,TW,0\n"
)
AROUND_ORIGIN = Circle(0.0, 0.0, 5000.0)


def _hierarchy_zip_bytes() -> bytes:
    files = dict(_FILES)
    files["stops.txt"] = files["stops.txt"] + _HIERARCHY_ROWS
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            info = zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
            zf.writestr(info, content)
    return buf.getvalue()


async def _opened(
    mock_api: MockApi, body: bytes
) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(STATIC_PATH, body=body, content_type="application/zip")
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            yield opened
        finally:
            opened.close()


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    async for opened in _opened(mock_api, build_gtfs_zip_bytes()):
        yield opened


@pytest.fixture
async def hierarchy(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    async for opened in _opened(mock_api, _hierarchy_zip_bytes()):
        yield opened


async def test_stations_near_ranks_by_the_nearest_boarding_stop(
    handle: TransitFeedHandle,
) -> None:
    near = handle.stations_near(AROUND_S1)
    assert [item.station.id for item in near] == ["S1", "S2", "ST1"]
    assert [item.stop_id for item in near] == ["S1", "S2", "S3"]
    assert near[0].distance_m == 0.0
    assert near[1].distance_m == great_circle_m(34.05, -118.25, 34.06, -118.24)
    assert near[2].station == next(
        group for group in handle.stations_in(AROUND_S1) if group.id == "ST1"
    )
    assert all(isinstance(item, NearbyStation) for item in near)


async def test_stations_near_limit_and_radius(handle: TransitFeedHandle) -> None:
    assert [item.station.id for item in handle.stations_near(AROUND_S1, limit=2)] == [
        "S1",
        "S2",
    ]
    assert handle.stations_near(AROUND_S1, limit=0) == []
    tight = Circle(34.05, -118.25, 100.0)
    assert [item.station.id for item in handle.stations_near(tight)] == ["S1"]
    with pytest.raises(ValueError, match="limit"):
        handle.stations_near(AROUND_S1, limit=-1)


async def test_the_boundary_agrees_with_in_circle(handle: TransitFeedHandle) -> None:
    """A stop exactly at the radius is in; one ulp less of radius leaves it out."""
    to_s2 = great_circle_m(34.05, -118.25, 34.06, -118.24)
    edge = Circle(34.05, -118.25, to_s2)
    assert in_circle(edge, 34.06, -118.24)
    assert [(item.stop_id, item.distance_m) for item in handle.stations_near(edge)] == [
        ("S1", 0.0),
        ("S2", to_s2),
    ]
    short = Circle(34.05, -118.25, math.nextafter(to_s2, 0.0))
    assert not in_circle(short, 34.06, -118.24)
    assert [item.stop_id for item in handle.stations_near(short)] == ["S1"]


async def test_stations_near_follows_the_stop_hierarchy(
    hierarchy: TransitFeedHandle,
) -> None:
    near = hierarchy.stations_near(AROUND_ORIGIN)
    assert [(item.station.id, item.stop_id) for item in near] == [
        ("STA", "P1"),  # the station has no coordinates; its platform does
        ("GHOST", "P2"),  # a parent naming no stop still groups its platform
        ("C2", "C1"),  # a cycle: each platform's chain ends at the other
        ("C1", "C2"),
        ("FAR", "FP"),  # named after its station, outside the zone
        ("L1", "L1"),  # a tie between stations: by station id
        ("L2", "L2"),
        ("TW", "T1"),  # a tie inside a station: by stop id
    ]
    assert near[0].station == StationGroup("STA", "Station A", ("P1",))
    assert near[1].station == StationGroup("GHOST", "Lonely platform", ("P2",))
    assert near[4].station == StationGroup("FAR", "Far Station", ("FP",))
    assert near[5].distance_m == near[6].distance_m
    assert near[7].station.stop_ids == ("T2", "T1")
    # Membership and each station's record are stations_in's.
    by_id = {item.station.id: item.station for item in near}
    assert len(by_id) == len(near)
    assert by_id == {group.id: group for group in hierarchy.stations_in(AROUND_ORIGIN)}


async def test_stops_in_keeps_its_answer_and_order(handle: TransitFeedHandle) -> None:
    linear = [
        stop
        for stop in handle.stops
        if stop.latitude is not None
        and stop.longitude is not None
        and in_circle(AROUND_S1, stop.latitude, stop.longitude)
    ]
    assert handle.stops_in(AROUND_S1) == linear
    # stops' order: by name.
    assert [stop.id for stop in linear] == ["S3", "ST1", "S1", "S2"]


async def test_stops_in_with_the_hierarchy(hierarchy: TransitFeedHandle) -> None:
    """Stops without coordinates are in no zone; the others in stops' order."""
    linear = [
        stop
        for stop in hierarchy.stops
        if stop.latitude is not None
        and stop.longitude is not None
        and in_circle(AROUND_ORIGIN, stop.latitude, stop.longitude)
    ]
    assert hierarchy.stops_in(AROUND_ORIGIN) == linear
    assert {stop.id for stop in linear} == {
        "P1",
        "E1",
        "B1",
        "P2",
        "C1",
        "C2",
        "FP",
        "L1",
        "L2",
        "T1",
        "T2",
        "TW",
    }


@pytest.mark.parametrize(
    "zone",
    [
        Circle(math.nan, 0.0, 1000.0),
        Circle(0.0, 0.0, math.nan),
    ],
)
async def test_a_zone_that_is_not_finite_holds_no_stop(
    handle: TransitFeedHandle, zone: Circle
) -> None:
    assert handle.stops_in(zone) == [
        stop
        for stop in handle.stops
        if stop.latitude is not None
        and stop.longitude is not None
        and in_circle(zone, stop.latitude, stop.longitude)
    ]
    assert handle.stations_near(zone) == []


async def test_an_infinite_radius_holds_every_stop(handle: TransitFeedHandle) -> None:
    everywhere = Circle(0.0, 0.0, math.inf)
    assert handle.stops_in(everywhere) == list(handle.stops)
    assert [item.station.id for item in handle.stations_near(everywhere)] == [
        "ST1",
        "S2",
        "S1",
    ]


@pytest.mark.parametrize(
    "zone",
    [
        Circle(math.nan, 0.0, 1000.0),
        Circle(0.0, math.nan, 1000.0),
        Circle(0.0, math.inf, 1000.0),
        Circle(0.0, 0.0, math.nan),
        Circle(0.0, 0.0, math.inf),
    ],
)
def test_a_zone_that_is_not_finite_scans_everything(zone: Circle) -> None:
    assert PointGrid([(0.0, 0.0)]).candidates(zone) is None


def test_a_circle_holding_a_pole_scans_everything() -> None:
    grid = PointGrid([(89.9, 0.0), (0.0, 0.0)])
    assert grid.candidates(Circle(89.95, 10.0, 50_000.0)) is None


def test_a_large_circle_scans_everything() -> None:
    grid = PointGrid([(0.0, 0.0)])
    assert grid.candidates(Circle(0.0, 0.0, 1_000_000.0)) is None


def test_a_small_circle_reads_only_its_cells() -> None:
    far = [(float(lat), float(lon)) for lat in range(-60, 61, 10) for lon in (-90, 90)]
    grid = PointGrid([*far, (0.0, 0.0), (0.0, 0.001)])
    assert grid.candidates(Circle(0.0, 0.0, 500.0)) == [len(far), len(far) + 1]


def test_a_circle_across_the_antimeridian_reads_both_sides() -> None:
    far = [(float(lat), float(lon)) for lat in range(-60, 61, 10) for lon in (-90, 90)]
    grid = PointGrid([*far, (0.0, 179.9999), (0.0, -179.9999), (0.0, 0.0)])
    assert grid.candidates(Circle(0.0, 180.0, 100.0)) == [len(far), len(far) + 1]


def test_a_point_on_a_cell_boundary_at_the_box_edge_is_a_candidate() -> None:
    # A box whose bottom edge sits a hair under a cell boundary (row 2000
    # starts at latitude 10.0), with a point just inside the circle there.
    padded = 100.0 * _BBOX_SAFETY + _BBOX_PAD_M
    latitude = 10.0 + padded / _M_PER_DEG_LAT - 1e-9
    zone = Circle(latitude, 20.0, 100.0)
    inside = (latitude - 100.0 / _M_PER_DEG_LAT + 1e-7, 20.0)
    assert in_circle(zone, *inside)
    on_boundary = (10.0, 20.0)  # the cell boundary itself, outside the circle
    assert not in_circle(zone, *on_boundary)
    far = [(float(lat), float(lon)) for lat in range(-60, 61, 10) for lon in (-90, 90)]
    grid = PointGrid([inside, on_boundary, *far])
    candidates = grid.candidates(zone)
    assert candidates is not None
    assert 0 in candidates


@pytest.mark.parametrize("longitude", [179.9995, 180.0, 190.0, -170.0005, 539.9995])
def test_a_centre_past_or_near_180_finds_points_across_the_antimeridian(
    longitude: float,
) -> None:
    """A centre given as 190 is -170: its stops near -170 are candidates,
    as are stops on the other side of the antimeridian from a centre near
    180."""
    zone = Circle(0.0, longitude, 200.0)
    wrapped = (longitude + 180.0) % 360.0 - 180.0
    near = [(0.0, wrapped + offset) for offset in (-0.001, 0.0, 0.001)]
    near = [(lat, (lon + 180.0) % 360.0 - 180.0) for lat, lon in near]
    far = [(float(lat), float(lon)) for lat in range(-60, 61, 10) for lon in (-90, 90)]
    points = [*far, *near]
    candidates = PointGrid(points).candidates(zone)
    assert candidates is not None
    held = [i for i, point in enumerate(points) if in_circle(zone, *point)]
    assert held == [len(far), len(far) + 1, len(far) + 2]
    assert set(held) <= set(candidates)


def _equivalent(longitude: float) -> float:
    """The longitude in [-180, 180) naming the same meridian, exactly."""
    turn = Fraction(longitude) % 360
    return float(turn if turn < 180 else turn - 360)


# Far past 180, where a float's spacing (2**-7 degrees at 3.6e13, 2 degrees
# at 1.1e16) dwarfs a metre: each names an in-range meridian exactly.
_FAR_LONGITUDES = [
    3.6e13,
    3.6e13 + 45.5,
    1.1e16,
    -1.1e16,
    360.0 * 30_555_555_555_555 + 120.0,
]


@pytest.mark.parametrize("longitude", _FAR_LONGITUDES)
@pytest.mark.parametrize("radius", [0.0, 50.0, 5_000.0])
def test_a_centre_far_past_180_holds_what_its_in_range_equivalent_does(
    longitude: float, radius: float
) -> None:
    """The circle is its in-range equivalent's: in_circle and the grid hold
    the same points as for that circle, its own centre included."""
    equivalent = _equivalent(longitude)
    zone = Circle(10.0, longitude, radius)
    same = Circle(10.0, equivalent, radius)
    assert great_circle_m(10.0, longitude, 10.0, equivalent) == 0.0
    step = max(radius, 1.0) / _M_PER_DEG_LAT / 10  # across and around it
    offsets = range(-30, 31, 3)
    near = [(10.0 + i * step, equivalent + j * step) for i in offsets for j in offsets]
    far = [
        (float(lat), float(lon))
        for lat in range(-60, 61, 10)
        for lon in range(-170, 171, 20)
    ]
    points = [*far, *near]
    candidates = PointGrid(points).candidates(zone)
    assert candidates is not None
    held = [i for i, point in enumerate(points) if in_circle(zone, *point)]
    assert held == [i for i, point in enumerate(points) if in_circle(same, *point)]
    assert len(far) + near.index((10.0, equivalent)) in held
    assert set(held) <= set(candidates)


@pytest.mark.parametrize("longitude", _FAR_LONGITUDES)
def test_a_point_far_past_180_is_a_candidate_of_a_circle_holding_it(
    longitude: float,
) -> None:
    """A point's longitude far past 180 is wrapped onto its column exactly,
    as the circle's centre is."""
    zone = Circle(10.0, _equivalent(longitude), 50.0)
    far = [
        (float(lat), float(lon))
        for lat in range(-60, 61, 10)
        for lon in range(-170, 171, 20)
    ]
    points = [*far, (10.0, longitude)]
    assert in_circle(zone, 10.0, longitude)
    candidates = PointGrid(points).candidates(zone)
    assert candidates is not None
    assert len(far) in candidates


_latitudes = st.one_of(
    st.floats(-100.0, 100.0), st.sampled_from([math.nan, math.inf, -90.0, 90.0])
)
# No infinite longitude: in_circle (the oracle) can't measure one, and no
# stop holds one (the build refuses coordinates past 180).
_longitudes = st.one_of(
    st.floats(-400.0, 400.0), st.sampled_from([math.nan, -180.0, 180.0])
)


@settings(max_examples=300, deadline=None)
@given(
    points=st.lists(st.tuples(_latitudes, _longitudes), max_size=60),
    latitude=st.floats(-90.0, 90.0),
    longitude=st.floats(-200.0, 200.0),
    radius=st.floats(0.0, 3_000_000.0),
)
def test_grid_candidates_hold_every_point_in_the_circle(
    points: list[tuple[float, float]], latitude: float, longitude: float, radius: float
) -> None:
    zone = Circle(latitude, longitude, radius)
    candidates = PointGrid(points).candidates(zone)
    if candidates is not None:
        assert candidates == sorted(set(candidates))
    pool = range(len(points)) if candidates is None else candidates
    assert [i for i in pool if in_circle(zone, *points[i])] == [
        i for i, point in enumerate(points) if in_circle(zone, *point)
    ]


@settings(max_examples=200, deadline=None)
@given(
    latitude=st.floats(-80.0, 80.0),
    longitude=st.floats(-180.0, 180.0),
    offsets=st.lists(
        st.tuples(st.floats(-0.2, 0.2), st.floats(-0.2, 0.2)), min_size=1, max_size=40
    ),
    radius=st.floats(0.0, 20_000.0),
)
def test_grid_candidates_near_the_centre(
    latitude: float,
    longitude: float,
    offsets: list[tuple[float, float]],
    radius: float,
) -> None:
    """Points close to the centre, so many land inside: the grid misses none."""
    points = [(latitude + dlat, longitude + dlon) for dlat, dlon in offsets]
    zone = Circle(latitude, longitude, radius)
    candidates = PointGrid(points).candidates(zone)
    pool = range(len(points)) if candidates is None else candidates
    assert [i for i in pool if in_circle(zone, *points[i])] == [
        i for i, point in enumerate(points) if in_circle(zone, *point)
    ]
