"""stations_near, stations_nearest and the grid behind them and stops_in."""

from __future__ import annotations

import io
import math
import zipfile
from collections.abc import AsyncGenerator
from fractions import Fraction
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase._geo import (
    _BBOX_PAD_M,
    _BBOX_SAFETY,
    _EARTH_RADIUS_M,
    _M_PER_DEG_LAT,
    _wrapped_longitude,
)
from aiomobilitydatabase.feeds import (
    Circle,
    MobilityFeedsClient,
    NearbyStation,
    StationGroup,
    great_circle_m,
    in_circle,
)
from aiomobilitydatabase.feeds.geo import (
    _GRID_CELL_DEG,
    _GRID_COLUMNS,
    _GRID_ROWS,
    PointGrid,
    _beyond_m,
    _grid_column,
    _grid_row,
)
from aiomobilitydatabase.feeds.models import Stop, StopLocationType
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _Snapshot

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


def _hierarchy_zip_bytes(extra: str = "") -> bytes:
    files = dict(_FILES)
    files["stops.txt"] = files["stops.txt"] + _HIERARCHY_ROWS + extra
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
        Circle(0.0, math.inf, 1000.0),
        Circle(0.0, -math.inf, math.inf),
        Circle(math.nan, 0.0, math.inf),
        Circle(math.inf, 0.0, math.inf),
        Circle(-math.inf, 0.0, 1000.0),
        Circle(0.0, math.nan, math.inf),
    ],
)
async def test_a_zone_that_is_not_finite_holds_no_stop(
    handle: TransitFeedHandle, zone: Circle
) -> None:
    """A centre that isn't finite, or no radius, holds nothing -- however
    large the radius (in_circle decides, as bounding_boxes gives none)."""
    assert handle.stops_in(zone) == [
        stop
        for stop in handle.stops
        if stop.latitude is not None
        and stop.longitude is not None
        and in_circle(zone, stop.latitude, stop.longitude)
    ]
    assert handle.stops_in(zone) == []
    assert handle.stations_in(zone) == []
    assert handle.stations_near(zone) == []
    assert handle.stations_near(zone, limit=2) == []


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
        Circle(-math.inf, 0.0, math.inf),
        Circle(0.0, 0.0, math.nan),
        Circle(0.0, 0.0, -1.0),
        Circle(0.0, 0.0, -math.inf),
    ],
)
def test_a_zone_describing_no_circle_has_no_candidates(zone: Circle) -> None:
    """It holds nothing (in_circle), so there is nothing to scan."""
    assert PointGrid([(0.0, 0.0)]).candidates(zone) == []
    assert not in_circle(zone, 0.0, 0.0)
    assert zone.bounding_boxes() == []


def test_an_infinite_radius_scans_everything() -> None:
    assert PointGrid([(0.0, 0.0)]).candidates(Circle(0.0, 0.0, math.inf)) is None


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
    st.floats(-100.0, 100.0),
    st.sampled_from([math.nan, math.inf, -math.inf, -90.0, 90.0]),
)
# Every non-finite value too: in_circle (the oracle) holds no such point, as
# the grid puts it in no cell (no stop holds one: the build refuses it).
_longitudes = st.one_of(
    st.floats(-400.0, 400.0),
    st.sampled_from([math.nan, math.inf, -math.inf, -180.0, 180.0]),
)
_not_finite = st.sampled_from([math.nan, math.inf, -math.inf])


@settings(max_examples=300, deadline=None)
@given(
    points=st.lists(st.tuples(_latitudes, _longitudes), max_size=60),
    latitude=st.floats(-90.0, 90.0) | _not_finite,
    longitude=st.floats(-200.0, 200.0) | _not_finite,
    radius=st.floats(0.0, 3_000_000.0) | st.just(math.inf),
)
def test_grid_candidates_hold_every_point_in_the_circle(
    points: list[tuple[float, float]], latitude: float, longitude: float, radius: float
) -> None:
    zone = Circle(latitude, longitude, radius)
    if not (math.isfinite(latitude) and math.isfinite(longitude)):
        assert not any(in_circle(zone, *point) for point in points)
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


# -- stations_nearest: the nearest stations, with no radius ---------------------

EVERYWHERE = math.inf  # a radius holding the whole globe about any centre


def _whole_globe(
    handle: TransitFeedHandle, latitude: float, longitude: float, limit: int | None
) -> list[NearbyStation]:
    """The oracle: stations_near over a circle holding every stop."""
    return handle.stations_near(Circle(latitude, longitude, EVERYWHERE), limit=limit)


@pytest.mark.parametrize(
    ("latitude", "longitude"),
    [
        (34.05, -118.25),  # at S1
        (34.0705, -118.2295),  # at the station ST1's own coordinates
        (-34.05, 61.75),  # the antipode of S1
        (90.0, 0.0),
        (-90.0, 123.0),
        (0.0, 180.0),
        (0.0, -180.0),
    ],
)
@pytest.mark.parametrize("limit", [None, 0, 1, 2, 3, 10])
async def test_stations_nearest_is_stations_near_over_the_globe(
    handle: TransitFeedHandle, latitude: float, longitude: float, limit: int | None
) -> None:
    assert handle.stations_nearest(latitude, longitude, limit=limit) == _whole_globe(
        handle, latitude, longitude, limit
    )


async def test_stations_nearest_ranks_by_the_nearest_boarding_stop(
    handle: TransitFeedHandle,
) -> None:
    near = handle.stations_nearest(34.05, -118.25, limit=2)
    assert [(item.station.id, item.stop_id) for item in near] == [
        ("S1", "S1"),
        ("S2", "S2"),
    ]
    assert near[1].distance_m == great_circle_m(34.05, -118.25, 34.06, -118.24)
    # Far beyond the fixture's stops, every station is still found, in order.
    assert [item.station.id for item in handle.stations_nearest(-34.05, 61.75)] == [
        item.station.id for item in _whole_globe(handle, -34.05, 61.75, None)
    ]


async def test_stations_nearest_follows_the_stop_hierarchy(
    hierarchy: TransitFeedHandle,
) -> None:
    for limit in (None, 1, 4, 8, 9):
        assert hierarchy.stations_nearest(0.0, 0.0, limit=limit) == _whole_globe(
            hierarchy, 0.0, 0.0, limit
        )
    near = hierarchy.stations_nearest(0.0, 0.0, limit=8)
    # The ties as stations_near breaks them: between stations by station id,
    # inside a station by stop id.
    assert [(item.station.id, item.stop_id) for item in near[5:]] == [
        ("L1", "L1"),
        ("L2", "L2"),
        ("TW", "T1"),
    ]
    assert near[7].station == StationGroup("TW", "Twin", ("T2", "T1"))


@pytest.fixture
async def unlocated(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    """The hierarchy, with a platform of Station A that has no coordinates."""
    async for opened in _opened(
        mock_api, _hierarchy_zip_bytes("P3,Platform 3,,,STA,0\n")
    ):
        yield opened


async def test_each_station_holds_its_boarding_stops_with_coordinates(
    unlocated: TransitFeedHandle,
) -> None:
    """Every one, read or not, as the whole-globe circle holds; not one
    without coordinates, which is in no zone (the whole station has it)."""
    far = unlocated.stations_nearest(0.0, 0.0, limit=9)
    assert far == _whole_globe(unlocated, 0.0, 0.0, 9)
    by_id = {item.station.id: item.station for item in far}
    assert by_id["STA"] == StationGroup("STA", "Station A", ("P1",))
    assert unlocated.stations_by_id["STA"].stop_ids == ("P1", "P3")
    # A station's stops farther than its nearest are held too.
    assert by_id["TW"].stop_ids == unlocated.stations_by_id["TW"].stop_ids


async def test_stations_nearest_arguments(handle: TransitFeedHandle) -> None:
    assert handle.stations_nearest(34.05, -118.25, limit=0) == []
    with pytest.raises(ValueError, match="limit"):
        handle.stations_nearest(34.05, -118.25, limit=-1)
    with pytest.raises(ValueError, match="limit"):
        handle.stations_nearest(math.nan, 0.0, limit=-1)
    for latitude in (90.000001, -91.0, 1e300):
        with pytest.raises(ValueError, match="latitude"):
            handle.stations_nearest(latitude, 0.0)
        with pytest.raises(ValueError, match="latitude"):
            handle.stations_nearest(latitude, 0.0, limit=0)


@pytest.mark.parametrize(
    ("latitude", "longitude"),
    [
        (math.nan, 0.0),
        (0.0, math.nan),
        (math.inf, 0.0),
        (-math.inf, 0.0),
        (0.0, math.inf),
        (0.0, -math.inf),
    ],
)
async def test_a_centre_that_is_not_finite_is_near_no_station(
    handle: TransitFeedHandle, latitude: float, longitude: float
) -> None:
    """As a circle about it holds no stop, however large (in_circle)."""
    assert handle.stations_nearest(latitude, longitude) == []
    assert handle.stations_nearest(latitude, longitude, limit=3) == []
    assert _whole_globe(handle, latitude, longitude, None) == []


@pytest.mark.parametrize("longitude", [*_FAR_LONGITUDES, 241.75, -478.25])
async def test_a_longitude_past_180_is_its_meridian(
    handle: TransitFeedHandle, longitude: float
) -> None:
    equivalent = _equivalent(longitude)
    assert handle.stations_nearest(34.05, longitude) == handle.stations_nearest(
        34.05, equivalent
    )
    assert handle.stations_nearest(34.05, longitude) == _whole_globe(
        handle, 34.05, longitude, None
    )


async def test_stations_nearest_measures_only_the_stops_around_it(
    hierarchy: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Near its answer, it measures the stops there, not the fixture's far
    stops (around Los Angeles)."""
    measured: list[tuple[float, float]] = []

    def counting(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        measured.append((lat2, lon2))
        return great_circle_m(lat1, lon1, lat2, lon2)

    monkeypatch.setattr("aiomobilitydatabase.feeds.transit.great_circle_m", counting)
    near = hierarchy.stations_nearest(0.0, 0.0, limit=3)
    assert [item.station.id for item in near] == ["STA", "GHOST", "C2"]
    assert measured
    assert all(abs(lat) < 1.0 and abs(lon) < 1.0 for lat, lon in measured)


def _stop(
    index: int,
    position: tuple[float, float] | None,
    parent: str | None,
    kind: StopLocationType,
    name: str | None,
) -> Stop:
    latitude, longitude = position if position is not None else (None, None)
    return Stop(
        f"s{index}",
        name,
        latitude,
        longitude,
        parent,
        kind,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )


def _detached(stops: list[Stop]) -> TransitFeedHandle:
    """A handle over a snapshot of ``stops`` alone, read as the index would."""
    index = SimpleNamespace(
        stops=lambda: stops,
        routes=list,
        agencies=list,
        feed_info=lambda: None,
        flex_locations=list,
        location_groups=list,
        booking_rules=list,
    )
    handle = TransitFeedHandle.__new__(TransitFeedHandle)
    handle._snapshot = _Snapshot.of(index)  # type: ignore[arg-type]
    return handle


def _on_globe(latitude: float, longitude: float) -> tuple[float, float]:
    """A stop's coordinates as the build keeps them: within the globe."""
    return min(max(latitude, -90.0), 90.0), _equivalent(longitude)


# Centres anywhere, and at the poles and the antimeridian especially.
_centre_latitudes = st.one_of(
    st.floats(-90.0, 90.0),
    st.floats(89.0, 90.0),
    st.floats(-90.0, -89.0),
    st.sampled_from([-90.0, 90.0, 0.0, 45.0, 89.975]),
)
_centre_longitudes = st.one_of(
    st.floats(-540.0, 540.0),
    st.floats(179.0, 180.0),
    st.floats(-180.0, -179.0),
    st.sampled_from([-180.0, 180.0, 0.0, 179.975]),
)


@st.composite
def _feeds(
    draw: st.DrawFn,
) -> tuple[float, float, list[Stop]]:
    """A centre and stops around it at every scale, on cell edges, far away
    and at its antipode; some sharing a place (ties), some without one."""
    latitude, longitude = draw(_centre_latitudes), draw(_centre_longitudes)
    scale = draw(st.sampled_from([0.001, 0.05, 0.5, 5.0, 60.0]))
    nearby = st.tuples(st.floats(-scale, scale), st.floats(-scale, scale)).map(
        lambda offset: _on_globe(latitude + offset[0], longitude + offset[1])
    )
    edges = st.tuples(st.integers(-4, 4), st.integers(-4, 4)).map(
        lambda cells: _on_globe(
            round(latitude / 0.05 + cells[0]) * 0.05,
            round(longitude / 0.05 + cells[1]) * 0.05,
        )
    )
    anywhere = st.tuples(st.floats(-90.0, 90.0), st.floats(-180.0, 180.0))
    antipode = st.just(_on_globe(-latitude, longitude + 180.0))
    places = draw(
        st.lists(st.one_of(nearby, edges, anywhere, antipode), min_size=1, max_size=8)
    )
    position = st.one_of(st.sampled_from(places), st.none())
    rows = draw(
        st.lists(
            st.tuples(
                position,
                st.one_of(st.none(), st.sampled_from(["p0", "p1", "p2"])),
                st.sampled_from(
                    [StopLocationType.STOP] * 3 + [StopLocationType.ENTRANCE_EXIT]
                ),
                st.sampled_from(["Main St", "Elm", None]),
            ),
            max_size=40,
        )
    )
    stops = [_stop(i, *row) for i, row in enumerate(rows)]
    # Parent stations, with a place or without one.
    stops += [
        Stop(
            parent,
            f"Station {parent}",
            *(draw(position) or (None, None)),
            None,
            StopLocationType.STATION,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        for parent in ("p0", "p1", "p2")
    ]
    return latitude, longitude, stops


@settings(max_examples=400, deadline=None)
@given(feed=_feeds(), limit=st.one_of(st.none(), st.integers(0, 12)))
def test_stations_nearest_is_stations_near_over_the_globe_anywhere(
    feed: tuple[float, float, list[Stop]], limit: int | None
) -> None:
    latitude, longitude, stops = feed
    handle = _detached(stops)
    assert handle.stations_nearest(latitude, longitude, limit=limit) == _whole_globe(
        handle, latitude, longitude, limit
    )


# -- PointGrid.widening -----------------------------------------------------------


def _batches(
    grid: PointGrid, latitude: float, longitude: float
) -> list[tuple[list[int], float]]:
    return list(grid.widening(latitude, longitude))


def _check_widening(
    points: list[tuple[float, float]], latitude: float, longitude: float
) -> None:
    """Every point with a place is yielded once, each farther than every
    bound before it; one past a pole first; the last bound infinite."""
    batches = _batches(PointGrid(points), latitude, longitude)
    assert batches[-1][1] == math.inf
    assert all(bound < math.inf for _batch, bound in batches[:-1])
    flat = [position for batch, _bound in batches for position in batch]
    assert sorted(flat) == [
        i
        for i, (lat, lon) in enumerate(points)
        if math.isfinite(lat) and math.isfinite(lon)
    ]
    off_globe = [
        i
        for i, (lat, lon) in enumerate(points)
        if math.isfinite(lon) and 90 < abs(lat) < math.inf
    ]
    assert set(off_globe) <= set(batches[0][0])
    for step, (_batch, bound) in enumerate(batches):
        for later, _ in batches[step + 1 :]:
            for position in later:
                assert great_circle_m(latitude, longitude, *points[position]) > bound


@settings(max_examples=300, deadline=None)
@given(
    points=st.lists(st.tuples(_latitudes, _longitudes), max_size=60),
    latitude=_centre_latitudes,
    longitude=_centre_longitudes,
)
def test_widening_yields_every_point_beyond_each_bound(
    points: list[tuple[float, float]], latitude: float, longitude: float
) -> None:
    _check_widening(points, latitude, longitude)


@settings(max_examples=300, deadline=None)
@given(
    latitude=_centre_latitudes,
    longitude=_centre_longitudes,
    scale=st.sampled_from([0.01, 0.1, 1.0, 10.0]),
    offsets=st.lists(
        st.tuples(st.floats(-1.0, 1.0), st.floats(-1.0, 1.0)), max_size=40
    ),
)
def test_widening_near_the_centre(
    latitude: float,
    longitude: float,
    scale: float,
    offsets: list[tuple[float, float]],
) -> None:
    """Points close around the centre, where the bounds are tight."""
    points = [
        _on_globe(latitude + dlat * scale, longitude + dlon * scale)
        for dlat, dlon in offsets
    ]
    _check_widening(points, latitude, longitude)


def test_widening_reads_only_the_cells_around_its_centre() -> None:
    far = [(float(lat), float(lon)) for lat in range(-60, 61, 10) for lon in (-90, 90)]
    grid = PointGrid([*far, (10.0, 20.0), (10.001, 20.0)])
    batch, bound = next(grid.widening(10.0, 20.0))
    assert sorted(batch) == [len(far), len(far) + 1]
    # Its bound is past the near points (and short of the far ones).
    assert great_circle_m(10.0, 20.0, 10.001, 20.0) < bound < 1_000_000.0


def test_widening_wraps_every_column_at_a_pole() -> None:
    """At the pole every column is a few metres away: the first batch has
    them all, whatever their longitude."""
    points = [(89.999, float(lon)) for lon in range(-180, 180, 30)]
    batch, _bound = next(PointGrid(points).widening(90.0, 0.0))
    assert sorted(batch) == list(range(len(points)))


def test_widening_across_the_antimeridian() -> None:
    far = [(float(lat), 0.0) for lat in range(-60, 61, 10)]
    grid = PointGrid([*far, (0.0, -179.9999), (0.0, 179.9999)])
    batch, _bound = next(grid.widening(0.0, 180.0))
    assert sorted(batch) == [len(far), len(far) + 1]


def test_widening_of_an_empty_grid_ends_at_once_or_soon() -> None:
    batches = _batches(PointGrid([]), 0.0, 0.0)
    assert all(batch == [] for batch, _bound in batches)
    assert batches[-1][1] == math.inf


@pytest.mark.parametrize(
    ("latitude", "longitude", "match"),
    [
        (math.nan, 0.0, "finite"),
        (0.0, math.inf, "finite"),
        (90.5, 0.0, "latitude"),
        (-1e300, 0.0, "latitude"),
    ],
)
def test_widening_needs_a_place(latitude: float, longitude: float, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        PointGrid([(0.0, 0.0)]).widening(latitude, longitude)


def _foot(latitude: float, longitude: float, meridian: float) -> float:
    """The latitude of the meridian's nearest point to the centre.

    The foot of the perpendicular from the centre, ``atan2(sin lat, cos lat
    cos g)`` for a meridian ``g`` away, when that is on the meridian's half
    (``cos g >= 0``); else the nearer pole.
    """
    g = math.radians(abs(_equivalent(meridian - longitude)))
    phi = math.radians(latitude)
    if math.cos(g) < 0:
        return math.copysign(90.0, latitude)
    foot = math.degrees(math.atan2(math.sin(phi), math.cos(phi) * math.cos(g)))
    return min(max(foot, -90.0), 90.0)


@settings(max_examples=1000, deadline=None)
@given(
    data=st.data(),
    latitude=_centre_latitudes,
    longitude=_centre_longitudes.map(_wrapped_longitude),
    rows=st.tuples(
        st.one_of(st.integers(0, 8), st.integers(0, 3600)),
        st.one_of(st.integers(0, 8), st.integers(0, 3600)),
    ),
    half=st.one_of(st.none(), st.integers(0, 8), st.integers(0, 3599)),
)
def test_the_bound_is_short_of_every_point_outside_the_block(
    data: st.DataObject,
    latitude: float,
    longitude: float,
    rows: tuple[int, int],
    half: int | None,
) -> None:
    """Whatever block of cells widening has read, around the centre, a
    point in a cell outside it is farther than the bound: the derivation
    alone, at the block's edges and corners, near the poles and across the
    antimeridian -- and at each side's nearest point to the centre, on the
    centre's meridian for a row side, at the foot of the perpendicular (or
    the pole) for a column side."""
    row, column = _grid_row(latitude), _grid_column(longitude)
    south, north = max(0, row - rows[0]), min(_GRID_ROWS - 1, row + rows[1])
    if half is not None and 2 * half + 1 >= _GRID_COLUMNS:
        half = None
    bound = _beyond_m(latitude, longitude, south, north, half)
    start = column - (0 if half is None else half)
    latitudes = [
        latitude,
        south * _GRID_CELL_DEG - 90.0,
        (north + 1) * _GRID_CELL_DEG - 90.0,
    ]
    longitudes = [longitude, start * _GRID_CELL_DEG - 180.0]
    if half is not None:
        longitudes.append((column + half + 1) * _GRID_CELL_DEG - 180.0)
        latitudes += [_foot(latitude, longitude, edge) for edge in longitudes[1:]]
    near_edge = st.floats(-0.2, 0.2) | st.sampled_from([0.0, -1e-12, 1e-12])
    point_latitudes = st.floats(-90.0, 90.0) | st.builds(
        lambda edge, delta: min(max(edge + delta, -90.0), 90.0),
        st.sampled_from(latitudes),
        near_edge,
    )
    point_longitudes = st.floats(-180.0, 180.0) | st.builds(
        lambda edge, delta: _equivalent(edge + delta),
        st.sampled_from(longitudes),
        near_edge,
    )
    points = data.draw(
        st.lists(st.tuples(point_latitudes, point_longitudes), max_size=30)
    )
    for point in [*points, (90.0, longitude + 180.0), (-90.0, 0.0)]:
        point_row, point_column = _grid_row(point[0]), _grid_column(point[1])
        apart = (point_column - column) % _GRID_COLUMNS
        outside = not south <= point_row <= north or (
            half is not None and min(apart, _GRID_COLUMNS - apart) > half
        )
        if outside:
            assert great_circle_m(latitude, longitude, *point) > bound


def _lattice(
    latitude: float, longitude: float, rows: int, columns: int | None
) -> list[tuple[float, float]]:
    """A point at the middle of every cell ``rows`` rows and ``columns``
    columns (None: every column) either side of the centre's."""
    row, column = _grid_row(latitude), _grid_column(longitude)
    spread = range(_GRID_COLUMNS) if columns is None else range(-columns, columns + 1)
    return [
        (
            (row + i + 0.5) * _GRID_CELL_DEG - 90.0,
            ((column + j) % _GRID_COLUMNS + 0.5) * _GRID_CELL_DEG - 180.0,
        )
        for i in range(-rows, rows + 1)
        if 0 <= row + i < _GRID_ROWS
        for j in spread
    ]


@pytest.mark.parametrize(
    ("latitude", "longitude", "rows", "columns"),
    [
        (0.0, 0.0, 12, 40),
        (10.001, 20.001, 12, 40),
        (10.049, 20.049, 12, 40),
        (59.97, -0.02, 12, 80),
        (0.02, 179.98, 12, 40),
        (0.0, -180.0, 12, 40),
        (-45.0, 180.0, 12, 60),
        # Where the columns grow to every one, in steps, and at the poles.
        (89.5, 10.0, 2, None),
        (-89.7, -179.99, 2, None),
        (90.0, 0.0, 3, None),
        (-90.0, 77.0, 3, None),
    ],
)
def test_widening_yields_every_cell_of_a_lattice(
    latitude: float, longitude: float, rows: int, columns: int | None
) -> None:
    """A point in every cell around the centre: none is skipped or read
    twice as the rows and columns grow, and each is beyond every bound
    before it."""
    _check_widening(_lattice(latitude, longitude, rows, columns), latitude, longitude)


def test_stations_nearest_reads_past_a_far_corner_of_the_first_block() -> None:
    """The first block read holds a station in its far corner, but a nearer
    one is just past its edge: enough stations is not enough, the bound
    decides."""
    corner = _stop(0, (10.099, 20.149), None, StopLocationType.STOP, "Corner")
    past = _stop(1, (10.101, 20.001), None, StopLocationType.STOP, "Past")
    handle = _detached([corner, past])
    batches = _batches(PointGrid([(10.099, 20.149), (10.101, 20.001)]), 10.001, 20.001)
    assert batches[0][0] == [0]  # the corner first, alone
    near = handle.stations_nearest(10.001, 20.001, limit=1)
    assert [item.station.id for item in near] == ["s1"]
    assert near == _whole_globe(handle, 10.001, 20.001, 1)


def test_the_bound_past_a_quarter_turn_is_the_pole() -> None:
    """Columns more than 90 degrees either way: a point outside them is no
    nearer than a pole (a path to it crosses a meridian past 90 degrees,
    whose nearest point is the pole) -- tighter than the meridian's own
    great circle, which bends back toward the centre."""
    everywhere_north_south = (0, _GRID_ROWS - 1)
    bound = _beyond_m(0.0, 0.025, *everywhere_north_south, 2000)  # 100 degrees
    assert bound == pytest.approx(_EARTH_RADIUS_M * math.pi / 2, abs=0.02)
    bound = _beyond_m(60.0, 0.025, *everywhere_north_south, 2000)
    assert bound == pytest.approx(_EARTH_RADIUS_M * math.radians(30.0), abs=0.02)


def test_a_station_holds_its_platforms_left_unread() -> None:
    """A station found near the point holds its far platform too, though
    the search never read it: what the whole-globe circle holds."""
    near = _stop(0, (0.0, 0.001), "p0", StopLocationType.STOP, "Near")
    far = _stop(1, (40.0, 40.0), "p0", StopLocationType.STOP, "Far")
    station = Stop(
        "p0",
        "Station",
        None,
        None,
        None,
        StopLocationType.STATION,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )
    handle = _detached([near, far, station])
    batch, bound = next(PointGrid([(0.0, 0.001), (40.0, 40.0)]).widening(0.0, 0.0))
    assert batch == [0]
    assert great_circle_m(0.0, 0.0, 0.0, 0.001) < bound  # it stops there
    [item] = handle.stations_nearest(0.0, 0.0, limit=1)
    assert item.station == StationGroup("p0", "Station", ("s0", "s1"))
    assert item.stop_id == "s0"
    assert [item] == _whole_globe(handle, 0.0, 0.0, 1)


@pytest.mark.parametrize(
    ("latitude", "longitude", "rows", "half"),
    [
        # The centre near either side of its column: each column gap least.
        (0.0, 0.04, (8, 8), 0),
        (0.0, 0.01, (8, 8), 0),
        (60.0, 0.04, (8, 8), 1),
        (-60.0, -179.99, (8, 8), 2),
        (89.9, 179.96, (2, 0), 30),
        # The centre near either side of its row: each row gap least.
        (10.049, 20.0, (1, 1), 40),
        (10.001, 20.0, (1, 1), 40),
    ],
)
def test_the_bound_is_short_of_the_cells_just_past_each_side(
    latitude: float, longitude: float, rows: tuple[int, int], half: int
) -> None:
    """Just past each side of the block, at its nearest point to the centre
    -- on the centre's meridian for a row side, at the foot of the
    perpendicular for a column side -- a point is farther than the bound,
    whichever side is nearest; so is one on the centre's parallel."""
    row, column = _grid_row(latitude), _grid_column(longitude)
    south, north = row - rows[0], row + rows[1]
    bound = _beyond_m(latitude, longitude, south, north, half)
    past = 1e-7  # degrees: a centimetre, into the next cell
    west = _equivalent((column - half) * _GRID_CELL_DEG - 180.0 - past)
    east = _equivalent((column + half + 1) * _GRID_CELL_DEG - 180.0 + past)
    outside = [
        (south * _GRID_CELL_DEG - 90.0 - past, longitude),
        ((north + 1) * _GRID_CELL_DEG - 90.0 + past, longitude),
        (_foot(latitude, longitude, west), west),
        (_foot(latitude, longitude, east), east),
        (latitude, west),
        (latitude, east),
    ]
    for point in outside:
        point_row, point_column = _grid_row(point[0]), _grid_column(point[1])
        apart = (point_column - column) % _GRID_COLUMNS
        assert (
            not south <= point_row <= north or min(apart, _GRID_COLUMNS - apart) > half
        )
        assert great_circle_m(latitude, longitude, *point) > bound
