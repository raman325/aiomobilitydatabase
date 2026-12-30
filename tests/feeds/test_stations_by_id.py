"""stations_by_id: every station with all its boarding stops, by id."""

from __future__ import annotations

import io
import zipfile
from collections.abc import AsyncGenerator
from types import MappingProxyType

import pytest

from aiomobilitydatabase.feeds import (
    Circle,
    MobilityFeedsClient,
    StationGroup,
    group_stations,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import _FILES, build_gtfs_zip_bytes
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"

# Stops around (0, 0) appended to the fixture's: columns stop_id, stop_name,
# stop_lat, stop_lon, parent_station, location_type. The fixture's own
# stops are near (34.05, -118.25), far outside AROUND_ORIGIN.
_ROWS = (
    # A station with one platform inside AROUND_ORIGIN and one far outside.
    "WS,Whole Station,,,,1\n"
    "W1,Whole near,0.0,0.001,WS,0\n"
    "W2,Whole far,0.0,0.5,WS,0\n"
    # An entrance: never a boarding stop.
    "WE,Whole entrance,0.0,0.0005,WS,2\n"
    # A parent naming no stop: the group takes its first platform's name in
    # the dataset's order (stops are read by name), "Ghost far", outside.
    "G2,Ghost far,0.0,0.6,GHOSTW,0\n"
    "G1,Ghost near,0.0,0.002,GHOSTW,0\n"
    # Same-named platforms, far away, out of id order in the file.
    "TS,Twin Station,,,,1\n"
    "T2,Twin,10.0,10.0,TS,0\n"
    "T1,Twin,10.0,10.001,TS,0\n"
    # Unrelated platforms whose parent_station is whitespace only: no parent.
    "B1,Blank one,0.0,0.003,  ,0\n"
    "B2,Blank two,10.0,10.002,  ,0\n"
)
AROUND_ORIGIN = Circle(0.0, 0.0, 5000.0)


def _zip_bytes() -> bytes:
    files = dict(_FILES)
    files["stops.txt"] = files["stops.txt"] + _ROWS
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            info = zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
            zf.writestr(info, content)
    return buf.getvalue()


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(STATIC_PATH, body=_zip_bytes(), content_type="application/zip")
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            yield opened
        finally:
            opened.close()


async def test_every_station_with_all_its_boarding_stops(
    handle: TransitFeedHandle,
) -> None:
    stations = handle.stations_by_id
    assert stations["WS"] == StationGroup("WS", "Whole Station", ("W2", "W1"))
    assert stations["GHOSTW"] == StationGroup("GHOSTW", "Ghost far", ("G2", "G1"))
    # The fixture's station and parentless stops are there too; entrances
    # and the station rows themselves are not.
    assert stations["ST1"].stop_ids == ("S3",)
    assert "WE" not in stations
    assert all(stop_id not in stations for stop_id in ("W1", "W2", "G1", "G2"))


async def test_a_blank_parent_station_is_no_parent(
    handle: TransitFeedHandle,
) -> None:
    """A whitespace-only parent_station cell is an empty one: each such
    platform is a station of its own, not merged with the others under
    the id "  "."""
    stops = {stop.id: stop for stop in handle.stops}
    assert stops["B1"].parent_station is None
    assert stops["B2"].parent_station is None
    stations = handle.stations_by_id
    assert stations["B1"] == StationGroup("B1", "Blank one", ("B1",))
    assert stations["B2"] == StationGroup("B2", "Blank two", ("B2",))
    assert "  " not in stations


async def test_is_group_stations_over_every_stop_in_its_order(
    handle: TransitFeedHandle,
) -> None:
    whole = group_stations(handle.stops)
    assert list(handle.stations_by_id.values()) == whole
    assert list(handle.stations_by_id) == [station.id for station in whole]


async def test_same_named_stops_come_by_id(handle: TransitFeedHandle) -> None:
    """Stops are read by name, then id: same-named platforms are in id
    order, whatever the file's."""
    twins = [stop.id for stop in handle.stops if stop.name == "Twin"]
    assert twins == ["T1", "T2"]
    assert handle.stations_by_id["TS"].stop_ids == ("T1", "T2")


async def test_is_read_only_and_one_map_per_dataset(handle: TransitFeedHandle) -> None:
    assert isinstance(handle.stations_by_id, MappingProxyType)
    assert handle.stations_by_id is handle.stations_by_id
    with pytest.raises(TypeError):
        handle.stations_by_id["X"] = StationGroup("X", "X", ())  # type: ignore[index]


async def test_a_zone_station_is_whole_by_its_id(handle: TransitFeedHandle) -> None:
    """stations_in keeps the boarding stops inside; the map has them all."""
    inside = {station.id: station for station in handle.stations_in(AROUND_ORIGIN)}
    assert inside["WS"].stop_ids == ("W1",)
    assert handle.stations_by_id["WS"].stop_ids == ("W2", "W1")
    near = {item.station.id: item for item in handle.stations_near(AROUND_ORIGIN)}
    assert near["WS"].station == inside["WS"]
    assert handle.stations_by_id[near["WS"].station.id].stop_ids == ("W2", "W1")


async def test_a_zone_station_has_the_whole_stations_name(
    handle: TransitFeedHandle,
) -> None:
    """The name doesn't depend on which platforms the zone holds."""
    for station in handle.stations_in(AROUND_ORIGIN):
        assert station.name == handle.stations_by_id[station.id].name
    inside = {station.id: station for station in handle.stations_in(AROUND_ORIGIN)}
    assert inside["GHOSTW"] == StationGroup("GHOSTW", "Ghost far", ("G1",))
    for item in handle.stations_near(AROUND_ORIGIN):
        assert item.station.name == handle.stations_by_id[item.station.id].name


async def test_swaps_with_the_dataset(mock_api: MockApi) -> None:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(STATIC_PATH, body=_zip_bytes(), content_type="application/zip")
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            before = handle.stations_by_id
            assert "WS" in before
            mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
            mock_api.get(
                STATIC_PATH,
                body=build_gtfs_zip_bytes(),
                content_type="application/zip",
            )
            assert await handle.refresh_static() is True
            assert "WS" not in handle.stations_by_id
            assert "WS" in before  # a map read before the refresh is kept
        finally:
            handle.close()
