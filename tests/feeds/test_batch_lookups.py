"""Snapshot id maps and the batch route lookup."""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncGenerator

import pytest

from aiomobilitydatabase.feeds import (
    ArrivalsQuery,
    MobilityFeedsClient,
    TripQuery,
)
from aiomobilitydatabase.feeds.static_index import StaticIndex
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import (
    build_frequencies_gtfs_zip_bytes,
    build_gtfs_zip_bytes,
)
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            yield opened
        finally:
            opened.close()


async def test_the_queries_read_the_snapshot_maps_not_the_index(
    handle: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    def rebuilt(_index: StaticIndex) -> dict[str, object]:
        raise AssertionError("an id map was rebuilt from the index")

    monkeypatch.setattr(StaticIndex, "stops_by_id", rebuilt)
    monkeypatch.setattr(StaticIndex, "routes_by_id", rebuilt)
    board = ArrivalsQuery(stop_ids=["S1"])
    await handle.get_arrivals([board])
    await handle.get_upcoming_trips([TripQuery("S1", "S2")])
    await handle.get_vehicles()
    await handle.get_scheduled_departures([board])


async def test_stops_by_id_holds_every_stop(handle: TransitFeedHandle) -> None:
    assert list(handle.stops_by_id) == [stop.id for stop in handle.stops]
    assert all(handle.stops_by_id[stop.id] is stop for stop in handle.stops)
    with pytest.raises(TypeError):
        handle.stops_by_id["X"] = handle.stops[0]  # type: ignore[index]


async def test_routes_by_id_holds_every_route(handle: TransitFeedHandle) -> None:
    assert list(handle.routes_by_id) == [route.id for route in handle.routes]
    assert all(handle.routes_by_id[route.id] is route for route in handle.routes)
    with pytest.raises(TypeError):
        handle.routes_by_id["X"] = handle.routes[0]  # type: ignore[index]


async def test_routes_serving_stops_is_the_union_each_once(
    handle: TransitFeedHandle,
) -> None:
    routes = await handle.get_routes_serving_stops(["S2", "S1", "S2"])
    assert [route.id for route in routes] == ["R1", "R2"]
    assert routes[0] is handle.routes_by_id["R1"]  # the snapshot's record
    assert await handle.get_routes_serving_stops(["S1"]) == (
        await handle.get_routes_serving("S1")
    )


async def test_routes_serving_stops_with_nothing_served(
    handle: TransitFeedHandle,
) -> None:
    assert await handle.get_routes_serving_stops([]) == []
    assert await handle.get_routes_serving_stops(["S3", "NOPE"]) == []


async def test_routes_serving_no_stop_read_nothing(
    handle: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An empty stop list matches nothing (the filter rule): ``[]`` with no
    read, not even the reader guard's."""

    def unread(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("the index was read")

    monkeypatch.setattr(handle, "_index_read", unread)
    monkeypatch.setattr(handle._guard, "reader", unread)
    assert await handle.get_routes_serving_stops([]) == []
    assert await handle.get_routes_serving_stops(()) == []


async def test_a_single_string_is_refused(handle: TransitFeedHandle) -> None:
    with pytest.raises(TypeError, match="stop_ids"):
        await handle.get_routes_serving_stops("S1")


async def test_routes_serving_stops_over_several_slices(
    handle: TransitFeedHandle,
) -> None:
    # One id per statement: R1 serves both S1 and S2, so two slices name it.
    handle._index._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 1)
    routes = await handle.get_routes_serving_stops(["S1", "S2"])
    assert [route.id for route in routes] == ["R1", "R2"]


async def test_the_maps_swap_with_a_refreshed_dataset(
    mock_api: MockApi, handle: TransitFeedHandle
) -> None:
    old_stops_by_id = handle.stops_by_id
    assert await handle.get_routes_serving_stops(["S3"]) == []
    # The new dataset adds a trip of R1 calling at S3.
    mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
    mock_api.get(
        STATIC_PATH,
        body=build_frequencies_gtfs_zip_bytes(),
        content_type="application/zip",
    )
    assert await handle.refresh_static() is True
    assert handle.stops_by_id is not old_stops_by_id
    assert all(handle.stops_by_id[stop.id] is stop for stop in handle.stops)
    assert all(handle.routes_by_id[route.id] is route for route in handle.routes)
    routes = await handle.get_routes_serving_stops(["S3"])
    assert routes == [handle.routes_by_id["R1"]]
    assert routes[0] is handle.routes_by_id["R1"]


def test_a_board_without_stop_ids_is_refused() -> None:
    """``stop_ids`` is required: None is a TypeError, as in 0.9.0, not an
    empty board (only an empty sequence matches nothing)."""
    with pytest.raises(
        TypeError, match=r"^stop_ids must be a sequence of ids, not None$"
    ):
        ArrivalsQuery(None)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="stop_ids"):
        ArrivalsQuery(stop_ids=None)  # type: ignore[arg-type]
    assert ArrivalsQuery([]).stop_ids == ()


async def test_routes_serving_no_stop_ids_is_refused(handle: TransitFeedHandle) -> None:
    with pytest.raises(TypeError, match="stop_ids"):
        await handle.get_routes_serving_stops(None)  # type: ignore[arg-type]
