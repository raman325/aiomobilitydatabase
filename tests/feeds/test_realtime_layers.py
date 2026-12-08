"""What a handle can fetch: layers, key layers, per-source errors, refresh_realtime."""

from __future__ import annotations

import asyncio
import copy
import inspect
import sqlite3
from collections.abc import Awaitable, Callable
from datetime import date
from typing import Any

import pytest
from aiohttp import web

from aiomobilitydatabase import Circle, EntityType
from aiomobilitydatabase.feeds import (
    AlertsQuery,
    ArrivalsQuery,
    FeedClosedError,
    MobilityFeedsClient,
    SourceConnectionError,
    TripQuery,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import (
    ALERTS,
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    TRIP_UPDATES_T1_DELAYED,
    VEHICLE_POSITIONS,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.test_realtime_errors import (
    PB,
    SA_PATH,
    STATIC_PATH,
    TU_PATH,
    VP_PATH,
    WINDOW,
    _handle,
)
from tests.mock_server import MockApi

ZIP_PATH = "/hosted/mdb-100.zip"
ALL = frozenset(
    {EntityType.TRIP_UPDATES, EntityType.VEHICLE_POSITIONS, EntityType.SERVICE_ALERTS}
)


def _sibling(feed_id: str, types: list[str], auth: int) -> dict[str, Any]:
    payload = copy.deepcopy(GTFS_RT_FEED)
    payload.update(id=feed_id, entity_types=types)
    payload["source_info"] = {
        **payload["source_info"],
        "producer_url": f"__MOCK__/rt/{feed_id}",
        "authentication_type": auth,
    }
    return payload


async def _catalog_handle(
    mock_api: MockApi,
    client: MobilityFeedsClient,
    *siblings: dict[str, Any],
    api_key: str | None = None,
    skip: bool = False,
) -> TransitFeedHandle:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
        payload=[with_base(feed, base) for feed in siblings],
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")
    return await client.get_transit_feed(
        "mdb-100", api_key=api_key, skip_failed_realtime=skip
    )


@pytest.mark.parametrize("api_key", [None, "secret"])
async def test_a_keyed_sibling_s_layers_take_the_key_whether_or_not_one_is_set(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, api_key: str | None
) -> None:
    handle = await _catalog_handle(
        mock_api, feeds_client, GTFS_RT_FEED, api_key=api_key
    )
    try:
        assert handle.realtime_layers == ALL
        assert handle.api_key_layers == ALL
    finally:
        handle.close()


async def test_only_keyed_siblings_layers_take_the_key(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _catalog_handle(
        mock_api,
        feeds_client,
        _sibling("mdb-201", ["sa"], auth=0),
        _sibling("mdb-202", ["tu"], auth=2),
    )
    try:
        assert handle.realtime_layers == {
            EntityType.SERVICE_ALERTS,
            EntityType.TRIP_UPDATES,
        }
        assert handle.api_key_layers == {EntityType.TRIP_UPDATES}
    finally:
        handle.close()


async def test_a_layer_takes_the_key_when_any_of_its_siblings_does(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _catalog_handle(
        mock_api,
        feeds_client,
        _sibling("mdb-201", ["tu", "sa"], auth=0),
        _sibling("mdb-202", ["vp", "tu"], auth=1),
    )
    try:
        assert handle.realtime_layers == ALL
        assert handle.api_key_layers == {
            EntityType.TRIP_UPDATES,
            EntityType.VEHICLE_POSITIONS,
        }
    finally:
        handle.close()


async def test_a_handle_without_realtime_has_no_layers(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _catalog_handle(mock_api, feeds_client)
    try:
        assert handle.realtime_layers == frozenset()
        assert handle.api_key_layers == frozenset()
    finally:
        handle.close()


async def test_direct_urls_have_their_declared_layers_and_take_no_key(
    mock_api: MockApi,
) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True, vehicles=True)
        try:
            assert handle.realtime_layers == {
                EntityType.TRIP_UPDATES,
                EntityType.VEHICLE_POSITIONS,
            }
            assert handle.api_key_layers == frozenset()
        finally:
            handle.close()


def _paths(mock_api: MockApi, path: str) -> int:
    return sum(request.path == path for request in mock_api.requests)


async def test_refresh_realtime_fetches_every_layer_and_records_each_source(
    mock_api: MockApi,
) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True, vehicles=True)
        try:
            assert dict(handle.realtime_source_errors) == {
                mock_api.url(TU_PATH): None,
                mock_api.url(VP_PATH): None,
            }
            mock_api.get(TU_PATH, status=500)
            mock_api.get(VP_PATH, body=VEHICLE_POSITIONS, content_type=PB)
            errors = await handle.refresh_realtime()
            assert errors == handle.realtime_errors
            assert isinstance(errors[EntityType.TRIP_UPDATES], SourceConnectionError)
            assert errors[EntityType.VEHICLE_POSITIONS] is None
            by_source = handle.realtime_source_errors
            assert isinstance(by_source[mock_api.url(TU_PATH)], SourceConnectionError)
            assert by_source[mock_api.url(VP_PATH)] is None
            assert by_source[mock_api.url(TU_PATH)].__traceback__ is None
        finally:
            handle.close()


async def test_refresh_realtime_raises_without_skip_failed_realtime(
    mock_api: MockApi,
) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=False)
        try:
            mock_api.get(TU_PATH, status=500)
            with pytest.raises(SourceConnectionError):
                await handle.refresh_realtime()
            assert isinstance(
                handle.realtime_source_errors[mock_api.url(TU_PATH)],
                SourceConnectionError,
            )
            assert isinstance(
                handle.realtime_errors[EntityType.TRIP_UPDATES], SourceConnectionError
            )
        finally:
            handle.close()


async def test_refresh_realtime_fetches_a_combined_feed_once(mock_api: MockApi) -> None:
    combined = "/direct/rt/combined"
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[mock_api.url(combined)],
            vehicle_positions_urls=[mock_api.url(combined)],
        )
        try:
            mock_api.get(combined, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
            errors = await handle.refresh_realtime()
            assert set(errors.values()) == {None}
            assert _paths(mock_api, combined) == 1
        finally:
            handle.close()


async def test_a_fresh_source_costs_refresh_realtime_no_request(
    mock_api: MockApi,
) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True)
        try:
            mock_api.get(
                TU_PATH,
                body=TRIP_UPDATES_T1_DELAYED,
                content_type=PB,
                headers={"Cache-Control": "max-age=60"},
            )
            await handle.refresh_realtime()
            await handle.refresh_realtime()
            assert _paths(mock_api, TU_PATH) == 1
        finally:
            handle.close()


async def test_realtime_source_errors_is_read_only(mock_api: MockApi) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True)
        try:
            with pytest.raises(TypeError):
                handle.realtime_source_errors["x"] = None  # type: ignore[index]
        finally:
            handle.close()


async def test_siblings_sharing_a_url_are_each_recorded(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """One request answers for both: its failure, then its success."""
    first = _sibling("mdb-201", ["tu"], auth=0)
    second = _sibling("mdb-202", ["vp"], auth=0)
    second["source_info"]["producer_url"] = first["source_info"]["producer_url"]
    handle = await _catalog_handle(mock_api, feeds_client, first, second, skip=True)
    try:
        mock_api.get("/rt/mdb-201", status=500)
        await handle.refresh_realtime()
        assert all(
            isinstance(error, SourceConnectionError)
            for error in handle.realtime_source_errors.values()
        )
        mock_api.get("/rt/mdb-201", body=VEHICLE_POSITIONS, content_type=PB)
        assert set((await handle.refresh_realtime()).values()) == {None}
        assert dict(handle.realtime_source_errors) == {
            "mdb-201": None,
            "mdb-202": None,
        }
        assert _paths(mock_api, "/rt/mdb-201") == 2
    finally:
        handle.close()


async def test_refresh_realtime_on_a_closed_handle_sends_nothing(
    mock_api: MockApi,
) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=False, vehicles=True)
        handle.close()
        errors = await handle.refresh_realtime()
        assert set(errors.values()) == {None}
        assert set(handle.realtime_source_errors.values()) == {None}
        assert _paths(mock_api, TU_PATH) == _paths(mock_api, VP_PATH) == 0


async def test_a_close_during_refresh_realtime_stops_it_and_records_nothing(
    mock_api: MockApi,
) -> None:
    """A failure landing after the close is neither raised nor recorded,
    and no later layer is fetched."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(status=500)

    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=False, vehicles=True)
        mock_api.get(TU_PATH, respond=respond)
        refresh = asyncio.ensure_future(handle.refresh_realtime())
        async with asyncio.timeout(10):
            await reached.wait()
        handle.close()
        release.set()
        async with asyncio.timeout(10):
            errors = await refresh
        assert set(errors.values()) == {None}
        assert set(handle.realtime_errors.values()) == {None}
        assert set(handle.realtime_source_errors.values()) == {None}
        assert _paths(mock_api, VP_PATH) == 0


async def test_only_fetched_siblings_have_a_source_record(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    unfetched = _sibling("mdb-202", ["vp"], auth=0)
    unfetched["source_info"]["producer_url"] = None
    handle = await _catalog_handle(
        mock_api, feeds_client, _sibling("mdb-201", ["tu"], auth=0), unfetched
    )
    try:
        assert dict(handle.realtime_source_errors) == {"mdb-201": None}
    finally:
        handle.close()


async def test_realtime_source_errors_is_a_copy(mock_api: MockApi) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True)
        try:
            before = handle.realtime_source_errors
            mock_api.get(TU_PATH, status=500)
            await handle.refresh_realtime()
            assert before[mock_api.url(TU_PATH)] is None
            assert handle.realtime_source_errors[mock_api.url(TU_PATH)] is not None
        finally:
            handle.close()


@pytest.mark.parametrize("client_too", [False, True])
async def test_a_close_while_refresh_realtime_waits_for_a_query_s_fetch_sends_nothing(
    mock_api: MockApi, client_too: bool
) -> None:
    """A refresh waiting for another query's fetch of the same URL (the
    cache runs one per URL at a time) sends nothing once the handle closed,
    and raises nothing -- the client's own session closed too included."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(status=500)  # stores nothing: the refresh must ask

    client = MobilityFeedsClient()
    try:
        handle = await _handle(mock_api, client, skip=True)
        mock_api.get(TU_PATH, respond=respond)
        # A query's fetch (as an ArrivalsQuery makes), holding the URL.
        query = asyncio.ensure_future(
            handle._fetch_entity_messages(EntityType.TRIP_UPDATES)
        )
        async with asyncio.timeout(10):
            await reached.wait()
        refresh = asyncio.ensure_future(handle.refresh_realtime())
        lock = handle._rt_cache._locks[mock_api.url(TU_PATH)]
        async with asyncio.timeout(10):
            while not getattr(lock, "_waiters", None):  # noqa: ASYNC110
                await asyncio.sleep(0)  # the refresh now waits for the query
        handle.close()
        if client_too:
            await client.close()  # the client owns its session: it is gone
        release.set()
        async with asyncio.timeout(10):
            await asyncio.gather(query, return_exceptions=True)
            await refresh  # raises nothing
        assert _paths(mock_api, TU_PATH) == 1  # the query's only
        if client_too:
            assert client._session is None  # no session opened after the close
    finally:
        await client.close()


async def test_a_close_mid_layer_keeps_the_layer_s_earlier_failure_recorded(
    mock_api: MockApi,
) -> None:
    """A source that failed before the close is in realtime_source_errors;
    its layer's realtime_errors entry agrees."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(status=500)

    second = "/rt/second.pb"
    async with MobilityFeedsClient() as client:
        mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
        mock_api.get(
            STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
        )
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[mock_api.url(TU_PATH), mock_api.url(second)],
            skip_failed_realtime=True,
        )
        mock_api.get(TU_PATH, status=500)
        mock_api.get(second, respond=respond)
        refresh = asyncio.ensure_future(handle.refresh_realtime())
        async with asyncio.timeout(10):
            await reached.wait()
        handle.close()
        release.set()
        async with asyncio.timeout(10):
            errors = await refresh
        failed = handle.realtime_source_errors[mock_api.url(TU_PATH)]
        assert isinstance(failed, SourceConnectionError)
        assert handle.realtime_source_errors[mock_api.url(second)] is None
        layer = errors[EntityType.TRIP_UPDATES]
        assert isinstance(layer, SourceConnectionError)
        assert layer.args == failed.args


async def test_a_query_sharing_a_fetch_a_close_stopped_raises_as_a_closed_handle(
    mock_api: MockApi,
) -> None:
    """A query that joined a refresh's fetch before it was sent, which the
    close then stopped, raises as a query on the closed handle reading its
    index would -- it doesn't return schedule-only data, recording nothing."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(status=500)  # stores nothing: the refresh must ask

    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True, vehicles=True)
        mock_api.get(TU_PATH, status=500)
        mock_api.get(VP_PATH, respond=respond)
        # A first query holds the vehicle URL: the refresh's fetch waits.
        first = asyncio.ensure_future(handle.get_vehicles())
        async with asyncio.timeout(10):
            await reached.wait()
        refresh = asyncio.ensure_future(handle.refresh_realtime())
        lock = handle._rt_cache._locks[mock_api.url(VP_PATH)]
        async with asyncio.timeout(10):
            while not getattr(lock, "_waiters", None):  # noqa: ASYNC110
                await asyncio.sleep(0)  # the refresh's fetch waits, unsent
        joined = asyncio.ensure_future(handle.get_vehicles())
        for _ in range(5):
            await asyncio.sleep(0)  # the second query joins that fetch
        handle.close()
        release.set()
        async with asyncio.timeout(10):
            await asyncio.gather(first, return_exceptions=True)
            await refresh  # raises nothing
            with pytest.raises(FeedClosedError):
                await joined
        assert _paths(mock_api, VP_PATH) == 1  # the first query's only


async def test_a_close_mid_layer_recomputes_the_layer_from_its_sources(
    mock_api: MockApi,
) -> None:
    """A layer's error recorded by an earlier refresh doesn't outlive its
    sources': after a close mid-layer, realtime_errors agrees with
    realtime_source_errors as they stand."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(status=500)

    second = "/rt/second.pb"
    async with MobilityFeedsClient() as client:
        mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
        mock_api.get(
            STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
        )
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[mock_api.url(TU_PATH), mock_api.url(second)],
            skip_failed_realtime=True,
        )
        # The first refresh: the first source fails, the second answers.
        mock_api.get(TU_PATH, status=500)
        mock_api.get(second, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
        errors = await handle.refresh_realtime()
        assert isinstance(errors[EntityType.TRIP_UPDATES], SourceConnectionError)
        # The next: the first source answers; the close lands during the second.
        mock_api.get(TU_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
        mock_api.get(second, respond=respond)
        refresh = asyncio.ensure_future(handle.refresh_realtime())
        async with asyncio.timeout(10):
            await reached.wait()
        handle.close()
        release.set()
        async with asyncio.timeout(10):
            errors = await refresh
        assert set(handle.realtime_source_errors.values()) == {None}
        assert errors[EntityType.TRIP_UPDATES] is None
        assert handle.realtime_errors[EntityType.TRIP_UPDATES] is None


ZONE = Circle(34.05, -118.25, 5000.0)
QUERIES: dict[str, Callable[[TransitFeedHandle], Awaitable[object]]] = {
    "get_arrivals": lambda handle: handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, with_alerts=True, **WINDOW
    ),
    "get_upcoming_trips": lambda handle: handle.get_upcoming_trips(
        [TripQuery("S1", "S2")], with_vehicles=True, with_alerts=True, **WINDOW
    ),
    # Answered without a fetch or a read: still the closed handle's.
    "get_arrivals of nothing": lambda handle: handle.get_arrivals([], **WINDOW),
    "get_upcoming_trips of nothing": lambda handle: handle.get_upcoming_trips(
        [], **WINDOW
    ),
    "get_vehicles": lambda handle: handle.get_vehicles(),
    "get_alerts": lambda handle: handle.get_alerts(),
    "get_alerts on a board": lambda handle: handle.get_alerts(stop_ids=["S1"]),
    "get_board_alerts": lambda handle: handle.get_board_alerts(
        [AlertsQuery(), AlertsQuery(["S1"])]
    ),
    "get_board_alerts of nothing": lambda handle: handle.get_board_alerts([]),
    # Schedule only, and answered without a read: still the closed handle's.
    "get_scheduled_departures": lambda handle: handle.get_scheduled_departures(
        [], **WINDOW
    ),
    "get_services_on": lambda handle: handle.get_services_on(date(2026, 7, 30)),
    "get_on_demand_services": lambda handle: handle.get_on_demand_services(
        ZONE, route_ids=[]
    ),
    "get_on_demand_windows": lambda handle: handle.get_on_demand_windows(
        ZONE, route_ids=[]
    ),
    "get_routes_serving": lambda handle: handle.get_routes_serving("S1"),
    "get_routes_serving_stops": lambda handle: handle.get_routes_serving_stops([]),
    "get_headsigns_serving": lambda handle: handle.get_headsigns_serving("S1"),
    "get_headsigns_serving_stops": lambda handle: handle.get_headsigns_serving_stops(
        []
    ),
}


def test_every_query_is_covered() -> None:
    """Each public get_* query is in QUERIES, so a new one can't skip the rule."""
    public = {
        name
        for name in dir(TransitFeedHandle)
        if name.startswith("get_")
        and inspect.iscoroutinefunction(getattr(TransitFeedHandle, name))
    }
    assert public == {name.split(" ")[0] for name in QUERIES}


@pytest.mark.parametrize("query", list(QUERIES.values()), ids=list(QUERIES))
@pytest.mark.parametrize("realtime", [True, False], ids=["realtime", "static only"])
async def test_a_query_on_a_closed_handle_raises_before_any_request(
    mock_api: MockApi,
    query: Callable[[TransitFeedHandle], Awaitable[object]],
    realtime: bool,
) -> None:
    """After close(), every query raises the closed handle's ProgrammingError,
    whatever it would fetch or read -- a handle with no realtime source to
    fetch, nor an index read to make, included -- and no request goes out."""
    async with MobilityFeedsClient() as client:
        if realtime:
            handle = await _handle(
                mock_api, client, skip=True, vehicles=True, alerts=True
            )
        else:
            mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
            mock_api.get(
                STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
            )
            handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        mock_api.get(TU_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
        mock_api.get(VP_PATH, body=VEHICLE_POSITIONS, content_type=PB)
        mock_api.get(SA_PATH, body=ALERTS, content_type=PB)
        sent = len(mock_api.requests)
        handle.close()
        with pytest.raises(
            FeedClosedError, match="Cannot operate on a closed database"
        ) as closed:
            await query(handle)
        # Still the sqlite3 error 0.10.0 raised, for callers catching that.
        assert isinstance(closed.value, sqlite3.ProgrammingError)
        assert len(mock_api.requests) == sent


async def test_a_close_while_a_query_s_fetch_waits_stops_it_for_a_refresh_too(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A query leading a fetch that waits for the URL (the cache runs one at
    a time), joined by a refresh: a close meanwhile sends nothing -- the
    stop is the handle's, whoever leads -- the refresh returns quietly and
    the query raises as on a closed handle."""
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(status=500)  # stores nothing: the next must ask

    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True, vehicles=True)
        mock_api.get(TU_PATH, status=500)
        mock_api.get(VP_PATH, respond=respond)
        vp_url = mock_api.url(VP_PATH)
        # A first query holds the vehicle URL.
        first = asyncio.ensure_future(handle.get_vehicles())
        async with asyncio.timeout(10):
            await reached.wait()
        # A second query leads the next fetch, waiting for the URL ...
        leader = asyncio.ensure_future(handle.get_vehicles())
        lock = handle._rt_cache._locks[vp_url]
        async with asyncio.timeout(10):
            while not getattr(lock, "_waiters", None):  # noqa: ASYNC110
                await asyncio.sleep(0)
        (waiting,) = handle._rt_cache._in_flight.values()
        # ... and the refresh, past its TripUpdates layer, asks the cache for
        # the vehicle URL: it runs on to wait for the leader's fetch at once.
        asked = asyncio.Event()
        cache_get = handle._rt_cache.get

        async def get(key: str, *args: Any, **kwargs: Any) -> Any:
            if key == vp_url and asyncio.current_task() is refresh:
                asked.set()
            return await cache_get(key, *args, **kwargs)

        monkeypatch.setattr(handle._rt_cache, "get", get)
        refresh = asyncio.ensure_future(handle.refresh_realtime())
        async with asyncio.timeout(10):
            await asked.wait()
        assert isinstance(
            handle.realtime_errors[EntityType.TRIP_UPDATES], SourceConnectionError
        )
        # It joined the leader's fetch rather than leading one of its own,
        # which would have replaced (or sat beside) the leader's in flight.
        assert list(handle._rt_cache._in_flight.values()) == [waiting]
        assert not refresh.done()
        handle.close()
        release.set()
        async with asyncio.timeout(10):
            await asyncio.gather(first, return_exceptions=True)
            await refresh  # raises nothing
            with pytest.raises(FeedClosedError):
                await leader
        assert _paths(mock_api, VP_PATH) == 1  # the first query's only
