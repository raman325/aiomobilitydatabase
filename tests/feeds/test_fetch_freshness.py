"""Producer freshness end to end: realtime and GBFS handles over HTTP."""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import aiohttp
import pytest
from aiohttp import web
from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import SourceConnectionError
from aiomobilitydatabase.feeds.models import ArrivalsQuery

from tests.feeds.fixtures import (
    GBFS_FEED,
    GTFS_FEED,
    GTFS_RT_FEED,
    SYSTEM_INFO_23,
    TOKEN_RESPONSE,
    VEHICLE_POSITIONS,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.handles import closing_handles
from tests.mock_server import MockApi

PB = "application/octet-stream"
NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)  # Thursday 07:45 PDT
RT = "/rt/all"


@dataclass
class _Clock:
    now: float = 1000.0

    def __call__(self) -> float:
        return self.now


def _mock_transit(mock_api: MockApi) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[with_base(GTFS_RT_FEED, base)]
    )
    mock_api.get(
        "/hosted/mdb-100.zip",
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
    )


def _t1_delayed(delay: int, *, timestamp: int) -> bytes:
    """A TripUpdates message delaying today's T1 by ``delay`` seconds."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = timestamp
    entity = message.entity.add()
    entity.id = "t1"
    entity.trip_update.trip.trip_id = "T1"
    entity.trip_update.trip.start_date = "20260730"
    entity.trip_update.delay = delay
    return message.SerializeToString()


def _rt_hits(mock_api: MockApi) -> list[dict[str, str]]:
    return [r.headers for r in mock_api.requests if r.path == RT]


async def _t1_delay(handle: object) -> int | None:
    [board] = await handle.get_arrivals(  # type: ignore[attr-defined]
        [ArrivalsQuery(["S1"], limit=1)], start=NOW, end=NOW + timedelta(hours=2)
    )
    assert [row.trip_id for row in board] == ["T1"]
    return board[0].delay_seconds


async def test_realtime_within_max_age_costs_no_request_then_revalidates(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_transit(mock_api)
    mock_api.get(
        RT,
        body=_t1_delayed(60, timestamp=100),
        content_type=PB,
        headers={"Cache-Control": "max-age=30", "ETag": '"v1"'},
    )
    mock_api.get(
        RT, status=304, headers={"Cache-Control": "max-age=30", "ETag": '"v1"'}
    )
    handle = await feeds_client.get_transit_feed("mdb-100")
    clock = _Clock()
    handle._rt_cache._clock = clock
    assert await _t1_delay(handle) == 60
    clock.now += 29
    assert await _t1_delay(handle) == 60
    assert len(_rt_hits(mock_api)) == 1  # fresh: no request at all
    clock.now += 2
    assert await _t1_delay(handle) == 60  # 304: the stored parse
    hits = _rt_hits(mock_api)
    assert len(hits) == 2
    assert hits[1].get("If-None-Match") == '"v1"'
    clock.now += 29
    assert await _t1_delay(handle) == 60
    assert len(_rt_hits(mock_api)) == 2  # the 304 renewed the lifetime


async def test_no_cache_revalidates_every_call(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_transit(mock_api)
    mock_api.get(
        RT,
        body=_t1_delayed(60, timestamp=100),
        content_type=PB,
        headers={"Cache-Control": "no-cache, max-age=300", "ETag": '"v1"'},
    )
    mock_api.get(RT, status=304, headers={"Cache-Control": "no-cache", "ETag": '"v1"'})
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 60
    hits = _rt_hits(mock_api)
    assert len(hits) == 2
    assert hits[1].get("If-None-Match") == '"v1"'


async def test_an_older_cdn_copy_replaces_the_stored_message(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """RFC 9111 section 4.3.3: a full response is used as served, even an
    edge's older snapshot (by header timestamp)."""
    _mock_transit(mock_api)
    mock_api.get(RT, body=_t1_delayed(60, timestamp=200), content_type=PB)
    mock_api.get(RT, body=_t1_delayed(600, timestamp=100), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 600
    assert len(_rt_hits(mock_api)) == 2


async def test_rt_min_interval_is_an_opt_in_request_budget(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_transit(mock_api)
    for delay in (60, 120):  # no caching headers at all
        mock_api.get(RT, body=_t1_delayed(delay, timestamp=delay), content_type=PB)
    handle = await feeds_client.get_transit_feed(
        "mdb-100", rt_min_interval=timedelta(seconds=10)
    )
    clock = _Clock()
    handle._rt_cache._clock = clock
    assert await _t1_delay(handle) == 60
    clock.now += 9
    assert await _t1_delay(handle) == 60
    assert len(_rt_hits(mock_api)) == 1
    clock.now += 1
    assert await _t1_delay(handle) == 120
    assert len(_rt_hits(mock_api)) == 2


async def test_rt_min_interval_never_extends_a_declared_lifetime(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """max-age=0 is a declaration, not an absence: the budget doesn't apply."""
    _mock_transit(mock_api)
    for delay in (60, 120):
        mock_api.get(
            RT,
            body=_t1_delayed(delay, timestamp=delay),
            content_type=PB,
            headers={"Cache-Control": "max-age=0"},
        )
    handle = await feeds_client.get_transit_feed(
        "mdb-100", rt_min_interval=timedelta(seconds=10)
    )
    clock = _Clock()
    handle._rt_cache._clock = clock
    assert await _t1_delay(handle) == 60
    clock.now += 1
    assert await _t1_delay(handle) == 120


async def test_a_304_without_cache_control_after_no_cache_is_still_no_cache(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """The 304 carries only its ETag, so the stored no-cache stands
    (RFC 9111 section 4.3.4) and rt_min_interval can't stretch it.
    """
    _mock_transit(mock_api)
    mock_api.get(
        RT,
        body=_t1_delayed(60, timestamp=100),
        content_type=PB,
        headers={"Cache-Control": "no-cache", "ETag": '"v1"'},
    )
    mock_api.get(RT, status=304, headers={"ETag": '"v1"'})
    mock_api.get(RT, status=304, headers={"ETag": '"v1"'})
    handle = await feeds_client.get_transit_feed(
        "mdb-100", rt_min_interval=timedelta(seconds=30)
    )
    clock = _Clock()
    handle._rt_cache._clock = clock
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 60
    clock.now += 1
    assert await _t1_delay(handle) == 60
    hits = _rt_hits(mock_api)
    assert len(hits) == 3
    assert all(hit.get("If-None-Match") == '"v1"' for hit in hits[1:])


@pytest.mark.parametrize(
    "not_modified",
    [
        pytest.param({}, id="no-validator"),
        pytest.param({"ETag": '"v2"'}, id="another-strong-etag"),
    ],
)
async def test_a_304_that_selects_nothing_is_asked_again_unconditionally(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, not_modified: dict[str, str]
) -> None:
    """RFC 9111 section 4.3.4: a 304 whose validator doesn't identify the
    stored response (none, or another representation's strong ETag) MUST
    NOT update it -- here it would have renewed v1 for ten minutes. The
    cache asks again without validators and takes the current message.
    """
    _mock_transit(mock_api)
    mock_api.get(
        RT,
        body=_t1_delayed(60, timestamp=100),
        content_type=PB,
        headers={"Cache-Control": "max-age=0", "ETag": '"v1"'},
    )
    mock_api.get(
        RT, status=304, headers={**not_modified, "Cache-Control": "max-age=600"}
    )
    mock_api.get(RT, body=_t1_delayed(120, timestamp=200), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 120
    hits = _rt_hits(mock_api)
    assert len(hits) == 3
    assert hits[1].get("If-None-Match") == '"v1"'
    assert "If-None-Match" not in hits[2]


async def test_negative_rt_min_interval_is_rejected_before_any_request(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_transit(mock_api)
    with pytest.raises(ValueError, match="rt_min_interval"):
        await feeds_client.get_transit_feed(
            "mdb-100", rt_min_interval=timedelta(seconds=-1)
        )
    with pytest.raises(ValueError, match="rt_min_interval"):
        await feeds_client.get_transit_feed_from_urls(
            mock_api.url("/hosted/mdb-100.zip"),
            rt_min_interval=timedelta(seconds=-1),
        )
    assert not mock_api.requests  # no catalog lookup, download or build


async def test_without_freshness_every_call_asks(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_transit(mock_api)
    for delay in (60, 120):
        mock_api.get(RT, body=_t1_delayed(delay, timestamp=delay), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 120


async def test_concurrent_calls_share_one_download(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """An arrivals coordinator and a vehicles coordinator firing together."""
    _mock_transit(mock_api)
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(_t1_delayed(60, timestamp=100))
    vehicles = gtfs_realtime_pb2.FeedMessage()
    vehicles.ParseFromString(VEHICLE_POSITIONS)
    message.entity.extend(vehicles.entity)
    # One response scripted; a second request would get the mock's 599.
    mock_api.get(RT, body=message.SerializeToString(), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    delay, positions = await asyncio.gather(_t1_delay(handle), handle.get_vehicles())
    assert delay == 60
    assert positions
    assert len(_rt_hits(mock_api)) == 1


# -- GBFS ------------------------------------------------------------------------

INFO = "/gbfs/system_information.json"


def _mock_gbfs(mock_api: MockApi) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))


def _info(*, ttl: int, age: int = 0, name: str = "Test Bikes") -> dict[str, object]:
    updated = int(datetime.now(UTC).timestamp()) - age
    return {
        **SYSTEM_INFO_23,
        "ttl": ttl,
        "last_updated": updated,
        "data": {**SYSTEM_INFO_23["data"], "name": name},  # type: ignore[dict-item]
    }


def _info_hits(mock_api: MockApi) -> list[dict[str, str]]:
    return [r.headers for r in mock_api.requests if r.path == INFO]


async def test_gbfs_revalidates_with_its_etag(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_gbfs(mock_api)
    mock_api.get(INFO, payload=_info(ttl=0), headers={"ETag": '"g1"'})
    mock_api.get(INFO, status=304, headers={"ETag": '"g1"'})
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert (await handle.get_system_info()).name == "Test Bikes"
    assert (await handle.get_system_info()).name == "Test Bikes"
    hits = _info_hits(mock_api)
    assert len(hits) == 2
    assert hits[1].get("If-None-Match") == '"g1"'


async def test_gbfs_ttl_counts_from_last_updated(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Updated 50s ago with ttl 60: 10s of freshness left, not 60."""
    _mock_gbfs(mock_api)
    mock_api.get(INFO, payload=_info(ttl=60, age=50))
    mock_api.get(INFO, payload=_info(ttl=60, name="Renamed"))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    clock = _Clock()
    handle._docs._clock = clock
    await handle.get_system_info()
    # last_updated is whole seconds, so up to ~1s of the 10 may be gone.
    clock.now += 8
    assert (await handle.get_system_info()).name == "Test Bikes"
    assert len(_info_hits(mock_api)) == 1
    clock.now += 3
    assert (await handle.get_system_info()).name == "Renamed"


async def test_gbfs_a_304_never_outlives_the_document_ttl(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """The 304 carries max-age=600, but the stored document still says it
    is good for ttl 60 from a last_updated 50s ago: the renewal must not
    stretch it to ten minutes.
    """
    _mock_gbfs(mock_api)
    cacheable = {"Cache-Control": "max-age=600", "ETag": '"g1"'}
    mock_api.get(INFO, payload=_info(ttl=60, age=50), headers=cacheable)
    mock_api.get(INFO, status=304, headers=cacheable)
    mock_api.get(INFO, status=304, headers=cacheable)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    clock = _Clock()
    handle._docs._clock = clock
    await handle.get_system_info()
    clock.now += 11  # past the ttl: revalidate
    await handle.get_system_info()
    assert len(_info_hits(mock_api)) == 2
    clock.now += 15  # well within max-age=600, but past the document's ttl
    assert (await handle.get_system_info()).name == "Test Bikes"
    hits = _info_hits(mock_api)
    assert len(hits) == 3
    assert hits[2].get("If-None-Match") == '"g1"'


async def test_gbfs_a_304_without_cache_control_keeps_the_stored_max_age(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """max-age=10 under a 300s ttl: a 304 carrying only its ETag keeps 10s."""
    _mock_gbfs(mock_api)
    mock_api.get(
        INFO,
        payload=_info(ttl=300),
        headers={"Cache-Control": "max-age=10", "ETag": '"g1"'},
    )
    mock_api.get(INFO, status=304, headers={"ETag": '"g1"'})
    mock_api.get(INFO, status=304, headers={"ETag": '"g1"'})
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    clock = _Clock()
    handle._docs._clock = clock
    await handle.get_system_info()
    clock.now += 10
    await handle.get_system_info()
    clock.now += 11
    await handle.get_system_info()
    assert len(_info_hits(mock_api)) == 3


async def test_gbfs_the_shorter_declared_lifetime_wins(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_gbfs(mock_api)
    mock_api.get(INFO, payload=_info(ttl=300), headers={"Cache-Control": "max-age=0"})
    mock_api.get(INFO, payload=_info(ttl=300, name="Renamed"))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    await handle.get_system_info()
    assert (await handle.get_system_info()).name == "Renamed"


async def test_gbfs_an_older_document_replaces_the_stored_one(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """RFC 9111 section 4.3.3, as for realtime: an older ``last_updated``
    doesn't keep the stored document."""
    _mock_gbfs(mock_api)
    mock_api.get(INFO, payload=_info(ttl=0, age=0, name="Current"))
    mock_api.get(INFO, payload=_info(ttl=0, age=600, name="Stale edge"))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert (await handle.get_system_info()).name == "Current"
    assert (await handle.get_system_info()).name == "Stale edge"


async def test_gbfs_unsolicited_304_is_a_connection_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_gbfs(mock_api)
    mock_api.get(INFO, status=304)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(SourceConnectionError) as err:
        await handle.get_system_info()
    assert err.value.status == 304


async def test_a_cookie_set_since_changes_the_request_vary_cookie_names(
    mock_api: MockApi,
) -> None:
    """RFC 9111 section 4.1 end to end: the producer sets a cookie and
    answers ``Vary: Cookie``. The next request carries that cookie, so the
    stored copy -- drawn without it -- is not its answer; the copy drawn
    with it is, while the cookie stays.
    """
    _mock_transit(mock_api)
    headers = {"Cache-Control": "max-age=600", "Vary": "Cookie"}
    mock_api.get(
        RT,
        body=_t1_delayed(60, timestamp=100),
        content_type=PB,
        headers={**headers, "Set-Cookie": "region=west"},
    )
    mock_api.get(
        RT, body=_t1_delayed(120, timestamp=200), content_type=PB, headers=headers
    )
    # Loopback is an IP host: only an unsafe jar keeps its cookies.
    async with (
        aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True)) as session,
        MobilityFeedsClient(
            "test-refresh-token", session, base_url=mock_api.url()
        ) as client,
        closing_handles(client),
    ):
        handle = await client.get_transit_feed("mdb-100")
        assert await _t1_delay(handle) == 60
        assert await _t1_delay(handle) == 120  # asked: now with the cookie
        assert await _t1_delay(handle) == 120  # the same request: fresh
    hits = _rt_hits(mock_api)
    assert len(hits) == 2
    assert "Cookie" not in hits[0]
    assert hits[1]["Cookie"] == "region=west"


async def _until_a_second_fetch_waits(locks: dict[str, asyncio.Lock]) -> None:
    async with asyncio.timeout(10):
        while not any(getattr(lock, "_waiters", None) for lock in locks.values()):  # noqa: ASYNC110
            await asyncio.sleep(0)


async def test_a_cookie_set_while_a_call_waited_changes_its_request(
    mock_api: MockApi,
) -> None:
    """A call waiting behind another fetch of the URL predicts its request
    once it may send: the cookie that fetch's answer set goes with it, so
    the copy drawn without the cookie is not its answer under Vary: Cookie.
    """
    _mock_transit(mock_api)
    headers = {"Cache-Control": "max-age=600", "Vary": "Cookie"}
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.Response(
            body=_t1_delayed(60, timestamp=100),
            content_type=PB,
            headers={**headers, "Set-Cookie": "region=west"},
        )

    mock_api.get(RT, respond=respond)
    mock_api.get(
        RT, body=_t1_delayed(120, timestamp=200), content_type=PB, headers=headers
    )
    async with (
        aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True)) as session,
        MobilityFeedsClient(
            "test-refresh-token", session, base_url=mock_api.url()
        ) as client,
        closing_handles(client),
    ):
        handle = await client.get_transit_feed("mdb-100")
        first = asyncio.ensure_future(_t1_delay(handle))
        async with asyncio.timeout(10):
            await reached.wait()
        second = asyncio.ensure_future(_t1_delay(handle))
        await _until_a_second_fetch_waits(handle._rt_cache._locks)
        release.set()
        async with asyncio.timeout(10):
            assert await first == 60
            assert await second == 120  # asked, with the cookie
    hits = _rt_hits(mock_api)
    assert len(hits) == 2
    assert "Cookie" not in hits[0]
    assert hits[1]["Cookie"] == "region=west"
    assert "If-None-Match" not in hits[1]


async def test_gbfs_a_cookie_set_while_a_call_waited_changes_its_request(
    mock_api: MockApi,
) -> None:
    """As for realtime: a GBFS document call waiting behind another fetch
    of its URL predicts its request once it may send."""
    _mock_gbfs(mock_api)
    vary = {"Cache-Control": "max-age=600", "Vary": "Cookie"}
    reached = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        reached.set()
        await release.wait()
        return web.json_response(
            _info(ttl=600, name="East Bikes"),
            headers={**vary, "Set-Cookie": "region=west"},
        )

    async with (
        aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True)) as session,
        MobilityFeedsClient(
            "test-refresh-token", session, base_url=mock_api.url()
        ) as client,
    ):
        handle = await client.get_gbfs_feed("gbfs-300")
        mock_api.get(INFO, respond=respond)
        mock_api.get(INFO, payload=_info(ttl=600, name="West Bikes"), headers=vary)
        first = asyncio.ensure_future(handle.get_system_info())
        async with asyncio.timeout(10):
            await reached.wait()
        second = asyncio.ensure_future(handle.get_system_info())
        await _until_a_second_fetch_waits(handle._docs._locks)
        release.set()
        async with asyncio.timeout(10):
            assert (await first).name == "East Bikes"
            assert (await second).name == "West Bikes"  # asked, with the cookie
    hits = _info_hits(mock_api)
    assert len(hits) == 2
    assert "Cookie" not in hits[0]
    assert hits[1]["Cookie"] == "region=west"


async def test_gbfs_a_changed_session_header_that_vary_names_asks_again(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A session's default headers can change between calls; a stored
    document answers only the header values its Vary names.
    """
    _mock_gbfs(mock_api)
    vary = {"Cache-Control": "max-age=600", "Vary": "X-Region"}
    mock_api.get(INFO, payload=_info(ttl=600, name="East Bikes"), headers=vary)
    mock_api.get(INFO, payload=_info(ttl=600, name="West Bikes"), headers=vary)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    session = feeds_client._get_session()
    session.headers["X-Region"] = "east"
    assert (await handle.get_system_info()).name == "East Bikes"
    assert (await handle.get_system_info()).name == "East Bikes"
    session.headers["X-Region"] = "west"
    assert (await handle.get_system_info()).name == "West Bikes"
    assert [hit.get("X-Region") for hit in _info_hits(mock_api)] == ["east", "west"]


# Header auth follows redirects by hand: every redirect test runs both ways.
WITH_AND_WITHOUT_KEY = pytest.mark.parametrize("api_key", [None, "k"])


@WITH_AND_WITHOUT_KEY
async def test_a_redirected_response_with_vary_is_never_reused_unasked(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, api_key: str | None
) -> None:
    """The final hop of a redirect carried headers no later request can be
    checked against in advance: under a Vary on anything but aiohttp's
    automatic headers, each call asks -- even through a cacheable redirect.
    """
    _mock_transit(mock_api)
    moved = mock_api.url("/rt/moved")
    vary = {"Cache-Control": "max-age=600", "Vary": "X-Region"}
    for timestamp in (100, 200):
        mock_api.get(
            RT, status=301, headers={"Location": moved, "Cache-Control": "max-age=600"}
        )
        mock_api.get(
            "/rt/moved",
            body=_t1_delayed(timestamp - 40, timestamp=timestamp),
            content_type=PB,
            headers=vary,
        )
    handle = await feeds_client.get_transit_feed("mdb-100", api_key=api_key)
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 160
    assert len([r for r in mock_api.requests if r.path == "/rt/moved"]) == 2


async def _unsafe_jar_client(mock_api: MockApi, **session: object):  # type: ignore[no-untyped-def]
    return aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True), **session)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("session_headers", "cookies", "sent"),
    [
        # Set b, then a: aiohttp sends them sorted, as the cache compares.
        ({}, ["b=1", "a=2"], ["", "b=1", "a=2; b=1"]),
        # (A session default Cookie header is refused outright: it would
        # ride on every request, to every origin -- see the test below.)
    ],
)
async def test_vary_cookie_matches_the_cookie_aiohttp_sends(
    mock_api: MockApi,
    session_headers: dict[str, str],
    cookies: list[str | None],
    sent: list[str],
) -> None:
    """Under Vary: Cookie the cache asks exactly when the Cookie it would
    send changed: once per new cookie, then a fresh answer -- however
    aiohttp orders, merges or replaces cookies on the wire.
    """
    _mock_transit(mock_api)
    vary = {"Cache-Control": "max-age=600", "Vary": "Cookie"}
    for n, cookie in enumerate([*cookies, None]):
        headers = {**vary, **({"Set-Cookie": cookie} if cookie else {})}
        mock_api.get(
            RT,
            body=_t1_delayed(60 + n, timestamp=100 + n),
            content_type=PB,
            headers=headers,
        )
    async with (
        await _unsafe_jar_client(mock_api, headers=session_headers) as session,
        MobilityFeedsClient(
            "test-refresh-token", session, base_url=mock_api.url()
        ) as client,
        closing_handles(client),
    ):
        handle = await client.get_transit_feed("mdb-100")
        for _ in range(len(sent) + 2):
            await _t1_delay(handle)
    hits = _rt_hits(mock_api)
    assert [hit.get("Cookie", "") for hit in hits] == sent


@WITH_AND_WITHOUT_KEY
async def test_a_redirect_that_may_not_be_stored_is_asked_every_time(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, api_key: str | None
) -> None:
    """RFC 9111 section 4: the original URL is the key. Its redirect says
    no-store (or nothing at all), so the target's max-age can't skip it.
    """
    _mock_transit(mock_api)
    moved = mock_api.url("/rt/moved")
    for hop in ({"Cache-Control": "no-store"}, {}):
        mock_api.get(RT, status=302, headers={"Location": moved, **hop})
        mock_api.get(
            "/rt/moved",
            body=_t1_delayed(60, timestamp=100),
            content_type=PB,
            headers={"Cache-Control": "max-age=600"},
        )
    handle = await feeds_client.get_transit_feed("mdb-100", api_key=api_key)
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 60
    assert len(_rt_hits(mock_api)) == 2


@WITH_AND_WITHOUT_KEY
async def test_a_redirect_targets_304_never_revalidates_the_original(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, api_key: str | None
) -> None:
    """/rt/all answered with ETag "1"; then it redirects to /rt/moved. The
    validators belong to /rt/all, so they are never carried to /rt/moved
    (RFC 9110 section 15.4 step 2.4) -- and a 304 it sends anyway is about
    another resource: the cache asks again, unconditionally, and gets
    /rt/moved's feed.
    """
    _mock_transit(mock_api)
    moved = mock_api.url("/rt/moved")
    tag = {"ETag": '"1"', "Cache-Control": "no-cache"}
    mock_api.get(RT, body=_t1_delayed(60, timestamp=100), content_type=PB, headers=tag)
    for status in (304, 200):
        mock_api.get(RT, status=301, headers={"Location": moved})
        mock_api.get(
            "/rt/moved",
            status=status,
            body=_t1_delayed(120, timestamp=200) if status == 200 else None,
            content_type=PB,
            headers=tag,
        )
    handle = await feeds_client.get_transit_feed("mdb-100", api_key=api_key)
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 120
    moved_hits = [r.headers for r in mock_api.requests if r.path == "/rt/moved"]
    assert [hit.get("If-None-Match") for hit in moved_hits] == [None, None]
    assert [hit.get("If-None-Match") for hit in _rt_hits(mock_api)] == [
        None,
        '"1"',
        None,
    ]


@WITH_AND_WITHOUT_KEY
@pytest.mark.parametrize(("sets_cookie", "requests"), [(False, 1), (True, 2)])
async def test_a_redirect_varying_by_cookie_matches_the_original_request(
    mock_api: MockApi, sets_cookie: bool, requests: int, api_key: str | None
) -> None:
    """A cacheable 302 varying by Cookie answered the original request,
    whose fields are known: the same cookies next time reuse the chain; a
    cookie the redirect set since changes the request, so it asks again.
    """
    _mock_transit(mock_api)
    for timestamp, target in ((100, "/rt/east"), (200, "/rt/west")):
        cookie = {"Set-Cookie": "region=west"} if sets_cookie else {}
        mock_api.get(
            RT,
            status=302,
            headers={
                "Location": mock_api.url(target),
                "Cache-Control": "max-age=600",
                "Vary": "Cookie",
                **cookie,
            },
        )
        mock_api.get(
            target,
            body=_t1_delayed(timestamp - 40, timestamp=timestamp),
            content_type=PB,
            headers={"Cache-Control": "max-age=600"},
        )
    async with (
        await _unsafe_jar_client(mock_api) as session,
        MobilityFeedsClient(
            "test-refresh-token", session, base_url=mock_api.url()
        ) as client,
        closing_handles(client),
    ):
        handle = await client.get_transit_feed("mdb-100", api_key=api_key)
        assert await _t1_delay(handle) == 60
        assert await _t1_delay(handle) == (160 if sets_cookie else 60)
    assert len(_rt_hits(mock_api)) == requests


@WITH_AND_WITHOUT_KEY
async def test_rt_min_interval_never_reuses_a_302_without_freshness(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, api_key: str | None
) -> None:
    """A 302 (or 303, 307) may not be reused without explicit freshness,
    not even heuristically -- so the opt-in budget can't reuse it either."""
    _mock_transit(mock_api)
    moved = mock_api.url("/rt/moved")
    for delay in (60, 120):
        mock_api.get(RT, status=302, headers={"Location": moved})
        mock_api.get(
            "/rt/moved", body=_t1_delayed(delay, timestamp=delay), content_type=PB
        )
    handle = await feeds_client.get_transit_feed(
        "mdb-100", api_key=api_key, rt_min_interval=timedelta(seconds=30)
    )
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 120
    assert len(_rt_hits(mock_api)) == 2


@pytest.mark.parametrize("status", [204, 300])
async def test_a_status_without_a_feed_is_a_connection_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, status: int
) -> None:
    """Only 200 and 203 carry the feed: a 204's empty body is not an empty
    FeedMessage to store, and a 300 isn't a feed either."""
    _mock_transit(mock_api)
    mock_api.get(RT, status=status, body=b"", content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    with pytest.raises(SourceConnectionError, match=f"answered {status}"):
        await _t1_delay(handle)


async def test_gbfs_a_status_without_a_document_is_a_connection_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_gbfs(mock_api)
    mock_api.get(INFO, status=204)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(SourceConnectionError, match="answered 204"):
        await handle.get_system_info()


async def test_a_redirected_feed_varying_by_accept_encoding_is_reused(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """http->https style: a cacheable 301, then a feed fresh for 60s that
    varies by Accept-Encoding (as nginx and Cloudflare send). aiohttp sends
    the same Accept-Encoding on every request, so the second call is fresh.
    """
    _mock_transit(mock_api)
    mock_api.get(
        RT,
        status=301,
        headers={
            "Location": mock_api.url("/rt/moved"),
            "Cache-Control": "max-age=3600",
        },
    )
    mock_api.get(
        "/rt/moved",
        body=_t1_delayed(60, timestamp=100),
        content_type=PB,
        headers={"Cache-Control": "max-age=60", "Vary": "Accept-Encoding"},
    )
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert await _t1_delay(handle) == 60
    assert await _t1_delay(handle) == 60
    assert len(_rt_hits(mock_api)) == 1


async def test_gbfs_a_redirected_document_records_the_url_that_answered(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """The stored document's URL is the redirect's target: a later 304 from
    any other resource can't revalidate it."""
    _mock_gbfs(mock_api)
    moved = mock_api.url("/gbfs/moved.json")
    mock_api.get(INFO, status=301, headers={"Location": moved})
    mock_api.get("/gbfs/moved.json", payload=_info(ttl=0), headers={"ETag": '"g1"'})
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert (await handle.get_system_info()).name == "Test Bikes"
    [entry] = handle._docs._entries.values()
    assert entry.url == moved
    assert entry.redirected


async def test_gbfs_revalidates_a_redirected_document_at_its_own_url(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Validators come from the target, so only the target's request carries
    them (RFC 9111 section 4.3.1): the original URL is asked plainly, and
    the redirect's target answers 304.
    """
    _mock_gbfs(mock_api)
    moved = mock_api.url("/gbfs/moved.json")
    for status in (200, 304):
        mock_api.get(INFO, status=301, headers={"Location": moved})
        mock_api.get(
            "/gbfs/moved.json",
            status=status,
            payload=_info(ttl=0) if status == 200 else None,
            headers={"ETag": '"g1"'},
        )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert (await handle.get_system_info()).name == "Test Bikes"
    assert (await handle.get_system_info()).name == "Test Bikes"
    assert all("If-None-Match" not in hit for hit in _info_hits(mock_api))
    moved_hits = [r.headers for r in mock_api.requests if r.path == "/gbfs/moved.json"]
    assert [hit.get("If-None-Match") for hit in moved_hits] == [None, '"g1"']


async def test_a_header_auth_redirect_to_another_origin_is_cached_without_the_key(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Followed by hand, a cacheable cross-origin chain is still reused
    while fresh, then revalidated at the URL that answered -- and the key
    only ever reaches the producer's own origin.
    """
    _mock_transit(mock_api)
    away = mock_api.url("/rt/away").replace("127.0.0.1", "localhost")
    fresh = {"Cache-Control": "max-age=30", "ETag": '"v1"'}
    for status in (200, 304):
        mock_api.get(
            RT, status=301, headers={"Location": away, "Cache-Control": "max-age=600"}
        )
        mock_api.get(
            "/rt/away",
            status=status,
            body=_t1_delayed(60, timestamp=100) if status == 200 else None,
            content_type=PB,
            headers=fresh,
        )
    handle = await feeds_client.get_transit_feed("mdb-100", api_key="secret")
    clock = _Clock()
    handle._rt_cache._clock = clock
    assert await _t1_delay(handle) == 60
    clock.now += 29
    assert await _t1_delay(handle) == 60
    assert len(_rt_hits(mock_api)) == 1  # the whole chain was fresh
    clock.now += 2
    assert await _t1_delay(handle) == 60
    away_hits = [r.headers for r in mock_api.requests if r.path == "/rt/away"]
    assert [hit.get("If-None-Match") for hit in away_hits] == [None, '"v1"']
    # The original URL redirected: its request carries none of the target's.
    assert all("If-None-Match" not in hit for hit in _rt_hits(mock_api))
    assert all(hit["X-Api-Key"] == "secret" for hit in _rt_hits(mock_api))
    assert not any("x-api-key" in {k.lower() for k in hit} for hit in away_hits)


async def test_a_session_default_cookie_header_is_refused(mock_api: MockApi) -> None:
    """A Cookie default rides on every request the session makes -- the
    catalog API's, every producer's -- where no client can withhold it:
    refused, like an auth or Authorization default. The jar's cookies,
    scoped by domain, are fine."""
    async with (
        aiohttp.ClientSession(headers={"Cookie": "a=1"}) as session,
        MobilityFeedsClient(
            "test-refresh-token", session, base_url=mock_api.url()
        ) as client,
    ):
        with pytest.raises(ValueError, match="Cookie header"):
            await client.get_transit_feed("mdb-100")
