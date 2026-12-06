"""The public export: what holds its parse, and its copy on disk with cache_dir."""

from __future__ import annotations

import asyncio
import gc
import traceback
import weakref
from collections.abc import Awaitable, Callable

import aiohttp
import pytest

from aiomobilitydatabase.exceptions import MobilityDatabaseNotFoundError
from aiomobilitydatabase.feeds import (
    FeedParseError,
    MobilityFeedsClient,
    MobilityFeedsError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
    public_catalog,
)
from aiomobilitydatabase.feeds._catalog_csv import CatalogRows
from aiomobilitydatabase.feeds.public_catalog import PublicCatalog

from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, GTFS_RT_ROW, export
from tests.mock_server import MockApi

CSV_PATH = "/feeds_v2.csv"
LATEST_PATH = "/mdb-10/latest.zip"
NOT_MODIFIED = {"ETag": '"e1"', "Cache-Control": "max-age=3600"}


def _serve_export(
    mock_api: MockApi,
    *,
    etag: str | None = '"e1"',
    max_age: int = 3600,
    path: str = CSV_PATH,
) -> None:
    headers = {"Cache-Control": f"max-age={max_age}"}
    if etag is not None:
        headers["ETag"] = etag
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    mock_api.get(
        path,
        body=export(static, GTFS_RT_ROW, GBFS_ROW),
        content_type="text/csv",
        headers=headers,
    )


def _no_rows_in(err: BaseException) -> bool:
    return not any(
        isinstance(value, CatalogRows)
        for frame, _line in traceback.walk_tb(err.__traceback__)
        for value in frame.f_locals.values()
    )


class Timers:
    """PublicCatalog._schedule, recorded: each (delay, callback), none run."""

    def __init__(self) -> None:
        self.scheduled: list[tuple[float, Callable[[], None]]] = []

    def __call__(self, delay: float, callback: Callable[[], None]) -> None:
        self.scheduled.append((delay, callback))


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


async def test_a_failed_open_keeps_no_rows_in_its_traceback(mock_api: MockApi) -> None:
    _serve_export(mock_api)
    # The hosted dataset isn't served: the download fails after the lookup.
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        with pytest.raises(MobilityFeedsError) as excinfo:
            await client.public_catalog.get_transit_feed("mdb-10")
    assert _no_rows_in(excinfo.value)


@pytest.mark.parametrize(
    ("lookup", "error"),
    [
        (lambda c: c.get_transit_feed("mdb-404"), MobilityDatabaseNotFoundError),
        (lambda c: c.get_transit_feed("gbfs-citibike"), WrongFeedTypeError),
        (lambda c: c.get_transit_feed("mdb-21"), MobilityDatabaseNotFoundError),
        (lambda c: c.get_transit_feed("mdb-22"), StaticDataUnavailableError),
        (lambda c: c.get_gtfs_feed("mdb-404"), MobilityDatabaseNotFoundError),
        (lambda c: c.get_gtfs_rt_feed("mdb-404"), MobilityDatabaseNotFoundError),
        (lambda c: c.get_gbfs_feed("mdb-404"), MobilityDatabaseNotFoundError),
    ],
)
async def test_a_failed_lookup_keeps_no_rows_in_its_traceback(
    mock_api: MockApi,
    lookup: Callable[[PublicCatalog], Awaitable[object]],
    error: type[Exception],
) -> None:
    # mdb-21 references a feed the export lacks; mdb-22 one that is no GTFS.
    dangling = {**GTFS_RT_ROW, "id": "mdb-21", "static_reference": "mdb-99"}
    misnamed = {**GTFS_RT_ROW, "id": "mdb-22", "static_reference": "gbfs-citibike"}
    mock_api.get(
        CSV_PATH,
        body=export(GTFS_ROW, GTFS_RT_ROW, dangling, misnamed, GBFS_ROW),
        content_type="text/csv",
    )
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        with pytest.raises(error) as excinfo:
            await lookup(client.public_catalog)
    assert _no_rows_in(excinfo.value)


@pytest.mark.parametrize(
    "lookup",
    [lambda c: c.get_gbfs_feed("gbfs-citibike"), lambda c: c.get_gbfs_feeds()],
)
async def test_an_export_without_gbfs_keeps_no_rows_in_its_traceback(
    mock_api: MockApi, lookup: Callable[[PublicCatalog], Awaitable[object]]
) -> None:
    mock_api.get(CSV_PATH, body=export(GTFS_ROW), content_type="text/csv")
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        with pytest.raises(FeedParseError, match="no GBFS feeds") as excinfo:
            await lookup(client.public_catalog)
    assert _no_rows_in(excinfo.value)


async def test_without_cache_dir_a_stale_export_keeps_its_parse_for_a_304(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        expected = await catalog.get_gtfs_feed("mdb-10")
        assert timers.scheduled == []  # a 304 will answer with the parse
        clock.now += 3600
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None
        del stored
        mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
        assert await catalog.get_gtfs_feed("mdb-10") == expected
        assert mock_api.requests[-1].headers.get("If-None-Match") == '"e1"'


async def test_an_export_without_a_validator_is_dropped_when_stale(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        ((delay, expire),) = timers.scheduled
        assert delay == pytest.approx(3600, abs=2)
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None
        rows = weakref.ref(stored.value.rows)
        del stored
        clock.now += 3600
        expire()
        await asyncio.gather(*catalog._expiring)
        gc.collect()
        assert rows() is None
        assert catalog._cache.stored(url) is None
        _serve_export(mock_api, etag=None)
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"


async def test_a_timer_for_an_export_still_fresh_reschedules(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        ((_delay, expire),) = timers.scheduled
        clock.now += 1000  # still fresh when the timer fires early
        expire()
        assert len(timers.scheduled) == 2
        assert timers.scheduled[1][0] == pytest.approx(2600, abs=2)
        assert not catalog._expiring
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None


async def test_a_timer_for_an_export_no_longer_stored_does_nothing(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        ((_delay, expire),) = timers.scheduled
        # The cache let the entry go on its own: the timer is for nothing.
        catalog._cache.discard(url)
        clock.now += 3600
        expire()
        assert len(timers.scheduled) == 1  # not set again
        assert not catalog._expiring  # and nothing to drop


async def test_a_drop_waits_for_a_fetch_in_flight_and_spares_what_it_stores(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        ((_delay, expire),) = timers.scheduled
        stored = catalog._cache.stored(url)
        assert stored is not None
        old = stored.value
        del stored
        clock.now += 3600
        # A lookup refetches the stale export; its parse is held midway, so
        # the fetch still holds the key's lock when the timer fires.
        read = public_catalog._read
        reading, resume = asyncio.Event(), asyncio.Event()

        async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
            reading.set()
            await resume.wait()
            return await read(raw, shown)

        monkeypatch.setattr(public_catalog, "_read", held_read)
        _serve_export(mock_api, etag=None)
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        expire()
        (dropping,) = catalog._expiring
        await asyncio.sleep(0)  # one loop pass: it runs up to the key's lock
        assert not dropping.done()
        resume.set()
        assert (await lookup).id == "mdb-10"
        await dropping
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value is not old  # the fetch's export stays stored
        assert stored.value.rows is not None
        assert old.rows is None  # the one it replaced is released


async def test_closing_the_client_cancels_a_drop_waiting_for_a_fetch(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        ((_delay, expire),) = timers.scheduled
        clock.now += 3600
        lock = catalog._cache._locks[url]  # held as a fetch in flight holds it
        await lock.acquire()
        try:
            expire()
            (dropping,) = catalog._expiring
            await asyncio.sleep(0)
            assert not dropping.done()
            # close() cancels the drop instead of waiting on the lock with it.
            async with asyncio.timeout(10):
                await client.close()
        finally:
            lock.release()
    assert dropping.cancelled()


async def test_closing_the_client_drops_the_export(mock_api: MockApi) -> None:
    _serve_export(mock_api)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        await catalog.get_gtfs_feed("mdb-10")
        assert catalog._cache.stored(url) is not None
    assert catalog._cache.stored(url) is None


async def test_an_export_released_on_every_read_is_a_parse_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Each read hands back an export whose parse was already released.
    released = public_catalog._Export(rows=None, sha256="0" * 64)

    async def fetch(*_args: object, **_kwargs: object) -> public_catalog._Export:
        return released

    monkeypatch.setattr(public_catalog, "cached_document", fetch)
    url = "https://example.com/feeds_v2.csv"
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        with pytest.raises(FeedParseError, match="released while being read"):
            await client.public_catalog.get_gtfs_feed("mdb-10")


async def test_an_abandoned_lookup_still_sets_the_timer_and_pins_nothing(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        read = public_catalog._read
        reading, resume = asyncio.Event(), asyncio.Event()

        async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
            reading.set()
            await resume.wait()
            return await read(raw, shown)

        monkeypatch.setattr(public_catalog, "_read", held_read)
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        (fetch,) = catalog._cache._sent
        # The only lookup goes away while the export is parsed; the fetch,
        # shared by every waiter, goes on and stores it.
        lookup.cancel()
        resume.set()
        await asyncio.wait({fetch})
        del fetch  # its result is the export
        with pytest.raises(asyncio.CancelledError):
            await lookup
        ((_delay, expire),) = timers.scheduled  # set when it was stored
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.raw is not None  # no lookup took the body off
        export = weakref.ref(stored.value)
        del stored
        clock.now += 3600
        expire()
        del expire
        timers.scheduled.clear()
        await asyncio.gather(*catalog._expiring)
        gc.collect()
        assert export() is None  # body and parse with it: nothing pins it


@pytest.mark.parametrize("release", ["drop", "close", "replace"])
async def test_a_released_export_lets_go_of_its_body_too(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch, release: str
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        read = public_catalog._read
        reading, resume = asyncio.Event(), asyncio.Event()

        async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
            reading.set()
            await resume.wait()
            return await read(raw, shown)

        monkeypatch.setattr(public_catalog, "_read", held_read)
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        (fetch,) = catalog._cache._sent
        lookup.cancel()
        resume.set()
        await asyncio.wait({fetch})
        del fetch
        with pytest.raises(asyncio.CancelledError):
            await lookup
        monkeypatch.setattr(public_catalog, "_read", read)
        stored = catalog._cache.stored(url)
        assert stored is not None
        # Held as a kept error's frames would hold it, body still on it.
        kept = stored.value
        del stored
        assert kept.raw is not None
        clock.now += 3600
        if release == "drop":
            ((_delay, expire),) = timers.scheduled
            expire()
            await asyncio.gather(*catalog._expiring)
        elif release == "close":
            await client.close()
        else:
            _serve_export(mock_api, etag=None)
            await catalog.get_gtfs_feed("mdb-10")  # a new export replaces it
            stored = catalog._cache.stored(url)
            assert stored is not None
            assert stored.value is not kept
        assert kept.rows is None
        assert kept.raw is None


class Handle:
    """A timer handle Timers hands out, for what keeps or cancels it."""

    def __init__(self) -> None:
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True


async def test_a_fired_timer_s_handle_is_let_go(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, scheduled = Clock(), []

        def schedule(delay: float, callback: Callable[[], None]) -> Handle:
            scheduled.append(callback)
            return Handle()

        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", schedule)
        await catalog.get_gtfs_feed("mdb-10")
        assert catalog._release_timer is not None
        clock.now += 3600
        scheduled.pop()()
        # A fired handle still refers to its callback, and so to the export.
        assert catalog._release_timer is None
        await asyncio.gather(*catalog._expiring)


async def test_close_waits_for_the_drops_it_cancels(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    # An injected session: close() leaves it open, so nothing after the
    # export's release gives a cancelled drop the loop pass it needs.
    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(session=session, public_catalog_url=url)
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        ((_delay, expire),) = timers.scheduled
        clock.now += 3600
        lock = catalog._cache._locks[url]
        await lock.acquire()
        expire()
        (dropping,) = catalog._expiring
        try:
            async with asyncio.timeout(10):
                await client.close()
            assert dropping.cancelled()  # finished by close(), not left pending
        finally:
            lock.release()


async def test_a_new_export_and_close_cancel_the_timer(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        await catalog.get_gtfs_feed("mdb-10")
        first = catalog._release_timer
        assert first is not None
        await catalog.get_gtfs_feed("mdb-10")  # fresh: the same timer stays
        assert catalog._release_timer is first
        clock.now += 3600
        _serve_export(mock_api, etag=None)
        await catalog.get_gtfs_feed("mdb-10")  # stale: fetched whole again
        second = catalog._release_timer
        assert first.cancelled()
        assert second is not None
        assert not second.cancelled()
    assert second.cancelled()
    assert catalog._release_timer is None


async def test_a_stored_export_whose_parse_was_released_is_fetched_again(
    mock_api: MockApi,
) -> None:
    _serve_export(mock_api)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        await catalog.get_gtfs_feed("mdb-10")
        stored = catalog._cache.stored(url)
        assert stored is not None
        stored.value.rows = None  # released, as a drop racing a lookup leaves it
        del stored
        _serve_export(mock_api)
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        # The released entry was discarded, not revalidated: no 304 can
        # answer with a parse that is gone.
        assert "If-None-Match" not in mock_api.requests[-1].headers
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None


async def test_closing_releases_a_parse_a_kept_error_refers_to(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        await catalog.get_gtfs_feed("mdb-10")
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None
        rows = weakref.ref(stored.value.rows)
        del stored
        clock.now += 3600
        mock_api.get(CSV_PATH, status=500)
        # The failed revalidation's traceback refers to the stored export.
        with pytest.raises(MobilityFeedsError) as excinfo:
            await catalog.get_gtfs_feed("mdb-10")
    gc.collect()
    assert excinfo.value.__traceback__ is not None
    assert rows() is None


async def test_a_fetch_finishing_after_close_leaves_nothing_kept(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    read = public_catalog._read
    reading, resume = asyncio.Event(), asyncio.Event()
    parsed: list[weakref.ref[CatalogRows]] = []

    async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
        reading.set()
        await resume.wait()
        export = await read(raw, shown)
        assert export.rows is not None
        parsed.append(weakref.ref(export.rows))
        return export

    monkeypatch.setattr(public_catalog, "_read", held_read)
    # An injected session, as Home Assistant's: close() leaves it open.
    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(session=session, public_catalog_url=url)
        catalog = client.public_catalog
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        (fetch,) = catalog._cache._sent
        lookup.cancel()
        with pytest.raises(asyncio.CancelledError):
            await lookup
        await client.close()
        resume.set()  # the fetch finishes after the close and stores it
        await asyncio.wait({fetch})
        del fetch
        assert catalog._release_timer is None  # no timer outliving the close
        assert catalog._cache.stored(url) is None
        gc.collect()
        assert parsed[0]() is None


async def test_a_lookup_after_close_keeps_what_a_fetch_still_running_stores(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    read = public_catalog._read
    reading, resume = asyncio.Event(), asyncio.Event()

    async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
        reading.set()
        await resume.wait()
        return await read(raw, shown)

    monkeypatch.setattr(public_catalog, "_read", held_read)
    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(session=session, public_catalog_url=url)
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        first = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        await client.close()
        # A catalog kept past close() is used again: the fetch still running
        # answers this lookup too (it waits for the key's lock, then finds
        # the export fresh), so the export is kept, with its timer.
        second = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await asyncio.sleep(0)
        resume.set()
        assert (await first).id == (await second).id == "mdb-10"
        assert len(mock_api.requests) == 1
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None
        assert len(timers.scheduled) == 1


async def test_a_timer_for_an_export_since_replaced_does_nothing(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        _serve_export(mock_api, etag=None)
        await catalog.get_gtfs_feed("mdb-10")  # E2 replaces the stale E1
        (_first, expire_first), _second = timers.scheduled
        expire_first()  # E1's timer, fired late: E2 has its own
        assert len(timers.scheduled) == 2
        assert not catalog._expiring


async def test_a_replaced_export_s_parse_goes_though_a_kept_error_refers_to_it(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api)
    url = mock_api.url(CSV_PATH)
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        await catalog.get_gtfs_feed("mdb-10")
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None
        rows = weakref.ref(stored.value.rows)
        del stored
        clock.now += 3600
        mock_api.get(CSV_PATH, status=500)
        # The failed revalidation's traceback refers to the stored export.
        with pytest.raises(MobilityFeedsError) as excinfo:
            await catalog.get_gtfs_feed("mdb-10")
        _serve_export(mock_api, etag='"e2"')
        await catalog.get_gtfs_feed("mdb-10")  # a 200 replaces it
        gc.collect()
        assert excinfo.value.__traceback__ is not None
        assert rows() is None


async def test_a_lookup_waiting_across_close_still_gets_its_feed(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api, etag=None)
    url = mock_api.url(CSV_PATH)
    read = public_catalog._read
    reading, resume = asyncio.Event(), asyncio.Event()

    async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
        reading.set()
        await resume.wait()
        return await read(raw, shown)

    monkeypatch.setattr(public_catalog, "_read", held_read)
    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(session=session, public_catalog_url=url)
        catalog = client.public_catalog
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        await client.close()
        resume.set()
        # Answered by the fetch's parse; the closed catalog keeps none.
        assert (await lookup).id == "mdb-10"
        assert len(mock_api.requests) == 1
        assert catalog._cache.stored(url) is None
