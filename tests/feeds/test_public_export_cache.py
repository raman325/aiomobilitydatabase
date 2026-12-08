"""The public export: what holds its parse, and its copy on disk with cache_dir."""

from __future__ import annotations

import asyncio
import gc
import hashlib
import json
import threading
import traceback
import weakref
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import aiohttp
import pytest
from aiohttp import web
from yarl import URL

from aiomobilitydatabase.exceptions import MobilityDatabaseNotFoundError
from aiomobilitydatabase.feeds import (
    MobilityFeedsClient,
    MobilityFeedsError,
    PublicCatalogParseError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
    _cache_dirs,
    public_catalog,
)
from aiomobilitydatabase.feeds._cache_dirs import EXPORT_DIR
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
    extra: dict[str, str] | None = None,
) -> None:
    headers = {"Cache-Control": f"max-age={max_age}", **(extra or {})}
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
        (
            lambda c: c.get_gtfs_feed_gtfs_rt_feeds("mdb-404"),
            MobilityDatabaseNotFoundError,
        ),
        (
            lambda c: c.get_gtfs_feed_gtfs_rt_feeds("mdb-20"),
            MobilityDatabaseNotFoundError,
        ),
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
        with pytest.raises(PublicCatalogParseError, match="no GBFS feeds") as excinfo:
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
        with pytest.raises(PublicCatalogParseError, match="released while being read"):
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


def _copies(root: Path) -> list[str]:
    directory = root / EXPORT_DIR
    if not directory.exists():
        return []
    return sorted(path.suffix for path in directory.iterdir())


async def test_a_new_client_revalidates_the_export_kept_on_disk(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        expected = await first.public_catalog.get_gtfs_feed("mdb-10")
    assert _copies(tmp_path) == [".csv", ".json"]
    mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        assert await second.public_catalog.get_gtfs_feed("mdb-10") == expected
    assert mock_api.requests[-1].headers.get("If-None-Match") == '"e1"'


async def test_a_released_parse_is_read_back_from_disk_after_a_304(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        expected = await catalog.get_gtfs_feed("mdb-10")
        ((delay, expire),) = timers.scheduled
        assert delay == pytest.approx(3600, abs=2)
        clock.now += 3600
        expire()
        assert not catalog._expiring  # released at once, nothing discarded
        stored = catalog._cache.stored(url)
        assert stored is not None  # kept: the copy on disk answers a 304
        assert stored.value.rows is None
        del stored
        mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
        assert await catalog.get_gtfs_feed("mdb-10") == expected
        assert mock_api.requests[-1].headers.get("If-None-Match") == '"e1"'


async def test_a_released_parse_whose_copy_is_gone_is_fetched_again_whole(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        timers.scheduled[0][1]()
        (body,) = (tmp_path / EXPORT_DIR).glob("*.csv")
        body.unlink()  # reading it back raises OSError
        mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
        _serve_export(mock_api, etag='"e2"')
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    conditional, whole = mock_api.requests[-2:]
    assert conditional.headers.get("If-None-Match") == '"e1"'
    assert "If-None-Match" not in whole.headers


async def test_a_damaged_copy_is_fetched_again_whole(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        await first.public_catalog.get_gtfs_feed("mdb-10")
    (csv_copy,) = (tmp_path / EXPORT_DIR).glob("*.csv")
    csv_copy.write_bytes(b"id,data_type\n")
    mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
    _serve_export(mock_api, etag='"e2"')
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        assert (await second.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    conditional, whole = mock_api.requests[-2:]
    assert conditional.headers.get("If-None-Match") == '"e1"'
    assert "If-None-Match" not in whole.headers


async def test_a_copy_kept_for_another_url_is_not_used(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        await first.public_catalog.get_gtfs_feed("mdb-10")
    # As if two URLs' hashes collided: the copy names the other URL.
    (meta_path,) = (tmp_path / EXPORT_DIR).glob("*.json")
    meta = json.loads(meta_path.read_bytes())
    meta["url"] = "https://example.com/other/feeds_v2.csv"
    meta_path.write_text(json.dumps(meta))
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        assert (await second.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    assert "If-None-Match" not in mock_api.requests[-1].headers


async def test_an_export_without_a_validator_is_not_written(
    mock_api: MockApi, tmp_path: Path
) -> None:
    _serve_export(mock_api, etag=None)
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        await client.public_catalog.get_gtfs_feed("mdb-10")
    assert _copies(tmp_path) == []


async def test_a_redirected_export_is_not_written(
    mock_api: MockApi, tmp_path: Path
) -> None:
    moved = "/moved/feeds_v2.csv"
    url = mock_api.url(CSV_PATH)
    mock_api.get(
        CSV_PATH,
        status=301,
        headers={"Location": mock_api.url(moved), "Cache-Control": "max-age=3600"},
    )
    _serve_export(mock_api, path=moved)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.redirected
    assert _copies(tmp_path) == []


async def test_a_purge_while_the_copy_is_written_leaves_no_copy(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    purger: list[threading.Thread] = []
    replace = public_catalog.replace_file

    def purge_midway(path: Path, data: bytes) -> None:
        replace(path, data)
        if purger:
            return
        # A purge of everything starts with the body written: it
        # invalidates the write's ticket, then waits for the write to end.
        purger.append(
            threading.Thread(target=_cache_dirs.purge_cache, args=(tmp_path, None))
        )
        purger[0].start()
        root = _cache_dirs._key(tmp_path)
        with _cache_dirs._changed:
            assert _cache_dirs._changed.wait_for(
                lambda: _cache_dirs._state(root).purges > 0, timeout=10
            )

    monkeypatch.setattr(public_catalog, "replace_file", purge_midway)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.path is None  # refused under the purge: memory only
    await asyncio.to_thread(purger[0].join, 10)
    assert _copies(tmp_path) == []


async def test_purging_a_feed_keeps_the_export_and_purging_all_removes_it(
    mock_api: MockApi, tmp_path: Path
) -> None:
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        await client.public_catalog.get_gtfs_feed("mdb-10")
        (tmp_path / "mdb-10").mkdir()
        await client.purge_cache("mdb-10")
        assert _copies(tmp_path) == [".csv", ".json"]
        await client.purge_cache()
        assert _copies(tmp_path) == []


async def test_a_copy_that_cannot_be_written_is_skipped(
    mock_api: MockApi, tmp_path: Path
) -> None:
    (tmp_path / EXPORT_DIR).write_text("a file where the directory goes")
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        assert (await client.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"


def test_a_failed_replace_leaves_no_scratch_file(tmp_path: Path) -> None:
    target = tmp_path / "copy.csv"
    target.mkdir()  # a directory where the file goes: the rename fails
    with pytest.raises(OSError):
        public_catalog.replace_file(target, b"data")
    assert [path.name for path in tmp_path.iterdir()] == ["copy.csv"]


@pytest.mark.parametrize(
    "damage",
    [
        {"sha256": 5},
        {"answered": None},
        {"fields": ["etag"]},
        {"fields": {"set-cookie": ["a=b"]}},
        {"fields": {"etag": '"e1"'}},
        # Each with a usable validator beside the damage: used, the copy
        # would draw a conditional request.
        {"fields": {"etag": ['"e1"'], "set-cookie": ["a=b"]}},
        {"fields": {"etag": ['"e1"'], "cache-control": "max-age=60"}},
        {"fields": {"etag": ['"e1"'], "vary": [5]}},
    ],
)
async def test_a_copy_with_unusable_metadata_is_not_used(
    mock_api: MockApi, tmp_path: Path, damage: dict[str, Any]
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        await first.public_catalog.get_gtfs_feed("mdb-10")
    (meta_path,) = (tmp_path / EXPORT_DIR).glob("*.json")
    meta_path.write_text(json.dumps({**json.loads(meta_path.read_bytes()), **damage}))
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        assert (await second.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    assert "If-None-Match" not in mock_api.requests[-1].headers


async def test_a_copy_whose_body_is_gone_is_not_used(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        await first.public_catalog.get_gtfs_feed("mdb-10")
    (body,) = (tmp_path / EXPORT_DIR).glob("*.csv")
    body.unlink()
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        assert (await second.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    assert "If-None-Match" not in mock_api.requests[-1].headers


async def test_a_copy_this_library_cannot_read_is_fetched_again_whole(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        await first.public_catalog.get_gtfs_feed("mdb-10")
    # A body matching its digest that is no export this version reads (as
    # a copy another version wrote could be).
    unreadable = b"name\nx\n"
    (body,) = (tmp_path / EXPORT_DIR).glob("*.csv")
    body.write_bytes(unreadable)
    (meta_path,) = (tmp_path / EXPORT_DIR).glob("*.json")
    meta = json.loads(meta_path.read_bytes())
    meta["sha256"] = hashlib.sha256(unreadable).hexdigest()
    meta_path.write_text(json.dumps(meta))
    mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
    _serve_export(mock_api, etag='"e2"')
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        assert (await second.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    conditional, whole = mock_api.requests[-2:]
    assert conditional.headers.get("If-None-Match") == '"e1"'
    assert "If-None-Match" not in whole.headers


async def test_an_abandoned_first_lookup_is_written_by_the_next(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    read = public_catalog._read
    reading, resume = asyncio.Event(), asyncio.Event()

    async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
        reading.set()
        await resume.wait()
        return await read(raw, shown)

    monkeypatch.setattr(public_catalog, "_read", held_read)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        first = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        (fetch,) = catalog._cache._sent
        first.cancel()
        resume.set()
        await asyncio.wait({fetch})
        del fetch
        with pytest.raises(asyncio.CancelledError):
            await first
        # Stored with its body and no copy yet: no timer, nothing written.
        assert timers.scheduled == []
        assert _copies(tmp_path) == []
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert _copies(tmp_path) == [".csv", ".json"]
        assert len(timers.scheduled) == 1
        assert len(mock_api.requests) == 1


@pytest.mark.parametrize(
    ("revalidated", "left"),
    [({"Cache-Control": "no-cache"}, 0), ({"Age": "3000"}, 600)],
    ids=["no-cache", "age"],
)
async def test_a_304_s_fields_reach_the_copy_for_the_next_client(
    mock_api: MockApi,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    revalidated: dict[str, str],
    left: float,
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(public_catalog_url=url, cache_dir=tmp_path) as first:
        catalog = first.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        # The 304's fields replace the stored ones (RFC 9111 section 4.3.4).
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', **revalidated})
        await catalog.get_gtfs_feed("mdb-10")
        assert catalog._cache.remaining(url) == pytest.approx(left, abs=5)
    # After a restart a bare 304 leaves freshness where memory had it.
    mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"'})
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as second:
        catalog = second.public_catalog
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        assert mock_api.requests[-1].headers.get("If-None-Match") == '"e1"'
        assert catalog._cache.remaining(url) == pytest.approx(left, abs=5)


async def test_a_fresh_lookup_rewrites_nothing(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        await client.public_catalog.get_gtfs_feed("mdb-10")
        written: list[Path] = []
        monkeypatch.setattr(
            public_catalog, "replace_file", lambda p, _d: written.append(p)
        )
        await client.public_catalog.get_gtfs_feed("mdb-10")
        assert written == []


async def test_a_failed_rewrite_drops_the_copy_s_fields(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")

        def refuse(path: Path, data: bytes) -> None:
            raise OSError("disk full")

        monkeypatch.setattr(public_catalog, "replace_file", refuse)
        rewrites: list[Path] = []
        write_fields = public_catalog._write_fields

        def counted(body: Path, meta: dict[str, object], digest: str) -> None:
            rewrites.append(body)
            write_fields(body, meta, digest)

        monkeypatch.setattr(public_catalog, "_write_fields", counted)
        clock.now += 3600
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', "Age": "3000"})
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        # The old fields would make a restart fresh for too long: none kept,
        # so the next start fetches whole.
        assert _copies(tmp_path) == [".csv"]
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.path is not None  # the body still reads back
        del stored
        await catalog.get_gtfs_feed("mdb-10")  # fresh: tried once per change
        assert len(rewrites) == 1


async def test_a_rewrite_with_the_copy_gone_writes_no_lone_fields(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        for path in (tmp_path / EXPORT_DIR).iterdir():
            path.unlink()
        (tmp_path / EXPORT_DIR).rmdir()  # removed by hand, not by a purge
        clock.now += 3600
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', "Age": "3000"})
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert _copies(tmp_path) == []


async def test_a_purge_while_the_fields_are_rewritten_leaves_no_copy(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, handles = Clock(), []

        def schedule(delay: float, callback: Callable[[], None]) -> Handle:
            handles.append(Handle())
            return handles[-1]

        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", schedule)
        await catalog.get_gtfs_feed("mdb-10")
        (timer,) = handles  # set for the parse's release, with the copy
        purger: list[threading.Thread] = []
        replace = public_catalog.replace_file

        def purge_midway(path: Path, data: bytes) -> None:
            replace(path, data)
            # A purge of everything starts with the fields written: it
            # invalidates the rewrite's ticket, then waits for it to end.
            purger.append(
                threading.Thread(target=_cache_dirs.purge_cache, args=(tmp_path, None))
            )
            purger[0].start()
            root = _cache_dirs._key(tmp_path)
            with _cache_dirs._changed:
                assert _cache_dirs._changed.wait_for(
                    lambda: _cache_dirs._state(root).purges > 0, timeout=10
                )

        monkeypatch.setattr(public_catalog, "replace_file", purge_midway)
        clock.now += 3600
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', "Age": "3000"})
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.path is None  # the purge took the copy: memory only
        assert stored.value.rows is not None
        del stored
        # Held for a 304, as an export never written: no timer releases it.
        assert timer.cancelled
        assert catalog._release_timer is None
        await asyncio.to_thread(purger[0].join, 10)
        assert _copies(tmp_path) == []


async def test_a_parse_released_with_a_copy_on_disk_is_not_pinned(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is not None
        assert stored.value.raw is None  # the body went to disk
        rows = weakref.ref(stored.value.rows)
        del stored
        clock.now += 3600
        timers.scheduled.pop()[1]()
        gc.collect()
        assert rows() is None


@pytest.mark.parametrize(
    "forbidding",
    [{"Cache-Control": "no-store"}, {"Vary": "*"}],
    ids=["no-store", "vary-star"],
)
async def test_a_304_that_may_not_be_stored_removes_the_copy(
    mock_api: MockApi,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    forbidding: dict[str, str],
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        stored = catalog._cache.stored(url)
        assert stored is not None
        export = stored.value
        del stored
        clock.now += 3600
        timers.scheduled.pop()[1]()  # the parse is released: read back below
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', **forbidding})
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert export.path is None
        # The cache let the entry go, so the next request is unconditional:
        # a copy left behind would bring the 200's freshness back after a
        # restart.
        assert catalog._cache.stored(url) is None
        assert _copies(tmp_path) == []


async def test_a_new_export_no_copy_can_hold_removes_the_old_copy(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e9"'})  # not it
        _serve_export(mock_api, etag=None)  # replaces it, with no validator
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert _copies(tmp_path) == []


async def test_a_lookup_across_close_leaves_the_copy(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    arrived, release = asyncio.Event(), asyncio.Event()

    async def respond(request: web.Request) -> web.StreamResponse:
        arrived.set()
        await release.wait()
        return web.Response(status=304, headers={"ETag": '"e1"'})

    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(
            session=session, public_catalog_url=url, cache_dir=tmp_path
        )
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        mock_api.get(CSV_PATH, respond=respond)
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await arrived.wait()
        await client.close()  # the entry goes with the close, not a 304
        release.set()
        assert (await lookup).id == "mdb-10"
        assert catalog._cache.stored(url) is None
    assert _copies(tmp_path) == [".csv", ".json"]


async def _held_copy_write(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[threading.Event, threading.Event]:
    entered, release = threading.Event(), threading.Event()
    write_copy = public_catalog._write_copy

    def held(*args: Any) -> Path:
        entered.set()
        assert release.wait(10)
        return write_copy(*args)

    monkeypatch.setattr(public_catalog, "_write_copy", held)
    return entered, release


def _copy_write() -> asyncio.Task[Any]:
    (write,) = [t for t in asyncio.all_tasks() if t.get_name() == "public catalog copy"]
    return write


@pytest.mark.parametrize("meanwhile", ["nothing", "close", "discard"])
async def test_a_lookup_cancelled_while_the_copy_is_written_still_records_it(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, meanwhile: str
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    entered, release = await _held_copy_write(monkeypatch)
    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(
            session=session, public_catalog_url=url, cache_dir=tmp_path
        )
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        assert await asyncio.to_thread(entered.wait, 10)
        write = _copy_write()
        stored = catalog._cache.stored(url)
        assert stored is not None
        export = stored.value
        del stored
        lookup.cancel()
        with pytest.raises(asyncio.CancelledError):
            await lookup
        if meanwhile == "close":
            await client.close()
        elif meanwhile == "discard":
            catalog._cache.discard(url)
        release.set()
        await asyncio.wait({write})
        del write
        assert export.path is not None  # recorded though no lookup waited
        assert export.written is not None
        assert _copies(tmp_path) == [".csv", ".json"]
        if meanwhile == "nothing":
            assert len(timers.scheduled) == 1  # the parse's release, with the copy
        else:  # no timer for an export the cache let go
            assert timers.scheduled == []
            assert catalog._cache.stored(url) is None


@pytest.mark.parametrize("made", [True, False], ids=["made", "not-made-yet"])
async def test_a_purge_during_the_download_stops_the_copy(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, made: bool
) -> None:
    # Not made yet: the export's first write would make the cache directory,
    # so a purge finding nothing there still has a download to stop.
    cache_dir = tmp_path if made else tmp_path / "cache"
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    read = public_catalog._read
    reading, resume = asyncio.Event(), asyncio.Event()

    async def held_read(raw: bytes, shown: str | None) -> public_catalog._Export:
        reading.set()
        await resume.wait()
        return await read(raw, shown)

    monkeypatch.setattr(public_catalog, "_read", held_read)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=cache_dir
    ) as client:
        catalog = client.public_catalog
        lookup = asyncio.create_task(catalog.get_gtfs_feed("mdb-10"))
        await reading.wait()
        # The purge runs to its end while the export is fetched: the
        # lookup's ticket, taken before the request, holds no write open.
        await asyncio.to_thread(_cache_dirs.purge_cache, cache_dir, None)
        resume.set()
        assert (await lookup).id == "mdb-10"
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.path is None
    assert _copies(cache_dir) == []
    assert made or not cache_dir.exists()


async def test_a_catalog_kept_past_close_seeds_again(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with aiohttp.ClientSession() as session:
        client = MobilityFeedsClient(
            session=session, public_catalog_url=url, cache_dir=tmp_path
        )
        catalog = client.public_catalog
        await catalog.get_gtfs_feed("mdb-10")
        await client.close()
        mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert mock_api.requests[-1].headers.get("If-None-Match") == '"e1"'
        await client.close()


@pytest.mark.parametrize(
    "revalidated",
    [{"Age": "3000"}, {"Cache-Control": "no-store"}],
    ids=["rewrite", "remove"],
)
async def test_metadata_another_client_wrote_is_left_alone(
    mock_api: MockApi,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    revalidated: dict[str, str],
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        # Another client on this cache_dir has since kept another body.
        (body,) = (tmp_path / EXPORT_DIR).glob("*.csv")
        other = b"another export"
        body.write_bytes(other)
        (meta_path,) = (tmp_path / EXPORT_DIR).glob("*.json")
        meta = json.loads(meta_path.read_bytes())
        meta["sha256"] = hashlib.sha256(other).hexdigest()
        meta_path.write_text(json.dumps(meta))
        theirs = meta_path.read_bytes()
        clock.now += 3600
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', **revalidated})
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert meta_path.read_bytes() == theirs
        assert body.read_bytes() == other


async def test_a_fresh_lookup_after_a_rewrite_rewrites_nothing(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', "Age": "60"})
        await catalog.get_gtfs_feed("mdb-10")  # rewrites the fields
        written: list[Path] = []
        monkeypatch.setattr(
            public_catalog, "replace_file", lambda p, _d: written.append(p)
        )
        await catalog.get_gtfs_feed("mdb-10")  # fresh: the same fields
        assert written == []


async def test_a_failed_copy_reports_nothing_to_the_loop(
    mock_api: MockApi, tmp_path: Path
) -> None:
    (tmp_path / EXPORT_DIR).write_text("a file where the directory goes")
    _serve_export(mock_api)
    reported: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        async with MobilityFeedsClient(
            public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
        ) as client:
            assert (await client.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
    finally:
        loop.set_exception_handler(None)
    assert reported == []


async def test_a_fresh_lookup_takes_no_ticket(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        await client.public_catalog.get_gtfs_feed("mdb-10")
        taken: list[tuple[Path, ...]] = []
        monkeypatch.setattr(public_catalog, "ticket", lambda *p: taken.append(p))
        await client.public_catalog.get_gtfs_feed("mdb-10")
        assert taken == []


async def test_a_request_sent_while_fresh_takes_its_ticket_to_write(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api, extra={"Vary": "Cookie"})
    async with aiohttp.ClientSession(
        cookie_jar=aiohttp.CookieJar(unsafe=True)
    ) as session:
        client = MobilityFeedsClient(
            session=session, public_catalog_url=url, cache_dir=tmp_path
        )
        await client.public_catalog.get_gtfs_feed("mdb-10")
        # Fresh, but the request now carries a cookie the response varies
        # by: it is sent, with no ticket taken before it.
        session.cookie_jar.update_cookies({"a": "b"}, URL(url))
        _serve_export(mock_api, etag='"e2"', extra={"Vary": "Cookie"})
        assert (await client.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        await client.close()
    assert len(mock_api.requests) == 2
    (meta_path,) = (tmp_path / EXPORT_DIR).glob("*.json")
    assert json.loads(meta_path.read_bytes())["fields"]["etag"] == ['"e2"']


async def test_an_old_copy_that_cannot_be_removed_is_skipped(
    mock_api: MockApi, tmp_path: Path
) -> None:
    (tmp_path / EXPORT_DIR).write_text("a file where the directory goes")
    _serve_export(mock_api, etag=None)  # no copy can hold it: any old one goes
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        assert (await client.public_catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"


async def test_a_purge_while_the_copy_is_removed_is_skipped(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock = Clock()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", Timers())
        await catalog.get_gtfs_feed("mdb-10")
        purger: list[threading.Thread] = []
        copy_digest = public_catalog._copy_digest

        def purge_midway(meta_path: Path) -> object:
            # A purge of everything starts as the removal checks the copy:
            # it invalidates the removal's ticket, then waits for it.
            purger.append(
                threading.Thread(target=_cache_dirs.purge_cache, args=(tmp_path, None))
            )
            purger[0].start()
            root = _cache_dirs._key(tmp_path)
            with _cache_dirs._changed:
                assert _cache_dirs._changed.wait_for(
                    lambda: _cache_dirs._state(root).purges > 0, timeout=10
                )
                # The removal is a write the purge waits for.
                assert _cache_dirs._state(root).workers == 1
            return copy_digest(meta_path)

        monkeypatch.setattr(public_catalog, "_copy_digest", purge_midway)
        clock.now += 3600
        headers = {"ETag": '"e1"', "Cache-Control": "no-store"}
        mock_api.get(CSV_PATH, status=304, headers=headers)
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        await asyncio.to_thread(purger[0].join, 10)
        assert _copies(tmp_path) == []


async def test_an_export_replaced_since_its_fetch_is_not_mirrored(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        (meta_path,) = (tmp_path / EXPORT_DIR).glob("*.json")
        written = meta_path.read_bytes()
        clock.now += 3600
        timers.scheduled.pop()[1]()  # released: the next lookup reads it back
        reload = catalog._reload
        other = public_catalog._Export(None, "0" * 64)

        async def replaced_meanwhile(path: Path, digest: str) -> CatalogRows | None:
            rows = await reload(path, digest)
            # Another export is stored while this lookup reads its own back.
            catalog._cache.discard(url)
            assert catalog._cache.seed(url, other, {"etag": ['"e9"']}, url)
            return rows

        monkeypatch.setattr(catalog, "_reload", replaced_meanwhile)
        mock_api.get(CSV_PATH, status=304, headers={"ETag": '"e1"', "Age": "60"})
        assert (await catalog.get_gtfs_feed("mdb-10")).id == "mdb-10"
        assert meta_path.read_bytes() == written  # the newer export's to mirror


async def test_a_parse_read_back_is_released_again_when_stale(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        timers.scheduled.pop()[1]()
        mock_api.get(CSV_PATH, status=304, headers=NOT_MODIFIED)
        await catalog.get_gtfs_feed("mdb-10")  # read back from the copy
        ((delay, expire),) = timers.scheduled
        assert delay == pytest.approx(3600, abs=2)
        clock.now += 3600
        expire()
        stored = catalog._cache.stored(url)
        assert stored is not None
        assert stored.value.rows is None


async def test_two_lookups_sharing_a_304_that_removes_the_copy_send_one_request(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(CSV_PATH)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=url, cache_dir=tmp_path
    ) as client:
        catalog = client.public_catalog
        clock, timers = Clock(), Timers()
        monkeypatch.setattr(catalog._cache, "_clock", clock)
        monkeypatch.setattr(catalog, "_schedule", timers)
        await catalog.get_gtfs_feed("mdb-10")
        clock.now += 3600
        timers.scheduled.pop()[1]()  # released: both lookups read it back

        async def no_ticket() -> None:
            return None  # no thread hop: both lookups join one request

        monkeypatch.setattr(catalog, "_ticket_for_fetch", no_ticket)
        # The second read back starts only once the first lookup's mirror
        # removed the copy, so it finds the body gone.
        removed = threading.Event()
        drop_copy, reread = public_catalog._drop_copy, public_catalog._reread
        reads: list[None] = []

        def dropped(*args: Any) -> None:
            drop_copy(*args)
            removed.set()

        def late_reread(path: Path, digest: str) -> CatalogRows | None:
            reads.append(None)
            if len(reads) == 2:
                assert removed.wait(10)
            return reread(path, digest)

        monkeypatch.setattr(public_catalog, "_drop_copy", dropped)
        monkeypatch.setattr(public_catalog, "_reread", late_reread)
        headers = {"ETag": '"e1"', "Cache-Control": "no-store"}
        mock_api.get(CSV_PATH, status=304, headers=headers)
        _serve_export(mock_api)  # what a second request would get
        first, second = await asyncio.gather(
            catalog.get_gtfs_feed("mdb-10"), catalog.get_gtfs_feed("mdb-10")
        )
        assert first == second
        assert len(reads) == 2
        assert len(mock_api.requests) == 2  # the 200, then the one shared 304
        assert _copies(tmp_path) == []


async def test_an_unexpected_copy_error_reaches_the_waiting_lookup(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_args: Any) -> Path:
        raise RuntimeError("a bug")

    monkeypatch.setattr(public_catalog, "_write_copy", broken)
    _serve_export(mock_api)
    async with MobilityFeedsClient(
        public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
    ) as client:
        with pytest.raises(RuntimeError, match="a bug"):
            await client.public_catalog.get_gtfs_feed("mdb-10")


async def test_an_unexpected_copy_error_no_lookup_waits_for_is_not_reported(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = threading.Event(), threading.Event()

    def broken(*_args: Any) -> Path:
        entered.set()
        assert release.wait(10)
        raise RuntimeError("a bug")

    monkeypatch.setattr(public_catalog, "_write_copy", broken)
    _serve_export(mock_api)
    reported: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        async with MobilityFeedsClient(
            public_catalog_url=mock_api.url(CSV_PATH), cache_dir=tmp_path
        ) as client:
            lookup = asyncio.create_task(client.public_catalog.get_gtfs_feed("mdb-10"))
            assert await asyncio.to_thread(entered.wait, 10)
            write = _copy_write()
            lookup.cancel()
            with pytest.raises(asyncio.CancelledError):
                await lookup
            release.set()
            await asyncio.wait({write})
            del write
            gc.collect()  # an unretrieved failure is reported when collected
    finally:
        loop.set_exception_handler(None)
    assert reported == []
