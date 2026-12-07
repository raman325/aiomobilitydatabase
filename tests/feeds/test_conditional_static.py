"""Conditional static GET: a kept copy is revalidated, not downloaded again."""

from __future__ import annotations

import dataclasses
import os
import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from aiomobilitydatabase.feeds import (
    MobilityFeedsClient,
    SourceConnectionError,
    StaticBuildPhase,
    StaticBuildProgress,
    transit,
)
from aiomobilitydatabase.feeds._freshness import (
    Validators,
    revalidates,
    validators_to_keep,
)
from aiomobilitydatabase.feeds.static_index import DatasetValidators, StaticIndex
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _direct_cache_key

from tests.feeds.fixtures import (
    GTFS_FEED,
    TOKEN_RESPONSE,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.test_direct_urls import _zip_with_extra_stop
from tests.feeds.test_transit_vehicles_alerts import NEW_DATASET, ZIP_PATH
from tests.mock_server import MockApi, RecordedRequest

STATIC_PATH = "/direct/gtfs.zip"
ELSEWHERE_PATH = "/elsewhere/gtfs.zip"
MODIFIED = "Thu, 30 Jul 2026 00:00:00 GMT"
LATER = "Fri, 31 Jul 2026 00:00:00 GMT"
WEAK = 'W/"w1"'
NOW = datetime(2026, 8, 1, tzinfo=UTC)
FIXTURE_STOPS = {"S1", "S2", "S3", "ST1"}


def _gets(mock_api: MockApi, path: str = STATIC_PATH) -> list[RecordedRequest]:
    return [
        request
        for request in mock_api.requests
        if request.method == "GET" and request.path == path
    ]


def _serve_zip(
    mock_api: MockApi,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
    path: str = STATIC_PATH,
) -> None:
    mock_api.get(
        path,
        body=body if body is not None else build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers=headers,
    )


# No HEAD is scripted: the mock answers 599 and the probe names no dataset.


async def test_a_reopen_revalidates_the_cached_copy(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"ETag": WEAK, "Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    mock_api.get(STATIC_PATH, status=304, headers={"ETag": WEAK})
    events: list[StaticBuildProgress] = []
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        again = await client.get_transit_feed_from_urls(url, on_progress=events.append)
        try:
            assert {stop.id for stop in again.stops} == FIXTURE_STOPS
        finally:
            again.close()
    first, second = _gets(mock_api)
    assert "If-None-Match" not in first.headers
    assert second.headers["If-None-Match"] == WEAK
    assert second.headers["If-Modified-Since"] == MODIFIED
    assert events == []  # nothing downloaded, nothing built


async def test_a_refresh_revalidates_the_served_dataset(mock_api: MockApi) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, revalidation = _gets(mock_api)
    assert revalidation.headers["If-Modified-Since"] == MODIFIED
    assert "If-None-Match" not in revalidation.headers


@pytest.mark.parametrize("answer", [{"ETag": 'W/"other"'}, {}])
async def test_a_304_that_identifies_nothing_is_asked_again(
    mock_api: MockApi, answer: dict[str, str]
) -> None:
    _serve_zip(mock_api, {"ETag": WEAK})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            mock_api.get(STATIC_PATH, status=304, headers=answer)
            _serve_zip(mock_api, body=_zip_with_extra_stop())
            assert await handle.refresh_static() is True
            assert "S9" in {stop.id for stop in handle.stops}
        finally:
            handle.close()
    _first, conditional, retry = _gets(mock_api)
    assert conditional.headers["If-None-Match"] == WEAK
    assert "If-None-Match" not in retry.headers


async def test_a_304_to_an_unconditional_request_is_a_connection_error(
    mock_api: MockApi,
) -> None:
    mock_api.get(STATIC_PATH, status=304)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceConnectionError, match="304") as caught:
            await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
    assert caught.value.status == 304


@pytest.mark.parametrize(
    "extra",
    [{"Cache-Control": "no-store"}, {"Vary": "X-Custom-Token"}, {"Vary": "*"}],
)
async def test_a_response_that_may_not_be_reused_keeps_no_validators(
    mock_api: MockApi, extra: dict[str, str]
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED, **extra})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers


async def test_validators_are_kept_only_from_the_url_asked(mock_api: MockApi) -> None:
    moved = {"Location": mock_api.url(ELSEWHERE_PATH)}
    mock_api.get(STATIC_PATH, status=302, headers=moved)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED}, path=ELSEWHERE_PATH)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            mock_api.get(STATIC_PATH, status=302, headers=moved)
            _serve_zip(mock_api, path=ELSEWHERE_PATH)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    assert all("If-Modified-Since" not in r.headers for r in mock_api.requests)


async def test_a_cached_index_learns_the_validators_of_a_matching_download(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)  # no validators: as an index built by 0.9 keeps none
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    _serve_zip(mock_api, {"ETag": WEAK})  # the same bytes, so the same dataset
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    mock_api.get(STATIC_PATH, status=304, headers={"ETag": WEAK})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        third = await client.get_transit_feed_from_urls(url)
        try:
            assert {stop.id for stop in third.stops} == FIXTURE_STOPS
        finally:
            third.close()
    _first, second, revalidation = _gets(mock_api)
    assert "If-None-Match" not in second.headers
    assert revalidation.headers["If-None-Match"] == WEAK


async def test_a_304_after_a_redirect_is_asked_again(mock_api: MockApi) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})  # straight: validators kept
    moved = {"Location": mock_api.url(ELSEWHERE_PATH)}
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            # The redirect target answers 304 to a request that carried no
            # validators (they go to the URL asked only): no revalidation.
            mock_api.get(STATIC_PATH, status=302, headers=moved)
            mock_api.get(
                ELSEWHERE_PATH, status=304, headers={"Last-Modified": MODIFIED}
            )
            mock_api.get(STATIC_PATH, status=302, headers=moved)
            _serve_zip(mock_api, path=ELSEWHERE_PATH)
            assert await handle.refresh_static() is False  # the same bytes
        finally:
            handle.close()
    assert len(_gets(mock_api, ELSEWHERE_PATH)) == 2  # the 304, then the zip


async def test_a_refresh_sends_no_validators_kept_for_another_url(
    mock_api: MockApi,
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            kept = handle._index.validators
            assert kept is not None
            handle._index.validators = dataclasses.replace(kept, url_sha256="0" * 64)
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers


async def test_an_open_sends_no_validators_kept_for_another_url(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    db = tmp_path / _direct_cache_key(url) / "static.db"
    stored = StaticIndex.stored_dataset(db)
    assert stored is not None
    dataset_id, kept = stored
    index = StaticIndex.open_cached(db, dataset_id)
    assert index is not None
    try:
        index.store_validators(dataclasses.replace(kept, url_sha256="0" * 64))
    finally:
        index.close()
    _serve_zip(mock_api)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers


async def test_a_refresh_with_the_same_dataset_keeps_the_new_validators(
    mock_api: MockApi,
) -> None:
    _serve_zip(mock_api)  # no validators at first
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            _serve_zip(mock_api, {"Last-Modified": MODIFIED})  # same bytes
            assert await handle.refresh_static() is False
            mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    *_earlier, revalidation = _gets(mock_api)
    assert revalidation.headers["If-Modified-Since"] == MODIFIED


async def test_a_304_for_a_copy_gone_meanwhile_is_asked_again(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"ETag": WEAK})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    open_cached = StaticIndex.open_cached.__func__  # type: ignore[attr-defined]
    opened: list[str] = []

    def gone_once(cls: type[StaticIndex], db_path: Path, dataset_id: str) -> Any:
        opened.append(dataset_id)
        if len(opened) == 1:
            return None  # as if purged after its validators were read
        return open_cached(cls, db_path, dataset_id)

    monkeypatch.setattr(StaticIndex, "open_cached", classmethod(gone_once))
    mock_api.get(STATIC_PATH, status=304, headers={"ETag": WEAK})
    _serve_zip(mock_api, {"ETag": WEAK})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        again = await client.get_transit_feed_from_urls(url)
        try:
            assert {stop.id for stop in again.stops} == FIXTURE_STOPS
        finally:
            again.close()
    _first, conditional, unconditional = _gets(mock_api)
    assert conditional.headers["If-None-Match"] == WEAK
    assert "If-None-Match" not in unconditional.headers


async def test_a_catalog_open_never_revalidates_another_dataset(
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient
) -> None:
    feed = with_base(GTFS_FEED, mock_api.url())
    newer = {**feed, "latest_dataset": {**feed["latest_dataset"], "id": NEW_DATASET}}
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    for record in (feed, newer):
        mock_api.get("/v1/feeds/mdb-100", payload=record)
        mock_api.get("/v1/gtfs_feeds/mdb-100", payload=record)
        mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[])
    _serve_zip(mock_api, {"Last-Modified": MODIFIED}, path=ZIP_PATH)
    _serve_zip(mock_api, path=ZIP_PATH)
    (await feeds_client_cached.get_transit_feed("mdb-100")).close()
    # The catalog names another dataset at the same URL: the cached index's
    # validators are another dataset's, so they don't stand for this one.
    (await feeds_client_cached.get_transit_feed("mdb-100")).close()
    _first, second = _gets(mock_api, ZIP_PATH)
    assert "If-Modified-Since" not in second.headers


def test_the_index_keeps_its_validators(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    kept = DatasetValidators(etag=WEAK, last_modified=MODIFIED, url_sha256="ab" * 32)
    replaced = DatasetValidators(etag=None, last_modified=LATER, url_sha256="cd" * 32)
    index = StaticIndex.build(zip_path, str(db), "ds", None, validators=kept)
    try:
        assert index.validators == kept
        assert StaticIndex.stored_dataset(db) == ("ds", kept)
        index.store_validators(replaced)
        assert index.validators == replaced
    finally:
        index.close()
    reopened = StaticIndex.open_cached(db, "ds")
    assert reopened is not None
    try:
        assert reopened.validators == replaced
        reopened.store_validators(None)
        assert reopened.validators is None
    finally:
        reopened.close()
    assert StaticIndex.stored_dataset(db) is None


def test_no_stored_dataset_where_there_is_no_index(tmp_path: Path) -> None:
    assert StaticIndex.stored_dataset(tmp_path / "missing.db") is None
    junk = tmp_path / "junk.db"
    junk.write_bytes(b"not a database")
    assert StaticIndex.stored_dataset(junk) is None


def test_no_stored_dataset_where_the_index_cannot_be_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "static.db"
    db.write_bytes(b"")

    def refuse(*_args: Any, **_kwargs: Any) -> sqlite3.Connection:
        raise sqlite3.OperationalError("unable to open database file")

    # A file that can't be opened at all (permissions, no descriptors left)
    # is a miss like a damaged one: stored_dataset stays total.
    monkeypatch.setattr(sqlite3, "connect", refuse)
    assert StaticIndex.stored_dataset(db) is None


def test_what_a_response_keeps() -> None:
    fields = {"etag": (WEAK,), "last-modified": (MODIFIED,)}
    assert validators_to_keep(fields, NOW) == Validators(
        etag=WEAK, last_modified=MODIFIED
    )
    assert validators_to_keep({**fields, "vary": ("Accept-Encoding",)}, NOW)
    assert validators_to_keep({**fields, "vary": ("X-Key",)}, NOW) is None
    assert validators_to_keep({**fields, "cache-control": ("no-store",)}, NOW) is None
    assert validators_to_keep({}, NOW) is None
    # A field aiohttp sets alike, unless the caller sets it: then it may
    # differ next time, and a 304 to it could describe another variant.
    accept = {**fields, "vary": ("Accept",)}
    assert validators_to_keep(accept, NOW)
    assert validators_to_keep(accept, NOW, caller_fields=("ACCEPT",)) is None


@pytest.mark.parametrize(
    ("answer", "selected"),
    [
        ({"etag": (WEAK,)}, True),
        ({"etag": ('W/"w2"',)}, False),
        ({"etag": (WEAK,), "last-modified": (LATER,)}, False),
        ({"last-modified": (MODIFIED,)}, True),
        ({}, False),
    ],
)
def test_which_304_revalidates(
    answer: dict[str, tuple[str, ...]], selected: bool
) -> None:
    kept = Validators(etag=WEAK, last_modified=MODIFIED)
    assert revalidates(kept, answer, NOW) is selected


async def test_a_vary_on_a_header_the_caller_sets_keeps_no_validators(
    mock_api: MockApi,
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED, "Vary": "Accept"})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH), headers={"Accept": "application/zip"}
        )
        try:
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers


async def test_validators_that_cannot_be_written_still_open_the_index(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)  # no validators kept
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()

    def locked(_index: StaticIndex, _validators: object) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(StaticIndex, "store_validators", locked)
    _serve_zip(mock_api, {"ETag": WEAK})  # the same bytes, so the same dataset
    events: list[StaticBuildProgress] = []
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        again = await client.get_transit_feed_from_urls(url, on_progress=events.append)
        try:
            assert {stop.id for stop in again.stops} == FIXTURE_STOPS
            assert again._index.validators is None
        finally:
            again.close()
    # Downloaded, not built: the cached index was opened all the same.
    assert {event.phase for event in events} == {StaticBuildPhase.DOWNLOAD}


async def test_a_close_during_the_transfer_hashes_nothing(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_zip(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        get_dataset = TransitFeedHandle._get_dataset
        hashed: list[Path] = []

        async def closed_at_the_end(*args: Any, **kwargs: Any) -> Any:
            download = await get_dataset(*args, **kwargs)
            handle.close()  # after the last read, before the dataset is named
            return download

        def recording(path: Path) -> str:
            hashed.append(path)
            return "0" * 64

        monkeypatch.setattr(TransitFeedHandle, "_get_dataset", closed_at_the_end)
        monkeypatch.setattr(transit, "_sha256_of_file", recording)
        _serve_zip(mock_api, body=_zip_with_extra_stop())
        assert await handle.refresh_static() is False
    assert hashed == []


def test_no_stored_dataset_where_the_path_is_no_regular_file(tmp_path: Path) -> None:
    fifo = tmp_path / "static.db"
    os.mkfifo(fifo)
    found: list[object] = []
    # Opening a FIFO blocks until a writer comes: the thread turns a hang
    # into a failure, and the writer opened after it releases the thread.
    reader = threading.Thread(
        target=lambda: found.append(StaticIndex.stored_dataset(fifo)), daemon=True
    )
    reader.start()
    reader.join(10)
    if reader.is_alive():
        os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))
    assert found == [None]


def test_no_stored_dataset_for_another_schema(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    kept = DatasetValidators(etag=WEAK, last_modified=None, url_sha256="ab" * 32)
    StaticIndex.build(zip_path, str(db), "ds", None, validators=kept).close()
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE meta SET value = '0' WHERE key = 'schema_version'")
    conn.close()
    assert StaticIndex.stored_dataset(db) is None


def test_an_index_keeps_no_validators_without_etag_or_last_modified(
    tmp_path: Path,
) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    # Only the URL's hash, as a meta from elsewhere could hold: nothing to
    # revalidate with.
    bare = DatasetValidators(etag=None, last_modified=None, url_sha256="ab" * 32)
    StaticIndex.build(zip_path, str(db), "ds", None, validators=bare).close()
    assert StaticIndex.stored_dataset(db) is None
    reopened = StaticIndex.open_cached(db, "ds")
    assert reopened is not None
    try:
        assert reopened.validators is None
    finally:
        reopened.close()
