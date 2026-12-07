"""Conditional static GET: a kept copy is revalidated, not downloaded again."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp
import aiohttp.http
import pytest

from aiomobilitydatabase.feeds import (
    MobilityFeedsClient,
    SourceConnectionError,
    StaticBuildPhase,
    StaticBuildProgress,
    StaticDataInterruptedError,
    transit,
)
from aiomobilitydatabase.feeds._freshness import (
    Validators,
    predicted_fields,
    request_sha256,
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
from tests.feeds.test_cancel_safety import _purging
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


@pytest.mark.parametrize("answer", [{"ETag": 'W/"other"'}, {}, {"ETag": '"w1"'}])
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
    [{"Cache-Control": "no-store"}, {"Vary": "*"}, {"Vary": "Accept, *"}],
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
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient, tmp_path: Path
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
    handle = await feeds_client_cached.get_transit_feed("mdb-100")
    dataset_id = handle._index.dataset_id
    handle.close()
    # A public-catalog handle on the same directory and URL kept validators.
    index = StaticIndex.open_cached(tmp_path / "mdb-100" / "static.db", dataset_id)
    assert index is not None
    try:
        index.store_validators(_no_vary(mock_api.url(ZIP_PATH)))
    finally:
        index.close()
    # The catalog names another dataset at the same URL: the cached index's
    # validators are another dataset's, so they don't stand for this one.
    (await feeds_client_cached.get_transit_feed("mdb-100")).close()
    _first, second = _gets(mock_api, ZIP_PATH)
    assert "If-Modified-Since" not in second.headers


def test_the_index_keeps_its_validators(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    kept = DatasetValidators(WEAK, MODIFIED, "ab" * 32, ("accept",), "ef" * 32)
    replaced = DatasetValidators(None, LATER, "cd" * 32, (), "01" * 32)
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
    # A Vary is keyed by the request fields it names (see request_sha256).
    assert validators_to_keep({**fields, "vary": ("X-Key",)}, NOW)
    assert validators_to_keep({**fields, "vary": ("X-Key, *",)}, NOW) is None
    assert validators_to_keep({**fields, "cache-control": ("no-store",)}, NOW) is None
    assert validators_to_keep({}, NOW) is None


def test_what_a_request_key_covers() -> None:
    sent = {"accept": ("text/x",), "x-key": ("a", "b"), "host": ("h",)}
    nothing = request_sha256((), None)
    assert nothing is not None
    assert request_sha256((), sent) == nothing  # no Vary: every request alike
    keyed = request_sha256(("accept", "x-key"), sent)
    assert keyed is not None
    assert keyed != nothing
    assert request_sha256(("x-key", "accept"), sent) == keyed  # order-free
    assert request_sha256(("X-Key", "ACCEPT"), sent) == keyed  # case-free
    assert request_sha256(("accept", "x-key"), {**sent, "x-key": ("b", "a")}) != keyed
    # A named field absent from the request is part of the key, as absent.
    assert request_sha256(("x-other",), sent) == request_sha256(("x-other",), {})
    assert request_sha256(("x-other",), sent) != request_sha256(
        ("x-other",), {"x-other": ("",)}
    )
    # Host from the URL is absent from a prediction (the URL is kept beside
    # the key); one set explicitly is keyed like any other field.
    assert request_sha256(("host",), {}) != nothing
    assert request_sha256(("host",), sent) != request_sha256(("host",), {})
    # Unknown fields (middlewares, trace configs) key nothing a Vary names.
    assert request_sha256(("accept",), None) is None


@pytest.mark.parametrize(
    ("answer", "selected"),
    [
        ({"etag": (WEAK,)}, True),
        ({"etag": ('W/"w2"',)}, False),
        ({"etag": ('"w1"',)}, False),  # a strong 304 selects only a strong tag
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


async def test_validators_that_cannot_be_written_still_open_the_index(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)  # no validators kept
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()

    def locked(_index: StaticIndex, _validators: object, **_options: Any) -> None:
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
    kept = DatasetValidators(WEAK, None, "ab" * 32, (), "ef" * 32)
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
    bare = DatasetValidators(None, None, "ab" * 32, (), "ef" * 32)
    StaticIndex.build(zip_path, str(db), "ds", None, validators=bare).close()
    assert StaticIndex.stored_dataset(db) is None
    reopened = StaticIndex.open_cached(db, "ds")
    assert reopened is not None
    try:
        assert reopened.validators is None
    finally:
        reopened.close()


def _no_vary(url: str) -> DatasetValidators:
    """Validators as a response with only Last-Modified, no Vary, leaves them."""
    key = request_sha256((), None)
    assert key is not None
    return DatasetValidators(None, MODIFIED, transit._url_sha256(url), (), key)


def _store_in_file(
    tmp_path: Path, url: str, dataset_id: str, validators: DatasetValidators
) -> None:
    """Keep ``validators`` in the cached index, as another handle would."""
    index = StaticIndex.open_cached(
        tmp_path / _direct_cache_key(url) / "static.db", dataset_id
    )
    assert index is not None
    try:
        index.store_validators(validators)
    finally:
        index.close()


async def _passthrough(request: Any, handler: Any) -> Any:
    return await handler(request)


@pytest.mark.parametrize(
    ("first", "second", "conditional"),
    [
        (None, None, True),
        (None, {"Accept": "text/x"}, False),
        ({"Accept": "text/x"}, {"Accept": "text/x"}, True),
        ({"Accept": "text/x"}, None, False),
        ({"Accept": "text/x"}, {"ACCEPT": "text/x"}, True),
    ],
)
async def test_a_reopen_revalidates_only_under_the_request_fields_vary_names(
    mock_api: MockApi,
    tmp_path: Path,
    first: dict[str, str] | None,
    second: dict[str, str] | None,
    conditional: bool,
) -> None:
    url = mock_api.url(STATIC_PATH)
    varying = {"Last-Modified": MODIFIED, "Vary": "Accept"}
    _serve_zip(mock_api, varying)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url, headers=first)).close()
    if conditional:
        mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
    else:
        _serve_zip(mock_api, varying)  # the other variant: same bytes here
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url, headers=second)).close()
    _first, again = _gets(mock_api)
    assert ("If-Modified-Since" in again.headers) is conditional


@pytest.mark.parametrize(("region", "conditional"), [("eu", True), ("us", False)])
async def test_session_headers_a_vary_names_are_part_of_the_key(
    mock_api: MockApi, tmp_path: Path, region: str, conditional: bool
) -> None:
    url = mock_api.url(STATIC_PATH)
    varying = {"Last-Modified": MODIFIED, "Vary": "X-Region"}
    _serve_zip(mock_api, varying)
    async with (
        aiohttp.ClientSession(headers={"X-Region": "eu"}) as session,
        MobilityFeedsClient(session=session, cache_dir=str(tmp_path)) as client,
    ):
        (await client.get_transit_feed_from_urls(url)).close()
    if conditional:
        mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
    else:
        _serve_zip(mock_api, varying)
    async with (
        aiohttp.ClientSession(headers={"X-Region": region}) as session,
        MobilityFeedsClient(session=session, cache_dir=str(tmp_path)) as client,
    ):
        (await client.get_transit_feed_from_urls(url)).close()
    _first, again = _gets(mock_api)
    assert ("If-Modified-Since" in again.headers) is conditional


@pytest.mark.parametrize("unpredictable", ["trace_configs", "middlewares"])
@pytest.mark.parametrize(("vary", "kept"), [("Accept-Encoding", False), (None, True)])
async def test_a_session_that_changes_requests_keys_no_vary(
    mock_api: MockApi,
    unpredictable: str,
    vary: str | None,
    kept: bool,
) -> None:
    # Middlewares and trace configs can add any header: what a Vary names
    # can't be known, so nothing is kept; without a Vary nothing need be.
    served = {"Last-Modified": MODIFIED} | ({"Vary": vary} if vary else {})
    _serve_zip(mock_api, served)
    async with (
        aiohttp.ClientSession(
            trace_configs=[aiohttp.TraceConfig()]
            if unpredictable == "trace_configs"
            else None
        ) as session,
        MobilityFeedsClient(session=session) as client,
    ):
        if unpredictable == "middlewares":
            # Set as aiohttp 3.12+ keeps them: the floor, 3.10, takes no
            # middlewares= argument.
            session._middlewares = (_passthrough,)  # type: ignore[attr-defined]
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, again = _gets(mock_api)
    assert ("If-Modified-Since" in again.headers) is kept


@pytest.mark.parametrize(("changed", "conditional"), [(False, True), (True, False)])
async def test_the_user_agent_aiohttp_sends_is_part_of_the_key(
    mock_api: MockApi,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    changed: bool,
    conditional: bool,
) -> None:
    # Kept on disk, validators outlive the process: another aiohttp or
    # Python sends another User-Agent, and a Vary naming it then asks anew.
    url = mock_api.url(STATIC_PATH)
    varying = {"Last-Modified": MODIFIED, "Vary": "User-Agent"}
    _serve_zip(mock_api, varying)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    if changed:
        monkeypatch.setattr(aiohttp.http, "SERVER_SOFTWARE", "Python/9.9 aiohttp/9.9")
        _serve_zip(mock_api, varying)
    else:
        mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    _first, again = _gets(mock_api)
    assert ("If-Modified-Since" in again.headers) is conditional


async def test_a_refresh_without_served_validators_revalidates_the_cached_file(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)  # no validators: the served index keeps none
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            assert handle._index.validators is None
            # Another handle on this cache taught the file validators.
            _store_in_file(tmp_path, url, handle._index.dataset_id, _no_vary(url))
            mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, revalidation = _gets(mock_api)
    assert revalidation.headers["If-Modified-Since"] == MODIFIED


async def test_a_close_while_the_kept_copy_opens_sends_nothing_more(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        _store_in_file(tmp_path, url, handle._index.dataset_id, _no_vary(url))

        async def closed_and_gone(*_args: Any, **_kwargs: Any) -> None:
            handle.close()  # while the kept copy is opened after the 304
            # and it went meanwhile

        monkeypatch.setattr(
            TransitFeedHandle, "_open_cached", staticmethod(closed_and_gone)
        )
        mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
        _serve_zip(mock_api)  # what an unconditional retry would get
        assert await handle.refresh_static() is False
    assert len(_gets(mock_api)) == 2  # the open's, then the 304: no retry


async def test_a_close_before_the_retry_of_an_unselecting_304_sends_nothing_more(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))

        def closed_and_unselected(*_args: Any) -> bool:
            handle.close()  # as the 304 is read
            return False

        monkeypatch.setattr(transit, "revalidates", closed_and_unselected)
        mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": LATER})
        _serve_zip(mock_api)
        assert await handle.refresh_static() is False
    assert len(_gets(mock_api)) == 2


async def test_a_close_while_the_kept_validators_are_read_sends_nothing(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        _store_in_file(tmp_path, url, handle._index.dataset_id, _no_vary(url))
        stored_dataset = StaticIndex.stored_dataset

        def closed_meanwhile(db_path: Path) -> Any:
            handle.close()  # off the loop, during _revalidation's read
            return stored_dataset(db_path)

        monkeypatch.setattr(StaticIndex, "stored_dataset", closed_meanwhile)
        _serve_zip(mock_api)
        assert await handle.refresh_static() is False
    assert len(_gets(mock_api)) == 1


async def test_a_purge_while_the_kept_validators_are_read_sends_nothing(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    _serve_zip(mock_api)
    async with (
        MobilityFeedsClient(cache_dir=str(tmp_path)) as client,
        MobilityFeedsClient(cache_dir=str(tmp_path)) as purger,
    ):
        handle = await client.get_transit_feed_from_urls(url)
        try:
            _store_in_file(tmp_path, url, handle._index.dataset_id, _no_vary(url))
            stored_dataset = StaticIndex.stored_dataset
            entered, release = threading.Event(), threading.Event()

            def held(db_path: Path) -> Any:
                entered.set()
                assert release.wait(10)
                return stored_dataset(db_path)

            monkeypatch.setattr(StaticIndex, "stored_dataset", held)
            _serve_zip(mock_api)
            refresh = asyncio.create_task(handle.refresh_static())
            assert await asyncio.to_thread(entered.wait, 10)
            purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))
            assert await asyncio.to_thread(_purging, feed_dir)
            release.set()
            with pytest.raises(StaticDataInterruptedError):
                await refresh
            await purge
        finally:
            handle.close()
    assert len(_gets(mock_api)) == 1


async def test_a_catalog_build_keeps_no_validators(
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient, tmp_path: Path
) -> None:
    # Catalog sources never revalidate (the catalog's dataset id decides),
    # so their validators would only mislead a public-catalog handle
    # sharing the feed's directory.
    feed = with_base(GTFS_FEED, mock_api.url())
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=feed)
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=feed)
    mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[])
    _serve_zip(mock_api, {"Last-Modified": MODIFIED}, path=ZIP_PATH)
    (await feeds_client_cached.get_transit_feed("mdb-100")).close()
    db = tmp_path / "mdb-100" / "static.db"
    assert db.is_file()
    assert StaticIndex.stored_dataset(db) is None


@pytest.mark.parametrize("now", [{"Cache-Control": "no-store"}, {"Vary": "*"}, {}])
async def test_a_matching_download_replaces_the_cached_validators(
    mock_api: MockApi, tmp_path: Path, now: dict[str, str]
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    # The same bytes, answered in full (to the conditional GET), now with
    # nothing to keep: the old validators no longer stand.
    _serve_zip(mock_api, now)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    assert (
        StaticIndex.stored_dataset(tmp_path / _direct_cache_key(url) / "static.db")
        is None
    )


async def test_a_matching_download_replaces_the_served_validators(
    mock_api: MockApi,
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            _serve_zip(mock_api, {"Cache-Control": "no-store"})
            assert await handle.refresh_static() is False
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, _second, third = _gets(mock_api)
    assert "If-Modified-Since" not in third.headers


def test_a_best_effort_validator_write_waits_for_no_reader(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    StaticIndex.build(zip_path, str(db), "ds", None).close()
    index = StaticIndex.open_cached(db, "ds")
    assert index is not None
    reader = sqlite3.connect(db)
    outcome: list[str] = []

    def write() -> None:
        try:
            index.store_validators(_no_vary("http://x/"), busy_timeout_ms=0)
            outcome.append("stored")
        except sqlite3.OperationalError:
            outcome.append("busy")

    try:
        reader.execute("BEGIN")
        reader.execute("SELECT * FROM meta").fetchall()  # a reader holds it
        writer = threading.Thread(target=write, daemon=True)
        writer.start()
        # Without the short timeout the write would wait for the reader
        # (sqlite's 5 s default) and succeed once it is gone below.
        writer.join(2)
    finally:
        reader.rollback()
        reader.close()
    writer.join(10)
    try:
        assert outcome == ["busy"]
        assert index.validators is None
        # The connection's own timeout is back for everything else.
        assert index._conn.execute("PRAGMA busy_timeout").fetchone() == (5000,)
    finally:
        index.close()
    assert StaticIndex.stored_dataset(db) is None


async def test_a_cached_open_writes_validators_on_a_short_timeout(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    timeouts: list[int | None] = []

    def recording(
        _index: StaticIndex, _validators: object, *, busy_timeout_ms: int | None = None
    ) -> None:
        timeouts.append(busy_timeout_ms)

    monkeypatch.setattr(StaticIndex, "store_validators", recording)
    _serve_zip(mock_api, {"ETag": WEAK})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    assert timeouts == [transit._BEST_EFFORT_BUSY_MS]
    assert transit._BEST_EFFORT_BUSY_MS <= 100


async def test_a_weak_304_revalidates_a_kept_strong_etag(mock_api: MockApi) -> None:
    # RFC 9110 section 8.8.3.2: If-None-Match compares weakly, and a weak
    # validator "corresponds" to a stored response with the same opaque tag
    # (RFC 9111 section 4.3.4); only a strong 304 needs a strong match.
    _serve_zip(mock_api, {"ETag": '"s1"'})
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            mock_api.get(STATIC_PATH, status=304, headers={"ETag": 'W/"s1"'})
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, revalidation = _gets(mock_api)
    assert revalidation.headers["If-None-Match"] == '"s1"'


async def test_what_a_request_is_predicted_to_carry() -> None:
    url = "http://example.test/gtfs.zip"
    async with aiohttp.ClientSession(headers={"X-Region": "eu"}) as session:
        predicted = predicted_fields(session, url, {"Accept": "application/zip"})
    assert predicted is not None
    assert predicted["x-region"] == ("eu",)
    assert predicted["accept"] == ("application/zip",)  # the caller's wins
    assert predicted["user-agent"] == (aiohttp.http.SERVER_SOFTWARE,)
    assert predicted["accept-encoding"] == (
        aiohttp.ClientRequest.DEFAULT_HEADERS["Accept-Encoding"],
    )
    assert "host" not in predicted  # the URL names it
    async with aiohttp.ClientSession(skip_auto_headers=("User-Agent",)) as session:
        skipped = predicted_fields(session, url, {})
    assert skipped is not None
    assert "user-agent" not in skipped
    assert skipped["accept"] == ("*/*",)

    class OwnRequest(aiohttp.ClientRequest):
        pass

    # A request class of the session's own may send anything.
    async with aiohttp.ClientSession(request_class=OwnRequest) as session:
        assert predicted_fields(session, url, {}) is None


async def test_a_refresh_with_unsendable_served_validators_uses_the_cached_file(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            kept = handle._index.validators
            assert kept is not None
            handle._index.validators = dataclasses.replace(kept, url_sha256="0" * 64)
            mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, revalidation = _gets(mock_api)
    assert revalidation.headers["If-Modified-Since"] == MODIFIED


def test_validators_kept_without_a_request_key_are_none(tmp_path: Path) -> None:
    # As an index written before the key was kept: what its validators
    # may be sent with is unknown, so they are not sent.
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    kept = DatasetValidators(WEAK, None, "ab" * 32, (), "ef" * 32)
    StaticIndex.build(zip_path, str(db), "ds", None, validators=kept).close()
    with sqlite3.connect(db) as conn:
        conn.execute("DELETE FROM meta WHERE key = 'http_request_sha256'")
    conn.close()
    assert StaticIndex.stored_dataset(db) is None


@pytest.mark.parametrize("cached", [False, True])
async def test_a_close_before_the_transfer_opens_no_session(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cached: bool
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    client = MobilityFeedsClient(cache_dir=str(tmp_path) if cached else None)
    try:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))

        async def closed_while_probing(*_args: Any) -> None:
            handle.close()
            await client.close()  # the client owns its session: it is gone
            # no strong ETag named

        monkeypatch.setattr(
            TransitFeedHandle,
            "_probe_direct_dataset_id",
            staticmethod(closed_while_probing),
        )
        assert await handle.refresh_static() is False
        assert client._session is None  # no session opened after the close
    finally:
        await client.close()
    assert len(_gets(mock_api)) == 1


async def test_a_session_trusting_the_environment_predicts_nothing_unset() -> None:
    url = "http://example.test/gtfs.zip"
    # aiohttp then sends an Authorization from .netrc unless one is set.
    async with aiohttp.ClientSession(trust_env=True) as session:
        assert predicted_fields(session, url, {}) is None
        set_here = predicted_fields(session, url, {"Authorization": "Bearer t"})
        assert set_here is not None
        assert set_here["authorization"] == ("Bearer t",)
    async with aiohttp.ClientSession() as session:
        assert predicted_fields(session, url, {}) is not None


async def test_a_session_trusting_the_environment_keys_no_vary(
    mock_api: MockApi,
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED, "Vary": "Authorization"})
    async with (
        aiohttp.ClientSession(trust_env=True) as session,
        MobilityFeedsClient(session=session) as client,
    ):
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers


@pytest.mark.parametrize(
    ("first", "second", "conditional"),
    [
        (None, None, True),
        ({"Host": "a.example"}, {"Host": "a.example"}, True),
        ({"Host": "a.example"}, {"Host": "b.example"}, False),
        (None, {"Host": "b.example"}, False),
    ],
)
async def test_a_host_the_caller_sets_is_part_of_the_key(
    mock_api: MockApi,
    tmp_path: Path,
    first: dict[str, str] | None,
    second: dict[str, str] | None,
    conditional: bool,
) -> None:
    # aiohttp sends an explicit Host instead of the URL's, so the URL kept
    # beside the key doesn't name it then.
    url = mock_api.url(STATIC_PATH)
    varying = {"Last-Modified": MODIFIED, "Vary": "Host"}
    _serve_zip(mock_api, varying)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url, headers=first)).close()
    if conditional:
        mock_api.get(STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED})
    else:
        _serve_zip(mock_api, varying)
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url, headers=second)).close()
    _first, again = _gets(mock_api)
    assert ("If-Modified-Since" in again.headers) is conditional


async def test_a_prediction_missing_what_it_reads_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = "http://example.test/gtfs.zip"
    async with aiohttp.ClientSession() as session:
        assert predicted_fields(session, url, {}) is not None
        # Another aiohttp may name these otherwise: nothing is guessed.
        with monkeypatch.context() as patched:
            patched.delattr(aiohttp.ClientRequest, "DEFAULT_HEADERS")
            assert predicted_fields(session, url, {}) is None
        with monkeypatch.context() as patched:
            patched.delattr(session, "_request_class")
            assert predicted_fields(session, url, {}) is None
        with monkeypatch.context() as patched:
            # Whether it reads .netrc is then unknown too.
            patched.delattr(aiohttp.ClientSession, "trust_env")
            assert predicted_fields(session, url, {}) is None


async def test_a_304_that_adds_a_vary_rekeys_the_cached_validators(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})  # no Vary at first
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    # The 304's fields update the kept ones (RFC 9111 section 4.3.4).
    mock_api.get(
        STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED, "Vary": "Accept"}
    )
    _serve_zip(mock_api, {"Last-Modified": MODIFIED, "Vary": "Accept"})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
        stored = StaticIndex.stored_dataset(
            tmp_path / _direct_cache_key(url) / "static.db"
        )
        assert stored is not None
        assert stored[1].vary == ("accept",)
        # Another Accept now asks anew: the kept copy may be another variant.
        (
            await client.get_transit_feed_from_urls(url, headers={"Accept": "text/x"})
        ).close()
    _first, revalidation, other = _gets(mock_api)
    assert revalidation.headers["If-Modified-Since"] == MODIFIED
    assert "If-Modified-Since" not in other.headers


@pytest.mark.parametrize("forbids", [{"Vary": "*"}, {"Cache-Control": "no-store"}])
async def test_a_304_that_forbids_reuse_drops_the_cached_validators(
    mock_api: MockApi, tmp_path: Path, forbids: dict[str, str]
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    mock_api.get(
        STATIC_PATH, status=304, headers={"Last-Modified": MODIFIED, **forbids}
    )
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        again = await client.get_transit_feed_from_urls(url)
        try:
            assert {stop.id for stop in again.stops} == FIXTURE_STOPS
        finally:
            again.close()
    db = tmp_path / _direct_cache_key(url) / "static.db"
    assert StaticIndex.stored_dataset(db) is None


@pytest.mark.parametrize("cached", [False, True])
async def test_a_304_that_forbids_reuse_drops_the_served_validators(
    mock_api: MockApi, tmp_path: Path, cached: bool
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(
        cache_dir=str(tmp_path) if cached else None
    ) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            mock_api.get(
                STATIC_PATH,
                status=304,
                headers={"Last-Modified": MODIFIED, "Vary": "*"},
            )
            assert await handle.refresh_static() is False
            assert handle._index.validators is None
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, revalidation, unconditional = _gets(mock_api)
    assert revalidation.headers["If-Modified-Since"] == MODIFIED
    assert "If-Modified-Since" not in unconditional.headers
    if cached:
        db = tmp_path / _direct_cache_key(url) / "static.db"
        assert StaticIndex.stored_dataset(db) is None


def test_what_a_matching_304_updates() -> None:
    key = request_sha256((), None)
    assert key is not None
    kept = DatasetValidators(WEAK, MODIFIED, "ab" * 32, (), key)
    # What the 304 doesn't restate stays as kept; what it does replaces it.
    assert transit._revalidated(kept, {"ETag": WEAK}, NOW, {}) == kept
    assert transit._revalidated(kept, {"Last-Modified": MODIFIED}, NOW, {}) == kept
    region = {"x-region": ("eu",)}
    varying = dataclasses.replace(
        kept, vary=("x-region",), request_sha256=request_sha256(("x-region",), region)
    )
    assert transit._revalidated(varying, {"ETag": WEAK}, NOW, region) == varying
    assert transit._revalidated(
        kept, {"ETag": WEAK, "Vary": "X-Region"}, NOW, {"x-region": ("eu",)}
    ) == dataclasses.replace(
        kept,
        vary=("x-region",),
        request_sha256=request_sha256(("x-region",), {"x-region": ("eu",)}),
    )
    assert (
        transit._revalidated(
            kept, {"ETag": 'W/"w1"', "Last-Modified": MODIFIED}, NOW, None
        )
        == kept
    )  # no Vary to key: unknown fields don't matter
    assert transit._revalidated(kept, {"Vary": "Accept"}, NOW, None) is None
    assert transit._revalidated(kept, {"Vary": "*"}, NOW, {}) is None
    assert transit._revalidated(kept, {"Cache-Control": "no-store"}, NOW, {}) is None


def test_what_a_response_keyed_by_unknown_fields_keeps() -> None:
    url = "http://example.test/gtfs.zip"
    varying = {"Last-Modified": MODIFIED, "Vary": "Accept"}
    assert transit._to_keep(varying, NOW, url, {}) is not None
    # A Vary over fields that can't be known can't be keyed: nothing kept.
    assert transit._to_keep(varying, NOW, url, None) is None
    assert transit._to_keep({"Last-Modified": MODIFIED}, NOW, url, None) is not None


def test_validators_are_replaced_only_in_the_dataset_named(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    StaticIndex.build(zip_path, str(db), "ds", None).close()
    kept = _no_vary("http://x/")
    assert StaticIndex.replace_validators(db, "other", kept) is False
    assert StaticIndex.stored_dataset(db) is None
    assert StaticIndex.replace_validators(db, "ds", kept, busy_timeout_ms=0) is True
    assert StaticIndex.stored_dataset(db) == ("ds", kept)
    assert StaticIndex.replace_validators(db, "ds", None) is True
    assert StaticIndex.stored_dataset(db) is None
    # No index there, or none that can be read: nothing kept, nothing raised.
    assert StaticIndex.replace_validators(tmp_path / "missing.db", "ds", kept) is False
    junk = tmp_path / "junk.db"
    junk.write_bytes(b"not a database")
    assert StaticIndex.replace_validators(junk, "ds", kept) is False


async def test_a_purge_while_a_304_updates_the_cached_validators(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with (
        MobilityFeedsClient(cache_dir=str(tmp_path)) as client,
        MobilityFeedsClient(cache_dir=str(tmp_path)) as purger,
    ):
        handle = await client.get_transit_feed_from_urls(url)
        try:
            replace = StaticIndex.replace_validators
            entered, release = threading.Event(), threading.Event()

            def held(*args: Any, **kwargs: Any) -> bool:
                entered.set()
                assert release.wait(10)
                return replace(*args, **kwargs)

            monkeypatch.setattr(StaticIndex, "replace_validators", held)
            mock_api.get(
                STATIC_PATH,
                status=304,
                headers={"Last-Modified": MODIFIED, "Vary": "*"},
            )
            refresh = asyncio.create_task(handle.refresh_static())
            assert await asyncio.to_thread(entered.wait, 10)
            purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))
            assert await asyncio.to_thread(_purging, feed_dir)
            release.set()
            # The handle is current all the same; the purge took the file.
            assert await refresh is False
            await purge
            assert handle._index.validators is None
        finally:
            handle.close()
    assert not feed_dir.exists()
