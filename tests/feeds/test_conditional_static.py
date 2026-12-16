"""Conditional static GET: a kept copy is revalidated, not downloaded again."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sqlite3
import tempfile
import threading
from collections.abc import Mapping
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

import aiohttp
import aiohttp.http
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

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
from aiomobilitydatabase.feeds._redirects import get_withholding
from aiomobilitydatabase.feeds._static_validators import (
    DatasetValidators,
    load_validators,
    save_validators,
)
from aiomobilitydatabase.feeds.static_index import StaticIndex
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
# A strong 304 selects a kept strong tag whatever else either carries.
STRONG = '"s1"'
NOW = datetime(2026, 8, 1, tzinfo=UTC)
FIXTURE_STOPS = {"S1", "S2", "S3", "ST1"}


def _gets(mock_api: MockApi, path: str = STATIC_PATH) -> list[RecordedRequest]:
    return [
        request
        for request in mock_api.requests
        if request.method == "GET" and request.path == path
    ]


def _sidecar(tmp_path: Path, url: str) -> Path:
    """Where validators are kept beside a direct URL's cached index."""
    return tmp_path / _direct_cache_key(url) / "static.validators.json"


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
    sidecar = _sidecar(tmp_path, url)
    stored = load_validators(sidecar)
    assert stored is not None
    dataset_id, kept = stored
    save_validators(sidecar, dataset_id, dataclasses.replace(kept, url_sha256="0" * 64))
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
    save_validators(
        tmp_path / "mdb-100" / "static.validators.json",
        dataset_id,
        _no_vary(mock_api.url(ZIP_PATH)),
    )
    # The catalog names another dataset at the same URL: the cached index's
    # validators are another dataset's, so they don't stand for this one.
    (await feeds_client_cached.get_transit_feed("mdb-100")).close()
    _first, second = _gets(mock_api, ZIP_PATH)
    assert "If-Modified-Since" not in second.headers


def test_the_sidecar_keeps_validators_for_one_dataset(tmp_path: Path) -> None:
    sidecar = tmp_path / "static.validators.json"
    kept = DatasetValidators(WEAK, MODIFIED, "ab" * 32, ("accept", "x-key"), "ef" * 32)
    replaced = DatasetValidators(None, LATER, "cd" * 32, (), "01" * 32)
    assert load_validators(sidecar) is None
    save_validators(sidecar, "ds", kept)
    assert load_validators(sidecar) == ("ds", kept)
    save_validators(sidecar, "other", replaced)
    assert load_validators(sidecar) == ("other", replaced)
    save_validators(sidecar, "other", None)  # nothing to keep: no sidecar
    assert not sidecar.exists()
    save_validators(sidecar, "other", None)  # nor one to remove
    assert list(tmp_path.iterdir()) == []  # no scratch file left behind


async def test_validators_are_kept_beside_the_index_not_in_it(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"ETag": WEAK, "Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        dataset_id, served = handle._index.dataset_id, handle._index.validators
        handle.close()
    key = request_sha256((), None)
    assert key is not None
    assert served == DatasetValidators(
        WEAK, MODIFIED, transit._url_sha256(url), (), key
    )
    assert load_validators(_sidecar(tmp_path, url)) == (dataset_id, served)
    db = tmp_path / _direct_cache_key(url) / "static.db"
    with sqlite3.connect(db) as conn:
        keys = {key for (key,) in conn.execute("SELECT key FROM meta")}
    conn.close()
    assert keys == {"dataset_id", "schema_version", "timezone"}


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

    monkeypatch.setattr(transit, "save_validators", _refuse)
    _serve_zip(mock_api, {"ETag": WEAK})  # the same bytes, so the same dataset
    events: list[StaticBuildProgress] = []
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        again = await client.get_transit_feed_from_urls(url, on_progress=events.append)
        try:
            assert {stop.id for stop in again.stops} == FIXTURE_STOPS
            # From the response, not read back from the file.
            served = again._index.validators
            assert served is not None
            assert served.etag == WEAK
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
    StaticIndex.build(zip_path, str(db), "ds", None).close()
    assert StaticIndex.stored_dataset(db) == "ds"
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE meta SET value = '0' WHERE key = 'schema_version'")
    conn.close()
    assert StaticIndex.stored_dataset(db) is None


def _record(**changes: object) -> dict[str, object]:
    """A sidecar's record; a change to ``...`` drops that key."""
    record: dict[str, object] = {
        "version": 1,
        "dataset_id": "ds",
        "etag": WEAK,
        "last_modified": MODIFIED,
        "url_sha256": "ab" * 32,
        "vary": ["accept"],
        "request_sha256": "ef" * 32,
    }
    record.update(changes)
    return {key: value for key, value in record.items() if value is not ...}


def test_no_stored_dataset_named_by_other_than_text(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    StaticIndex.build(zip_path, str(db), "ds", None).close()
    with sqlite3.connect(db) as conn:
        # A blob the TEXT column's affinity keeps as it is.
        conn.execute("UPDATE meta SET value = X'6473' WHERE key = 'dataset_id'")
    conn.close()
    assert StaticIndex.stored_dataset(db) is None


@pytest.mark.parametrize(
    ("changes", "etag", "last_modified"),
    [
        ({}, WEAK, MODIFIED),
        ({"etag": None}, None, MODIFIED),
        ({"last_modified": ...}, WEAK, None),
    ],
)
def test_a_sidecar_record_is_read_back(
    tmp_path: Path,
    changes: dict[str, object],
    etag: str | None,
    last_modified: str | None,
) -> None:
    sidecar = tmp_path / "static.validators.json"
    sidecar.write_text(json.dumps(_record(**changes)))
    assert load_validators(sidecar) == (
        "ds",
        DatasetValidators(etag, last_modified, "ab" * 32, ("accept",), "ef" * 32),
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"version": 2},
        {"version": True},  # equal to 1 in Python, not in JSON
        {"version": 1.0},
        {"version": "1"},
        {"version": ...},
        {"dataset_id": None},
        {"dataset_id": 7},
        {"etag": None, "last_modified": None},  # nothing to revalidate with
        {"etag": ..., "last_modified": ...},
        {"etag": 7},
        {"etag": ""},
        {"last_modified": ["x"]},
        {"last_modified": ""},
        {"url_sha256": None},
        {"url_sha256": ...},
        # Kept without a request key: what they may be sent with is unknown.
        {"request_sha256": None},
        {"request_sha256": ...},
        {"vary": "accept"},
        {"vary": [1]},
        {"vary": ...},
    ],
)
def test_a_sidecar_record_not_of_this_version_keeps_nothing(
    tmp_path: Path, changes: dict[str, object]
) -> None:
    sidecar = tmp_path / "static.validators.json"
    sidecar.write_text(json.dumps(_record(**changes)))
    assert load_validators(sidecar) is None


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"{",
        b"\xff\xfe",
        b"[]",
        b'"ds"',
        b'{"version": 1, "version": 1}',
        b"NaN",
        # No sidecar is so big, even one whose start reads as a record.
        json.dumps(_record()).encode() + b" " * (1 << 16) + b"}",
    ],
)
def test_a_sidecar_that_is_no_record_keeps_nothing(tmp_path: Path, raw: bytes) -> None:
    sidecar = tmp_path / "static.validators.json"
    sidecar.write_bytes(raw)
    assert load_validators(sidecar) is None


def test_a_sidecar_just_under_the_limit_is_read(tmp_path: Path) -> None:
    sidecar = tmp_path / "static.validators.json"
    record = json.dumps(_record()).encode()
    sidecar.write_bytes(b" " * ((1 << 16) - len(record)) + record)
    assert load_validators(sidecar) is not None


def _without_waiting(read: Any) -> list[object]:
    """Return what ``read()`` found, failing if it waited for a FIFO's writer.

    The thread turns a hang into a failure; a writer opened after it
    releases the thread.
    """
    found: list[object] = []
    reader = threading.Thread(target=lambda: found.append(read()), daemon=True)
    reader.start()
    reader.join(10)
    waited = reader.is_alive()
    if waited:
        os.close(os.open(read.fifo, os.O_WRONLY | os.O_NONBLOCK))
        reader.join(10)
    assert not waited
    return found


@pytest.mark.parametrize(("padding", "kept"), [(0, True), (1, False)])
def test_a_sidecar_read_in_short_chunks_is_judged_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, padding: int, kept: bool
) -> None:
    sidecar = tmp_path / "static.validators.json"
    record = json.dumps(_record()).encode()
    # Exactly the limit, or one byte past it with a record at its start.
    sidecar.write_bytes(record + b" " * ((1 << 16) - len(record) + padding))
    read = os.read
    with monkeypatch.context() as patched:  # os itself: undone at once
        patched.setattr(os, "read", lambda fd, n: read(fd, min(n, 1024)))
        found = load_validators(sidecar)
    assert (found is not None) is kept


@pytest.mark.parametrize("checked", [False, True])
def test_no_sidecar_where_the_path_is_no_regular_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, checked: bool
) -> None:
    (tmp_path / "dir").mkdir()
    assert load_validators(tmp_path / "dir") is None
    fifo = tmp_path / "static.validators.json"
    os.mkfifo(fifo)
    if checked:
        # As a FIFO swapped in after the path was checked would find it.
        monkeypatch.setattr(Path, "is_file", lambda _self: True)
    read = partial(load_validators, fifo)
    read.fifo = fifo  # type: ignore[attr-defined]
    assert _without_waiting(read) == [None]


def test_no_sidecar_from_a_fifo_holding_a_record(tmp_path: Path) -> None:
    fifo = tmp_path / "static.validators.json"
    os.mkfifo(fifo)
    held = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    try:
        writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        os.write(writer, json.dumps(_record()).encode())
        os.close(writer)
        # The record is there to be read, then the end: a FIFO all the same.
        assert load_validators(fifo) is None
    finally:
        os.close(held)


@pytest.mark.parametrize("step", ["open", "fstat", "read"])
def test_no_sidecar_where_it_cannot_be_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    sidecar = tmp_path / "static.validators.json"
    save_validators(sidecar, "ds", _no_vary("http://x/"))
    assert load_validators(sidecar) is not None

    def refused(*_args: Any, **_kwargs: Any) -> Any:
        raise PermissionError("not readable")

    with monkeypatch.context() as patched:  # os itself: undone at once
        patched.setattr(os, step, refused)
        found = load_validators(sidecar)
    assert found is None


def _refuse(*_args: Any) -> None:
    raise PermissionError("the cache is read-only")


def _no_vary(url: str) -> DatasetValidators:
    """Validators as a response with only Last-Modified, no Vary, leaves them."""
    key = request_sha256((), None)
    assert key is not None
    return DatasetValidators(None, MODIFIED, transit._url_sha256(url), (), key)


def _store_in_file(
    tmp_path: Path, url: str, dataset_id: str, validators: DatasetValidators
) -> None:
    """Keep ``validators`` beside the cached index, as another handle would."""
    save_validators(_sidecar(tmp_path, url), dataset_id, validators)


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
            # What the 304 confirmed is what the next refresh sends.
            assert handle._index.validators == _no_vary(url)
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
    sidecar = tmp_path / "mdb-100" / "static.validators.json"
    sidecar.parent.mkdir()
    dataset_id = GTFS_FEED["latest_dataset"]["id"]
    save_validators(sidecar, dataset_id, _no_vary(mock_api.url(ZIP_PATH)))
    handle = await feeds_client_cached.get_transit_feed("mdb-100")
    assert handle._index.dataset_id == dataset_id
    assert handle._index.validators is None
    handle.close()
    # The index the build installed replaced what was kept beside it.
    assert (tmp_path / "mdb-100" / "static.db").is_file()
    assert not sidecar.exists()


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
    assert load_validators(_sidecar(tmp_path, url)) is None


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


@pytest.mark.parametrize(
    ("defaults", "userinfo", "headers"),
    [
        pytest.param({}, "", {"X-Region": "eu"}, id="plain"),
        # aiohttp sets Host, never adds it: one is sent, the last.
        pytest.param(
            CIMultiDict([("Host", "a.example"), ("Host", "b.example")]),
            "",
            {},
            id="repeated-host",
        ),
        pytest.param(
            {"Host": "a.example"}, "", {"host": "b.example"}, id="host-replaced"
        ),
        # The URL's credentials go as Basic auth (get_withholding)...
        pytest.param({}, "u:p@", {}, id="url-credentials"),
        pytest.param({}, ":p@", {}, id="password-only"),
        # ... in place of an Authorization header.
        pytest.param(
            {}, "u:p@", {"authorization": "Bearer t"}, id="credentials-replace-header"
        ),
        # A name the caller's headers repeat goes once, its first value
        # (get_withholding sends them as a dict), credentials or not.
        pytest.param(
            {},
            "",
            CIMultiDict([("X-A", "1"), ("X-A", "2")]),
            id="repeated-request-header",
        ),
        pytest.param(
            {},
            "",
            CIMultiDict([("Host", "a.example"), ("Host", "b.example")]),
            id="repeated-request-host",
        ),
        pytest.param(
            {},
            "u:p@",
            CIMultiDict([("X-A", "1"), ("X-A", "2")]),
            id="repeated-request-header-with-credentials",
        ),
    ],
)
async def test_the_prediction_is_every_field_the_request_carries(
    defaults: Mapping[str, str], userinfo: str, headers: Mapping[str, str]
) -> None:
    # The oracle is the request as a server receives it: every field the
    # prediction names, with exactly its values, and nothing else but the
    # URL's own Host (which the URL names).
    received: list[CIMultiDictProxy[str]] = []

    async def record(request: web.Request) -> web.Response:
        received.append(request.headers)
        return web.Response(body=b"")

    app = web.Application()
    app.router.add_get("/gtfs.zip", record)
    async with TestServer(app) as server:
        url = str(server.make_url("/gtfs.zip")).replace("//", f"//{userinfo}", 1)
        async with aiohttp.ClientSession(headers=defaults) as session:
            predicted = predicted_fields(session, url, headers)
            async with get_withholding(
                session, url, params={}, headers=headers, total=None, secret=None
            ):
                pass
    assert predicted is not None
    (sent,) = received
    sent_fields = {
        name.lower(): tuple(sent.getall(name)) for name in sent if name != "Host"
    }
    if "host" in predicted:
        sent_fields["host"] = tuple(sent.getall("Host"))
    assert sent_fields == predicted


async def test_a_refresh_with_served_validators_for_another_url_uses_the_cached_file(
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


@pytest.mark.parametrize(
    ("userinfo", "headers"),
    [
        pytest.param("", {}, id="netrc-adds-credentials"),
        pytest.param("u:p@", {}, id="netrc-replaces-url-credentials"),
        pytest.param("", {"Authorization": "Bearer k"}, id="netrc-replaces-header"),
    ],
)
async def test_a_session_trusting_the_environment_is_refused(
    mock_api: MockApi,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    userinfo: str,
    headers: dict[str, str],
) -> None:
    """trust_env lets a .netrc entry for the host add credentials to a
    request, or replace its own (aiohttp 3.10 sends the netrc login; 3.14
    fails the request), with no per-request way to stop it: such a session
    is refused before anything is sent, as a session's auth is."""
    netrc = tmp_path / "netrc"
    netrc.write_text(f"machine {URL(mock_api.url()).host} login nu password np\n")
    monkeypatch.setenv("NETRC", str(netrc))
    url = mock_api.url(STATIC_PATH).replace("//", f"//{userinfo}", 1)
    async with (
        aiohttp.ClientSession(trust_env=True) as session,
        MobilityFeedsClient(session=session) as client,
    ):
        with pytest.raises(ValueError, match="trust_env") as caught:
            await client.get_transit_feed_from_urls(url, headers=headers)
        with pytest.raises(ValueError, match="trust_env"):
            async with get_withholding(
                session, url, params={}, headers=headers, total=None, secret=None
            ):
                pass
    assert mock_api.requests == []
    assert "np" not in str(caught.value)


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
        stored = load_validators(_sidecar(tmp_path, url))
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
    assert not _sidecar(tmp_path, url).exists()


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
        assert not _sidecar(tmp_path, url).exists()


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
    strong = DatasetValidators('"a"', None, "ab" * 32, (), key)
    # A weak 304 selects a kept strong tag (weak comparison), and its ETag
    # replaces the stored one; a Last-Modified it adds is kept.
    assert transit._revalidated(
        strong, {"ETag": 'W/"a"'}, NOW, {}
    ) == dataclasses.replace(strong, etag='W/"a"')
    assert transit._revalidated(
        strong, {"ETag": '"a"', "Last-Modified": MODIFIED}, NOW, {}
    ) == dataclasses.replace(strong, last_modified=MODIFIED)
    assert transit._revalidated(kept, {"Vary": "*"}, NOW, {}) is None
    assert transit._revalidated(kept, {"Cache-Control": "no-store"}, NOW, {}) is None


def test_what_a_response_keyed_by_unknown_fields_keeps() -> None:
    url = "http://example.test/gtfs.zip"
    varying = {"Last-Modified": MODIFIED, "Vary": "Accept"}
    assert transit._to_keep(varying, NOW, url, {}) is not None
    # A Vary over fields that can't be known can't be keyed: nothing kept.
    assert transit._to_keep(varying, NOW, url, None) is None
    assert transit._to_keep({"Last-Modified": MODIFIED}, NOW, url, None) is not None


def test_validators_are_kept_only_beside_the_dataset_named(tmp_path: Path) -> None:
    zip_path = tmp_path / "gtfs.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    db = tmp_path / "static.db"
    sidecar = tmp_path / "static.validators.json"
    StaticIndex.build(zip_path, str(db), "ds", None).close()
    kept = _no_vary("http://x/")
    transit._replace_kept(db, "other", kept)
    assert not sidecar.exists()
    transit._replace_kept(db, "ds", kept)
    assert load_validators(sidecar) == ("ds", kept)
    transit._replace_kept(db, "ds", None)
    assert not sidecar.exists()
    # No index there (a directory purged too), or none that can be read:
    # nothing kept, nothing raised.
    transit._replace_kept(tmp_path / "gone" / "static.db", "ds", kept)
    assert not (tmp_path / "gone").exists()
    junk = tmp_path / "junk"
    junk.mkdir()
    (junk / "static.db").write_bytes(b"not a database")
    transit._replace_kept(junk / "static.db", "ds", kept)
    assert not (junk / "static.validators.json").exists()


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
            replace = transit._replace_kept
            entered, release = threading.Event(), threading.Event()

            def held(*args: Any) -> None:
                entered.set()
                assert release.wait(10)
                replace(*args)

            monkeypatch.setattr(transit, "_replace_kept", held)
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


@pytest.mark.parametrize("left", ["missing", "other dataset", "torn"])
async def test_an_index_without_its_validators_beside_it_is_asked_unconditionally(
    mock_api: MockApi, tmp_path: Path, left: str
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (await client.get_transit_feed_from_urls(url)).close()
    sidecar = _sidecar(tmp_path, url)
    stored = load_validators(sidecar)
    assert stored is not None
    if left == "missing":
        # As a crash between the index's install and the write leaves it.
        sidecar.unlink()
    elif left == "other dataset":
        # As a crash leaves the previous dataset's beside a new index.
        save_validators(sidecar, "sha256:" + "0" * 64, stored[1])
    else:
        sidecar.write_bytes(json.dumps(_record())[:20].encode())
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    events: list[StaticBuildProgress] = []
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        (
            await client.get_transit_feed_from_urls(url, on_progress=events.append)
        ).close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers
    # The same bytes: the cached index opened, and what the response
    # offered is kept beside it again.
    assert {event.phase for event in events} == {StaticBuildPhase.DOWNLOAD}
    assert load_validators(sidecar) == stored


async def test_a_build_another_overtook_keeps_its_validators_for_neither(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    build = StaticIndex.build.__func__  # type: ignore[attr-defined]
    theirs = "sha256:" + "1" * 64

    def overtaken(
        cls: type[StaticIndex],
        zip_path: Path,
        db_target: str,
        _ours: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        # Another build of the target installs its dataset over ours.
        return build(cls, zip_path, db_target, theirs, *args, **kwargs)

    monkeypatch.setattr(StaticIndex, "build", classmethod(overtaken))
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            assert handle._index.dataset_id == theirs
            # This response's validators are not the other dataset's.
            assert handle._index.validators is None
        finally:
            handle.close()
    assert not _sidecar(tmp_path, url).exists()


async def test_an_open_from_the_cache_leaves_the_kept_validators(
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient, tmp_path: Path
) -> None:
    feed = with_base(GTFS_FEED, mock_api.url())
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    for _ in range(2):
        mock_api.get("/v1/feeds/mdb-100", payload=feed)
        mock_api.get("/v1/gtfs_feeds/mdb-100", payload=feed)
        mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[])
    _serve_zip(mock_api, path=ZIP_PATH)
    handle = await feeds_client_cached.get_transit_feed("mdb-100")
    dataset_id = handle._index.dataset_id
    handle.close()
    sidecar = tmp_path / "mdb-100" / "static.validators.json"
    kept = _no_vary(mock_api.url(ZIP_PATH))
    save_validators(sidecar, dataset_id, kept)
    # Opened from the cache, nothing asked: no response to keep any from.
    (await feeds_client_cached.get_transit_feed("mdb-100")).close()
    assert len(_gets(mock_api, ZIP_PATH)) == 1
    assert load_validators(sidecar) == (dataset_id, kept)


async def test_a_304_to_the_served_validators_rewrites_the_kept_ones(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"ETag": STRONG})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            mock_api.get(
                STATIC_PATH,
                status=304,
                headers={"ETag": STRONG, "Last-Modified": MODIFIED},
            )
            assert await handle.refresh_static() is False
            dataset_id, served = handle._index.dataset_id, handle._index.validators
        finally:
            handle.close()
    assert served is not None
    assert (served.etag, served.last_modified) == (STRONG, MODIFIED)
    assert load_validators(_sidecar(tmp_path, url)) == (dataset_id, served)


async def test_validators_the_cache_cannot_keep_still_serve_the_handle(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = mock_api.url(STATIC_PATH)
    monkeypatch.setattr(transit, "save_validators", _refuse)
    _serve_zip(mock_api, {"ETag": STRONG})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            built = handle._index.validators
            assert built is not None  # from the response that was built
            mock_api.get(
                STATIC_PATH,
                status=304,
                headers={"ETag": STRONG, "Last-Modified": MODIFIED},
            )
            assert await handle.refresh_static() is False
            mock_api.get(STATIC_PATH, status=304, headers={"ETag": STRONG})
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, revalidation, again = _gets(mock_api)
    assert revalidation.headers["If-None-Match"] == STRONG
    assert "If-Modified-Since" not in revalidation.headers
    # What the first 304 added, kept on the handle though not on disk.
    assert again.headers["If-Modified-Since"] == MODIFIED
    assert not _sidecar(tmp_path, url).exists()


@pytest.mark.parametrize("fails", ["ticket", "write"])
async def test_a_304_whose_validators_the_cache_cannot_take_still_updates_the_handle(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: str
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"ETag": STRONG})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            if fails == "ticket":
                taken = transit.ticket
                calls: list[object] = []

                def unreachable(*paths: Path) -> Any:
                    calls.append(paths)
                    if len(calls) > 1:  # the acquisition's, then the write's
                        raise OSError("the cache directory is unreachable")
                    return taken(*paths)

                monkeypatch.setattr(transit, "ticket", unreachable)
            else:
                monkeypatch.setattr(transit, "save_validators", _refuse)
            mock_api.get(
                STATIC_PATH,
                status=304,
                headers={"ETag": STRONG, "Last-Modified": MODIFIED},
            )
            assert await handle.refresh_static() is False
            served = handle._index.validators
            assert served is not None
            assert served.last_modified == MODIFIED
        finally:
            handle.close()


async def test_served_validators_the_request_rules_out_fall_back_to_nothing(
    mock_api: MockApi, tmp_path: Path
) -> None:
    url = mock_api.url(STATIC_PATH)
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        handle = await client.get_transit_feed_from_urls(url)
        try:
            kept = handle._index.validators
            assert kept is not None
            # For this URL, but keyed by request fields this request lacks;
            # the sidecar's are sendable, and must not be sent instead.
            handle._index.validators = dataclasses.replace(
                kept, request_sha256="0" * 64
            )
            assert load_validators(_sidecar(tmp_path, url)) is not None
            _serve_zip(mock_api)
            assert await handle.refresh_static() is False
        finally:
            handle.close()
    _first, again = _gets(mock_api)
    assert "If-Modified-Since" not in again.headers


async def test_a_catalog_source_named_by_its_bytes_keeps_no_validators(
    mock_api: MockApi, tmp_path: Path
) -> None:
    # A catalog source without a dataset id is named by the zip's sha256:
    # its unchanged download opens the cached index, and keeps nothing.
    source = transit._StaticSource(
        url=mock_api.url(STATIC_PATH),
        cache_key="mdb-100",
        dataset_id=None,
        timezone_name=None,
        headers=None,
    )
    sidecar = tmp_path / "mdb-100" / "static.validators.json"
    phases: list[set[StaticBuildPhase]] = []
    async with MobilityFeedsClient(cache_dir=str(tmp_path)) as client:
        for _ in range(2):
            _serve_zip(mock_api, {"Last-Modified": MODIFIED})
            events: list[StaticBuildProgress] = []
            loaded = await TransitFeedHandle._ensure_index_from_source(
                client, source, events.append
            )
            try:
                assert loaded.index.dataset_id.startswith("sha256:")
                assert loaded.index.validators is None
            finally:
                loaded.index.close()
            assert not sidecar.exists()
            phases.append({event.phase for event in events})
    # Built, then the matching download opened the cached index.
    assert phases == [
        {StaticBuildPhase.DOWNLOAD, StaticBuildPhase.INDEX},
        {StaticBuildPhase.DOWNLOAD},
    ]


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("client_too", [False, True])
async def test_a_close_while_the_scratch_directory_is_made_sends_no_get(
    mock_api: MockApi,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cached: bool,
    client_too: bool,
) -> None:
    _serve_zip(mock_api, {"Last-Modified": MODIFIED})
    client = MobilityFeedsClient(cache_dir=str(tmp_path) if cached else None)
    try:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        loop = asyncio.get_running_loop()
        made = tempfile.mkdtemp

        def closed_while_made(*args: Any, **kwargs: Any) -> str:
            # On the worker thread, while the refresh awaits it.
            handle.close()
            if client_too:
                asyncio.run_coroutine_threadsafe(client.close(), loop).result()
            return made(*args, **kwargs)

        monkeypatch.setattr(tempfile, "mkdtemp", closed_while_made)
        assert await handle.refresh_static() is False
        monkeypatch.setattr(tempfile, "mkdtemp", made)
        if client_too:
            assert client._session is None  # no session opened after the close
    finally:
        await client.close()
    assert len(_gets(mock_api)) == 1


class _WitnessedLock:
    """A handle's publish lock that tells when another thread waits for it."""

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self._loop_thread = threading.get_ident()
        self.waiting = threading.Event()

    def __enter__(self) -> None:
        if threading.get_ident() != self._loop_thread:
            self.waiting.set()
        self._lock.acquire()

    def __exit__(self, *_exc: object) -> None:
        self._lock.release()


class _ClosingSnapshot:
    """A snapshot whose read during the publish closes the handle off the loop.

    ``close()`` runs on a thread of its own, as Home Assistant may call
    it, in the middle of the swap's publish: the read goes on once the
    close waits for the publish lock the swap holds (``lock.waiting``).
    """

    def __init__(self, real: Any, handle: TransitFeedHandle, lock: _WitnessedLock):
        self._real = real
        self._handle = handle
        self._lock = lock
        self.closer: threading.Thread | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)

    @property
    def stops(self) -> Any:
        if self.closer is None:
            self.closer = threading.Thread(target=self._handle.close, daemon=True)
            self.closer.start()
            assert self._lock.waiting.wait(5)
        return self._real.stops


@pytest.mark.parametrize("first", ["close", "publish"])
async def test_an_off_loop_close_is_seen_by_the_publish_or_waits_for_it(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    """A close() from another thread lands before the swap's publish or
    inside it. Before, the publish sees it: nothing is published (False)
    and the new index is released. Inside, the close waits for the publish
    to end, and releases the index published (True). Either way the
    refresh's answer is what it did, and no index is left open."""
    _serve_zip(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        old_index = handle._index
        lock = _WitnessedLock(handle._publish_lock)
        monkeypatch.setattr(handle, "_publish_lock", lock)
        swap = TransitFeedHandle._swap_index
        raced: list[tuple[StaticIndex, _ClosingSnapshot]] = []

        async def racing(self: TransitFeedHandle, loaded: Any, *args: Any) -> bool:
            snapshot = _ClosingSnapshot(loaded.snapshot, self, lock)
            raced.append((loaded.index, snapshot))
            if first == "close":
                await asyncio.to_thread(self.close)
            return await swap(
                self, dataclasses.replace(loaded, snapshot=snapshot), *args
            )

        monkeypatch.setattr(TransitFeedHandle, "_swap_index", racing)
        _serve_zip(mock_api, body=_zip_with_extra_stop())
        published = await handle.refresh_static()
    [(new_index, snapshot)] = raced
    if first == "close":
        assert published is False
        assert snapshot.closer is None  # nothing published: nothing read
    else:
        assert published is True
        assert snapshot.closer is not None
        await asyncio.to_thread(snapshot.closer.join, 5)
    assert published is (handle._index is new_index)
    # A close the read lock defers runs on a thread of its own (no loop
    # where close() was called): wait for it, then probe in turn on the
    # read lock -- a connection used while another thread closes it can
    # crash the interpreter.
    for closing in threading.enumerate():
        if closing.name == "aiomobilitydatabase-index-close":
            await asyncio.to_thread(closing.join, 5)
    with handle._read_lock:
        for index in (old_index, new_index):
            with pytest.raises(sqlite3.ProgrammingError):
                index._conn.execute("SELECT 1")
