"""Feed directory names, the reserved export name, and purges off the event loop."""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import Callable
from pathlib import Path

import pytest

from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds._cache_dirs import (
    EXPORT_DIR,
    DirectoryPurgedError,
    _changed,
    feed_dir_problem,
    purge,
    run,
    ticket,
)
from aiomobilitydatabase.feeds.exceptions import FeedParseError

from tests.feeds.fixtures import (
    GTFS_FEED,
    TOKEN_RESPONSE,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"


@pytest.mark.parametrize("key", ["mdb-100", "url-0123456789abcdef", "tld-5", "a.b"])
def test_a_bare_child_name_is_a_feed_directory(tmp_path: Path, key: str) -> None:
    assert feed_dir_problem(tmp_path, key) is None


@pytest.mark.parametrize("key", ["", ".", "..", "a/b", "a/../b", "/abs", "x\x00y"])
def test_anything_else_escapes(tmp_path: Path, key: str) -> None:
    problem = feed_dir_problem(tmp_path, key)
    assert problem is not None
    assert problem.startswith("escapes the cache directory")


@pytest.mark.parametrize(
    "key",
    [
        EXPORT_DIR,
        ".PUBLIC-CATALOG",
        ".Public-Catalog",
        ".public-catalog.",
        ".public-catalog ",
        "\uff0epublic-catalog",  # FULLWIDTH FULL STOP: NFKC folds it to "."
    ],
)
def test_the_export_directory_is_reserved_under_every_spelling(
    tmp_path: Path, key: str
) -> None:
    problem = feed_dir_problem(tmp_path, key)
    assert problem is not None
    assert problem.startswith("is reserved")


def test_a_symlinked_entry_escapes(tmp_path: Path) -> None:
    (tmp_path / "real").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "real")
    problem = feed_dir_problem(tmp_path, "link")
    assert problem is not None
    assert problem.startswith("escapes")


def test_a_write_after_a_purge_of_its_directory_does_not_start(tmp_path: Path) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    purge(tmp_path / "mdb-1", lambda: None)
    ran: list[bool] = []
    with pytest.raises(DirectoryPurgedError):
        run(held, lambda: ran.append(True))
    assert ran == []


def test_a_purge_of_another_feed_leaves_a_ticket_valid(tmp_path: Path) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    purge(tmp_path / "mdb-2", lambda: None)
    assert run(held, lambda: "done") == "done"


def test_a_purge_of_the_root_invalidates_every_feed(tmp_path: Path) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    purge(tmp_path, lambda: None)
    assert held.stale()


def test_a_purge_under_another_case_invalidates_the_ticket(tmp_path: Path) -> None:
    # One directory on APFS and NTFS, where resolve() keeps each spelling.
    held = ticket(tmp_path, tmp_path / "mdb-10")
    purge(tmp_path / "MDB-10", lambda: None)
    assert held.stale()


def test_a_purge_waits_for_a_running_write_and_its_result_is_discarded(
    tmp_path: Path,
) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    started, release = threading.Event(), threading.Event()
    discarded: list[str] = []
    removed: list[bool] = []
    outcome: list[BaseException] = []

    def write() -> str:
        started.set()
        assert release.wait(10)
        return "index"

    def writer() -> None:
        try:
            run(held, write, discarded.append)
        except DirectoryPurgedError as err:
            outcome.append(err)

    thread = threading.Thread(target=writer)
    thread.start()
    assert started.wait(10)
    purger = threading.Thread(
        target=purge, args=(tmp_path / "mdb-1", lambda: removed.append(True))
    )
    purger.start()
    # Wait (without polling) until the purge has bumped the generation; it
    # then waits for the write, so nothing is removed yet.
    with _changed:
        assert _changed.wait_for(held._stale_locked, timeout=10)
    assert removed == []
    release.set()
    thread.join(10)
    purger.join(10)
    assert removed == [True]
    assert discarded == ["index"]
    assert len(outcome) == 1


@pytest.fixture
def loop_fs_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record each filesystem call a Path makes on the event loop's thread."""
    calls: list[str] = []
    names = (
        "resolve",
        "is_symlink",
        "is_dir",
        "exists",
        "stat",
        "iterdir",
        "mkdir",
        "open",
        "read_bytes",
        "unlink",
    )
    for name in names:
        original = getattr(Path, name)

        def spy(
            self: Path,
            *args: object,
            _original: Callable[..., object] = original,
            _name: str = name,
            **kwargs: object,
        ) -> object:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                calls.append(_name)
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(Path, name, spy)
    return calls


async def test_purge_cache_touches_no_file_on_the_loop(
    mock_api: MockApi, tmp_path: Path, loop_fs_calls: list[str]
) -> None:
    for feed_id in ("mdb-100", "mdb-200"):
        (tmp_path / feed_id).mkdir()
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        loop_fs_calls.clear()
        await client.purge_cache("mdb-100")
        await client.purge_cache()
    assert loop_fs_calls == []
    assert await asyncio.to_thread(os.listdir, tmp_path) == []


async def test_opening_a_cached_feed_touches_no_file_on_the_loop(
    mock_api: MockApi, tmp_path: Path, loop_fs_calls: list[str]
) -> None:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"v1"'},
    )
    # The second open's HEAD names the dataset the cache holds: no GET.
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        loop_fs_calls.clear()
        built = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        built.close()
        cached = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        cached.close()
    assert loop_fs_calls == []


async def test_purging_the_reserved_name_is_refused(
    mock_api: MockApi, tmp_path: Path
) -> None:
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        with pytest.raises(ValueError, match="reserved"):
            await client.purge_cache(EXPORT_DIR)


async def test_a_catalog_id_naming_the_reserved_directory_is_refused(
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient, tmp_path: Path
) -> None:
    feed = with_base(GTFS_FEED, mock_api.url())
    feed["id"] = EXPORT_DIR
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=feed)
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=feed)
    mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[])
    with pytest.raises(FeedParseError, match="reserved"):
        await feeds_client_cached.get_transit_feed("mdb-100")
    assert not (tmp_path / EXPORT_DIR).exists()


async def test_a_catalog_id_with_a_separator_is_refused(
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient, tmp_path: Path
) -> None:
    feed = with_base(GTFS_FEED, mock_api.url())
    feed["id"] = "nested/feed"
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=feed)
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=feed)
    mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[])
    with pytest.raises(FeedParseError, match="escapes"):
        await feeds_client_cached.get_transit_feed("mdb-100")
    assert not (tmp_path / "nested").exists()
