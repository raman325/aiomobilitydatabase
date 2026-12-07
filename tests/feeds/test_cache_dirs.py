"""Feed directory names, the reserved export name, and purges off the event loop."""

from __future__ import annotations

import asyncio
import inspect
import os
import shutil
import threading
from collections.abc import Callable
from pathlib import Path

import pytest

from aiomobilitydatabase.feeds import MobilityFeedsClient, _cache_dirs
from aiomobilitydatabase.feeds._cache_dirs import (
    EXPORT_DIR,
    DirectoryPurgedError,
    _changed,
    _key,
    _State,
    _states,
    feed_dir_problem,
    purge,
    purge_cache,
    run,
    ticket,
)
from aiomobilitydatabase.feeds.exceptions import FeedParseError
from aiomobilitydatabase.feeds.transit import _feed_dir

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


def test_a_short_name_resolving_to_the_export_directory_is_reserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # On NTFS an 8.3 short name such as PUBLIC~1 resolves to the long name.
    real_resolve = Path.resolve

    def resolve(self: Path, strict: bool = False) -> Path:
        if self.name == "PUBLIC~1":
            return real_resolve(self.parent, strict) / EXPORT_DIR
        return real_resolve(self, strict)

    monkeypatch.setattr(Path, "resolve", resolve)
    problem = feed_dir_problem(tmp_path, "PUBLIC~1")
    assert problem is not None
    assert problem.startswith("is reserved")
    with pytest.raises(ValueError, match="reserved"):
        purge_cache(tmp_path, "PUBLIC~1")


@pytest.mark.parametrize("key", [f"{EXPORT_DIR}::$INDEX_ALLOCATION", "mdb-1:data"])
def test_a_colon_on_windows_names_a_stream_and_escapes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    monkeypatch.setattr(_cache_dirs, "_WINDOWS", True)
    problem = feed_dir_problem(tmp_path, key)
    assert problem is not None
    assert problem.startswith("escapes")


def test_a_colon_elsewhere_is_part_of_the_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_cache_dirs, "_WINDOWS", False)
    assert feed_dir_problem(tmp_path, "mdb:1") is None


def test_a_write_after_a_purge_of_its_directory_does_not_start(tmp_path: Path) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    purge(tmp_path / "mdb-1", lambda: None)
    ran: list[bool] = []
    with pytest.raises(DirectoryPurgedError):
        run(held, lambda: ran.append(True))
    assert ran == []


@pytest.mark.parametrize("name", ["\uff0f", "a\uff0fb", "\uff0e\uff0e", "\u2025"])
def test_a_name_folding_to_a_separator_purges_only_its_own_directory(
    tmp_path: Path, name: str
) -> None:
    """NFKC turns a fullwidth solidus into ``/`` and a two-dot leader into
    ``..``: folded as one string, ``<root>/\uff0f`` was the root's key, and its
    purge interrupted every feed's writes and the export's."""
    assert feed_dir_problem(tmp_path, name) is None
    feed = ticket(tmp_path, tmp_path / "mdb-1")
    export = ticket(tmp_path, tmp_path / EXPORT_DIR)
    own = ticket(tmp_path, tmp_path / name)
    purge_cache(tmp_path, name)
    assert not feed.stale()
    assert not export.stale()
    assert own.stale()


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
    assert not thread.is_alive()
    purger.join(10)
    assert not purger.is_alive()
    assert removed == [True]
    assert discarded == ["index"]
    assert len(outcome) == 1


def test_a_failing_discard_still_raises_directory_purged(tmp_path: Path) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    started, release = threading.Event(), threading.Event()
    outcome: list[BaseException] = []

    def write() -> str:
        started.set()
        assert release.wait(10)
        return "index"

    def discard(_result: str) -> None:
        raise OSError("close failed")

    def writer() -> None:
        try:
            run(held, write, discard)
        except BaseException as err:  # the test asserts what it is
            outcome.append(err)

    thread = threading.Thread(target=writer)
    thread.start()
    assert started.wait(10)
    purger = threading.Thread(target=purge, args=(tmp_path / "mdb-1", lambda: None))
    purger.start()
    with _changed:
        assert _changed.wait_for(held._stale_locked, timeout=10)
    release.set()
    thread.join(10)
    assert not thread.is_alive()
    purger.join(10)
    assert not purger.is_alive()
    # The caller learns its directory was purged, with the close error chained.
    assert [type(err) for err in outcome] == [DirectoryPurgedError]
    assert isinstance(outcome[0].__cause__, OSError)


def test_a_purged_write_is_discarded_before_the_purge_deletes(tmp_path: Path) -> None:
    target = tmp_path / "mdb-1"
    held = ticket(tmp_path, target)
    started, release = threading.Event(), threading.Event()
    log: list[str] = []

    def write() -> str:
        started.set()
        assert release.wait(10)
        return "index"

    def discard(_result: str) -> None:
        with _changed:
            writing = _states[_key(target)].workers > 0
        log.append("discarded while writing" if writing else "discarded after")

    def writer() -> None:
        with pytest.raises(DirectoryPurgedError):
            run(held, write, discard)

    thread = threading.Thread(target=writer)
    thread.start()
    assert started.wait(10)
    purger = threading.Thread(
        target=purge, args=(target, lambda: log.append("removed"))
    )
    purger.start()
    with _changed:
        assert _changed.wait_for(held._stale_locked, timeout=10)
    release.set()
    thread.join(10)
    assert not thread.is_alive()
    purger.join(10)
    assert not purger.is_alive()
    # Still counted as a write when discarded: the purge waited for it.
    assert log == ["discarded while writing", "removed"]


def test_a_stale_ticket_raises_at_once_while_its_purge_deletes(
    tmp_path: Path,
) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    removing, release = threading.Event(), threading.Event()

    def remove() -> None:
        removing.set()
        assert release.wait(10)

    purger = threading.Thread(target=purge, args=(tmp_path / "mdb-1", remove))
    purger.start()
    assert removing.wait(10)
    refused = threading.Event()

    def writer() -> None:
        try:
            run(held, lambda: None)
        except DirectoryPurgedError:
            refused.set()

    thread = threading.Thread(target=writer)
    thread.start()
    # Refused while the purge is still deleting, not after it.
    assert refused.wait(10)
    release.set()
    thread.join(10)
    assert not thread.is_alive()
    purger.join(10)
    assert not purger.is_alive()


@pytest.fixture
def held_rmtree(monkeypatch: pytest.MonkeyPatch) -> tuple[threading.Event, ...]:
    """Hold the first rmtree call before it deletes, until released."""
    real_rmtree = shutil.rmtree
    inside, release = threading.Event(), threading.Event()
    calls: list[object] = []

    def rmtree(path: object, *args: object, **kwargs: object) -> None:
        calls.append(path)
        if len(calls) == 1:
            inside.set()
            assert release.wait(10)
        real_rmtree(path, *args, **kwargs)  # type: ignore[call-overload]

    monkeypatch.setattr(shutil, "rmtree", rmtree)
    return inside, release


def _purging(root: Path, feed_id: str | None, errors: list[BaseException]) -> None:
    try:
        purge_cache(root, feed_id)
    except BaseException as err:  # the test asserts there is none
        errors.append(err)


def test_a_purge_passes_over_what_another_purge_of_its_feed_deleted(
    tmp_path: Path, held_rmtree: tuple[threading.Event, ...]
) -> None:
    inside, release = held_rmtree
    (tmp_path / "mdb-1" / "nested").mkdir(parents=True)
    errors: list[BaseException] = []
    first = threading.Thread(target=_purging, args=(tmp_path, "mdb-1", errors))
    first.start()
    assert inside.wait(10)
    second = threading.Thread(target=_purging, args=(tmp_path, "mdb-1", errors))
    second.start()
    state = _states[_key(tmp_path / "mdb-1")]
    with _changed:
        assert _changed.wait_for(lambda: state.purges == 2, timeout=10)
    release.set()
    first.join(10)
    assert not first.is_alive()
    second.join(10)
    assert not second.is_alive()
    assert errors == []
    assert not (tmp_path / "mdb-1").exists()


class _Watched(_State):
    """A registry entry that signals when ``removing`` is read while set."""

    def __init__(self) -> None:
        self.saw_removing = threading.Event()
        super().__init__()

    def __getattribute__(self, name: str) -> object:
        value = object.__getattribute__(self, name)
        if name == "removing" and value:
            object.__getattribute__(self, "saw_removing").set()
        return value


def test_two_purges_of_one_feed_remove_one_after_the_other(tmp_path: Path) -> None:
    target = tmp_path / "mdb-1"
    state = _Watched()
    with _changed:
        _states[_key(target)] = state
    log: list[str] = []
    removing = threading.Event()

    def first_remove() -> None:
        log.append("first starts")
        removing.set()
        # The second purge reads ``removing`` while it is set, and waits.
        assert state.saw_removing.wait(10)
        log.append("first ends")

    def second_remove() -> None:
        log.append("second starts")
        state.saw_removing.set()  # a second remove that didn't wait frees the first

    first = threading.Thread(target=purge, args=(target, first_remove))
    first.start()
    assert removing.wait(10)
    second = threading.Thread(target=purge, args=(target, second_remove))
    second.start()
    first.join(10)
    assert not first.is_alive()
    second.join(10)
    assert not second.is_alive()
    assert log == ["first starts", "first ends", "second starts"]


def test_a_purge_of_everything_passes_over_a_feed_another_purge_deleted(
    tmp_path: Path, held_rmtree: tuple[threading.Event, ...]
) -> None:
    inside, release = held_rmtree
    (tmp_path / "mdb-1" / "nested").mkdir(parents=True)
    errors: list[BaseException] = []
    everything = threading.Thread(target=_purging, args=(tmp_path, None, errors))
    everything.start()
    # Held in its rmtree of mdb-1, which a feed purge then deletes whole.
    assert inside.wait(10)
    _purging(tmp_path, "mdb-1", errors)
    assert not (tmp_path / "mdb-1").exists()
    release.set()
    everything.join(10)
    assert not everything.is_alive()
    assert errors == []
    assert os.listdir(tmp_path) == []


def test_a_purge_of_everything_during_a_feed_purge_both_succeed(
    tmp_path: Path, held_rmtree: tuple[threading.Event, ...]
) -> None:
    inside, release = held_rmtree
    (tmp_path / "mdb-1" / "nested").mkdir(parents=True)
    (tmp_path / "mdb-2").mkdir()
    errors: list[BaseException] = []
    first = threading.Thread(target=_purging, args=(tmp_path, "mdb-1", errors))
    first.start()
    assert inside.wait(10)
    # Purging everything waits for no feed purge: it deletes mdb-1 first.
    _purging(tmp_path, None, errors)
    release.set()
    first.join(10)
    assert not first.is_alive()
    assert errors == []
    assert os.listdir(tmp_path) == []


def test_a_purge_still_raises_other_filesystem_errors(tmp_path: Path) -> None:
    (tmp_path / "mdb-1").write_text("not a feed directory")
    with pytest.raises(NotADirectoryError):
        purge_cache(tmp_path, "mdb-1")


def test_purging_everything_before_the_root_exists_stops_its_writes(
    tmp_path: Path,
) -> None:
    # A download in flight holds a ticket before its first write makes the
    # cache directory; a purge of everything meanwhile must still stop it.
    root = tmp_path / "cache"
    held = ticket(root, root / EXPORT_DIR)
    purge_cache(root, None)
    assert held.stale()
    with pytest.raises(DirectoryPurgedError):
        run(held, lambda: None)
    assert not root.exists()


def test_a_purge_of_a_directory_never_written_leaves_no_entry(tmp_path: Path) -> None:
    purge(tmp_path / "never", lambda: None)
    assert _key(tmp_path / "never") not in _states


def test_a_purge_keeps_the_entry_of_a_ticketed_directory(tmp_path: Path) -> None:
    held = ticket(tmp_path, tmp_path / "mdb-1")
    purge(tmp_path / "mdb-1", lambda: None)
    assert _key(tmp_path / "mdb-1") in _states
    assert held.stale()


def test_a_transit_ticket_covers_the_cache_root(tmp_path: Path) -> None:
    feed_dir, held = _feed_dir(tmp_path, "mdb-1")
    assert feed_dir.is_dir()
    purge(tmp_path, lambda: None)
    assert held.stale()


def _under_coverage() -> bool:
    """Whether coverage, not the library, made the spied call.

    Called from the spy: its own frame is skipped. Coverage's frames sit at
    the bottom of every stack under ``coverage run``, so the walk stops at
    the nearest library or tests frame rather than reaching them.
    """
    frame = inspect.currentframe()
    # From the spied call's caller outward, to the nearest coverage or
    # library frame: coverage's lookups run above whatever code it traces.
    frame = frame.f_back.f_back if frame and frame.f_back else None
    while frame is not None:
        module = str(frame.f_globals.get("__name__", ""))
        if module.startswith("coverage."):
            return True
        if module.startswith(("aiomobilitydatabase.", "tests.")):
            return False
        frame = frame.f_back
    return False


def _recording(
    original: Callable[..., object], name: str, calls: list[str]
) -> Callable[..., object]:
    """Wrap ``original`` to record ``name`` when called on a loop's thread.

    Calls coverage makes deciding whether to trace a file (it resolves the
    file's path when a function first runs) are not the library's.
    """

    def spy(*args: object, **kwargs: object) -> object:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            if not _under_coverage():
                calls.append(name)
        return original(*args, **kwargs)

    return spy


@pytest.fixture
def loop_fs_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record each filesystem call (Path or os) made on the event loop's thread."""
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
        monkeypatch.setattr(Path, name, _recording(getattr(Path, name), name, calls))
    for name in ("stat", "lstat", "scandir"):
        monkeypatch.setattr(
            os, name, _recording(getattr(os, name), f"os.{name}", calls)
        )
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
