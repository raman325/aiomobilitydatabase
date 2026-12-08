"""Cancel-safe opens: a cancelled or purged one leaves nothing open or on disk."""

from __future__ import annotations

import asyncio
import gc
import shutil
import sys
import tempfile
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import aiohttp
import pytest
from aiohttp import web

from aiomobilitydatabase.feeds import (
    MobilityFeedsClient,
    StaticBuildPhase,
    StaticBuildProgress,
    StaticDataInterruptedError,
    _cache_dirs,
    transit,
)
from aiomobilitydatabase.feeds.static_index import BuildCancelledError, StaticIndex
from aiomobilitydatabase.feeds.transit import (
    TransitFeedHandle,
    _direct_cache_key,
    _gated,
    _Handoff,
    _Scratch,
    _Snapshot,
    _worker,
)

from tests.feeds.fixtures import build_gtfs_zip_bytes
from tests.feeds.test_transit_vehicles_alerts import _mock_catalog, _mock_newer_dataset
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"


def _serve(mock_api: MockApi, etag: str = '"v1"') -> None:
    """One open's HEAD and GET of the direct dataset."""
    mock_api.head(STATIC_PATH, headers={"ETag": etag})
    mock_api.get(
        STATIC_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": etag},
    )


def _writers_in(db_target: str | Path) -> int:
    """How many registry writes run in the directory of ``db_target`` now."""
    with _cache_dirs._changed:
        state = _cache_dirs._states.get(_cache_dirs._key(Path(db_target).parent))
        return 0 if state is None else state.workers


def _logged_removals(monkeypatch: pytest.MonkeyPatch, log: list[str]) -> None:
    """Log ``"removed"`` when a feed purge has deleted its directory."""
    remove_tree = _cache_dirs._remove_tree

    def logged(target: Path) -> None:
        remove_tree(target)
        log.append("removed")

    monkeypatch.setattr(_cache_dirs, "_remove_tree", logged)


def _purging(feed_dir: Path) -> bool:
    """Wait until a purge of ``feed_dir`` has started (worker thread)."""
    key = _cache_dirs._key(feed_dir)
    with _cache_dirs._changed:
        return _cache_dirs._changed.wait_for(
            lambda: _cache_dirs._state(key).purges > 0, timeout=10
        )


async def _workers_settled() -> None:
    """Wait for every pending worker task; its done callbacks run first.

    A task runs its done callbacks in the order they were added: those the
    acquisition added when its awaiter left run before ``asyncio.wait``'s.
    """
    workers = [
        task
        for task in asyncio.all_tasks()
        if getattr(task.get_coro(), "__qualname__", "") == "to_thread"
    ]
    if workers:
        await asyncio.wait(workers)


class HeldBuild:
    """StaticIndex.build held at its start: until released, or until purged.

    ``cancelled`` is the build's check and ``writers`` the registry writes
    running in its directory as it started, both recorded on entry.
    """

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, *, until_purged: bool = False
    ) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()
        self.raised: list[BaseException] = []
        self.cancelled: Callable[[], bool] = lambda: False
        self.writers = 0
        build = StaticIndex.build.__func__  # type: ignore[attr-defined]

        def held(cls: type[StaticIndex], *args: Any, **kwargs: Any) -> StaticIndex:
            try:
                self.cancelled = kwargs["cancelled"]
                self.writers = _writers_in(args[1])
                self.entered.set()
                if until_purged:
                    # A purge notifies the registry's condition when it
                    # invalidates the ticket the build's check reads.
                    with _cache_dirs._changed:
                        assert _cache_dirs._changed.wait_for(
                            kwargs["cancelled"], timeout=10
                        )
                else:
                    assert self.release.wait(10)
                return build(cls, *args, **kwargs)
            except BaseException as err:
                self.raised.append(err)
                raise
            finally:
                self.finished.set()

        monkeypatch.setattr(StaticIndex, "build", classmethod(held))


class Closes:
    """Every StaticIndex.close, recorded; ``event`` is set on each.

    With a ``feed_dir``, ``writers`` records the registry writes running
    there as each close ran, and ``log`` gets ``"closed"`` once it is done.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        feed_dir: Path | None = None,
        log: list[str] | None = None,
    ) -> None:
        self.closed: list[StaticIndex] = []
        self.writers: list[int] = []
        self.event = threading.Event()
        close = StaticIndex.close

        def recorded(index: StaticIndex) -> None:
            if feed_dir is not None:
                self.writers.append(_writers_in(feed_dir / "static.db"))
            close(index)
            self.closed.append(index)
            if log is not None:
                log.append("closed")
            self.event.set()

        monkeypatch.setattr(StaticIndex, "close", recorded)


async def test_a_cancelled_build_stops_and_leaves_no_files(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    held = HeldBuild(monkeypatch)
    url = mock_api.url(STATIC_PATH)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        task = asyncio.create_task(client.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(held.entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        held.release.set()
        assert await asyncio.to_thread(held.finished.wait, 10)
    assert [type(err) for err in held.raised] == [BuildCancelledError]
    assert list((tmp_path / _direct_cache_key(url)).iterdir()) == []


async def test_a_cancelled_open_closes_the_index_it_opened(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        (await client.get_transit_feed_from_urls(url)).close()
        closes = Closes(monkeypatch, tmp_path / _direct_cache_key(url))
        entered, release = threading.Event(), threading.Event()
        opened: list[StaticIndex | None] = []
        open_cached = StaticIndex.open_cached.__func__  # type: ignore[attr-defined]

        def held_open(cls: type[StaticIndex], *args: Any) -> StaticIndex | None:
            entered.set()
            assert release.wait(10)
            index = open_cached(cls, *args)
            opened.append(index)
            return index

        monkeypatch.setattr(StaticIndex, "open_cached", classmethod(held_open))
        # The HEAD's ETag names the cached dataset: no GET, straight to the cache.
        mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
        task = asyncio.create_task(client.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        assert await asyncio.to_thread(closes.event.wait, 10)
    assert len(opened) == 1
    assert opened[0] is not None
    assert closes.closed == opened
    assert closes.writers == [1]  # closed on its thread, inside the ticket


async def test_no_progress_reaches_the_caller_after_a_cancelled_open(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    reporting, release, finished = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    build = StaticIndex.build.__func__  # type: ignore[attr-defined]

    def held(cls: type[StaticIndex], *args: Any, **kwargs: Any) -> StaticIndex:
        # The build's first INDEX report passed its cancelled check; it is
        # held before it reaches the loop, and queued once the open ended.
        zip_path, db_target, dataset_id, timezone_name, progress = args

        def report(done: int, total: int | None) -> None:
            if not reporting.is_set():
                reporting.set()
                assert release.wait(10)
            progress(done, total)

        try:
            return build(
                cls, zip_path, db_target, dataset_id, timezone_name, report, **kwargs
            )
        finally:
            finished.set()

    monkeypatch.setattr(StaticIndex, "build", classmethod(held))
    progress: list[StaticBuildProgress] = []
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        task = asyncio.create_task(
            client.get_transit_feed_from_urls(
                mock_api.url(STATIC_PATH), on_progress=progress.append
            )
        )
        assert await asyncio.to_thread(reporting.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        seen = len(progress)
        release.set()
        # The report is queued with call_soon_threadsafe before the thread
        # finishes, and this wait's own wake-up is queued after it: by the
        # time the wait returns, the gate has already dropped the report.
        assert await asyncio.to_thread(finished.wait, 10)
    assert len(progress) == seen
    assert all(item.phase is StaticBuildPhase.DOWNLOAD for item in progress)


async def test_the_download_goes_only_after_an_abandoned_build_finishes(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    held = HeldBuild(monkeypatch)
    removed = threading.Event()
    seen: list[tuple[bool, bool]] = []
    rmtree = shutil.rmtree

    def recorded_rmtree(path: Any, *args: Any, **kwargs: Any) -> None:
        # (the build had finished, the build was told to stop)
        seen.append((held.finished.is_set(), held.cancelled()))
        rmtree(path, *args, **kwargs)
        removed.set()

    monkeypatch.setattr(shutil, "rmtree", recorded_rmtree)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        task = asyncio.create_task(
            client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        )
        assert await asyncio.to_thread(held.entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert seen == []  # the build still reads the zip: nothing removed yet
        held.release.set()
        assert await asyncio.to_thread(removed.wait, 10)
    assert seen == [(True, True)]
    assert [type(err) for err in held.raised] == [BuildCancelledError]


async def test_a_purge_waits_for_a_running_build(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    held = HeldBuild(monkeypatch)
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        task = asyncio.create_task(opener.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(held.entered.wait, 10)
        # The build runs as a registry write in its directory ...
        assert held.writers == 1
        purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))

        def invalidated() -> bool:
            with _cache_dirs._changed:
                return _cache_dirs._changed.wait_for(held.cancelled, timeout=10)

        assert await asyncio.to_thread(invalidated)
        # ... so the purge, its ticket bumped, waits for it to end.
        assert await asyncio.to_thread(feed_dir.exists)
        assert not purge.done()
        held.release.set()
        with pytest.raises(StaticDataInterruptedError):
            await task
        await purge
    assert not await asyncio.to_thread(feed_dir.exists)


def test_a_reader_starting_after_the_release_reads_nothing(tmp_path: Path) -> None:
    # A build whose thread starts only after its acquisition ended: the
    # directory is already gone, so the build never runs.
    scratch = _Scratch(str(tmp_path))
    ran: list[bool] = []
    assert scratch.release() is True
    with pytest.raises(BuildCancelledError):
        scratch.reading(lambda: ran.append(True))()
    assert ran == []


def _library_threads() -> list[str]:
    return [
        thread.name
        for thread in threading.enumerate()
        if thread.name.startswith("aiomobilitydatabase-")
    ]


async def test_a_call_cancelled_after_its_work_landed_ends_once_discarded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The work finished, but its awaiter was cancelled before it woke: the
    cancelled call disposes of the result on the loop's default executor
    (which loop shutdown waits for) and ends only once that is done -- no
    untracked thread is left running."""
    entered, release, landed = threading.Event(), threading.Event(), threading.Event()
    discarded: list[tuple[str, threading.Thread]] = []
    real_run = _Handoff.run

    def run(self: _Handoff[str], work: Callable[[], str]) -> str:
        result = real_run(self, work)
        landed.set()  # after run() handed the result over: it has landed
        return result

    def work() -> str:
        entered.set()
        assert release.wait(10)
        return "index"

    def discard(result: str) -> None:
        discarded.append((result, threading.current_thread()))

    monkeypatch.setattr(_Handoff, "run", run)
    task = asyncio.create_task(_worker(work, discard))
    assert await asyncio.to_thread(entered.wait, 10)
    release.set()
    # Blocking the loop: the result lands, and the awaiter can't wake.
    assert landed.wait(10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert [result for result, _thread in discarded] == ["index"]
    assert discarded[0][1] is not threading.current_thread()
    assert discarded[0][1].name.startswith("asyncio")  # the default executor's
    assert _library_threads() == []


async def test_a_discard_that_fails_is_reported_to_the_loop() -> None:
    def discard(_result: str) -> None:
        raise RuntimeError("close failed")

    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        handoff: _Handoff[str] = _Handoff(discard)
        handoff.run(lambda: "index")
        await asyncio.wait(handoff.leave())
    finally:
        loop.set_exception_handler(previous)
    assert [type(context["exception"]) for context in reported] == [RuntimeError]
    assert "discard" in reported[0]["message"]


def test_without_a_running_loop_a_landed_result_is_discarded_on_a_thread() -> None:
    # leave() called off any loop: the discard still runs exactly once, and
    # not on the thread that left, on a thread interpreter exit waits for.
    discarded: list[tuple[str, threading.Thread]] = []
    done = threading.Event()

    def discard(result: str) -> None:
        discarded.append((result, threading.current_thread()))
        done.set()

    handoff: _Handoff[str] = _Handoff(discard)
    assert handoff.run(lambda: "index") == "index"
    assert discarded == []
    assert handoff.leave() == []
    assert handoff.leave() == []  # nothing landed since: nothing more to discard
    assert done.wait(10)
    assert [result for result, _thread in discarded] == ["index"]
    assert discarded[0][1] is not threading.current_thread()
    assert discarded[0][1].name == "aiomobilitydatabase-discard"
    # Not a daemon: interpreter exit waits for the close instead of dropping it.
    assert discarded[0][1].daemon is False


async def test_after_executor_shutdown_a_landed_result_is_discarded_on_a_thread() -> (
    None
):
    done = threading.Event()
    handoff: _Handoff[str] = _Handoff(lambda _result: done.set())
    handoff.run(lambda: "index")
    await asyncio.get_running_loop().shutdown_default_executor()
    assert handoff.leave() == []
    assert done.wait(10)


async def test_a_failing_leave_still_raises_the_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def failing_leave(self: _Handoff[str]) -> None:
        raise RuntimeError("close failed")

    monkeypatch.setattr(_Handoff, "leave", failing_leave)
    entered, release = threading.Event(), threading.Event()

    def work() -> str:
        entered.set()
        assert release.wait(10)
        raise BuildCancelledError  # an abandoned failure nobody raises

    # Types only: an exception kept here would keep _worker's frame, and the
    # abandoned future with it, from being collected and reported.
    caught: list[tuple[type[BaseException], type[BaseException] | None]] = []

    async def awaiting() -> str:
        try:
            return await _worker(work, lambda _result: None)
        except asyncio.CancelledError as err:
            context = err.__context__
            caught.append((type(err), None if context is None else type(context)))
            raise

    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        task = asyncio.create_task(awaiting())
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
        await asyncio.wait((task,))
        assert task.cancelled()
        del task
        release.set()
        await _workers_settled()
        gc.collect()  # an unretrieved failure is reported when collected
    finally:
        loop.set_exception_handler(previous)
    # The cancellation propagates; the failure stays visible as its context,
    # and the abandoned work's failure was marked seen before leave() ran.
    assert caught == [(asyncio.CancelledError, RuntimeError)]
    assert reported == []


def test_gated_progress_drops_every_call_after_the_end() -> None:
    seen: list[StaticBuildProgress] = []
    ended = threading.Event()
    emit = _gated(seen.append, ended)
    assert emit is not None
    first = StaticBuildProgress(
        phase=StaticBuildPhase.INDEX, done_bytes=1, total_bytes=None
    )
    emit(first)
    ended.set()
    emit(
        StaticBuildProgress(
            phase=StaticBuildPhase.INDEX, done_bytes=2, total_bytes=None
        )
    )
    assert seen == [first]


async def test_a_purge_from_another_client_interrupts_a_build(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    held = HeldBuild(monkeypatch, until_purged=True)
    url = mock_api.url(STATIC_PATH)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        task = asyncio.create_task(opener.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await purger.purge_cache(_direct_cache_key(url))
        with pytest.raises(StaticDataInterruptedError):
            await task
    assert [type(err) for err in held.raised] == [BuildCancelledError]
    assert not (tmp_path / _direct_cache_key(url)).exists()


async def test_a_cancelled_build_reports_nothing_to_the_loop(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    held = HeldBuild(monkeypatch)
    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        async with MobilityFeedsClient(cache_dir=tmp_path) as client:
            task = asyncio.create_task(
                client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
            )
            assert await asyncio.to_thread(held.entered.wait, 10)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            held.release.set()
            await _workers_settled()
        gc.collect()  # an unretrieved failure is reported when collected
    finally:
        loop.set_exception_handler(previous)
    assert [type(err) for err in held.raised] == [BuildCancelledError]
    assert reported == []


async def test_a_purge_waits_for_an_open_and_closes_what_it_opened(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        (await opener.get_transit_feed_from_urls(url)).close()
        log: list[str] = []
        closes = Closes(monkeypatch, feed_dir, log)
        _logged_removals(monkeypatch, log)
        entered, release = threading.Event(), threading.Event()
        writers: list[int] = []
        opened: list[StaticIndex | None] = []
        open_cached = StaticIndex.open_cached.__func__  # type: ignore[attr-defined]

        def held_open(
            cls: type[StaticIndex], db_path: Path, *args: Any
        ) -> StaticIndex | None:
            writers.append(_writers_in(db_path))
            entered.set()
            assert release.wait(10)
            index = open_cached(cls, db_path, *args)
            opened.append(index)
            return index

        monkeypatch.setattr(StaticIndex, "open_cached", classmethod(held_open))
        mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})  # straight to the cache
        task = asyncio.create_task(opener.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(entered.wait, 10)
        purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))
        assert await asyncio.to_thread(_purging, feed_dir)
        # The open runs as a registry write, so the purge waits for it ...
        assert writers == [1]
        assert await asyncio.to_thread(feed_dir.exists)
        assert not purge.done()
        release.set()
        # ... and what it opened under the purge is closed, never handed on.
        with pytest.raises(StaticDataInterruptedError):
            await task
        await purge
    assert len(opened) == 1
    assert opened[0] is not None
    assert closes.closed == opened
    # Closed while still a registry write: the purge deleted only after.
    assert closes.writers == [1]
    assert log == ["closed", "removed"]
    assert not feed_dir.exists()


async def test_a_build_a_purge_overtook_is_closed(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    log: list[str] = []
    closes = Closes(monkeypatch, feed_dir, log)
    _logged_removals(monkeypatch, log)
    built: list[StaticIndex] = []
    finished, release = threading.Event(), threading.Event()
    build = StaticIndex.build.__func__  # type: ignore[attr-defined]

    def held(cls: type[StaticIndex], *args: Any, **kwargs: Any) -> StaticIndex:
        # Past its last cancelled check: only the purge registry stops it now.
        index = build(cls, *args, **kwargs)
        built.append(index)
        finished.set()
        assert release.wait(10)
        return index

    monkeypatch.setattr(StaticIndex, "build", classmethod(held))
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        task = asyncio.create_task(opener.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(finished.wait, 10)
        purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))
        assert await asyncio.to_thread(_purging, feed_dir)
        assert not purge.done()
        release.set()
        with pytest.raises(StaticDataInterruptedError):
            await task
        await purge
    assert len(built) == 1
    assert closes.closed == built
    # Closed while still a registry write: the purge deleted only after.
    assert closes.writers == [1]
    assert log == ["closed", "removed"]


@pytest.mark.parametrize("cached", [False, True])
async def test_a_snapshot_that_fails_closes_its_index(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cached: bool
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        if cached:
            (await client.get_transit_feed_from_urls(url)).close()
            mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
        closes = Closes(monkeypatch)

        def fail(cls: type[_Snapshot], index: StaticIndex) -> _Snapshot:
            raise RuntimeError("snapshot failed")

        monkeypatch.setattr(_Snapshot, "of", classmethod(fail))
        with pytest.raises(RuntimeError, match="snapshot failed"):
            await client.get_transit_feed_from_urls(url)
    assert len(closes.closed) == 1


class Removals:
    """Every shutil.rmtree, logged as ``"removed"``; ``event`` is set on each."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, log: list[str]) -> None:
        self.paths: list[str] = []
        self.event = threading.Event()
        rmtree = shutil.rmtree

        def recorded(path: Any, *args: Any, **kwargs: Any) -> None:
            rmtree(path, *args, **kwargs)
            self.paths.append(str(path))
            log.append("removed")
            self.event.set()

        monkeypatch.setattr(shutil, "rmtree", recorded)


async def test_the_download_goes_only_after_an_abandoned_hash_finishes(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # No ETag anywhere: the download is identified by its sha256.
    mock_api.head(STATIC_PATH)
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    entered, release = threading.Event(), threading.Event()
    log: list[str] = []
    sha256_of_file = transit._sha256_of_file

    def held_hash(path: Path) -> str:
        entered.set()
        assert release.wait(10)
        digest = sha256_of_file(path)
        log.append("hashed")
        return digest

    monkeypatch.setattr(transit, "_sha256_of_file", held_hash)
    removals = Removals(monkeypatch, log)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        task = asyncio.create_task(
            client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        )
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert log == []  # the hash still reads the zip: nothing removed yet
        release.set()
        assert await asyncio.to_thread(removals.event.wait, 10)
    assert log == ["hashed", "removed"]


async def test_a_scratch_directory_made_after_a_cancel_is_removed(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The HEAD names a dataset nothing caches: on to the download.
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    entered, release = threading.Event(), threading.Event()
    made: list[str] = []
    mkdtemp = tempfile.mkdtemp

    def held_mkdtemp(*args: Any, **kwargs: Any) -> str:
        entered.set()
        assert release.wait(10)
        path = mkdtemp(*args, **kwargs)
        made.append(path)
        return path

    monkeypatch.setattr(tempfile, "mkdtemp", held_mkdtemp)
    log: list[str] = []
    removals = Removals(monkeypatch, log)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        task = asyncio.create_task(
            client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        )
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        assert await asyncio.to_thread(removals.event.wait, 10)
    assert removals.paths == made
    assert not await asyncio.to_thread(Path(made[0]).exists)


class _File:
    """A file the download writes, logging ``"closed"`` once closed."""

    def __init__(self, fp: Any, log: list[str]) -> None:
        self._fp = fp
        self._log = log

    def write(self, data: bytes) -> int:
        return int(self._fp.write(data))

    def close(self) -> None:
        self._fp.close()
        self._log.append("closed")


async def test_a_zip_opened_after_a_cancel_is_closed_before_its_directory_goes(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    entered, release = threading.Event(), threading.Event()
    log: list[str] = []
    path_open = Path.open

    def held_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self.name != "dataset.zip" or args[:1] != ("wb",):
            return path_open(self, *args, **kwargs)
        entered.set()
        assert release.wait(10)
        return _File(path_open(self, *args, **kwargs), log)

    monkeypatch.setattr(Path, "open", held_open)
    removals = Removals(monkeypatch, log)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        task = asyncio.create_task(
            client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        )
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert log == []  # the open is still running: nothing removed yet
        release.set()
        assert await asyncio.to_thread(removals.event.wait, 10)
    assert log == ["closed", "removed"]


async def test_an_open_both_cancelled_and_purged_is_closed_once(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        (await opener.get_transit_feed_from_urls(url)).close()
        closes = Closes(monkeypatch)
        entered, release = threading.Event(), threading.Event()
        opened: list[StaticIndex | None] = []
        open_cached = StaticIndex.open_cached.__func__  # type: ignore[attr-defined]

        def held_open(cls: type[StaticIndex], *args: Any) -> StaticIndex | None:
            entered.set()
            assert release.wait(10)
            index = open_cached(cls, *args)
            opened.append(index)
            return index

        monkeypatch.setattr(StaticIndex, "open_cached", classmethod(held_open))
        mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})  # straight to the cache
        task = asyncio.create_task(opener.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))
        assert await asyncio.to_thread(_purging, feed_dir)
        release.set()
        # Abandoned by its awaiter and overtaken by the purge: one close.
        await purge
    assert len(opened) == 1
    assert opened[0] is not None
    assert closes.closed == opened


async def test_a_failing_close_of_a_purged_build_is_chained_to_the_interruption(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    feed_dir = tmp_path / _direct_cache_key(url)
    finished, release = threading.Event(), threading.Event()
    build = StaticIndex.build.__func__  # type: ignore[attr-defined]
    close = StaticIndex.close

    def held(cls: type[StaticIndex], *args: Any, **kwargs: Any) -> StaticIndex:
        index = build(cls, *args, **kwargs)  # past its last cancelled check
        finished.set()
        assert release.wait(10)
        return index

    def failing_close(index: StaticIndex) -> None:
        close(index)
        raise OSError("close failed")

    monkeypatch.setattr(StaticIndex, "build", classmethod(held))
    monkeypatch.setattr(StaticIndex, "close", failing_close)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        task = asyncio.create_task(opener.get_transit_feed_from_urls(url))
        assert await asyncio.to_thread(finished.wait, 10)
        purge = asyncio.create_task(purger.purge_cache(_direct_cache_key(url)))
        assert await asyncio.to_thread(_purging, feed_dir)
        release.set()
        with pytest.raises(StaticDataInterruptedError) as caught:
            await task
        await purge
    assert isinstance(caught.value.__cause__, OSError)


async def test_close_during_a_refresh_build_never_publishes(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        held = HeldBuild(monkeypatch)
        _serve(mock_api, etag='"v2"')
        refresh = asyncio.create_task(handle.refresh_static())
        assert await asyncio.to_thread(held.entered.wait, 10)
        handle.close()
        held.release.set()
        assert await refresh is False
    assert [type(err) for err in held.raised] == [BuildCancelledError]


async def test_close_during_a_catalog_refresh_build_never_publishes(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    held = HeldBuild(monkeypatch)
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    assert await asyncio.to_thread(held.entered.wait, 10)
    handle.close()
    held.release.set()
    assert await refresh is False
    assert [type(err) for err in held.raised] == [BuildCancelledError]


async def test_close_between_the_build_and_the_swap_closes_the_new_index(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        closes = Closes(monkeypatch)
        built: list[Any] = []
        acquire = TransitFeedHandle._ensure_index_from_source.__func__  # type: ignore[attr-defined]

        async def close_first(cls: type, *args: Any, **kwargs: Any) -> Any:
            loaded = await acquire(cls, *args, **kwargs)
            built.append(loaded)
            handle.close()
            return loaded

        monkeypatch.setattr(
            TransitFeedHandle, "_ensure_index_from_source", classmethod(close_first)
        )
        _serve(mock_api, etag='"v2"')
        assert await handle.refresh_static() is False
    assert len(built) == 1
    assert built[0].index in closes.closed


async def test_a_refresh_cancelled_while_waiting_to_swap_closes_the_new_index(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        closes = Closes(monkeypatch)
        built: list[Any] = []
        acquired = asyncio.Event()
        acquire = TransitFeedHandle._ensure_index_from_source.__func__  # type: ignore[attr-defined]

        async def record(cls: type, *args: Any, **kwargs: Any) -> Any:
            loaded = await acquire(cls, *args, **kwargs)
            built.append(loaded)
            acquired.set()
            return loaded

        monkeypatch.setattr(
            TransitFeedHandle, "_ensure_index_from_source", classmethod(record)
        )
        _serve(mock_api, etag='"v2"')
        async with handle._guard.reader():
            refresh = asyncio.create_task(handle.refresh_static())
            # By the time this resumes, the refresh has run on to the
            # writer guard, which the reader held here keeps closed.
            await acquired.wait()
            refresh.cancel()
            with pytest.raises(asyncio.CancelledError):
                await refresh
        handle.close()
    assert built[0].index in closes.closed


async def test_a_cancel_after_a_publish_an_off_loop_close_raced_closes_the_new_index(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An off-loop close() that read the old index between the swap's check
    and its publish leaves the new index to the swap; a cancel while the old
    one closes must not leak it."""
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        closes = Closes(monkeypatch)
        built: list[Any] = []
        entered = threading.Event()
        release = threading.Event()
        old_index = handle._index
        close_old = old_index.close

        def parked_close() -> None:
            entered.set()
            assert release.wait(timeout=5)
            close_old()

        monkeypatch.setattr(old_index, "close", parked_close)
        swap = TransitFeedHandle._swap_index

        async def raced(self: TransitFeedHandle, loaded: Any, *args: Any) -> bool:
            built.append(loaded)
            # As an off-loop close() does before reading the index: the
            # flag is set, but _closed is not yet when the swap checks it.
            self._closing.set()
            return await swap(self, loaded, *args)

        monkeypatch.setattr(TransitFeedHandle, "_swap_index", raced)
        _serve(mock_api, etag='"v2"')
        refresh = asyncio.create_task(handle.refresh_static())
        assert await asyncio.to_thread(entered.wait, 5)
        refresh.cancel()
        with pytest.raises(asyncio.CancelledError):
            await refresh
        release.set()
        async with asyncio.timeout(10):
            while old_index not in closes.closed:  # noqa: ASYNC110
                await asyncio.sleep(0.01)  # the old index's close ends
        # Before any later close() of the handle, which would close it too.
        assert built[0].index in closes.closed
        handle.close()


async def test_refreshing_a_closed_handle_does_nothing(mock_api: MockApi) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        handle.close()
        # A newer dataset is there to fetch: only the closed check stops it.
        _serve(mock_api, etag='"v2"')
        requests = len(mock_api.requests)
        assert await handle.refresh_static() is False
        assert len(mock_api.requests) == requests


async def test_close_before_a_refresh_downloads_stops_it(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))

        async def close_while_probing(*_args: Any) -> str | None:
            handle.close()
            return 'etag:"v2"'

        monkeypatch.setattr(
            TransitFeedHandle,
            "_probe_direct_dataset_id",
            staticmethod(close_while_probing),
        )
        _serve(mock_api, etag='"v2"')
        requests = len(mock_api.requests)
        assert await handle.refresh_static() is False
        assert len(mock_api.requests) == requests  # no GET


@pytest.mark.skipif(
    sys.platform == "win32", reason="a purge can't delete an open index there"
)
async def test_a_purge_during_a_refresh_build_still_raises(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        handle = await opener.get_transit_feed_from_urls(url)
        held = HeldBuild(monkeypatch, until_purged=True)
        _serve(mock_api, etag='"v2"')
        refresh = asyncio.create_task(handle.refresh_static())
        assert await asyncio.to_thread(held.entered.wait, 10)
        await purger.purge_cache(_direct_cache_key(url))
        # Interrupted by a purge, not by close(): the caller hears of it.
        with pytest.raises(StaticDataInterruptedError):
            await refresh
        handle.close()
    assert [type(err) for err in held.raised] == [BuildCancelledError]


class _QueuedLock(asyncio.Lock):
    """A lock that says when a second caller has started waiting for it."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = asyncio.Event()

    async def acquire(self) -> bool:
        if self.locked():
            self.waiting.set()
        return await super().acquire()


async def test_a_refresh_queued_behind_one_close_stopped_does_nothing(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        lock = _QueuedLock()
        monkeypatch.setattr(handle, "_refresh_lock", lock)
        held = HeldBuild(monkeypatch)
        _serve(mock_api, etag='"v2"')
        first = asyncio.create_task(handle.refresh_static())
        assert await asyncio.to_thread(held.entered.wait, 10)
        # Past the closed check, it waits for the refresh holding the lock.
        second = asyncio.create_task(handle.refresh_static())
        await lock.waiting.wait()
        handle.close()
        requests = len(mock_api.requests)
        held.release.set()
        assert await first is False
        assert await second is False
        # A newer dataset is there to fetch: only the closed check stops it.
        assert len(mock_api.requests) == requests


async def test_a_refresh_cancelled_after_publishing_keeps_the_new_index(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        old_index = handle._index
        entered, release = threading.Event(), threading.Event()
        closes = Closes(monkeypatch)
        recorded = StaticIndex.close

        def held_close(index: StaticIndex) -> None:
            if index is old_index:
                entered.set()
                assert release.wait(10)
            recorded(index)

        monkeypatch.setattr(StaticIndex, "close", held_close)
        _serve(mock_api, etag='"v2"')
        refresh = asyncio.create_task(handle.refresh_static())
        # The new index is published; the old one's close is under way.
        assert await asyncio.to_thread(entered.wait, 10)
        refresh.cancel()
        with pytest.raises(asyncio.CancelledError):
            await refresh
        release.set()
        assert await asyncio.to_thread(closes.event.wait, 10)
        assert closes.closed == [old_index]
        assert handle._index is not old_index
        # The published index serves: a cancel after the publish left it open.
        assert await handle.get_routes_serving("S1") != []
        handle.close()


async def test_refreshing_a_closed_handle_waits_for_no_running_refresh(
    mock_api: MockApi,
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        handle.close()
        # Held as a refresh still downloading would hold it.
        async with handle._refresh_lock:
            # The timeout only turns a hang into a failure.
            assert await asyncio.wait_for(handle.refresh_static(), 10) is False


@pytest.mark.skipif(
    sys.platform == "win32", reason="a purge can't delete an open index there"
)
async def test_a_purge_during_a_catalog_refresh_build_still_raises(
    mock_api: MockApi,
    feeds_client_cached: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client_cached.get_transit_feed("mdb-100")
    held = HeldBuild(monkeypatch, until_purged=True)
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    assert await asyncio.to_thread(held.entered.wait, 10)
    await feeds_client_cached.purge_cache("mdb-100")
    # Interrupted by a purge, not by close(): the caller hears of it.
    with pytest.raises(StaticDataInterruptedError):
        await refresh
    handle.close()
    assert [type(err) for err in held.raised] == [BuildCancelledError]


def _held_answer(status: int) -> tuple[asyncio.Event, asyncio.Event, Any]:
    """A response held until ``answer`` is set; ``arrived`` says it was asked."""
    arrived, answer = asyncio.Event(), asyncio.Event()

    async def respond(_request: web.Request) -> web.StreamResponse:
        arrived.set()
        await answer.wait()
        return web.Response(status=status)

    return arrived, answer, respond


def _counted_reads(
    monkeypatch: pytest.MonkeyPatch,
    *,
    before: Callable[[int], Any] | None = None,
    after: Callable[[int], Any] | None = None,
) -> list[int]:
    """Count the dataset body's reads, awaiting ``before(n)``/``after(n)``.

    ``before(n)`` runs once read n is asked for, before it starts;
    ``after(n)`` once it returned.
    """
    reads: list[int] = []
    network = transit.network

    async def counted(awaitable: Any, url: str) -> Any:
        reads.append(len(reads) + 1)
        if before is not None:
            await before(len(reads))
        chunk = await network(awaitable, url)
        if after is not None:
            await after(len(reads))
        return chunk

    monkeypatch.setattr(transit, "network", counted)
    return reads


BIG_BODY = bytes(4 << 20)  # 64 reads of 64 KiB: never parsed, only counted


async def test_a_close_while_the_dataset_get_waits_returns_false_on_a_503(
    mock_api: MockApi,
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        arrived, answer, respond = _held_answer(503)
        mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
        mock_api.get(STATIC_PATH, respond=respond)
        refresh = asyncio.create_task(handle.refresh_static())
        await arrived.wait()
        handle.close()
        answer.set()
        assert await refresh is False


async def test_a_close_while_the_catalog_record_is_read_returns_false_on_a_503(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    arrived, answer, respond = _held_answer(503)
    mock_api.get("/v1/gtfs_feeds/mdb-100", respond=respond)
    refresh = asyncio.create_task(handle.refresh_static())
    await arrived.wait()
    handle.close()
    answer.set()
    assert await refresh is False


async def test_a_client_closed_mid_body_after_its_handle_returns_false(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        rest = asyncio.Event()

        async def first_byte_only(request: web.Request) -> web.StreamResponse:
            resp = web.StreamResponse(headers={"Content-Type": "application/zip"})
            resp.content_length = len(BIG_BODY)
            await resp.prepare(request)
            await resp.write(BIG_BODY[:1])
            await rest.wait()  # the client is gone by then
            return resp

        mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
        mock_api.get(STATIC_PATH, respond=first_byte_only)

        async def unload_before_the_second(n: int) -> None:
            if n == 2:
                # Home Assistant's unload order: the handle, then the
                # client, landing past the transfer's own closed check.
                handle.close()
                await client.close()

        reads = _counted_reads(monkeypatch, before=unload_before_the_second)
        assert await handle.refresh_static() is False
        rest.set()
    assert reads == [1, 2]


async def test_a_close_on_the_first_chunk_stops_the_transfer(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
        mock_api.get(
            STATIC_PATH,
            body=BIG_BODY,
            content_type="application/zip",
            headers={"ETag": '"v2"'},
        )

        async def close_after_the_first(n: int) -> None:
            if n == 1:
                handle.close()

        reads = _counted_reads(monkeypatch, after=close_after_the_first)
        assert await handle.refresh_static() is False
    assert reads == [1]


@pytest.mark.skipif(
    sys.platform == "win32", reason="a purge can't delete an open index there"
)
async def test_a_purge_mid_download_on_an_open_handle_still_raises(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    url = mock_api.url(STATIC_PATH)
    async with (
        MobilityFeedsClient(cache_dir=tmp_path) as opener,
        MobilityFeedsClient(cache_dir=tmp_path) as purger,
    ):
        handle = await opener.get_transit_feed_from_urls(url)
        mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
        mock_api.get(
            STATIC_PATH,
            body=BIG_BODY,
            content_type="application/zip",
            headers={"ETag": '"v2"'},
        )

        async def purge_after_the_first(n: int) -> None:
            if n == 1:
                await purger.purge_cache(_direct_cache_key(url))

        reads = _counted_reads(monkeypatch, after=purge_after_the_first)
        # Interrupted by a purge, not by close(): the caller hears of it,
        # and the rest of the body is never read.
        with pytest.raises(StaticDataInterruptedError):
            await handle.refresh_static()
        handle.close()
    assert reads == [1]


class _Opens:
    """Every StaticIndex.open_cached call, recorded by dataset id."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.asked: list[str] = []
        open_cached = StaticIndex.open_cached.__func__  # type: ignore[attr-defined]

        def recorded(cls: type[StaticIndex], *args: Any) -> StaticIndex | None:
            self.asked.append(args[1])
            return open_cached(cls, *args)

        monkeypatch.setattr(StaticIndex, "open_cached", classmethod(recorded))


async def test_a_close_before_the_cache_is_read_opens_nothing(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))

        async def close_while_probing(*_args: Any) -> str | None:
            handle.close()
            return 'etag:"v2"'

        monkeypatch.setattr(
            TransitFeedHandle,
            "_probe_direct_dataset_id",
            staticmethod(close_while_probing),
        )
        opens = _Opens(monkeypatch)
        assert await handle.refresh_static() is False
    assert opens.asked == []


async def test_a_close_during_the_hash_opens_nothing(
    mock_api: MockApi, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient(cache_dir=tmp_path) as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        # No validators: the download's hash names the dataset.
        mock_api.head(STATIC_PATH)
        mock_api.get(
            STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
        )
        sha256_of_file = transit._sha256_of_file
        hashing, closed = threading.Event(), threading.Event()

        def held_hash(path: Path) -> str:
            hashing.set()
            assert closed.wait(10)
            return sha256_of_file(path)

        monkeypatch.setattr(transit, "_sha256_of_file", held_hash)
        opens = _Opens(monkeypatch)
        refresh = asyncio.create_task(handle.refresh_static())
        assert await asyncio.to_thread(hashing.wait, 10)
        handle.close()
        closed.set()
        assert await refresh is False
    assert opens.asked == []


def _one_byte_then(rest: asyncio.Event) -> Any:
    """A dataset body that sends one byte, then stalls until ``rest`` is set."""

    async def respond(request: web.Request) -> web.StreamResponse:
        resp = web.StreamResponse(headers={"Content-Type": "application/zip"})
        resp.content_length = len(BIG_BODY)
        await resp.prepare(request)
        await resp.write(BIG_BODY[:1])
        await rest.wait()  # the client is gone by then
        return resp

    return respond


class _ResponseCloses:
    """Every aiohttp ClientResponse.close, counted (installed before the GET)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.count = 0
        self.threads: list[int] = []
        close = aiohttp.ClientResponse.close

        def counted(resp: aiohttp.ClientResponse) -> None:
            self.count += 1
            self.threads.append(threading.get_ident())
            close(resp)

        monkeypatch.setattr(aiohttp.ClientResponse, "close", counted)


async def _stalled_refresh(
    mock_api: MockApi,
    handle: TransitFeedHandle,
    monkeypatch: pytest.MonkeyPatch,
    rest: asyncio.Event,
) -> asyncio.Task[bool]:
    """A refresh whose second body read waits on a stalled source."""
    mock_api.head(STATIC_PATH, headers={"ETag": '"v2"'})
    mock_api.get(STATIC_PATH, respond=_one_byte_then(rest))
    waiting = asyncio.Event()

    async def note(n: int) -> None:
        if n == 2:
            waiting.set()

    _counted_reads(monkeypatch, before=note)
    refresh = asyncio.create_task(handle.refresh_static())
    # When this resumes, the second read has started and waits for data.
    await waiting.wait()
    return refresh


async def test_closing_the_handle_then_the_client_ends_a_stalled_read(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    # A read timer long past the wait below: only the abort can end it.
    async with MobilityFeedsClient(request_timeout=60) as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        rest = asyncio.Event()
        refresh = await _stalled_refresh(mock_api, handle, monkeypatch, rest)
        handle.close()
        await client.close()  # a closed client's read timer never fires
        # The timeout only turns a hang into a failure.
        assert await asyncio.wait_for(refresh, 10) is False
        rest.set()


async def test_closing_the_handle_ends_a_stalled_read_at_once(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient(request_timeout=60) as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        rest = asyncio.Event()
        closes = _ResponseCloses(monkeypatch)
        refresh = await _stalled_refresh(mock_api, handle, monkeypatch, rest)
        before = closes.count
        handle.close()
        # On the loop, the abort runs within close() itself.
        assert closes.count == before + 1
        assert await asyncio.wait_for(refresh, 10) is False
        rest.set()


async def test_closing_the_handle_off_the_loop_ends_a_stalled_read(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient(request_timeout=60) as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        rest = asyncio.Event()
        closes = _ResponseCloses(monkeypatch)
        refresh = await _stalled_refresh(mock_api, handle, monkeypatch, rest)
        before = len(closes.threads)
        await asyncio.to_thread(handle.close)
        assert await asyncio.wait_for(refresh, 10) is False
        # The abort ran on the loop's thread, not the closing one.
        assert closes.threads[before:]
        assert set(closes.threads[before:]) == {threading.get_ident()}
        rest.set()


async def test_an_abort_registered_after_the_close_runs_at_once() -> None:
    closing = transit._Closing()
    closing.set()
    ran: list[str] = []
    with closing.aborting(lambda: ran.append("aborted")):
        assert ran == ["aborted"]
    assert ran == ["aborted"]


async def test_a_finished_transfer_leaves_no_abort_for_a_later_close(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        closes = _ResponseCloses(monkeypatch)
        _serve(mock_api, etag='"v2"')
        assert await handle.refresh_static() is True
        before = closes.count
        handle.close()
        assert closes.count == before  # no stale resp.close
        await _workers_settled()
        assert closes.count == before


def test_an_abort_on_a_closed_loop_is_skipped() -> None:
    closing = transit._Closing()
    ran: list[str] = []
    entered: list[Any] = []

    async def register() -> None:
        aborting = closing.aborting(lambda: ran.append("aborted"))
        aborting.__enter__()
        entered.append(aborting)  # left registered as its loop closes

    asyncio.run(register())
    closing.set()  # off any loop: the registering loop is closed
    assert ran == []


async def test_a_second_close_runs_no_abort_again() -> None:
    closing = transit._Closing()
    ran: list[str] = []
    with closing.aborting(lambda: ran.append("aborted")):
        closing.set()
        closing.set()
    assert ran == ["aborted"]
