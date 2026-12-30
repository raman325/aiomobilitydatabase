"""TransitFeedHandle: schedule + realtime snapshots for one transit feed."""

from __future__ import annotations

import asyncio
import bisect
import copy
import hashlib
import heapq
import itertools
import shutil
import sqlite3
import tempfile
import threading
from collections import Counter
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from enum import Enum
from functools import cached_property, partial
from http import HTTPStatus
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NamedTuple

from google.transit import gtfs_realtime_pb2

from ..exceptions import MobilityDatabaseError
from ..models import (
    DataType,
    EntityType,
    GtfsFeed,
    GtfsRtFeed,
    LatestDataset,
    SourceInfo,
)
from ._cache_dirs import DirectoryPurgedError, Ticket, feed_dir_problem, run, ticket
from ._freshness import (
    Fields,
    FreshnessCache,
    Response,
    Validators,
    _etag,
    header_fields,
    predicted_fields,
    request_sha256,
    reuse_forbidden,
    revalidates,
    validators_to_keep,
    vary_of,
)
from ._realtime_sources import fetched, is_live, key_applies, takes_api_key
from ._redirects import get_withholding, network, refused
from ._static_validators import DatasetValidators, load_validators, save_validators
from ._stations import group_stations
from ._urls import (
    _require_http_url,  # deliberate friend access: shared data-origin URL guard
    redact,
)
from .const import STATIC_DB_FILENAME, STATIC_VALIDATORS_FILENAME
from .exceptions import (
    FeedClosedError,
    FeedParseError,
    MobilityFeedsError,
    SourceAuthenticationError,
    SourceConnectionError,
    StaticDataInterruptedError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
)
from .geo import (
    Circle,
    PointGrid,
    great_circle_m,
    in_circle,
    polygon_overlaps_circle,
)
from .models import (
    Agency,
    AlertsQuery,
    ArrivalsQuery,
    BookingRule,
    EntitySelector,
    FeedInfo,
    FlexLocation,
    Frequency,
    LocationGroup,
    NearbyStation,
    OnDemandService,
    OnDemandWindow,
    PickupDropOffType,
    PublicGtfsFeed,
    PublicGtfsRtFeed,
    Route,
    ServiceAlert,
    StaticBuildPhase,
    StaticBuildProgress,
    StationGroup,
    Stop,
    StopArrival,
    TripQuery,
    TripSelector,
    UpcomingTrip,
    VehiclePosition,
    WheelchairAccess,
)
from .rt import (
    Modification,
    RealtimeCall,
    RealtimeTrip,
    TripModifications,
    TripPredictions,
    TripUpdateEntry,
    TripUpdateKey,
    TripUpdateRecord,
    TripUpdates,
    alerts_from_message,
    feed_request_fields,
    feed_timestamp,
    fetch_feed_message,
    gtfs_time,
    indexed_trip_updates,
    resolve_trip_predictions,
    stated_copy_calls,
    stops_from_message,
    trip_modifications_from_message,
    trip_update_records,
    vehicle_run_claims,
    vehicles_from_message,
    whole_seconds,
)
from .static_index import (
    _EARLIEST_INSTANT,
    _LATEST_INSTANT,
    BuildCancelledError,
    DamagedIndexError,
    DatableCall,
    FrequencyTemplate,
    OnDemandRow,
    RunDayIndex,
    ScheduledDeparture,
    ScheduledTrip,
    SlotRun,
    StaticIndex,
    TripCall,
    TripInstanceCalls,
    TripSummary,
    gtfs_time_offset,
    repetition_trip_id,
)
from .static_index import _shifted as _shifted_secs

if TYPE_CHECKING:
    from .client import MobilityFeedsClient

_PROGRESS_CHUNK_BYTES = 262_144
_CACHE_KEY_HASH_CHARS = 16

# Direct-URL RT feeds advertise every entity type: capabilities are unknown
# without a catalog record, so every fetch tries all parsers and absent
# types simply yield nothing.


@dataclass
class _RtMemo:
    """One query's realtime fetches: parses by url, failures by request."""

    # One url's bytes serve every layer that declares it.
    messages: dict[str, gtfs_realtime_pb2.FeedMessage] = field(default_factory=dict)
    # A failure speaks only for a request sent exactly the same way; see
    # _failure_key. TransitFeedHandle._raises weighs only the error, which
    # records what its request carried, so a replay makes the first fetch's
    # decision.
    failures: dict[tuple[str, int | None, str | None], MobilityFeedsError] = field(
        default_factory=dict
    )


def _failure_key(
    source: SourceInfo, url: str, api_key: str | None
) -> tuple[str, int | None, str | None]:
    """Identify how a request to ``source`` is sent, for remembering failures.

    The url, plus how the key is placed when it is sent at all. A request
    without the key is the same request whatever the source's auth fields
    say, and two sources that place the key differently are not.
    """
    if key_applies(source.authentication_type, source.api_key_parameter_name, api_key):
        return url, source.authentication_type, source.api_key_parameter_name
    return url, None, None


def _detached(err: MobilityFeedsError) -> MobilityFeedsError:
    """Return ``err`` as :attr:`TransitFeedHandle.realtime_errors` keeps it.

    A shallow copy, its cause and context kept, without the traceback: the
    frames would keep the handle and the parsed messages alive. ``err``
    itself is left alone, so a caller it is raised to still gets its
    traceback. Every feeds error copies faithfully: each passes its message
    alone to ``Exception.__init__``, so ``args`` rebuilds it, and its other
    fields are attributes, which the copy shares (``__notes__`` aside,
    which gets a list of its own).
    """
    detached = copy.copy(err)
    detached.__cause__ = err.__cause__
    detached.__context__ = err.__context__
    detached.__suppress_context__ = err.__suppress_context__
    if (notes := getattr(err, "__notes__", None)) is not None:
        # Its own list: a note the caller adds to ``err`` stays off the copy.
        detached.__notes__ = list(notes)
    return detached.with_traceback(None)


def _require_interval(rt_min_interval: timedelta) -> None:
    """Reject a negative budget before any download or index build."""
    if rt_min_interval < timedelta(0):
        raise ValueError(f"rt_min_interval must not be negative: {rt_min_interval}")


def _direct_cache_key(static_url: str) -> str:
    """Cache-directory name for a direct static URL: ``url-<sha256[:16]>``.

    A hash rather than the URL itself: URLs contain path separators and
    other filesystem-hostile characters, while a fixed-length hex prefix
    can never carry traversal components -- so purge_cache's (and
    _ensure_index_from_source's) path-containment guard keeps working
    unchanged. This key is what :attr:`TransitFeedHandle.static_feed_id`
    returns for direct handles, so consumers can purge with it.
    """
    digest = hashlib.sha256(static_url.encode()).hexdigest()
    return f"url-{digest[:_CACHE_KEY_HASH_CHARS]}"


def _public_rt_feed(feed: PublicGtfsRtFeed) -> GtfsRtFeed:
    """Convert a public export's GTFS Realtime row to the catalog API's model.

    The handle's realtime machinery reads ``GtfsRtFeed``. The public model's
    fields mean what the API's same-named fields mean, so they carry over
    unchanged. The export does not carry ``seasonal``, so the converted
    record reports its default, False: the field is not meaningful for
    public handles.
    """
    return GtfsRtFeed(
        id=feed.id,
        data_type=DataType.GTFS_RT,
        provider=feed.provider,
        feed_contact_email=feed.feed_contact_email,
        source_info=feed.source_info,
        redirects=feed.redirects,
        status=feed.status,
        official=feed.official,
        feed_name=feed.feed_name,
        note=feed.note,
        entity_types=feed.entity_types,
        feed_references=feed.feed_references,
    )


def _sha256_of_file(path: Path) -> str:
    """Hash a downloaded zip (synchronous: call via ``asyncio.to_thread``)."""
    digest = hashlib.sha256()
    with path.open("rb") as fp:
        while chunk := fp.read(1 << 16):
            digest.update(chunk)
    return digest.hexdigest()


def _feed_dir(root: Path, key: str) -> tuple[Path, Ticket]:
    """Check a feed key, take a write ticket and make its directory (worker thread).

    The key is catalog or export data (or a generated ``url-`` hash): the
    check refuses one that escapes ``root`` or names the export's
    directory, as a data problem (FeedParseError), before anything is made.
    ``run`` raises ``DirectoryPurgedError`` when a purge comes between the
    ticket and the ``mkdir``.
    """
    if (problem := feed_dir_problem(root, key)) is not None:
        raise FeedParseError(f"The feed id {problem}")
    feed_dir = root / key
    held = ticket(root, feed_dir)
    run(held, lambda: feed_dir.mkdir(parents=True, exist_ok=True))
    return feed_dir, held


class _Scratch:
    """A download's temporary directory, removed once nothing reads it.

    The zip's open, its hash and the build each read it on a worker
    thread (:meth:`reading`), and the acquisition calls :meth:`release`
    when it ends. Whichever comes last removes the directory: the
    acquisition when nothing reads it, else the last reader's thread
    once it is done. Never under a reader, and never left to the loop,
    which may be shutting down by then.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._readers = 0
        self._released = False

    def reading[T](self, work: Callable[[], T]) -> Callable[[], T]:
        """Return ``work`` counted as a reader of the directory (worker thread).

        A reader starting after :meth:`release` reads nothing: the
        directory is gone or going, and it raises :class:`BuildCancelledError`.
        """

        def read() -> T:
            self._enter()
            try:
                return work()
            finally:
                if self._leave():
                    self.remove()

        return read

    def _enter(self) -> None:
        """Count a reader in, unless the acquisition already ended."""
        with self._lock:
            if self._released:
                raise BuildCancelledError
            self._readers += 1

    def _leave(self) -> bool:
        """Count a reader out; True when it was the last after the release."""
        with self._lock:
            self._readers -= 1
            return self._released and self._readers == 0

    def release(self) -> bool:
        """Mark the acquisition ended; True when no reader is left to remove it."""
        with self._lock:
            self._released = True
            return self._readers == 0

    def remove(self) -> None:
        """Delete the directory and everything in it (worker thread)."""
        shutil.rmtree(self.path, ignore_errors=True)


def _off_loop(
    call: Callable[[], object], name: str, *, daemon: bool
) -> asyncio.Future[object] | None:
    """Run blocking ``call`` off the loop; return its future, if it has one.

    On the running loop's default executor, which loop shutdown
    (``shutdown_default_executor``: ``asyncio.run``, an application's
    teardown) waits for, as it waits for the work itself; a failure is
    reported to the loop's exception handler, since nobody is left to
    raise it to. Without a running loop (a call from another thread), or
    with its executor already shut down, on a thread named ``name``
    instead (None: no future), whose failure ``threading.excepthook``
    reports.
    """
    try:
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(None, call)
    except RuntimeError:
        threading.Thread(target=call, name=name, daemon=daemon).start()
        return None
    future.add_done_callback(partial(_report_failure, name))
    return future


def _report_failure(name: str, future: asyncio.Future[object]) -> None:
    """Report an off-loop call's failure to the loop (see :func:`_off_loop`)."""
    if future.cancelled() or (failure := future.exception()) is None:
        return
    future.get_loop().call_exception_handler(
        {"message": f"{name} failed", "exception": failure, "future": future}
    )


class _Handoff[T]:
    """A worker's result, for its awaiter or, once the awaiter left, ``discard``.

    The thread and the awaiter both take the lock, so exactly one of them
    discards an abandoned result: the thread when it lands after the
    awaiter left, the awaiter when it leaves with the result already
    there -- off the loop (see :meth:`leave`), since a discard (closing an
    index) blocks. That last discard runs outside the purge ticket and
    scratch reader the work ran under (see :func:`_worker`).
    """

    def __init__(self, discard: Callable[[T], None]) -> None:
        self._discard = discard
        self._lock = threading.Lock()
        self._left = False
        self._landed: list[T] = []

    def run(self, work: Callable[[], T]) -> T:
        """Run ``work`` (worker thread); its result is discarded if nobody waits."""
        result = work()
        with self._lock:
            left = self._left
            if not left:
                self._landed.append(result)
        if left:
            self._discard(result)
        return result

    def leave(self) -> list[asyncio.Future[object]]:
        """Mark the awaiter gone (loop); discard a result already landed.

        The discard runs off the loop (see :func:`_off_loop`): on the
        loop's default executor, whose future is returned for the awaiter
        to wait on, so loop shutdown waits for the close as for the work;
        else on a short-lived thread, not a daemon one: interpreter exit
        waits for the close rather than dropping it.
        """
        with self._lock:
            self._left = True
            landed, self._landed = self._landed, []
        return [
            future
            for result in landed
            if (
                future := _off_loop(
                    partial(self._discard, result),
                    "aiomobilitydatabase-discard",
                    daemon=False,
                )
            )
            is not None
        ]


def _once[T](discard: Callable[[T], None]) -> Callable[[T], None]:
    """Return ``discard`` run at most once, from whichever thread comes first.

    A worker's one result can be abandoned twice -- by its awaiter leaving
    and by a purge -- and is discarded only once.
    """
    lock = threading.Lock()
    pending = [True]

    def call(result: T) -> None:
        with lock:
            if not pending:
                return
            pending.clear()
        discard(result)

    return call


async def _worker[T](
    work: Callable[[], T],
    discard: Callable[[T], None],
    scratch: _Scratch | None = None,
    *,
    held: Ticket | None = None,
) -> T:
    """Run ``work`` on a thread; a result its awaiter abandoned goes to ``discard``.

    Cancelling an ``asyncio.to_thread`` await can't stop the thread, and
    what the thread returns would be dropped unclosed. The awaiter waits
    with ``asyncio.wait``, which never cancels the thread's task (and,
    unlike ``shield``, logs nothing when the thread fails after the
    awaiter left). An abandoned result is discarded by :class:`_Handoff`:
    on the worker thread when it lands after the awaiter left, else on the
    loop's default executor (see :meth:`_Handoff.leave`), and the cancelled
    awaiter ends only once that discard is done -- a second cancel ends
    its wait early, not the discard. Either way loop shutdown waits for
    the discard, as it does for the work.

    With ``held``, the work and a discard made on its thread run as one
    write under that purge ticket (:func:`run`): a purge deletes only once
    such a discard is done. With ``scratch``, they run as one reader of
    that directory, and the thread removes it when it is the last reader
    (:class:`_Scratch`), after such a discard: a file the work opened there
    is closed before its directory goes.

    That order holds only for a discard on the worker thread: a result
    landing after its awaiter left, or one a purge overtook. A result that
    landed just before its awaiter was cancelled is discarded by
    :meth:`_Handoff.leave` off the worker thread, after the work left the
    ticket and the reader, so a purge may run before that close (on
    Windows it then raises ``PermissionError``). The scratch removal, made
    by the cancelled caller once this returns, comes after the close --
    unless a second cancel ended the wait for it (the removal may then
    leave the file behind). Keeping both until the awaiter
    decides would close that window, but would make the worker wait on the
    loop, which may never decide: a loop stopped, or closed, with the
    awaiting task still pending.
    """
    once = _once(discard)
    handoff: _Handoff[T] = _Handoff(once)
    job: Callable[[], T] = partial(handoff.run, work)
    if held is not None:
        job = partial(run, held, job, once)
    if scratch is not None:
        job = scratch.reading(job)
    future = asyncio.ensure_future(asyncio.to_thread(job))
    try:
        await asyncio.wait((future,))
    except asyncio.CancelledError as cancelled:
        future.add_done_callback(_retrieved)
        try:
            if discarding := handoff.leave():
                # The call ends once what its work made is disposed of.
                await asyncio.wait(discarding)
        finally:
            # Not a bare raise: in a finally that re-raises what leave()
            # raised, and the cancellation must propagate whatever it was.
            raise cancelled
    return future.result()


def _retrieved[T](future: asyncio.Future[T]) -> None:
    """Mark an abandoned worker's failure seen: nobody was left to raise it to."""
    if not future.cancelled():
        future.exception()


def _gated(
    on_progress: Callable[[StaticBuildProgress], None] | None, ended: threading.Event
) -> Callable[[StaticBuildProgress], None] | None:
    """Return ``on_progress`` silenced once ``ended`` is set.

    Build progress is marshalled to the loop with ``call_soon_threadsafe``:
    a call queued just before the acquisition ended would otherwise still
    reach the caller after the open had failed or been cancelled.
    """
    if on_progress is None:
        return None

    def emit(progress: StaticBuildProgress) -> None:
        if not ended.is_set():
            on_progress(progress)

    return emit


def _stop_if(stopped: Callable[[], bool]) -> None:
    """Raise :class:`BuildCancelledError` once ``stopped()`` says so.

    As a build's checkpoint does: one call per checkpoint, so it adds no
    branches to the steps it guards.
    """
    if stopped():
        raise BuildCancelledError


# What sqlite3 says for a closed connection: a closed handle's
# FeedClosedError says it too, for every query, whether or not it reads the
# index.
_CLOSED_DATABASE = "Cannot operate on a closed database."


class _HandleClosedError(Exception):
    """A realtime fetch found its handle closed before sending its request.

    Raised inside the handle's cache, whoever leads the fetch, so it ends
    every caller sharing it; :meth:`TransitFeedHandle._fetch_source` turns
    it into a silent stop for a refresh, and a closed handle's
    :class:`FeedClosedError` for a query.
    """


class _Closing:
    """A handle's close as its refreshes see it: a flag, and aborts to run.

    A transfer checks the flag before each read, but a read already waiting
    on a stalled source would wait for data, or for its read timer -- which
    never fires once the client's session is closed (Home Assistant closes
    the handle, then the client). So the transfer registers its response's
    ``close`` (see :meth:`aborting`), which wakes such a read at once.

    :meth:`set` may be called from any thread (``close()`` is synchronous):
    each abort runs on the loop that registered it, directly when ``set``
    runs there, else through ``call_soon_threadsafe``.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._set = False
        self._aborts: dict[
            object, tuple[asyncio.AbstractEventLoop, Callable[[], object]]
        ] = {}

    def is_set(self) -> bool:
        """Whether the handle is closing."""
        return self._set

    def set(self) -> None:
        """Mark the handle closing and run every registered abort, once."""
        with self._lock:
            self._set = True
            aborts = list(self._aborts.values())
            self._aborts.clear()
        try:
            running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        for loop, abort in aborts:
            if loop is running:
                abort()
                continue
            try:
                loop.call_soon_threadsafe(abort)
            except RuntimeError:
                # The registering loop is closed: no read waits on it.
                continue

    @contextmanager
    def aborting(self, abort: Callable[[], object]) -> Iterator[None]:
        """Register ``abort`` (on the running loop) for the block's duration.

        Under the same lock as :meth:`set`, so no close slips between a
        transfer's check of the flag and its registration: registered after
        the close, ``abort`` runs at once.
        """
        loop = asyncio.get_running_loop()
        key = object()
        with self._lock:
            closing = self._set
            if not closing:
                self._aborts[key] = (loop, abort)
        if closing:
            abort()
        try:
            yield
        finally:
            with self._lock:
                self._aborts.pop(key, None)


class _Unchanged(Enum):
    """``keep``'s default: no response was received (see :func:`_open_loaded`)."""

    TOKEN = 0


def _sidecar(db_path: Path) -> Path:
    """Return where the validators of the index at ``db_path`` are kept."""
    return db_path.with_name(STATIC_VALIDATORS_FILENAME)


def _keep_validators(
    index: StaticIndex, db_path: Path | None, validators: DatasetValidators | None
) -> None:
    """Make ``validators`` what ``index``'s dataset revalidates with (worker thread).

    On the index, as the response offered them, and in the sidecar beside
    ``db_path`` (none for an index in memory), None included: what was
    kept no longer stands. The write is best effort, under the feed
    directory's ticket: an index whose sidecar can't be written is still
    the dataset. A later open then finds what was kept before -- for
    another dataset, so nothing (see :func:`_kept_for`), or an earlier
    response's validators for this same one -- or no sidecar at all.
    """
    index.validators = validators
    if db_path is not None:
        with suppress(OSError):
            save_validators(_sidecar(db_path), index.dataset_id, validators)


def _kept_for(db_path: Path) -> tuple[str, DatasetValidators] | None:
    """Return the validators kept beside the index at ``db_path``, with its dataset.

    Only those the sidecar keeps for the dataset the index holds: one a
    crash, a failed write or another writer left beside another dataset's
    index is none. Worker thread, under the feed directory's ticket.
    """
    kept = load_validators(_sidecar(db_path))
    if kept is None or StaticIndex.stored_dataset(db_path) != kept[0]:
        return None
    return kept


def _replace_kept(
    db_path: Path, dataset_id: str, validators: DatasetValidators | None
) -> None:
    """Keep ``validators`` beside the index at ``db_path`` if it holds ``dataset_id``.

    An index another acquisition installed meanwhile keeps its own (see
    :func:`save_validators` for None). Raises ``OSError`` when the sidecar
    can't be written. Worker thread, under the feed directory's ticket.
    """
    if StaticIndex.stored_dataset(db_path) == dataset_id:
        save_validators(_sidecar(db_path), dataset_id, validators)


def _open_loaded(
    db_path: Path,
    dataset_id: str,
    keep: DatasetValidators | _Unchanged | None = _Unchanged.TOKEN,
) -> _Loaded | None:
    """Open the cached index and its snapshot (worker thread); None: a miss.

    open_cached's check reads the file's structure, not its cells: a value
    damaged in a well-formed page -- text no longer UTF-8, a number turned
    to text -- shows only when read. The snapshot is read here, so such
    damage in it is a miss like any other and the entry is rebuilt, rather
    than failing every open. Damage only a later query reads is that
    query's FeedParseError.

    ``keep``: what a response that matched this index offered to keep
    (None: nothing), see :func:`_keep_validators`. By default no response
    was received: the index keeps no validators in memory (a refresh then
    falls back to the sidecar's, see :meth:`TransitFeedHandle._revalidation`),
    and the sidecar is left as it is.
    """
    index = StaticIndex.open_cached(db_path, dataset_id)
    if index is None:
        return None
    try:
        snapshot = _Snapshot.of(index)
        if not isinstance(keep, _Unchanged):
            _keep_validators(index, db_path, keep)
    except DamagedIndexError:
        index.close()
        return None
    except BaseException:
        index.close()
        raise
    return _Loaded(index, snapshot)


def _close_loaded(loaded: _Loaded | None) -> None:
    """Close the index an abandoned or purged worker produced."""
    if loaded is not None:
        loaded.index.close()


# Only these statuses carry a dataset (RFC 9110 section 15.3).
_DATASET_STATUSES = frozenset({HTTPStatus.OK, HTTPStatus.NON_AUTHORITATIVE_INFORMATION})


def _strong_etag(headers: Mapping[str, str]) -> str | None:
    """Return a response's ETag if it is exactly one strong entity-tag."""
    etag = _etag(header_fields(headers))
    return None if etag is None or etag.startswith("W/") else etag


@dataclass(frozen=True)
class _Download:
    """What one dataset GET brought.

    ``not_modified``: a 304 identifying the validators the request was
    conditional on; nothing was written, and ``validators`` are those
    validators as the 304 updates them (see :func:`_revalidated`).
    Otherwise the zip was: ``etag`` is its strong ETag, if it carried
    exactly one, and ``validators`` what the response offers to keep (see
    :func:`_to_keep`).
    """

    not_modified: bool = False
    etag: str | None = None
    validators: DatasetValidators | None = None


class _NotModifiedError(Exception):
    """The dataset the handle serves is current: a 304 to its validators.

    A signal between the acquisition and a refresh, never raised to callers.
    ``validators``: the served index's, as the 304 updates them.
    """

    def __init__(self, validators: DatasetValidators | None) -> None:
        """Carry the updated validators to the refresh."""
        super().__init__()
        self.validators = validators


class _UnselectedError(Exception):
    """A 304 that identifies no kept copy: ask again, unconditionally."""


def _url_sha256(url: str) -> str:
    """Return the sha256 hex digest the kept validators name their URL by."""
    return hashlib.sha256(url.encode()).hexdigest()


def _to_keep(
    headers: Mapping[str, str],
    received_at: datetime,
    url: str,
    predicted: Mapping[str, Sequence[str]] | None,
) -> DatasetValidators | None:
    """Return the validators a dataset response at ``url`` offers to keep.

    ``predicted`` are the fields the request carried (see
    :func:`predicted_fields`): those its Vary names key the validators.
    None when there is nothing to keep, or a Vary names fields that can't
    be known.
    """
    fields = header_fields(headers)
    kept = validators_to_keep(fields, received_at)
    if kept is None:
        return None
    vary = vary_of(fields)
    key = request_sha256(vary, predicted)
    if key is None:
        return None
    return DatasetValidators(kept.etag, kept.last_modified, _url_sha256(url), vary, key)


def _predicted(
    client: MobilityFeedsClient, source: _StaticSource
) -> dict[str, tuple[str, ...]] | None:
    """Return the fields a dataset GET for ``source`` carries, as far as known."""
    return predicted_fields(
        client._get_session(),  # deliberate friend access
        source.url,
        dict(source.headers) if source.headers else {},
    )


def _sendable(
    kept: DatasetValidators, predicted: Mapping[str, Sequence[str]] | None
) -> bool:
    """Whether ``kept`` may make a request with fields ``predicted`` conditional.

    Only when the fields their Vary names are the same as when they were
    kept (RFC 9111 section 4.1; see :func:`predicted_fields`). Whether they
    belong to the URL is checked before (see
    :meth:`TransitFeedHandle._revalidation`).
    """
    return kept.request_sha256 == request_sha256(kept.vary, predicted)


def _revalidated(
    kept: DatasetValidators,
    headers: Mapping[str, str],
    received_at: datetime,
    predicted: Mapping[str, Sequence[str]] | None,
) -> DatasetValidators | None:
    """Return ``kept`` as a 304 that identified them updates them.

    The 304's fields replace the stored response's (RFC 9111 section
    4.3.4): an ETag, Last-Modified or Vary it restates replaces the kept
    one, re-keyed over the fields of the request it answered
    (``predicted``); what it doesn't restate stays. None when it forbids
    reuse (``no-store``, ``Vary: *``), or its Vary names fields that
    can't be known.
    """
    fields = header_fields(headers)
    if reuse_forbidden(fields):
        return None
    offered = validators_to_keep(fields, received_at)
    vary = vary_of(fields) if "vary" in fields else kept.vary
    key = request_sha256(vary, predicted)
    if key is None:
        return None
    return DatasetValidators(
        (offered.etag if offered is not None else None) or kept.etag,
        (offered.last_modified if offered is not None else None) or kept.last_modified,
        kept.url_sha256,
        vary,
        key,
    )


def _as_http(validators: DatasetValidators) -> Validators:
    """Return kept validators as the freshness module's, for one request."""
    return Validators(etag=validators.etag, last_modified=validators.last_modified)


async def _dataset_id_of(
    source: _StaticSource, download: _Download, zip_path: Path, scratch: _Scratch
) -> str:
    """Return the id of a downloaded dataset.

    A direct URL's dataset is named by its strong ETag, a catalog's by its
    catalog id; either missing, by the zip's sha256. The hash reads the
    zip as a reader of ``scratch``: removed only once the hash is done.
    """
    if source.direct:
        if download.etag is not None:
            return f"etag:{download.etag}"
    elif source.dataset_id is not None:
        return source.dataset_id
    sha = await _worker(partial(_sha256_of_file, zip_path), lambda _sha: None, scratch)
    return f"sha256:{sha}"


@dataclass(frozen=True)
class _StaticSource:
    """Where a static GTFS zip comes from and how its dataset is identified.

    One shape for both acquisition paths so the download+build core never
    forks: the catalog path fills ``dataset_id`` from latest-dataset
    metadata. The direct-URL path (``direct``) fills it from a HEAD's
    strong ETag (``etag:``), only to find a cached index without
    downloading -- or leaves it None. Either way a direct dataset is
    identified by the GET that delivered it: that response's own strong
    ETag, else the sha256 of its bytes.

    ``revalidate``, set by a refresh, makes the GET conditional on the
    served index's validators. An open, or a refresh whose served index
    has none for this URL, revalidates with those kept beside the cached
    index instead (see :meth:`TransitFeedHandle._revalidation`). Validators
    for this URL whose Vary doesn't match the request go unsent: the GET
    is then unconditional, with no fallback.
    """

    url: str
    cache_key: str
    dataset_id: str | None
    timezone_name: str | None
    headers: Mapping[str, str] | None
    direct: bool = False
    # A refresh's: the served index's validators. A 304 identifying them
    # means the handle is current (_NotModifiedError); without any for
    # this URL, those kept beside the cached index are used, as for an open.
    revalidate: DatasetValidators | None = None
    # Whether url is the caller's own (its credentials count as sent); a
    # catalog's or the export's URL is data, credentials included.
    caller_url: bool = False


@dataclass(frozen=True)
class _DirectUrls:
    """A URL-identified handle's origin, kept for refresh_static re-probing.

    ``cache_key`` names the cache directory: None for a caller's URL (the
    url-derived key stands in), the catalog feed id for a public-catalog
    handle.
    """

    static_url: str
    headers: Mapping[str, str] | None
    cache_key: str | None = None


def _shifted(when: datetime, seconds: int) -> datetime | None:
    """Return ``when`` moved by ``seconds``; None if it has no such instant."""
    try:
        return when + timedelta(seconds=seconds)
    except OverflowError:
        return None  # past either end of datetime: no instant to show


# A scheduled row's date-less RT identity: (source_trip_id, start_secs) --
# (trip_id, None) for plain trips, (template id, repetition start) for
# frequency repetitions. Adjacent service days repeat the same identity
# exactly 24h apart; the service day disambiguates between them.
_RtIdentity = tuple[str, int | None]

# One scheduled trip instance in a query result: the CONCRETE trip id
# (synthetic repetition ids included) plus its service day. The same
# concrete trip id recurs across service days, so the id alone cannot key
# resolved predictions in windows spanning 24h or more.
_TripInstance = tuple[str, date]


def _run_key(identity: _RtIdentity, service_date: date) -> TripUpdateKey:
    """Return the matched realtime key naming one scheduled run.

    Matching (see :meth:`TransitFeedHandle._matched_realtime`) gives every
    reference its service day and drops a plain trip's own start time, so
    a run is addressed by exactly ``(source trip id, service day,
    repetition start or None)``.
    """
    source_trip_id, start_secs = identity
    return (source_trip_id, service_date, start_secs)


def _effective_departure(arrival: StopArrival, fallback: datetime) -> datetime:
    """Return a row's :attr:`StopArrival.effective_departure`, else ``fallback``.

    ``fallback`` stands in where it is None, which no row a query builds
    is (a realtime call with no time is not shown).
    """
    return arrival.effective_departure or fallback


def _board_order(
    arrival: StopArrival, start: datetime
) -> tuple[datetime, str, str, datetime, datetime]:
    """Return the one sort key of every board, realtime or schedule only.

    Effective departure, then trip and stop, then the scheduled departure
    and arrival (the same trip at the same stop on two service days, or
    twice in one run). Rows tied on all of them keep the order they come
    in, which each board makes canonical (run, then stop sequence) before
    sorting -- so :meth:`TransitFeedHandle.get_arrivals` with no realtime
    and :meth:`TransitFeedHandle.get_scheduled_departures` order, and so
    cut, every board alike.
    """
    return (
        _effective_departure(arrival, start),
        arrival.trip_id or "",
        arrival.stop_id,
        arrival.scheduled_departure or start,
        arrival.scheduled_arrival or start,
    )


@dataclass(frozen=True)
class _Vehicles:
    """Live vehicles indexed for matching onto runs.

    ``by_instance`` is keyed by (trip id, start seconds, service date) --
    the trip, the repetition of a frequency-based trip, and the run's
    service day, as matching resolved the vehicle's TripDescriptor (see
    :func:`_dated`); a date-less claim naming no scheduled run keeps a None
    day and so matches no run. A vehicle naming an exact_times=0 run is
    keyed there by the repetition whose headway slot holds the start it
    names, and in ``by_start`` by that start itself; ``crowded`` holds the
    slots showing more than one run (see :func:`_match_vehicle`). An entry
    holds None where two vehicles name its key. ``by_trip_id`` maps each
    trip id some vehicle names, and the schedule does not, to that
    vehicle, or None where two do: how an extra trip, identified by the id
    its producer minted, finds its vehicle.
    """

    by_vehicle_id: Mapping[str, VehiclePosition]
    by_instance: Mapping[tuple[str, int | None, date | None], VehiclePosition | None]
    by_trip_id: Mapping[str, VehiclePosition | None]
    by_start: Mapping[tuple[str, int | None, date | None], VehiclePosition | None]
    crowded: frozenset[tuple[str, int | None, date | None]]


def _route_facts(
    routes_by_id: Mapping[str, Route], sole_agency_id: str | None, route_id: str | None
) -> tuple[str | None, int | None]:
    """Return a route's agency and route type, as alert matching reads them.

    The agency is the route's ``agency_id``, else the feed's sole agency (a
    route naming none is that agency's); a route the feed doesn't have, or
    none, has no type and still the sole agency.
    """
    route = routes_by_id.get(route_id) if route_id else None
    agency_id = (route.agency_id if route is not None else None) or sole_agency_id
    return agency_id, route.type if route is not None else None


def _places(stops_by_id: Mapping[str, Stop], stop_ids: Iterable[str]) -> list[str]:
    """Return the stops with each one's parent station, for alert matching.

    A station alert reaches its platforms, where a rider "will not be able
    to board or alight" under one with no service.
    """
    places: list[str] = []
    for stop_id in stop_ids:
        places.append(stop_id)
        stop = stops_by_id.get(stop_id)
        if stop is not None and stop.parent_station:
            places.append(stop.parent_station)
    return places


@dataclass(frozen=True)
class _Alerts:
    """The service alerts a query attaches to its rows, and what matching needs.

    ``alerts`` pairs each alert as parsed (what rows carry) with the alert
    it is matched as: its trip-run selectors resolved to the one trip each
    names, as a TripUpdate's are (:meth:`StaticIndex.alternative_trip_ids`),
    or left out where they name none. ``sole_agency_id`` is the feed's
    agency when it has exactly one: a route naming none is that agency's.
    ``plain_starts`` maps each plain trip an alert names with a start time,
    or without a date, to its first departure: that run's start time
    ("should either be omitted or be equal to the value in the GTFS
    feed"), and the mark of a plain trip that :func:`_bound` dates.
    """

    alerts: Sequence[tuple[ServiceAlert, ServiceAlert]] = ()
    routes_by_id: Mapping[str, Route] = field(default_factory=dict)
    stops_by_id: Mapping[str, Stop] = field(default_factory=dict)
    sole_agency_id: str | None = None
    plain_starts: Mapping[str, int] = field(default_factory=dict)

    def for_run(
        self,
        run: TripUpdateKey,
        *,
        route_id: str | None,
        direction_id: int | None,
        stop_ids: Iterable[str],
    ) -> tuple[ServiceAlert, ...]:
        """Return the alerts that apply to one run at ``stop_ids``.

        ``run`` is (trip id, service day, start seconds), the start None
        for a plain trip (its first departure stands in). An alert applies
        where one of its selectors matches the run, its route (route type,
        agency) and direction at one of the stops or its parent station: a
        station alert reaches its platforms, where a rider "will not be
        able to board or alight" under one with no service.
        """
        if not self.alerts:
            return ()
        trip_id, start_date, start_secs = run
        if start_secs is None:
            start_secs = self.plain_starts.get(trip_id)
        agency_id, route_type = _route_facts(
            self.routes_by_id, self.sole_agency_id, route_id
        )
        places = _places(self.stops_by_id, stop_ids)
        return tuple(
            alert
            for alert, matched in self.alerts
            if any(
                matched.applies_to(
                    agency_id=agency_id,
                    route_id=route_id,
                    route_type=route_type,
                    direction_id=direction_id,
                    stop_id=place,
                    trip_id=trip_id,
                    start_date=start_date,
                    start_time=gtfs_time(start_secs),
                )
                for place in places
            )
        )


def _run_ref(trip: TripSelector) -> tuple[str, int, date, int] | None:
    """Return a trip-run selector's (route, direction, start date, time).

    None for a trip naming its trip_id. A trip without one is kept only
    with all four (see :func:`~.rt.alerts_from_message`).
    """
    if trip.trip_id is not None:
        return None
    assert trip.route_id is not None and trip.direction_id is not None
    assert trip.start_date is not None and trip.start_time is not None
    return (
        trip.route_id,
        trip.direction_id,
        trip.start_date,
        whole_seconds(trip.start_time),
    )


def _run_refs(alert: ServiceAlert) -> list[tuple[str, int, date, int]]:
    """Return the trip-run references an alert's selectors make."""
    return [
        ref
        for selector in alert.informed_entities
        if selector.trip is not None and (ref := _run_ref(selector.trip)) is not None
    ]


def _resolved(
    alert: ServiceAlert, runs: Mapping[tuple[str, int, date, int], str]
) -> ServiceAlert:
    """Return ``alert`` with each trip-run selector naming its trip by id.

    The run it resolves to (a trip that is not frequency based, the only
    one leaving at that start on that day) is that trip at that start; a
    run resolving to none, or to several, names nothing, as for TripUpdates.
    """
    selectors: list[EntitySelector] = []
    for selector in alert.informed_entities:
        trip = selector.trip
        ref = _run_ref(trip) if trip is not None else None
        if trip is None or ref is None:
            selectors.append(selector)
        elif ref in runs:
            selectors.append(replace(selector, trip=replace(trip, trip_id=runs[ref])))
    return replace(alert, informed_entities=tuple(selectors))


def _bound(
    alert: ServiceAlert, plain_starts: Mapping[str, int], current: Mapping[str, date]
) -> ServiceAlert:
    """Return ``alert`` with each plain trip named without a date dated.

    A trip_id alone names one run of a plain trip: the one ``current``
    gives (see :meth:`StaticIndex.current_service_dates`); where it gives
    none, the selector names nothing. A trip that is not a plain one in the
    schedule (a frequency template, a realtime trip's own id) is left as
    named.
    """
    selectors: list[EntitySelector] = []
    for selector in alert.informed_entities:
        trip = selector.trip
        trip_id = trip.trip_id if trip is not None else None
        if trip is None or trip.start_date is not None or trip_id not in plain_starts:
            selectors.append(selector)
        elif trip_id is not None and trip_id in current:
            selectors.append(
                replace(selector, trip=replace(trip, start_date=current[trip_id]))
            )
    return replace(alert, informed_entities=tuple(selectors))


def _slotted(alert: ServiceAlert, slots: Mapping[_Reference, int]) -> ServiceAlert:
    """Return ``alert`` with each trip run named by its repetition's start.

    ``slots`` maps a reference to a repeating trip to the repetition it
    names (see :meth:`StaticIndex.slot_starts`); any other selector is
    left as named.
    """
    selectors: list[EntitySelector] = []
    for selector in alert.informed_entities:
        trip = selector.trip
        start = (
            None
            if trip is None or trip.trip_id is None or trip.start_time is None
            else slots.get(
                (trip.trip_id, trip.start_date, whole_seconds(trip.start_time))
            )
        )
        selectors.append(
            selector
            if trip is None or start is None
            else replace(selector, trip=replace(trip, start_time=gtfs_time(start)))
        )
    return replace(alert, informed_entities=tuple(selectors))


def _realtime_run(trip: RealtimeTrip) -> TripUpdateKey:
    """Return the run a realtime-only trip is, as alerts name runs.

    A replacement, a detoured run or an exact_times=0 run is the scheduled
    run it stands for (an exact_times=0 run the repetition whose slot
    holds its start, as every descriptor names it: see
    :meth:`StaticIndex.slot_starts`); any other is its own trip on its own
    day.
    """
    return trip.replaces or (trip.trip_id, trip.start_date, None)


# A trip reference as a TripDescriptor sends it: (trip_id, start_date,
# start_secs), either of the last two possibly absent.
_Reference = tuple[str, date | None, int | None]
# How explicitly a reference named its run: (named its date, named a plain
# trip without its own start time). A higher one wins over an equivalent.
_Precedence = tuple[bool, bool]


def _dated(
    reference: _Reference,
    plain_starts: Mapping[str, int],
    current: Mapping[str, date],
) -> tuple[_Reference, _Precedence]:
    """Return the run a reference names, its day filled in, and its precedence.

    GTFS-RT: a non-frequency trip's ``start_time`` "should either be
    omitted or be equal to the value in the GTFS feed", so one equal to the
    trip's first departure (``plain_starts``) names the same run as one
    omitting it, and is dropped; any other start time on a plain trip names
    no run (it is kept, and so matches nothing); a frequency repetition's is
    its identity. A date-less reference to a plain trip names the run its
    trip_id alone means as of its own feed's time (``current``, see
    :meth:`StaticIndex.current_service_dates`); one to a frequency
    repetition or a trip longer than a day names none -- the spec requires
    those to carry a start_date -- and keeps its None day.

    The precedence ranks equivalent references for one run: one naming its
    date over one leaving it to the feed's time, then one omitting a plain
    trip's start time over one spelling it out. The spec allows one update
    per run, and the more explicit form is the one to keep.
    """
    trip_id, day, secs = reference
    spelled_out = secs is not None and plain_starts.get(trip_id) == secs
    if spelled_out:
        secs = None
    precedence = (day is not None, not spelled_out)
    if day is None and secs is None:
        day = current.get(trip_id)
    return (trip_id, day, secs), precedence


def _alternative_ref(record: TripUpdateRecord) -> tuple[str, int, date, int] | None:
    """Return a trip_id-less record's (route, direction, start date, time).

    GTFS-RT: "If the trip_id field can't be provided, then route_id,
    direction_id, start_date, and start_time must all be provided"; a
    record missing any of them (or naming its trip_id) has no such ref.
    The route_id field adds that such a descriptor should be SCHEDULED; a
    CANCELED or DELETED one is still read, since it names its run just as
    uniquely and ignoring it would show a run that does not operate.
    """
    if (
        record.trip_id
        or record.route_id is None
        or record.direction_id is None
        or record.start_date is None
        or record.start_secs is None
    ):
        return None
    return (record.route_id, record.direction_id, record.start_date, record.start_secs)


def _record_trip_id(
    record: TripUpdateRecord,
    alternative: Mapping[tuple[str, int, date, int], str],
) -> str:
    """Return the trip a record names (``""``: none).

    Its trip_id, else the one its route, direction, start date and time
    resolve to.
    """
    if record.trip_id:
        return record.trip_id
    ref = _alternative_ref(record)
    return alternative.get(ref, "") if ref is not None else ""


def _reported_again(
    vehicle: VehiclePosition, claimants: Sequence[VehiclePosition]
) -> bool:
    """Whether ``vehicle`` is one of ``claimants`` reported a second time.

    A vehicle id names its vehicle, so the same id is the same vehicle. A
    vehicle reporting no id is named by its report alone: an identical one
    (two feeds, or one url listed twice) is that vehicle again, while two
    different id-less reports are two vehicles.
    """
    if vehicle.vehicle_id:
        return any(other.vehicle_id == vehicle.vehicle_id for other in claimants)
    return any(not other.vehicle_id and other == vehicle for other in claimants)


type _VehicleKey = tuple[str, int | None, date | None]


def _claimed(
    claims: Iterable[tuple[_VehicleKey, _Precedence, VehiclePosition]],
) -> dict[_VehicleKey, VehiclePosition | None]:
    """Return each key's vehicle: of its most explicit claims, the one, else None.

    Of the claims on one key only the most explicit count (see
    :func:`_dated`), as for TripUpdates; two of those vehicles claiming it
    is a genuinely ambiguous feed, not a resolvable one, and guessing would
    put the wrong vehicle on the map. One vehicle reported twice (two
    feeds, or one url listed twice) is one claimant, not two (see
    :func:`_reported_again`).
    """
    best: dict[_VehicleKey, tuple[_Precedence, list[VehiclePosition]]] = {}
    for key, precedence, vehicle in claims:
        held = best.get(key)
        if held is None or precedence > held[0]:
            best[key] = (precedence, [vehicle])
        elif precedence == held[0] and not _reported_again(vehicle, held[1]):
            held[1].append(vehicle)
    return {
        key: vehicles[0] if len(vehicles) == 1 else None
        for key, (_precedence, vehicles) in best.items()
    }


def _vehicle_index(
    claims: Sequence[tuple[_Reference, _Precedence, VehiclePosition]],
    positions: Sequence[VehiclePosition],
    scheduled_trip_ids: Collection[str],
    *,
    slots: Mapping[_Reference, int] | None = None,
    crowded: Collection[_VehicleKey] = (),
) -> _Vehicles:
    """Index live vehicles for matching, by vehicle id and by matched run.

    ``claims`` are the vehicles that claim a run (see
    :func:`~.rt.vehicle_run_claims`), each run keyed by the start it names
    and, through ``slots``, by the repetition whose headway slot holds that
    start (an exact_times=0 run's; any other's is its start), each key's
    vehicle found as :func:`_claimed` says. ``crowded`` are the slots
    showing more than one run. ``positions`` are every vehicle, found by
    its id. The vehicle itself keeps what it reported.
    """
    by_vehicle_id = {
        vehicle.vehicle_id: vehicle for vehicle in positions if vehicle.vehicle_id
    }
    slots = slots or {}
    # Only ids the schedule does not know: a vehicle on a scheduled trip
    # rides that trip's run, never an extra trip reusing its id. Only
    # claimants: a vehicle whose start can't be read names no trip's run.
    by_trip: dict[str, list[VehiclePosition]] = {}
    for _reference, _precedence, vehicle in claims:
        if vehicle.trip_id and vehicle.trip_id not in scheduled_trip_ids:
            named = by_trip.setdefault(vehicle.trip_id, [])
            if not _reported_again(vehicle, named):
                named.append(vehicle)
    return _Vehicles(
        by_vehicle_id,
        _claimed(
            ((trip_id, slots.get((trip_id, day, secs), secs), day), precedence, vehicle)
            for (trip_id, day, secs), precedence, vehicle in claims
        ),
        {
            trip_id: vehicles[0] if len(vehicles) == 1 else None
            for trip_id, vehicles in by_trip.items()
        },
        _claimed(
            ((trip_id, secs, day), precedence, vehicle)
            for (trip_id, day, secs), precedence, vehicle in claims
        ),
        frozenset(crowded),
    )


def _match_vehicle(
    vehicle_id: str | None,
    plain_trip_id: str | None,
    start_secs: int | None,
    *,
    service_date: date | None,
    vehicles: _Vehicles,
    slot: int | None = None,
) -> VehiclePosition | None:
    """Return the vehicle serving a row, or None if it is not pinnable.

    A vehicle id from the row's own realtime prediction wins: that
    prediction was already matched to this exact run. Otherwise the row's
    run is looked up as matching resolved each vehicle's claim: by trip,
    start and service day, so today's vehicle never lands on tomorrow's
    row. A vehicle naming the run's own start (``start_secs``) rides it;
    else, for a run of an exact_times=0 trip, one naming any start in its
    headway slot (the repetition at ``slot``, by default its start) -- but
    only where the slot shows that run alone: two runs bunched in one slot
    are each one a vehicle may be on, and guessing would put it on both.

    ``plain_trip_id`` must be the PRODUCER-facing trip id (a repetition's
    template id, not its synthetic ``{trip_id}#{start_secs}`` id). A
    repetition is addressed by (template id, its start) -- and its day:
    GTFS-RT requires both start_time and start_date for a frequencies.txt
    trip, so a vehicle lacking either names no repetition, exactly as a
    TripUpdate lacking either does.
    """
    if vehicle_id and (vehicle := vehicles.by_vehicle_id.get(vehicle_id)) is not None:
        return vehicle
    if not plain_trip_id:
        return None
    if service_date is None:
        return None
    own = (plain_trip_id, start_secs, service_date)
    if own in vehicles.by_start:
        return vehicles.by_start[own]
    held = own if slot is None else (plain_trip_id, slot, service_date)
    if held in vehicles.crowded:
        return None
    return vehicles.by_instance.get(held)


def _selector_index(
    calls: Sequence[TripCall], stop_sequence: int | None, stop_id: str | None
) -> int | None:
    """Resolve a StopSelector to an index into a trip's calls.

    A selector names one of the trip's own calls, never a replacement stop
    another modification inserted (its stop_sequence is synthetic). The
    spec says both fields must match the GTFS feed, so when a selector
    carries both they must agree -- a selector naming stop_sequence 5 and
    stop_id "X" where call 5 is stop "Y" describes no call of this trip,
    and guessing which half the producer meant would silently detour the
    wrong span. A bare ``stop_id`` names its call only on a trip visiting
    that stop once: "stop_sequence is required for trips that visit the
    same stop_id more than once (e.g., a loop) to disambiguate", and a
    selector without it is not guessed onto a visit -- the rule a
    StopTimeUpdate is placed by, for the start and the end alike.
    """
    return _Selectors(calls).index(stop_sequence, stop_id)


class _Selectors:
    """A trip's own calls, indexed as StopSelectors name them.

    Read once, in O(calls), so each selector then resolves in O(1) (see
    :func:`_selector_index`): a rebuild resolving an entity's every
    modification costs its calls plus its modifications, not their
    product.
    """

    def __init__(self, calls: Sequence[TripCall]) -> None:
        self.calls = calls
        self.by_sequence: dict[int, int] = {}
        self.visits: dict[str, list[int]] = {}
        for index, call in enumerate(calls):
            if not call.replacement:
                self.by_sequence.setdefault(call.stop_sequence, index)
                self.visits.setdefault(call.stop_id, []).append(index)

    def index(self, stop_sequence: int | None, stop_id: str | None) -> int | None:
        """Return the index of the call a selector names; None if none."""
        if stop_sequence is not None:
            index = self.by_sequence.get(stop_sequence)
            if index is None or stop_id not in (None, self.calls[index].stop_id):
                return None
            return index
        visits = [] if stop_id is None else self.visits.get(stop_id, [])
        return visits[0] if len(visits) == 1 else None


class _Timed(NamedTuple):
    """A call of a run being rebuilt, its times as whole seconds.

    Counted from the run's day start (see :func:`_modified_calls`): a
    rebuild moves them as integers, never through instants, so no step
    on the way can lose one.
    """

    call: TripCall
    arrival: int | None
    departure: int | None


def _apply_modification(
    calls: list[_Timed],
    modification: Modification,
    rt_stops: Mapping[str, Stop],
    static_stops: Mapping[str, Stop],
) -> list[_Timed] | None:
    """Replace a span of calls, returning the new sequence.

    The span runs from ``start_stop_selector`` to ``end_stop_selector``,
    inclusive. Without an end, no stop_time is replaced ("If no stop_time
    is replaced, end_stop_selector must not be provided"): the replacement
    stops are inserted before the start call, and the delay propagates
    from the start call on -- or, for a modification of the shape alone
    (no replacement stops either), "the delay propagation begins at the
    subsequent stop after start_stop_selector". Each replacement call is
    timed from the reference stop (the call before the start; the first
    call itself where the modification begins the trip), and "the optional
    fields of stop_times.txt ... are all set to their default values":
    regular pickup and drop-off, exact times.

    Returns None when the modification does not describe this trip -- an
    unresolvable selector, or an end before its start. Dropping it is the
    conservative read: applying half a detour would be worse than applying
    none of it. Times stay whole seconds: whether one has an instant is
    asked once, of the finished rebuild (see :func:`_modified_calls`).
    """
    selectors = _Selectors([timed.call for timed in calls])
    start = selectors.index(
        modification.start_stop_sequence, modification.start_stop_id
    )
    if start is None:
        return None
    # The calls kept before the replacement stops, and the first call after
    # them (from which the delay propagates).
    if modification.end_stop_sequence is None and modification.end_stop_id is None:
        # Nothing replaced: insertions go just before the start call; the
        # shape alone moves only the calls after it.
        kept = resume = start if modification.replacements else start + 1
    else:
        end = selectors.index(modification.end_stop_sequence, modification.end_stop_id)
        if end is None or end < start:
            return None
        kept, resume = start, end + 1
    # The reference is the call BEFORE the span -- or the span's own first
    # call when the span starts the trip, which is the only case the spec
    # allows a negative travel_time_to_stop for.
    reference = calls[start - 1] if start > 0 else calls[start]
    anchor = reference.arrival if reference.arrival is not None else reference.departure
    replacements: list[_Timed] = []
    for offset, replacement in enumerate(modification.replacements):
        if (
            replacement.stop_id not in rt_stops
            and replacement.stop_id not in static_stops
        ):
            # A replacement naming a stop nothing defines cannot be placed
            # on a map or named in a board.
            continue
        if replacement.travel_time_to_stop is None or anchor is None:
            # Untimed: no travel time, or an untimed reference call to
            # measure it from. Placing it anyway would invent a time.
            continue
        when = anchor + replacement.travel_time_to_stop
        call = TripCall(
            # Synthetic: ordered after the reference, flagged so nothing
            # takes it for one of the trip's own stop_sequences.
            stop_sequence=reference.call.stop_sequence * 1000 + offset + 1,
            stop_id=replacement.stop_id,
            arrival=None,
            departure=None,
            pickup_type=PickupDropOffType.REGULAR,
            drop_off_type=PickupDropOffType.REGULAR,
            timepoint_exact=True,
            stop_headsign=None,
            replacement=True,
        )
        replacements.append(_Timed(call, when, when))
    delay = modification.propagated_delay_seconds
    shifted = [
        _Timed(
            timed.call,
            None if timed.arrival is None else timed.arrival + delay,
            None if timed.departure is None else timed.departure + delay,
        )
        for timed in calls[resume:]
    ]
    return calls[:kept] + replacements + shifted


def _modified_calls(
    instance: TripInstanceCalls,
    modifications: Sequence[Modification],
    rt_stops: Mapping[str, Stop],
    static_stops: Mapping[str, Stop],
    *,
    placed: list[int] | None = None,
) -> list[TripCall]:
    """Apply every modification of one entity to one trip instance.

    Every selector is resolved against the trip's own calls -- "the static
    GTFS before any TripModifications applied" -- to the stop_sequence of
    the call it names (see :func:`_selector_index`), so whether a selector
    names a call never depends on what another modification removed. A
    modification whose span names no call, or ends before it starts, is
    dropped. The rest are applied latest-span-first so an earlier
    modification's indices are not invalidated by a later one rewriting
    the tail -- and so its propagated delay moves the later one's calls
    too: "If multiple modifications apply to the same trip, the delays
    accumulate as the trip advances".

    Every time is moved as whole seconds after the run's day start, and
    given its instant once, at the end: a time is lost only where its
    final value has none, past an end of datetime -- a replacement's
    taking the call with it, a call's leaving that end untimed. No step
    on the way loses one, so where a detour places a time is its sum of
    moves alone (see :func:`_placements`). ``placed``, if given, gets
    every final time, lost or not, in seconds after the day start.
    """
    day_start = instance.day_start_utc
    calls = [
        _Timed(
            call,
            None if call.arrival is None else (call.arrival - day_start) // _SECOND,
            None if call.departure is None else (call.departure - day_start) // _SECOND,
        )
        for call in instance.calls
    ]
    selectors = _Selectors(instance.calls)
    resolved: list[tuple[int, Modification]] = []
    for modification in modifications:
        start = selectors.index(
            modification.start_stop_sequence, modification.start_stop_id
        )
        if start is None:
            continue
        end: int | None = None
        if (
            modification.end_stop_sequence is not None
            or modification.end_stop_id is not None
        ):
            end = selectors.index(
                modification.end_stop_sequence, modification.end_stop_id
            )
            if end is None or end < start:
                continue
        resolved.append(
            (
                start,
                replace(
                    modification,
                    start_stop_sequence=instance.calls[start].stop_sequence,
                    start_stop_id=None,
                    end_stop_sequence=(
                        None if end is None else instance.calls[end].stop_sequence
                    ),
                    end_stop_id=None,
                ),
            )
        )
    if not resolved:
        return list(instance.calls)
    ordered = [
        modification
        for _start, modification in sorted(
            resolved, key=lambda item: item[0], reverse=True
        )
    ]
    for modification in ordered:
        if (
            applied := _apply_modification(calls, modification, rt_stops, static_stops)
        ) is not None:
            calls = applied
    rebuilt: list[TripCall] = []
    for timed in calls:
        if placed is not None:
            placed.extend(
                when for when in (timed.arrival, timed.departure) if when is not None
            )
        arrival = None if timed.arrival is None else _shifted(day_start, timed.arrival)
        departure = (
            None if timed.departure is None else _shifted(day_start, timed.departure)
        )
        if timed.call.replacement and arrival is None:
            continue  # its time has no instant: no call to show
        rebuilt.append(replace(timed.call, arrival=arrival, departure=departure))
    return rebuilt


@dataclass(frozen=True)
class _Claim:
    """One TripModifications entity, as the runs it may detour read it.

    ``order`` is its place in the feed; ``dates`` its service dates in
    order, sorted once, and searched (never walked) by every question
    about a range of them. ``stops`` holds the stops its modifications'
    replacements name, read once (see :func:`_claim`); how they move each
    trip's runs, each trip's :class:`_Family` says. ``spreads`` bounds
    those moves on any trip, read once (see :func:`_spreads`), and
    ``starting`` indexes them by the call their start names, so a trip's
    rebuild reads only those naming one of its calls (see :meth:`on`).
    """

    order: int
    trip_ids: frozenset[str]
    dates: tuple[date, ...]
    days: frozenset[date]
    start_secs: tuple[int, ...] | None
    modifications: tuple[Modification, ...]
    stops: frozenset[str]
    spreads: Mapping[_StartKey, tuple[int, int]] = field(compare=False)
    starting: Mapping[_StartKey, tuple[int, ...]] = field(compare=False)
    resolved: dict[tuple[tuple[int, str], ...], tuple[Modification, ...]] = field(
        default_factory=dict, compare=False
    )

    def on(self, calls: Sequence[TripCall]) -> tuple[Modification, ...]:
        """Return its modifications whose start names one of ``calls``.

        In feed order: all a rebuild of a trip calling so can apply (see
        :func:`_modified_calls`), the rest naming none of its calls. Found
        once per stops and stop_sequences a trip calls at, each call's
        selectors looked up in ``starting``: O(calls plus those found),
        never every modification of the entity per run.
        """
        own = tuple(
            (call.stop_sequence, call.stop_id) for call in calls if not call.replacement
        )
        found = self.resolved.get(own)
        if found is None:
            selectors = _Selectors(calls)
            positions = sorted(
                position
                for key in {
                    key
                    for stop_sequence, stop_id in own
                    for key in ((stop_sequence, None), (None, stop_id))
                }
                for position in self.starting.get(key, ())
                if selectors.index(
                    self.modifications[position].start_stop_sequence,
                    self.modifications[position].start_stop_id,
                )
                is not None
            )
            found = tuple(self.modifications[position] for position in positions)
            self.resolved[own] = found
        return found

    def spread(self, calls: Sequence[TripCall]) -> tuple[int, int]:
        """Return how far its modifications can move a time of ``calls``.

        The least and greatest move, in seconds, on a trip calling so: the
        sum of ``spreads`` of the selectors its calls answer to, each of
        them once. O(calls).
        """
        least = most = 0
        for key in {
            key
            for call in calls
            for key in ((call.stop_sequence, None), (None, call.stop_id))
        }:
            low, high = self.spreads.get(key, (0, 0))
            least += low
            most += high
        return least, most

    def names(self, slot: tuple[int, int] | None) -> bool:
        """Whether it selects the run of its trips and dates ``slot`` names.

        Every run, without ``start_times``; with them, the run one of them
        names -- "the start times in the real-time trip descriptor".
        ``slot`` is the starts naming the run, ``[lo, hi)`` (None: none): a
        plain trip's first departure, an exact-times repetition's start,
        and for an exact_times=0 one, as for any descriptor, its headway
        slot (:meth:`_Repetitions.slot_end`). Searched: O(log S).
        """
        return self.start_secs is None or (
            slot is not None and _names(self.start_secs, *slot)
        )


@dataclass
class _DayClaims:
    """The entities assigning a trip on one day, as its runs ask them.

    The same for every trip the same entities name (see :class:`_Owners`).

    ``whole`` is the last of them naming every run (no start_times); the
    rest that count, ``later``, follow it in feed order, each naming runs
    by start. A run takes the last of ``later`` naming it, else ``whole``
    (see :class:`_Owners`). Each run asks ``later`` latest first, a search
    of each one's starts (:meth:`_Claim.names`), until those questions
    have cost as much as indexing every start of theirs once -- by start,
    keeping each start's latest entity -- which is then done, and every
    run after it searches that one index. So the runs of a day cost at
    most twice the cheaper of asking every entity of the day per run and
    indexing their starts, plus a search each, however many entities a
    feed assigns one trip on one day.
    """

    whole: _Claim | None
    later: tuple[_Claim, ...]
    size: int  # the starts ``later`` names, counted with repeats
    asked: int = 0
    starts: list[int] | None = None  # the index: each start once, ascending
    latest: list[_Claim] = field(default_factory=list)  # each start's entity
    answers: dict[tuple[int, int], _Claim | None] = field(default_factory=dict)

    def owner(self, slot: tuple[int, int] | None) -> _Claim | None:
        """Return the entity rebuilding the run ``slot`` names; None if none.

        ``slot`` None asks for ``whole``: the one rebuilding every run no
        entity of ``later`` names.
        """
        if slot is None or not self.later:
            return self.whole
        lo, hi = slot
        if self.starts is None:
            for claim in reversed(self.later):
                self.asked += 1
                if claim.names(slot):
                    break
            else:
                claim = None
            if self.asked >= self.size:
                self._index()
            return claim or self.whole
        if slot not in self.answers:  # each start is in one slot: read once
            n = bisect.bisect_left(self.starts, lo)
            found = None
            while n < len(self.starts) and self.starts[n] < hi:
                if found is None or self.latest[n].order > found.order:
                    found = self.latest[n]
                n += 1
            self.answers[slot] = found
        return self.answers[slot] or self.whole

    def _index(self) -> None:
        """Index every start of ``later`` once, each with its latest entity."""
        latest: dict[int, _Claim] = {}
        for claim in self.later:  # in feed order: a later one overwrites
            for start in claim.start_secs or ():
                latest[start] = claim
        self.starts = sorted(latest)
        self.latest = [latest[start] for start in self.starts]


def _ranges(places: Sequence[int]) -> list[tuple[int, int]]:
    """Return ascending places as ranges ``[start, stop)``, ascending and apart."""
    found: list[tuple[int, int]] = []
    for place in places:
        if found and found[-1][1] == place:
            found[-1] = (found[-1][0], place + 1)
        else:
            found.append((place, place + 1))
    return found


def _joined(*lists: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    """Return the union of lists of ranges, each ascending, ascending and apart."""
    found: list[tuple[int, int]] = []
    for start, stop in heapq.merge(*lists):
        if found and start <= found[-1][1]:
            if stop > found[-1][1]:
                found[-1] = (found[-1][0], stop)
        else:
            found.append((start, stop))
    return found


def _range_stop(found: tuple[int, int]) -> int:
    """Return where a range ``[start, stop)`` stops."""
    return found[1]


def _overlapping(
    ranges: Sequence[tuple[int, int]], start: int, stop: int
) -> Iterator[tuple[int, int]]:
    """Yield those of ``ranges`` (apart, ascending) meeting ``[start, stop)``.

    Found by bisection: never a range before them.
    """
    n = bisect.bisect_right(ranges, start, key=_range_stop)
    while n < len(ranges) and ranges[n][0] < stop:
        yield ranges[n]
        n += 1


def _places_of(claim: _Claim, days: Iterable[date]) -> tuple[tuple[int, int], ...]:
    """Return where among ``claim``'s dates ``days`` (ascending) fall, as ranges."""
    return tuple(
        _ranges(
            [bisect.bisect_left(claim.dates, day) for day in days if day in claim.days]
        )
    )


@dataclass(eq=False)
class _Left:
    """Where among an entity's dates later entities leave it a trip's runs.

    Places ``[0, size)`` of its dates, less each of ``taken`` -- lists of
    ranges ``[start, stop)``, ascending and apart, each shared by every
    trip and run the same entities take from it (see :class:`_Owners`).
    Never subtracted up front: :meth:`pieces` skips them as it goes, by
    bisection, so a run costs the places it reads, not those taken --
    from one list. Two are walked together, and one's ranges may each
    meet the other's, leaving nothing between them to read: so once the
    ranges walked have cost as much as joining the lists, they are
    joined (``apart``) and read as one. However many trips and runs ask,
    the lists cost at most about twice the cheaper of walking and
    joining them.
    """

    size: int
    taken: tuple[tuple[tuple[int, int], ...], ...]
    known: bool | None = None  # whether any place is left, once read
    apart: Sequence[tuple[int, int]] | None = None  # ``taken`` as one list
    walked: int = 0  # the ranges walked while they were not

    def pieces(self, start: int, stop: int) -> Iterator[tuple[int, int]]:
        """Yield the places left in ``[start, stop)`` (within ``size``), as ranges."""
        if self.apart is None and (
            len(self.taken) == 1
            or self.walked >= sum(len(taken) for taken in self.taken)
        ):
            self.apart = self.taken[0] if len(self.taken) == 1 else _joined(*self.taken)
        if self.apart is not None:
            ranges: Iterator[tuple[int, int]] = _overlapping(self.apart, start, stop)
        else:
            ranges = heapq.merge(
                *(_overlapping(taken, start, stop) for taken in self.taken)
            )
        at = start
        for low, high in ranges:
            self.walked += 1
            if low > at:
                yield at, low
            at = max(at, high)
        if at < stop:
            yield at, stop

    def __iter__(self) -> Iterator[tuple[int, int]]:
        return self.pieces(0, self.size)

    def __bool__(self) -> bool:
        """Whether any place is left; read once."""
        if self.known is None:
            self.known = next(iter(self), None) is not None
        return self.known


@dataclass(eq=False)
class _Takers:
    """Entities that may take an earlier one's runs, as one set.

    Those of a group naming every run (no start_times), or those of a
    group naming one run by start (see :meth:`_Owners.left`): ``members``,
    in feed order. One object per set of entities, whatever groups, trips
    or runs it serves. ``size`` counts their dates.

    What it takes from an earlier entity -- the places among that one's
    dates a later member lists -- is read once per entity (``taken``):
    from each later member's dates shared with it (read once a pair of
    entities, from the fewer of their dates, and kept for every set
    either is in, see :meth:`_Owners._shared_dates`), until that work for
    the set (``spent``) has cost as much as indexing every member's dates
    by day. Then the index is built (``latest``: each day's last member),
    and every entity after reads it, from the fewer of its own dates and
    those indexed. So the entities a set serves cost at most about twice
    the cheaper of the two, however many trips and runs share it; and a
    set sharing members with another reads none of their pairs again.
    """

    members: tuple[_Claim, ...]
    orders: tuple[int, ...]
    size: int
    spent: int = 0
    latest: dict[date, int] | None = None
    taken: dict[int, tuple[tuple[int, int], ...]] = field(default_factory=dict)


@dataclass(eq=False)
class _Listers:
    """A group's entities listing start times, to find those naming a run.

    Each run's (:meth:`named`) asks them each, a search of its starts
    (:meth:`_Claim.names`), until those questions have cost as much as
    indexing every start of theirs once, which is then done; every run
    after searches that index. The same bound as :class:`_DayClaims`.
    """

    members: tuple[_Claim, ...]
    size: int  # the starts they list, counted with repeats
    asked: int = 0
    starts: list[tuple[int, int]] | None = None  # (start, entity's order)

    def named(self, slot: tuple[int, int]) -> tuple[int, ...]:
        """Return the places in the feed of those naming the run ``slot`` names."""
        if self.starts is None:
            self.asked += len(self.members)
            found = tuple(claim.order for claim in self.members if claim.names(slot))
            if self.asked >= self.size:
                self.starts = sorted(
                    (start, claim.order)
                    for claim in self.members
                    for start in claim.start_secs or ()
                )
            return found
        lo, hi = slot
        n = bisect.bisect_left(self.starts, (lo,))
        named: set[int] = set()
        while n < len(self.starts) and self.starts[n][0] < hi:
            named.add(self.starts[n][1])
            n += 1
        return tuple(sorted(named))


class _Owners:
    """Which entity's detour each run takes.

    "On any given service date, a trip MUST NOT be assigned to more than
    one TripModifications object", so a run is rebuilt by the one entity
    selecting it -- a trip it names, on one of its service dates ("A
    trip_id will only be modified if it runs on a given service date",
    which the run does), and the run its start_times name (see
    :meth:`_Claim.names`). Where a feed assigns a run to several anyway,
    the last in feed order rebuilds it, as the later of two TripUpdates
    for one run wins.

    Trips the same entities name share their answers: each such list of
    entities is a group (:attr:`groups`). The entities assigning a group's
    trips on a day are found once (:meth:`day`), from the group or those
    listing the day, whichever are fewer -- never from an index by trip
    and day, which one entity naming many trips on many days would make
    the product of the two -- and its runs ask them as
    :class:`_DayClaims` says. Which of an entity's days later entities
    leave it a run on is read from the sets of entities taking it
    (:meth:`left`, :class:`_Takers`).

    Every answer about an entity's days is kept under that entity and a
    set of entities -- one :class:`_Takers`, shared by every group, trip
    and run the same entities serve -- and is sized by those entities'
    dates: never by trips, runs or days of anything else, nor their
    product. A run's own answer is only which sets those are. That bounds
    each answer, not their total: an entity has one for each set of
    entities meeting it, and each set reads what it takes afresh (see
    :meth:`_taken`), sharing only the pairs' dates. So where many sets
    meet one entity -- a feed assigning runs to several entities against
    the spec, or many entities each naming a different subset of the
    same trips' start times -- the whole can cost more than the
    message's size.
    """

    def __init__(self, entities: Sequence[TripModifications]) -> None:
        self.claims: list[_Claim] = []  # in feed order
        self.by_trip: dict[str, list[_Claim]] = {}
        self.by_date: dict[date, list[_Claim]] = {}
        for order, entity in enumerate(entities):
            claim = _claim(order, entity)
            self.claims.append(claim)
            for trip_id in entity.trip_ids:
                self.by_trip.setdefault(trip_id, []).append(claim)
            for day in claim.dates:
                self.by_date.setdefault(day, []).append(claim)
        # Each trip's entities, in feed order, one tuple for every trip the
        # same ones name; those of each naming every run, as one set; and
        # those listing start times.
        self.group_of: dict[str, int] = {}
        self.groups: list[tuple[_Claim, ...]] = []
        self._whole: list[_Takers | None] = []
        self._listers: list[_Listers | None] = []
        self._sets: dict[tuple[int, ...], _Takers] = {}
        numbered: dict[tuple[int, ...], int] = {}
        for trip_id, claims in self.by_trip.items():
            n = numbered.setdefault(tuple(c.order for c in claims), len(self.groups))
            if n == len(self.groups):
                self.groups.append(tuple(claims))
                self._whole.append(
                    self._set(tuple(c.order for c in claims if c.start_secs is None))
                )
                listers = tuple(c for c in claims if c.start_secs is not None)
                self._listers.append(
                    _Listers(listers, sum(len(c.start_secs or ()) for c in listers))
                    if listers
                    else None
                )
            self.group_of[trip_id] = n
        self._days: dict[tuple[int, date], _DayClaims] = {}
        self._named: dict[tuple[int, tuple[int, int]], _Takers | None] = {}
        self._shared: dict[tuple[int, int], tuple[tuple[int, int], ...]] = {}
        self._left: dict[tuple[int, _Takers | None, _Takers | None], _Left] = {}

    def _set(self, orders: tuple[int, ...]) -> _Takers | None:
        """Return the one set of the entities at ``orders`` (ascending), if any."""
        if not orders:
            return None
        if (found := self._sets.get(orders)) is None:
            members = tuple(self.claims[order] for order in orders)
            found = self._sets[orders] = _Takers(
                members, orders, sum(len(claim.dates) for claim in members)
            )
        return found

    def left(self, claim: _Claim, trip_id: str, slot: tuple[int, int] | None) -> _Left:
        """Return where among ``claim``'s dates later entities leave it runs.

        Of ``trip_id``: every date but those a later entity naming the
        trip lists and takes every run of it on -- one naming every run
        (no start_times), or, for a plain trip whose run ``slot`` names
        (None for a repeating trip), one naming that run. On the dates left
        a later entity listing start times may still take some runs, which
        each run asks (see :class:`_DayClaims`).

        The two kinds of takers are each one set (:class:`_Takers`): the
        group's entities naming every run, and those of its listing start
        times that name ``slot`` (:class:`_Listers`, once a group and
        slot). What each takes from ``claim`` is read once per set, and the
        answer is kept per entity and the two sets: every trip and run the
        same entities take share it, never re-reading ``claim``'s dates.
        """
        n = self.group_of[trip_id]
        whole = self._whole[n]
        named = None
        if slot is not None and (listers := self._listers[n]) is not None:
            if (n, slot) in self._named:
                named = self._named[n, slot]
            else:
                named = self._named[n, slot] = self._set(listers.named(slot))
        key = (claim.order, whole, named)
        if (found := self._left.get(key)) is None:
            found = self._left[key] = _Left(
                len(claim.dates),
                tuple(
                    taken
                    for takers in (whole, named)
                    if takers is not None and (taken := self._taken(takers, claim))
                ),
            )
        return found

    def _taken(self, takers: _Takers, claim: _Claim) -> tuple[tuple[int, int], ...]:
        """Return where among ``claim``'s dates a later one of ``takers`` lists one.

        As ranges, ascending and apart: once per entity and set (see
        :class:`_Takers`).
        """
        if (found := takers.taken.get(claim.order)) is not None:
            return found
        later = takers.members[bisect.bisect_right(takers.orders, claim.order) :]
        if not later:
            found = ()
        elif takers.latest is not None:
            latest = takers.latest
            if len(latest) < len(claim.dates):
                found = _places_of(
                    claim,
                    sorted(day for day, order in latest.items() if order > claim.order),
                )
            else:
                found = tuple(
                    _ranges(
                        [
                            place
                            for place, day in enumerate(claim.dates)
                            if latest.get(day, -1) > claim.order
                        ]
                    )
                )
        else:
            # Each pair not read before costs the fewer of the two's dates:
            # read once, for every set either is in.
            takers.spent += len(later) + sum(
                min(len(claim.dates), len(rival.dates))
                for rival in later
                if (claim.order, rival.order) not in self._shared
            )
            lists = [self._shared_dates(claim, rival) for rival in later]
            found = tuple(_joined(*lists))
            takers.spent += sum(len(shared) for shared in lists)
            if takers.spent >= takers.size:
                takers.latest = {
                    day: member.order
                    for member in takers.members
                    for day in member.dates
                }
        takers.taken[claim.order] = found
        return found

    def _shared_dates(
        self, claim: _Claim, rival: _Claim
    ) -> tuple[tuple[int, int], ...]:
        """Return where among ``claim``'s dates ``rival`` lists one, as ranges.

        Read once a pair, from the fewer of their dates.
        """
        if (found := self._shared.get((claim.order, rival.order))) is None:
            found = self._shared[claim.order, rival.order] = (
                _places_of(claim, rival.dates)
                if len(rival.dates) < len(claim.dates)
                else tuple(
                    _ranges(
                        [
                            place
                            for place, day in enumerate(claim.dates)
                            if day in rival.days
                        ]
                    )
                )
            )
        return found

    def day(self, trip_id: str, service_date: date) -> _DayClaims:
        """Return the entities assigning ``trip_id`` on ``service_date``.

        Found once per group of entities naming trips and day: the same for
        every trip of the group.
        """
        if trip_id not in self.group_of:
            return _DayClaims(None, (), 0)
        key = (self.group_of[trip_id], service_date)
        if (found := self._days.get(key)) is None:
            named = self.by_trip.get(trip_id, [])
            listing = self.by_date.get(service_date, [])
            assigning = (
                [claim for claim in named if service_date in claim.days]
                if len(named) <= len(listing)
                else [claim for claim in listing if trip_id in claim.trip_ids]
            )
            whole = next(
                (
                    n
                    for n in range(len(assigning) - 1, -1, -1)
                    if assigning[n].start_secs is None
                ),
                None,
            )
            later = tuple(assigning if whole is None else assigning[whole + 1 :])
            found = _DayClaims(
                None if whole is None else assigning[whole],
                later,
                sum(len(claim.start_secs or ()) for claim in later),
            )
            self._days[key] = found
        return found

    def owner(
        self, trip_id: str, service_date: date, slot: tuple[int, int] | None
    ) -> _Claim | None:
        """Return the entity rebuilding the run ``slot`` names; None if none.

        With ``slot`` None, the last entity selecting every run of the trip
        that day (no start_times): the one rebuilding those no later entity
        names by start.
        """
        return self.day(trip_id, service_date).owner(slot)


def _claim(order: int, entity: TripModifications) -> _Claim:
    """Read one entity, ``order``-th in its feed, as its runs ask it."""
    return _Claim(
        order,
        entity.trip_ids,
        tuple(sorted(entity.service_dates)),
        entity.service_dates,
        entity.start_secs,
        tuple(entity.modifications),
        frozenset(
            replacement.stop_id
            for modification in entity.modifications
            for replacement in modification.replacements
        ),
        _spreads(entity.modifications),
        _starting(entity.modifications),
    )


# The call a StopSelector names: by stop_sequence, or by stop_id alone.
_StartKey = tuple[int | None, str | None]


def _start_key(modification: Modification) -> _StartKey:
    """Return the call ``modification``'s start selector names (see _StartKey)."""
    if modification.start_stop_sequence is not None:
        return (modification.start_stop_sequence, None)
    return (None, modification.start_stop_id)


def _starting(
    modifications: Sequence[Modification],
) -> dict[_StartKey, tuple[int, ...]]:
    """Return where each of ``modifications`` is, by the call its start names."""
    starting: dict[_StartKey, list[int]] = {}
    for position, modification in enumerate(modifications):
        starting.setdefault(_start_key(modification), []).append(position)
    return {key: tuple(positions) for key, positions in starting.items()}


def _spreads(
    modifications: Sequence[Modification],
) -> dict[_StartKey, tuple[int, int]]:
    """Return how far ``modifications`` can move a time, by start selector.

    Keyed by the call a start selector names: its stop_sequence, or its
    stop_id where it names none (see :func:`_selector_index`). Each the
    least and greatest move, in seconds, summed over the modifications
    starting there. Applied to a trip, a modification moves a time once
    at most -- by its propagated delay, or as a replacement timed from
    another time (its reference call's) by its travel time -- and only if
    its start names one of the trip's calls. So each time a rebuild holds
    is one of the trip's scheduled times moved by at most one of each such
    modification's: within the sum, for the keys the trip's calls answer
    to (see :meth:`_Claim.spread`). Read once per entity, whatever its
    trips.
    """
    spreads: dict[_StartKey, tuple[int, int]] = {}
    for modification in modifications:
        moves = [
            0,
            modification.propagated_delay_seconds,
            *(
                replacement.travel_time_to_stop
                for replacement in modification.replacements
                if replacement.travel_time_to_stop is not None
            ),
        ]
        key = _start_key(modification)
        least, most = spreads.get(key, (0, 0))
        spreads[key] = (least + min(moves), most + max(moves))
    return spreads


def _names(starts: Sequence[int], lo: int, hi: int) -> bool:
    """Whether one of ``starts`` (ascending) lies in ``[lo, hi)``."""
    n = bisect.bisect_left(starts, lo)
    return n < len(starts) and starts[n] < hi


def _run_reaches(
    calls: Sequence[TripCall], window: tuple[datetime, datetime | None] | None
) -> bool:
    """Whether a run's calls span any of ``window``.

    ``window`` is (earliest, latest or None): the bounds a query reads
    scheduled rows within, its grace included. A run wholly outside them
    has no row there, as no scheduled run does.
    """
    if window is None:
        return True
    times = [when for call in calls for when in (call.arrival, call.departure) if when]
    if not times:
        return False
    earliest, latest = window
    return _by_end(min(times), latest) and max(times) >= earliest


def _replacing(
    trip: RealtimeTrip,
    concrete_trip_id: str,
    summaries: Mapping[str, TripSummary],
) -> RealtimeTrip:
    """Return a replacement as its run: that trip's id, route and direction.

    A TripDescriptor's route and direction only select the trip; they
    cannot move it to another route. The headsign and short name may
    differ ("when it differs from the original"), else are the trip's, and
    so is its accessibility where the update's VehicleDescriptor states
    none (NO_VALUE: "it won't be overwritten"). A
    run of headway-based service (:attr:`RealtimeTrip.run`) shows under
    its own start's id, standing in for the repetition whose slot holds
    that start.
    """
    route_id, headsign, direction_id, short_name, wheelchair = summaries.get(
        concrete_trip_id,
        TripSummary(trip.route_id or "", None, trip.direction_id, None, None),
    )
    if trip.run is not None:
        source_trip_id, _day, start_secs = trip.run
        assert start_secs is not None  # a slot is found only by a start
        concrete_trip_id = repetition_trip_id(source_trip_id, start_secs)
    return replace(
        trip,
        trip_id=concrete_trip_id,
        route_id=route_id,
        headsign=trip.headsign or headsign,
        direction_id=direction_id,
        trip_short_name=trip.trip_short_name or short_name,
        wheelchair_accessible=_wheelchair(wheelchair, trip.wheelchair_accessible),
    )


def _copy(record: TripUpdateRecord, run: TripInstanceCalls) -> RealtimeTrip:
    """Build a DUPLICATED copy of its original's moved run.

    "This new trip is a copy of an existing trip in static GTFS except for
    the service start date and time": its trip descriptors are the
    original's (headsign and short name may differ, from TripProperties).
    Its calls are the original's moved, each with the original's stop
    descriptors, and its StopTimeUpdates predict against them as a
    scheduled trip's do -- "Real-time prediction delay values are applied
    to this calculated schedule time", and a time stands as given; a call
    it skips, or one with no time, is not shown. But an update stating
    ``scheduled_time`` -- "if a duplicated trip runs have different run or
    dwell times compared to the original" -- states the copy's own
    schedule: the copy is then its updates alone (see
    :func:`~aiomobilitydatabase.feeds.rt.stated_copy_calls`), never a mix
    of their times and the original's, on the original's stops and their
    descriptors.
    """
    # Only updates that land on the trip's own stops (and are not SKIPPED)
    # can state its times.
    stated = stated_copy_calls(record.entry, run.calls)
    calls = (
        stated
        if any(call.scheduled_arrival or call.scheduled_departure for call in stated)
        else _run_calls(record.entry, run.calls)
    )
    if record.trip_headsign:
        # The original's stop headsigns would override the headsign the
        # copy now shows (a stop's headsign is the one shown there).
        calls = tuple(replace(call, stop_headsign=None) for call in calls)
    assert record.copy_trip_id is not None
    return RealtimeTrip(
        trip_id=record.copy_trip_id,
        route_id=run.route_id,
        direction_id=run.direction_id,
        headsign=record.trip_headsign or run.headsign,
        start_date=record.copy_start_date,
        vehicle_id=record.entry.vehicle_id,
        calls=calls,
        wheelchair_accessible=_wheelchair(
            run.wheelchair_accessible, record.entry.wheelchair_accessible
        ),
        bikes_allowed=run.bikes_allowed,
        trip_short_name=record.trip_short_name or run.trip_short_name,
    )


def _run_calls(
    entry: TripUpdateEntry,
    calls: Sequence[TripCall],
    detoured: Sequence[TripCall] | None = None,
) -> tuple[RealtimeCall, ...]:
    """Return a run's calls with its updates resolved against them.

    The updates are resolved against ``calls``, the run's own schedule, and
    shown on the run as given or, where a detour rebuilt it, on
    ``detoured``: "TripUpdates for the original trip_id will apply to the
    modified trip", and "the static GTFS information used should be from
    the static GTFS before any TripModifications applied". A call the
    detour kept takes its prediction ("Real time information can be
    available to the common stops"), and its delay where the detour left
    its times alone (elsewhere the delay is against a schedule no longer
    shown); a replacement stop takes none ("no ETA would be available at
    the replacement stops"). A skipped call, a GTFS-Flex call (it marks
    its place for the updates, but is no timed stop to show), and a call
    with no scheduled departure are left out -- the last even where an
    update gives it a time: the run is shown as its schedule would be, and
    the schedule's own board never shows an untimed call, so neither a
    detour nor a run's realtime rebuild can add a row the same board
    without it lacks. (A scheduled call has both times or neither; one
    keeps only its arrival where a detour or a move to another day puts
    its departure past the end of datetime, and is no row either: a row
    is placed by when it departs.)
    """
    resolved = resolve_trip_predictions(entry, calls)
    own = {call.stop_sequence: call for call in calls}
    shown: list[RealtimeCall] = []
    for call in calls if detoured is None else detoured:
        if call.on_demand:
            continue
        kept = None if call.replacement else own.get(call.stop_sequence)
        if kept is not None and call.stop_sequence in resolved.skipped:
            continue
        predicted = (
            resolved.predictions.get(call.stop_sequence) if kept is not None else None
        )
        arrival = predicted.arrival if predicted else None
        departure = predicted.departure if predicted else None
        if call.departure is None:
            continue
        unmoved = kept is not None and (kept.arrival, kept.departure) == (
            call.arrival,
            call.departure,
        )
        shown.append(
            RealtimeCall(
                stop_id=call.stop_id,
                scheduled_arrival=call.arrival,
                scheduled_departure=call.departure,
                arrival=arrival,
                departure=departure,
                delay_seconds=predicted.delay_seconds
                if predicted and unmoved
                else None,
                pickup_type=call.pickup_type,
                drop_off_type=call.drop_off_type,
                timepoint_exact=call.timepoint_exact,
                stop_headsign=call.stop_headsign,
            )
        )
    return tuple(shown)


def _times_only(entry: TripUpdateEntry) -> TripUpdateEntry:
    """Return an exact_times=0 run's updates without their delays.

    "Delay can only be used in case the trip update refers to a scheduled
    GTFS trip, as opposed to a frequency-based trip": such a trip "does not
    follow a fixed schedule", so a delay states nothing about it. Its times
    stand: an event with no time is not predicted from its update, while a
    time's offset from the run's moved schedule still carries on to later
    stops, as any update's does.
    """
    return replace(
        entry,
        delay_seconds=None,
        stop_updates=tuple(
            replace(update, arrival_delay=None, departure_delay=None)
            for update in entry.stop_updates
        ),
    )


def _slot_run(
    key: TripUpdateKey,
    entry: TripUpdateEntry,
    slot: SlotRun,
    detoured: Sequence[TripCall] | None,
) -> RealtimeTrip:
    """Build an exact_times=0 run from the repetition whose slot it takes.

    It is its trip at its own start (see :meth:`StaticIndex.slot_runs`),
    rebuilt as ``detoured`` where a detour selects it, the trip's
    descriptors its own, its updates' times alone predicting it
    (:func:`_times_only`, :func:`_run_calls`). Such service "does not
    follow a fixed schedule", so no delay is reported against the moved
    one. It stands in for that repetition, shown under its own start's id,
    and is that repetition to every other descriptor -- its vehicle's, an
    alert's -- as each names it (:meth:`_Repetitions.slot_of`).
    """
    run = slot.run
    return RealtimeTrip(
        trip_id=run.trip_id,
        route_id=run.route_id,
        direction_id=run.direction_id,
        headsign=run.headsign,
        start_date=run.service_date,
        vehicle_id=entry.vehicle_id,
        calls=tuple(
            replace(call, delay_seconds=None)
            for call in _run_calls(_times_only(entry), run.calls, detoured)
        ),
        replaces=(run.source_trip_id, run.service_date, slot.slot_start),
        run=key,
        wheelchair_accessible=_wheelchair(
            run.wheelchair_accessible, entry.wheelchair_accessible
        ),
        bikes_allowed=run.bikes_allowed,
        trip_short_name=run.trip_short_name,
        service_id=run.service_id,
    )


def _detoured_run(
    run: TripInstanceCalls, detoured: Sequence[TripCall], entry: TripUpdateEntry
) -> RealtimeTrip:
    """Build a scheduled run a detour rebuilt as ``detoured``, on its day.

    "The consumer should behave as if the static GTFS would have been
    modified with the TripModifications": it is still that run -- its trip
    id, descriptors, service and block -- shown in place of its schedule,
    with its trip's updates resolved as :func:`_run_calls` says.
    """
    key = _run_key((run.source_trip_id, run.start_secs), run.service_date)
    return RealtimeTrip(
        trip_id=run.trip_id,
        route_id=run.route_id,
        direction_id=run.direction_id,
        headsign=run.headsign,
        start_date=run.service_date,
        vehicle_id=entry.vehicle_id,
        calls=_run_calls(entry, run.calls, detoured),
        replaces=key,
        wheelchair_accessible=_wheelchair(
            run.wheelchair_accessible, entry.wheelchair_accessible
        ),
        bikes_allowed=run.bikes_allowed,
        trip_short_name=run.trip_short_name,
        service_id=run.service_id,
        block_id=run.block_id,
    )


# The instants a datetime can hold, in UTC: a repetition's run exists only
# where every time it keeps has one (see _Repeating).
_FIRST_INSTANT = datetime.min.replace(tzinfo=UTC)
_LAST_INSTANT = datetime.max.replace(tzinfo=UTC)
_SECOND = timedelta(seconds=1)


def _rebuilt_run(
    instance: TripInstanceCalls,
    modifications: Sequence[Modification],
    *,
    rt_stops: Mapping[str, Stop],
    stops_by_id: Mapping[str, Stop],
    window: tuple[datetime, datetime | None] | None,
) -> RealtimeTrip | None:
    """Rebuild one scheduled run as ``modifications`` detour it, on its day.

    None where they change nothing. Outside ``window`` it shows no call but
    still stands in place of its schedule (see
    :meth:`TransitFeedHandle._detoured_runs`); it carries no update of its
    own, the runs TripUpdates address being built up front.
    """
    calls = _modified_calls(instance, modifications, rt_stops, stops_by_id)
    if calls == instance.calls:
        return None
    return _detoured_run(
        instance,
        calls if _run_reaches(calls, window) else [],
        TripUpdateEntry(stop_updates=(), delay_seconds=None, vehicle_id=None),
    )


def _spans(
    calls: Sequence[TripCall], modifications: Sequence[Modification]
) -> list[tuple[int, int, int, Modification]]:
    """Return the modifications that apply to a trip calling so, with their spans.

    Of ``modifications``, each starting at one of ``calls`` (see
    :meth:`_Claim.on`): each with the index of its start call, and of the
    calls it keeps before its replacements and resumes after them (see
    :func:`_apply_modification`), as resolved against the trip's own calls;
    one ending at none of them, or before it starts, applies to no run of
    it.
    """
    selectors = _Selectors(calls)
    spans: list[tuple[int, int, int, Modification]] = []
    for modification in modifications:
        start = selectors.index(
            modification.start_stop_sequence, modification.start_stop_id
        )
        assert start is not None  # see _Claim.on
        if modification.end_stop_sequence is None and modification.end_stop_id is None:
            kept = resume = start if modification.replacements else start + 1
        else:
            end = selectors.index(
                modification.end_stop_sequence, modification.end_stop_id
            )
            if end is None or end < start:
                continue
            kept, resume = start, end + 1
        spans.append((start, kept, resume, modification))
    return spans


class _Placements(NamedTuple):
    """Where a detour can place a trip's times, read from its calls alone.

    ``moves``: by the stop a time is placed at, each time the trip's
    rebuild can hold there, by the scheduled time it comes from (counted
    as the calls' times are, an arrival before its departure) and the
    seconds it is moved, those clustered (see :func:`_clusters`) -- so a
    question about some stops reads theirs alone, however many others
    replacements time -- and ``extent``, by each scheduled time, its least
    and greatest move at any stop; both None where the modifications share
    a start or overlap, so that one's replacements can time another's (see
    :func:`_placements`). ``spread`` bounds every move either way.
    """

    moves: Mapping[str, tuple[tuple[int, tuple[tuple[int, int], ...]], ...]] | None
    extent: tuple[tuple[int, int, int], ...] | None
    spread: tuple[int, int]


def _placements(
    calls: Sequence[TripCall],
    modifications: Sequence[Modification],
    rt_stops: Mapping[str, Stop],
    static_stops: Mapping[str, Stop],
) -> _Placements:
    """Return where ``modifications`` can place the times of a trip calling so.

    From the static calls alone -- their stops, stop_sequences and which
    times they have -- never a rebuild: which of every run's times a
    detour moves where, as :func:`_modified_calls` applies it. A selector
    names a call by its stop and stop_sequence, the same on every run;
    the modifications apply latest-span-first, so each replacement is
    timed from the call before its span before any earlier span's delay
    moves anything -- from its arrival, or its departure where the run has
    no arrival (a repetition starting in its first stop's dwell) -- and
    an earlier span's propagated delay then moves every time after it.
    Every move is made in whole seconds, and a time is given its instant
    once, from its final value: no step loses one, so whether a run's time
    has an instant is whether its final offset does, never which way it
    got there. Where no two of them share a start or overlap, each time a
    run's rebuild holds is one of its scheduled times moved by exactly one
    sum (``moves``); a run lacking that scheduled time, or whose moved
    time has no instant, holds less, never more. Where they do, one's
    replacement can time another's: only ``spread`` holds, the least and
    greatest sum of one move of each -- no more than each can ever make:
    none for a replacement whose stop nothing defines or with no travel
    time (never placed), and no delay where no call follows its span.
    """
    spans = _spans(calls, modifications)

    def travels(modification: Modification) -> list[tuple[str, int]]:
        """Return the stops and travel times of its replacements placed."""
        return [
            (replacement.stop_id, replacement.travel_time_to_stop)
            for replacement in modification.replacements
            if replacement.travel_time_to_stop is not None
            and (replacement.stop_id in rt_stops or replacement.stop_id in static_stops)
        ]

    least = most = 0
    for _start, _kept, resume, modification in spans:
        each = [0, *(travel for _stop, travel in travels(modification))]
        if resume < len(calls):  # a delay moves only calls after its span
            each.append(modification.propagated_delay_seconds)
        least += min(each)
        most += max(each)
    spread = (least, most)
    spans.sort(key=lambda span: span[0])
    if any(
        later[0] == earlier[0] or earlier[2] > later[0]
        for earlier, later in itertools.pairwise(spans)
    ):
        return _Placements(None, None, spread)
    origins: list[list[int]] = []
    count = 0
    for call in calls:
        here = [
            count + n
            for n, when in enumerate(
                when for when in (call.arrival, call.departure) if when is not None
            )
        ]
        count += len(here)
        origins.append(here)
    moves: list[tuple[str, int, int]] = []
    delay_from = [0] * (len(calls) + 1)
    replaced = [False] * len(calls)
    before = 0  # the delays of the spans before this one
    for start, kept, resume, modification in spans:
        anchor = start - 1 if start > 0 else start
        moves.extend(
            (stop_id, origin, travel + before)
            for stop_id, travel in travels(modification)
            for origin in origins[anchor]
        )
        before += modification.propagated_delay_seconds
        delay_from[resume] += modification.propagated_delay_seconds
        for index in range(kept, resume):
            replaced[index] = True
    delay = 0
    for index in range(len(calls)):
        delay += delay_from[index]
        if not replaced[index]:
            moves.extend(
                (calls[index].stop_id, origin, delay) for origin in origins[index]
            )
    by_stop: dict[str, dict[int, list[int]]] = {}
    extent: dict[int, tuple[int, int]] = {}
    for stop_id, origin, move in moves:
        by_stop.setdefault(stop_id, {}).setdefault(origin, []).append(move)
        low, high = extent.get(origin, (move, move))
        extent[origin] = (min(low, move), max(high, move))
    return _Placements(
        {
            stop_id: tuple(
                (origin, _clusters(each)) for origin, each in by_origin.items()
            )
            for stop_id, by_origin in by_stop.items()
        },
        tuple((origin, low, high) for origin, (low, high) in extent.items()),
        spread,
    )


# A trip's calls as a detour's placements read them (see _placements).
_Shape = tuple[tuple[int, str, bool, bool], ...]


def _shape(calls: Sequence[TripCall]) -> _Shape:
    """Return what a detour's placements of a trip's times follow from."""
    return tuple(
        (call.stop_sequence, call.stop_id, call.arrival is None, call.departure is None)
        for call in calls
    )


@dataclass(eq=False)
class _PlacementCache:
    """Where each entity places the times of trips calling alike, as asked.

    Each entity's placements on one shape of calls (see
    :func:`_placements`) are read once, and only for a family a query may
    reach (see :meth:`_Family.bound`): never every trip an entity names
    times its modifications; and their moves at the stops a query asks
    about, once per stops asked (:meth:`at_stops`).
    """

    rt_stops: Mapping[str, Stop]
    static_stops: Mapping[str, Stop]
    found: dict[tuple[int, _Shape], _Placements] = field(default_factory=dict)
    at: dict[
        tuple[int, _Shape, frozenset[str]],
        tuple[tuple[int, tuple[tuple[int, int], ...]], ...],
    ] = field(default_factory=dict)

    def of(self, claim: _Claim, reference: TripInstanceCalls) -> _Placements:
        """Return ``claim``'s placements on a trip calling as ``reference`` does."""
        key = (claim.order, _shape(reference.calls))
        if key not in self.found:
            self.found[key] = _placements(
                reference.calls,
                claim.on(reference.calls),
                self.rt_stops,
                self.static_stops,
            )
        return self.found[key]

    def at_stops(
        self, claim: _Claim, reference: TripInstanceCalls, stops: frozenset[str]
    ) -> tuple[tuple[int, tuple[tuple[int, int], ...]], ...]:
        """Return the moves of ``claim``'s placements at ``stops``, by origin.

        Each scheduled time a time placed at one of ``stops`` comes from,
        and the clusters of its moves there, joined over them: read once
        per entity, trips calling alike and stops -- the fewer of
        ``stops`` and the stops placed at looked up in the other. ``moves``
        not None (see :class:`_Placements`).
        """
        shape = _shape(reference.calls)
        key = (claim.order, shape, stops)
        if key not in self.at:
            moves = self.of(claim, reference).moves
            assert moves is not None
            if len(stops) <= len(moves):
                chosen = [moves[stop] for stop in stops if stop in moves]
            else:
                chosen = [found for stop, found in moves.items() if stop in stops]
            by_origin: dict[int, list[tuple[int, int]]] = {}
            for found in chosen:
                for origin, clusters in found:
                    by_origin.setdefault(origin, []).extend(clusters)
            self.at[key] = tuple(
                (origin, _merged(clusters)) for origin, clusters in by_origin.items()
            )
        return self.at[key]


def _clusters(offsets: Iterable[int]) -> tuple[tuple[int, int], ...]:
    """Return ``offsets`` as runs of them no more than a day apart, ascending.

    Each as its least and greatest: together they hold every offset, and
    no gap of more than a day between two of them is spanned.
    """
    return _merged((offset, offset) for offset in offsets)


def _merged(
    clusters: Iterable[tuple[int, int]],
) -> tuple[tuple[int, int], ...]:
    """Return the offsets of ``clusters`` as :func:`_clusters` would.

    Each of ``clusters`` (least, greatest) the clusters of some offsets:
    those of all of them are theirs, joined where they overlap or lie no
    more than a day apart -- every gap inside one already no wider.
    """
    found: list[tuple[int, int]] = []
    for low, high in sorted(clusters):
        if found and low - found[-1][1] <= _ONE_DAY_SECS:
            found[-1] = (found[-1][0], max(found[-1][1], high))
        else:
            found.append((low, high))
    return tuple(found)


class _ShownCall(NamedTuple):
    """A call the runs of a :class:`_Piece` show, as a board would read it.

    ``offset`` is its departure in seconds after its day's start plus the
    run's start; ``headsign`` the one a board filters it by (the call's
    own, else the run's); ``boards`` and ``alights`` whether a journey may
    board or alight there (see :func:`_realtime_journeys`).
    """

    stop_id: str
    offset: int
    headsign: str | None
    boards: bool
    alights: bool


@dataclass(frozen=True)
class _Piece:
    """Starts of one repeating detour whose runs it rebuilds alike.

    Every run starting ``lo`` .. ``hi`` (inclusive) is the
    ``representative``'s rebuild moved by the difference in start: the
    same calls timed, the same moved, and the same moved past an end of
    datetime (see :meth:`_Detours._pieces`). ``detoured`` says whether the
    detour changes them, and so hides their schedule; ``shown`` holds each
    call they show; ``route_id`` is theirs.
    """

    lo: int
    hi: int
    representative: int
    detoured: bool
    shown: tuple[_ShownCall, ...]
    route_id: str | None


@dataclass(frozen=True)
class _BoardWant:
    """The calls of a detoured run one board can show: stops and filters."""

    stops: frozenset[str]
    routes: frozenset[str] | None
    headsigns: frozenset[str] | None

    @classmethod
    def of(cls, query: ArrivalsQuery) -> _BoardWant:
        """Return what ``query``'s board shows (see :func:`_select_arrivals`)."""
        return cls(
            frozenset(query.stop_ids),
            None if query.route_ids is None else frozenset(query.route_ids),
            None if query.headsigns is None else frozenset(query.headsigns),
        )

    def offsets(self, piece: _Piece) -> list[int]:
        """Return the offsets of the calls of ``piece``'s runs it shows."""
        if self.routes is not None and piece.route_id not in self.routes:
            return []
        return [
            call.offset
            for call in piece.shown
            if call.stop_id in self.stops
            and (self.headsigns is None or call.headsign in self.headsigns)
        ]


@dataclass(frozen=True)
class _JourneyWant:
    """The boardings of a detoured run one stop pair rides.

    A boarding at ``origin`` with an alighting at ``destination`` after it
    (see :func:`_realtime_journeys`).
    """

    origin: str
    destination: str

    def offsets(self, piece: _Piece) -> list[int]:
        """Return the offsets of the boardings of ``piece``'s runs it rides."""
        shown = piece.shown
        return [
            call.offset
            for n, call in enumerate(shown)
            if call.stop_id == self.origin
            and call.boards
            and any(
                later.stop_id == self.destination and later.alights
                for later in shown[n + 1 :]
            )
        ]


type _Want = _BoardWant | _JourneyWant


def _want_stops(want: _Want) -> frozenset[str]:
    """Return the stops whose calls' times say whether ``want`` shows a run.

    A board's calls at its stops; a journey's boardings, at its origin.
    """
    if isinstance(want, _JourneyWant):
        return frozenset((want.origin,))
    return want.stops


def _punctured(lo: int, hi: int, points: Iterable[int]) -> list[tuple[int, int]]:
    """Return ``[lo, hi]`` less ``points``, as inclusive ranges."""
    ranges: list[tuple[int, int]] = []
    for point in sorted(point for point in points if lo <= point <= hi):
        if point > lo:
            ranges.append((lo, point - 1))
        lo = point + 1
    if lo <= hi:
        ranges.append((lo, hi))
    return ranges


@dataclass
class _Repeating:
    """A frequency trip all of whose repetitions detours select, on one day.

    Every run of ``source`` on ``service_date`` is rebuilt by ``claim``
    -- the last entity naming the trip and day with no start_times (see
    :class:`_Owners`) -- except the
    ``exceptions``: the runs a later entity names by start (rebuilt by
    its modifications instead), those TripUpdates address (predicted),
    and those realtime removes or replaces. Those are built one by one;
    the rest only as a query reaches them, and never all at once: how
    often a trip repeats bounds no query's work.
    """

    template: FrequencyTemplate
    source: str
    service_date: date
    day_start: datetime
    claim: _Claim
    exceptions: frozenset[int]
    pieces: list[_Piece] | None = None

    def key(self, start: int) -> TripUpdateKey:
        """Return the matched realtime key of the run at ``start``."""
        return (self.source, self.service_date, start)

    def lazy_starts(self, ranges: Iterable[tuple[int, int]]) -> set[int]:
        """Return the starts in ``ranges`` this detour rebuilds lazily."""
        repetitions = self.template.repetitions
        return {
            start
            for lo, hi in ranges
            if lo <= hi
            for start, _row in repetitions.starts(lo, hi)
        } - self.exceptions

    def spans(self) -> list[tuple[int, int]]:
        """Return the ranges of starts whose runs exist with one timing.

        Those of :func:`_timing_spans` a run of which exists on this day:
        where both its earliest and latest kept time have instants.
        """
        return _timing_spans(
            self.template,
            -((self.day_start - _FIRST_INSTANT) // _SECOND),
            (_LAST_INSTANT - self.day_start) // _SECOND,
        )


def _timing_spans(
    template: FrequencyTemplate,
    least_instant: int | None = None,
    most_instant: int | None = None,
) -> list[tuple[int, int]]:
    """Return the ranges of a repeating trip's starts whose runs have one timing.

    Latest first, each inclusive. A start moves the template by ``start -
    anchor``, leaving untimed each time it would move before the day
    starts: so which template times stay timed changes only where a start
    crosses ``anchor - time``, and a run's earliest time is then the least
    kept, its latest always the template's latest -- a later range's runs
    keep every time an earlier one's do, and more. With ``least_instant``
    and ``most_instant`` (a day's datetime limits, in seconds from its
    start), only starts whose run has an instant for both.
    """
    # A repeating trip has a start and a timed call: the build keeps
    # neither a frequencies.txt row with no start nor a template with no
    # anchor.
    repetitions = template.repetitions
    times = template.times
    last = repetitions.latest_by(None)
    assert last is not None
    first = min(row.start for row in repetitions.rows)
    anchor = repetitions.anchor
    latest = times[-1]
    found: list[tuple[int, int]] = []
    below: int | None = None  # the span before's least start, less one
    for least in times:
        lo, hi = max(first, anchor - least), last
        if least_instant is not None:
            lo = max(lo, anchor + least_instant - least)
        if most_instant is not None:
            hi = min(hi, anchor + most_instant - latest)
        if below is not None:
            hi = min(hi, below)
        below = anchor - least - 1
        start = repetitions.latest_by(hi)
        if lo <= hi and start is not None and start >= lo:
            found.append((lo, hi))
    return found


def _shown_calls(
    instance: TripInstanceCalls, calls: Sequence[TripCall], start: int
) -> tuple[_ShownCall, ...]:
    """Return the calls a board reads of ``instance`` rebuilt as ``calls``.

    Each offset is from the run's ``start`` after its day's start.
    """
    no_update = TripUpdateEntry(stop_updates=(), delay_seconds=None, vehicle_id=None)
    return tuple(
        _ShownCall(
            call.stop_id,
            (call.scheduled_departure - instance.day_start_utc) // _SECOND - start,
            call.stop_headsign or instance.headsign,
            call.pickup_type is not PickupDropOffType.NONE,
            call.drop_off_type is not PickupDropOffType.NONE,
        )
        for call in _run_calls(no_update, instance.calls, list(calls))
        if call.scheduled_departure is not None
    )


# A service day starts at its noon minus 12 hours, local: no further from
# its date's midnight, UTC, than the widest UTC offset (+14 hours, or -12)
# and the widest daylight-saving shift (2 hours) together.
_DAY_START_SPREAD = 16 * 3600
# Of the dates _Family.span finds, those this far from either end may meet
# no run there (a day starts within _DAY_START_SPREAD of its midnight); any
# between them does.
_SPAN_EDGE = 3
# Of a family's dates a slice reaches, as many as are each read where they
# start -- by date, a read every trip shares; past that, those its trip's
# service runs on are found first, by reads of its own (see
# _Detours._running_days). Two weeks: a board of a few days reads its
# trips' days as it would without the detour.
_FEW_DAYS = 16
_ONE_DAY_SECS = 86_400
# Datetime's last whole second, in seconds from its first instant.
_LAST_SECOND = date.max.toordinal() * _ONE_DAY_SECS - 1
_LATEST_DATETIME = datetime.max.replace(tzinfo=UTC)


def _date_near(when: datetime, seconds: int) -> date:
    """Return the date of ``when`` moved by ``seconds``; past an end, that end's."""
    try:
        return (when + timedelta(seconds=seconds)).date()
    except OverflowError:
        return date.max if seconds > 0 else date.min


def _runs_at(
    asks: Sequence[tuple[RunDayIndex, str, Sequence[tuple[int, int]]]],
) -> list[list[int]]:
    """Return where each service runs among its index's days at its places."""
    return [running.runs(service, places) for running, service, places in asks]


def _latest_start(template: FrequencyTemplate) -> int:
    """Return a repeating trip's last start: a build keeps none without one."""
    last = template.repetitions.latest_by(None)
    assert last is not None
    return last


def _reference_start(template: FrequencyTemplate) -> int:
    """Return the repetition whose schedule bounds a repeating trip's runs.

    Its first leaving no call untimed (see :class:`FrequencyTemplate`),
    else its last, leaving the fewest -- every other run's timed calls
    are among its -- the earliest so, as the least far from its day's
    start.
    """
    repetitions = template.repetitions
    first = repetitions.earliest_from(repetitions.anchor - template.times[0])
    return _latest_start(template) if first is None else first


def _run_slot(
    template: FrequencyTemplate | None, first: int | None, start: int | None
) -> tuple[bool, tuple[int, int] | None]:
    """Return whether ``start`` names a run of its trip, and the run's slot.

    A plain trip's run has no start of its own (a descriptor's is dropped,
    see :func:`_dated`) and is named by its first departure ``first``; a
    repeating trip's by one of its repetitions' starts, the slot holding
    those naming it (:meth:`_Repetitions.slot_end`).
    """
    if template is None:
        return start is None, None if first is None else (first, first + 1)
    repetitions = template.repetitions
    if start is None or repetitions.row_of(start) is None:
        return False, None
    return True, (start, repetitions.slot_end(start))


@dataclass(frozen=True)
class _Family:
    """The runs of one trip one entity may detour, and where they can call.

    Read from one run of the trip on a reference day, ``reference``
    (:meth:`StaticIndex.reference_calls`; a repeating trip's, see
    :func:`_reference_start`), and never rebuilt to answer a query: a
    run's times are its day's start plus offsets every run of the trip
    shares (a repetition's moved by its start), less any it loses -- a
    repetition starting before its first arrival's dwell ends loses that
    arrival, a run near an end of datetime the times past it. So
    ``static``, the least and greatest offset of the reference's scheduled
    times (one losing the fewest), bounds every run's; ``times`` are them
    all, in order. :meth:`bound` holds every offset a run's rebuilt times
    at some stops can take, read from the trip's static calls alone (see
    :func:`_placements`), as runs of offsets no more than a day apart (see
    :func:`_clusters`), so a call moved far leaves no span of days between
    reached, nor do calls at other stops; :attr:`extent`, the least and
    greatest at any. A bound, never a prediction: it says which runs may show a
    call in a slice of a query's window, and each of those is rebuilt on
    its own day (see :meth:`_Detours.cover`), which says what it shows.
    Read only for a family a slice may reach, by ``loose``: ``static``
    widened by the entity's spread on the trip's calls
    (:meth:`_Claim.spread`), which holds :attr:`extent` and costs one
    pass over them. ``placements`` reads them, once per entity and trips
    calling alike. ``stops`` holds the trip's stops; a run can call at
    those and the entity's replacements, ``claim.stops`` -- both shared,
    by every family of the trip and of the entity (see :class:`_Trip`),
    so a family's own size is the same however many either has. ``last``
    is the last of the entity's dates the trip's service can run on.
    ``template`` None: a plain trip, whose run starts with its day and is
    named by ``first``, its first departure.
    """

    claim: _Claim
    source: str
    template: FrequencyTemplate | None
    first: int | None
    reference: TripInstanceCalls
    times: tuple[int, ...]
    static: tuple[int, int]
    loose: tuple[int, int]
    placements: _PlacementCache
    last: date
    stops: frozenset[str]
    bounds: dict[frozenset[str], tuple[tuple[int, int], ...]] = field(
        default_factory=dict, compare=False, repr=False
    )

    @cached_property
    def extent(self) -> tuple[int, int] | None:
        """Return the least and greatest offset its runs' rebuilt times take.

        At any stop (see above); None where they have none. From each
        scheduled time's least and greatest move: its times, however many
        replacements they time.
        """
        placements = self.placements.of(self.claim, self.reference)
        if placements.extent is None:
            low, high = self.static
            least, most = placements.spread
            return (low + least, high + most) if self.times else None
        if not placements.extent:
            return None
        return (
            min(self.times[origin] + low for origin, low, _high in placements.extent),
            max(self.times[origin] + high for origin, _low, high in placements.extent),
        )

    def bound(self, stops: frozenset[str]) -> tuple[tuple[int, int], ...]:
        """Return the offsets its runs' rebuilt times at ``stops`` can take.

        As runs of offsets no more than a day apart, ascending (see
        above): from the clusters of the moves placing a time at one of
        ``stops``, each moved by the scheduled time it comes from -- those
        of its times placed there, however many other stops replacements
        time. Kept per stops asked.
        """
        if stops not in self.bounds:
            placements = self.placements.of(self.claim, self.reference)
            if placements.moves is None:
                extent = self.extent
                self.bounds[stops] = () if extent is None else (extent,)
            else:
                self.bounds[stops] = _merged(
                    (self.times[origin] + low, self.times[origin] + high)
                    for origin, clusters in self.placements.at_stops(
                        self.claim, self.reference, stops
                    )
                    for low, high in clusters
                )
        return self.bounds[stops]

    def starts(self) -> tuple[int, int]:
        """Return the least and greatest start of one of its runs in a day."""
        if self.template is None:
            return 0, 0
        rows = self.template.repetitions.rows
        return min(row.start for row in rows), _latest_start(self.template)

    def places(
        self,
        lo: datetime,
        hi: datetime,
        offsets: Sequence[tuple[int, int]],
        left: _Left,
    ) -> list[tuple[int, int]]:
        """Return where among its dates a run can place a time there, as ranges.

        Those whose runs can place one of ``offsets`` -- ``bound``, or
        ``static`` for the schedule -- within ``[lo, hi]`` (give or take
        where a day starts, see ``_DAY_START_SPREAD``), found by bisection,
        a range of offsets at a time; of those, only the places among its
        dates ``left`` holds (see :meth:`_Owners.left`), found by bisection
        too -- never a date between two of them. Ascending; which of them
        its trip's service runs on, :meth:`_Detours._running_days` finds.
        """
        return [
            piece
            for start, stop in _joined(
                sorted(self.span(lo, hi, offset) for offset in offsets)
            )
            for piece in left.pieces(start, stop)
        ]

    def span(
        self, lo: datetime, hi: datetime, offsets: tuple[int, int]
    ) -> tuple[int, int]:
        """Return where among its dates :meth:`days` finds ``offsets``'s.

        As indices ``[start, stop)`` into ``claim.dates``: by bisection
        alone, however many dates lie between.
        """
        first, last = self.starts()
        least, most = offsets
        dates = self.claim.dates
        return (
            bisect.bisect_left(
                dates, _date_near(lo, -(last + most + _DAY_START_SPREAD))
            ),
            bisect.bisect_right(
                dates,
                min(_date_near(hi, _DAY_START_SPREAD - first - least), self.last),
            ),
        )

    def reach(
        self,
        day_start: datetime,
        lo: datetime,
        hi: datetime,
        offsets: Sequence[tuple[int, int]],
    ) -> list[tuple[int, int]]:
        """Return the starts whose runs can place a time in ``[lo, hi]``.

        On the day starting ``day_start``, a time at one of ``offsets``
        (ascending ranges, as ``days`` reads them): as ranges of starts,
        each from its first to its last inclusive, ascending and apart.
        """
        least = -((day_start - lo) // _SECOND)
        most = (hi - day_start) // _SECOND
        found: list[tuple[int, int]] = []
        for low, high in reversed(offsets):  # by start, ascending
            first, last = least - high, most - low
            if found and first <= found[-1][1] + 1:
                found[-1] = (found[-1][0], max(found[-1][1], last))
            else:
                found.append((first, last))
        return found

    def meets(
        self,
        day_start: datetime,
        lo: datetime,
        hi: datetime,
        offsets: Sequence[tuple[int, int]],
    ) -> bool:
        """Whether a run of the day starting ``day_start`` can be in ``[lo, hi]``.

        That is, can place a time at one of ``offsets`` there (see
        :meth:`reach`).
        """
        least, latest = self.starts()
        return any(
            max(first, least) <= min(last, latest)
            for first, last in self.reach(day_start, lo, hi, offsets)
        )

    def may_show(self, want: _Want) -> bool:
        """Whether a call of one of its runs can be one ``want`` shows."""
        stops, replacing = self.stops, self.claim.stops
        if isinstance(want, _JourneyWant):
            return all(
                stop in stops or stop in replacing
                for stop in (want.origin, want.destination)
            )
        return (want.routes is None or self.reference.route_id in want.routes) and (
            not want.stops.isdisjoint(stops) or not want.stops.isdisjoint(replacing)
        )

    def slot(self, start: int | None) -> tuple[bool, tuple[int, int] | None]:
        """Return whether ``start`` names a run of its trip, and its slot."""
        return _run_slot(self.template, self.first, start)

    def within(self, *, rebuilt: bool) -> tuple[int, int]:
        """Return the first and last day every run of which stays in datetime.

        As ordinals: on every day from the first to the last, each run's
        every scheduled time -- or ``rebuilt``, every time its detour can
        give it (see :attr:`extent`) -- has an instant, give or take where a
        day starts (see ``_DAY_START_SPREAD``). Scheduled, those on which
        every run exists (a run with a time past an end has none); rebuilt,
        those on which no run's rebuild loses a time past an end (see
        :meth:`_Detours.every_run`).
        """
        first, last = self.starts()
        low, high = self.static
        if rebuilt and self.extent is not None:
            low, high = self.extent
        least = first + low - _DAY_START_SPREAD
        most = last + high + _DAY_START_SPREAD
        # A day's midnight, UTC, is (ordinal - 1) days after datetime's first
        # instant; its last whole second is _LAST_SECOND after that.
        return 1 - least // _ONE_DAY_SECS, 1 + (_LAST_SECOND - most) // _ONE_DAY_SECS

    def ceiling(self) -> datetime | None:
        """Return the latest a call of one of its runs can depart.

        An upper bound: its last date's latest start, as late as that day
        can begin, plus the latest of :attr:`extent`; never past the last
        instant a query reads. None where no rebuilt run has a time.
        """
        return None if self.extent is None else self.latest(self.extent[1])

    def latest(self, offset: int) -> datetime:
        """Return the latest a time at ``offset`` of one of its runs can be.

        Its last date's latest start, as late as that day can begin, plus
        ``offset``; never past the last instant a query reads. With
        ``loose``'s, a bound on :meth:`ceiling` that reads no rebuild.
        """
        day = datetime(self.last.year, self.last.month, self.last.day, tzinfo=UTC)
        latest = self.starts()[1] + offset
        try:
            when = day + timedelta(days=1, seconds=latest)
        except OverflowError:
            return _LATEST_INSTANT
        return min(when, _LATEST_INSTANT)


class _Trip(NamedTuple):
    """What every family of one trip shares, read once from its reference.

    Its stops, and its reference's times as offsets from its start, in
    order, with their least and greatest (see :class:`_Family`).
    """

    stops: frozenset[str]
    times: tuple[int, ...]
    static: tuple[int, int]


def _trip(reference: TripInstanceCalls) -> _Trip:
    """Return what every family of ``reference``'s trip shares."""
    start = reference.start_secs or 0
    times = tuple(
        (when - reference.day_start_utc) // _SECOND - start
        for call in reference.calls
        for when in (call.arrival, call.departure)
        if when is not None
    )
    return _Trip(
        frozenset(call.stop_id for call in reference.calls),
        times,
        (min(times), max(times)) if times else (0, 0),
    )


def _family(
    claim: _Claim,
    source: str,
    *,
    template: FrequencyTemplate | None,
    first: int | None,
    reference: TripInstanceCalls,
    trip: _Trip,
    last_service: date | None,
    placements: _PlacementCache,
) -> _Family | None:
    """Return the runs of ``source`` ``claim`` may detour; None if none.

    None where its start_times cannot name a plain trip's run, or where
    none of its dates falls before the trip's service ends.
    ``placements`` reads where the detour can place the trip's times, if
    a query asks (see :meth:`_Family.bound`): nothing is rebuilt here, a
    query rebuilds the runs it reaches.
    """
    if template is None:
        _named, slot = _run_slot(None, first, None)
        if not claim.names(slot):
            return None
    else:
        assert reference.start_secs is not None
    if last_service is None:
        return None
    n = bisect.bisect_right(claim.dates, last_service)
    if not n:
        return None
    low, high = trip.static
    least, most = claim.spread(reference.calls)
    return _Family(
        claim=claim,
        source=source,
        template=template,
        first=first,
        reference=reference,
        times=trip.times,
        static=trip.static,
        loose=(low + least, high + most),
        placements=placements,
        last=claim.dates[n - 1],
        stops=trip.stops,
    )


@dataclass
class _Detours:
    """Every run realtime's detours rebuild, as a query's window reaches it.

    ``built`` starts with the runs built up front (see
    :meth:`TransitFeedHandle._detoured_runs`): those TripUpdates address,
    their predictions on them. Every other run a detour selects -- however
    many trips its entity names, on however many days, however often they
    repeat -- is rebuilt as a query reaches it (:meth:`cover`): one with a
    call a slice of the query's window can show, or a scheduled row the
    slice read, which a detour hides wherever it moves the run. Which of
    an entity's days and runs a slice can reach, each of ``families`` says
    from where its detour can place its times at the stops asked about
    (:meth:`_Family.bound`) -- by bisection over the entity's dates, then
    by start -- so a slice's work is the runs that
    can show a call there, never the trips times the days a message
    names, nor the trips times the modifications. A
    repeating trip's runs of one day are a :class:`_Repeating`, made as a
    slice first reaches that day, the schedule it hides left out of every
    read (:meth:`skips`). Each run is rebuilt exactly as if up front, so
    no answer depends on when. ``updates.realtime_trips`` stays the one
    list every merge reads: ``prefix`` (the other realtime-only trips),
    every detoured run built so far in run order (day, then trip id, as up
    front), then ``copies``.
    """

    updates: TripUpdates
    prefix: list[RealtimeTrip]
    copies: list[RealtimeTrip]
    families: list[_Family]
    owners: _Owners
    rt_stops: Mapping[str, Stop]
    stops_by_id: Mapping[str, Stop]
    window: tuple[datetime, datetime | None] | None
    read: Callable[..., Awaitable[Any]]
    index: StaticIndex
    built: dict[TripUpdateKey, RealtimeTrip | None] = field(default_factory=dict)
    # Each repeating trip's day a slice reached: the entity rebuilding its
    # runs whole and those runs, or None where no entity does.
    repeating: dict[tuple[str, date], tuple[_Claim, _Repeating] | None] = field(
        default_factory=dict
    )
    _of_trip: dict[str, _Family] = field(default_factory=dict)
    _removed: frozenset[TripUpdateKey] = frozenset()
    _handled: dict[tuple[str, date], set[int]] = field(default_factory=dict)
    # The runs of a repeating trip's day an entity listing start times
    # names (see _named_by); each entity's dates, indexed once, and where
    # among them, from a position to another, one service first runs (see
    # _scoped_runs).
    _named: dict[tuple[str, int], frozenset[int]] = field(default_factory=dict)
    _day_index: dict[int, RunDayIndex] = field(default_factory=dict)
    _first_days: dict[tuple[int, str, int, int], int | None] = field(
        default_factory=dict
    )

    def __post_init__(self) -> None:
        updates = self.updates
        self._removed = frozenset(
            updates.canceled_trips | updates.deleted_trips | updates.replaced_trips
        )
        self._of_trip = {family.source: family for family in self.families}
        # The repetitions built one by one, or not at all.
        for source, day, start in (*self._removed, *self.built):
            if start is not None and day is not None:
                self._handled.setdefault((source, day), set()).add(start)

    def publish(self) -> None:
        """Set ``updates.realtime_trips``: prefix, detoured runs, copies."""
        detoured = [trip for trip in self.built.values() if trip is not None]
        detoured.sort(key=lambda trip: (trip.start_date or date.min, trip.trip_id))
        self.updates.realtime_trips = [*self.prefix, *detoured, *self.copies]

    async def _instances(
        self, keys: Iterable[TripUpdateKey]
    ) -> dict[TripUpdateKey, TripInstanceCalls]:
        """Read the scheduled runs of these keys, by key."""
        instances = await self.read(
            self.index.instance_trip_calls,
            sorted(
                {
                    (
                        source if start is None else repetition_trip_id(source, start),
                        day,
                    )
                    for source, day, start in keys
                    if day is not None
                }
            ),
        )
        return {
            (instance.source_trip_id, instance.service_date, instance.start_secs): (
                instance
            )
            for instance in instances
        }

    async def _day_starts(
        self, runs: Iterable[tuple[str, date]]
    ) -> dict[tuple[str, date], datetime]:
        """Return each of these (trip, day) whose service runs, its day's start."""
        return {
            (trip_id, day): day_start
            for trip_id, day, day_start in await self.read(
                self.index.run_days, sorted(set(runs))
            )
        }

    def _unit(
        self, family: _Family, day: date, day_start: datetime
    ) -> _Repeating | None:
        """Return the runs of ``family``'s repeating trip its entity rebuilds.

        On ``day``: every one but those a later entity names by start, and
        those handled one by one -- or None if another entity rebuilds
        them. Found once per trip and day, whichever entity asks first.
        """
        key = (family.source, day)
        if key not in self.repeating:
            found = None
            assert family.template is not None
            claims = self.owners.day(family.source, day)
            owner = claims.whole
            if owner is not None:
                exceptions = set(self._handled.get(key, ()))
                for later in claims.later:
                    exceptions |= self._named_by(family, later)
                found = (
                    owner,
                    _Repeating(
                        template=family.template,
                        source=family.source,
                        service_date=day,
                        day_start=day_start,
                        claim=owner,
                        exceptions=frozenset(exceptions),
                    ),
                )
            self.repeating[key] = found
        found = self.repeating[key]
        return found[1] if found is not None and found[0] is family.claim else None

    def _named_by(self, family: _Family, claim: _Claim) -> frozenset[int]:
        """Return the repetitions of ``family``'s trip ``claim`` names by start.

        Read once per trip and entity, by bisection: as many as it lists
        start times, at most.
        """
        key = (family.source, claim.order)
        if key not in self._named:
            assert family.template is not None
            assert claim.start_secs is not None
            self._named[key] = frozenset(
                family.template.repetitions.named_by(claim.start_secs)
            )
        return self._named[key]

    async def _pieces(self, entry: _Repeating) -> list[_Piece]:
        """Return ``entry``'s pieces, each found from one run rebuilt.

        Within a span (see :meth:`_Repeating.spans`) a run's calls are its
        template's moved by its start, and the detour moves each by what
        it moves the same call of any other run -- but a time whose final
        value lies past an end of datetime has no instant, and is dropped,
        wherever the run starts (see :func:`_modified_calls`). So the
        representative's rebuild notes each time it places; every later
        start placing each of them on the same side of both ends rebuilds
        to the same calls, moved; the first start that does not begins the
        next piece,
        from its own rebuild. Each piece ends at such a crossing, so a
        span holds as many pieces as its runs' times and the detour's
        moves can cross ends of datetime, however many starts it holds.
        """
        if entry.pieces is not None:
            return entry.pieces
        repetitions = entry.template.repetitions
        least = -((entry.day_start - _FIRST_INSTANT) // _SECOND)
        most = (_LAST_INSTANT - entry.day_start) // _SECOND
        pieces: list[_Piece] = []
        for lo, hi in entry.spans():
            cursor = lo
            while (
                start := repetitions.earliest_from(cursor)
            ) is not None and start <= hi:
                key = entry.key(start)
                # Every start of a span has a run (see _Repeating.spans).
                instance = (await self._instances([key]))[key]
                placed: list[int] = []
                calls = _modified_calls(
                    instance,
                    entry.claim.on(instance.calls),
                    self.rt_stops,
                    self.stops_by_id,
                    placed=placed,
                )
                # Each placed time's offset from the run's start: that time
                # has an instant on the run at another start s exactly when
                # s + offset does.
                moved = (instance.day_start_utc - entry.day_start) // _SECOND - start
                end = hi
                for offset in (when + moved for when in placed):
                    if start + offset < least:
                        end = min(end, least - offset - 1)  # placed from then on
                    elif start + offset <= most:
                        end = min(end, most - offset)  # placed until then
                    # Past the end of datetime: from every later start too.
                detoured = calls != instance.calls
                pieces.append(
                    _Piece(
                        cursor,
                        end,
                        start,
                        detoured,
                        _shown_calls(instance, calls, start) if detoured else (),
                        instance.route_id,
                    )
                )
                cursor = end + 1
        entry.pieces = pieces
        return pieces

    async def _build(self, todo: Mapping[TripUpdateKey, _Claim]) -> None:
        """Rebuild these runs, each by its entity's modifications, once."""
        todo = {
            key: claim
            for key, claim in todo.items()
            if key not in self.built and key not in self._removed
        }
        if not todo:
            return
        instances = await self._instances(todo)
        for key, claim in todo.items():
            instance = instances.get(key)
            # A run whose service doesn't run that day, or a start with no
            # run (its time has no instant): none.
            self.built[key] = (
                None
                if instance is None
                else _rebuilt_run(
                    instance,
                    claim.on(instance.calls),
                    rt_stops=self.rt_stops,
                    stops_by_id=self.stops_by_id,
                    window=self.window,
                )
            )
        self.publish()

    def _left(self, family: _Family) -> _Left:
        """Return where among its entity's dates ``family``'s trip is left it.

        As :meth:`_Owners.left` finds them, kept per entity and the sets of
        entities taking from it.
        """
        slot = None if family.template is not None else family.slot(None)[1]
        return self.owners.left(family.claim, family.source, slot)

    async def skips(
        self, lo: datetime, hi: datetime
    ) -> dict[tuple[str, date], list[tuple[int, int]]]:
        """Return the starts whose schedule a detour hides in ``[lo, hi]``.

        By trip and day, of the repeating trips' days whose scheduled times
        can fall there and whose service runs (see :meth:`_running_days`):
        each detoured piece's (see :meth:`_pieces`), less
        the starts handled one by one. A scheduled read leaves these out
        by range (see :meth:`StaticIndex.upcoming_departures`), so the rows
        a detour hides cost nothing to not show, however many there are.
        """
        wanted = [
            (family, family.places(lo, hi, [family.static], left))
            for family in self.families
            if family.template is not None
            and family.claim.start_secs is None
            and (left := self._left(family))
        ]
        reached = [
            (family, days)
            for (family, _places), days in zip(
                wanted, await self._running_days(wanted), strict=True
            )
        ]
        day_starts = await self._day_starts(
            (family.source, day) for family, days in reached for day in days
        )
        skip: dict[tuple[str, date], list[tuple[int, int]]] = {}
        for family, days in reached:
            for day in days:
                day_start = day_starts.get((family.source, day))
                if day_start is None:
                    continue
                if not family.meets(day_start, lo, hi, [family.static]):
                    continue  # no scheduled time of that day's runs is there
                unit = self._unit(family, day, day_start)
                # A day left it: no later entity rebuilds its runs whole.
                assert unit is not None
                for piece in await self._pieces(unit):
                    if piece.detoured:
                        skip.setdefault((family.source, day), []).extend(
                            _punctured(piece.lo, piece.hi, unit.exceptions)
                        )
        return skip

    async def cover(
        self,
        lo: datetime,
        hi: datetime,
        wants: Sequence[_Want],
        runs: Iterable[tuple[str, date, int | None]] = (),
    ) -> None:
        """Rebuild every run a slice of a query's window may show or hide.

        Those with a call ``wants`` shows departing in ``[lo, hi]`` -- each
        a row there, at its scheduled time, which no update moves -- and
        the runs of the scheduled rows ``runs`` names (trip, day, start),
        which a detour hides wherever it moves the run (a repeating trip's
        whole-day detour hides its rows from the read itself, see
        :meth:`skips`). Each is rebuilt once, whatever slices ask for it
        again, by the one entity it belongs to (see :class:`_Owners`).
        """
        if not self.families:
            return
        todo: dict[TripUpdateKey, _Claim] = {}
        for source, day, start in dict.fromkeys(runs):
            family = self._of_trip.get(source)
            if (
                family is None
                or (source, day, start) in self.built
                or (source, day, start) in self._removed
            ):
                continue
            named, slot = family.slot(start)
            claim = self.owners.owner(source, day, slot) if named else None
            if claim is not None and (
                family.template is None or claim.start_secs is not None
            ):
                todo[source, day, start] = claim
        # Which runs can show a wanted call there: see _reached. Only the
        # runs within are rebuilt, each on its own day, which says what it
        # shows.
        reached = await self._reached(lo, hi, wants)
        day_starts = await self._day_starts(
            (family.source, day) for family, _bound, days in reached for day in days
        )
        for family, bound, days in reached:
            for day in days:
                day_start = day_starts.get((family.source, day))
                if day_start is not None and family.meets(day_start, lo, hi, bound):
                    todo.update(
                        await self._showing(
                            family,
                            day,
                            day_start,
                            lo=lo,
                            hi=hi,
                            wants=wants,
                            bound=bound,
                        )
                    )
        await self._build(todo)

    async def _reached(
        self, lo: datetime, hi: datetime, wants: Sequence[_Want]
    ) -> list[tuple[_Family, tuple[tuple[int, int], ...], list[date]]]:
        """Return each family a run of which may show a wanted call in a slice.

        With where its detour can place its times at the stops ``wants``
        asks about (see :meth:`_Family.bound`), and its dates a run of
        which can place one there -- found by bisection over its dates
        from those, never every date its loose bound reaches -- that its
        trip's service runs on (see :meth:`_running_days`). Those are read
        only for a family its loose bound says can reach the slice at all:
        a few of its days at either end of those it reaches read where
        they start (see ``_SPAN_EDGE``), and any between meets it.
        """
        stops = frozenset().union(*(_want_stops(want) for want in wants))
        near: list[tuple[_Family, list[date] | None]] = []
        for family in self.families:
            if any(family.may_show(want) for want in wants) and self._left(family):
                start, stop = family.span(lo, hi, family.loose)
                if stop - start > 2 * _SPAN_EDGE:
                    near.append((family, None))
                elif start < stop:
                    near.append((family, list(family.claim.dates[start:stop])))
        edge_starts = await self._day_starts(
            (family.source, day) for family, edge in near for day in edge or ()
        )
        bounds: list[tuple[_Family, tuple[tuple[int, int], ...]]] = []
        wanted: list[tuple[_Family, list[tuple[int, int]]]] = []
        for family, edge in near:
            if edge is not None and not any(
                (day_start := edge_starts.get((family.source, day))) is not None
                and family.meets(day_start, lo, hi, [family.loose])
                for day in edge
            ):
                continue
            bound = family.bound(stops)
            if places := family.places(lo, hi, bound, self._left(family)):
                bounds.append((family, bound))
                wanted.append((family, places))
        return [
            (family, bound, days)
            for (family, bound), days in zip(
                bounds, await self._running_days(wanted), strict=True
            )
            if days
        ]

    async def _run_index(self, claim: _Claim) -> RunDayIndex:
        """Return ``claim``'s dates indexed to find where services run, once."""
        if (running := self._day_index.get(claim.order)) is None:
            running = self._day_index[claim.order] = await self.read(
                self.index.run_day_index, list(claim.dates)
            )
        return running

    async def _running_days(
        self, wanted: Sequence[tuple[_Family, Sequence[tuple[int, int]]]]
    ) -> list[list[date]]:
        """Return each family's dates at its places its trip's service runs on.

        Up to ``_FEW_DAYS`` of a family's, all: each is read where it
        starts anyway, which says whether it runs, by date -- a read
        every trip shares. Past that, those its service runs on are found
        first among its entity's dates at its places (:class:`RunDayIndex`,
        all in one read), so a family's days cost the days it runs and
        those its search passes over there, never each one its entity
        lists -- a service per date, as feeds listing every trip's dates
        in calendar_dates often have, running on one of them.
        """
        many = [
            sum(high - low for low, high in places) > _FEW_DAYS
            for _family, places in wanted
        ]
        asks = [
            (
                await self._run_index(family.claim),
                family.reference.service_id,
                places,
            )
            for (family, places), sought in zip(wanted, many, strict=True)
            if sought
        ]
        runs = iter(await self.read(_runs_at, asks) if asks else ())
        return [
            [family.claim.dates[n] for n in next(runs)]
            if sought
            else [day for low, high in places for day in family.claim.dates[low:high]]
            for (family, places), sought in zip(wanted, many, strict=True)
        ]

    async def _showing(
        self,
        family: _Family,
        day: date,
        day_start: datetime,
        *,
        lo: datetime,
        hi: datetime,
        wants: Sequence[_Want],
        bound: Sequence[tuple[int, int]],
    ) -> dict[TripUpdateKey, _Claim]:
        """Return ``family``'s runs on ``day`` that may show a wanted call there.

        On a day one of its runs can (:meth:`_Family.meets`, which
        :meth:`cover` asks first), and later entities leave it runs on
        (:meth:`_Owners.left`). With their modifications: each run whose
        times at the stops wanted, moved as far as its entity's detour can
        (``bound``, see :meth:`_Family.bound`), can fall in ``[lo, hi]``
        (see :meth:`_Family.reach`) -- to be rebuilt, which says what it
        shows -- but of a repeating trip's runs an entity rebuilds whole,
        only those whose rebuild shows a call ``wants`` does (see
        :meth:`_starts_showing`).
        """
        claim = family.claim
        source = family.source
        if family.template is None:
            # Its one run starts at 0, which meets says can show there, and
            # is its entity's on a day left it (see :meth:`_Owners.left`).
            assert self.owners.owner(source, day, family.slot(None)[1]) is claim
            return {(source, day, None): claim}
        if claim.start_secs is None:
            unit = self._unit(family, day, day_start)
            # A day left it: no later entity rebuilds its runs whole.
            assert unit is not None
            return {
                unit.key(start): unit.claim
                for start in await self._starts_showing(unit, lo, hi, wants)
            }
        found: dict[TripUpdateKey, _Claim] = {}
        for first, last in family.reach(day_start, lo, hi, bound):
            for start in family.template.repetitions.named_by(
                claim.start_secs, first, last
            ):
                _named, slot = family.slot(start)
                if self.owners.owner(source, day, slot) is claim:
                    found[source, day, start] = claim
        return found

    async def _starts_showing(
        self, entry: _Repeating, lo: datetime, hi: datetime, wants: Sequence[_Want]
    ) -> set[int]:
        """Return the lazy starts whose run shows a call ``wants`` in [lo, hi]."""
        least = -((entry.day_start - lo) // _SECOND)
        most = (hi - entry.day_start) // _SECOND
        return entry.lazy_starts(
            (max(least - offset, piece.lo), min(most - offset, piece.hi))
            for piece in await self._pieces(entry)
            for want in wants
            for offset in want.offsets(piece)
        )

    def ceiling(self, want: _Want) -> datetime | None:
        """Return the latest a lazily rebuilt run's call ``want`` shows can depart.

        None when none can. The bound a query's scan reads to, as the
        schedule's ceiling is (see :func:`_horizons`): a stop only a detour
        serves has no scheduled ceiling at all. An upper bound, from every
        trip whose runs may call there (see :meth:`_Family.ceiling`),
        nothing rebuilt: the scan stops as early once its boards settle.
        Each family's own is read only while its loose bound (see
        :meth:`_Family.latest`) could raise the greatest found.
        """
        bounds = sorted(
            (
                (family.latest(family.loose[1]), n)
                for n, family in enumerate(self.families)
                if family.may_show(want)
            ),
            reverse=True,
        )
        found: datetime | None = None
        for bound, n in bounds:
            if found is not None and bound <= found:
                break  # no family left can raise it
            ceiling = self.families[n].ceiling()
            if ceiling is not None and (found is None or ceiling > found):
                found = ceiling
        return found

    def _runs_named(
        self,
        family: _Family,
        *,
        since: int | None = None,
        upto: int | None = None,
    ) -> Iterator[int | None]:
        """Yield the runs of a day ``family``'s entity names, earliest first.

        Each by its start (None: a plain trip's one run, starting at 0);
        only those starting from ``since`` to ``upto``, where given.
        """
        claim = family.claim
        if family.template is None:
            if (since is None or since <= 0) and (upto is None or upto >= 0):
                yield None
            return
        repetitions = family.template.repetitions
        if claim.start_secs is not None:
            # Each one a start it lists names: as many as it lists, at most.
            yield from repetitions.named_by(claim.start_secs, since, upto)
            return
        start = repetitions.earliest_from(0 if since is None else since)
        while start is not None and (upto is None or start <= upto):
            yield start
            start = repetitions.earliest_from(start + 1)

    async def _scoped_runs(
        self,
        family: _Family,
        at: range,
        starts: tuple[int, int] | None = None,
    ) -> AsyncIterator[TripUpdateKey]:
        """Yield, day by day, a run of ``family``'s trip its entity names.

        On its dates at ``at`` (indices into them, ascending): each day the
        trip's service runs on and the entity names a run starting within
        ``starts``, where given, that realtime doesn't remove and that
        exists -- and that day's first such run, whether or not a later
        entity names it too (see :meth:`every_run`). Whether the entity
        names a run there at all is asked once, of any day; its dates are
        indexed once (:class:`RunDayIndex`) for every trip it names, and
        each service finds where it runs among them from where asked --
        its calendar by arithmetic, its exceptions by seeks, or once a few
        have passed over days, read on the days searched -- each search
        resumed after the last day found: so the work is the entity's
        trips and the days yielded, not their product, plus the days and
        runs passed over -- the days a service's exceptions remove, a few
        seeks step past, or its exceptions read on the days searched hold
        (see
        :class:`RunDayIndex`), and on each day yielded the runs realtime
        removes.
        """
        since, upto = (None, None) if starts is None else starts
        for _start in self._runs_named(family, since=since, upto=upto):
            break
        else:
            return  # it names none of the trip's runs there
        claim, service = family.claim, family.reference.service_id
        running = await self._run_index(claim)
        assert at.step == 1
        n, stop = at.start, at.stop
        while n < stop:
            key = (claim.order, service, n, stop)
            if key not in self._first_days:
                self._first_days[key] = await self.read(running.first, service, n, stop)
            found = self._first_days[key]
            if found is None:
                return
            day = claim.dates[found]
            last = await self._last_start(family, day)
            run = self._first_run(
                family,
                day,
                since=since,
                upto=upto
                if last is None
                else last
                if upto is None
                else min(upto, last),
            )
            if run is not None:
                yield run
            n = found + 1

    async def _last_start(self, family: _Family, day: date) -> int | None:
        """Return the latest start of a run of ``family``'s trip on ``day``.

        None where every run of the day exists (:meth:`_Family.within`);
        else read from the day's start: one starting later has a time past
        datetime, so no run, as :meth:`StaticIndex.instance_trip_calls`
        has it -- a plain trip's none at all where that is before 0.
        """
        if day.toordinal() <= family.within(rebuilt=False)[1]:
            return None
        [day_start] = (await self._day_starts([(family.source, day)])).values()
        return (_LATEST_DATETIME - day_start) // _SECOND - family.static[1]

    def _first_run(
        self,
        family: _Family,
        day: date,
        *,
        since: int | None = None,
        upto: int | None = None,
    ) -> TripUpdateKey | None:
        """Return the first run of its trip ``family``'s entity names on ``day``.

        Of those starting from ``since`` to ``upto``: the first realtime
        doesn't remove -- each passed over is removed, so a day's search is
        bounded by its removals. None if none.
        """
        source = family.source
        for start in self._runs_named(family, since=since, upto=upto):
            if (source, day, start) not in self._removed:
                return source, day, start
        return None

    async def _scope_runs(self, family: _Family) -> list[TripUpdateKey]:
        """Return runs of ``family``'s trip whose rebuilds call wherever any does.

        Of the runs its entity names (see :meth:`_scoped_runs`), each read
        rebuilt on its own day. A run calls where its detour places a
        call, and every run of one timing span (see :func:`_timing_spans`)
        has the same calls timed; one of a later span has every one an
        earlier span's has, and more. On a day clear of both ends of
        datetime (:meth:`_Family.within`), no run loses a time past one, so
        each run's rebuild calls where every run of its span does, and
        where every one of an earlier span does too -- and on any other day
        where one of its span calls, or fewer: a time lost past an end is
        no call, and a replacement it would have timed is timed from the
        call before, which has a time wherever the lost one would have.
        So one run of the latest span its entity rebuilds a run of on a
        clear day stands for every run of that span and earlier ones; the
        runs of later spans, which its entity rebuilds only on other days,
        are read each day, a run for each of that day's pieces (see
        :meth:`_pieces`) -- no run ever standing for another's day.
        """
        dates = family.claim.dates
        stop = bisect.bisect_right(dates, family.last)
        lo, hi = family.within(rebuilt=True)
        first = min(bisect.bisect_left(dates, lo, key=date.toordinal), stop)
        end = max(first, min(bisect.bisect_right(dates, hi, key=date.toordinal), stop))
        spans = [(0, 0)] if family.template is None else _timing_spans(family.template)
        runs: list[TripUpdateKey] = []
        later = spans  # latest first: those no clear day's run stands for
        for n, span in enumerate(spans):
            async for taken in self._scoped_runs(family, range(first, end), span):
                runs.append(taken)
                later = spans[:n]
                break
            else:
                continue
            break
        if not later:
            return runs
        starts = (later[-1][0], later[0][1])
        for at in (range(first), range(end, stop)):
            async for taken in self._scoped_runs(family, at, starts):
                _source, day, _start = taken
                if family.template is None:
                    runs.append(taken)
                else:
                    assert day is not None
                    runs.extend(await self._piece_runs(family, day, starts))
        return runs

    async def _piece_runs(
        self, family: _Family, day: date, starts: tuple[int, int]
    ) -> list[TripUpdateKey]:
        """Return a run its entity names of each of the day's pieces.

        Of ``family``'s repeating trip on ``day``, starting within
        ``starts``: every run of one piece is rebuilt alike (see
        :class:`_Piece`).
        """
        assert family.template is not None
        [day_start] = (await self._day_starts([(family.source, day)])).values()
        entry = _Repeating(
            template=family.template,
            source=family.source,
            service_date=day,
            day_start=day_start,
            claim=family.claim,
            exceptions=frozenset(),
        )
        last = await self._last_start(family, day)
        runs = []
        for piece in await self._pieces(entry):
            upto = min(piece.hi, starts[1], *(() if last is None else (last,)))
            taken = self._first_run(
                family, day, since=max(piece.lo, starts[0]), upto=upto
            )
            if taken is not None:
                runs.append(taken)
        return runs

    async def every_run(self) -> list[RealtimeTrip]:
        """Return each trip as each entity's detour rebuilds it, on no day.

        For a question about where detoured runs call, not when (see
        :meth:`TransitFeedHandle.get_board_alerts`) -- as the schedule's
        part of the answer is where its trips call, whichever days they
        run: where the runs each entity names call, as it rebuilds them,
        each read rebuilt on its own day (see :meth:`_scope_runs`) -- every
        entity on every run it names, even one a later entity takes (see
        :class:`_Owners`). Where a feed assigns each run one entity, as
        the spec requires, that is where the runs rebuilt call; where it
        assigns one several, the answer holds where any of their detours
        sends it, a superset: which of them takes each run, asked of every
        run an entity names, would cost the product of its runs and its
        rivals' (where boards, departures and trips ask it of each run
        they read).
        """
        no_update = TripUpdateEntry(
            stop_updates=(), delay_seconds=None, vehicle_id=None
        )
        read = [
            (family, taken)
            for family in self.families
            for taken in await self._scope_runs(family)
        ]
        instances = await self._instances(taken for _family, taken in read)
        found = []
        for family, taken in read:
            instance = instances[taken]
            calls = _modified_calls(
                instance,
                family.claim.on(instance.calls),
                self.rt_stops,
                self.stops_by_id,
            )
            if calls != instance.calls:
                found.append(_detoured_run(instance, calls, no_update))
        return found


def _wheelchair(
    static: WheelchairAccess | None, stated: WheelchairAccess | None
) -> WheelchairAccess | None:
    """Return a trip's accessibility: what its TripUpdate states, else static.

    A VehicleDescriptor's wheelchair_accessible, "When available, ...
    should overwrite the wheelchair_accessible value from the static GTFS",
    an explicit UNKNOWN too ("This value will overwrite the value from the
    GTFS"). None is NO_VALUE, which leaves the static value. Only the
    TripUpdate's descriptor counts, so a row reads the same whether or not
    a query fetched VehiclePositions (an attached vehicle keeps its own).
    """
    return static if stated is None else stated


def _realtime_vehicle(
    trip: RealtimeTrip, vehicles: _Vehicles
) -> VehiclePosition | None:
    """Return the vehicle running a realtime-only trip.

    A replacement is the run it replaces, matched exactly as that run is:
    by its trip, repetition and service day -- an exact_times=0 run by its
    own start, else the repetition whose slot holds it, as a vehicle names
    it (see :func:`_match_vehicle`). An extra trip by its own vehicle id,
    else the one vehicle naming the trip id its producer minted for it.
    """
    named = trip.replaces
    if named is not None:
        source_trip_id, service_date, slot = named
        return _match_vehicle(
            trip.vehicle_id,
            source_trip_id,
            slot if trip.run is None else trip.run[2],
            service_date=service_date,
            vehicles=vehicles,
            slot=slot,
        )
    if trip.vehicle_id and (vehicle := vehicles.by_vehicle_id.get(trip.vehicle_id)):
        return vehicle
    return vehicles.by_trip_id.get(trip.trip_id) if trip.trip_id else None


def _in_window(call: RealtimeCall, end: datetime | None) -> bool:
    """Whether a realtime-only call falls in a query's window.

    The one rule every row follows: its scheduled time, else (with no
    schedule) its predicted time, at or before ``end``.
    """
    when = call.scheduled_departure or call.departure or call.arrival
    return when is None or _by_end(when, end)


def _realtime_rows(
    trips: Sequence[RealtimeTrip],
    wanted_stops: Collection[str],
    *,
    end: datetime | None,
    stops_by_id: Mapping[str, Stop],
    routes_by_id: Mapping[str, Route],
    vehicles: _Vehicles,
    alerts: _Alerts,
) -> list[StopArrival]:
    """Board rows for realtime-only trips, at the queried stops.

    There is no stop_times row of their own: the times are the update's
    (its ``scheduled_time`` and predictions; a copy's or a headway-based
    run's moved schedule, a detoured run's rebuilt one), and the stop_time
    descriptors are those calls' own, else unknown -- timepoint included, whose
    absent-means-exact default only applies to rows in stop_times.
    """
    rows: list[StopArrival] = []
    for trip in trips:
        vehicle = _realtime_vehicle(trip, vehicles)
        for call in trip.calls:
            if call.stop_id not in wanted_stops or not _in_window(call, end):
                continue
            rows.append(
                StopArrival(
                    stop_id=call.stop_id,
                    stop=stops_by_id.get(call.stop_id),
                    route_id=trip.route_id,
                    route=routes_by_id.get(trip.route_id) if trip.route_id else None,
                    trip_id=trip.trip_id,
                    service_id=trip.service_id,
                    headsign=trip.headsign,
                    scheduled_arrival=call.scheduled_arrival,
                    scheduled_departure=call.scheduled_departure,
                    predicted_arrival=call.arrival,
                    predicted_departure=call.departure,
                    delay_seconds=call.delay_seconds,
                    realtime=True,
                    canceled=False,
                    vehicle_id=trip.vehicle_id,
                    vehicle=vehicle,
                    wheelchair_accessible=trip.wheelchair_accessible,
                    bikes_allowed=trip.bikes_allowed,
                    direction_id=trip.direction_id,
                    pickup_type=call.pickup_type,
                    drop_off_type=call.drop_off_type,
                    timepoint_exact=call.timepoint_exact,
                    stop_headsign=call.stop_headsign,
                    trip_short_name=trip.trip_short_name,
                    block_id=trip.block_id,
                    service_date=_realtime_run(trip)[1],
                    alerts=alerts.for_run(
                        _realtime_run(trip),
                        route_id=trip.route_id,
                        direction_id=trip.direction_id,
                        stop_ids=(call.stop_id,),
                    ),
                )
            )
    return rows


def _realtime_journeys(
    trips: Sequence[RealtimeTrip],
    origin_stop_id: str,
    destination_stop_id: str,
    *,
    end: datetime | None,
    stops_by_id: Mapping[str, Stop],
    routes_by_id: Mapping[str, Route],
    vehicles: _Vehicles,
    alerts: _Alerts,
) -> list[UpcomingTrip]:
    """Journeys on realtime-only trips, origin then destination.

    A trip's calls are in journey order, so each call at the origin pairs
    with the next call at the destination after it. The times are the
    update's own (its ``scheduled_time`` and predictions; a copy's moved
    schedule). A copy never boards where its original allows no pickup nor
    alights where it allows no drop-off; elsewhere pickup and drop-off are
    unknown rather than refused.
    """
    journeys: list[UpcomingTrip] = []
    for trip in trips:
        vehicle = _realtime_vehicle(trip, vehicles)
        for index, board in enumerate(trip.calls):
            if (
                board.stop_id != origin_stop_id
                or board.pickup_type is PickupDropOffType.NONE
                or not _in_window(board, end)
            ):
                continue
            alight = next(
                (
                    call
                    for call in trip.calls[index + 1 :]
                    if call.stop_id == destination_stop_id
                    and call.drop_off_type is not PickupDropOffType.NONE
                ),
                None,
            )
            if alight is None:
                continue
            journeys.append(
                UpcomingTrip(
                    trip_id=trip.trip_id,
                    route_id=trip.route_id,
                    service_id=trip.service_id,
                    route=routes_by_id.get(trip.route_id) if trip.route_id else None,
                    headsign=trip.headsign,
                    origin_stop_id=origin_stop_id,
                    origin_stop=stops_by_id.get(origin_stop_id),
                    destination_stop_id=destination_stop_id,
                    destination_stop=stops_by_id.get(destination_stop_id),
                    scheduled_departure=board.scheduled_departure,
                    predicted_departure=board.departure,
                    origin_predicted_arrival=board.arrival,
                    scheduled_arrival=alight.scheduled_arrival,
                    predicted_arrival=alight.arrival,
                    delay_seconds=board.delay_seconds,
                    realtime=True,
                    canceled=False,
                    vehicle_id=trip.vehicle_id,
                    vehicle=vehicle,
                    wheelchair_accessible=trip.wheelchair_accessible,
                    bikes_allowed=trip.bikes_allowed,
                    direction_id=trip.direction_id,
                    origin_pickup_type=board.pickup_type,
                    origin_drop_off_type=board.drop_off_type,
                    origin_timepoint_exact=board.timepoint_exact,
                    origin_stop_headsign=board.stop_headsign,
                    destination_pickup_type=alight.pickup_type,
                    destination_drop_off_type=alight.drop_off_type,
                    destination_timepoint_exact=alight.timepoint_exact,
                    destination_stop_headsign=alight.stop_headsign,
                    is_first=False,
                    is_last=False,
                    trip_short_name=trip.trip_short_name,
                    block_id=trip.block_id,
                    service_date=_realtime_run(trip)[1],
                    alerts=alerts.for_run(
                        _realtime_run(trip),
                        route_id=trip.route_id,
                        direction_id=trip.direction_id,
                        stop_ids=(origin_stop_id, destination_stop_id),
                    ),
                )
            )
    return journeys


def _effective_trip_departure(trip: UpcomingTrip, fallback: datetime) -> datetime:
    """Return a journey's :attr:`UpcomingTrip.effective_departure`.

    ``fallback`` stands in where it is None, which no journey a query
    builds is (each has an origin time).
    """
    return trip.effective_departure or fallback


def _trip_pairs(query: TripQuery) -> list[tuple[str, str]]:
    """Every origin-destination pair a query asks for, each once, in order."""
    origins = (
        (query.origin_stop_id,)
        if query.origin_stop_id is not None
        else query.origin_stop_ids or ()
    )
    destinations = (
        (query.destination_stop_id,)
        if query.destination_stop_id is not None
        else query.destination_stop_ids or ()
    )
    return [
        (origin, destination)
        for origin in dict.fromkeys(origins)
        for destination in dict.fromkeys(destinations)
    ]


def _trip_matches_nothing(query: TripQuery) -> bool:
    """Whether a trip query's answer is empty whatever the feed holds.

    An empty stop set leaves no origin-destination pair (the filter rule:
    an empty sequence matches nothing), and ``limit=0`` asks for no row,
    so such a query needs no fetch or read at all -- as
    :func:`_matches_nothing` is for a board.
    """
    return query.limit == 0 or not _trip_pairs(query)


# A journey's boarding: its run (trip_id, service day), then its origin
# call (stop, scheduled departure; else the call's own predicted departure
# and arrival).
_Boarding = tuple[
    str, date | None, str, datetime | None, datetime | None, datetime | None
]


def _boarding(trip: UpcomingTrip) -> _Boarding:
    """Return the run and origin call a journey boards at.

    ``UpcomingTrip`` names no stop_sequence, so the call is its stop and
    scheduled departure, which every scheduled journey has. A realtime-only
    call without a ``scheduled_time`` has no schedule: its own predicted
    departure and arrival name it, the same in every pair built from one
    fetch (each pair reads the same call). A prediction applied to a
    scheduled call never enters the key.
    """
    if trip.scheduled_departure is not None:
        return (
            trip.trip_id,
            trip.service_date,
            trip.origin_stop_id,
            trip.scheduled_departure,
            None,
            None,
        )
    return (
        trip.trip_id,
        trip.service_date,
        trip.origin_stop_id,
        None,
        trip.predicted_departure,
        trip.origin_predicted_arrival,
    )


def _pair_cut(
    rows: list[UpcomingTrip],
    limit: int | None,
    start: datetime,
    *,
    keep_ties: bool = False,
) -> list[UpcomingTrip]:
    """Cut one pair's sorted journeys to ``limit``.

    ``keep_ties`` (a stop-set query's pair) also keeps every row tied with
    the ``limit``-th's effective departure: the pair orders a tie by trip,
    the merge (see :func:`_merged_pairs`) by arrival, so a plain cut could
    drop the row the merge puts first.
    """
    if limit is None or len(rows) <= limit:
        return rows
    if not keep_ties or limit == 0:
        return rows[:limit]
    last = _effective_trip_departure(rows[limit - 1], start)
    end = limit
    while end < len(rows) and _effective_trip_departure(rows[end], start) == last:
        end += 1
    return rows[:end]


def _merged_pairs(
    found: Sequence[Sequence[UpcomingTrip]], limit: int | None, start: datetime
) -> list[UpcomingTrip]:
    """Merge a stop-set query's per-pair journeys into its one result.

    Nearest effective departure first, then earliest arrival (an unknown
    arrival last), then the stops' ids; each boarding (see
    :func:`_boarding`) kept as many times as one pair has it, at its first
    journeys in that order -- one boarding reaching two destination stops
    is one row, its earliest arrival; cut to ``limit``. Two boardings of
    one run (a loop trip calling at the origins twice) are two journeys,
    as in a one-pair query -- calls at one stop at one time included,
    which ``UpcomingTrip`` can't tell apart but a pair holds both of. An
    undated row (a NEW trip realtime names no day for) is one run with
    its trip's other undated rows, never with a dated row of its
    trip_id, so neither hides the other. A row without a trip_id has no
    identity to merge on (as in ``_extra_trips``): each is kept.

    Each pair's rows were already cut to ``limit``, keeping every row tied
    with the ``limit``-th's effective departure (see :func:`_pair_cut`),
    which loses nothing: a pair has one row per origin call (a scheduled
    trip's first call at the destination after it, a realtime-only trip's
    next one), so a row past one pair's cut departs strictly after
    ``limit`` other rows of that pair alone -- each kept here, as the merge
    keeps every journey one pair has -- which come before it here too.
    """

    def order(trip: UpcomingTrip) -> tuple[datetime, bool, datetime, str, str]:
        arrival = trip.predicted_arrival or trip.scheduled_arrival
        return (
            _effective_trip_departure(trip, start),
            arrival is None,
            arrival or start,
            trip.origin_stop_id,
            trip.destination_stop_id,
        )

    # How many journeys each boarding is: the most any one pair has.
    wanted: Counter[_Boarding] = Counter()
    for rows in found:
        wanted |= Counter(_boarding(trip) for trip in rows if trip.trip_id)
    kept: list[UpcomingTrip] = []
    taken: Counter[_Boarding] = Counter()
    for trip in sorted((trip for rows in found for trip in rows), key=order):
        boarding = _boarding(trip)
        if not trip.trip_id or taken[boarding] < wanted[boarding]:
            taken[boarding] += 1
            kept.append(trip)
    return kept[:limit]


# Open-ended queries read the schedule over a growing horizon: the first
# span, then doubling. Two hours covers a daytime board in one pass.
_INITIAL_HORIZON = timedelta(hours=2)


def _realtime_now(feed_time: datetime | None, start: datetime) -> datetime:
    """Return the instant one feed describes: its own time, else the present.

    The run a date-less reference means is judged at its feed's header
    timestamp -- the moment "the content of this feed has been created" --
    not at the query's ``start``, and not at another feed's time: a board
    for tomorrow morning must not move today's cancellation onto
    tomorrow's run. A feed without a timestamp (the spec requires one)
    falls back to now, but never later than ``start``: realtime describes
    the present, and a query about the past is answered as of its start.
    """
    if feed_time is not None:
        return feed_time
    return min(start, datetime.now(UTC))


def _utc_window(
    start: datetime | None,
    end: datetime | None,
    grace: timedelta = timedelta(0),
) -> tuple[datetime, datetime | None]:
    """Return the query window in UTC (``start`` defaulting to now).

    Python adds and compares two aware datetimes sharing a tzinfo by wall
    clock, ignoring their offsets: a ``start`` given in the feed's own
    zone would shift by a DST jump against the service-day starts. In UTC
    it never does. A naive datetime names no instant at all. ``grace``
    must not be negative, and the window must open where service days can
    be dated: ``start - grace`` no earlier than 0001-01-03 00:00 UTC, and
    ``start`` itself before 9999-12-01 00:00 UTC (that instant excluded).
    No row of any kind -- scheduled, detoured or realtime-only -- falls
    after that instant (see ``_by_end``): an ``end`` past it reads to it,
    as an open-ended query does.
    """
    if grace < timedelta(0):
        raise ValueError(f"grace must not be negative, got {grace!r}")
    start = start or datetime.now(UTC)
    window: list[datetime | None] = []
    for name, value in (("start", start), ("end", end)):
        if value is None:
            window.append(None)
            continue
        if value.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware, got {value!r}")
        try:
            window.append(value.astimezone(UTC))
        except OverflowError as err:
            raise ValueError(f"{name} is outside the representable range") from err
    utc_start, utc_end = window
    assert utc_start is not None
    try:
        earliest = utc_start - grace
    except OverflowError:
        earliest = None
    if earliest is None or earliest < _EARLIEST_INSTANT or utc_start >= _LATEST_INSTANT:
        raise ValueError(
            f"start - grace must be at or after {_EARLIEST_INSTANT}, and start "
            f"before {_LATEST_INSTANT}; got start={start!r}, grace={grace!r}"
        )
    return utc_start, None if utc_end is None else min(utc_end, _LATEST_INSTANT)


def _by_end(when: datetime, end: datetime | None) -> bool:
    """Whether a row at ``when`` falls by a query's ``end``.

    The one end every row keeps, scheduled, detoured or realtime-only:
    ``end`` when given (``_utc_window`` caps it), else 9999-12-01 00:00
    UTC, past which no scan of the schedule reads.
    """
    return when <= (end or _LATEST_INSTANT)


def _require_flags(**flags: object) -> None:
    """Refuse a filter flag that is neither a bool nor None (``TypeError``).

    ``1`` is no ``True``, nor ``0`` ``False``: read by identity, either
    would silently filter out every call.
    """
    for name, value in flags.items():
        if value is not None and not isinstance(value, bool):
            raise TypeError(
                f"{name} must be a bool or None, not {type(value).__name__}"
            )


def _passes(kind: PickupDropOffType | None, wanted: bool | None) -> bool:
    """Whether a call's ``pickup_type``/``drop_off_type`` passes a filter.

    ``wanted`` True keeps a call allowing it -- any type but NONE, an
    unreadable one (None) being no evidence against -- False a call
    forbidding it (NONE), None every call.
    """
    return wanted is None or (kind is not PickupDropOffType.NONE) is wanted


def _datable(service: OnDemandService, row: OnDemandRow) -> DatableCall:
    """Return the fields :meth:`StaticIndex.on_demand_windows` dates a call by.

    Only calls with both window ends known are dated.
    """
    assert row.start_window_secs is not None
    assert row.end_window_secs is not None
    return DatableCall(
        trip_id=row.trip_id,
        stop_sequence=row.stop_sequence,
        service_id=row.service_id,
        start_window_secs=row.start_window_secs,
        end_window_secs=row.end_window_secs,
        pickup_booking_rule=service.pickup_booking_rule,
        drop_off_booking_rule=service.drop_off_booking_rule,
        repetitions=row.repetitions,
    )


def _repetition(
    service: OnDemandService, row: OnDemandRow, start_secs: int
) -> OnDemandService:
    """Return a frequency trip's call on its repetition starting at ``start_secs``.

    The call moved by the start less the template's departure (see
    :class:`OnDemandService`), with the exact_times of the first row making
    that start: looked up in the trip's row index, never scanned for.
    """
    repetitions = row.repetitions
    assert repetitions is not None
    shift = start_secs - repetitions.anchor
    frequency = repetitions.row_of(start_secs)
    assert frequency is not None
    return replace(
        service,
        trip_id=repetition_trip_id(row.trip_id, start_secs),
        start_pickup_drop_off_window=gtfs_time_offset(
            _shifted_secs(row.start_window_secs, shift)
        ),
        end_pickup_drop_off_window=gtfs_time_offset(
            _shifted_secs(row.end_window_secs, shift)
        ),
        exact_times=None
        if frequency.exact_times is None
        else frequency.exact_times == 1,
        frequencies=(),
        template_departure=None,
    )


def _require_bound(end: datetime | None, limits: Sequence[int | None]) -> None:
    """Reject an open-ended query with no limit: it would scan the whole feed."""
    if end is None and any(limit is None for limit in limits):
        raise ValueError("an open-ended query (end=None) needs a limit")


def _horizons(
    start: datetime, end: datetime | None, ceiling: datetime | None
) -> Iterator[tuple[datetime, bool]]:
    """Yield ``(horizon_end, is_final)`` for one dated query.

    Horizons grow from ``start + _INITIAL_HORIZON`` by doubling up to the
    last instant worth reading: ``end`` when given, but never past
    ``ceiling`` -- the latest instant any queried departure can occur
    (None: none can) -- and never before ``start``. Bounded and open-ended
    queries scan the same way, so a limited board stops reading as soon as
    it settles. Spans are compared before they are added, so a ceiling
    near the end of ``datetime`` never overflows.
    """
    bound = ceiling if ceiling is not None else start
    if end is not None:
        bound = min(end, bound)
    last = max(bound, start)
    remaining = last - start
    span = _INITIAL_HORIZON
    while span < remaining:
        yield start + span, False
        span *= 2
    yield last, True


def _filters(
    query: ArrivalsQuery,
) -> tuple[list[str], list[str] | None, list[str] | None]:
    """One query's stops and filters, as the index's ceiling query takes them."""
    return (
        sorted(set(query.stop_ids)),
        None if query.route_ids is None else sorted(set(query.route_ids)),
        None if query.headsigns is None else sorted(set(query.headsigns)),
    )


def _matches_nothing(query: ArrivalsQuery) -> bool:
    """Whether a query's board is empty whatever the feed holds.

    An empty ``stop_ids``, ``route_ids`` or ``headsigns`` matches no row
    (a filter's None is no filter; ``stop_ids`` is never None), and
    ``limit=0`` asks for none, so such a board needs no read at all.
    """
    return (
        query.limit == 0
        or query.stop_ids == ()
        or query.route_ids == ()
        or query.headsigns == ()
    )


def _past_ceiling(ceiling: datetime | None, horizon: datetime) -> bool:
    """Whether a board can no longer change: no departure is left to read.

    Every scheduled departure a query could show is at or before its
    ceiling, so once the horizon reaches it (or there is no ceiling:
    nothing can ever match) the board is complete.
    """
    return ceiling is None or horizon >= ceiling


def _later(first: datetime | None, second: datetime | None) -> datetime | None:
    """Return the later of two ceilings, None (never) only when both are."""
    if first is None or second is None:
        return first or second
    return max(first, second)


def _pushdown(
    queries: Sequence[ArrivalsQuery],
) -> tuple[list[str], list[str] | None, list[str] | None]:
    """Collect a batch's stops and the route/headsign filters SQL can apply.

    A query that matches nothing (see :func:`_matches_nothing`) reads
    nothing, so it neither widens nor narrows the read. Of the rest, a
    filter is pushed into the schedule read only when EVERY query has one
    (their union then covers every row any query could keep); one
    unfiltered query needs all rows. Each query still applies its own
    filters afterwards.
    """
    queries = [query for query in queries if not _matches_nothing(query)]
    stops = sorted({stop_id for query in queries for stop_id in query.stop_ids})
    route_lists = [query.route_ids for query in queries]
    headsign_lists = [query.headsigns for query in queries]
    routes = (
        sorted({route for ids in route_lists if ids is not None for route in ids})
        if queries and None not in route_lists
        else None
    )
    headsigns = (
        sorted({sign for ids in headsign_lists if ids is not None for sign in ids})
        if queries and None not in headsign_lists
        else None
    )
    return stops, routes, headsigns


def _reads(
    queries: Sequence[ArrivalsQuery],
) -> list[tuple[list[str], list[str] | None, list[str] | None]]:
    """Group a batch's boards into schedule reads, every row read wanted.

    Boards with the same route and headsign filters share one read over
    their stops, so each row it returns is on one of their boards. One
    read for the whole batch (see :func:`_pushdown`) would return rows no
    board keeps wherever the boards' filters differ -- a stop one board
    filters by headsign read whole for another board's sake -- and a board
    that never fills would read such rows out to its ceiling. A board that
    matches nothing reads nothing.
    """
    groups: dict[tuple[tuple[str, ...] | None, tuple[str, ...] | None], set[str]] = {}
    for query in queries:
        if not _matches_nothing(query):
            filters = (
                None
                if query.route_ids is None
                else tuple(sorted(set(query.route_ids))),
                None
                if query.headsigns is None
                else tuple(sorted(set(query.headsigns))),
            )
            groups.setdefault(filters, set()).update(query.stop_ids)
    return [
        (
            sorted(stops),
            None if routes is None else list(routes),
            None if headsigns is None else list(headsigns),
        )
        for (routes, headsigns), stops in groups.items()
    ]


# A scheduled row's identity: one stop_times row of one run, named by its
# trip, service day and stop_sequence (the build refuses a trip repeating a
# sequence). Rows read up front and rows read by the scan are the same row
# exactly when these match.
_RowKey = tuple[str, date, int]


def _departure_key(dep: ScheduledDeparture) -> _RowKey:
    return (dep.trip_id, dep.service_date, dep.stop_sequence)


def _journey_key(trip: ScheduledTrip) -> _RowKey:
    return (trip.trip_id, trip.service_date, trip.origin_stop_sequence)


def _board_settles(
    times: Sequence[datetime], limit: int | None, horizon: datetime
) -> bool:
    """Whether one board read over ``[start, horizon]`` is final.

    ``times`` are the board's effective departures, sorted and cut to
    ``limit`` (``None`` = unlimited) -- a stop-set trip query's pair keeps
    the rows tied with the ``limit``-th too (see :func:`_pair_cut`), so it
    may hold more. Every row realtime can move was read in full before the
    scan began (see :meth:`TransitFeedHandle.get_arrivals`),
    so a wider horizon only adds rows realtime leaves at their scheduled
    time, after ``horizon`` -- a detoured run rebuilt as the scan reaches
    it among them (see :class:`_Detours`). Such a row changes the board only if the
    board has room for it (an unlimited board always has, so only its
    ceiling ends it) or the board's last row is itself after ``horizon``.
    """
    if limit is None or len(times) < limit:
        return False
    return not times or times[-1] <= horizon


@dataclass
class _PredictionMemo:
    """One call's resolved predictions, kept across its horizon passes.

    ``resolved`` is keyed by (trip instance, TripUpdate key): resolution
    depends on nothing else. ``calls`` holds each instance's scheduled
    calls it was resolved against (an absent entry: never looked up; an
    empty one: the run does not exist).
    """

    calls: dict[_TripInstance, list[TripCall]] = field(default_factory=dict)
    resolved: dict[tuple[_TripInstance, TripUpdateKey], TripPredictions] = field(
        default_factory=dict
    )


def _scheduled_row(
    dep: ScheduledDeparture,
    stops_by_id: Mapping[str, Stop],
    routes_by_id: Mapping[str, Route],
) -> StopArrival:
    """Build a schedule-only :class:`StopArrival`: no prediction, no vehicle."""
    return StopArrival(
        stop_id=dep.stop_id,
        stop=stops_by_id.get(dep.stop_id),
        route_id=dep.route_id,
        route=routes_by_id.get(dep.route_id),
        trip_id=dep.trip_id,
        service_id=dep.service_id,
        headsign=dep.headsign,
        scheduled_arrival=dep.arrival,
        scheduled_departure=dep.departure,
        predicted_arrival=None,
        predicted_departure=None,
        delay_seconds=None,
        realtime=False,
        canceled=False,
        vehicle_id=None,
        vehicle=None,
        wheelchair_accessible=dep.wheelchair_accessible,
        bikes_allowed=dep.bikes_allowed,
        direction_id=dep.direction_id,
        pickup_type=dep.pickup_type,
        drop_off_type=dep.drop_off_type,
        timepoint_exact=dep.timepoint_exact,
        stop_headsign=dep.stop_headsign,
        trip_short_name=dep.trip_short_name,
        block_id=dep.block_id,
        service_date=dep.service_date,
    )


def _select_arrivals(
    arrivals: Sequence[StopArrival], query: ArrivalsQuery
) -> list[StopArrival]:
    """Apply one query's stop, route, and headsign filters, then its limit."""
    stop_ids = set(query.stop_ids)
    route_ids = None if query.route_ids is None else set(query.route_ids)
    headsigns = None if query.headsigns is None else set(query.headsigns)
    selected = [
        arrival
        for arrival in arrivals
        if arrival.stop_id in stop_ids
        and (route_ids is None or arrival.route_id in route_ids)
        and (
            headsigns is None
            # The headsign at this stop: the stop_time's override, if any.
            or (arrival.stop_headsign or arrival.headsign) in headsigns
        )
    ]
    return selected[: query.limit]


def _cycle_reads(
    rt_stops: Mapping[str, Stop],
) -> tuple[dict[str, WheelchairAccess | None], dict[str, str | None]]:
    """Return what each realtime stop on a ``parent_station`` cycle reads.

    For :func:`_inherited_rt_stops`: per cycle stop, the first boarding
    other than UNKNOWN from it round the cycle (UNKNOWN for none), and the
    timezone of its cycle predecessor, where its chain ends -- the same a
    chain entering the cycle there reads. Each stop has at most one
    realtime parent, so every walk ends at a stop seen before, or off the
    realtime stops; linear in the stops, cycles of any length included.
    """
    unknown = WheelchairAccess.UNKNOWN
    first: dict[str, WheelchairAccess | None] = {}
    end_zone: dict[str, str | None] = {}
    state: dict[str, bool] = {}  # False: on the walk under way; True: done
    for root in rt_stops:
        walk: list[str] = []
        node = root
        while node in rt_stops and node not in state:
            state[node] = False
            walk.append(node)
            node = rt_stops[node].parent_station or ""
        if node in rt_stops and state[node] is False:
            cycle = walk[walk.index(node) :]
            size = len(cycle)
            boards = [
                rt_stops[cycle[i % size]].wheelchair_boarding for i in range(2 * size)
            ]
            # next_known[i]: the first position from i on whose boarding
            # isn't UNKNOWN, over the cycle laid out twice.
            next_known = [2 * size] * (2 * size + 1)
            for i in range(2 * size - 1, -1, -1):
                next_known[i] = i if boards[i] is not unknown else next_known[i + 1]
            for i, stop_id in enumerate(cycle):
                # Its chain: cycle[i], ..., cycle[i - 1], which has no parent.
                found = next_known[i]
                first[stop_id] = boards[found] if found < i + size else unknown
                end_zone[stop_id] = rt_stops[cycle[i - 1]].timezone
        for stop_id in walk:
            state[stop_id] = True
    return first, end_zone


def _inherited_rt_stops(
    rt_stops: Mapping[str, Stop], static_stops: Mapping[str, Stop], agency_zone: str
) -> dict[str, Stop]:
    """Apply GTFS's parent-station inheritance to realtime-defined stops.

    The same rules :meth:`StaticIndex.stops` applies: a stop under a parent
    station takes the parent's timezone, and its wheelchair_boarding when
    its own is 0 (UNKNOWN); one without a known parent uses its own
    stop_timezone, or the agency's. The parent is whichever stop the board
    would show under that id -- a realtime one first, resolved the same
    way, else the static one (already resolved). A ``parent_station`` cycle
    among realtime stops ends the chain, as it does for static stops: each
    stop's chain stops before it would revisit one of its stops.

    So a stop reads, up its chain, the first wheelchair_boarding that isn't
    UNKNOWN (only POSSIBLE or NOT_POSSIBLE is inherited) and the timezone
    the chain ends with. Each is worked out once per stop, without
    recursion, so the time is linear in the stops however long a chain or
    a cycle is: a stop on no cycle shares its answer with the stops below
    it; a stop on a cycle ends its own chain at its cycle predecessor.
    """
    unknown = WheelchairAccess.UNKNOWN
    inherited = (WheelchairAccess.POSSIBLE, WheelchairAccess.NOT_POSSIBLE)
    # Per stop: the first boarding other than UNKNOWN on its chain, it
    # included (UNKNOWN for none) -- the one it inherits when its own is
    # UNKNOWN -- and the timezone its chain ends with.
    first, end_zone = _cycle_reads(rt_stops)
    # Every stop on no cycle, from the top of its chain down.
    for root in rt_stops:
        chain: list[str] = []
        node = root
        while node in rt_stops and node not in first:
            chain.append(node)
            node = rt_stops[node].parent_station or ""
        if node in rt_stops:
            above, zone = first[node], end_zone[node]
        elif (parent := static_stops.get(node)) is not None:
            above, zone = parent.wheelchair_boarding, parent.timezone
        else:
            # No known parent: the top uses its own timezone.
            above, zone = unknown, rt_stops[chain[-1]].timezone if chain else None
        for stop_id in reversed(chain):
            own = rt_stops[stop_id].wheelchair_boarding
            first[stop_id] = above = own if own is not unknown else above
            end_zone[stop_id] = zone

    resolved: dict[str, Stop] = {}
    for stop_id, stop in rt_stops.items():
        boarding = stop.wheelchair_boarding
        if boarding is unknown and first[stop_id] in inherited:
            boarding = first[stop_id]
        resolved[stop_id] = replace(
            stop,
            wheelchair_boarding=boarding,
            timezone=end_zone[stop_id] or agency_zone,
        )
    return resolved


@dataclass(frozen=True)
class _FlexRecords:
    """One dataset's GTFS-Flex records, published together on refresh."""

    locations: tuple[FlexLocation, ...]
    location_groups: tuple[LocationGroup, ...]
    booking_rules: tuple[BookingRule, ...]

    @classmethod
    def of(cls, index: StaticIndex) -> _FlexRecords:
        return cls(
            tuple(index.flex_locations()),
            tuple(index.location_groups()),
            tuple(index.booking_rules()),
        )


@dataclass(frozen=True)
class _Snapshot:
    """What a handle holds of its dataset, read from the index at once."""

    stops: tuple[Stop, ...]
    routes: tuple[Route, ...]
    agencies: tuple[Agency, ...]
    # None when the dataset ships no feed_info.txt (an optional file).
    feed_info: FeedInfo | None
    flex: _FlexRecords
    stops_by_id: Mapping[str, Stop]
    routes_by_id: Mapping[str, Route]
    # Every stop with coordinates, in stops' order, and their grid (the
    # build refuses a coordinate that isn't finite). The grid is derived
    # from ``located``, so two snapshots compare by their records alone.
    located: tuple[tuple[Stop, float, float], ...]
    grid: PointGrid = field(compare=False)
    # Every station whole (group_stations over every stop, in its order),
    # and each boarding stop's station id; both derived from ``stops``.
    stations_by_id: Mapping[str, StationGroup] = field(compare=False)
    station_of: Mapping[str, str] = field(compare=False)

    @classmethod
    def of(cls, index: StaticIndex) -> _Snapshot:
        """Read the snapshot (synchronous: call via ``asyncio.to_thread``)."""
        stops = tuple(index.stops())
        routes = tuple(index.routes())
        located = tuple(
            (stop, stop.latitude, stop.longitude)
            for stop in stops
            if stop.latitude is not None and stop.longitude is not None
        )
        stops_by_id = MappingProxyType({stop.id: stop for stop in stops})
        stations = group_stations(stops, stops_by_id)
        return cls(
            stops,
            routes,
            tuple(index.agencies()),
            index.feed_info(),
            _FlexRecords.of(index),
            stops_by_id,
            MappingProxyType({route.id: route for route in routes}),
            located,
            PointGrid((lat, lon) for _stop, lat, lon in located),
            MappingProxyType({station.id: station for station in stations}),
            MappingProxyType(
                {
                    stop_id: station.id
                    for station in stations
                    for stop_id in station.stop_ids
                }
            ),
        )


def _located_station(snapshot: _Snapshot, station_id: str) -> StationGroup:
    """Return a station with its boarding stops that have coordinates.

    What :meth:`TransitFeedHandle.stations_near` holds of it for a circle
    holding every stop: the whole station (``snapshot.stations_by_id``) but
    the stops without coordinates, in the same order, under the same name.
    """
    whole = snapshot.stations_by_id[station_id]
    stops = snapshot.stops_by_id
    return StationGroup(
        whole.id,
        whole.name,
        tuple(
            stop_id
            for stop_id in whole.stop_ids
            if stops[stop_id].latitude is not None
            and stops[stop_id].longitude is not None
        ),
    )


@dataclass(frozen=True)
class _Loaded:
    """An index with its snapshot, as acquisition hands them to a handle."""

    index: StaticIndex
    snapshot: _Snapshot


# One thing a board shows, as ServiceAlert.applies_to describes it:
# (agency_id, route_id, route_type, direction_id, stop_id), any of them None
# when unknown or not shown.
_BoardEntry = tuple[str | None, str | None, int | None, int | None, str | None]


@dataclass(frozen=True)
class _BoardScope:
    """What a board shows: each entry one call (or place) it shows."""

    entries: frozenset[_BoardEntry]

    def covers(self, alert: ServiceAlert) -> bool:
        """Whether one of the alert's selectors matches one entry in full."""
        return any(
            alert.applies_to(
                agency_id=agency_id,
                route_id=route_id,
                route_type=route_type,
                direction_id=direction_id,
                stop_id=place,
            )
            for agency_id, route_id, route_type, direction_id, place in self.entries
        )


def _board_scope(
    snapshot: _Snapshot,
    stops_by_id: Mapping[str, Stop],
    sole: str | None,
    *,
    stop_ids: tuple[str, ...] | None,
    route_ids: tuple[str, ...] | None,
    calls: set[tuple[str | None, str | None, int | None]],
) -> _BoardScope:
    """One board's scope from the calls it shows (see ``_board_scopes``)."""
    entries: set[_BoardEntry] = set()
    for stop_id, route_id, direction_id in calls:
        agency_id, route_type = _route_facts(snapshot.routes_by_id, sole, route_id)
        at = [None] if stop_id is None else _places(stops_by_id, [stop_id])
        entries.update(
            (agency_id, route_id, route_type, direction_id, place) for place in at
        )
    places: list[str | None] = [None]
    if stop_ids is not None:
        places = list(_places(stops_by_id, stop_ids))
    if route_ids is None:
        entries.update((sole, None, None, None, place) for place in places)
        return _BoardScope(frozenset(entries))
    if stop_ids is not None:
        entries.update((None, None, None, None, place) for place in places)
    called = {route_id for _, route_id, _ in calls}
    for route_id in route_ids:
        if route_id not in called:
            agency_id, route_type = _route_facts(snapshot.routes_by_id, sole, route_id)
            entries.add((agency_id, route_id, route_type, None, None))
    return _BoardScope(frozenset(entries))


def _serialized[T](lock: threading.Lock, call: Callable[[], T]) -> T:
    """Run ``call`` holding ``lock`` (on the calling worker thread).

    A threading lock, taken by the thread doing the read, is released only
    when that read finishes -- even if its caller was cancelled long
    before -- so no later read can reach the connection while it runs.
    """
    with lock:
        return call()


class _IndexGuard:
    """Readers-writer gate around the live :class:`StaticIndex`.

    Queries enter as readers and may overlap freely (their SQLite work
    still takes turns on the one connection; see
    :meth:`TransitFeedHandle._index_read`). The index swap in
    :meth:`TransitFeedHandle.refresh_static` enters as the writer: it
    parks new readers, waits for in-flight ones to drain, swaps and closes
    the old index, then releases. Only the swap itself blocks; the
    download and build that precede it run outside the guard. Readers cover
    index reads only, never the realtime HTTP fetch, so a swap waits on
    SQLite work, not on a producer's network latency. Writers never
    overlap because the only one runs under the refresh lock.

    Built on events rather than a condition so that no teardown path
    awaits: a cancelled reader or writer always restores the gate.
    """

    def __init__(self) -> None:
        self._readers = 0
        self._workers: set[asyncio.Future[Any]] = set()
        self._open = asyncio.Event()
        self._open.set()
        self._drained = asyncio.Event()
        self._drained.set()

    def _release_if_idle(self) -> None:
        if not self._readers and not self._workers:
            self._drained.set()

    @asynccontextmanager
    async def reader(self) -> AsyncIterator[None]:
        while not self._open.is_set():
            await self._open.wait()
        self._readers += 1
        self._drained.clear()
        try:
            yield
        finally:
            self._readers -= 1
            self._release_if_idle()

    def track(self, worker: asyncio.Future[Any]) -> None:
        """Hold the gate until an offloaded index read's thread finishes.

        Cancelling an ``asyncio.to_thread`` await abandons the future but
        cannot stop the worker, so the reader count alone would let a swap
        close the connection out from under a thread still reading it.
        """
        self._workers.add(worker)
        self._drained.clear()
        worker.add_done_callback(self._untrack)

    def _untrack(self, worker: asyncio.Future[Any]) -> None:
        self._workers.discard(worker)
        # An abandoned read's exception has no awaiter left to receive it.
        if not worker.cancelled():
            worker.exception()
        self._release_if_idle()

    @asynccontextmanager
    async def writer(self) -> AsyncIterator[None]:
        self._open.clear()
        try:
            await self._drained.wait()
            yield
        finally:
            self._open.set()


class TransitFeedHandle:
    """Snapshot access to one transit feed (GTFS + its GTFS-RT siblings).

    Create via :meth:`MobilityFeedsClient.get_transit_feed`, which accepts
    a GTFS or GTFS-RT feed ID and resolves the sibling relationship through
    the catalog API (``create``); via
    :meth:`MobilityFeedsClient.get_transit_feed_from_urls` for
    user-supplied URLs with no catalog involved (``create_from_urls``), or
    via :meth:`PublicCatalog.get_transit_feed` from the public catalog
    export, without an account (``create_from_public_catalog``).
    Construction downloads/opens the static index.
    """

    def __init__(
        self,
        client: MobilityFeedsClient,
        static_feed: GtfsFeed | None,
        rt_feeds: list[GtfsRtFeed],
        index: StaticIndex,
        api_key: str | None,
        *,
        direct: _DirectUrls | None = None,
        caller_urls: bool = False,
        rt_min_interval: timedelta = timedelta(0),
        skip_failed_realtime: bool = False,
        snapshot: _Snapshot | None = None,
    ) -> None:
        """Construct via ``MobilityFeedsClient.get_transit_feed()`` instead.

        ``caller_urls`` says the realtime feeds' and the static dataset's
        URLs are the caller's own (:meth:`create_from_urls`), so credentials
        in them are the caller's to fix (see :meth:`_raises`, and a
        refresh's static download); otherwise they are catalog or export
        data, whatever they hold.
        """
        self._client = client
        self._static_feed = static_feed
        self._direct = direct
        if direct is not None:
            self._feed_key = direct.cache_key or _direct_cache_key(direct.static_url)
            self._headers: Mapping[str, str] | None = direct.headers
        else:
            # Catalog-resolved feeds always carry IDs (the API keys on them).
            assert static_feed is not None and static_feed.id is not None
            self._feed_key = static_feed.id
            self._headers = None
        self._rt_feeds = tuple(rt_feeds)
        self._caller_urls = caller_urls
        self._skip_failed_realtime = skip_failed_realtime
        # Each realtime layer the handle can fetch a source for, mapped to its last
        # fetch's error (None: no error yet, or the last fetch succeeded).
        self._realtime_errors: dict[EntityType, MobilityFeedsError | None] = {
            entity_type: None
            for feed in self._rt_feeds
            if fetched(feed)
            for entity_type in feed.entity_types or ()
        }
        # Fixed for the handle's life, like its siblings: where a key would go.
        self._api_key_layers = frozenset(
            entity_type
            for feed in self._rt_feeds
            if takes_api_key(feed)
            for entity_type in feed.entity_types or ()
        )
        # Each fetched sibling's last fetch error, by its id (None: no
        # error yet, or its last fetch succeeded): realtime_errors per source.
        # Its keys never change, like _realtime_errors'.
        self._source_errors: dict[str, MobilityFeedsError | None] = {
            feed.id: None
            for feed in self._rt_feeds
            if fetched(feed) and feed.id is not None
        }
        self._index = index
        self._api_key = api_key
        self._guard = _IndexGuard()
        # One SQLite connection serves every read: worker threads take turns
        # on it (see _index_read), and close() takes its turn too.
        self._read_lock = threading.Lock()
        self._closed = False
        # Set by close(): a refresh running meanwhile stops -- its build at
        # its next checkpoint, its transfer's waiting read aborted -- and its
        # result is never published.
        self._closing = _Closing()
        # close() marks the handle closed and reads the index it releases,
        # and a refresh checks that mark and publishes its index, each as
        # one step under this lock -- close() may run on any thread -- so a
        # refresh publishes only on a handle close() has not yet read.
        self._publish_lock = threading.Lock()
        self._refresh_lock = asyncio.Lock()
        # Per-url parsed messages, reused only as the producer allows: within
        # its declared freshness (RFC 9111), after a 304, or -- opted into
        # by the caller, and only when the producer declared nothing --
        # within rt_min_interval. Shared between concurrent calls; see
        # FreshnessCache.
        self._rt_cache: FreshnessCache[gtfs_realtime_pb2.FeedMessage] = FreshnessCache(
            min_interval=rt_min_interval.total_seconds()
        )
        if snapshot is None:
            snapshot = _Snapshot.of(index)
        self._snapshot = snapshot
        self._stops = snapshot.stops
        self._routes = snapshot.routes
        self._agencies = snapshot.agencies
        self._feed_info = snapshot.feed_info
        self._flex = snapshot.flex

    def _require_open(self) -> None:
        """Raise :class:`FeedClosedError` once :meth:`close` was called.

        Every query checks on entry, before any request or read, so one
        called on a closed handle raises whatever it would fetch or read;
        each index read checks again (see :meth:`_index_read`).
        """
        if self._closed:
            raise FeedClosedError(_CLOSED_DATABASE)

    async def _index_read[T](
        self, fn: Callable[..., T], *args: object, **kwargs: object
    ) -> T:
        """Run one index read on a worker thread, tracked by the guard.

        Reads take turns: the index's one SQLite connection is shared by
        every worker thread, and two queries interleaved on it return each
        other's rows -- or empty ones -- so concurrent calls (an arrivals
        and a vehicles coordinator polling together) would read garbage.
        Shielded so a cancelled caller returns at once while the guard keeps
        waiting for the thread; see :meth:`_IndexGuard.track`. After
        :meth:`close`, a read raises :class:`FeedClosedError` at once,
        whether or not the close has yet taken its turn -- and so does one
        that passed this check but found the connection closed, the close
        having taken its turn first (the connection's own
        ``sqlite3.ProgrammingError``, converted).
        """
        self._require_open()
        worker = asyncio.ensure_future(
            asyncio.to_thread(
                _serialized, self._read_lock, partial(fn, *args, **kwargs)
            )
        )
        self._guard.track(worker)
        try:
            return await asyncio.shield(worker)
        except sqlite3.ProgrammingError as err:
            if not self._closed or str(err) != _CLOSED_DATABASE:
                raise
        # The closed connection's error, raised outside the except so it
        # doesn't ride along.
        raise FeedClosedError(_CLOSED_DATABASE)

    @property
    def static_feed_id(self) -> str:
        """The static feed's cache key: its catalog ID, or one made from a URL.

        Catalog-API and public-catalog handles return the catalog ID. A
        direct-URL handle has no catalog identity, so it returns the
        ``url-<sha256(static_url)[:16]>`` key that names its cache
        directory. Either is always safe to pass to
        :meth:`MobilityFeedsClient.purge_cache`.
        """
        return self._feed_key

    @property
    def static_dataset(self) -> LatestDataset | None:
        """Catalog metadata for the indexed dataset, or None without it.

        Includes downloaded_at, service date range, and hashes — for
        consumer diagnostics entities. None for handles not made from the
        catalog API: direct-URL and public-catalog handles have no dataset
        record, so consumers must treat None as "no metadata available",
        not as "no data".
        """
        return None if self._static_feed is None else self._static_feed.latest_dataset

    @property
    def rt_feeds(self) -> tuple[GtfsRtFeed, ...]:
        """The live GTFS-RT siblings of this handle's feed.

        Those with a ``producer_url`` and entity types are fetched (see
        :attr:`realtime_layers`). Catalog API records, records converted
        from the public export (whose ``seasonal`` is always False: the
        export does not carry it), or feeds synthesized from caller URLs.

        Only live siblings: every factory leaves out one the catalog marks
        deprecated, inactive, in development or future, or redirects to a
        replacement.
        """
        return self._rt_feeds

    @property
    def realtime_errors(self) -> Mapping[EntityType, MobilityFeedsError | None]:
        """Each realtime layer's last fetch error, or None after a success.

        Keyed by every entity type the handle has a fetchable realtime
        source for. A layer with several sources holds the error of the last
        one that failed in its most recent fetch, so a partly working layer
        still shows an error. Each value reflects the most recently
        completed query that touched that layer -- except that a
        :meth:`refresh_realtime` a :meth:`close` interrupted rebuilds the
        layer it stopped in from :attr:`realtime_source_errors` as they
        stand (see :meth:`refresh_realtime`); a layer changes only on calls
        that use it. Updated whether or not
        ``skip_failed_realtime`` is set; a read-only copy. Compare polls
        with ``is None``, not by equality: every failure is a new exception
        object. Each layer holds a copy of its own, without the traceback,
        even when one request failed several layers; after a failure that
        raised, a copy of the raised exception (same type, message and
        fields), not the object the caller caught.
        """
        return MappingProxyType(dict(self._realtime_errors))

    @property
    def realtime_layers(self) -> frozenset[EntityType]:
        """The realtime layers this handle has a source to fetch for.

        The keys of :attr:`realtime_errors`: each entity type a live sibling
        with a ``producer_url`` declares (for :meth:`create_from_urls`, the
        layers URLs were given for). A layer outside this set is always
        schedule only. Fixed for the handle's life.
        """
        return frozenset(self._realtime_errors)

    @property
    def api_key_layers(self) -> frozenset[EntityType]:
        """The realtime layers with a source whose requests carry the ``api_key``.

        Each layer of a sibling that :func:`takes_api_key`: one the handle
        fetches whose ``source_info`` places a key (authentication type 1 or
        2 with an ``api_key_parameter_name`` a key can go under) in a
        request the handle doesn't refuse before sending it. A layer
        with several sources is here when any of them takes the key; a
        subset of :attr:`realtime_layers`. Whether a key was given doesn't
        matter: this says where one would go, so a caller can ask for it.
        Empty for :meth:`create_from_urls` handles, which send ``headers``
        instead. Fixed for the handle's life.
        """
        return self._api_key_layers

    @property
    def realtime_source_errors(self) -> Mapping[str, MobilityFeedsError | None]:
        """Each fetched realtime source's last fetch error, or None after a success.

        Keyed by the id of every sibling the handle fetches (in
        :attr:`rt_feeds`; for :meth:`create_from_urls`, the id is the URL),
        so a failing layer in :attr:`realtime_errors` can be traced to its
        sources and their URLs. Kept as :attr:`realtime_errors` is: updated
        by every query that fetches the source, whether or not
        ``skip_failed_realtime`` is set, each error a copy without its
        traceback; a read-only copy.
        """
        return MappingProxyType(dict(self._source_errors))

    @property
    def stops(self) -> tuple[Stop, ...]:
        """Every stop in the indexed dataset, by name then id; swaps on refresh."""
        return self._stops

    @property
    def routes(self) -> tuple[Route, ...]:
        """Every route in the indexed dataset; replaced atomically on refresh."""
        return self._routes

    @property
    def stops_by_id(self) -> Mapping[str, Stop]:
        """Every stop by id, in :attr:`stops`' order (read-only; swaps on refresh)."""
        return self._snapshot.stops_by_id

    @property
    def routes_by_id(self) -> Mapping[str, Route]:
        """Every route by id, in :attr:`routes`' order (read-only; swaps on refresh)."""
        return self._snapshot.routes_by_id

    @property
    def stations_by_id(self) -> Mapping[str, StationGroup]:
        """Every logical station by id, each with all its boarding stops.

        :func:`group_stations` over every stop of the dataset, in its order
        (by name, then id); read-only, built off the event loop with the
        dataset and swapped with it on refresh. Its keys are the ids
        :meth:`stations_in` and :meth:`stations_near` return, which keep
        only a station's boarding stops inside the zone, and
        :meth:`stations_nearest`, which keeps those with coordinates: the
        whole station is ``stations_by_id[station.id]``.
        """
        return self._snapshot.stations_by_id

    @property
    def agencies(self) -> tuple[Agency, ...]:
        """Every agency in the indexed dataset; replaced atomically on refresh."""
        return self._agencies

    @property
    def feed_info(self) -> FeedInfo | None:
        """The dataset's feed_info.txt record, or None when it ships none."""
        return self._feed_info

    @property
    def flex_locations(self) -> tuple[FlexLocation, ...]:
        """Every GTFS-Flex zone (locations.geojson); replaced on refresh."""
        return self._flex.locations

    @property
    def location_groups(self) -> tuple[LocationGroup, ...]:
        """Every GTFS-Flex stop group (location_groups.txt); replaced on refresh."""
        return self._flex.location_groups

    @property
    def booking_rules(self) -> tuple[BookingRule, ...]:
        """Every GTFS-Flex booking rule (booking_rules.txt); replaced on refresh."""
        return self._flex.booking_rules

    @classmethod
    async def create(
        cls,
        client: MobilityFeedsClient,
        feed_id: str,
        api_key: str | None,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        *,
        rt_min_interval: timedelta = timedelta(0),
        skip_failed_realtime: bool = False,
    ) -> TransitFeedHandle:
        """Resolve siblings via the catalog and ensure the static index."""
        _require_interval(rt_min_interval)
        catalog = client.catalog
        feed = await catalog.get_feed(feed_id)
        if feed.data_type is DataType.GTFS:
            static_feed = await catalog.get_gtfs_feed(feed_id)
            rt_feeds = await catalog.get_gtfs_feed_gtfs_rt_feeds(feed_id)
        elif feed.data_type is DataType.GTFS_RT:
            rt_self = await catalog.get_gtfs_rt_feed(feed_id)
            references = rt_self.feed_references or ()
            if not references:
                raise StaticDataUnavailableError(
                    f"GTFS-RT feed {feed_id} has no feed_references to a static feed"
                )
            static_feed = await catalog.get_gtfs_feed(references[0])
            rt_feeds = await catalog.get_gtfs_feed_gtfs_rt_feeds(references[0])
            if rt_self.id not in {rt.id for rt in rt_feeds}:
                rt_feeds.append(rt_self)
        else:
            raise WrongFeedTypeError(
                f"Feed {feed_id} is {feed.data_type}; use get_gbfs_feed()"
            )
        # Only siblings the catalog still maintains (see _realtime_sources):
        # a realtime id that is itself retired still names its schedule.
        rt_feeds = [rt for rt in rt_feeds if is_live(rt)]
        loaded = await cls._ensure_index(client, static_feed, on_progress)
        return cls(
            client,
            static_feed,
            rt_feeds,
            loaded.index,
            api_key,
            rt_min_interval=rt_min_interval,
            skip_failed_realtime=skip_failed_realtime,
            snapshot=loaded.snapshot,
        )

    @classmethod
    async def create_from_urls(
        cls,
        client: MobilityFeedsClient,
        static_url: str,
        *,
        trip_updates_urls: Sequence[str] | None = None,
        vehicle_positions_urls: Sequence[str] | None = None,
        service_alerts_urls: Sequence[str] | None = None,
        headers: Mapping[str, str] | None = None,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        rt_min_interval: timedelta = timedelta(0),
        skip_failed_realtime: bool = False,
    ) -> TransitFeedHandle:
        """Build a handle from user-supplied URLs, bypassing the catalog.

        RT URLs are declared per layer so each operation fetches only the
        sources that can serve it (and so consumers can see real
        trip-updates capability instead of an assumption). A URL listed
        under several layers — a combined feed — is deduplicated into ONE
        synthesized :class:`GtfsRtFeed` carrying the union of its declared
        entity types, so it is fetched once per operation, never twice.
        Each synthesized feed's id IS the url, with
        ``SourceInfo(producer_url=url, authentication_type=0)`` — the
        shared RT fetch/merge machinery runs unchanged. ``headers`` apply
        to the static download and every RT fetch made through this
        handle.
        """
        _require_interval(rt_min_interval)
        _require_http_url(static_url, "static GTFS dataset URL")
        url_types: dict[str, list[EntityType]] = {}
        for urls, entity_type in (
            (trip_updates_urls, EntityType.TRIP_UPDATES),
            (vehicle_positions_urls, EntityType.VEHICLE_POSITIONS),
            (service_alerts_urls, EntityType.SERVICE_ALERTS),
        ):
            for rt_url in urls or []:
                _require_http_url(rt_url, "GTFS-RT producer URL")
                types = url_types.setdefault(rt_url, [])
                if entity_type not in types:
                    types.append(entity_type)
        rt_feeds = [
            GtfsRtFeed(
                id=rt_url,
                data_type=DataType.GTFS_RT,
                entity_types=tuple(types),
                source_info=SourceInfo(producer_url=rt_url, authentication_type=0),
            )
            for rt_url, types in url_types.items()
        ]
        direct = _DirectUrls(static_url=static_url, headers=headers)
        source = _StaticSource(
            url=static_url,
            cache_key=_direct_cache_key(static_url),
            dataset_id=await cls._probe_direct_dataset_id(client, direct),
            timezone_name=None,  # always sourced from agency.txt at build
            headers=headers,
            direct=True,
            caller_url=True,
        )
        loaded = await cls._ensure_index_from_source(client, source, on_progress)
        return cls(
            client,
            None,
            rt_feeds,
            loaded.index,
            None,
            direct=direct,
            caller_urls=True,
            rt_min_interval=rt_min_interval,
            skip_failed_realtime=skip_failed_realtime,
            snapshot=loaded.snapshot,
        )

    @classmethod
    async def create_from_public_catalog(
        cls,
        client: MobilityFeedsClient,
        static_feed: PublicGtfsFeed,
        latest_url: str,
        *,
        rt_feeds: Sequence[PublicGtfsRtFeed],
        api_key: str | None,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        rt_min_interval: timedelta = timedelta(0),
        skip_failed_realtime: bool = False,
    ) -> TransitFeedHandle:
        """Build a handle from public catalog rows, without an account.

        The schedule comes from ``latest_url``, the export's hosted copy of
        the feed's latest dataset. The export records no dataset ids, so the
        dataset is identified as for a direct URL (a HEAD's strong ETag,
        else the download's own ETag or sha256), under the catalog feed id
        as cache key. The live ones of ``rt_feeds`` (see :attr:`rt_feeds`)
        are kept and fetched with ``api_key`` placed as each one's
        ``authentication_type`` says, as for a catalog handle.
        """
        _require_interval(rt_min_interval)
        _require_http_url(latest_url, "hosted GTFS dataset URL")
        direct = _DirectUrls(
            static_url=latest_url, headers=None, cache_key=static_feed.id
        )
        source = _StaticSource(
            url=latest_url,
            cache_key=static_feed.id,
            dataset_id=await cls._probe_direct_dataset_id(client, direct),
            timezone_name=None,  # always sourced from agency.txt at build
            headers=None,
            direct=True,
        )
        loaded = await cls._ensure_index_from_source(client, source, on_progress)
        return cls(
            client,
            None,
            # Only live siblings, as every factory keeps (see _realtime_sources).
            [_public_rt_feed(feed) for feed in rt_feeds if is_live(feed)],
            loaded.index,
            api_key,
            direct=direct,
            rt_min_interval=rt_min_interval,
            skip_failed_realtime=skip_failed_realtime,
            snapshot=loaded.snapshot,
        )

    @staticmethod
    async def _probe_direct_dataset_id(
        client: MobilityFeedsClient, direct: _DirectUrls
    ) -> str | None:
        """HEAD the static URL for a strong ETag naming its dataset.

        Catalog datasets carry a stable dataset id for cache comparisons; a
        bare URL doesn't, so a strong ETag stands in, cheaply checked
        without downloading. Only a strong one identifies exact bytes (RFC
        9110 section 8.8.1): a weak ETag or a Last-Modified (implicitly
        weak, section 8.8.2.2) doesn't, nor does ``*`` or a malformed tag.
        Returns None when there is no such ETag or HEAD fails (e.g. 405) —
        the download then identifies the dataset itself. Connection failures
        raise instead: the GET would fail identically, so failing here is
        both earlier and cheaper.
        """
        session = client._get_session()  # deliberate friend access
        async with get_withholding(
            session,
            direct.static_url,
            params={},
            headers=dict(direct.headers) if direct.headers else {},
            total=client.timeout_seconds,
            secret=None,
            method="HEAD",  # every redirect followed, as the GET will be
        ) as (resp, _history, _carried):
            if resp.status in _DATASET_STATUSES and (
                etag := _strong_etag(resp.headers)
            ):
                return f"etag:{etag}"
        return None

    @classmethod
    async def _ensure_index(
        cls,
        client: MobilityFeedsClient,
        static_feed: GtfsFeed,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        *,
        closing: _Closing | None = None,
    ) -> _Loaded:
        """Catalog strategy: translate latest-dataset metadata to a source.

        ``closing`` is passed on to the acquisition (see
        :meth:`_ensure_index_from_source`).
        """
        dataset = static_feed.latest_dataset
        if dataset is None or not dataset.id or not dataset.hosted_url:
            raise StaticDataUnavailableError("The feed has no hosted static dataset")
        _require_http_url(dataset.hosted_url, "hosted GTFS dataset URL")
        source = _StaticSource(
            url=dataset.hosted_url,
            cache_key=str(static_feed.id),
            dataset_id=dataset.id,
            timezone_name=dataset.agency_timezone,
            headers=None,
        )
        # A concurrent build of another dataset can replace ours on disk:
        # the index is then truthfully labelled, but not with the dataset
        # this catalog record describes, and the two travel together. Such
        # a race is passing, so the build is tried once more.
        for _attempt in range(2):
            loaded = await cls._ensure_index_from_source(
                client, source, on_progress, closing=closing
            )
            if loaded.index.dataset_id == dataset.id:
                return loaded
            await asyncio.to_thread(loaded.index.close)
        raise StaticDataInterruptedError(
            "The feed's index was replaced twice by concurrent builds of "
            "another dataset; try again later"
        )

    @classmethod
    async def _ensure_index_from_source(
        cls,
        client: MobilityFeedsClient,
        source: _StaticSource,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        *,
        closing: _Closing | None = None,
    ) -> _Loaded:
        """Shared download+build core behind both acquisition strategies.

        With a known ``dataset_id`` the cache is consulted before any
        network I/O. Otherwise -- and for a direct URL, whatever a HEAD
        said -- the download identifies the dataset (its strong ETag, else
        the ``sha256:`` of its bytes) and the cache is retried with that:
        an unchanged dataset still avoids an index rebuild, just not the
        transfer. A refresh, and a direct open with a cached index, make
        that GET conditional on validators kept for the URL (see
        :meth:`_revalidation`): a 304 identifying them avoids the transfer
        too.

        Cancel-safe. Each worker step (open the cached index with its
        snapshot; build with its snapshot) runs once, under the feed
        directory's purge ticket. Cancelling the awaiting task -- or
        ``closing`` being set, a handle closed mid-refresh -- stops a
        running build at its next checkpoint (``closing`` also aborts the
        transfer's waiting read), and an index a worker hands
        back after its awaiter left is closed, never dropped. No
        ``on_progress`` call is made once the acquisition has ended. A
        purge of the feed's cache meanwhile (from any client in the
        process), or ``closing``, raises :class:`StaticDataInterruptedError`.
        """
        ended = threading.Event()
        # An open's acquisition: nothing closes it.
        aborts = closing if closing is not None else _Closing()

        def stopped() -> bool:
            return ended.is_set() or aborts.is_set()

        try:
            return await cls._acquire(
                client, source, _gated(on_progress, ended), stopped, aborts
            )
        except (DirectoryPurgedError, BuildCancelledError) as err:
            # Chained only to what went wrong on the way (an index whose
            # close failed under the purge); otherwise to nothing.
            raise StaticDataInterruptedError(
                "The feed's static index build was interrupted: its cache was "
                "purged or its handle closed; try again"
            ) from err.__cause__
        finally:
            ended.set()

    @classmethod
    async def _acquire(
        cls,
        client: MobilityFeedsClient,
        source: _StaticSource,
        on_progress: Callable[[StaticBuildProgress], None] | None,
        stopped: Callable[[], bool],
        closing: _Closing,
    ) -> _Loaded:
        """Acquire the index: cached, revalidated, else downloaded and built.

        See :meth:`_ensure_index_from_source`. Raises
        :class:`_NotModifiedError` when ``source.revalidate`` is confirmed
        by a 304. ``closing`` aborts the transfer's waiting read (see
        :class:`_Closing`).
        """
        db_path: Path | None = None
        held: Ticket | None = None
        if client.cache_dir is not None:
            # The key is catalog DATA for catalog and export feeds: checked
            # as purge_cache checks its feed_id, before mkdir could make
            # anything outside cache_dir, all on one worker thread.
            feed_dir, feed_ticket = await asyncio.to_thread(
                _feed_dir, client.cache_dir, source.cache_key
            )
            held = feed_ticket
            db_path = feed_dir / STATIC_DB_FILENAME
            if source.dataset_id is not None:
                # The handle closed while its catalog record or HEAD was
                # read: no cached index is opened only to be closed.
                _stop_if(stopped)
                cached = await cls._open_cached(db_path, source.dataset_id, feed_ticket)
                if cached is not None:
                    return cached
        kept_id, validators = await cls._revalidation(source, db_path, held)
        # The handle closed while its catalog record, HEAD or cache was
        # read: nothing is downloaded (converted like a stopped build).
        _stop_if(stopped)

        def halted() -> bool:
            # What stops a build (see _build_index) stops the transfer too.
            return stopped() or (held is not None and held.stale())

        # A directory made after a cancel is removed, not left (see _worker).
        scratch = _Scratch(
            await _worker(tempfile.mkdtemp, partial(shutil.rmtree, ignore_errors=True))
        )
        try:
            zip_path = Path(scratch.path) / "dataset.zip"
            download = await cls._download_zip(
                client,
                source,
                zip_path,
                on_progress,
                scratch=scratch,
                stopped=halted,
                closing=closing,
                validators=validators,
            )
            # Closed during the transfer: no kept index is opened, nor the
            # dataset identified, only to be closed.
            _stop_if(stopped)
            if download.not_modified:
                if kept_id is None or db_path is None or held is None:
                    # The served index's own validators.
                    raise _NotModifiedError(download.validators)
                cached = await cls._open_cached(
                    db_path, kept_id, held, keep=download.validators
                )
                if cached is not None:
                    return cached
                # The kept copy went (purged, damaged, replaced) since its
                # validators were read: ask again, unconditionally -- unless
                # the handle closed meanwhile.
                _stop_if(stopped)
                download = await cls._download_zip(
                    client,
                    source,
                    zip_path,
                    on_progress,
                    scratch=scratch,
                    stopped=halted,
                    closing=closing,
                )
            dataset_id = await _dataset_id_of(source, download, zip_path, scratch)
            # Closed during the transfer's end or the hash: no cached index
            # is opened, nor a build started, only to be closed.
            _stop_if(stopped)
            if (
                dataset_id != source.dataset_id
                and db_path is not None
                and held is not None
            ):
                # What this response offered replaces what was kept beside
                # the index, None included: those validators no longer stand.
                cached = await cls._open_cached(
                    db_path,
                    dataset_id,
                    held,
                    # Only a direct source keeps any (see _revalidation).
                    keep=download.validators if source.direct else None,
                )
                if cached is not None:
                    return cached
            return await cls._build_index(
                zip_path,
                db_path,
                dataset_id,
                source.timezone_name,
                on_progress,
                held=held,
                stopped=stopped,
                scratch=scratch,
                # Only a direct source ever revalidates (see _revalidation).
                validators=download.validators if source.direct else None,
            )
        finally:
            # An open, hash or build its awaiter left still reads the zip:
            # its thread removes the directory once done (see _Scratch).
            if scratch.release():
                await asyncio.to_thread(scratch.remove)

    @staticmethod
    async def _revalidation(
        source: _StaticSource, db_path: Path | None, held: Ticket | None
    ) -> tuple[str | None, DatasetValidators | None]:
        """Return the validators a dataset GET may be conditional on, and their dataset.

        A refresh's are the served index's (``source.revalidate``; no id:
        a 304 means the handle is current). When it keeps none for
        ``source.url``, and for an open, a direct source with a cache uses
        those kept beside the cached index for the dataset it holds, read
        under the feed directory's ticket (see :func:`_kept_for`; a 304
        then opens that index, if it still holds that dataset). Either
        only when kept for ``source.url`` itself. Whether the request may
        carry them is decided as it is sent (see :meth:`_get_dataset`).
        (None, None): ask unconditionally.
        """
        url_sha256 = _url_sha256(source.url)
        if source.revalidate is not None and source.revalidate.url_sha256 == url_sha256:
            return None, source.revalidate
        if not source.direct or db_path is None or held is None:
            return None, None
        stored = await asyncio.to_thread(run, held, partial(_kept_for, db_path))
        if stored is None or stored[1].url_sha256 != url_sha256:
            return None, None
        return stored

    @staticmethod
    async def _open_cached(
        db_path: Path,
        dataset_id: str,
        held: Ticket,
        *,
        keep: DatasetValidators | _Unchanged | None = _Unchanged.TOKEN,
    ) -> _Loaded | None:
        """Open the cached index with its snapshot; None for a cache miss.

        One worker step (see :func:`_open_loaded`) under the feed
        directory's ticket: an index it opens is closed if its awaiter was
        cancelled or a purge came meanwhile. ``keep``: validators a
        matching response offered, None included (default: no response).
        """
        return await _worker(
            partial(_open_loaded, db_path, dataset_id, keep), _close_loaded, held=held
        )

    @classmethod
    async def _download_zip(
        cls,
        client: MobilityFeedsClient,
        source: _StaticSource,
        zip_path: Path,
        on_progress: Callable[[StaticBuildProgress], None] | None,
        *,
        scratch: _Scratch,
        stopped: Callable[[], bool],
        closing: _Closing,
        validators: DatasetValidators | None = None,
    ) -> _Download:
        """Fetch the dataset zip to ``zip_path``, conditional on ``validators``.

        A 304 that doesn't identify them -- or answers after a redirect,
        where they weren't sent -- says nothing about the kept copy: the
        GET is repeated unconditionally. ``scratch`` holds ``zip_path``, and
        ``stopped`` and ``closing`` stop the transfer (see
        :meth:`_get_dataset`).
        """
        try:
            return await cls._get_dataset(
                client,
                source,
                zip_path,
                on_progress,
                validators,
                scratch=scratch,
                stopped=stopped,
                closing=closing,
            )
        except _UnselectedError:
            _stop_if(stopped)  # the handle closed while the 304 was read
            return await cls._get_dataset(
                client,
                source,
                zip_path,
                on_progress,
                None,
                scratch=scratch,
                stopped=stopped,
                closing=closing,
            )

    @staticmethod
    async def _get_dataset(
        client: MobilityFeedsClient,
        source: _StaticSource,
        zip_path: Path,
        on_progress: Callable[[StaticBuildProgress], None] | None,
        validators: DatasetValidators | None,
        *,
        scratch: _Scratch,
        stopped: Callable[[], bool],
        closing: _Closing,
    ) -> _Download:
        """One GET of the dataset zip, streamed to disk with download progress.

        Only a 200 or 203 carries the dataset: a 204, a 206 nobody asked
        for, a 3xx left unfollowed raise :class:`SourceConnectionError`, as
        does a 304 to an unconditional request; a 401 or 403 raises
        :class:`SourceAuthenticationError`, its ``credentials_sent`` counting
        credentials in ``source.url`` only when ``source.caller_url`` (see
        :func:`._redirects.refused`). ``validators`` go with the
        request only when :func:`_sendable` for the fields predicted for it,
        just before it is sent. A 304 identifying them is ``not_modified``
        (with them updated by its fields); any other 304 raises
        :class:`_UnselectedError`. Validators are kept only from a response
        that came straight from ``source.url``: they belong to the URL that
        answered (RFC 9111 section 4.3.1); and with the digest of the
        request fields its Vary names (section 4.1, see :func:`_to_keep`).
        Once ``stopped()`` says so, the transfer stops before its next read
        and raises :class:`BuildCancelledError`, as a build's checkpoint
        does.
        ``closing`` setting closes the response, so a read already waiting
        raises :class:`SourceConnectionError` at once. ``scratch`` holds
        ``zip_path``: a file whose open finishes after a cancel is closed on
        its thread before the directory is removed. One opened just before
        the cancel is closed by :meth:`_Handoff.leave` before the removal,
        unless a second cancel cut the wait for it short (see :func:`_worker`).
        """
        # The handle closed since its caller's last check (the scratch
        # directory's await, a 304 read): no request goes out, nor does a
        # closed client's owned session reopen for it.
        _stop_if(stopped)
        session = client._get_session()  # deliberate friend access
        shown = redact(source.url)
        # The fields this request carries, before any reply sets a cookie:
        # the ones a Vary names decide whether ``validators`` may go with
        # it, and key the validators kept from its answer.
        predicted = _predicted(client, source)
        sent = (
            validators
            if validators is not None and _sendable(validators, predicted)
            else None
        )
        async with get_withholding(
            session,
            source.url,
            params={},
            headers=dict(source.headers) if source.headers else {},
            total=None,
            secret=None,
            sock_read=client.timeout_seconds,
            conditional=None if sent is None else _as_http(sent).request_headers(),
        ) as (resp, history, carried):
            received_at = datetime.now(UTC)
            if resp.status == HTTPStatus.NOT_MODIFIED:
                if sent is None:
                    raise SourceConnectionError(
                        "Dataset URL answered 304 to an unconditional request",
                        status=resp.status,
                        url=shown,
                    )
                if history or not revalidates(
                    _as_http(sent), header_fields(resp.headers), received_at
                ):
                    raise _UnselectedError
                return _Download(
                    not_modified=True,
                    validators=_revalidated(sent, resp.headers, received_at, predicted),
                )
            refusal = refused(
                resp.status,
                carried,
                source="Dataset URL",
                url=shown,
                caller_url=source.caller_url,
            )
            if refusal is not None:
                raise refusal
            if resp.status >= HTTPStatus.BAD_REQUEST:
                raise SourceConnectionError(
                    f"Dataset fetch failed ({resp.status})",
                    status=resp.status,
                    url=shown,
                )
            if resp.status not in _DATASET_STATUSES:
                raise SourceConnectionError(
                    f"Dataset URL answered {resp.status} without a dataset",
                    status=resp.status,
                    url=shown,
                )
            etag = _strong_etag(resp.headers)
            kept = (
                None
                if history
                else _to_keep(resp.headers, received_at, source.url, predicted)
            )
            total_bytes = resp.content_length
            done_bytes = 0
            last_emitted = 0
            first_chunk = True
            # File writes stay off the event loop: consumers (for example
            # Home Assistant) run this on their loop and a large dataset
            # means thousands of 64 KiB writes. Only the reads are network
            # steps (the boundary); a write's OSError and a raising
            # on_progress propagate as they are.
            fp = await _worker(
                lambda: zip_path.open("wb"), lambda opened: opened.close(), scratch
            )
            try:
                # A read waiting on a stalled source wakes when the handle
                # closes (see _Closing).
                with closing.aborting(resp.close):
                    while True:
                        _stop_if(stopped)
                        chunk = await network(resp.content.read(1 << 16), source.url)
                        if not chunk:
                            break
                        await asyncio.to_thread(fp.write, chunk)
                        done_bytes += len(chunk)
                        if on_progress is not None and (
                            first_chunk
                            or done_bytes - last_emitted >= _PROGRESS_CHUNK_BYTES
                        ):
                            on_progress(
                                StaticBuildProgress(
                                    phase=StaticBuildPhase.DOWNLOAD,
                                    done_bytes=done_bytes,
                                    total_bytes=total_bytes,
                                )
                            )
                            last_emitted = done_bytes
                            first_chunk = False
            finally:
                await asyncio.to_thread(fp.close)
            if on_progress is not None:
                on_progress(
                    StaticBuildProgress(
                        phase=StaticBuildPhase.DOWNLOAD,
                        done_bytes=done_bytes,
                        total_bytes=total_bytes,
                    )
                )
        return _Download(etag=etag, validators=kept)

    @staticmethod
    async def _build_index(
        zip_path: Path,
        db_path: Path | None,
        dataset_id: str,
        timezone_name: str | None,
        on_progress: Callable[[StaticBuildProgress], None] | None,
        *,
        held: Ticket | None,
        stopped: Callable[[], bool],
        scratch: _Scratch,
        validators: DatasetValidators | None = None,
    ) -> _Loaded:
        """Build the index and read its snapshot in one worker step.

        Progress is marshalled to the loop. The build stops at its next
        checkpoint once ``stopped()`` says so or a purge invalidated
        ``held``; an index finished after its awaiter left, or under a
        purge, is closed. ``scratch`` holds the zip, which the build reads
        as one of its readers: if the awaiter leaves, the build's thread
        removes it once done. ``validators``, what the response offered,
        are kept for the index (see :func:`_keep_validators`) when it holds
        this dataset -- not when another build installed its own meanwhile.
        """
        build_progress: Callable[[int, int | None], None] | None = None
        if on_progress is not None:
            loop = asyncio.get_running_loop()

            def build_progress(done: int, total: int | None) -> None:
                loop.call_soon_threadsafe(
                    on_progress,
                    StaticBuildProgress(
                        phase=StaticBuildPhase.INDEX, done_bytes=done, total_bytes=total
                    ),
                )

        def cancelled() -> bool:
            return stopped() or (held is not None and held.stale())

        def build() -> _Loaded:
            index = StaticIndex.build(
                zip_path,
                str(db_path) if db_path is not None else ":memory:",
                dataset_id,
                timezone_name,
                build_progress,
                cancelled=cancelled,
            )
            try:
                loaded = _Loaded(index, _Snapshot.of(index))
                if index.dataset_id == dataset_id:
                    _keep_validators(index, db_path, validators)
            except BaseException:
                index.close()
                raise
            return loaded

        return await _worker(build, _close_loaded, scratch, held=held)

    def _rt_feeds_for(self, entity_type: EntityType) -> list[GtfsRtFeed]:
        return [
            feed
            for feed in self.rt_feeds
            if fetched(feed) and entity_type in (feed.entity_types or ())
        ]

    def _raises(self, err: MobilityFeedsError) -> bool:
        """Whether a failed realtime fetch propagates rather than being skipped.

        Without ``skip_failed_realtime`` every failure raises. With it, only
        a rejection of the caller's credentials raises, and only when the
        request that was rejected carried them: the caller can fix those.
        The fetch records that on the error
        (:attr:`SourceAuthenticationError.credentials_sent`): the
        ``api_key``, any ``headers`` (the library can't tell an auth header
        from an Accept header), or credentials in a URL the caller supplied
        (:meth:`create_from_urls`). A ``producer_url`` from catalog or export
        data is data, credentials in it included, and a key in a URL's query
        string can't be told from any other parameter: neither counts. Nor
        do credentials a redirect left behind, so a rejection from another
        origin they never reached is skipped, like an outage or an
        undecodable feed.
        """
        if not self._skip_failed_realtime:
            return True
        return isinstance(err, SourceAuthenticationError) and err.credentials_sent

    def _record_source(
        self, feed: GtfsRtFeed, error: MobilityFeedsError | None
    ) -> None:
        """Record a sibling's fetch outcome in :attr:`realtime_source_errors`."""
        if feed.id in self._source_errors:
            self._source_errors[feed.id] = None if error is None else _detached(error)

    async def _fetch_entity_messages(
        self,
        entity_type: EntityType,
        memo: _RtMemo | None = None,
        *,
        closing: _Closing | None = None,
    ) -> list[gtfs_realtime_pb2.FeedMessage]:
        """Fetch and parse every feed declaring ``entity_type``.

        One GTFS-RT FeedMessage can carry TripUpdates, VehiclePositions and
        Alerts together, and a feed declares every type it serves -- so a
        single producer_url is selected once per declared type. ``memo``
        (a per-call :class:`_RtMemo`: parses keyed by url, failures keyed
        by request) makes a call that needs two entity types off one
        bundled feed fetch it once; every consumer already filters the
        parsed message for its own field. Across calls the handle's
        :class:`FreshnessCache` decides: a parse still within the
        producer's declared freshness costs no request, an expired one is
        revalidated with its ETag/Last-Modified (an unchanged feed costs a
        304, not a re-download), and concurrent calls share one request.

        A source that fails is recorded in :attr:`realtime_errors` and
        :attr:`realtime_source_errors`; it then raises, or with
        ``skip_failed_realtime`` is left out of this call
        (see :meth:`_raises`), so its layer reads as schedule only. A source
        that failed earlier in the same call, for the same request (the URL, and
        how the key is sent), is not retried for the next entity type.

        Once ``closing`` is set (:meth:`refresh_realtime` passes the
        handle's), the call stops: no further request goes out, and no
        source outcome is recorded or raised, a fetch that ends after the
        close included. If this call recorded any of the layer's sources
        before the close, the layer's :attr:`realtime_errors` entry is then
        rebuilt from its sources' :attr:`realtime_source_errors` as they
        stand -- this call's outcomes before the close, earlier records for
        the rest -- so the two agree: the last of them that failed, or
        None. A call stopped before it recorded any changes nothing.
        """
        messages: list[gtfs_realtime_pb2.FeedMessage] = []
        error: MobilityFeedsError | None = None
        # Whether this call recorded any of the layer's sources: a call the
        # close stopped before that changed nothing, so it rebuilds nothing.
        recorded_any = False

        def stopped() -> list[gtfs_realtime_pb2.FeedMessage]:
            # The layer's record is rebuilt from its sources' as they stand
            # -- this call's outcomes before the close, earlier records for
            # the rest -- so the two agree: an error an earlier call left
            # for the layer doesn't outlive its source's recovery. A layer
            # this call never recorded a source of is left as it stood.
            if recorded_any and entity_type in self._realtime_errors:
                failed = [
                    recorded
                    for feed in self._rt_feeds_for(entity_type)
                    if feed.id is not None
                    and (recorded := self._source_errors.get(feed.id)) is not None
                ]
                # The last failure, as a completed call records it; each
                # layer its own copy (see _detached).
                self._realtime_errors[entity_type] = (
                    _detached(failed[-1]) if failed else None
                )
            return messages

        for feed in self._rt_feeds_for(entity_type):
            if closing is not None and closing.is_set():
                return stopped()
            source = feed.source_info
            # _rt_feeds_for yields only fetched siblings: each has a URL.
            assert source is not None and source.producer_url
            url = source.producer_url
            # A memo hit means THIS call already downloaded this url, so
            # even a conditional request would spend a round trip to learn
            # nothing.
            if memo is not None and (memoed := memo.messages.get(url)) is not None:
                self._record_source(feed, None)
                recorded_any = True
                messages.append(memoed)
                continue
            outcome = await self._fetch_source(source, url, memo, closing)
            if outcome is None or (closing is not None and closing.is_set()):
                # Closed while the request was out: whatever it brought
                # (a failure because the client closed after the handle,
                # say) is no longer the caller's concern.
                return stopped()
            recorded_any = True
            if not isinstance(outcome, MobilityFeedsError):
                self._record_source(feed, None)
                messages.append(outcome)
                continue
            self._record_source(feed, outcome)
            if self._raises(outcome):
                if entity_type in self._realtime_errors:
                    self._realtime_errors[entity_type] = _detached(outcome)
                raise outcome
            # Each layer its own copy, without the traceback (see
            # _detached): a failure replayed from the memo for another
            # layer is the same object.
            error = _detached(outcome)
        if entity_type in self._realtime_errors:
            self._realtime_errors[entity_type] = error
        return messages

    async def _fetch_source(
        self,
        source: SourceInfo,
        url: str,
        memo: _RtMemo | None,
        closing: _Closing | None = None,
    ) -> gtfs_realtime_pb2.FeedMessage | MobilityFeedsError | None:
        """Fetch one source through the handle's cache: its parse or its failure.

        A failure ``memo`` holds counts as this source failing again,
        without another request (and its timeout), but only for a request
        sent the same way; a new outcome is added to ``memo``.

        Once the handle is closed, the request is not sent -- checked as it
        would be, after any wait for another fetch of ``url`` (the cache
        runs one at a time), whoever leads the fetch -- and every caller
        sharing that fetch stops: a refresh (``closing`` given) gets None,
        and a query (no ``closing``) raises :class:`FeedClosedError`, as a
        query called on the closed handle does.
        """
        failed_as = _failure_key(source, url, self._api_key)
        if (
            memo is not None
            and (remembered := memo.failures.get(failed_as)) is not None
        ):
            return remembered

        def predict() -> Fields | None:
            # Before each request, once any fetch of ``url`` it waited for
            # has ended: that fetch's answer may have set a cookie.
            if self._closing.is_set():
                # Closed meanwhile, whoever leads this fetch: a closed
                # client's owned session doesn't reopen for a request that
                # won't go out.
                raise _HandleClosedError
            return feed_request_fields(
                self._client._get_session(),
                url,
                auth_type=source.authentication_type,
                api_key_name=source.api_key_parameter_name,
                api_key=self._api_key,
                headers=self._headers,
            )

        async def fetch(
            *, validators: Validators | None
        ) -> Response[gtfs_realtime_pb2.FeedMessage]:
            if self._closing.is_set():
                # Closed while this fetch waited, whoever leads it: no
                # request goes out, nor does a closed client's owned
                # session reopen for it.
                raise _HandleClosedError
            return await fetch_feed_message(
                self._client._get_session(),
                url,
                auth_type=source.authentication_type,
                api_key_name=source.api_key_parameter_name,
                api_key=self._api_key,
                headers=self._headers,
                timeout_seconds=self._client.timeout_seconds,
                validators=validators,
                caller_url=self._caller_urls,
            )

        try:
            message = await self._rt_cache.get(url, fetch, predict=predict)
        except _HandleClosedError:
            if closing is None:
                # A query whose fetch the close stopped: it raises as one
                # called on the closed handle does (see close()) -- not
                # schedule-only data.
                raise FeedClosedError(_CLOSED_DATABASE) from None
            return None
        except MobilityFeedsError as err:
            if memo is not None:
                memo.failures[failed_as] = err
            return err
        if memo is not None:
            memo.messages[url] = message
        return message

    async def _realtime_overlay(
        self,
        tu_messages: Sequence[gtfs_realtime_pb2.FeedMessage],
        vp_messages: Sequence[gtfs_realtime_pb2.FeedMessage],
        start: datetime,
        *,
        wanted_stops: Collection[str] | None,
        window: tuple[datetime, datetime | None] | None,
    ) -> tuple[dict[str, Stop], TripUpdates, _Vehicles, _Detours]:
        """Read realtime as every query does: its stops, matched runs and vehicles.

        The stops TripUpdates define (inheriting what they leave unset, see
        :func:`_inherited_rt_stops`) and their TripModifications' detours,
        then :meth:`_matched_realtime` over the handle's snapshot. One
        path for boards, journeys and a board's alerts, so they agree.
        Caller holds the reader guard, and covers with the detours each
        slice of the window it reads (see :class:`_Detours`).
        """
        rt_stops: dict[str, Stop] = {}
        modifications: list[TripModifications] = []
        for message in tu_messages:
            rt_stops.update(stops_from_message(message))
            modifications.extend(trip_modifications_from_message(message))
        snapshot = self._snapshot
        rt_stops = _inherited_rt_stops(
            rt_stops, snapshot.stops_by_id, self._index.timezone_name
        )
        updates, vehicles, detours = await self._matched_realtime(
            tu_messages,
            vp_messages,
            start,
            snapshot.stops_by_id,
            snapshot.routes_by_id,
            modifications=modifications,
            rt_stops=rt_stops,
            wanted_stops=wanted_stops,
            window=window,
        )
        return rt_stops, updates, vehicles, detours

    async def _matched_realtime(
        self,
        tu_messages: Sequence[gtfs_realtime_pb2.FeedMessage],
        vp_messages: Sequence[gtfs_realtime_pb2.FeedMessage],
        start: datetime,
        stops_by_id: Mapping[str, Stop],
        routes_by_id: Mapping[str, Route],
        *,
        modifications: Sequence[TripModifications] = (),
        rt_stops: Mapping[str, Stop] | None = None,
        wanted_stops: Collection[str] | None = None,
        window: tuple[datetime, datetime | None] | None = None,
    ) -> tuple[TripUpdates, _Vehicles, _Detours]:
        """Match every realtime trip reference to the dated run it names.

        A TripUpdate without a trip_id is resolved by route, direction,
        start time and date (:meth:`StaticIndex.alternative_trip_ids`); a
        plain trip's own start time is dropped and a date-less reference
        given its day (:func:`_dated`), each feed's at that feed's own
        header time -- never at another feed's. NEW, ADDED and DUPLICATED
        trips are not in the schedule (a copy's original is found below)
        and keep their references as sent, as do a
        cancellation or deletion naming no scheduled run (it can still
        remove an extra trip of that id); any other update left without a
        trip or a date is dropped (a dated one for a day its trip does not
        run simply matches no row), and so is a replacement naming no run
        that operates (see below) -- it is a scheduled run on a new
        schedule, and replaces nothing. A run of an exact_times=0 trip, at
        whatever start, stands in for the repetition whose headway slot
        holds it (see :meth:`StaticIndex.slot_runs`), and the start_times
        of ``modifications`` name runs the same way (:meth:`_Claim.names`).
        A run the detours of ``modifications`` select is rebuilt by the one
        entity it belongs to (see :class:`_Owners` and
        :meth:`_detoured_runs`; ``rt_stops`` define any stop only realtime
        does, and only runs that can reach ``wanted_stops`` within
        ``window``, when given, are rebuilt).
        TripUpdates from every TU-capable sibling feed then merge: a
        cancellation or deletion anywhere wins, and of several updates for
        one run the most explicit reference wins, then the later feed in
        catalog (or public export) order (no freshness reconciliation).
        Returns the matched TripUpdates and the vehicles parsed from
        ``vp_messages``, indexed by the run each claims. Caller holds the
        reader guard.
        """
        descriptor = gtfs_realtime_pb2.TripDescriptor
        removals = (descriptor.CANCELED, descriptor.DELETED)
        # Not in the schedule (a DUPLICATED copy's original is found below):
        # kept as sent.
        extras = (descriptor.NEW, descriptor.ADDED, descriptor.DUPLICATED)
        tu_feeds = [
            (trip_update_records(message), feed_timestamp(message))
            for message in tu_messages
        ]
        vp_feeds = list(
            zip(
                await self._vehicles_from(vp_messages, stops_by_id, routes_by_id),
                (feed_timestamp(message) for message in vp_messages),
                strict=True,
            )
        )
        alternative = await self._index_read(
            self._index.alternative_trip_ids,
            [
                ref
                for records, _ in tu_feeds
                for record in records
                if (ref := _alternative_ref(record)) is not None
            ],
        )
        # Every feed's references as sent, a trip_id-less one resolved.
        tu_refs = [
            [
                (
                    _record_trip_id(record, alternative),
                    record.start_date,
                    record.start_secs,
                )
                for record in records
            ]
            for records, _ in tu_feeds
        ]
        # The vehicles of each feed that claim a run: a trip_id, and a start
        # that can be read where one is stated (vehicle_run_claims).
        claimants = [
            [
                vehicle
                for vehicle, claims in zip(
                    vehicles, vehicle_run_claims(message), strict=True
                )
                if claims
            ]
            for (vehicles, _), message in zip(vp_feeds, vp_messages, strict=True)
        ]
        vp_refs = [
            [
                (
                    vehicle.trip_id,
                    vehicle.trip_start_date,
                    None
                    if vehicle.trip_start_time is None
                    else whole_seconds(vehicle.trip_start_time),
                )
                for vehicle in vehicles
                if vehicle.trip_id
            ]
            for vehicles in claimants
        ]
        plain_starts = await self._index_read(
            self._index.plain_trip_starts,
            {
                trip_id
                for refs in (*tu_refs, *vp_refs)
                for trip_id, _day, secs in refs
                if trip_id and secs is not None
            },
        )
        ranked: list[tuple[_Precedence, TripUpdateRecord]] = []
        for (records, feed_time), refs in zip(tu_feeds, tu_refs, strict=True):
            dated = await self._dated_references(refs, feed_time, plain_starts, start)
            for record, ((trip_id, day, secs), precedence) in zip(
                records, dated, strict=True
            ):
                if record.relationship in extras:
                    ranked.append(((True, True), record))
                elif trip_id and day is not None:
                    ranked.append(
                        (
                            precedence,
                            replace(
                                record, trip_id=trip_id, start_date=day, start_secs=secs
                            ),
                        )
                    )
                elif record.relationship in removals:
                    # Names no scheduled run, so as sent it removes none --
                    # but it still removes an extra trip of that id.
                    ranked.append((precedence, record))

        # Stable: least explicit first, so the most explicit (then the
        # later feed, then the later entity) wins.
        ranked.sort(key=lambda item: item[0])
        claims: list[tuple[_Reference, _Precedence, VehiclePosition]] = []
        for vehicles, (_, feed_time), refs in zip(
            claimants, vp_feeds, vp_refs, strict=True
        ):
            dated = await self._dated_references(refs, feed_time, plain_starts, start)
            claims.extend(
                (reference, precedence, vehicle)
                for vehicle, (reference, precedence) in zip(
                    [vehicle for vehicle in vehicles if vehicle.trip_id],
                    dated,
                    strict=True,
                )
            )
        # A vehicle names the repetition whose slot holds its start, as every
        # descriptor does (see slot_runs, below).
        vehicle_slots = await self._index_read(
            self._index.slot_starts, [reference for reference, _p, _v in claims]
        )
        updates = indexed_trip_updates(record for _, record in ranked)
        # An exact_times=0 run is named by a start that "may be arbitrary":
        # it takes the place of the repetition whose headway slot holds that
        # start. A removal or replacement of the run is one of that
        # repetition; the run's predictions are the run itself, shown in its
        # place (see _slot_run). Done after the merge, so a removal of a run
        # still wins over its predictions.
        slots = await self._index_read(
            self._index.slot_runs,
            [
                *updates.trips,
                *updates.canceled_trips,
                *updates.deleted_trips,
                *(trip.replaces for trip in updates.realtime_trips if trip.replaces),
            ],
        )

        def slotted(key: TripUpdateKey) -> TripUpdateKey:
            slot = slots.get(key)
            return key if slot is None else (key[0], key[1], slot.slot_start)

        updates.deleted_trips = {slotted(key) for key in updates.deleted_trips}
        updates.canceled_trips = {
            slotted(key) for key in updates.canceled_trips
        } - updates.deleted_trips
        updates.realtime_trips = [
            replace(trip, replaces=slotted(trip.replaces), run=trip.replaces)
            if trip.replaces is not None and trip.replaces in slots
            else trip
            for trip in updates.realtime_trips
        ]
        realtime_stops = rt_stops or {}
        owners = _Owners(modifications)

        def slot_detour(slot: SlotRun) -> list[TripCall] | None:
            """Return the run as the detour selecting it rebuilds it, if one does."""
            run = slot.run
            claim = owners.owner(
                run.source_trip_id, run.service_date, (slot.slot_start, slot.slot_end)
            )
            calls = (
                run.calls
                if claim is None
                else _modified_calls(
                    run, claim.on(run.calls), realtime_stops, stops_by_id
                )
            )
            return None if calls == run.calls else calls

        slot_runs = [
            _slot_run(key, updates.trips.pop(key), slots[key], slot_detour(slots[key]))
            for key in list(updates.trips)
            if key in slots
        ]
        # A replacement is the run it replaces, on a new schedule: one
        # naming no run that operates replaces nothing and is dropped, as
        # predictions for no run are. It shows as that run: its trip id (a
        # frequency repetition's), route and direction, and its headsign
        # where the update gives none.
        runs = {
            key: instance
            for instance, key in await self._index_read(
                self._index.rt_instances,
                [trip.replaces for trip in updates.realtime_trips if trip.replaces],
            )
        }
        summaries = await self._index_read(
            self._index.trip_summaries,
            sorted({trip_id for trip_id, _day in runs.values()}),
        )
        updates.realtime_trips = [
            _replacing(trip, runs[trip.replaces][0], summaries)
            if trip.replaces
            else trip
            for trip in updates.realtime_trips
            if not trip.replaces or trip.replaces in runs
        ]
        updates.realtime_trips.extend(slot_runs)
        detours = await self._detours(
            updates,
            owners,
            rt_stops=realtime_stops,
            stops_by_id=stops_by_id,
            wanted_stops=wanted_stops,
            window=window,
        )
        positions = [vehicle for vehicles, _ in vp_feeds for vehicle in vehicles]
        scheduled_trip_ids = set(
            await self._index_read(
                self._index.trip_summaries,
                sorted({vehicle.trip_id for vehicle in positions if vehicle.trip_id}),
            )
        )
        # The slots more than one run is shown in: each run of an
        # exact_times=0 trip, and each replacement of one, in its slot.
        shown = Counter(
            trip.replaces
            for trip in updates.realtime_trips
            if trip.run is not None and trip.replaces is not None
        )
        found = _vehicle_index(
            claims,
            positions,
            scheduled_trip_ids,
            slots=vehicle_slots,
            crowded={
                (source, slot, day)
                for (source, day, slot), runs in shown.items()
                if runs > 1
            },
        )
        return updates, found, detours

    async def _detours(
        self,
        updates: TripUpdates,
        owners: _Owners,
        *,
        rt_stops: Mapping[str, Stop],
        stops_by_id: Mapping[str, Stop],
        wanted_stops: Collection[str] | None,
        window: tuple[datetime, datetime | None] | None,
    ) -> _Detours:
        """Add the detoured runs and DUPLICATED copies to ``updates``.

        The runs built up front (see :meth:`_detoured_runs`) and every
        copy now; every other detoured run as each query reaches it (see
        :class:`_Detours`). Caller holds the reader guard.
        """
        built, families = await self._detoured_runs(
            updates,
            owners,
            rt_stops=rt_stops,
            stops_by_id=stops_by_id,
            wanted_stops=wanted_stops,
            window=window,
        )
        # A DUPLICATED copy is its original's calls, moved to the copy's
        # start and day, with its StopTimeUpdates resolved against them.
        copies: list[RealtimeTrip] = []
        for record in updates.duplicates:
            assert record.copy_start_date is not None
            assert record.copy_start_secs is not None
            run = await self._index_read(
                self._index.copied_run,
                record.trip_id,
                record.start_secs,
                record.copy_start_date,
                record.copy_start_secs,
            )
            if run is not None:
                copies.append(_copy(record, run))
        detours = _Detours(
            updates=updates,
            prefix=list(updates.realtime_trips),
            copies=copies,
            families=families,
            owners=owners,
            rt_stops=rt_stops,
            stops_by_id=stops_by_id,
            window=window,
            read=self._index_read,
            index=self._index,
            built=dict(built),
        )
        detours.publish()
        return detours

    async def _dated_references(
        self,
        refs: Sequence[_Reference],
        feed_time: datetime | None,
        plain_starts: Mapping[str, int],
        start: datetime,
    ) -> list[tuple[_Reference, _Precedence]]:
        """Pass one feed's references through :func:`_dated`, at its own time.

        Caller holds the reader guard.
        """
        dateless = sorted(
            {
                trip_id
                for trip_id, day, secs in refs
                if trip_id
                and day is None
                and (secs is None or plain_starts.get(trip_id) == secs)
            }
        )
        current = (
            await self._index_read(
                self._index.current_service_dates,
                dateless,
                _realtime_now(feed_time, start),
            )
            if dateless
            else {}
        )
        return [_dated(reference, plain_starts, current) for reference in refs]

    async def _resolve_predictions(
        self,
        updates: TripUpdates,
        rt_keys: Mapping[_TripInstance, TripUpdateKey],
        memo: _PredictionMemo,
    ) -> dict[_TripInstance, TripPredictions]:
        """Resolve STU propagation for every matched scheduled trip instance.

        ``rt_keys`` maps each matched instance -- CONCRETE trip id
        (synthetic repetition ids included) plus service day -- to the
        ``updates.trips`` key that addresses it, as resolved per row by
        :func:`_run_key` (callers pass matched instances only).
        Instances are the unit here, not bare trip ids, because a window
        of 24h or more holds several service days' rows for one concrete
        trip id and a dated update must reach exactly one of them. Each
        resolves via :func:`resolve_trip_predictions` against the run's own
        scheduled calls -- a time-only update's delay is its time against
        that run's schedule -- and ``memo`` keeps it for the rest of the
        call's horizon passes. Matched instances are runs that exist: their
        scheduled rows came from them.
        """
        missing = sorted(set(rt_keys) - memo.calls.keys())
        if missing:
            for trip_run in await self._index_read(
                self._index.instance_trip_calls, missing
            ):
                memo.calls[(trip_run.trip_id, trip_run.service_date)] = trip_run.calls
            for instance in missing:
                memo.calls.setdefault(instance, [])
        resolved: dict[_TripInstance, TripPredictions] = {}
        for instance, key in rt_keys.items():
            found = memo.resolved.get((instance, key))
            if found is None:
                found = memo.resolved[(instance, key)] = resolve_trip_predictions(
                    updates.trips[key], memo.calls[instance]
                )
            resolved[instance] = found
        return resolved

    async def get_arrivals(
        self,
        queries: Sequence[ArrivalsQuery],
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        grace: timedelta = timedelta(hours=1),
        with_vehicles: bool = False,
        with_alerts: bool = False,
    ) -> list[list[StopArrival]]:
        """Upcoming arrivals for each query: schedule merged with RT.

        One TripUpdates fetch, one scheduled read over the union of every
        query's stops, one merge; then each query's route and headsign
        filters and ``limit`` apply to the merged rows, so a filter can
        never see an empty board because other routes crowded out the
        limit. ``limit`` caps each query's merged result as a whole, not
        per stop. Returns one list per query, in order.

        The window opens at ``start`` (default: now) and closes at ``end``
        for SCHEDULED departures: a realtime-only trip's calls by their
        ``scheduled_time``, else (with none) their predicted time. A delayed
        trip scheduled inside the window can be predicted after ``end``,
        and is kept. With ``end=None`` the window is
        open-ended: each board fills to its ``limit`` however far ahead the
        departures are -- overnight, over a weekend, past a holiday.

        Realtime is fetched once. The runs it can move -- those a
        TripUpdate addresses, and those a TripModifications entity rebuilds
        on the ``service_dates`` the spec requires it to name -- are then
        read whole, with the window applied to their scheduled times. Every
        other row sorts at its scheduled time, so the rest of the window is
        read in growing slices (2h, then doubling), each pass reading only
        the new slice, only for boards still filling, with route/headsign
        filters applied in SQL, and never past the last instant any
        scheduled departure matching that query can occur (none: one
        pass). A limited board is final once it is full with its last row
        inside the slice read so far: nothing unread can sort ahead of it.
        The answer is exactly that of reading the whole window at once.
        Open-ended queries need a limit: ``end=None`` with any
        ``limit=None`` query raises ``ValueError``, as does a naive
        (timezone-less) or unrepresentable ``start`` or ``end``, a window
        opening where service days can't be dated -- ``start - grace``
        before 0001-01-03 00:00 UTC, or ``start`` at or after 9999-12-01
        00:00 UTC -- or a negative ``grace``. ``end < start`` returns empty
        boards.

        ``grace`` reaches that far BEFORE ``start`` when collecting
        scheduled candidates, so a trip whose scheduled time has passed
        still picks up its realtime prediction. After the merge, rows whose
        effective departure (predicted if present, else scheduled) is before
        ``start`` are dropped: a schedule-only row past its time is gone, a
        delayed one stays until its prediction passes.

        Delay propagation (GTFS-RT spec, see
        :func:`~aiomobilitydatabase.feeds.rt.resolve_trip_predictions`): a
        StopTimeUpdate predicts the events it gives by their own time, else
        their own delay -- an event it does not give is not predicted --
        and its delay (a time, when given, against the schedule) replaces
        the carried one and propagates to every subsequent stop until newer
        information (one stating none, once any update has, leaves later
        stops without one); a
        NO_DATA StopTimeUpdate cuts propagation (subsequent stops are
        schedule-only until a later update states a delay); a SKIPPED
        StopTimeUpdate suppresses its stop's row entirely (the vehicle will
        not serve it) and leaves propagation alone; the trip-level
        ``TripUpdate.delay`` covers stops until the first update that
        states a delay or is NO_DATA. A row whose departure realtime does
        not predict stays on the board until its predicted arrival, if
        later than the scheduled departure. ``realtime`` is True for propagated-only
        and trip-delay-only stops too -- a propagated delay IS realtime
        information, and every row of a realtime-only trip is realtime.

        A realtime-only trip -- NEW ("an extra trip unrelated to
        any existing trips"; ADDED, deprecated, is read the same way) or a
        REPLACEMENT, for which "the original schedule from the GTFS static
        isn't used for the replaced instance" -- is shown by its updates
        alone: one row per call that has a stop and a time and is not
        SKIPPED, scheduled at its ``scheduled_time`` and predicted at its
        own time, else its scheduled time moved by its own delay (a NO_DATA
        call is scheduled only), with no propagation between calls. A
        replacement is the run it replaces on a new schedule: it hides that
        run (detours of it are not rebuilt), shows under its trip id, route
        and direction, takes its vehicle and, where its update gives none,
        its headsign; one naming no run that operates is dropped, as
        predictions for no run are. A cancellation or deletion of the run
        wins over its replacement, and any removal naming an extra trip's
        id removes it. An extra trip is its trip_id: the same one from two
        feeds is shown once, the last sent (one with no trip_id stands
        alone) -- except that, per the ADDED-to-DUPLICATED migration guide,
        an ADDED sharing its trip_id with a NEW trip or with a DUPLICATED's
        original or copy is ignored whatever the order. Its vehicle (a
        copy's too) is its own vehicle id's, else the one vehicle naming
        that trip id.

        A DUPLICATED copy ("a new trip that is the same as an existing
        scheduled trip except for service start date and time") is also an
        extra trip, under ``TripProperties.trip_id``: the original's calls,
        each keeping its offset from the original's first departure, moved
        so the copy starts at ``TripProperties.start_time`` on its
        ``start_date`` -- whether or not the original's service runs that
        day -- with the original's descriptors (headsign and short name
        may differ, from TripProperties; a copy with its own headsign
        drops the original's stop headsigns; no block or service), and its
        updates resolved
        against that schedule as a scheduled trip's are ("delay values are
        applied to this calculated schedule time"). A copy whose updates
        state ``scheduled_time`` states its own schedule and is those
        updates alone, as a NEW trip is. The original is untouched. A copy
        naming no run, or lacking any of
        TripProperties' trip_id, start_date and start_time, is not shown.

        Frequency-based repetitions (synthetic ``{trip_id}#{start_secs}``
        ids repeating a frequencies.txt trip) match RT via
        ``TripDescriptor.start_time``: a prediction or cancellation whose
        (trip_id, start_time) equals a repetition's (template id, start)
        applies to exactly that repetition. The matching is deliberately
        strict in both directions: a prediction/cancellation WITHOUT
        start_time never applies to repetitions (which repetition was meant
        is unknowable, and guessing — or applying it to all of them — would
        be wrong more often than not), and a start_time matching no
        exact_times=1 repetition applies to none of them. Headway-based
        (exact_times=0) service has no fixed schedule, and its start_time
        "may be arbitrary": a run at any start is the trip moved there,
        shown in place of the repetition whose headway slot holds it and
        predicted by its updates' times alone, with no delay reported, and
        detoured as any run is; a removal or replacement of it is one of that
        repetition (see :meth:`StaticIndex.slot_runs`). A plain
        (non-frequency) trip's start_time, when given, is its first
        departure, as GTFS-RT requires; any other value names no run.

        ``TripDescriptor.start_date`` picks the SERVICE DAY instance the
        start_time rules then apply within (see :func:`_dated`):
        a dated prediction or cancellation affects only the instance whose
        service day it names — an early-posted "trip X canceled tomorrow"
        never cancels today's departure — while a date-less one affects
        only the run it means as of its own feed's timestamp (never another
        feed's): the run
        under way, else the nearest up to today, and none for a frequency
        trip or one longer than a day, which the spec requires to carry a date
        (see :meth:`StaticIndex.current_service_dates`), so a board for
        tomorrow morning never moves today's update onto tomorrow's run.
        An update without a trip_id names the one non-frequency trip its
        route_id, direction_id, start_time (the first departure) and
        start_date resolve to, and none if any is missing or several match
        (see :meth:`StaticIndex.alternative_trip_ids`).

        A CANCELED run stays on the board at its scheduled time, flagged
        ``canceled`` with no prediction and no vehicle, so riders see the
        cancellation; a DELETED run "must not be shown to users" and has no
        rows. Both win over predictions for the same run, and a deletion
        over a cancellation.

        ``with_vehicles`` attaches each row's live
        :class:`VehiclePosition` when one can be pinned down -- off by
        default because vehicle positions are a SEPARATE network fetch,
        and a board that shows no vehicles should not pay for one. A
        producer serving both entity types off one url is fetched once
        either way, so there the flag costs no extra request.

        ``with_alerts`` attaches the service alerts that apply to each row
        (:attr:`StopArrival.alerts`), matched against the row's run, which
        callers cannot see: its trip, start and service day, as well as its
        route, direction and stop. Off by default for the same reason: the
        alerts are another fetch, shared with any url that serves them too.
        """
        self._require_open()
        _require_bound(end, [query.limit for query in queries])
        start, end = _utc_window(start, end, grace)
        # A board that matches nothing is empty without a read; with only
        # such boards, nothing is fetched or read at all.
        all_stop_ids = sorted(
            {
                stop_id
                for query in queries
                if not _matches_nothing(query)
                for stop_id in query.stop_ids
            }
        )
        if not all_stop_ids or (end is not None and end < start):
            return [[] for _ in queries]
        # One memo per call: a bundled feed serving both TripUpdates and
        # VehiclePositions is downloaded and parsed once, not once per type;
        # one that failed is not retried for the next type either, when the
        # request would be sent the same way.
        rt_memo = _RtMemo()
        # Detours come from the TU-declaring feeds, NOT from whatever the
        # memo happens to hold: reading the memo made a vp-declaring feed
        # that also bundles trip_modifications contribute detours only when
        # with_vehicles was set, so a display flag changed the schedule.
        tu_messages = await self._fetch_entity_messages(
            EntityType.TRIP_UPDATES, rt_memo
        )
        vehicle_messages = (
            await self._fetch_entity_messages(EntityType.VEHICLE_POSITIONS, rt_memo)
            if with_vehicles
            else []
        )
        alert_messages = (
            await self._fetch_entity_messages(EntityType.SERVICE_ALERTS, rt_memo)
            if with_alerts
            else []
        )
        async with self._guard.reader():
            stops_by_id = self._snapshot.stops_by_id
            routes_by_id = self._snapshot.routes_by_id
            rt_stops, updates, vehicles, detours = await self._realtime_overlay(
                tu_messages,
                vehicle_messages,
                start,
                wanted_stops=all_stop_ids,
                window=(start - grace, end),
            )
            # A detour's stop realtime defines is defined only there.
            alerts = await self._alert_matcher(
                alert_messages, {**stops_by_id, **rt_stops}, routes_by_id, start
            )
            # Realtime moves exactly the runs TripUpdates address (a detoured
            # run is realtime's own trip, already built). They are read
            # whole, here, with the window applied to their scheduled times
            # -- so every row realtime can move is present from the first
            # pass, and the scan below only adds rows that sort at their
            # scheduled time.
            batch_stops, batch_routes, batch_headsigns = _pushdown(queries)
            addressed = [
                dep
                for dep in await self._index_read(
                    self._index.instance_departures,
                    await self._addressed_runs(updates),
                    batch_stops,
                    batch_routes,
                    batch_headsigns,
                )
                if dep.departure >= start - grace and _by_end(dep.departure, end)
            ]
            # Per query, the last instant a matching departure can occur
            # (None: never) bounds how far the scan reads: a scheduled one,
            # or one of a run a detour rebuilds as the scan reaches it.
            ceilings = [
                None
                if _matches_nothing(q)
                else _later(
                    await self._index_read(
                        self._index.departures_ceiling, *_filters(q)
                    ),
                    detours.ceiling(_BoardWant.of(q)),
                )
                for q in queries
            ]
            ceiling = max((c for c in ceilings if c is not None), default=None)
            memo = _PredictionMemo()
            boards: list[list[StopArrival] | None] = [None] * len(queries)
            scheduled: dict[_RowKey, ScheduledDeparture] = {
                _departure_key(dep): dep for dep in addressed
            }
            read_from = start - grace
            for horizon, final in _horizons(start, end, ceiling):
                pending = [i for i, board in enumerate(boards) if board is None]
                # Read only the new slice, only for boards still filling.
                if horizon >= read_from:
                    # The runs a detour hides are left out of the read.
                    skip = await detours.skips(read_from, horizon)
                    fresh = [
                        dep
                        for stops, routes, headsigns in _reads(
                            [queries[i] for i in pending]
                        )
                        for dep in await self._index_read(
                            self._index.upcoming_departures,
                            stops,
                            routes,
                            read_from,
                            horizon - read_from,
                            None,
                            headsigns=headsigns,
                            skip=skip,
                        )
                    ]
                    for dep in fresh:
                        scheduled.setdefault(_departure_key(dep), dep)
                    # The detoured runs this slice shows a board still
                    # filling, or whose scheduled rows it read: rebuilt
                    # now, if not yet.
                    await detours.cover(
                        read_from,
                        horizon,
                        [
                            _BoardWant.of(queries[i])
                            for i in pending
                            if not _matches_nothing(queries[i])
                        ],
                        (
                            (dep.source_trip_id, dep.service_date, dep.start_secs)
                            for dep in fresh
                        ),
                    )
                read_from = horizon
                arrivals = await self._merged_arrivals(
                    # Canonical order (run, then stop sequence): rows the
                    # sort key ties on keep this order, not the order the
                    # scan happened to read them in.
                    [scheduled[key] for key in sorted(scheduled)],
                    all_stop_ids,
                    start=start,
                    end=end,
                    updates=updates,
                    stops_by_id=stops_by_id,
                    rt_stops=rt_stops,
                    routes_by_id=routes_by_id,
                    vehicles=vehicles,
                    alerts=alerts,
                    memo=memo,
                )
                for i in pending:
                    board = _select_arrivals(arrivals, queries[i])
                    if (
                        final
                        or _past_ceiling(ceilings[i], horizon)
                        or _board_settles(
                            [_effective_departure(row, start) for row in board],
                            queries[i].limit,
                            horizon,
                        )
                    ):
                        boards[i] = board
                if all(board is not None for board in boards):
                    break
            return [board or [] for board in boards]

    async def _addressed_runs(self, updates: TripUpdates) -> list[_TripInstance]:
        """Return the runs TripUpdates predict, as the merge matches them.

        These are the only scheduled runs realtime can move (a detoured
        run is realtime's own trip), so they are read whole before any
        scan. Caller holds the reader guard.
        """
        return sorted(
            {
                instance
                for instance, _key in await self._index_read(
                    self._index.rt_instances, list(updates.trips)
                )
            }
        )

    async def _merged_arrivals(
        self,
        scheduled: list[ScheduledDeparture],
        all_stop_ids: list[str],
        *,
        start: datetime,
        end: datetime | None,
        updates: TripUpdates,
        stops_by_id: Mapping[str, Stop],
        rt_stops: Mapping[str, Stop],
        routes_by_id: Mapping[str, Route],
        vehicles: _Vehicles,
        alerts: _Alerts,
        memo: _PredictionMemo,
    ) -> list[StopArrival]:
        """Merge one horizon's board over ``all_stop_ids``, sorted.

        ``scheduled`` is every scheduled row read so far. Adds the realtime
        overlay and rows of realtime-only trips (detoured runs among them,
        in place of their schedule); rows whose effective departure is
        before ``start`` are dropped. Caller holds
        the reader guard and applies per-query filters and limits. Runs
        once per horizon of :meth:`get_arrivals`, with RT already fetched.
        """
        # A deleted run "must not be shown to users" at all, and a replaced
        # one's schedule "isn't used": its replacement's rows stand instead
        # -- as a detoured run's do, its schedule describing a route the
        # vehicle no longer takes. Keyed by run: a detour dated yesterday
        # must not hide today's run of the trip.
        hidden = updates.deleted_trips | updates.replaced_trips
        scheduled = [
            dep
            for dep in scheduled
            if _run_key((dep.source_trip_id, dep.start_secs), dep.service_date)
            not in hidden
        ]
        # Per-row RT matching: each scheduled row's run has exactly one
        # matched key (see _matched_realtime).
        resolved = await self._resolve_predictions(
            updates,
            {
                (dep.trip_id, dep.service_date): key
                for dep in scheduled
                if (
                    key := _run_key(
                        (dep.source_trip_id, dep.start_secs), dep.service_date
                    )
                )
                in updates.trips
            },
            memo,
        )

        arrivals: list[StopArrival] = []
        for dep in scheduled:
            # Shown as cancelled: no prediction, no vehicle.
            canceled = (
                _run_key((dep.source_trip_id, dep.start_secs), dep.service_date)
                in updates.canceled_trips
            )
            trip_rt = (
                None if canceled else resolved.get((dep.trip_id, dep.service_date))
            )
            prediction = None
            if trip_rt is not None:
                if dep.stop_sequence in trip_rt.skipped:
                    continue  # SKIPPED: the vehicle will not serve this stop
                prediction = trip_rt.predictions.get(dep.stop_sequence)
            arrivals.append(
                StopArrival(
                    stop_id=dep.stop_id,
                    stop=stops_by_id.get(dep.stop_id),
                    route_id=dep.route_id,
                    route=routes_by_id.get(dep.route_id),
                    trip_id=dep.trip_id,
                    service_id=dep.service_id,
                    headsign=dep.headsign,
                    scheduled_arrival=dep.arrival,
                    scheduled_departure=dep.departure,
                    predicted_arrival=prediction.arrival if prediction else None,
                    predicted_departure=prediction.departure if prediction else None,
                    delay_seconds=prediction.delay_seconds if prediction else None,
                    realtime=canceled or prediction is not None,
                    canceled=canceled,
                    vehicle_id=prediction.vehicle_id if prediction else None,
                    vehicle=None
                    if canceled
                    else _match_vehicle(
                        prediction.vehicle_id if prediction else None,
                        dep.source_trip_id,
                        dep.start_secs,
                        service_date=dep.service_date,
                        vehicles=vehicles,
                    ),
                    wheelchair_accessible=_wheelchair(
                        dep.wheelchair_accessible,
                        trip_rt.wheelchair_accessible if trip_rt else None,
                    ),
                    bikes_allowed=dep.bikes_allowed,
                    direction_id=dep.direction_id,
                    pickup_type=dep.pickup_type,
                    drop_off_type=dep.drop_off_type,
                    timepoint_exact=dep.timepoint_exact,
                    stop_headsign=dep.stop_headsign,
                    trip_short_name=dep.trip_short_name,
                    block_id=dep.block_id,
                    service_date=dep.service_date,
                    alerts=alerts.for_run(
                        _run_key(
                            (dep.source_trip_id, dep.start_secs), dep.service_date
                        ),
                        route_id=dep.route_id,
                        direction_id=dep.direction_id,
                        stop_ids=(dep.stop_id,),
                    ),
                )
            )
        arrivals.extend(
            _realtime_rows(
                updates.realtime_trips,
                set(all_stop_ids),
                end=end,
                # A stop realtime defines (a detour's) is defined only there.
                stops_by_id={**stops_by_id, **rt_stops},
                routes_by_id=routes_by_id,
                vehicles=vehicles,
                alerts=alerts,
            )
        )
        # The grace window admitted scheduled rows before `now` so their
        # predictions could attach; now only rows still ahead survive.
        arrivals = [
            arrival
            for arrival in arrivals
            if _effective_departure(arrival, start) >= start
        ]
        # Effective time alone ties frequently, so trip_id and stop_id break
        # ties -- and the scheduled times after them, since the same trip
        # can reach the same stop at the same effective instant on two
        # service days (tomorrow's run predicted early). Even those can tie
        # (yesterday's 24:00:00 is today's 00:00:00), and a stable sort then
        # keeps the order rows were appended in: scheduled rows in
        # ``scheduled``'s canonical order (earlier run first), then realtime-only
        # rows (replacements and NEW/ADDED trips in feed order, then
        # headway-based runs, detoured runs in run order, and copies). Every
        # part of that is fixed before the scan, so no tie depends on what
        # it read.
        arrivals.sort(key=lambda arrival: _board_order(arrival, start))
        return arrivals

    async def get_upcoming_trips(
        self,
        queries: Sequence[TripQuery],
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        grace: timedelta = timedelta(hours=1),
        with_vehicles: bool = False,
        with_alerts: bool = False,
    ) -> list[list[UpcomingTrip]]:
        """Upcoming departures from the origin on trips serving the destination.

        The parity query for Home Assistant's legacy ``gtfs`` integration:
        its sensor tracks "the next vehicle leaving stop A that will reach
        stop B", not merely the next departure at A. Wrong-direction trips
        are excluded — a return trip serves both stops too, but in reverse
        order. Each row also carries the legacy sensor's descriptive
        surface: trip wheelchair/bikes/direction flags, both ends'
        stop_time descriptors, and ``is_first``/``is_last`` — whether the
        departure is the first/last OF ITS SERVICE DAY for this stop pair
        (see :class:`~.models.UpcomingTrip`).

        Takes a batch of :class:`TripQuery` and returns one list per
        query, in order, from ONE realtime fetch -- several sensors polling
        different stop pairs cost one TripUpdates download, not one each.
        ``start``/``end``/``grace`` follow :meth:`get_arrivals` exactly,
        including the open-ended default: with ``end=None`` each query's
        result fills to its ``limit`` however far ahead the next journeys
        are, and ``end=None`` with a ``limit=None`` query raises
        ``ValueError``, as does a naive or unrepresentable ``start``/``end``,
        a ``start - grace`` before 0001-01-03 00:00 UTC, a ``start`` at or
        after 9999-12-01 00:00 UTC, or a negative ``grace``.
        Each query's ``limit`` caps its merged result,
        nearest effective origin departure first. A cancelled run is kept,
        flagged ``canceled`` at its scheduled departure, and counts toward
        the limit, as on boards; DELETED runs and SKIPPED stops are removed
        before the limit applies -- a skipped origin or skipped destination
        kills the row (the rider cannot board or alight there), while a
        skipped intermediate stop changes nothing. A realtime-only trip
        (NEW, ADDED, REPLACEMENT, DUPLICATED; see :meth:`get_arrivals`) is
        a journey
        from each call at the origin to the next call at the destination,
        in the order its updates give them, at their times (as on boards);
        it is neither ``is_first`` nor ``is_last``, is offered even
        between stops no scheduled trip links, and never boards where a
        copy's original allows no pickup or alights where it allows no
        drop-off. A replaced run's static schedule is not offered.

        A query with stop sets reads each origin-destination pair and
        merges them (see :class:`TripQuery`); ``is_first``/``is_last`` stay
        those of each journey's own pair. A query that matches nothing --
        an empty stop set, or ``limit=0`` -- is ``[]`` with no read, and
        leaves the rest of the batch as it was; with only such queries,
        nothing is fetched or read at all, as for a board in
        :meth:`get_arrivals`.

        Delay propagation follows :meth:`get_arrivals` exactly: an end with
        its own StopTimeUpdate is predicted at the events that update gives;
        an end without one takes the propagated or trip-level delay -- so
        one update before both ends predicts both. ``realtime`` is True
        whenever either end carries any RT-derived prediction, propagated
        ones included, for a cancelled run, and for every realtime-only
        trip; ``delay_seconds`` reports the origin's delay. A
        journey whose origin departure realtime does not predict is ordered
        and kept by the later of its scheduled departure and the origin's
        predicted arrival, as boards are.

        Frequency-based repetitions (synthetic ``{trip_id}#{start_secs}``
        ids) match RT via ``TripDescriptor.start_time`` exactly as in
        :meth:`get_arrivals`: aligned start_time applies to that one
        exact_times=1 repetition, a start in an exact_times=0 repetition's
        headway slot names a run shown in its place, and a missing or
        unmatched start_time applies to no repetition; a plain trip's
        start_time, when given, is its first departure (any other value
        names no run).
        ``TripDescriptor.start_date`` service-day matching also follows
        :meth:`get_arrivals` exactly: a dated update or cancellation
        affects only its named service day's instance, a date-less one
        only the trip's current run as of its own feed's timestamp (see
        :func:`_dated`), and one without a trip_id the unique trip its
        route, direction, start time and date name.

        ``with_vehicles`` attaches the live :class:`VehiclePosition` running
        each journey, exactly as :meth:`get_arrivals` does; ``vehicle_id``
        is filled from the realtime prediction either way. ``with_alerts``
        attaches the alerts that apply to each journey's run at its origin
        or destination, as :meth:`get_arrivals` does at a stop.
        """
        self._require_open()
        _require_bound(end, [query.limit for query in queries])
        start, end = _utc_window(start, end, grace)
        # A query that matches nothing is empty without a read; with only
        # such queries, nothing is fetched or read at all.
        asked = [not _trip_matches_nothing(query) for query in queries]
        if not any(asked) or (end is not None and end < start):
            return [[] for _ in queries]
        rt_memo = _RtMemo()
        tu_messages = await self._fetch_entity_messages(
            EntityType.TRIP_UPDATES, rt_memo
        )
        vehicle_messages = (
            await self._fetch_entity_messages(EntityType.VEHICLE_POSITIONS, rt_memo)
            if with_vehicles
            else []
        )
        alert_messages = (
            await self._fetch_entity_messages(EntityType.SERVICE_ALERTS, rt_memo)
            if with_alerts
            else []
        )
        # Detours apply to journeys as to boards: "the consumer should behave
        # as if the static GTFS would have been modified".
        async with self._guard.reader():
            routes_by_id = self._snapshot.routes_by_id
            stops_by_id = self._snapshot.stops_by_id
            rt_stops, updates, vehicles, detours = await self._realtime_overlay(
                tu_messages,
                vehicle_messages,
                start,
                wanted_stops={
                    stop_id
                    for query, wanted in zip(queries, asked, strict=True)
                    if wanted
                    for pair in _trip_pairs(query)
                    for stop_id in pair
                },
                window=(start - grace, end),
            )
            # A detour's stop realtime defines is defined only there.
            alerts = await self._alert_matcher(
                alert_messages, {**stops_by_id, **rt_stops}, routes_by_id, start
            )
            # As in get_arrivals: the runs realtime addresses are read whole
            # up front, so the scan only adds rows at their scheduled time.
            addressed = await self._addressed_runs(updates)
            memo = _PredictionMemo()
            results: list[list[UpcomingTrip]] = []
            for query, wanted in zip(queries, asked, strict=True):
                if not wanted:
                    results.append([])
                    continue
                pairs = _trip_pairs(query)
                found = [
                    await self._pair_trips(
                        origin,
                        destination,
                        query.limit,
                        start=start,
                        end=end,
                        grace=grace,
                        addressed=addressed,
                        updates=updates,
                        detours=detours,
                        stops_by_id=stops_by_id,
                        rt_stops=rt_stops,
                        routes_by_id=routes_by_id,
                        vehicles=vehicles,
                        alerts=alerts,
                        memo=memo,
                        keep_ties=len(pairs) > 1,
                    )
                    for origin, destination in pairs
                ]
                if len(found) == 1:
                    results.append(found[0])
                else:
                    results.append(_merged_pairs(found, query.limit, start))
            return results

    async def _pair_trips(
        self,
        origin_stop_id: str,
        destination_stop_id: str,
        limit: int | None,
        *,
        start: datetime,
        end: datetime | None,
        grace: timedelta,
        addressed: list[_TripInstance],
        updates: TripUpdates,
        detours: _Detours,
        stops_by_id: Mapping[str, Stop],
        rt_stops: Mapping[str, Stop],
        routes_by_id: Mapping[str, Route],
        vehicles: _Vehicles,
        alerts: _Alerts,
        memo: _PredictionMemo,
        keep_ties: bool = False,
    ) -> list[UpcomingTrip]:
        """One origin-destination pair's journeys, cut to ``limit``.

        The body of one :class:`TripQuery`'s read (see
        :meth:`get_upcoming_trips`); the caller holds the reader guard.
        ``keep_ties`` (a stop-set query's pair): the cut also keeps every
        row tied with the ``limit``-th's effective departure (see
        :func:`_pair_cut`).
        """
        rows: list[UpcomingTrip] = []
        # The last origin departure any journey between the pair can have
        # -- scheduled, or on a run a detour rebuilds as the scan reaches
        # it; None means none can ever occur, leaving one pass for journeys
        # on the other realtime-only trips.
        ceiling = _later(
            await self._index_read(
                self._index.journeys_ceiling, origin_stop_id, destination_stop_id
            ),
            detours.ceiling(_JourneyWant(origin_stop_id, destination_stop_id)),
        )
        scheduled: dict[_RowKey, ScheduledTrip] = {
            _journey_key(trip): trip
            for trip in await self._index_read(
                self._index.instance_trips,
                addressed,
                origin_stop_id,
                destination_stop_id,
            )
            if trip.departure >= start - grace and _by_end(trip.departure, end)
        }
        read_from = start - grace
        for horizon, final in _horizons(start, end, ceiling):
            # Read only the new slice of origin departures.
            if horizon >= read_from:
                fresh = await self._index_read(
                    self._index.upcoming_trips,
                    origin_stop_id,
                    destination_stop_id,
                    read_from,
                    horizon - read_from,
                    None,
                    skip=await detours.skips(read_from, horizon),
                )
                for trip in fresh:
                    scheduled.setdefault(_journey_key(trip), trip)
                # As in get_arrivals: the detoured runs boarding in this
                # slice, or whose scheduled journeys it read.
                await detours.cover(
                    read_from,
                    horizon,
                    [_JourneyWant(origin_stop_id, destination_stop_id)],
                    (
                        (trip.source_trip_id, trip.service_date, trip.start_secs)
                        for trip in fresh
                    ),
                )
            read_from = horizon
            rows = _pair_cut(
                await self._merged_trips(
                    # Canonical order, as in get_arrivals.
                    [scheduled[key] for key in sorted(scheduled)],
                    origin_stop_id,
                    destination_stop_id,
                    start=start,
                    end=end,
                    updates=updates,
                    stops_by_id=stops_by_id,
                    rt_stops=rt_stops,
                    routes_by_id=routes_by_id,
                    vehicles=vehicles,
                    alerts=alerts,
                    memo=memo,
                ),
                limit,
                start,
                keep_ties=keep_ties,
            )
            if final or _board_settles(
                [_effective_trip_departure(row, start) for row in rows],
                limit,
                horizon,
            ):
                break
        return rows

    async def _merged_trips(
        self,
        scheduled: list[ScheduledTrip],
        origin_stop_id: str,
        destination_stop_id: str,
        *,
        start: datetime,
        end: datetime | None,
        updates: TripUpdates,
        stops_by_id: Mapping[str, Stop],
        rt_stops: Mapping[str, Stop],
        routes_by_id: Mapping[str, Route],
        vehicles: _Vehicles,
        alerts: _Alerts,
        memo: _PredictionMemo,
    ) -> list[UpcomingTrip]:
        """Merge one horizon's journeys for one stop pair, sorted, unlimited.

        ``scheduled`` is every scheduled journey read so far, with its
        origin departure in ``[start - grace, end]``. Adds the realtime
        overlay, flags cancellations, removes deletions and skips, and
        drops rows whose effective origin departure is before ``start``.
        Caller holds the reader guard and applies the query's limit.
        """
        # Same per-run RT matching as get_arrivals: each run has exactly one
        # matched key (see _matched_realtime).
        resolved = await self._resolve_predictions(
            updates,
            {
                (trip.trip_id, trip.service_date): key
                for trip in scheduled
                if (
                    key := _run_key(
                        (trip.source_trip_id, trip.start_secs), trip.service_date
                    )
                )
                in updates.trips
            },
            memo,
        )
        hidden = updates.deleted_trips | updates.replaced_trips
        trips: list[UpcomingTrip] = _realtime_journeys(
            updates.realtime_trips,
            origin_stop_id,
            destination_stop_id,
            end=end,
            # A stop realtime defines (a detour's) is defined only there.
            stops_by_id={**stops_by_id, **rt_stops},
            routes_by_id=routes_by_id,
            vehicles=vehicles,
            alerts=alerts,
        )
        for trip in scheduled:
            key = _run_key((trip.source_trip_id, trip.start_secs), trip.service_date)
            if key in hidden:
                continue  # deleted ("must not be shown") or replaced
            # Shown as cancelled: no prediction, no vehicle.
            canceled = key in updates.canceled_trips
            trip_rt = (
                None if canceled else resolved.get((trip.trip_id, trip.service_date))
            )
            origin_pred = dest_pred = None
            if trip_rt is not None:
                if (
                    trip.origin_stop_sequence in trip_rt.skipped
                    or trip.destination_stop_sequence in trip_rt.skipped
                ):
                    continue  # SKIPPED boarding or alighting kills the journey
                origin_pred = trip_rt.predictions.get(trip.origin_stop_sequence)
                dest_pred = trip_rt.predictions.get(trip.destination_stop_sequence)
            vehicle_id = next(
                (
                    prediction.vehicle_id
                    for prediction in (origin_pred, dest_pred)
                    if prediction is not None and prediction.vehicle_id
                ),
                None,
            )
            trips.append(
                UpcomingTrip(
                    trip_id=trip.trip_id,
                    route_id=trip.route_id,
                    service_id=trip.service_id,
                    route=routes_by_id.get(trip.route_id),
                    headsign=trip.headsign,
                    origin_stop_id=trip.origin_stop_id,
                    origin_stop=stops_by_id.get(trip.origin_stop_id),
                    destination_stop_id=trip.destination_stop_id,
                    destination_stop=stops_by_id.get(trip.destination_stop_id),
                    scheduled_departure=trip.departure,
                    predicted_departure=origin_pred.departure if origin_pred else None,
                    origin_predicted_arrival=origin_pred.arrival
                    if origin_pred
                    else None,
                    scheduled_arrival=trip.arrival,
                    predicted_arrival=dest_pred.arrival if dest_pred else None,
                    delay_seconds=(origin_pred.delay_seconds if origin_pred else None),
                    realtime=canceled
                    or origin_pred is not None
                    or dest_pred is not None,
                    canceled=canceled,
                    vehicle_id=vehicle_id,
                    vehicle=None
                    if canceled
                    else _match_vehicle(
                        vehicle_id,
                        trip.source_trip_id,
                        trip.start_secs,
                        service_date=trip.service_date,
                        vehicles=vehicles,
                    ),
                    wheelchair_accessible=_wheelchair(
                        trip.wheelchair_accessible,
                        trip_rt.wheelchair_accessible if trip_rt else None,
                    ),
                    bikes_allowed=trip.bikes_allowed,
                    direction_id=trip.direction_id,
                    origin_pickup_type=trip.origin_pickup_type,
                    origin_drop_off_type=trip.origin_drop_off_type,
                    origin_timepoint_exact=trip.origin_timepoint_exact,
                    origin_stop_headsign=trip.origin_stop_headsign,
                    destination_pickup_type=trip.destination_pickup_type,
                    destination_drop_off_type=trip.destination_drop_off_type,
                    destination_timepoint_exact=trip.destination_timepoint_exact,
                    destination_stop_headsign=trip.destination_stop_headsign,
                    is_first=trip.is_first,
                    is_last=trip.is_last,
                    trip_short_name=trip.trip_short_name,
                    block_id=trip.block_id,
                    service_date=trip.service_date,
                    alerts=alerts.for_run(
                        key,
                        route_id=trip.route_id,
                        direction_id=trip.direction_id,
                        stop_ids=(trip.origin_stop_id, trip.destination_stop_id),
                    ),
                )
            )
        trips = [row for row in trips if _effective_trip_departure(row, start) >= start]
        # Sort key matching get_arrivals: origin predictions can reorder
        # rows relative to the scheduled ordering, and trip_id and the
        # scheduled times break effective-departure ties (the same trip on
        # two service days included); rows tied on all of them keep
        # ``scheduled``'s canonical order (earlier run first).
        trips.sort(
            key=lambda row: (
                _effective_trip_departure(row, start),
                row.trip_id,
                row.scheduled_departure or start,
                row.scheduled_arrival or start,
            )
        )
        return trips

    async def get_vehicles(self, zone: Circle | None = None) -> list[VehiclePosition]:
        """Live vehicle positions across the feed's VP-capable RT sources.

        Vehicle (and alert) trip references keep the producer's PLAIN trip
        ids — a display-only association resolved against the retained
        original trip rows, with no per-repetition matching for
        frequency-based trips.

        With ``zone``, only vehicles inside the circle are returned, as in
        :meth:`GbfsFeedHandle.get_vehicles`.
        """
        self._require_open()
        messages = await self._fetch_entity_messages(EntityType.VEHICLE_POSITIONS)
        async with self._guard.reader():
            routes_by_id = self._snapshot.routes_by_id
            stops_by_id = self._snapshot.stops_by_id
            vehicles = [
                vehicle
                for feed in await self._vehicles_from(
                    messages, stops_by_id, routes_by_id
                )
                for vehicle in feed
            ]
        if zone is None:
            return vehicles
        return [
            vehicle
            for vehicle in vehicles
            if vehicle.latitude is not None
            and vehicle.longitude is not None
            and in_circle(zone, vehicle.latitude, vehicle.longitude)
        ]

    async def _alert_matcher(
        self,
        messages: Sequence[gtfs_realtime_pb2.FeedMessage],
        stops_by_id: Mapping[str, Stop],
        routes_by_id: Mapping[str, Route],
        start: datetime,
    ) -> _Alerts:
        """Parse each message's alerts into a matcher for a query's rows.

        An alert's trip names its run as a TripUpdate's does: one without
        trip_id resolves to its trip (:func:`_resolved`), and a plain trip
        named without a start date means the run its trip_id alone names
        at its own feed's time (:meth:`StaticIndex.current_service_dates`),
        or none. No messages, no alerts: the query did not ask. Caller
        holds the reader guard.
        """
        parsed = [
            (alert, _realtime_now(feed_timestamp(message), start))
            for message in messages
            for alert in alerts_from_message(message)
        ]
        if not parsed:
            return _Alerts()
        runs = await self._index_read(
            self._index.alternative_trip_ids,
            [ref for alert, _ in parsed for ref in _run_refs(alert)],
        )
        resolved = [(_resolved(alert, runs), now) for alert, now in parsed]
        trips = [
            (selector.trip, now)
            for alert, now in resolved
            for selector in alert.informed_entities
            if selector.trip is not None and selector.trip.trip_id is not None
        ]
        named = sorted(
            {
                trip.trip_id
                for trip, _ in trips
                if trip.trip_id is not None
                and (trip.start_time is not None or trip.start_date is None)
            }
        )
        plain_starts = (
            await self._index_read(self._index.plain_trip_starts, named)
            if named
            else {}
        )
        dateless: dict[datetime, set[str]] = {}
        for trip, now in trips:
            if trip.start_date is None and trip.trip_id in plain_starts:
                dateless.setdefault(now, set()).add(trip.trip_id)
        current = {
            now: await self._index_read(
                self._index.current_service_dates, sorted(ids), now
            )
            for now, ids in dateless.items()
        }
        bound = [
            _bound(alert, plain_starts, current.get(now, {})) for alert, now in resolved
        ]
        # A run of a repeating trip is the repetition whose slot holds the
        # start it is named by, as for every descriptor.
        slots = await self._index_read(
            self._index.slot_starts,
            [
                (ref.trip_id, ref.start_date, whole_seconds(ref.start_time))
                for alert in bound
                for selector in alert.informed_entities
                if (ref := selector.trip) is not None
                and ref.trip_id is not None
                and ref.start_time is not None
            ],
        )
        matched = [_slotted(alert, slots) for alert in bound]
        return _Alerts(
            alerts=list(zip((alert for alert, _ in parsed), matched, strict=True)),
            routes_by_id=routes_by_id,
            stops_by_id=stops_by_id,
            sole_agency_id=self._agencies[0].id if len(self._agencies) == 1 else None,
            plain_starts=plain_starts,
        )

    async def _vehicles_from(
        self,
        messages: Sequence[gtfs_realtime_pb2.FeedMessage],
        stops_by_id: Mapping[str, Stop],
        routes_by_id: Mapping[str, Route],
    ) -> list[list[VehiclePosition]]:
        """Parse each message's VehiclePositions, resolving trips' routes.

        One list per message, in order. Caller holds the reader guard. Only
        trips the messages name are looked up, so an empty message list
        costs no index read.
        """
        if not messages:
            return []
        trip_ids = sorted(
            {
                entity.vehicle.trip.trip_id
                for message in messages
                for entity in message.entity
                if entity.HasField("vehicle") and entity.vehicle.trip.trip_id
            }
        )
        trip_routes = await self._index_read(self._index.routes_for_trips, trip_ids)
        return [
            vehicles_from_message(
                message,
                routes_by_id=routes_by_id,
                stops_by_id=stops_by_id,
                trip_routes=trip_routes,
            )
            for message in messages
        ]

    async def _detoured_runs(
        self,
        updates: TripUpdates,
        owners: _Owners,
        *,
        rt_stops: Mapping[str, Stop],
        stops_by_id: Mapping[str, Stop],
        wanted_stops: Collection[str] | None,
        window: tuple[datetime, datetime | None] | None,
    ) -> tuple[dict[TripUpdateKey, RealtimeTrip | None], list[_Family]]:
        """Return the detoured runs built up front, and what selects the rest.

        A run is rebuilt by the entity it belongs to (see :class:`_Owners`)
        where the trip's service runs that day, and shown in place of its
        schedule (:func:`_detoured_run`). A run realtime cancels, deletes
        or replaces is not rebuilt: it does not operate as scheduled, and
        its removal or replacement stands. A detour can route a trip
        through a stop it never served, so with ``wanted_stops`` the trips
        rebuilt are those calling at one or naming one as a replacement
        stop. With ``window``, a rebuilt run with no scheduled time in it
        (:func:`_run_reaches`) shows no call -- but it still stands in
        place of its schedule, so a call the detour removed never shows
        either, wherever the window ends.

        Built here, each from its own day's schedule, are the runs
        TripUpdates address, their predictions moving from
        ``updates.trips`` onto them (None where the detour changes
        nothing). Every other run is left to the returned families -- each
        trip an entity names, and where its runs can call, read from its
        schedule, with nothing rebuilt (see :class:`_Family`) -- rebuilt
        only as a query reaches it (see :class:`_Detours`), however many
        trips and days the message names. Caller holds the reader guard.
        """
        source_ids = sorted(owners.by_trip)
        if not source_ids:
            return {}, []
        if wanted_stops is not None:
            relevant = await self._index_read(
                self._index.trips_serving, source_ids, sorted(wanted_stops)
            )
            # Each entity's replacement stops, read once (see _claim), then
            # its trips: never trips times modifications.
            relevant |= {
                source_id
                for claim in owners.claims
                if not claim.stops.isdisjoint(wanted_stops)
                for source_id in claim.trip_ids
            }
            source_ids = sorted(relevant)
        frequency = await self._index_read(self._index.frequency_templates, source_ids)
        plain_starts = await self._index_read(self._index.plain_trip_starts, source_ids)
        references = {
            instance.source_trip_id: instance
            for instance in await self._index_read(
                self._index.reference_calls,
                [
                    source
                    if source not in frequency
                    else repetition_trip_id(source, _reference_start(frequency[source]))
                    for source in source_ids
                ],
            )
        }
        last_dates = await self._index_read(
            self._index.last_service_dates,
            {instance.service_id for instance in references.values()},
        )
        placements = _PlacementCache(rt_stops, stops_by_id)
        trips = {source: _trip(reference) for source, reference in references.items()}
        families = [
            family
            for source, reference in sorted(references.items())
            for claim in owners.by_trip[source]
            if (
                family := _family(
                    claim,
                    source,
                    template=frequency.get(source),
                    first=plain_starts.get(source),
                    reference=reference,
                    trip=trips[source],
                    last_service=last_dates.get(reference.service_id),
                    placements=placements,
                )
            )
            is not None
        ]
        removed = (
            updates.canceled_trips | updates.deleted_trips | updates.replaced_trips
        )
        # A run TripUpdates address carries its predictions onto its
        # rebuild: built now, by the entity it belongs to.
        addressed: dict[TripUpdateKey, _Claim] = {}
        for key in updates.trips:
            source, day, start = key
            if day is None or source not in references or key in removed:
                continue
            named, slot = _run_slot(
                frequency.get(source), plain_starts.get(source), start
            )
            claim = owners.owner(source, day, slot) if named else None
            if claim is not None:
                addressed[key] = claim
        no_update = TripUpdateEntry(
            stop_updates=(), delay_seconds=None, vehicle_id=None
        )
        built: dict[TripUpdateKey, RealtimeTrip | None] = {}
        for instance in await self._index_read(
            self._index.instance_trip_calls,
            sorted(
                {
                    (
                        source if start is None else repetition_trip_id(source, start),
                        day,
                    )
                    for source, day, start in addressed
                    if day is not None
                }
            ),
        ):
            # Exactly the runs asked for, each the one its key names: an
            # exact_times=0 run's update, which names a start in a slot, is
            # already its slot's run (see _matched_realtime).
            key = (instance.source_trip_id, instance.service_date, instance.start_secs)
            claim = addressed[key]
            calls = _modified_calls(
                instance, claim.on(instance.calls), rt_stops, stops_by_id
            )
            if calls == instance.calls:
                built[key] = None
                continue
            if not _run_reaches(calls, window):
                # Outside the window: none of its calls show, but the
                # detour still replaces its schedule (see above).
                calls = []
            built[key] = _detoured_run(
                instance, calls, updates.trips.pop(key, no_update)
            )
        return built, families

    async def get_scheduled_departures(
        self,
        queries: Sequence[ArrivalsQuery],
        *,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[list[StopArrival]]:
        """Scheduled departures for each query, schedule only -- no network.

        The schedule-only twin of :meth:`get_arrivals`: same
        :class:`ArrivalsQuery` batch, same ``start``/``end``/``limit``
        rules (open-ended by default, ``ValueError`` for ``end=None`` with
        a ``limit=None`` query, a naive ``start``/``end`` or a ``start``
        before 0001-01-03 00:00 UTC or at or after 9999-12-01 00:00 UTC;
        ``end < start`` gives empty boards), but no
        realtime overlay and no ``grace``. It never makes a network request,
        so a calendar view or a config flow keeps working when a producer's
        realtime endpoint is down or its API key has lapsed. For "every
        departure in a date range", pass ``end`` and ``limit=None``.

        Rows come back ``realtime=False`` with no predictions and no
        vehicle, sorted by scheduled departure -- in exactly the order, and
        cut by exactly the limit, :meth:`get_arrivals` would give them with
        no realtime. Without predictions the
        schedule order is final, so an open-ended board settles as soon as
        it is full inside the slice read so far.
        """
        self._require_open()
        _require_bound(end, [query.limit for query in queries])
        start, end = _utc_window(start, end)
        # A board that matches nothing is empty without a read; with only
        # such boards, nothing is fetched or read at all.
        all_stop_ids = sorted(
            {
                stop_id
                for query in queries
                if not _matches_nothing(query)
                for stop_id in query.stop_ids
            }
        )
        if not all_stop_ids or (end is not None and end < start):
            return [[] for _ in queries]
        async with self._guard.reader():
            stops_by_id = self._snapshot.stops_by_id
            routes_by_id = self._snapshot.routes_by_id
            ceilings = [
                None
                if _matches_nothing(q)
                else await self._index_read(
                    self._index.departures_ceiling, *_filters(q)
                )
                for q in queries
            ]
            ceiling = max((c for c in ceilings if c is not None), default=None)
            boards: list[list[StopArrival] | None] = [None] * len(queries)
            scheduled: dict[_RowKey, StopArrival] = {}
            read_from = start
            for horizon, final in _horizons(start, end, ceiling):
                pending = [i for i, board in enumerate(boards) if board is None]
                for dep in [
                    dep
                    for stops, routes, headsigns in _reads(
                        [queries[i] for i in pending]
                    )
                    for dep in await self._index_read(
                        self._index.upcoming_departures,
                        stops,
                        routes,
                        read_from,
                        horizon - read_from,
                        None,
                        headsigns=headsigns,
                    )
                ]:
                    key = _departure_key(dep)
                    if key not in scheduled:
                        scheduled[key] = _scheduled_row(dep, stops_by_id, routes_by_id)
                read_from = horizon
                # get_arrivals' order exactly (see _board_order), from the
                # same canonical order, so slice boundaries never change
                # which rows a limit keeps, nor do the twins ever differ.
                rows = sorted(
                    (scheduled[key] for key in sorted(scheduled)),
                    key=lambda row: _board_order(row, start),
                )
                for i in pending:
                    board = _select_arrivals(rows, queries[i])
                    if (
                        final
                        or _past_ceiling(ceilings[i], horizon)
                        or _board_settles(
                            [_effective_departure(row, start) for row in board],
                            queries[i].limit,
                            horizon,
                        )
                    ):
                        boards[i] = board
                if all(board is not None for board in boards):
                    break
            return [board or [] for board in boards]

    async def get_services_on(self, service_date: date) -> set[str]:
        """Service ids running on a GTFS service date.

        Pairs with ``StopArrival.service_id``/``UpcomingTrip.service_id``:
        those say which calendar a departure belongs to, this says whether
        that calendar runs on a given day -- so "does this trip run next
        Tuesday" is answerable without a second arrivals query.

        calendar_dates exceptions are applied over calendar.txt, with
        removals winning when a producer lists both types for one date.
        The date is a GTFS SERVICE date, which for a past-midnight
        departure is the day the service STARTED, not the clock day it
        lands on.
        """
        self._require_open()
        async with self._guard.reader():
            return await self._index_read(self._index.active_service_ids, service_date)

    async def get_alerts(
        self,
        *,
        stop_ids: Sequence[str] | None = None,
        route_ids: Sequence[str] | None = None,
    ) -> list[ServiceAlert]:
        """Service alerts across the feed's SA-capable RT sources.

        Each alert keeps its selectors as sent (see
        :class:`~.models.ServiceAlert`): :meth:`ServiceAlert.applies_to`
        says what it applies to, trip ids being the producer's plain ones.

        With ``stop_ids`` or ``route_ids``, only the alerts for a board
        showing them, as an :class:`~.models.ArrivalsQuery` board would.
        The board shows each call at its stops (of the given routes, when
        there are any): every scheduled one, and, from the handle's
        TripUpdates, every call of a trip realtime adds or rebuilds (NEW,
        ADDED and REPLACEMENT trips, DUPLICATED copies, runs a
        TripModifications detour rebuilds), read as :meth:`get_arrivals`
        reads them. Each is a route -- its type, its agency (its
        ``agency_id``, else the feed's sole agency) and the call's
        direction -- at the stop, and at the stop's parent station (a stop
        only realtime defines included). An alert applies when one of its
        selectors matches one such call in full: a route, direction and
        stop it names together must meet in one call the board shows.
        Without ``route_ids``, an alert naming only a stop, only the
        agency, or both, applies at each given stop, one no route serves
        too. With ``route_ids``, an alert naming only a given stop
        applies, and a given route with no call at the stops keeps its
        route-wide alerts (naming its route, type or agency, no direction)
        but none naming a stop. Without ``stop_ids`` no stop is shown: the
        routes' calls anywhere, so an alert naming a stop doesn't apply;
        give the board's stops to see those. A trip selector never applies
        to a board; row alerts carry those. An empty ``stop_ids`` or
        ``route_ids`` asks for nothing, as an empty filter does in
        :class:`~.models.ArrivalsQuery`: ``[]``, whatever the other is,
        with no request.

        Alerts are fetched first, and a board's TripUpdates only when an
        alert is held: with none, the answer is ``[]`` and TripUpdates
        cost no request. A TripUpdates source that fails is recorded and
        raises, or with ``skip_failed_realtime`` is left out (see
        :attr:`realtime_errors`), as in a query: the board is then what the
        rest shows.

        The one-board form of :meth:`get_board_alerts`, which answers
        several boards from one fetch.
        """
        self._require_open()
        [alerts] = await self._board_alerts([AlertsQuery(stop_ids, route_ids)])
        return alerts

    async def get_board_alerts(
        self, queries: Sequence[AlertsQuery]
    ) -> list[list[ServiceAlert]]:
        """Each board's service alerts, as :meth:`get_alerts` gives them.

        One list per query, in order, each what
        ``get_alerts(stop_ids=query.stop_ids, route_ids=query.route_ids)``
        would give -- an :class:`~.models.AlertsQuery` with neither filter
        is the whole feed's alerts, and one with an empty filter is ``[]``
        -- from one fetch of the alerts sources and, when a board with a
        filter holds an alert, one of the TripUpdates (each fetch shared by
        a source bundling both), the boards read from one dataset. A batch
        asking for nothing (no query, or only empty boards) sends no
        request.
        """
        self._require_open()
        return await self._board_alerts(queries)

    async def _board_alerts(
        self, queries: Sequence[AlertsQuery]
    ) -> list[list[ServiceAlert]]:
        """:meth:`get_board_alerts`, the one path :meth:`get_alerts` takes too."""
        boards = [
            (
                None
                if query.stop_ids is None
                else tuple(dict.fromkeys(query.stop_ids)),
                None
                if query.route_ids is None
                else tuple(dict.fromkeys(query.route_ids)),
            )
            for query in queries
        ]
        # An empty filter shows nothing: such a board asks for no alert.
        asked = [() not in board for board in boards]
        if EntityType.SERVICE_ALERTS not in self._realtime_errors or not any(asked):
            # No source of alerts, or nothing asked: nothing worth reading.
            return [[] for _ in boards]
        # One memo for the call, as a board's: a feed bundling TripUpdates
        # and alerts is fetched once.
        rt_memo = _RtMemo()
        messages = await self._fetch_entity_messages(EntityType.SERVICE_ALERTS, rt_memo)
        alerts: list[ServiceAlert] = []
        for message in messages:
            alerts.extend(alerts_from_message(message))
        # Each distinct board with a filter, once.
        scoped = list(
            dict.fromkeys(
                board
                for board, wanted in zip(boards, asked, strict=True)
                if wanted and board != (None, None)
            )
        )
        covered: dict[tuple[tuple[str, ...] | None, ...], list[ServiceAlert]] = {}
        if alerts and scoped:
            # Only with an alert to filter is a board's scope (TripUpdates,
            # a realtime overlay and index reads) worth building.
            tu_messages = await self._fetch_entity_messages(
                EntityType.TRIP_UPDATES, rt_memo
            )
            scopes = await self._board_scopes(scoped, tu_messages)
            for board, scope in zip(scoped, scopes, strict=True):
                covered[board] = [alert for alert in alerts if scope.covers(alert)]
        return [
            []
            if not wanted
            else list(alerts)
            if board == (None, None)
            else list(covered.get(board, ()))
            for board, wanted in zip(boards, asked, strict=True)
        ]

    async def _board_scopes(
        self,
        boards: Sequence[tuple[tuple[str, ...] | None, tuple[str, ...] | None]],
        tu_messages: Sequence[gtfs_realtime_pb2.FeedMessage] = (),
    ) -> list[_BoardScope]:
        """Describe what each board shows, call by call, for :meth:`get_alerts`.

        Each board is ``(stop_ids, route_ids)``: ``stop_ids`` None or naming
        a stop, ``route_ids`` None or naming a route, not both None. Each
        call at the stops (of the given routes) is an
        entry at its stop and one at the stop's parent station, with the
        call's route facts and direction: the schedule's calls, and those
        of the trips ``tu_messages`` add or rebuild, read as a board reads
        them (see :meth:`_realtime_overlay`; their stops' parents through
        the stops realtime defines too, as row alerts are matched).
        Without ``route_ids``, each place (each stop and its parent) has
        an entry with the sole agency and no route, for stop and agency
        alerts. With ``route_ids``, each place has an entry with nothing
        but the place, for an alert naming only it, and a given route with
        no call is an entry with no direction and no place. Without
        ``stop_ids`` the routes' calls run anywhere, at place None.

        Every board is read under one reader guard, from one dataset, and
        realtime once, for the stops of every board, as a
        :meth:`get_arrivals` batch reads it: a detour is rebuilt where it
        can reach any of them, and each board keeps the calls at its own.

        The board read is one starting now: a feed with no header timestamp
        has its date-less trip references (a REPLACEMENT without a
        ``start_date``, say) resolved as of now (see :func:`_realtime_now`),
        where a :meth:`get_arrivals` board starting earlier resolves them as
        of its start, so such a board may show a run, and the alerts its
        rows carry, that this scope doesn't.
        """
        board_calls: list[set[tuple[str | None, str | None, int | None]]] = []
        async with self._guard.reader():
            snapshot = self._snapshot
            for stop_ids, route_ids in boards:
                calls: set[tuple[str | None, str | None, int | None]] = set()
                calls.update(
                    await self._index_read(
                        self._index.route_calls, stop_ids=stop_ids, route_ids=route_ids
                    )
                )
                board_calls.append(calls)
            rt_stops: Mapping[str, Stop] = {}
            if tu_messages:
                # As an open-ended board reads realtime from now, but every
                # run a detour rebuilds: the schedule's calls are read for
                # every day too. One read for every board: a board without
                # stops wants every one.
                every_stop = (
                    None
                    if any(stop_ids is None for stop_ids, _routes in boards)
                    else {
                        stop_id
                        for stop_ids, _routes in boards
                        for stop_id in stop_ids or ()
                    }
                )
                rt_stops, updates, _vehicles, detours = await self._realtime_overlay(
                    tu_messages,
                    (),
                    datetime.now(UTC),
                    wanted_stops=every_stop,
                    window=None,
                )
                # Where every detoured run calls: a repeating trip's runs
                # each stood for by one with the same calls.
                detoured = [*updates.realtime_trips, *await detours.every_run()]
                for (stop_ids, route_ids), calls in zip(
                    boards, board_calls, strict=True
                ):
                    wanted = None if stop_ids is None else set(stop_ids)
                    for trip in detoured:
                        if route_ids is not None and trip.route_id not in route_ids:
                            continue
                        calls.update(
                            (
                                None if wanted is None else call.stop_id,
                                trip.route_id,
                                trip.direction_id,
                            )
                            for call in trip.calls
                            if wanted is None or call.stop_id in wanted
                        )
        # A stop only realtime defines has its parent station from there.
        stops_by_id = {**snapshot.stops_by_id, **rt_stops}
        agencies = snapshot.agencies
        sole = agencies[0].id if len(agencies) == 1 else None
        return [
            _board_scope(
                snapshot,
                stops_by_id,
                sole,
                stop_ids=stop_ids,
                route_ids=route_ids,
                calls=calls,
            )
            for (stop_ids, route_ids), calls in zip(boards, board_calls, strict=True)
        ]

    async def refresh_static(self, *, check_listing: bool = False) -> bool:
        """Re-check the dataset's identity; rebuild the index only on change.

        Catalog handles re-fetch the feed and compare dataset IDs; direct
        handles re-probe the URL for a strong ETag, then revalidate with a
        conditional GET (re-downloading and hashing only when the server
        offers no validators or the dataset changed); public-catalog
        handles do the same with ``urls.latest``. No handle re-reads its
        realtime siblings: create a new handle to pick up added or removed
        realtime feeds. Returns True if the index was rebuilt.
        Stale-while-revalidate: the old index keeps serving until the new
        one is ready, then swaps.

        ``check_listing=True`` also asks whether the feed is still listed,
        and raises when the listing's answer is a lasting one. A
        public-catalog handle first reads the export's listing (as
        :attr:`MobilityFeedsClient.public_catalog` holds it, revalidated
        once stale): a feed no longer listed raises
        :class:`MobilityDatabaseNotFoundError`, one listed as GBFS or GTFS
        Realtime :class:`WrongFeedTypeError`, and one listed without a
        hosted copy :class:`StaticDataUnavailableError`, each before the
        hosted copy is asked; a hosted copy listed at a new ``urls.latest``
        is revalidated there, from then on. An export that can't be read
        raises its own passing error instead -- :class:`SourceConnectionError`,
        :class:`SourceAuthenticationError` or
        :class:`PublicCatalogParseError` -- and the hosted copy isn't asked
        either. The listing read is the client's public catalog's, shared
        with its other callers, so a :meth:`close` doesn't abort an export
        download under way: it ends with its answer or the request timeout,
        and the refresh then returns False, sending nothing more. A
        catalog-API handle re-reads
        its catalog record on every refresh anyway (a feed gone raises
        :class:`MobilityDatabaseNotFoundError`); with the flag, a record
        without a hosted dataset raises :class:`StaticDataUnavailableError`,
        as opening it would, where it is otherwise no change. A direct-URL
        handle has no listing: the flag changes nothing. The default,
        False, refreshes as 0.10.0 did.

        A :meth:`close` before the new index is published makes the
        refresh return False, publishing nothing: it stops before any
        request when the handle is already closed, else at once in a body
        read waiting on the source (the close aborts it, from any thread),
        before the transfer's next read, or at the build's next checkpoint,
        and no library error after the close (a source's answer, the client
        closed after the handle) is raised. A request still waiting for its
        response ends with the answer or the request timeout, then returns
        False. A close landing after the publish leaves the result
        standing: the refresh returns True, and the new index is the one
        the close released. A purge of the feed's cache meanwhile, on an
        open handle, raises :class:`StaticDataInterruptedError` at the
        transfer's next read or the build's next checkpoint (a read waiting
        on a stalled source first ends with data, or raises
        :class:`SourceConnectionError` at the client's read timeout).

        Safe to call concurrently with queries and with itself. Queries
        keep running against the old index while a new dataset downloads
        and builds; the swap waits for in-flight queries to finish and
        parks new ones only for the swap-and-close itself. Overlapping
        refresh calls run back to back; the second re-checks the catalog
        and finds nothing new.
        """
        if self._closed:
            return False
        async with self._refresh_lock:
            if self._closing.is_set():
                # Closed while an earlier refresh held the lock: no request
                # goes out for a handle (and perhaps a client) now closed.
                return False
            try:
                if self._direct is not None:
                    if check_listing and self._direct.cache_key is not None:
                        # A public-catalog handle: its feed id is the key.
                        await self._check_public_listing(self._direct.cache_key)
                        if self._closing.is_set():
                            return False  # closed while the listing was read
                    return await self._refresh_static_direct(self._direct)
                return await self._refresh_static_catalog(check_listing)
            except MobilityDatabaseError:
                # Closed meanwhile: whatever failed since (the stopped
                # build, a source's answer, the client closed after the
                # handle) is no longer the caller's concern. A purge or an
                # outage on an open handle still raises.
                if self._closing.is_set():
                    return False
                raise

    async def refresh_realtime(self) -> Mapping[EntityType, MobilityFeedsError | None]:
        """Fetch every realtime layer now; return :attr:`realtime_errors`.

        Each layer in :attr:`realtime_layers` is fetched as a query would
        fetch it, through the handle's cache: a source still fresh costs no
        request, an expired one is revalidated, and a feed serving several
        layers is fetched once. Failures are handled as a query handles
        them (see ``skip_failed_realtime``): one that raises is recorded
        first and ends the refresh; any other is recorded and the rest are
        still fetched. For a connection check
        or a first refresh; :attr:`realtime_source_errors` maps a failure
        back to its source.

        A :meth:`close` stops it: no request goes out once the handle is
        closed, a request already out ends with its answer or the client's
        timeout (it is not aborted) and is then neither recorded nor
        raised. :attr:`realtime_source_errors` stays as it stood at the
        close, and the interrupted layer's :attr:`realtime_errors` entry --
        one this refresh had recorded a source of -- is rebuilt from its
        sources' records so the two agree; every layer it never fetched is
        left as it stood, so a refresh of a closed handle changes nothing.
        That mapping is returned. Like :meth:`refresh_static`, no library
        error after the close reaches the caller.
        """
        memo = _RtMemo()
        for entity_type in list(self._realtime_errors):
            await self._fetch_entity_messages(entity_type, memo, closing=self._closing)
        return self.realtime_errors

    async def _check_public_listing(self, feed_id: str) -> None:
        """Re-read the export's listing of ``feed_id``; follow a moved copy.

        Raises the listing's lasting errors (see :meth:`refresh_static`).
        """
        latest_url = await self._client.public_catalog._latest_url(feed_id)
        _require_http_url(latest_url, "hosted GTFS dataset URL")
        assert self._direct is not None
        if latest_url != self._direct.static_url:
            self._direct = _DirectUrls(
                static_url=latest_url, headers=None, cache_key=feed_id
            )

    async def _refresh_static_catalog(self, check_listing: bool) -> bool:
        """Catalog strategy: compare the latest dataset ID against ours.

        ``check_listing``: a record without a hosted dataset raises, as
        opening the feed would (see :meth:`_ensure_index`).
        """
        fresh = await self._client.catalog.get_gtfs_feed(self.static_feed_id)
        dataset = fresh.latest_dataset
        if dataset is None or not dataset.id or not dataset.hosted_url:
            # No hosted dataset to move to: a lasting answer only when the
            # listing is checked, else no change -- whatever dataset id the
            # record names.
            if check_listing:
                raise StaticDataUnavailableError(
                    "The feed has no hosted static dataset"
                )
            return False
        if dataset.id == self._index.dataset_id:
            return False
        loaded = await self._ensure_index(self._client, fresh, closing=self._closing)
        return await self._swap_index(loaded, fresh)

    async def _refresh_static_direct(self, direct: _DirectUrls) -> bool:
        """Direct strategy: a strong ETag stands in for the catalog compare.

        A HEAD-derived ``etag:`` id that matches the current index
        short-circuits with no download. Otherwise the download identifies
        the dataset -- its id may then match the current index after all,
        in which case the freshly acquired candidate is discarded and False
        is returned (the transfer was the unavoidable cost of
        identification).

        The GET is conditional on the served index's validators: a 304
        identifying them returns False with nothing downloaded. Only when
        the served index keeps none for this URL are those kept beside the
        cached index used (a 304 opens it, and its dataset is compared as
        above); ones for this URL that the request's Vary fields rule out
        make the GET unconditional.
        """
        probed = await self._probe_direct_dataset_id(self._client, direct)
        if probed is not None and probed == self._index.dataset_id:
            return False
        source = _StaticSource(
            url=direct.static_url,
            cache_key=self._feed_key,
            dataset_id=probed,
            timezone_name=None,
            headers=direct.headers,
            direct=True,
            revalidate=self._index.validators,
            caller_url=self._caller_urls,
        )
        try:
            loaded = await self._ensure_index_from_source(
                self._client, source, closing=self._closing
            )
        except _NotModifiedError as current:
            await self._keep_served_validators(current.validators)
            return False
        if loaded.index.dataset_id == self._index.dataset_id:
            # The same dataset again: what this response offered is what
            # the next refresh revalidates with.
            self._index.validators = loaded.index.validators
            await asyncio.to_thread(loaded.index.close)
            return False
        return await self._swap_index(loaded)

    async def _keep_served_validators(
        self, validators: DatasetValidators | None
    ) -> None:
        """Keep what a 304 made of the served index's validators.

        On the handle, as the 304 left them, and beside its cached index
        when that still holds the served dataset (see :func:`_replace_kept`):
        best effort, under the feed directory's ticket, as a cached open
        keeps them (see :func:`_keep_validators`). A purge meanwhile leaves
        nothing to keep them in; a cache that can't be reached or written
        leaves them on the handle only.
        """
        self._index.validators = validators
        root = self._client.cache_dir
        if root is None:
            return
        feed_dir = root / self._feed_key
        with suppress(DirectoryPurgedError, OSError):
            held = await asyncio.to_thread(ticket, root, feed_dir)
            await asyncio.to_thread(
                run,
                held,
                partial(
                    _replace_kept,
                    feed_dir / STATIC_DB_FILENAME,
                    self._index.dataset_id,
                    validators,
                ),
            )

    async def _swap_index(
        self, loaded: _Loaded, static_feed: GtfsFeed | None = None
    ) -> bool:
        """Publish the new index atomically, then close the old one.

        The new index's own reads need no exclusion, and the publish is a
        single assignment so no caller can observe mixed-dataset
        attributes; the old index closes with no reader inside. The catalog
        record travels with the index so a failure after this point can
        never leave ``static_dataset`` describing a dataset that is no
        longer the one being served.

        Returns False, closing the new index, when the handle was closed
        before the publish, and True once it is published, a close landing
        later included (that close releases the new index); a cancel while
        waiting for the swap closes it too. The check and the publish are
        one step against close()'s, from whatever thread it runs (see
        ``_publish_lock``): a close either comes first and is seen, or
        reads -- and releases -- the index published.
        """
        new_index, snapshot = loaded.index, loaded.snapshot
        published = False
        try:
            async with self._guard.writer():
                with self._publish_lock:
                    if self._closed:
                        # A fresh connection no query has used closes at
                        # once.
                        new_index.close()
                        return False
                    old_index = self._index
                    if static_feed is not None:
                        self._static_feed = static_feed
                    (
                        self._index,
                        self._snapshot,
                        self._stops,
                        self._routes,
                        self._agencies,
                        self._feed_info,
                        self._flex,
                    ) = (
                        new_index,
                        snapshot,
                        snapshot.stops,
                        snapshot.routes,
                        snapshot.agencies,
                        snapshot.feed_info,
                        snapshot.flex,
                    )
                    published = True
                await asyncio.to_thread(_serialized, self._read_lock, old_index.close)
        except asyncio.CancelledError:
            if not published:
                # Closed on the loop, as a cancel can't await: a fresh
                # connection no query has used closes at once.
                new_index.close()
            raise
        return True

    def stops_in(self, zone: Circle) -> list[Stop]:
        """Return stops within a circular zone (config-flow stop picker).

        In :attr:`stops`' order, each one :func:`in_circle` holds. Only the
        stops in the grid cells around the zone are measured (the grid is
        built with the snapshot, off the event loop); a zone holding a
        pole, or larger than the occupied cells, measures every stop.
        """
        return [stop for stop, _lat, _lon in self._located_in(zone)]

    def _located_in(self, zone: Circle) -> list[tuple[Stop, float, float]]:
        """Return the located stops in ``zone``, with their coordinates, in order."""
        snapshot = self._snapshot
        located = snapshot.located
        candidates = snapshot.grid.candidates(zone)
        pool = located if candidates is None else [located[i] for i in candidates]
        return [entry for entry in pool if in_circle(zone, entry[1], entry[2])]

    def locations_in(self, zone: Circle) -> list[FlexLocation]:
        """Return the GTFS-Flex zones overlapping a circular zone (a picker).

        A zone counts when any of its polygons shares a point with the
        circle -- the circle's centre inside it, or its boundary within the
        radius (see :func:`~.geo.polygon_overlaps_circle`).
        """
        return [
            location
            for location in self.flex_locations
            if any(polygon_overlaps_circle(part, zone) for part in location.polygons)
        ]

    async def get_on_demand_services(
        self,
        zone: Circle,
        *,
        route_ids: Sequence[str] | None = None,
        pickup: bool | None = None,
        drop_off: bool | None = None,
    ) -> list[OnDemandService]:
        """GTFS-Flex calls serving a circular zone -- schedule only, no network.

        A call serves the zone when its place does: a Flex zone overlapping
        it (:meth:`locations_in`), a stop group with a member stop in it,
        or a stop in it served within a pickup/drop-off window. One entry
        per call, whatever days its trip runs (``service_id`` says which;
        :meth:`get_services_on` resolves a date), narrowed to ``route_ids``
        when given (None: every route; empty: none, ``[]``; a bare string
        is a ``TypeError``; all as in :class:`ArrivalsQuery`). Sorted by
        route, trip and stop_sequence.

        A frequency-based trip's call is one entry too, however many times
        frequencies.txt repeats it: its ``frequencies`` say when, and
        :meth:`get_on_demand_windows` dates each repetition.

        ``pickup`` True keeps the calls a rider may be picked up at -- any
        ``pickup_type`` but ``NONE``, an unknown one (None) counting as
        allowing it -- and False those forbidding a pickup; ``drop_off``
        does the same by ``drop_off_type``. None, their default, filters
        nothing; any value but a bool or None is a ``TypeError``.
        """
        self._require_open()
        if isinstance(route_ids, str):
            raise TypeError("route_ids must be a sequence of ids, not a str")
        _require_flags(pickup=pickup, drop_off=drop_off)
        if route_ids is not None and not route_ids:
            return []  # no route asked for: no call, and no read
        async with self._guard.reader():
            return [
                service
                for service, _row in await self._on_demand_services(
                    zone, route_ids, pickup, drop_off
                )
            ]

    async def _on_demand_services(
        self,
        zone: Circle,
        route_ids: Sequence[str] | None,
        pickup: bool | None,
        drop_off: bool | None,
    ) -> list[tuple[OnDemandService, OnDemandRow]]:
        """:meth:`get_on_demand_services`, under a reader guard the caller holds.

        Each entry with the index row it is made from.
        """
        flex = self._flex
        locations = self.locations_in(zone)
        near = {stop.id for stop in self.stops_in(zone)}
        groups = [
            group
            for group in flex.location_groups
            if any(stop_id in near for stop_id in group.stop_ids)
        ]
        rows = await self._index_read(
            self._index.on_demand_rows,
            [location.id for location in locations],
            [group.id for group in groups],
            sorted(near),
        )
        routes = self._snapshot.routes_by_id
        stops = self._snapshot.stops_by_id
        wanted = None if route_ids is None else set(route_ids)
        # Each place the row names, whichever one matched.
        by_location = {location.id: location for location in flex.locations}
        by_group = {group.id: group for group in flex.location_groups}
        rules = {rule.id: rule for rule in flex.booking_rules}
        # A frequency trip's rows, made once per trip: every call of it
        # shares them.
        made: dict[str, tuple[Frequency, ...]] = {}

        def frequencies(row: OnDemandRow) -> tuple[Frequency, ...]:
            if row.repetitions is None:
                return ()
            if row.trip_id not in made:
                made[row.trip_id] = tuple(
                    Frequency(
                        start_time=gtfs_time_offset(frequency.start),
                        end_time=gtfs_time_offset(frequency.end),
                        headway_secs=frequency.headway,
                        exact_times=None
                        if frequency.exact_times is None
                        else frequency.exact_times == 1,
                    )
                    for frequency in row.repetitions.rows
                )
            return made[row.trip_id]

        services = [
            (
                OnDemandService(
                    trip_id=row.trip_id,
                    route_id=row.route_id,
                    route=routes.get(row.route_id),
                    service_id=row.service_id,
                    headsign=row.headsign,
                    stop_headsign=row.stop_headsign,
                    stop_sequence=row.stop_sequence,
                    start_pickup_drop_off_window=gtfs_time_offset(
                        row.start_window_secs
                    ),
                    end_pickup_drop_off_window=gtfs_time_offset(row.end_window_secs),
                    location_id=row.location_id,
                    location=by_location.get(row.location_id or ""),
                    location_group_id=row.location_group_id,
                    location_group=by_group.get(row.location_group_id or ""),
                    stop_id=row.stop_id,
                    stop=stops.get(row.stop_id or ""),
                    pickup_type=row.pickup_type,
                    drop_off_type=row.drop_off_type,
                    pickup_booking_rule_id=row.pickup_booking_rule_id,
                    pickup_booking_rule=rules.get(row.pickup_booking_rule_id or ""),
                    drop_off_booking_rule_id=row.drop_off_booking_rule_id,
                    drop_off_booking_rule=rules.get(row.drop_off_booking_rule_id or ""),
                    wheelchair_accessible=row.wheelchair_accessible,
                    exact_times=row.exact_times,
                    frequencies=frequencies(row),
                    template_departure=gtfs_time_offset(row.template_departure_secs),
                ),
                row,
            )
            for row in rows
            if (wanted is None or row.route_id in wanted)
            and _passes(row.pickup_type, pickup)
            and _passes(row.drop_off_type, drop_off)
        ]
        services.sort(
            key=lambda pair: (pair[0].route_id, pair[0].trip_id, pair[0].stop_sequence)
        )
        return services

    async def get_on_demand_windows(
        self,
        zone: Circle,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
        route_ids: Sequence[str] | None = None,
        pickup: bool | None = None,
        drop_off: bool | None = None,
    ) -> list[OnDemandWindow]:
        """Dated GTFS-Flex windows serving a circular zone -- schedule only.

        Each :meth:`get_on_demand_services` call (same zone, same ``route_ids``,
        ``pickup`` and ``drop_off`` filters) placed on every GTFS service date
        its trip runs, where the window overlaps ``[start, end]``: one under way
        at ``start`` counts, as does one opening exactly at ``end``. Same time
        rules as :meth:`get_scheduled_departures` (``start`` defaulting to now,
        open-ended by default, ``ValueError`` for ``end=None`` without a
        ``limit``, a negative ``limit``, a naive ``start``/``end`` or a
        ``start`` before 0001-01-03 00:00 UTC or at or after 9999-12-01 00:00
        UTC; ``end < start``, ``limit=0`` or an empty ``route_ids`` gives no
        windows). A call whose window is unknown (see :class:`OnDemandService`),
        ends before it starts, or ends past year 9999 once placed on a date
        (garbage) has no dated window, and is listed by
        :meth:`get_on_demand_services` alone; like every scan, none opening
        after 9999-12-01 UTC is dated. Each window carries its booking rules
        placed on it (:class:`BookingWindow`).

        A frequency-based trip's call is dated once per repetition, each
        window carrying that repetition as its ``service`` (see
        :class:`OnDemandService`); the work follows the windows dated, never
        how many times the call repeats.

        Sorted by window start, the run's trip_id (a repetition's own) and
        stop_sequence, cut to ``limit``: the filters apply first, so a
        limited answer is full of calls that pass them.
        """
        self._require_open()
        if isinstance(route_ids, str):
            raise TypeError("route_ids must be a sequence of ids, not a str")
        _require_flags(pickup=pickup, drop_off=drop_off)
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be non-negative, got {limit}")
        _require_bound(end, [limit])
        start, end = _utc_window(start, end)
        if (
            limit == 0
            or (end is not None and end < start)
            or (route_ids is not None and not route_ids)
        ):
            return []
        async with self._guard.reader():
            services = [
                (service, row)
                for service, row in await self._on_demand_services(
                    zone, route_ids, pickup, drop_off
                )
                if service.start_pickup_drop_off_window is not None
                and service.end_pickup_drop_off_window is not None
                # Service "becomes available" then "ends": a window ending
                # before it starts says neither when.
                and service.start_pickup_drop_off_window
                <= service.end_pickup_drop_off_window
            ]
            dated = await self._index_read(
                self._index.on_demand_windows,
                [_datable(service, row) for service, row in services],
                start,
                end,
                limit,
            )
        return [
            OnDemandWindow(
                service=services[call.call][0]
                if call.start_secs is None
                else _repetition(*services[call.call], call.start_secs),
                service_date=call.service_date,
                window_start=call.window_start,
                window_end=call.window_end,
                pickup_booking=call.pickup_booking,
                drop_off_booking=call.drop_off_booking,
            )
            for call in dated
        ]

    def stations_in(self, zone: Circle) -> list[StationGroup]:
        """Boarding stops within a zone, grouped into logical stations.

        The presentation-ready companion to :meth:`stops_in`: station
        hierarchies collapse to one entry per station and entrances or
        pathway nodes never appear. A station is listed when one of its
        boarding stops is inside the zone, with those stops only (the whole
        station is ``stations_by_id[station.id]``), and named as in
        :attr:`stations_by_id`: after its parent station wherever that
        station's own coordinates are (or without any), so the name doesn't
        change with the zone.
        """
        return self._stations_among(stop for stop, _lat, _lon in self._located_in(zone))

    def _stations_among(self, stops: Iterable[Stop]) -> list[StationGroup]:
        """Group ``stops`` as :attr:`stations_by_id` does, keeping only them.

        Each group keeps its whole station's id and name, and the given
        boarding stops in their order; sorted by name, then id.
        """
        snapshot = self._snapshot
        members: dict[str, list[str]] = {}
        for stop in stops:
            station_id = snapshot.station_of.get(stop.id)
            if station_id is not None:
                members.setdefault(station_id, []).append(stop.id)
        groups = [
            StationGroup(
                station_id, snapshot.stations_by_id[station_id].name, tuple(ids)
            )
            for station_id, ids in members.items()
        ]
        return sorted(groups, key=lambda group: (group.name, group.id))

    def stations_near(
        self, zone: Circle, *, limit: int | None = None
    ) -> list[NearbyStation]:
        """Return the stations within a zone, nearest first (nearby stations).

        Membership as :meth:`stations_in`: boarding stops inside the zone,
        grouped (the whole station is ``stations_by_id[item.station.id]``).
        Each station comes with its boarding stop nearest the
        zone's centre and that stop's great-circle distance (ties by stop
        id); stations are ordered by that distance, then by station id, and
        cut to ``limit`` (None: all). Synchronous and cheap: it reads the
        snapshot's grid, like :meth:`stops_in`.
        """
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be non-negative, got {limit}")
        inside = self._located_in(zone)
        distances = {
            stop.id: great_circle_m(zone.latitude, zone.longitude, lat, lon)
            for stop, lat, lon in inside
        }
        near: list[NearbyStation] = []
        stations = self._stations_among(stop for stop, _lat, _lon in inside)
        for station in stations:
            stop_id = min(station.stop_ids, key=lambda sid: (distances[sid], sid))
            near.append(NearbyStation(station, stop_id, distances[stop_id]))
        near.sort(key=lambda item: (item.distance_m, item.station.id))
        return near[:limit]

    def stations_nearest(
        self, latitude: float, longitude: float, *, limit: int | None = None
    ) -> list[NearbyStation]:
        """Return the stations nearest a point, nearest first, with no radius.

        The answer :meth:`stations_near` gives for a circle holding the
        whole globe about the point, the same records in the same order:
        each station with its boarding stop nearest the point (ties by stop
        id) and that stop's great-circle distance; ordered by distance,
        then station id; cut to ``limit`` (None: every station, which reads
        every stop). Each station holds every boarding stop of it with
        coordinates, as that circle would: the whole station but those
        without coordinates (which are in no zone, and so near no point;
        ``stations_by_id[item.station.id]`` has them too).

        Synchronous, and cheap near its answer -- but far from every stop
        (or with ``limit=None``) it reads the whole feed, as the circle
        would. Its cost follows the area it reads, not the feed's size: it
        reads the snapshot's grid outward from the point
        (:meth:`~.geo.PointGrid.widening`) and stops once it holds
        ``limit`` stations no farther than a bound every stop not yet read
        is beyond, so no station's nearest stop is left unread, and no
        station unread could come before them. It reads one snapshot
        throughout, so a refresh can't mix two datasets in one answer.

        A negative ``limit`` is a ``ValueError``; ``limit=0`` gives ``[]``.
        A point with no place -- a coordinate that isn't finite, a latitude
        past a pole -- has nothing near it: ``[]``, as the circle about it
        holds no stop (see :func:`~.geo.in_circle`). The longitude, however
        far past 180, names its meridian exactly (see
        :func:`great_circle_m`).
        """
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be non-negative, got {limit}")
        if limit == 0:
            return []
        snapshot = self._snapshot
        located = snapshot.located
        # Each station reached: its nearest stop read so far, (distance, id).
        best: dict[str, tuple[float, str]] = {}
        for positions, bound in snapshot.grid.widening(latitude, longitude):
            for position in positions:
                stop, lat, lon = located[position]
                station_id = snapshot.station_of.get(stop.id)
                if station_id is None:
                    continue  # not a boarding stop
                entry = (great_circle_m(latitude, longitude, lat, lon), stop.id)
                held = best.get(station_id)
                if held is None or entry < held:
                    best[station_id] = entry
            if limit is not None and len(best) >= limit:
                # Every stop not yet read is beyond the bound: the limit-th
                # station, and each before it, can't gain a nearer stop, and
                # a station not yet reached can't come before it.
                distance, _ = heapq.nsmallest(
                    limit, ((held[0], sid) for sid, held in best.items())
                )[-1]
                if distance <= bound:
                    break
        ranked = sorted(best.items(), key=lambda item: (item[1][0], item[0]))
        return [
            NearbyStation(_located_station(snapshot, station_id), stop_id, distance_m)
            for station_id, (distance_m, stop_id) in ranked[:limit]
        ]

    async def get_routes_serving(self, stop_id: str) -> list[Route]:
        """Routes with scheduled service at the stop (route-filter picker)."""
        self._require_open()
        async with self._guard.reader():
            return await self._index_read(self._index.routes_serving, stop_id)

    async def get_routes_serving_stops(self, stop_ids: Sequence[str]) -> list[Route]:
        """Routes with scheduled service at any of the stops, each once, by id.

        One query for a board's whole stop set (a station's platforms, a
        nearby-stations list) where :meth:`get_routes_serving` takes one
        stop. An id no stop has adds nothing. An empty ``stop_ids`` matches
        nothing (the filter rule): ``[]``, with no read.
        """
        self._require_open()
        if isinstance(stop_ids, str):
            raise TypeError("stop_ids must be a sequence of ids, not a str")
        if stop_ids is None:
            raise TypeError("stop_ids must be a sequence of ids, not None")
        wanted = tuple(dict.fromkeys(stop_ids))
        if not wanted:
            return []
        async with self._guard.reader():
            snapshot = self._snapshot
            route_ids = await self._index_read(
                self._index.route_ids_serving_stops, wanted
            )
        return [snapshot.routes_by_id[route_id] for route_id in route_ids]

    async def get_headsigns_serving(
        self, stop_id: str, route_id: str | None = None
    ) -> list[str]:
        """Distinct headsigns at the stop (direction-filter picker options)."""
        self._require_open()
        async with self._guard.reader():
            return await self._index_read(
                self._index.headsigns_serving, stop_id, route_id
            )

    async def get_headsigns_serving_stops(
        self, stop_ids: Sequence[str], *, route_ids: Sequence[str] | None = None
    ) -> list[str]:
        """Distinct headsigns shown at any of the stops, sorted, each once.

        One read for a board's whole stop set where
        :meth:`get_headsigns_serving` takes one stop: the headsign shown at
        the stop -- the stop_time's ``stop_headsign``, else its trip's
        ``trip_headsign`` -- the value the headsign filters match. Narrowed
        to ``route_ids`` when given. The filter rule: an empty ``stop_ids``
        or ``route_ids`` matches nothing, ``[]`` with no read; None for
        ``route_ids`` is every route; a bare string for either, or None
        for ``stop_ids``, is a ``TypeError``.
        """
        self._require_open()
        if isinstance(stop_ids, str):
            raise TypeError("stop_ids must be a sequence of ids, not a str")
        if stop_ids is None:
            raise TypeError("stop_ids must be a sequence of ids, not None")
        if isinstance(route_ids, str):
            raise TypeError("route_ids must be a sequence of ids, not a str")
        wanted = tuple(dict.fromkeys(stop_ids))
        routes = None if route_ids is None else tuple(dict.fromkeys(route_ids))
        if not wanted or routes == ():
            return []
        async with self._guard.reader():
            return await self._index_read(
                self._index.headsigns_serving_stops, wanted, routes
            )

    def close(self) -> None:
        """Release the SQLite connection.

        One rule after the close: every query (each ``get_*`` method)
        raises :class:`FeedClosedError` (a ``sqlite3.ProgrammingError``),
        while :meth:`refresh_static` and :meth:`refresh_realtime` return
        quietly -- False, and
        :attr:`realtime_errors`. A query called on the closed handle raises
        on entry, before any request or read; one already running raises
        at its next index read or realtime request, whoever's fetch that
        request shares. The in-memory attributes and pickers (:attr:`stops`,
        :meth:`stops_in` and the like) read no connection and keep
        answering.

        Safe with queries in flight, a cancelled one's included: cancelling
        an await of an offloaded read can't stop its worker thread, so the
        connection closes in its turn on the read lock -- at once if no read
        holds it, else on the loop's default executor (which loop shutdown
        waits for) once the running read ends -- and never under a read.

        A :meth:`refresh_static` running meanwhile stops and publishes
        nothing: a body read in progress is aborted, from any thread, and
        its transfer or build stops at its next read or checkpoint. A
        :meth:`refresh_realtime` sends no further request and records
        nothing more. No realtime request goes out once the handle is
        closed, whether a query or a refresh leads its fetch; one already
        out (shared with concurrent calls through the handle's cache) isn't
        aborted.
        """
        self._closing.set()
        # One step against a refresh's publish (see _publish_lock): the
        # index read here is the last one the handle serves.
        with self._publish_lock:
            self._closed = True
            index = self._index
        self._close_on_read_lock(index)

    def _close_on_read_lock(self, index: StaticIndex) -> asyncio.Future[object] | None:
        """Close ``index`` in its turn on the read lock, without waiting.

        At once if no read holds the lock, else off the loop once the
        running read ends -- never under a read: on the loop's default
        executor, which loop shutdown waits for (the future is returned),
        or, called with no running loop, on a thread of its own (see
        :func:`_off_loop`). Never blocks the loop, nor awaits, so a cancel
        can't come between the decision and the close.
        """
        if self._read_lock.acquire(blocking=False):
            try:
                index.close()
            finally:
                self._read_lock.release()
            return None
        return _off_loop(
            partial(_serialized, self._read_lock, index.close),
            "aiomobilitydatabase-index-close",
            daemon=True,
        )
