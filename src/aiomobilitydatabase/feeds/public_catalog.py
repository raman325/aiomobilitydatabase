"""Token-free feed lookups from the Mobility Database's public catalog export."""

from __future__ import annotations

import asyncio
import hashlib
import math
import re
import weakref
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from functools import partial
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING

from .._http import require_text

# Deliberate friend access: the argument checks are shared with the API
# client so both answer a bad argument alike.
from ..client import _require_id, _typed
from ..exceptions import MobilityDatabaseNotFoundError
from ..models import BoundingBox, BoundingFilterMethod, EntityType
from ._bounds import Box, matches
from ._catalog_csv import (
    CatalogFormatError,
    CatalogRows,
    PublicFeed,
    box_of,
    read_catalog,
)
from ._documents import cached_document
from ._extra import load_transit_handle
from ._freshness import FreshnessCache, Validators
from ._urls import redact, require_caller_inputs
from .exceptions import (
    FeedParseError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
)
from .models import (
    PublicGbfsFeed,
    PublicGtfsFeed,
    PublicGtfsRtFeed,
    StaticBuildProgress,
)

if TYPE_CHECKING:
    from .client import MobilityFeedsClient
    from .transit import TransitFeedHandle

# The API's paging bounds (mobility-feed-api, feeds_api.py: ``limit`` is
# ``Query(N, ge=0, le=N)``, ``offset`` ``ge=0``): each endpoint's default
# limit is also its largest.
_GTFS_FEEDS_MAX_LIMIT = 2500
_GTFS_RT_FEEDS_MAX_LIMIT = 1000
_GBFS_FEEDS_MAX_LIMIT = 500
_HEURISTIC_LIFETIME = 3600.0  # seconds


@dataclass(eq=False, slots=True, weakref_slot=True)
class _Export:
    """One export as the cache holds it.

    ``rows`` is its parse, None once released: by ``close()``, by a timer
    dropping an export no 304 can answer for, or (with a copy on disk)
    when its freshness ends, until read again from ``path``, that copy
    under ``cache_dir``. ``raw`` is the body, kept only until it has been
    written there. ``sha256`` identifies the body, so a damaged copy is
    never read back.
    """

    rows: CatalogRows | None
    sha256: str
    raw: bytes | None = None
    path: Path | None = None


class PublicCatalog:
    r"""The Mobility Database catalog's public export, without an account.

    Obtain it as :attr:`MobilityFeedsClient.public_catalog`. It reads
    ``feeds_v2.csv`` (MobilityData regenerates it daily) into
    :class:`~.models.PublicGtfsFeed`, :class:`~.models.PublicGtfsRtFeed`
    and :class:`~.models.PublicGbfsFeed` -- the export's columns that mean
    what the catalog API's same-named fields mean -- and filters as the API
    client's same-named methods do, with these differences:

    - No location filters, and ``get_gbfs_feeds`` filters on the system's
      bounding box (the API has no such filter) with no ``system_id`` or
      ``version`` filter.
    - Results are ordered by provider, then id, by code point (the API's
      GTFS list sorts by its database's collation; its GTFS Realtime and
      GBFS lists set no order), so a ``limit``/``offset`` page can hold
      other feeds. An RT feed's ``entity_types`` and ``feed_references``
      are in the export's order (see :class:`~.models.PublicGtfsRtFeed`).
    - The bounding filters test the feed's bounding box; the API's GTFS
      filter matches a feed when any of its datasets' boxes (past ones too)
      passes. A box of zero width or height (a single-stop feed, or a query
      range whose ends are equal) may differ too: the API's answer depends
      on its GEOS version (see :mod:`._bounds`).
    - The export holds published feeds only: the API's GBFS list doesn't
      filter on publication, and its get-by-id endpoints may return an
      unpublished feed to some accounts. The API's GBFS list applies
      ``limit`` to its rows joined with each system's versions and
      endpoints, so its pages can hold fewer feeds; here a page holds
      ``limit`` feeds.
    - ``provider`` and ``producer_url`` match as the API's ``ILIKE`` (see
      :func:`_ilike`), comparing case by Python's ``str.lower`` where
      Postgres uses its locale's ``lower()``; a value with ``%`` ending in
      a lone backslash (``e%\``) matches a literal backslash here, where the
      API answers an error. As the API, the GTFS Realtime list strips them
      (empty: no filter), the GTFS and GBFS lists take them as given (``""``
      matches every value but a missing one). A value the export leaves
      empty is missing here, where the database may hold ``""``.
    - A ``limit`` past the endpoint's maximum (also its default: 2500 GTFS,
      1000 GTFS Realtime, 500 GBFS feeds) or below 0, or a negative
      ``offset``, raises ValueError before any request, where the API
      answers 422.

    As the API, ``get_gtfs_rt_feeds`` leaves out a feed without entity
    types (its query inner-joins them; a type this library doesn't know
    still counts), which ``get_gtfs_rt_feed`` returns; and
    ``get_gbfs_feeds(limit=0)`` returns every system (the API applies a
    GBFS limit only when it is truthy), where the GTFS lists return none.

    The export is fetched as the feeds layer fetches a GBFS document:
    redirects followed, cached as HTTP allows (RFC 9111; an hour when the
    answer declares no freshness at all), shared by concurrent callers, and
    parsed off the event loop. Errors are the feeds
    layer's: :class:`SourceConnectionError` when it can't be fetched (with
    the ``status`` of an error answer), :class:`FeedParseError` when it is
    no export -- or carries no GBFS feeds at all, for a GBFS lookup, which
    then can't say whether a system exists (MobilityData's carries none
    until mobility-feed-api #1888 is deployed). An id no feed of the asked
    type has is :class:`MobilityDatabaseNotFoundError`, as in the API.
    """

    def __init__(self, client: MobilityFeedsClient, url: str) -> None:
        """Read the export at ``url`` on ``client``'s session. No I/O.

        ``url`` is one the client checked (an http(s) URL with a host).
        """
        self._client = client
        self._url = url
        # MobilityData regenerates the export daily: without declared
        # freshness it is reused for an hour (RFC 9111 section 4.2.2), never
        # past a declared lifetime, no-cache or no-store.
        self._cache: FreshnessCache[_Export] = FreshnessCache(
            min_interval=_HEURISTIC_LIFETIME
        )
        # The timer acting when the stored export goes stale, and the tasks
        # it starts to drop one (see _expire).
        self._release_timer: asyncio.TimerHandle | None = None
        self._expiring: set[asyncio.Task[None]] = set()
        # The export stored when _keep last looked, weakly: one replaced
        # since is released even if something else still refers to it.
        self._seen: weakref.ref[_Export] | None = None
        # Set by close(), cleared by the next lookup: a fetch still running
        # at close() stores nothing a closed catalog would keep.
        self._closed = False

    async def _rows(self) -> CatalogRows:
        """Return the export's parse, revalidating it once stale.

        The parse is held with the stored response while a 304 can answer
        with it (the response has a validator): for as long as the
        client. One with no validator can never be revalidated; it goes
        when its freshness ends (see :meth:`_expire`), and the next lookup
        fetches the export whole. ``close()`` releases it at once.
        """
        self._closed = False  # a catalog kept past close() is used again
        for _attempt in range(3):
            export = await cached_document(
                self._cache,
                self._client,
                self._url,
                headers={},
                label="Public catalog",
                missing="an export",
                parse=self._parse,
            )
            rows = export.rows
            export.raw = None
            if rows is not None:
                return rows
            self._forget(export)
        # Reached only if the export is released (the client closing, or
        # its freshness ending) between each of three fetches and this
        # check.
        raise FeedParseError(
            "Public catalog export was released while being read; try again",
            url=redact(self._url),
        )

    async def _parse(self, raw: bytes, shown: str | None) -> _Export:
        """Read a fetched export, and set its timer once the cache stores it.

        The cache stores the export in the same step this returns to, so
        the callback runs after it: the timer is set even when every
        lookup waiting for the fetch was cancelled meanwhile, and one that
        isn't stored (``no-store``) sets none.
        """
        export = await _read(raw, shown)
        asyncio.get_running_loop().call_soon(self._keep)
        return export

    def _schedule(
        self, delay: float, callback: Callable[[], None]
    ) -> asyncio.TimerHandle | None:
        """Run ``callback`` on the loop after ``delay`` seconds (a seam for tests)."""
        return asyncio.get_running_loop().call_later(delay, callback)

    def _keep(self) -> None:
        """Set the timer for the stored export going stale, if it needs one.

        None is needed while the stored export has a validator: a 304
        answers with its parse, held until the client closes. A timer set
        before, for this export or one no longer stored, is cancelled.

        An export replaced since the last call is released: an error from
        a failed fetch of it (its traceback) may still refer to it. After
        ``close()`` -- a fetch still running then stored this one --
        nothing is kept; lookups waiting for that fetch have its parse.
        """
        if self._release_timer is not None:
            self._release_timer.cancel()
            self._release_timer = None
        if self._closed:
            self._cache.discard(self._url)
            return
        stored = self._cache.stored(self._url)
        current = None if stored is None else stored.value
        seen = None if self._seen is None else self._seen()
        if seen is not None and seen is not current:
            seen.rows = seen.raw = None
        self._seen = None if current is None else weakref.ref(current)
        if stored is None or Validators.from_fields(stored.fields) is not None:
            return
        delay = self._cache.remaining(self._url) or 0.0
        self._release_timer = self._schedule(delay, partial(self._expire, stored.value))

    def _expire(self, export: _Export) -> None:
        """Act on ``export`` going stale (the timer's callback, on the loop).

        Still fresh -- a fetch extended it meanwhile, or the timer fired
        early -- it is set again. Otherwise the export goes, from a task:
        see :meth:`_drop_stale`.
        """
        self._release_timer = None  # fired: its handle no longer refers to it
        stored = self._cache.stored(self._url)
        if stored is None or stored.value is not export:
            return
        if remaining := self._cache.remaining(self._url):
            self._release_timer = self._schedule(
                remaining, partial(self._expire, export)
            )
            return
        task = asyncio.get_running_loop().create_task(self._drop_stale(export))
        self._expiring.add(task)
        task.add_done_callback(self._expiring.discard)

    async def _drop_stale(self, export: _Export) -> None:
        """Discard ``export`` if still stale, then release it if it is gone.

        ``discard_if_stale`` first waits for a fetch of the export in
        flight, so this never drops an entry a response is about to
        answer for; a fetch that replaced it leaves the old export unused.
        A lookup holding the parse keeps it: only the reference here goes.
        """
        await self._cache.discard_if_stale(self._url, export)
        stored = self._cache.stored(self._url)
        if stored is None or stored.value is not export:
            export.rows = export.raw = None

    def _forget(self, export: _Export) -> None:
        """Discard the stored response if it is ``export`` (its parse is gone)."""
        stored = self._cache.stored(self._url)
        if stored is not None and stored.value is export:
            self._cache.discard(self._url)

    async def _drop_export(self) -> None:
        """Release the export now, and end any drop in flight: the client closes.

        Waits for each drop it cancels, so none is left pending.
        """
        self._closed = True
        if self._release_timer is not None:
            self._release_timer.cancel()
            self._release_timer = None
        stored = self._cache.stored(self._url)
        if stored is not None:
            stored.value.rows = stored.value.raw = None
        self._cache.discard(self._url)
        if expiring := set(self._expiring):
            for task in expiring:
                task.cancel()
            await asyncio.wait(expiring)

    @_typed
    async def get_gtfs_feed(self, feed_id: str) -> PublicGtfsFeed:
        """Get a single GTFS feed by ID."""
        key = _require_id(feed_id)  # as the client's, before any request
        return _raised(_lookup(await self._rows(), key, PublicGtfsFeed, self._url))

    @_typed
    async def get_gtfs_rt_feed(self, feed_id: str) -> PublicGtfsRtFeed:
        """Get a single GTFS Realtime feed by ID."""
        key = _require_id(feed_id)  # as the client's, before any request
        return _raised(_lookup(await self._rows(), key, PublicGtfsRtFeed, self._url))

    @_typed
    async def get_gbfs_feed(self, feed_id: str) -> PublicGbfsFeed:
        """Get a single GBFS feed by ID."""
        key = _require_id(feed_id)  # as the client's, before any request
        return _raised(_lookup(await self._rows(), key, PublicGbfsFeed, self._url))

    async def get_transit_feed(
        self,
        feed_id: str,
        *,
        api_key: str | None = None,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        rt_min_interval: timedelta = timedelta(0),
        skip_failed_realtime: bool = False,
    ) -> TransitFeedHandle:
        """Resolve a GTFS or GTFS Realtime feed id into a TransitFeedHandle.

        The token-free counterpart of
        :meth:`MobilityFeedsClient.get_transit_feed`, from the export's rows.
        A GTFS Realtime id stands for the static feed its first
        ``feed_references`` entry names, first in the export's order: for
        a realtime feed referencing several, that can differ from the
        catalog API's order, and so from the static feed
        :meth:`MobilityFeedsClient.get_transit_feed` picks. The handle
        fetches every realtime feed whose ``feed_references`` name that
        static feed, placing ``api_key`` as each feed's
        ``authentication_type`` says.

        The schedule is the export's hosted copy of the latest dataset
        (``urls.latest``). The export records no dataset ids, so the dataset
        is identified as for a direct URL, and ``static_dataset`` is None.
        ``purge_cache(feed_id)`` takes the static feed's id.

        The realtime feeds are in the export's row order, which decides
        equal-explicitness conflicts when TripUpdates merge (the later feed
        wins). A public handle and a catalog-API handle for the same feed
        share ``<cache_dir>/<feed_id>``, but label their dataset
        differently (``etag:`` or ``sha256:`` versus the catalog's dataset
        id), so neither reuses the other's index: switching between them
        rebuilds.

        Raises :class:`MobilityDatabaseNotFoundError` for an id no feed has,
        :class:`WrongFeedTypeError` (a ``ValueError``) for a GBFS id, and
        :class:`StaticDataUnavailableError` when the static feed has no
        hosted dataset or a realtime feed references none, or names a
        GTFS Realtime or GBFS feed first. A realtime id whose first
        reference names a feed absent from the export raises
        :class:`MobilityDatabaseNotFoundError` naming that static id. A
        malformed ``urls.latest`` raises :class:`SourceConnectionError`.
        ``on_progress``, ``rt_min_interval`` and ``skip_failed_realtime``
        follow :meth:`MobilityFeedsClient.get_transit_feed`.
        """
        key = _require_id(feed_id)
        require_caller_inputs(self._client._get_session(), api_key=api_key)
        handle_type = load_transit_handle()
        # Importable now: load_transit_handle() raised if protobuf is absent.
        from .transit import _require_interval  # noqa: PLC0415

        _require_interval(rt_min_interval)
        # Every catalog feed's parse stays out of this frame: not held across
        # a download that can take minutes, nor in the traceback of a failure.
        static_feed, latest_url, rt_feeds = _raised(
            _transit_sources(await self._rows(), key)
        )
        return await handle_type.create_from_public_catalog(
            self._client,
            static_feed,
            latest_url,
            rt_feeds=rt_feeds,
            api_key=api_key,
            on_progress=on_progress,
            rt_min_interval=rt_min_interval,
            skip_failed_realtime=skip_failed_realtime,
        )

    @_typed
    async def get_gtfs_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        dataset_latitudes: tuple[float, float] | None = None,
        dataset_longitudes: tuple[float, float] | None = None,
        bounding_filter_method: BoundingFilterMethod | None = None,
        is_official: bool | None = None,
    ) -> list[PublicGtfsFeed]:
        """Get GTFS schedule feeds.

        Filters as :meth:`MobilityDatabaseClient.get_gtfs_feeds`.
        """
        query = _Query.of(
            limit=limit,
            offset=offset,
            max_limit=_GTFS_FEEDS_MAX_LIMIT,
            provider=provider,
            producer_url=producer_url,
            latitudes=dataset_latitudes,
            longitudes=dataset_longitudes,
            method=bounding_filter_method,
            is_official=is_official,
            trimmed=False,
        )
        rows = await self._rows()
        return query.select(rows.gtfs)

    @_typed
    async def get_gtfs_rt_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        entity_types: list[EntityType] | None = None,
        is_official: bool | None = None,
    ) -> list[PublicGtfsRtFeed]:
        """Get GTFS Realtime feeds.

        Filters as :meth:`MobilityDatabaseClient.get_gtfs_rt_feeds`.
        """
        query = _Query.of(
            limit=limit,
            offset=offset,
            max_limit=_GTFS_RT_FEEDS_MAX_LIMIT,
            provider=provider,
            producer_url=producer_url,
            entity_types=entity_types,
            is_official=is_official,
            trimmed=True,
        )
        # The API's list inner-joins the entity types: a feed without any
        # isn't listed, though get_gtfs_rt_feed returns it.
        rows = await self._rows()
        return query.select(rows.gtfs_rt_listed)

    @_typed
    async def get_gbfs_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        dataset_latitudes: tuple[float, float] | None = None,
        dataset_longitudes: tuple[float, float] | None = None,
        bounding_filter_method: BoundingFilterMethod | None = None,
    ) -> list[PublicGbfsFeed]:
        """Get GBFS feeds; the bounding filters apply to the system's box."""
        query = _Query.of(
            limit=limit,
            offset=offset,
            max_limit=_GBFS_FEEDS_MAX_LIMIT,
            provider=provider,
            producer_url=producer_url,
            latitudes=dataset_latitudes,
            longitudes=dataset_longitudes,
            method=bounding_filter_method,
            zero_is_no_limit=True,
            trimmed=False,
        )
        feeds = (await self._rows()).gbfs
        if not feeds:
            raise _no_gbfs(self._url)
        return query.select(feeds)


async def _read(raw: bytes, shown: str | None) -> _Export:
    """Read the export off the event loop; FeedParseError if it is none."""
    try:
        parsed: tuple[CatalogRows, str] | None = await asyncio.to_thread(_parsed, raw)
    except CatalogFormatError as err:
        problem = str(err)
        parsed = None
    if parsed is None:
        # Outside the except: nothing of the parse rides along.
        raise FeedParseError(f"Public catalog unreadable: {problem}", url=shown)
    rows, digest = parsed
    return _Export(rows, digest, raw=raw)


def _parsed(raw: bytes) -> tuple[CatalogRows, str]:
    """Parse an export's body and hash it, on one worker thread."""
    return read_catalog(raw), hashlib.sha256(raw).hexdigest()


# The lookups below return their error rather than raise it: raised in a
# frame holding the rows, its traceback would keep every catalog feed's
# parse alive for as long as the caller keeps the exception.


def _raised[T](found: T | Exception) -> T:
    """Return a lookup's result, or raise the error it returned."""
    if isinstance(found, Exception):
        raise found
    return found


def _lookup[F: PublicFeed](
    rows: CatalogRows, feed_id: str, kind: type[F], url: str
) -> F | Exception:
    """Return the feed with this id and type, or the error saying why not.

    Not found when no feed of that type has the id; for a GBFS lookup in an
    export without a GBFS section, :func:`_no_gbfs`'s error instead.
    """
    if kind is PublicGbfsFeed and not rows.gbfs:
        return _no_gbfs(url)
    feed = rows.by_id.get(feed_id)
    # The three feed models are siblings: an instance is of exactly one.
    if not isinstance(feed, kind):
        return MobilityDatabaseNotFoundError("Not found")
    return feed


def _no_gbfs(url: str) -> FeedParseError:
    """Return the error for an export carrying no GBFS feeds at all.

    An export without a GBFS section (one written before mobility-feed-api
    exported GBFS) can't tell whether a system exists: neither an empty
    list nor NotFound would be true.
    """
    return FeedParseError(
        "Public catalog export carries no GBFS feeds", url=redact(url)
    )


def _static_id(rows: CatalogRows, key: str) -> str | Exception:
    """Return the id of the static feed ``key`` stands for, or the error why none.

    A GTFS Realtime id stands for its first ``feed_references`` entry.
    """
    feed = rows.by_id.get(key)
    if isinstance(feed, PublicGbfsFeed):
        return WrongFeedTypeError(f"Feed {key} is GBFS; use get_gbfs_feed_from_url()")
    if not isinstance(feed, PublicGtfsRtFeed):
        return key
    if not feed.feed_references:
        return StaticDataUnavailableError(
            f"GTFS-RT feed {key} has no feed_references to a static feed"
        )
    static_id = feed.feed_references[0]
    referenced = rows.by_id.get(static_id)
    if referenced is not None and not isinstance(referenced, PublicGtfsFeed):
        kind = "GTFS-RT" if isinstance(referenced, PublicGtfsRtFeed) else "GBFS"
        return StaticDataUnavailableError(
            f"Feed {key} references {static_id}, which is a {kind} feed, not GTFS"
        )
    return static_id


def _transit_sources(
    rows: CatalogRows, key: str
) -> tuple[PublicGtfsFeed, str, list[PublicGtfsRtFeed]] | Exception:
    """Return the static feed, its hosted dataset and realtime feeds for ``key``.

    Or the error :meth:`PublicCatalog.get_transit_feed` raises for it.
    """
    static_id = _static_id(rows, key)
    if isinstance(static_id, Exception):
        return static_id
    static_feed = rows.by_id.get(static_id)
    if not isinstance(static_feed, PublicGtfsFeed):
        if static_id == key:
            return MobilityDatabaseNotFoundError("Not found")
        return MobilityDatabaseNotFoundError(
            f"Feed {static_id} (referenced by {key}) not found"
        )
    latest_url = static_feed.latest_url
    if latest_url is None:
        return StaticDataUnavailableError("The feed has no hosted static dataset")
    # Mirrors the API's feed.gtfs_rt_feeds relationship, which does not
    # drop rows without entity types (only the list endpoint does).
    rt_feeds = [
        candidate
        for candidate in rows.by_id.values()
        if isinstance(candidate, PublicGtfsRtFeed)
        and static_feed.id in candidate.feed_references
    ]
    return static_feed, latest_url, rt_feeds


def _needle(value: str | None, *, trimmed: bool) -> re.Pattern[str] | None:
    """Return a string filter as the endpoint passes it to ``ILIKE``.

    ``trimmed``: stripped, and empty is no filter (the API's GTFS Realtime
    filter normalizes so). Otherwise as given: ``""`` is ``ILIKE '%%'``,
    which every value but a missing one matches, and spaces count.
    """
    if value is None:
        return None
    # As the client's encoder: plain str text, else ValueError.
    text = require_text(str.__str__(value), "a query parameter")
    if trimmed:
        text = text.strip()
        if not text:
            return None
    return _ilike(text)


def _ilike(value: str) -> re.Pattern[str]:
    """Return the pattern the API's ``ILIKE`` filter matches, lower-cased.

    fastapi-filter's ``__ilike`` wraps a value without ``%`` in ``%...%``
    and takes one with ``%`` as given, anchored. Postgres then reads ``%``
    as any run of characters, ``_`` as any one, and a backslash as escaping
    the next character; a trailing lone backslash, an error there, is a
    literal backslash here. The pattern matches a whole lower-cased string
    (``fullmatch``).

    Not ``%`` as ``.*``: backtracking through those takes time growing as
    the value's length to the power of their count (seconds to minutes for
    a short filter over the export). The ``%`` split the value into
    fixed-width segments (literals and ``_``); the first must start the
    string and the last end it, and each one between is taken at its first
    occurrence after the previous -- an atomic lazy group, never revisited.
    The first occurrence is always right: it leaves the most string for the
    rest. Linear in the value.
    """
    if "%" not in value:
        value = f"%{value}%"
    segments: list[list[str]] = [[]]
    characters = iter(value.lower())
    for character in characters:
        if character == "\\":
            segments[-1].append(re.escape(next(characters, "\\")))
        elif character == "%":
            segments.append([])
        elif character == "_":
            segments[-1].append(".")
        else:
            segments[-1].append(re.escape(character))
    texts = ["".join(segment) for segment in segments]
    if len(texts) == 1:  # every % escaped (a\%): the whole string
        return re.compile(texts[0], re.DOTALL)
    first, *middle, last = texts
    between = "".join(f"(?>.*?{segment})" for segment in middle)
    return re.compile(f"{first}{between}.*{last}", re.DOTALL)


def _like(pattern: re.Pattern[str] | None, value: str | None) -> bool:
    """Whether a value passes a string filter (none: every value does).

    NULL never matches ``ILIKE``: a feed without the value fails any filter.
    """
    if pattern is None:
        return True
    return value is not None and pattern.fullmatch(value.lower()) is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class _Query:
    """One list call's filters, checked before any request; see :meth:`of`."""

    start: int
    stop: int | None
    provider: re.Pattern[str] | None
    producer_url: re.Pattern[str] | None
    box: Box | None
    method: BoundingFilterMethod
    is_official: bool | None
    entity_types: frozenset[EntityType] | None

    @classmethod
    def of(
        cls,
        *,
        limit: int | None,
        offset: int | None,
        max_limit: int,
        provider: str | None,
        producer_url: str | None,
        latitudes: tuple[float, float] | None = None,
        longitudes: tuple[float, float] | None = None,
        method: BoundingFilterMethod | None = None,
        is_official: bool | None = None,
        entity_types: Sequence[EntityType] | None = None,
        zero_is_no_limit: bool = False,
        trimmed: bool,
    ) -> _Query:
        """Check a list call's filters and normalize them as the API does.

        ``max_limit`` is the endpoint's largest ``limit``, and its default.
        ``trimmed``: the endpoint strips its text filters (see
        :func:`_needle`).
        ``zero_is_no_limit``: a ``limit`` of 0 returns every feed (the API's
        GBFS list applies a limit only when it is truthy), where otherwise
        it returns none (SQL's ``LIMIT 0``).
        """
        if limit is None:
            limit = max_limit
        if not 0 <= limit <= max_limit:
            raise ValueError(f"limit must be from 0 to {max_limit}")
        if offset is not None and offset < 0:
            raise ValueError("offset must not be negative")
        start = offset or 0
        # As the client, which encodes every given range: one alone is
        # checked too, though the API ignores it.
        for given in (latitudes, longitudes):
            if given is not None and not _finite(given):
                raise ValueError("a query parameter is no finite number")
        box = None
        # As the API: the box applies only with both ranges given.
        if latitudes is not None and longitudes is not None:
            (lat_a, lat_b), (lon_a, lon_b) = latitudes, longitudes
            # PostGIS builds the same rectangle from either order.
            box = Box(
                min(lat_a, lat_b),
                max(lat_a, lat_b),
                min(lon_a, lon_b),
                max(lon_a, lon_b),
            )
        return cls(
            start=start,
            stop=None if zero_is_no_limit and limit == 0 else start + limit,
            provider=_needle(provider, trimmed=trimmed),
            producer_url=_needle(producer_url, trimmed=trimmed),
            box=box,
            method=method or BoundingFilterMethod.COMPLETELY_ENCLOSED,
            is_official=is_official,
            entity_types=frozenset(entity_types) if entity_types else None,
        )

    def _keeps(self, feed: PublicFeed) -> bool:
        if not (
            _like(self.provider, feed.provider)
            and _like(self.producer_url, feed.source_info.producer_url)
        ):
            return False
        match feed:
            case PublicGtfsFeed():
                return self._official(feed.official) and self._within(feed.bounding_box)
            case PublicGtfsRtFeed():
                return self._official(feed.official) and self._typed_as(
                    feed.entity_types
                )
            case PublicGbfsFeed():
                return self._within(feed.bounding_box)

    def _official(self, official: bool | None) -> bool:
        """Whether the official flag passes; as the API, False keeps unknown too."""
        return self.is_official is None or (official is True) is self.is_official

    def _typed_as(self, entity_types: tuple[EntityType, ...]) -> bool:
        """Whether the feed has any of the asked entity types."""
        return self.entity_types is None or not self.entity_types.isdisjoint(
            entity_types
        )

    def _within(self, bounding_box: BoundingBox | None) -> bool:
        """Whether the box passes the bounding filter; no box passes none."""
        if self.box is None:
            return True
        return bounding_box is not None and matches(
            self.method, box_of(bounding_box), self.box
        )

    def select[F: PublicFeed](self, feeds: Sequence[F]) -> list[F]:
        """Return the feeds that pass, then apply ``offset`` and ``limit``."""
        kept = (feed for feed in feeds if self._keeps(feed))
        return list(islice(kept, self.start, self.stop))


def _finite(values: tuple[float, float]) -> bool:
    """Whether both values are finite; an int past float's range is not."""
    try:
        return all(math.isfinite(value) for value in values)
    except OverflowError:
        return False
