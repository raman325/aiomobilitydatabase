"""Token-free feed lookups from the Mobility Database's public catalog export."""

from __future__ import annotations

import asyncio
import hashlib
import json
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

from .._geo import Circle, feeds_in
from .._http import require_text

# Deliberate friend access: the argument checks and paging bounds are
# shared with the API client so both answer a bad argument alike.
from ..client import (
    _GBFS_FEEDS_MAX_LIMIT,
    _GTFS_FEEDS_MAX_LIMIT,
    _GTFS_RT_FEEDS_MAX_LIMIT,
    _check_paging,
    _require_id,
    _typed,
)
from ..exceptions import MobilityDatabaseNotFoundError
from ..models import BoundingBox, BoundingFilterMethod, EntityType
from ._bounds import Box, matches
from ._cache_dirs import (
    EXPORT_DIR,
    DirectoryPurgedError,
    Ticket,
    replace_file,
    run,
    ticket,
)
from ._catalog_csv import (
    CatalogFormatError,
    CatalogRows,
    PublicFeed,
    box_of,
    read_catalog,
)
from ._documents import cached_document
from ._extra import load_transit_handle
from ._freshness import Fields, FreshnessCache, Stored, Validators
from ._realtime_sources import is_live
from ._urls import redact, require_caller_inputs
from .exceptions import (
    PublicCatalogParseError,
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

_HEURISTIC_LIFETIME = 3600.0  # seconds


@dataclass(eq=False, slots=True, weakref_slot=True)
class _Export:
    """One export as the cache holds it.

    ``rows`` is its parse, None once released: by ``close()``, by a timer
    dropping an export no 304 can answer for, or (with a copy on disk)
    when its freshness ends, until read again from ``path``, that copy
    under ``cache_dir``. ``raw`` is the body, kept only until it has been
    written there. ``sha256`` identifies the body, so a damaged copy is
    never read back. ``written`` are the header fields last written with
    the copy (see :data:`_PERSISTED_FIELDS`): a 304 that changes them has
    them written again. ``held`` is the ticket taken before the request
    that brought the body, so a purge from then on stops its copy.
    """

    rows: CatalogRows | None
    sha256: str
    raw: bytes | None = None
    path: Path | None = None
    written: dict[str, tuple[str, ...]] | None = None
    held: Ticket | None = None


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
      GTFS and GBFS lists sort by provider, then id, in its database's
      collation; its GTFS Realtime list sets no order), so a
      ``limit``/``offset`` page can hold other feeds. An RT feed's
      ``entity_types`` and ``feed_references`` are in the export's order
      (see :class:`~.models.PublicGtfsRtFeed`).
    - The bounding filters test the feed's bounding box; the API's GTFS
      filter matches a feed when any of its datasets' boxes (past ones too)
      passes. A box of zero width or height (a single-stop feed, or a query
      range whose ends are equal) may differ too: the API's answer depends
      on its GEOS version (see :mod:`._bounds`).
    - The export holds published feeds only: the API's GBFS list doesn't
      filter on publication, and its get-by-id endpoints may return an
      unpublished feed to some accounts. The API's GBFS list counts feeds
      per page as of mobility-feed-api v1.16.16; before, it applied
      ``limit`` to its rows joined with each system's versions and
      endpoints, so a page could hold fewer feeds. Here a page holds
      ``limit`` feeds.
    - ``provider`` and ``producer_url`` match as the API's ``ILIKE`` (see
      :func:`_ilike`), lowering each character alone (:func:`_lower`), as
      Postgres's ``lower()`` does under a libc locale (under ICU, which
      lowers a word-final Σ to ς and İ to i and a dot, those two may
      differ); a value with ``%`` ending in
      a lone backslash (``e%\``) matches a literal backslash here, where the
      API answers an error. As the API, the GTFS Realtime list strips them
      (empty: no filter), the GTFS and GBFS lists take them as given (``""``
      matches every value but a missing one). A value the export leaves
      empty is missing here, where the database may hold ``""``.
    - A ``limit`` past the endpoint's maximum (also its default: 2500 GTFS,
      1000 GTFS Realtime, 500 GBFS feeds) or below 0, or a negative
      ``offset``, raises ValueError before any request, where the API
      answers 422.
    - An empty ``entity_types`` matches no feed, as on the catalog client
      (the library's filter rule; see :class:`~.models.ArrivalsQuery`),
      where the API reads it as no filter: ``[]``, without reading the
      export, once the other arguments are checked. None is no filter.

    As the API, ``get_gtfs_rt_feeds`` leaves out a feed without entity
    types (its query inner-joins them; a type this library doesn't know
    still counts), which ``get_gtfs_rt_feed`` returns; and
    ``get_gbfs_feeds(limit=0)`` returns every system (the API applies a
    GBFS limit only when it is truthy), where the GTFS lists return none.

    The export is fetched as the feeds layer fetches a GBFS document:
    redirects followed, cached as HTTP allows (RFC 9111; an hour when the
    answer declares no freshness at all), shared by concurrent callers, and
    parsed off the event loop. Errors are the feeds layer's:
    :class:`SourceAuthenticationError` when its host refuses the request
    (401/403; ``credentials_sent`` when the credentials of the
    ``public_catalog_url`` given went with it),
    :class:`SourceConnectionError` when it can't be fetched otherwise
    (with the ``status`` of an error answer), :class:`PublicCatalogParseError`
    (a :class:`FeedParseError`) when it is no export, was released while
    being read, or carries no GBFS feeds at all, for a GBFS lookup, which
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
        # A copy on disk seeds the cache once, before the first request.
        self._seed_lock = asyncio.Lock()
        self._seeded = False

    async def _rows(self) -> CatalogRows:
        """Return the export's parse, revalidating it once stale.

        Without ``cache_dir`` the parse is held with the stored response
        while a 304 can answer with it, and one no 304 can answer for goes
        when its freshness ends (see :meth:`_expire`). With ``cache_dir``
        the body is kept on disk with its validators, so the parse is
        released when its freshness ends, and this client, or any client
        after a restart, revalidates instead of downloading: a 304 reads
        the copy back. The copy follows the stored response (see
        :meth:`_mirror`).
        """
        self._closed = False  # a catalog kept past close() is used again
        async with self._seed_lock:
            if not self._seeded:
                await self._seed_from_disk()
                self._seeded = True
        for _attempt in range(3):
            held = await self._ticket_for_fetch()
            export = await cached_document(
                self._cache,
                self._client,
                self._url,
                headers={},
                label="Public catalog",
                missing="an export",
                parse=partial(self._parse, held),
                # public_catalog_url is the caller's setting (the default
                # holds no credentials)
                caller_url=True,
            )
            rows = export.rows
            raw, export.raw = export.raw, None
            reloaded = False
            if rows is None and export.path is not None:
                rows = await self._reload(export.path, export.sha256)
                if rows is None:
                    # Another lookup sharing this answer read it back while
                    # this one tried, and may have removed the copy since
                    # (see _mirror). Its parse, unless already released.
                    rows = export.rows
                reloaded = rows is not None
            if rows is None:
                self._forget(export)
                continue
            export.rows = rows
            await self._mirror(export, raw)
            del raw
            if reloaded and export.path is not None:
                # Read back from the copy, still kept: the timer releases
                # the parse again when its freshness ends. A copy removed
                # meanwhile left an export the cache no longer stores, whose
                # parse another lookup sharing it may still take up.
                self._keep()
            return rows
        # Reached only if the export is released, and its copy unusable,
        # between each of three fetches and this check.
        raise PublicCatalogParseError(
            "Public catalog export was released while being read; try again",
            url=redact(self._url),
        )

    async def _seed_from_disk(self) -> None:
        """Seed the cache with the copy on disk, if there is a usable one."""
        root = self._client.cache_dir
        if root is None:
            return
        found = await asyncio.to_thread(_read_copy, root, self._url)
        if found is None:
            return
        digest, answered, fields, body = found
        seeded = _Export(None, digest, path=body, written=fields)
        self._cache.seed(self._url, seeded, fields, answered)

    async def _ticket_for_fetch(self) -> Ticket | None:
        """Take a ticket for the copy before a request that may bring a body.

        A purge from here on stops the copy of what the request brings
        (:func:`_write_copy` refuses a stale ticket at once). A ticket is
        only a stamp of each directory's generation: holding one blocks no
        purge, which waits only for a write in progress. None without
        ``cache_dir``, or while the stored export is fresh and no request
        is expected (one sent anyway takes its ticket when it writes).
        """
        root = self._client.cache_dir
        if root is None or self._cache.remaining(self._url):
            return None
        return await asyncio.to_thread(ticket, root, root / EXPORT_DIR)

    async def _mirror(self, export: _Export, raw: bytes | None) -> None:
        """Make the copy on disk follow the stored response, after a lookup.

        A new body (``raw``) is written when the stored response can be
        revalidated from a copy (see :meth:`_persist`); otherwise any
        older copy is removed, since the cache now holds a response no
        copy can stand for (or none). An export with a copy that the cache
        let go (a 304 forbidding storage: ``no-store``, ``Vary: *``) has
        its copy removed: in memory the next request is unconditional, and
        so must it be after a restart. One still stored has its header
        fields written again if a 304 changed them. A closed catalog
        leaves the copy as it is: the close let the entry go, not the
        producer. An export replaced since its fetch is the newer
        lookup's to mirror.

        Two edges remove a copy that could have stayed, costing one whole
        download on the next start, never a stale answer: a lookup started
        right after ``close()`` clears the closed flag while an older
        lookup's request is still in flight, and that older lookup then
        finds its export no longer stored -- whether a revalidation (the
        cache can't say why an entry went) or a 200, which counts as one no
        copy can hold.
        """
        root = self._client.cache_dir
        if root is None or self._closed:
            return
        stored = self._cache.stored(self._url)
        if stored is not None and stored.value is not export:
            return
        if raw is not None:
            if stored is not None and _copyable(stored):
                await self._persist(export, raw, root, stored)
            else:
                await self._remove_copy(root, None)
        elif export.path is not None:
            if stored is None:
                await self._remove_copy(root, export.sha256)
                export.path = None
            else:
                await self._rewrite_fields(export, export.path, stored)

    async def _persist(
        self, export: _Export, raw: bytes, root: Path, stored: Stored[_Export]
    ) -> None:
        """Keep a newly fetched export on disk (``stored`` answers with it).

        Best effort: an OSError, or a purge of the cache since the request
        was sent, leaves it in memory only. The outcome is recorded by
        :meth:`_written` when the write ends, even if this lookup is
        cancelled first: the write goes on in its thread regardless, and a
        copy on disk unknown to the export would never be revalidated or
        rewritten.
        """
        fields = _persisted(stored.fields)
        meta = _copy_meta(self._url, stored.url, export.sha256, fields)
        held, export.held = export.held, None
        write = asyncio.get_running_loop().create_task(
            asyncio.to_thread(_write_copy, root, self._url, raw, meta, held),
            name="public catalog copy",
        )
        write.add_done_callback(partial(self._written, export, fields))
        await asyncio.wait((write,))
        try:
            write.result()
        except (OSError, DirectoryPurgedError):
            return

    def _written(
        self,
        export: _Export,
        fields: dict[str, tuple[str, ...]],
        write: asyncio.Task[Path],
    ) -> None:
        """Record a finished copy (a done callback, on the loop).

        A failed write leaves the export in memory only. A written one
        gets its path and fields, and :meth:`_keep` sets the timer that
        releases its parse -- none after ``close()``, or for an export the
        cache has let go meanwhile.
        """
        if write.cancelled() or write.exception() is not None:
            return
        export.path = write.result()
        export.written = fields
        self._keep()

    async def _rewrite_fields(
        self, export: _Export, body: Path, stored: Stored[_Export]
    ) -> None:
        """Write the copy's header fields again when a 304 changed them.

        A 304's fields replace the stored ones (RFC 9111 section 4.3.4),
        so a client seeded after a restart must start from those: from the
        200's, a bare 304 then would keep the export fresh past a
        ``no-cache`` or an ``Age`` a later 304 brought. Only the metadata
        is written; the body at ``body``, and its digest, stay. Tried once
        for each change. A rewrite that fails leaves no metadata (see
        :func:`_write_fields`): the next start fetches whole. A purge
        meanwhile deleted the copy: the export is then kept in memory
        only, as one never written.
        """
        # A 304 reached through a redirect back to this URL is harmless
        # here: a seed is always stale, and these are the target's own
        # fields; each hop is read again from the response that revalidates.
        fields = _persisted(stored.fields)
        if fields == export.written:
            return
        export.written = fields
        meta = _copy_meta(self._url, stored.url, export.sha256, fields)
        try:
            await asyncio.to_thread(_write_fields, body, meta, export.sha256)
        except OSError:
            return
        except DirectoryPurgedError:
            export.path = None
            self._keep()  # cancels the timer: kept as an export never written

    async def _remove_copy(self, root: Path, digest: str | None) -> None:
        """Remove the copy for this URL, best effort (see :func:`_drop_copy`)."""
        try:
            await asyncio.to_thread(_drop_copy, root, self._url, digest)
        except (OSError, DirectoryPurgedError):
            return

    @staticmethod
    async def _reload(path: Path, digest: str) -> CatalogRows | None:
        """Read a released parse back from ``path``; None if the copy is unusable.

        Unusable: gone or unreadable, no longer matching ``digest``, or no
        export this library reads (a copy another version of it wrote).
        Two lookups finding the parse released at once each read it back;
        the later parse is the one kept.
        """
        try:
            return await asyncio.to_thread(_reread, path, digest)
        except (OSError, CatalogFormatError):
            return None

    async def _parse(
        self, held: Ticket | None, raw: bytes, shown: str | None
    ) -> _Export:
        """Read a fetched export, and set its timer once the cache stores it.

        The cache stores the export in the same step this returns to, so
        the callback runs after it: the timer is set even when every
        lookup waiting for the fetch was cancelled meanwhile, and one that
        isn't stored (``no-store``) sets none. ``held`` is the ticket the
        lookup that sent the request took before it (see
        :meth:`_ticket_for_fetch`), kept on the export for its copy.
        """
        export = await _read(raw, shown)
        export.held = held
        asyncio.get_running_loop().call_soon(self._keep)
        return export

    def _schedule(
        self, delay: float, callback: Callable[[], None]
    ) -> asyncio.TimerHandle | None:
        """Run ``callback`` on the loop after ``delay`` seconds (a seam for tests)."""
        return asyncio.get_running_loop().call_later(delay, callback)

    def _keep(self) -> None:
        """Set the timer for the stored export going stale, if it needs one.

        None is needed while the stored export has a validator and no copy
        on disk: a 304 answers with its parse, held until the client
        closes. With a copy, the timer releases the parse when its
        freshness ends; with no validator, it drops the export. A timer
        set before, for this export or one no longer stored, is cancelled.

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
        if stored is None:
            return
        if (
            stored.value.path is None
            and Validators.from_fields(stored.fields) is not None
        ):
            return
        delay = self._cache.remaining(self._url) or 0.0
        self._release_timer = self._schedule(delay, partial(self._expire, stored.value))

    def _expire(self, export: _Export) -> None:
        """Act on ``export`` going stale (the timer's callback, on the loop).

        Still fresh -- a fetch extended it meanwhile, or the timer fired
        early -- it is set again. Otherwise a parse with a copy on disk is
        released; one without goes with its entry, from a task: see
        :meth:`_drop_stale`.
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
        if export.path is not None:
            # The copy on disk answers a 304: the stored response and its
            # validators stay, and the parse is read back when needed.
            export.rows = None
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
        self._seeded = False  # a catalog used past close() seeds again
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

    @_typed
    async def get_gtfs_feed_gtfs_rt_feeds(self, feed_id: str) -> list[PublicGtfsRtFeed]:
        """Get the GTFS Realtime feeds referencing a GTFS feed.

        As the API's: every realtime feed whose ``feed_references`` name
        ``feed_id``, whatever its status or redirects, in the export's row
        order (the API returns its database's). An id no GTFS feed has
        raises :class:`MobilityDatabaseNotFoundError`.
        """
        key = _require_id(feed_id)  # as the client's, before any request
        return _raised(_gtfs_rt_feeds_of(await self._rows(), key, self._url))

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
        fetches every live realtime feed (status unset or active, not
        redirected) whose ``feed_references`` name that static feed,
        placing ``api_key`` as each feed's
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

    async def _latest_url(self, feed_id: str) -> str:
        """Return the hosted dataset URL listed for GTFS feed ``feed_id``.

        The listing as this catalog holds it, revalidated once stale; for
        ``TransitFeedHandle.refresh_static(check_listing=True)``. Raises
        the lasting errors of :func:`_listed_latest_url`.
        """
        return _raised(_listed_latest_url(await self._rows(), feed_id))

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
    async def get_gtfs_feeds_in(self, zone: Circle) -> list[PublicGtfsFeed]:
        """Get the GTFS schedule feeds whose bounding box meets the zone.

        As :meth:`MobilityDatabaseClient.get_gtfs_feeds_in`, from the
        export's rows (the same test on the same boxes, so the same answer
        for the same data, except where the class's differences apply:
        unpublished GBFS systems; boxes of zero width or height): exact,
        nearest first, then by id; a feed with no
        bounding box is in no zone, and a zone that holds no point gives
        ``[]`` without reading the export.
        """
        if not zone.bounding_boxes():
            return []
        rows = await self._rows()
        return feeds_in(zone, rows.gtfs)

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

        Filters as :meth:`MobilityDatabaseClient.get_gtfs_rt_feeds`: an
        empty ``entity_types`` matches no feed, ``[]`` without reading the
        export (the other arguments are checked first).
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
        if query.matches_nothing:
            return []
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

    @_typed
    async def get_gbfs_feeds_in(self, zone: Circle) -> list[PublicGbfsFeed]:
        """Get the GBFS feeds whose bounding box meets the zone.

        As :meth:`get_gtfs_feeds_in`, on the system's box. As
        :meth:`get_gbfs_feeds`, :class:`PublicCatalogParseError` when the export
        carries no GBFS feeds at all: it can't say none is in the zone.
        """
        if not zone.bounding_boxes():
            return []
        feeds = (await self._rows()).gbfs
        if not feeds:
            raise _no_gbfs(self._url)
        return feeds_in(zone, feeds)


async def _read(raw: bytes, shown: str | None) -> _Export:
    """Read the export off the event loop; PublicCatalogParseError if it is none."""
    try:
        parsed: tuple[CatalogRows, str] | None = await asyncio.to_thread(_parsed, raw)
    except CatalogFormatError as err:
        problem = str(err)
        parsed = None
    if parsed is None:
        # Outside the except: nothing of the parse rides along.
        raise PublicCatalogParseError(
            f"Public catalog unreadable: {problem}", url=shown
        )
    rows, digest = parsed
    return _Export(rows, digest, raw=raw)


def _parsed(raw: bytes) -> tuple[CatalogRows, str]:
    """Parse an export's body and hash it, on one worker thread."""
    return read_catalog(raw), hashlib.sha256(raw).hexdigest()


# The stored header fields a copy keeps: what revalidates it (validators),
# dates it, and says how long a 304 keeps it fresh.
_PERSISTED_FIELDS = (
    "age",
    "cache-control",
    "date",
    "etag",
    "expires",
    "last-modified",
    "vary",
)


def _persisted(fields: Fields) -> dict[str, tuple[str, ...]]:
    """Return the stored header fields a copy keeps, of ``fields``."""
    return {name: tuple(fields[name]) for name in _PERSISTED_FIELDS if name in fields}


def _copy_meta(
    url: str, answered: str | None, digest: str, fields: dict[str, tuple[str, ...]]
) -> dict[str, object]:
    """Return a copy's metadata, as :func:`_read_copy` reads it back."""
    return {
        "url": url,
        "answered": answered,
        "sha256": digest,
        "fields": {name: list(values) for name, values in fields.items()},
    }


def _copy_paths(root: Path, url: str) -> tuple[Path, Path]:
    """Return the body and metadata paths of the copy for ``url`` under ``root``."""
    name = hashlib.sha256(url.encode()).hexdigest()[:16]
    directory = root / EXPORT_DIR
    return directory / f"{name}.csv", directory / f"{name}.json"


def _copyable(stored: Stored[_Export]) -> bool:
    """Whether a copy can stand for ``stored``: unredirected, with a validator.

    A copy can't record the freshness of each hop of a redirect, and one
    without a validator could never be revalidated.
    """
    return (
        not stored.redirected
        and stored.url is not None
        and Validators.from_fields(stored.fields) is not None
    )


def _write_copy(
    root: Path, url: str, raw: bytes, meta: dict[str, object], held: Ticket | None
) -> Path:
    """Write the export's copy under the purge registry (worker thread).

    The body first, then the metadata naming its SHA-256: a reader racing
    a writer sees a digest that doesn't match and reads no copy. ``held``
    is the ticket taken before the body was requested (None: take one
    now). A purge since raises :class:`DirectoryPurgedError` at once; one
    meanwhile, once the write ends (it waits for the write, then deletes
    what was written).
    """
    body, meta_path = _copy_paths(root, url)
    if held is None:
        held = ticket(root, body.parent)

    def write() -> Path:
        body.parent.mkdir(parents=True, exist_ok=True)
        replace_file(body, raw)
        replace_file(meta_path, json.dumps(meta).encode())
        return body

    return run(held, write)


def _write_fields(body: Path, meta: dict[str, object], digest: str) -> None:
    """Write a copy's metadata again, under the purge registry (worker thread).

    The body at ``body`` stays as it is. Only metadata naming ``digest``
    is replaced: any other is another client's copy on this cache_dir,
    and none at all means the copy is gone (metadata without its body is
    no copy, so the directory is never made either). The write is atomic,
    so a reader sees the old metadata or the new; one that fails removes
    the old, so no restart seeds fields a 304 has since replaced. A purge
    of the cache meanwhile raises :class:`DirectoryPurgedError` (it waits
    for the write, then deletes the copy).
    """
    meta_path = body.with_suffix(".json")
    held = ticket(body.parent.parent, body.parent)

    def write() -> None:
        if _copy_digest(meta_path) != digest:
            return
        try:
            replace_file(meta_path, json.dumps(meta).encode())
        except OSError:
            meta_path.unlink(missing_ok=True)
            raise

    run(held, write)


def _drop_copy(root: Path, url: str, digest: str | None) -> None:
    """Remove the copy for ``url``, under the purge registry (worker thread).

    The metadata first, so no reader finds metadata without its body, then
    the body: without its metadata no client can use it, and it is
    megabytes. With ``digest``, only a copy whose metadata names it (any
    other is another client's).
    """
    body, meta_path = _copy_paths(root, url)
    held = ticket(root, body.parent)

    def drop() -> None:
        if digest is not None and _copy_digest(meta_path) != digest:
            return
        meta_path.unlink(missing_ok=True)
        body.unlink(missing_ok=True)

    run(held, drop)


def _copy_digest(meta_path: Path) -> object:
    """Return what a copy's metadata names as its SHA-256; None if unreadable."""
    try:
        meta = json.loads(meta_path.read_bytes())
    except (OSError, ValueError):
        return None
    return meta.get("sha256") if isinstance(meta, dict) else None


def _read_copy(
    root: Path, url: str
) -> tuple[str, str, dict[str, tuple[str, ...]], Path] | None:
    """Return the copy's digest, answering URL, fields and body path, or None.

    Reads only the metadata (worker thread): the body is read, and checked
    against the digest, when a 304 says it is still current. None when
    there is no usable copy, or it was kept for another URL.
    """
    body, meta_path = _copy_paths(root, url)
    try:
        meta = json.loads(meta_path.read_bytes())
    except (OSError, ValueError):
        return None
    if not isinstance(meta, dict) or meta.get("url") != url or not body.is_file():
        return None
    digest = meta.get("sha256")
    answered = meta.get("answered")
    fields = _kept_fields(meta.get("fields"))
    if not (isinstance(digest, str) and isinstance(answered, str)) or fields is None:
        return None
    return digest, answered, fields, body


def _kept_fields(fields: object) -> dict[str, tuple[str, ...]] | None:
    """Return a copy's header fields, checked: None unless each is a kept field."""
    if not isinstance(fields, dict):
        return None
    kept: dict[str, tuple[str, ...]] = {}
    for name, values in fields.items():
        if (
            name not in _PERSISTED_FIELDS
            or not isinstance(values, list)
            or not all(isinstance(value, str) for value in values)
        ):
            return None
        kept[name] = tuple(values)
    return kept


def _reread(path: Path, digest: str) -> CatalogRows | None:
    """Read the copy's body back; None when it no longer matches its digest."""
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        return None
    return read_catalog(raw)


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


def _gtfs_rt_feeds_of(
    rows: CatalogRows, key: str, url: str
) -> list[PublicGtfsRtFeed] | Exception:
    """Return the realtime feeds referencing GTFS feed ``key``, or the error."""
    found = _lookup(rows, key, PublicGtfsFeed, url)
    if isinstance(found, Exception):
        return found
    return list(rows.gtfs_rt_by_static.get(key, ()))


def _no_gbfs(url: str) -> PublicCatalogParseError:
    """Return the error for an export carrying no GBFS feeds at all.

    An export without a GBFS section (one written before mobility-feed-api
    exported GBFS) can't tell whether a system exists: neither an empty
    list nor NotFound would be true.
    """
    return PublicCatalogParseError(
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
    # The API's feed.gtfs_rt_feeds relationship (which keeps rows
    # without entity types), live siblings only (see _realtime_sources).
    rt_feeds = [
        candidate
        for candidate in rows.gtfs_rt_by_static.get(static_feed.id, ())
        if is_live(candidate)
    ]
    return static_feed, latest_url, rt_feeds


def _listed_latest_url(rows: CatalogRows, feed_id: str) -> str | Exception:
    """Return the hosted dataset URL the export lists for GTFS feed ``feed_id``.

    Or the lasting error saying why it can't serve the feed: not listed
    (:class:`MobilityDatabaseNotFoundError`), listed as another kind of
    feed (:class:`WrongFeedTypeError`), or listed without a hosted copy
    (:class:`StaticDataUnavailableError`).
    """
    feed = rows.by_id.get(feed_id)
    if feed is None:
        return MobilityDatabaseNotFoundError(f"Feed {feed_id} is no longer listed")
    if not isinstance(feed, PublicGtfsFeed):
        kind = "GBFS" if isinstance(feed, PublicGbfsFeed) else "GTFS Realtime"
        return WrongFeedTypeError(f"Feed {feed_id} is listed as {kind}, not GTFS")
    if feed.latest_url is None:
        return StaticDataUnavailableError("The feed has no hosted static dataset")
    return feed.latest_url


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
    literal backslash here. The pattern matches a whole string lower-cased
    by :func:`_lower` (``fullmatch``), as the value is.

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
    characters = iter(_lower(value))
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
    return value is not None and pattern.fullmatch(_lower(value)) is not None


# The two characters whose str.lower isn't their simple (one-character,
# context-free) lowercase mapping: Σ ending a word lowers to ς (Unicode's
# Final_Sigma rule, the only context str.lower reads), and İ to i and a
# combining dot (U+0307), its full mapping.
_SIMPLE_LOWER = str.maketrans(
    {"\N{GREEK CAPITAL LETTER SIGMA}": "\N{GREEK SMALL LETTER SIGMA}", "İ": "i"}
)


def _lower(text: str) -> str:
    """Return ``text`` with each character lowered alone, by its simple mapping.

    As Postgres's ``lower()`` under a libc locale (``towlower`` on each
    character), which the API's ``ILIKE`` applies to both the value and
    the pattern. Not case folding: ``ß`` stays one character (``_``
    matches it) and is no ``ss``, as there.
    """
    return text.translate(_SIMPLE_LOWER).lower()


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
        ``entity_types`` follows the library's filter rule, as the catalog
        client does, not the API: None is no filter, an empty one matches
        no feed (see :attr:`matches_nothing`), where the API drops it.
        """
        # As the catalog client checks them beside an empty list filter.
        _check_paging(limit, offset, max_limit)
        if limit is None:
            limit = max_limit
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
            entity_types=None if entity_types is None else frozenset(entity_types),
        )

    @property
    def matches_nothing(self) -> bool:
        """Whether no feed can pass: an empty ``entity_types`` was given.

        The call is then ``[]`` without reading the export, as the catalog
        client's is without a request.
        """
        return self.entity_types == frozenset()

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
        """Whether the feed has any of the asked entity types (of none: no)."""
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
