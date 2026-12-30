"""Facade client that hands out per-feed handles."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Self

import aiohttp
from yarl import URL

from .._http import URL_ERRORS
from ..client import MobilityDatabaseClient
from ..const import PROD_BASE_URL
from ..exceptions import MobilityDatabaseError
from ._cache_dirs import purge_cache as _purge_cache
from ._extra import load_transit_handle
from ._urls import require_caller_inputs, require_http_url_setting
from .const import DEFAULT_TIMEOUT_SECONDS, PROD_PUBLIC_CATALOG_URL
from .gbfs import GbfsFeedHandle
from .models import StaticBuildProgress
from .public_catalog import PublicCatalog

if TYPE_CHECKING:
    from .transit import TransitFeedHandle


def _is_production(base_url: object) -> bool:
    """Whether ``base_url`` names the production catalog API.

    None (the catalog client's default), or the production URL compared
    as a URL: scheme and host in any case, an explicit default port, and a
    trailing slash are the same. Anything else, a URL that doesn't parse or
    a non-``str`` included, is not (the catalog client checks base_url).
    """
    if base_url is None:
        return True
    if not isinstance(base_url, str):
        return False
    try:
        given = _url_identity(URL(base_url))
    except URL_ERRORS:
        return False
    return given == _url_identity(URL(PROD_BASE_URL))


def _url_identity(url: URL) -> tuple[object, ...]:
    """Return what :func:`_is_production` compares of a URL."""
    return (
        url.scheme.lower(),
        (url.host or "").lower(),
        url.port,  # the scheme's default when none is written
        url.path.rstrip("/"),
        url.raw_user,
        url.raw_password,
        url.raw_query_string,
        url.raw_fragment,
    )


class MobilityFeedsClient:
    """Entry point: wraps the catalog client and creates feed handles.

    If ``session`` is not provided, one is lazily created and owned (closed
    by :meth:`close`); an injected session is never closed. The inner
    catalog client always receives the shared session, so all HTTP —
    catalog, GTFS-RT, GBFS, zip downloads — flows through one pool.

    ``refresh_token`` is only needed for catalog operations (feed-ID
    resolution, search, :attr:`catalog`); the direct-URL methods
    (:meth:`get_transit_feed_from_urls`, :meth:`get_gbfs_feed_from_url`)
    never touch the catalog and work on a tokenless client.
    :attr:`public_catalog` reads the public catalog export and needs no
    token either.
    """

    def __init__(
        self,
        refresh_token: str | None = None,
        session: aiohttp.ClientSession | None = None,
        *,
        cache_dir: Path | str | None = None,
        base_url: str | None = None,
        request_timeout: float = DEFAULT_TIMEOUT_SECONDS,
        public_catalog_url: str | None = None,
    ) -> None:
        """Initialize the client. Performs no I/O.

        ``public_catalog_url`` is the export :attr:`public_catalog` reads.
        By default it is the production catalog's, when ``base_url`` is
        production's (or None); with another ``base_url`` it must be given,
        as only production's export is kept current. One that isn't a
        ``str`` raises ``TypeError``, one no request can be made to (not an
        http(s) URL with a host) ``ValueError``.
        """
        if public_catalog_url is not None:
            require_http_url_setting(public_catalog_url, "public_catalog_url")
        self._refresh_token = refresh_token
        self._session = session
        self._owns_session = session is None
        self._base_url = base_url
        self._timeout = request_timeout
        self._public_catalog_url = public_catalog_url
        self._catalog: MobilityDatabaseClient | None = None
        self._public_catalog: PublicCatalog | None = None
        self._cache_dir = Path(cache_dir) if cache_dir is not None else None

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit the async context manager, closing owned resources."""
        await self.close()

    async def close(self) -> None:
        """Close owned resources. Idempotent; injected sessions untouched."""
        if self._catalog is not None:
            await self._catalog.close()
            self._catalog = None
        # The catalog itself stays, its export released: the one catalog this
        # client hands out, so one kept past close() and used again is
        # released by the next close() too.
        if self._public_catalog is not None:
            await self._public_catalog._drop_export()  # deliberate friend access
        if (
            self._owns_session
            and self._session is not None
            and not self._session.closed
        ):
            await self._session.close()
            self._session = None

    def _get_session(self) -> aiohttp.ClientSession:
        """Return the shared session, lazily creating an owned one."""
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    @property
    def catalog(self) -> MobilityDatabaseClient:
        """The underlying Mobility Database catalog client (shared session).

        Raises :class:`MobilityDatabaseError` when the client was
        constructed without a refresh token: only catalog operations need
        one, so the failure is raised here (at first catalog use) rather
        than at construction, keeping tokenless direct-URL usage valid.

        It never owns a session: each request takes this client's, so one
        kept past :meth:`close` goes on as a feed handle does, on the
        session :meth:`close` leaves (a new owned one when it closed its
        own, which the next :meth:`close` closes). Its own ``close()``
        closes nothing. After :meth:`close` this property makes a new one.
        """
        if self._refresh_token is None:
            raise MobilityDatabaseError(
                "A refresh token is required for catalog operations"
            )
        if self._catalog is None:
            if self._base_url is not None:
                catalog = MobilityDatabaseClient(
                    self._refresh_token,
                    self._get_session(),
                    base_url=self._base_url,
                    request_timeout=self._timeout,
                )
            else:
                catalog = MobilityDatabaseClient(
                    self._refresh_token,
                    self._get_session(),
                    request_timeout=self._timeout,
                )
            # Each request asks this client for its session, as a feed
            # handle does: one kept past close() reopens an owned session.
            catalog._session_source = self._get_session  # deliberate friend access
            self._catalog = catalog
        return self._catalog

    @property
    def public_catalog(self) -> PublicCatalog:
        """The catalog's public export (no token), on the shared session.

        GTFS, GTFS Realtime and GBFS lookups with :attr:`catalog`'s filters,
        answering with the export's own models: see :class:`PublicCatalog`.
        Raises ``ValueError`` when no ``public_catalog_url`` was given and
        ``base_url`` isn't production's, or for an injected
        session the feeds layer can't send through (as
        :meth:`get_gbfs_feed_from_url` does). One catalog per client:
        :meth:`close` releases its export, and it goes on past
        :meth:`close` as a feed handle does, on the session :meth:`close`
        leaves (a new owned one when it closed its own); each later
        :meth:`close` releases it again.
        """
        if self._public_catalog is None:
            url = self._public_catalog_url
            if url is None:
                if not _is_production(self._base_url):
                    raise ValueError(
                        "no public catalog is known for this base_url: "
                        "pass public_catalog_url"
                    )
                url = PROD_PUBLIC_CATALOG_URL
            require_caller_inputs(self._get_session())
            self._public_catalog = PublicCatalog(self, url)
        return self._public_catalog

    @property
    def timeout_seconds(self) -> float:
        """Request timeout shared by handle fetches."""
        return self._timeout

    @property
    def cache_dir(self) -> Path | None:
        """Root of the on-disk static-index cache, or None for in-memory indexes."""
        return self._cache_dir

    async def purge_cache(self, feed_id: str | None = None) -> None:
        """Delete cached static data for one feed, or all feeds when None.

        Consumers call this on config-entry removal (and before re-pointing
        storage at a different feed). ``feed_id`` is either a catalog feed
        ID or a direct handle's url-derived ``url-<sha256(url)[:16]>`` key
        — exactly what :attr:`TransitFeedHandle.static_feed_id` returns in
        both cases. No-op without a cache_dir. Purging a feed that has no
        cache directory is a silent no-op, so repeated calls are
        idempotent; other filesystem errors (e.g. permissions) propagate
        to the caller.

        Raises ``ValueError`` unless ``feed_id`` resolves to a direct
        child of the cache directory. That rejects absolute paths, ``..``
        components and symlinked entries, but also the degenerate ids
        (``""``, ``"."``) that resolve to the cache root itself — a
        containment-only check accepts those, because every path is
        relative to itself, and would delete every feed's cache. Purging
        every feed likewise leaves a symlinked entry (and what it points
        at) alone.

        ``.public-catalog``, where the public catalog export is kept, is no
        feed's: naming it raises ``ValueError`` too, and only purging every
        feed deletes it.

        A purge stops and waits for writes in what it deletes, from any
        client in this process: a build of that feed running meanwhile
        stops at its next checkpoint, leaves no file behind, and its open
        raises :class:`StaticDataInterruptedError`. The whole purge,
        checks included, runs on a worker thread.

        A purge doesn't wait for open handles: their index connection
        stays open. On POSIX they keep reading the unlinked file until
        closed or refreshed; on Windows deleting an open index fails and
        this raises ``PermissionError``, so close the feed's handles
        before purging it there.
        """
        if self._cache_dir is None:
            return
        await asyncio.to_thread(_purge_cache, self._cache_dir, feed_id)

    async def get_transit_feed(
        self,
        feed_id: str,
        *,
        api_key: str | None = None,
        on_progress: Callable[[StaticBuildProgress], None] | None = None,
        rt_min_interval: timedelta = timedelta(0),
        skip_failed_realtime: bool = False,
    ) -> TransitFeedHandle:
        """Resolve a GTFS or GTFS-RT feed ID into a TransitFeedHandle.

        The handle fetches the live realtime siblings (status unset or
        active, not redirected); a realtime id that is itself not live
        still resolves its static feed.

        Realtime responses are reused only as the producer allows (its
        declared HTTP freshness, or a 304). ``rt_min_interval`` is an
        opt-in request budget for producers that declare no freshness at
        all: a parse from such a response is reused while younger than the
        interval. It never extends a declared lifetime (``no-cache``,
        ``max-age=0``, an expired ``max-age``/``Expires``) or ``no-store``.
        A negative interval raises ``ValueError``. A GBFS feed id raises
        :class:`WrongFeedTypeError` (a ``ValueError``).

        ``skip_failed_realtime`` makes a realtime source that fails to
        fetch or parse drop out of that query instead of raising, so its
        layer reads as schedule only. A rejection still raises when the
        request that was rejected carried the caller's credentials: the
        ``api_key``, or, for :meth:`get_transit_feed_from_urls`, any
        ``headers`` and credentials in a realtime URL the caller passed
        (``https://user:secret@host/...``). A redirect can leave them
        behind (a hop to another origin sheds the key header, the
        Authorization, Cookie and Proxy-Authorization headers and a URL's
        credentials; any redirect, a query-parameter key its Location
        doesn't repeat with the same value), and a key in a URL's query
        string can't be told from any other parameter: neither counts
        (:attr:`SourceAuthenticationError.credentials_sent`). Either way
        :attr:`TransitFeedHandle.realtime_errors` reports each layer's last
        fetch error.

        ``on_progress``, if given, must not raise: it is called inline and
        is NOT wrapped in a try/except, so a raising callback aborts this
        call -- its exception propagates out of ``get_transit_feed`` rather
        than being silently swallowed (fail-fast, not best-effort). This
        holds cleanly during the download phase, where each call happens
        directly on this coroutine's task. During the index-build phase
        (which runs in a worker thread), progress events are marshaled back
        via ``loop.call_soon_threadsafe`` -- a raising callback there still
        surfaces (as an unhandled exception in the event loop, reported via
        the loop's exception handler) but asynchronously, after the
        callback's own scheduling, so it cannot abort a build already in
        progress.
        """
        require_caller_inputs(self._get_session(), api_key=api_key)
        return await load_transit_handle().create(
            self,
            feed_id,
            api_key,
            on_progress,
            rt_min_interval=rt_min_interval,
            skip_failed_realtime=skip_failed_realtime,
        )

    async def get_transit_feed_from_urls(
        self,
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
        """Build a TransitFeedHandle from user-supplied URLs (no catalog).

        Returns the same handle type as :meth:`get_transit_feed`, so
        consumers built against catalog handles work unchanged. RT URLs
        are declared per layer, so each operation fetches only the sources
        that can serve it; a combined feed listed under several layers is
        deduplicated and fetched once per operation. If you don't know a
        producer's layer split, pass the same URL to every layer.
        ``headers`` apply to the static download and every RT fetch for
        the handle. The library follows redirects itself: a hop to another
        origin sheds Authorization, Cookie, Proxy-Authorization and URL
        credentials; other headers follow it.

        Dataset identity without a catalog: the download's own strong
        ETag (a HEAD reporting the same one skips the download); without
        one -- a weak ETag or a Last-Modified never names exact bytes -- a
        sha256 of the downloaded bytes.
        The on-disk cache key is ``url-<sha256(static_url)[:16]>`` (also
        exposed as the handle's ``static_feed_id``, accepted by
        :meth:`purge_cache`). ``on_progress``, ``rt_min_interval`` and
        ``skip_failed_realtime`` follow the same contracts as
        :meth:`get_transit_feed`.
        """
        require_caller_inputs(
            self._get_session(),
            [
                static_url,
                *(trip_updates_urls or ()),
                *(vehicle_positions_urls or ()),
                *(service_alerts_urls or ()),
            ],
            headers,
        )
        return await load_transit_handle().create_from_urls(
            self,
            static_url,
            trip_updates_urls=trip_updates_urls,
            vehicle_positions_urls=vehicle_positions_urls,
            service_alerts_urls=service_alerts_urls,
            headers=headers,
            on_progress=on_progress,
            rt_min_interval=rt_min_interval,
            skip_failed_realtime=skip_failed_realtime,
        )

    async def get_gbfs_feed(self, feed_id: str) -> GbfsFeedHandle:
        """Resolve a GBFS feed ID into a GbfsFeedHandle."""
        require_caller_inputs(self._get_session())
        return await GbfsFeedHandle.create(self, feed_id)

    async def get_gbfs_feed_from_url(
        self,
        discovery_url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> GbfsFeedHandle:
        """Build a GbfsFeedHandle from a GBFS auto-discovery URL (no catalog).

        ``discovery_url`` is the system's standard ``gbfs.json`` entry
        point; its published feed list replaces catalog endpoint
        resolution. Returns the same handle type as :meth:`get_gbfs_feed`.
        ``headers`` apply to the discovery fetch and every document fetch
        for the handle, except that Authorization, Cookie and
        Proxy-Authorization go only to documents at the discovery URL's
        origin: the documents' URLs are the producer's data. A name that
        isn't an HTTP token, or a value that isn't visible ASCII, raises
        ``ValueError``. Credentials in ``discovery_url`` (Basic auth; an
        Authorization header can't go beside them) go to the documents at
        its origin too, and a document URL with credentials of its own is
        fetched with those instead. The library follows redirects itself:
        a hop to another origin sheds Authorization, Cookie,
        Proxy-Authorization and URL credentials; other headers follow it.
        See :meth:`GbfsFeedHandle.create_from_url`.
        """
        require_caller_inputs(self._get_session(), [discovery_url], headers)
        return await GbfsFeedHandle.create_from_url(self, discovery_url, headers)
