"""Exceptions for the feeds subpackage."""

from __future__ import annotations

import sqlite3

from ..exceptions import MobilityDatabaseError


class MobilityFeedsError(MobilityDatabaseError):
    """Base exception for all feeds errors.

    Subclasses :class:`~aiomobilitydatabase.exceptions.MobilityDatabaseError`
    so callers can catch a single root exception across both the catalog and
    the feeds layer.
    """


class SourceConnectionError(MobilityFeedsError):
    """A producer or GBFS endpoint could not be reached or errored.

    The message is the library's own: never a URL, a response body or
    another library's error text, any of which can carry a credential.
    ``status`` is the HTTP status when there was one, and ``url`` the URL
    asked for without its credentials, query or fragment (None when it
    doesn't parse).
    """

    def __init__(
        self, message: str, *, status: int | None = None, url: str | None = None
    ) -> None:
        """Initialize with a message, and the HTTP status and URL when known."""
        super().__init__(message)
        self.status = status
        self.url = url


class SourceAuthenticationError(MobilityFeedsError):
    """The producer rejected the request's credentials, or their lack (401/403).

    Raised for a 401 or 403 on every fetch: a GTFS-RT feed, a static
    dataset, a GBFS document and the public catalog export. It is not a
    :class:`SourceConnectionError`. ``status`` is that status, and ``url``
    the URL asked for without its credentials, query or fragment.
    ``credentials_sent`` is whether the request that was rejected carried
    the caller's credentials: the ``api_key``, any of the ``headers`` given
    (the library can't tell which of them are credentials), or credentials
    in a URL the caller passed (a ``get_transit_feed_from_urls`` URL, a
    GBFS discovery URL -- also where they are carried to a file at its
    origin -- ``public_catalog_url``) -- not in one taken from
    the catalog or a producer's data, nor a key in a URL's query, which
    can't be told from any other parameter. False when there were none,
    or a redirect left them behind (a
    hop to another origin sheds the key header, the Authorization, Cookie
    and Proxy-Authorization headers and a URL's credentials; any redirect,
    a query-parameter key, unless its Location repeats the key's name with
    exactly its value).
    """

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        url: str | None = None,
        credentials_sent: bool = False,
    ) -> None:
        """Initialize with a message, status, URL, and whether credentials went."""
        super().__init__(message)
        self.status = status
        self.url = url
        self.credentials_sent = credentials_sent


class FeedParseError(MobilityFeedsError):
    """A feed payload could not be parsed (protobuf, GBFS JSON, or GTFS zip).

    ``url`` is the document's URL, without credentials, query or fragment,
    when one was fetched (None otherwise).
    """

    def __init__(self, message: str, *, url: str | None = None) -> None:
        """Initialize with a message and, for a fetched document, its URL."""
        super().__init__(message)
        self.url = url


class PublicCatalogParseError(FeedParseError):
    """The public catalog export couldn't answer: it was unreadable.

    Raised by :class:`~.public_catalog.PublicCatalog` lookups (and the
    client's ``public_catalog`` factories) when the export fetched is no
    export, when it was released while being read (a race with its
    expiry, three times over), and, for a GBFS lookup, when it carries no
    GBFS feeds at all. ``url`` is the export's. It passes: nothing about
    the feed asked for is wrong, and MobilityData republishes the export,
    so a later attempt can succeed. Still a :class:`FeedParseError`.
    """


class StaticDataUnavailableError(MobilityFeedsError):
    """The feed has no usable hosted static dataset.

    From the catalog API or the public catalog this lasts until the catalog
    changes (no hosted dataset, a realtime feed referencing no static feed,
    or one that isn't GTFS). The passing cases are the subclass
    :class:`StaticDataInterruptedError`.
    """


class StaticDataInterruptedError(StaticDataUnavailableError):
    """The static index couldn't be opened this time; a later attempt can succeed.

    Concurrent builds of another dataset kept replacing this one's, or a
    purge of the feed's cache ran meanwhile (from any client in the
    process). Nothing about the feed is wrong. (A handle closed during a
    refresh raises nothing: ``TransitFeedHandle.refresh_static()`` returns
    False.)
    """


class WrongFeedTypeError(MobilityFeedsError, ValueError):
    """The feed id names a feed of another type than the method serves.

    A GBFS id given to a transit factory, for instance. Still a
    ``ValueError``, which it was before it had a type of its own.
    """


class FeedClosedError(MobilityFeedsError, sqlite3.ProgrammingError):
    """A query was made on a transit handle after ``close()``.

    Raised by every query (each ``get_*`` method of
    ``TransitFeedHandle``) once the handle is closed: on entry, before any
    request or read, or at the next index read or realtime request of one
    already running. Still a ``sqlite3.ProgrammingError``, which is what
    it was before it had a type of its own, with the same message.
    """
