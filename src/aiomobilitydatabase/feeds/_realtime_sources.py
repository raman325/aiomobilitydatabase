"""Which realtime sources a transit handle fetches, and where an API key goes.

One rule for both factories, the handle and consumers listing feeds; it
needs no protobuf, so a GBFS-only install can import it.

A feed is *live* when the catalog still maintains it: its ``status`` is
unset or ``active`` (not deprecated, inactive, in development or planned
for the future), and no redirect names a feed replacing it. The rule is
public (:func:`is_live`) for every catalog and public catalog feed record;
GBFS records have no status, so only a redirect counts for them. A status word
this library doesn't know reads as None in the export's model, so such a
feed counts as live: an unknown word is no evidence the catalog stopped
maintaining it. (The API's ``GtfsRtFeed`` refuses an unknown status when
it is read, so none reaches this check.) A handle fetches a live sibling
that has a ``producer_url`` and declares entity types.
"""

from __future__ import annotations

from .._http import is_text, is_token
from ..models import (
    BasicFeed,
    Feed,
    FeedStatus,
    GbfsFeed,
    GtfsFeed,
    GtfsRtFeed,
    SearchFeedItemResult,
)
from ._text import plain_text
from ._urls import _has_credentials, http_url_problem
from .models import PublicGbfsFeed, PublicGtfsFeed, PublicGtfsRtFeed

# Every feed record the catalog API and the public catalog return: the
# API's are a Feed (GtfsFeed and GtfsRtFeed build on it) or, without a
# status, a BasicFeed (GbfsFeed, and get_feeds()' GBFS records).
type FeedRecord = (
    Feed
    | GtfsFeed
    | GtfsRtFeed
    | BasicFeed
    | GbfsFeed
    | SearchFeedItemResult
    | PublicGtfsFeed
    | PublicGtfsRtFeed
    | PublicGbfsFeed
)
# Checked first: a Feed is a BasicFeed too.
_WITH_STATUS = (Feed, SearchFeedItemResult, PublicGtfsFeed, PublicGtfsRtFeed)
_REDIRECTS_ONLY = (BasicFeed, PublicGbfsFeed)

AUTH_TYPE_QUERY_PARAM = 1
AUTH_TYPE_HEADER = 2

# Header names catalog data may not use for an API key: each one changes
# where the request goes, how it is framed, or what is answered (RFC 9110
# sections 7.2, 7.6.1, 8.6, 13 and 14; RFC 9112 section 6), so a key under
# it is a different request -- or reaches a proxy instead of the producer.
RESERVED_HEADERS = frozenset(
    {
        "connection",
        "content-encoding",
        "content-length",
        "content-type",
        "expect",
        "host",
        "if-match",
        "if-modified-since",
        "if-none-match",
        "if-range",
        "if-unmodified-since",
        "keep-alive",
        "proxy-authorization",
        "proxy-connection",
        "range",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)


def places_key(auth_type: int | None, api_key_name: str | None) -> bool:
    """Whether a source with this auth names where an API key goes.

    Its authentication type is a query parameter or a header, and its
    ``api_key_parameter_name`` names one: a blank name names nothing, as
    an absent one (:func:`~._text.plain_text`). The one rule
    :func:`key_applies` and :func:`takes_api_key` both follow.
    """
    return (
        auth_type in (AUTH_TYPE_QUERY_PARAM, AUTH_TYPE_HEADER)
        and plain_text(api_key_name) is not None
    )


def key_applies(
    auth_type: int | None, api_key_name: str | None, api_key: str | None
) -> bool:
    """Whether a request to a source with this auth carries ``api_key``.

    The key goes out only when there is one and the source names where it
    belongs (:func:`places_key`).
    """
    return api_key is not None and places_key(auth_type, api_key_name)


def key_name_problem(auth_type: int | None, api_key_name: str) -> str | None:
    """Why a key can't go under ``api_key_name``; None when it can.

    The name is catalog data, and a bad one doesn't always raise: yarl
    drops a lone surrogate from a query name, and compiled aiohttp from a
    header name (or sends X:Key, which the server reads as X) -- a
    different request, not an error. The text keeps the name out.
    """
    if auth_type == AUTH_TYPE_QUERY_PARAM and not is_text(api_key_name):
        return "The feed's api_key_parameter_name isn't text"
    if auth_type == AUTH_TYPE_HEADER:
        if not is_token(api_key_name):
            return "The feed's api_key_parameter_name is no header field name"
        if api_key_name.lower() in RESERVED_HEADERS:
            return (
                "The feed's api_key_parameter_name names a header that "
                "changes the request, not one an API key can go in"
            )
    return None


# One request carries one Authorization field: a key placed there and the
# URL's own credentials (sent as Basic auth) can't both go.
CREDENTIALS_BESIDE_AUTHORIZATION = (
    "The URL's credentials and an Authorization header can't both be sent"
)


def key_refusal(auth_type: int | None, api_key_name: str, url: str) -> str | None:
    """Why a request to ``url`` placing a key under ``api_key_name`` is refused.

    None when it is sent. Refused before anything goes out: a name a key
    can't go under (:func:`key_name_problem`), or a key in Authorization
    beside credentials in ``url`` -- the key is the caller's and the
    credentials the data's, and neither is the library's to drop. The one
    rule :func:`takes_api_key` and the request both follow.
    """
    problem = key_name_problem(auth_type, api_key_name)
    if problem is not None:
        return problem
    if (
        auth_type == AUTH_TYPE_HEADER
        and api_key_name.lower() == "authorization"
        and _has_credentials(url)
    ):
        return CREDENTIALS_BESIDE_AUTHORIZATION
    return None


def is_live(feed: FeedRecord) -> bool:
    """Whether the catalog still maintains this feed.

    Its ``status`` is unset or ``active``, and no redirect names a
    replacement (a redirect without a ``target_id`` names none). An export
    status this library doesn't know reads as None: live. A GBFS record has
    no status, so only a redirect counts. This is the rule a transit handle
    picks the realtime siblings it fetches by. Takes any feed record of the
    catalog API (``Feed`` and ``BasicFeed``, as ``get_feeds()`` and
    ``get_feed()`` return them; ``GtfsFeed``, ``GtfsRtFeed``, ``GbfsFeed``;
    ``SearchFeedItemResult``) or of the public catalog (``PublicGtfsFeed``,
    ``PublicGtfsRtFeed``, ``PublicGbfsFeed``); anything else raises
    ``TypeError``. A ``BasicFeed`` has no status, so only a redirect
    counts.
    """
    if isinstance(feed, _WITH_STATUS):
        if feed.status not in (None, FeedStatus.ACTIVE):
            return False
    elif not isinstance(feed, _REDIRECTS_ONLY):
        raise TypeError(f"feed must be a feed record, not {type(feed).__name__}")
    return not any(redirect.target_id for redirect in feed.redirects or ())


def fetched(feed: GtfsRtFeed | PublicGtfsRtFeed) -> bool:
    """Whether a handle fetches this sibling: live, with a URL and entity types."""
    source = feed.source_info
    return (
        is_live(feed)
        and source is not None
        and bool(source.producer_url)
        and bool(feed.entity_types)
    )


def takes_api_key(feed: GtfsRtFeed | PublicGtfsRtFeed) -> bool:
    """Whether a transit handle sends its ``api_key`` to this realtime feed.

    True for a feed a handle fetches (live, with a ``producer_url`` and
    entity types) whose ``source_info`` places a key: authentication type
    1 (query parameter) or 2 (header) and an ``api_key_parameter_name`` a
    key can go under -- not blank (see :func:`places_key`), nor one
    :func:`key_name_problem` refuses -- to a ``producer_url``
    a request can be made to. A handle refuses any other request before it
    is sent -- a key under another name, a URL it can't fetch, a key in
    Authorization beside credentials in the URL -- so for such a feed this
    is False: its key would never go out.
    Whether a key is set doesn't matter: this says where one would go.
    Anything but a realtime feed record raises ``TypeError``.
    """
    if not isinstance(feed, (GtfsRtFeed, PublicGtfsRtFeed)):
        raise TypeError(
            f"feed must be a GtfsRtFeed or PublicGtfsRtFeed, not {type(feed).__name__}"
        )
    source = feed.source_info
    if (
        not fetched(feed)
        or source is None
        or source.producer_url is None
        or source.api_key_parameter_name is None
        or not places_key(source.authentication_type, source.api_key_parameter_name)
        or http_url_problem(source.producer_url) is not None
    ):
        return False
    return (
        key_refusal(
            source.authentication_type,
            source.api_key_parameter_name,
            source.producer_url,
        )
        is None
    )
