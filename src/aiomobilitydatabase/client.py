"""Async client for the Mobility Database catalog API."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import inspect
import ipaddress
import math
import re
import types
import typing
from collections.abc import Callable, Coroutine, Iterable, Sequence
from datetime import UTC, datetime, timedelta
from enum import Enum
from http import HTTPStatus
from types import TracebackType
from typing import Any, Final, Self, cast
from urllib.parse import quote

import aiohttp
from mashumaro import DataClassDictMixin
from yarl import URL

from ._geo import Circle, feeds_in
from ._http import URL_ERRORS, require_session, require_text
from ._json import loads as json_loads
from ._payload import mismatch
from ._transport import Answer, exchange
from .const import (
    DEFAULT_TIMEOUT_SECONDS,
    PROD_BASE_URL,
    TOKEN_EXPIRY_SKEW_SECONDS,
    TOKEN_PATH,
)
from .exceptions import (
    MobilityDatabaseApiError,
    MobilityDatabaseAuthenticationError,
    MobilityDatabaseConnectionError,
    MobilityDatabaseNotFoundError,
    MobilityDatabaseRateLimitError,
)
from .models import (
    AccessToken,
    BasicFeed,
    BoundingBox,
    BoundingFilterMethod,
    DataType,
    EntityType,
    Feed,
    FeedReliabilityReport,
    FeedStatus,
    GbfsFeed,
    GbfsVersion,
    GbfsVersionSource,
    GtfsDataset,
    GtfsFeed,
    GtfsFeedAvailability,
    GtfsFeedContinuousCoverage,
    GtfsFeedValidationReports,
    GtfsRtFeed,
    License,
    LicenseWithRules,
    LocationSearchResults,
    LocationType,
    MatchingLicense,
    Metadata,
    NoticeSeverity,
    SearchResults,
    SortOrder,
)

# The API's paging bounds (mobility-feed-api's OpenAPI spec,
# docs/DatabaseCatalogAPI.yaml: each list's ``limit`` has ``minimum: 0``,
# ``maximum: N`` and ``default: N``, ``offset`` ``minimum: 0``; the server
# generated from it, feeds_api.py, takes ``limit`` as ``Query(N, ge=0,
# le=N)``): each endpoint's default limit is also its largest.
_GTFS_FEEDS_MAX_LIMIT = 2500
_GTFS_RT_FEEDS_MAX_LIMIT = 1000
_GBFS_FEEDS_MAX_LIMIT = 500
_SEARCH_MAX_LIMIT = 3500


def _require_catalog_session(session: aiohttp.ClientSession) -> None:
    """Raise ValueError for an injected session the client can't use.

    The shared policy (:func:`._http.require_session`: no credential
    defaults, sendable headers), and no ``base_url``: aiohttp before 3.14
    then refuses the absolute URLs the client requests.
    """
    require_session(session)
    if getattr(session, "_base_url", None) is not None:
        raise ValueError("the session has a base_url; pass base_url= instead")


def _require_base_url(base_url: str) -> str:
    """Return ``base_url`` without a trailing slash; ValueError if unusable.

    An http(s) URL with a host and nothing a request path can't follow
    (credentials would be sent as Basic auth beside the Bearer token; a
    query or fragment would swallow every path). RFC 6750 section 5.3: a
    bearer token travels over TLS only, so plain http is for loopback.
    """
    try:
        parsed = URL(base_url)
        host = parsed.host
    except URL_ERRORS:
        parsed = None
    if parsed is None:  # outside the except, quoting nothing: it may hold a password
        raise ValueError("base_url is no URL")
    if parsed.scheme not in ("http", "https") or not host:
        raise ValueError("base_url must be an http(s) URL with a host")
    if parsed.user is not None or parsed.raw_password is not None:
        raise ValueError("base_url must not hold credentials")
    if (
        parsed.raw_query_string
        or parsed.raw_fragment
        or "?" in base_url
        or "#" in base_url
    ):
        raise ValueError("base_url must not hold a query or fragment")
    if parsed.scheme == "http" and not _is_loopback(host):
        raise ValueError("base_url must be https: bearer tokens travel over TLS only")
    return base_url.rstrip("/")


def _timeout_seconds(request_timeout: object) -> float:
    """Return ``request_timeout`` as float seconds; ValueError if unusable.

    A positive number a deadline can be scheduled with: asyncio can't
    schedule an infinite one (nor an int past float's range, which compares
    below infinity), so every request would fail with OverflowError as the
    API's fault.
    """
    seconds = math.nan
    if isinstance(request_timeout, bool) or not isinstance(
        request_timeout, int | float
    ):
        raise TypeError("request_timeout must be a number of seconds")
    try:
        seconds = float(request_timeout)
    except OverflowError:
        seconds = math.inf
    if not 0 < seconds < math.inf:
        raise ValueError("request_timeout must be a finite positive number of seconds")
    return seconds


def _is_loopback(host: str) -> bool:
    """Whether a host names this machine (where plain http stays local)."""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _fits(value: Any, expected: Any) -> bool:
    """Whether ``value`` is of the annotated type ``expected``.

    The annotations the catalog methods use: a union (``X | None``), a
    class, ``list[T]`` (a list or tuple of T, as the encoder takes) and a
    fixed-length ``tuple``. A bool is no int (``limit=True``), and an int is
    a float, as typing reads it.
    """
    origin = typing.get_origin(expected)
    arguments = typing.get_args(expected)
    if origin in (types.UnionType, typing.Union):
        return any(_fits(value, arm) for arm in arguments)
    if origin in (list, tuple):
        if not isinstance(value, list | tuple):
            return False
        # list[T]: any number of T; tuple[A, B]: exactly an A and a B.
        items = arguments * len(value) if origin is list else arguments
        return len(value) == len(items) and all(map(_fits, value, items))
    if isinstance(value, bool) and expected is not bool:
        return False
    return isinstance(value, int | float if expected is float else expected)


def _typed[**P, R](
    method: Callable[P, Coroutine[Any, Any, R]],
) -> Callable[P, Coroutine[Any, Any, R]]:
    """Check a catalog method's arguments against its annotations.

    The encoder takes any value of a type some parameter takes, so
    ``limit=0.5``, ``limit="abc"`` or ``provider=7`` would reach the API as
    a filter it was never meant to be: the caller's TypeError instead,
    raised before any request. The annotations are read on the first call
    (they are strings until then).
    """
    signature = inspect.signature(method)
    expected: dict[str, Any] = {}

    @functools.wraps(method)
    async def checked(*args: P.args, **kwargs: P.kwargs) -> R:
        if not expected:
            hints = typing.get_type_hints(method)
            expected.update(
                (name, hints[name])
                for name in signature.parameters
                if name != "self" and name in hints
            )
        for name, value in signature.bind(*args, **kwargs).arguments.items():
            if name in expected and not _fits(value, expected[name]):
                shown = method.__annotations__[name]  # as written: "int | None"
                raise TypeError(f"{name} must be {shown}, not {type(value).__name__}")
        return await method(*args, **kwargs)

    return checked


class _Repeated(tuple[Any, ...]):
    """A multi-value filter the API takes as its parameter repeated.

    OpenAPI's form style with ``explode`` (its default): ``severity=ERROR&
    severity=WARNING``, where the filters declaring ``explode: false`` take
    one comma-separated value instead (a plain list or tuple here).
    """

    __slots__ = ()


def _encode_value(value: Any) -> str | tuple[str, ...]:
    """Encode one query parameter value: a scalar, or a list or tuple of them.

    A list is the API's comma-separated multi-value filter, so an item that
    holds a comma itself would be read as two: the caller's ValueError.
    """
    if isinstance(value, _Repeated):
        return tuple(_encode_scalar(item) for item in value)  # sent repeated
    if not isinstance(value, list | tuple):
        return _encode_scalar(value)
    items = [_encode_scalar(item) for item in value]
    if any("," in item for item in items):
        raise ValueError("a query list item holds a comma, which separates items")
    return ",".join(items)


def _encode_scalar(value: Any) -> str:
    """Encode one scalar, from an allowlist of the types the methods take.

    Anything else is the caller's TypeError (``str()`` of bytes or an object
    filtered on its repr), and a float that's no number the API can read
    (NaN, infinity) a ValueError -- raised before any request is made.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Enum):
        return _encode_scalar(value.value)
    if isinstance(value, datetime):
        return _encode_datetime(value)
    # The base types' own spellings: a subclass's (numpy 2's np.float64
    # repr is "np.float64(2.5)") would be sent as the value.
    if isinstance(value, int):
        return int.__repr__(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("a query parameter is no finite number")
        return float.__repr__(value)
    if isinstance(value, str):
        return require_text(str.__str__(value), "a query parameter")
    raise TypeError(f"a query parameter can't be a {type(value).__name__}")


_DATETIME_FIELDS: Final = (
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "microsecond",
    "tzinfo",
)


def _encode_datetime(value: datetime) -> str:
    """Encode an aware datetime as RFC 3339, in UTC; ValueError otherwise.

    RFC 3339 section 5.6 requires an offset: a naive time names no instant,
    and the API would have to guess the zone. Sent in UTC: the same instant,
    and an offset RFC 3339 can write (hours and minutes; Python allows
    seconds, and isoformat writes "+00:19:32"). Errors are raised after the
    except block, in the library's words: a tzinfo's own (whatever a broken
    one raises) or an OverflowError (no UTC time datetime can hold) aren't
    passed on.

    As a plain ``datetime``, as numbers and text go through their base
    types: a subclass's ``utcoffset``, ``astimezone``, ``isoformat`` or
    ``__new__`` (``astimezone`` builds its result through ``type(self)``)
    would otherwise decide what is sent. Its fields are read through
    ``datetime``'s own descriptors.
    """
    try:
        plain = datetime(
            *(getattr(datetime, field).__get__(value) for field in _DATETIME_FIELDS),
            fold=datetime.fold.__get__(value),
        )
        aware = plain.utcoffset() is not None
        encoded = plain.astimezone(UTC).isoformat() if aware else None
    except OverflowError:
        failure = "a query datetime has no UTC time datetime can hold"
    except Exception:  # a tzinfo is the caller's code: anything it raises
        failure = "a query datetime's tzinfo gives no usable offset"
    else:
        if encoded is not None:
            return encoded
        failure = "a query datetime must be timezone-aware"
    raise ValueError(failure)


def _quote_segment(segment: str) -> str:
    """Percent-encode one path segment (an id) for safe URL interpolation.

    Every id interpolated into a request path (feed_id, license_id,
    dataset_id, ...) goes through this. ``safe=""`` quotes every character
    outside the unreserved set -- including "/" -- so an id containing "/",
    "?", "#", "%", spaces, or non-ASCII text always becomes exactly one path
    segment instead of injecting extra segments, a query string, or a
    fragment. Additive-safe: ids already restricted to unreserved characters
    (the overwhelming common case) are returned unchanged.

    Raises ``ValueError`` for ``""``, ``"."`` and ``".."``: no encoding
    makes them one segment. Empty, the path names the collection instead;
    the dot segments are removed when the URL is resolved (RFC 3986
    section 5.2.4), and percent-encoding them changes nothing, since
    ``%2E`` is the same unreserved ``.`` (section 2.3). ``TypeError`` for
    an id that isn't a ``str`` (``b".."`` would slip past that check).

    aiohttp's URL handling may send some sub-delimiters ``quote`` encoded
    (``;``, ``,``, ``@``, ``:``, ``=``...) as the characters themselves.
    That is still one segment, which the API decodes to the same id.
    """
    return quote(_require_id(segment), safe="")


def _require_id(segment: str) -> str:
    """Return an id as plain ``str`` text, or raise as :func:`_quote_segment`.

    ``TypeError`` for a non-``str``; ``ValueError`` for ``""``, ``"."``,
    ``".."`` (no path segment) and for text with a lone surrogate.
    """
    if not isinstance(segment, str):
        raise TypeError(f"an id must be a str, not {type(segment).__name__}")
    # Its text, not a subclass's: an __eq__ or encode of its own would slip
    # ".." past the check below, or send other text.
    segment = str.__str__(segment)
    if segment in ("", ".", ".."):
        raise ValueError(f"{segment!r} cannot be sent as an id: it is no path segment")
    return require_text(segment, "an id")


# What decoding a type-checked JSON value into a model can still raise:
# mashumaro's MissingField (a LookupError) and InvalidFieldValue (a
# ValueError: an unknown enum value, an unparseable datetime).
_DECODE_ERRORS = (LookupError, ValueError)
# RFC 6750 section 2.1's b64token: all a Bearer credential may hold. Anything
# else (a CR or LF above all) can't go in an Authorization header.
_B64TOKEN = re.compile(r"[A-Za-z0-9\-._~+/]+=*")


def _decode(answer: Answer) -> Any:
    """Return an answer's JSON, or raise MobilityDatabaseConnectionError.

    The media type must be ``application/json`` itself (``problem+json`` and
    the like aren't the documented answer), and the body JSON text by
    :func:`._json.loads`: strict UTF-8, unique names, no ``NaN``.
    """
    if answer.media_type != "application/json":
        # The media type stays out of the message: it is server text.
        raise MobilityDatabaseConnectionError(
            "API answered other than application/json"
        )
    if answer.body is None:
        raise MobilityDatabaseConnectionError("API answer's body couldn't be read")
    try:
        return json_loads(answer.body)
    except ValueError:
        pass
    # Raised outside the except: a JSONDecodeError holds the whole body (.doc),
    # and from None would only hide it, still attached as the context.
    raise MobilityDatabaseConnectionError("API returned invalid JSON")


def _text(answer: Answer) -> str:
    """Return an error answer's body as text, for the exception's ``body``."""
    return (answer.body or b"").decode("utf-8", "replace")


def _one[ModelT: DataClassDictMixin](model: type[ModelT], data: Any) -> ModelT:
    """Decode one API object, or raise MobilityDatabaseConnectionError.

    The body of a 200 is the server's data, so anything it holds that is not
    the documented object is an invalid payload, never a bare decoding error
    -- nor wrong data: every value's JSON type is checked against the model
    first (see :mod:`._payload`), since mashumaro would convert it.
    """
    if (problem := mismatch(model, data)) is not None:
        # The problem names a path of model fields and indices: no value.
        raise MobilityDatabaseConnectionError(
            f"API returned an invalid {model.__name__}: {problem}"
        )
    try:
        return model.from_dict(data)
    except _DECODE_ERRORS as err:
        # mashumaro's own text quotes the value (an echoed token, say): name
        # the field only, and raise outside the except, attaching nothing.
        field = getattr(err, "field_name", None) or "a field"
    raise MobilityDatabaseConnectionError(
        f"API returned an invalid {model.__name__}: {field} can't be read"
    )


def _many[ModelT: DataClassDictMixin](model: type[ModelT], data: Any) -> list[ModelT]:
    """Decode an API array of objects, or raise MobilityDatabaseConnectionError."""
    if not isinstance(data, list):
        raise MobilityDatabaseConnectionError(
            f"API returned {type(data).__name__}, not an array of {model.__name__}"
        )
    return [_one(model, item) for item in data]


def encode_params(params: dict[str, Any]) -> dict[str, str | tuple[str, ...]]:
    """Encode query parameters, dropping None values and empty containers.

    Booleans become "true"/"false", enums use their value, datetimes use ISO
    format, and lists/tuples are comma-joined (the API's convention for
    multi-value filters) -- except a :class:`_Repeated` one, encoded item by
    item for the request to send repeated. An empty list or tuple has no
    wire form (it would encode to an empty-string param) and is dropped just
    like None; a method answers an empty list filter itself before encoding
    (see :func:`_asks_nothing`), so none reaches this as a filter.
    """
    return {
        key: _encode_value(value)
        for key, value in params.items()
        if value is not None and not (isinstance(value, list | tuple) and not value)
    }


def _asks_nothing(
    params: dict[str, Any], *filters: Sequence[Any] | None, max_limit: int
) -> bool:
    """Whether one of a call's list filters is empty, so it matches nothing.

    The library's filter rule (see ``docs/behavior.md``): a filter's None is
    no filter, and an empty sequence matches nothing -- where the API reads
    an empty list as no filter. A method answers such a call empty, with no
    request. A bad value beside the empty filter is still the caller's
    error: ``params``' ``limit`` and ``offset`` are checked against the
    endpoint's bounds (``max_limit`` its largest ``limit``) as
    :func:`_check_paging` checks them, raising the ``ValueError`` the public
    catalog raises where the API would answer 422, and ``params`` are
    encoded all the same.
    """
    if all(given is None or given for given in filters):
        return False
    _check_paging(params["limit"], params["offset"], max_limit)
    encode_params(params)
    return True


def _check_paging(limit: int | None, offset: int | None, max_limit: int) -> None:
    """Raise ValueError for a ``limit`` or ``offset`` out of the API's bounds.

    As the API's OpenAPI spec bounds a list: ``limit`` from 0 to
    ``max_limit`` (None: its default), ``offset`` at least 0 (None: 0).
    For a call answered without asking the API, which would answer 422.
    """
    if limit is not None and not 0 <= limit <= max_limit:
        raise ValueError(f"limit must be from 0 to {max_limit}")
    if offset is not None and offset < 0:
        raise ValueError("offset must not be negative")


def _ranges(box: BoundingBox) -> tuple[tuple[float, float], tuple[float, float]]:
    """Return a box's latitude and longitude ranges, for the catalog's filters.

    For a box :meth:`Circle.bounding_boxes` returned: every bound is set.
    """
    bounds = (
        box.minimum_latitude,
        box.maximum_latitude,
        box.minimum_longitude,
        box.maximum_longitude,
    )
    south, north, west, east = cast("tuple[float, float, float, float]", bounds)
    return (south, north), (west, east)


def _outward(low: float, high: float) -> tuple[float, float]:
    """Return the range one float step wider at each end."""
    return math.nextafter(low, -math.inf), math.nextafter(high, math.inf)


# Every latitude and every longitude, one float step past each end (see
# _zone_queries).
_EVERY_LATITUDE = _outward(-90.0, 90.0)
_EVERY_LONGITUDE = _outward(-180.0, 180.0)

type _Range = tuple[float, float]


def _zone_queries(
    boxes: Iterable[BoundingBox],
) -> list[tuple[_Range, _Range, BoundingFilterMethod]]:
    """Return the GTFS list's bounding queries for a zone's bounding boxes.

    Each ``(dataset_latitudes, dataset_longitudes, bounding_filter_method)``;
    together they return every feed whose box meets a box, each box being
    one :meth:`Circle.bounding_boxes` returned (padded: every point the
    circle holds is inside it, off its edge). Three per box:

    - ``partially_enclosed`` for the box: a feed box with area that
      crosses the box's edge, or holds the box.
    - ``completely_enclosed`` for the box's latitudes across every
      longitude: a feed box with area inside the box, and a box of zero
      height (a segment along a parallel, or a point) at one of its
      latitudes, however far it reaches east and west.
    - ``completely_enclosed`` for the box's longitudes across every
      latitude: a box of zero width (a segment along a meridian) at one of
      its longitudes.

    The API stores a box of zero width or height as a flat polygon, and
    ``partially_enclosed`` (``ST_Overlaps`` or ``ST_Contains``) answers for
    one by its GEOS version: a flat box crossing the query box passes with
    GEOS 3.14, not 3.11 (whose ``ST_Disjoint`` even finds the two apart).
    ``ST_Covers``, which ``completely_enclosed`` is, finds such a box inside
    a query box with both, but with 3.14 not one touching the query box's
    edge: so each band's ranges are one float step wider at each end than
    the box's, and than every latitude or longitude. A flat box meeting
    the box then lies off the band's edges, even at a pole or on the
    antimeridian, where the box's edges are clamped, not padded.

    The bands read more feeds than the box alone (any inside the band,
    around the globe; for a box of every longitude, around a pole, the
    longitude band is the globe), each tested exactly after. A query two
    boxes share (the latitude band, for a circle split at the antimeridian)
    is asked once.
    """
    queries: dict[tuple[_Range, _Range, BoundingFilterMethod], None] = {}
    for box in boxes:
        latitudes, longitudes = _ranges(box)
        partially = BoundingFilterMethod.PARTIALLY_ENCLOSED
        completely = BoundingFilterMethod.COMPLETELY_ENCLOSED
        for query in (
            (latitudes, longitudes, partially),
            (_outward(*latitudes), _EVERY_LONGITUDE, completely),
            (_EVERY_LATITUDE, _outward(*longitudes), completely),
        ):
            queries.setdefault(query)
    return list(queries)


def _key(feed: BasicFeed) -> object:
    """Return what identifies ``feed`` across pages: its id, else its value.

    A GBFS system without an id is its value without its versions, which an
    older deployment splits across pages.
    """
    if feed.id is not None:
        return feed.id
    if isinstance(feed, GbfsFeed):
        return dataclasses.replace(feed, versions=None)
    return feed


def _version_key(version: GbfsVersion) -> tuple[str | None, GbfsVersionSource | None]:
    """Return what identifies a GBFS system's version: its name and source.

    As upstream's own id for the row does (the system, the version, where
    it was read from): its timestamps, endpoints and validation report
    describe it, and may change between two requests.
    """
    return version.version, version.source


def _rows(feed: BasicFeed) -> set[object]:
    """Return the catalog rows ``feed`` stands for on a page, to tell progress.

    One, or a GBFS system's one per version (see :func:`_version_key`): an
    older deployment applies ``limit`` to systems joined with their
    versions. A feed without an id stands for none: nothing tells it from a
    feed read before once a field of it changes (a timestamp, a list's
    order), so it can't show a page is new.
    """
    if feed.id is None:
        return set()
    if isinstance(feed, GbfsFeed) and feed.versions:
        return {(feed.id, _version_key(version)) for version in feed.versions}
    return {feed.id}


def _gather[FeedT: BasicFeed](found: dict[object, FeedT], page: list[FeedT]) -> None:
    """Add the page's feeds to ``found``, keyed by :func:`_key`.

    The same feed found twice is one. A GBFS system found again gains the
    versions it didn't have: an older deployment splits a system across
    two pages, the second holding its later versions. A version it had
    (see :func:`_version_key`) takes the later page's value, in its place:
    the catalog may have updated it between the two requests.
    """
    for feed in page:
        key = _key(feed)
        kept = found.get(key)
        if kept is None:
            found[key] = feed
        elif isinstance(kept, GbfsFeed) and isinstance(feed, GbfsFeed):
            merged = {_version_key(v): v for v in kept.versions or ()}
            merged.update((_version_key(v), v) for v in feed.versions or ())
            versions = tuple(merged.values())
            if versions != (kept.versions or ()):
                replaced = dataclasses.replace(kept, versions=versions)
                found[key] = cast("FeedT", replaced)


def _without_notices(reports: GtfsFeedValidationReports) -> GtfsFeedValidationReports:
    """Return the reports with every notice dropped, for an empty ``severities``.

    The counts, and every other field, are left as the API gave them.
    """
    return dataclasses.replace(
        reports,
        items=tuple(dataclasses.replace(item, notices=()) for item in reports.items),
        latest=None
        if reports.latest is None
        else dataclasses.replace(reports.latest, notices=()),
    )


# An offset far past the end of any catalog: a server honouring ``offset``
# answers it with no feed (see _Paging).
_PROBE_OFFSET = 1_000_000_000


class _Paging:
    """One paging run's rows (see :func:`_rows`), to tell progress from a loop.

    A page adding a row is progress. One adding none is not proof of a loop:
    an older deployment applies ``limit`` to GBFS systems joined with their
    versions but loads each system's versions in full, so a split system's
    tail page repeats it; a feed added to the catalog between two requests
    shifts the next page back over feeds already read; and nothing tells a
    feed without an id from one read before. So each such page asks the
    server directly, with ``probe`` (one feed at :data:`_PROBE_OFFSET`): a
    server honouring ``offset`` answers no feed, and its paging ends at its
    catalog's end; a server ignoring ``offset`` answers its first page
    every time, in whatever order, and reading on would never end, so the
    run raises :class:`MobilityDatabaseConnectionError`. Asking costs at
    most one request per page read (a catalog of feeds without ids asks at
    every page; a real one, rarely), and a server that stops honouring
    ``offset`` mid-run is caught at its next such page.
    """

    def __init__(
        self,
        kind: str,
        probe: Callable[[], Coroutine[Any, Any, Sequence[BasicFeed]]],
    ) -> None:
        self._kind = kind
        self._probe = probe
        self._seen: set[object] = set()

    async def note(self, page: Iterable[BasicFeed]) -> None:
        """Note a continuing page's rows; raise if it shows ``offset`` ignored."""
        rows = set().union(*(_rows(feed) for feed in page))
        if not rows <= self._seen:
            self._seen |= rows
            return
        if await self._probe():
            raise MobilityDatabaseConnectionError(
                f"API repeated a page of {self._kind} feeds"
            )


class MobilityDatabaseClient:
    """Async client for the Mobility Database catalog API.

    If ``session`` is not provided, the client lazily creates its own
    ``aiohttp.ClientSession`` and closes it in :meth:`close`. An injected
    session is never closed by the client.
    """

    def __init__(
        self,
        refresh_token: str,
        session: aiohttp.ClientSession | None = None,
        *,
        base_url: str = PROD_BASE_URL,
        request_timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        """Initialize the client. Performs no I/O.

        Raises ``ValueError`` for an empty refresh token, or an injected
        session whose defaults would change what the client sends: an
        ``auth`` (it would ride to the token endpoint, and clash with the
        Bearer header), a ``base_url`` (aiohttp then refuses absolute URLs
        before 3.14), or a default header HTTP can't carry.
        """
        if not isinstance(refresh_token, str):
            raise TypeError("refresh_token must be a str")
        if not refresh_token:
            raise ValueError("refresh_token is empty")
        seconds = _timeout_seconds(request_timeout)
        if session is not None:
            _require_catalog_session(session)
        self._refresh_token = refresh_token
        self._session = session
        self._owns_session = session is None
        # Set by MobilityFeedsClient.catalog: where each request takes its
        # session (see _get_session), so a client kept past the feeds
        # client's close() goes on as its feed handles do.
        self._session_source: Callable[[], aiohttp.ClientSession] | None = None
        self._base_url = _require_base_url(base_url)
        self._timeout = aiohttp.ClientTimeout(total=seconds)
        self._access_token: str | None = None
        self._token_expiration: datetime | None = None
        self._token_lock = asyncio.Lock()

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
        """Close the underlying session if this client owns it. Idempotent."""
        if (
            self._owns_session
            and self._session is not None
            and not self._session.closed
        ):
            await self._session.close()
            self._session = None

    def _get_session(self) -> aiohttp.ClientSession:
        """Return the session, lazily creating an owned one if needed.

        A feeds client's catalog asks the feeds client instead, each time:
        its session, injected or owned (a new one after its close()).
        """
        if self._session_source is not None:
            return self._session_source()
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    def _token_needs_refresh(self) -> bool:
        """Return True if there is no token or it is at/near expiration."""
        if self._access_token is None or self._token_expiration is None:
            return True
        skew = timedelta(seconds=TOKEN_EXPIRY_SKEW_SECONDS)
        # now + skew, never expiration - skew: an expiration in year 1 would
        # overflow the subtraction.
        return datetime.now(UTC) + skew >= self._token_expiration

    async def _async_ensure_token(
        self, *, force: bool = False, stale_token: str | None = None
    ) -> str:
        """Return a valid access token, fetching or refreshing as needed.

        Guarded by a lock so concurrent requests trigger exactly one token
        request. NOTE: the live API returns HTTP 500 for an invalid refresh
        token, so ANY non-200 here is treated as an authentication failure.

        ``stale_token`` dedupes concurrent forced refreshes: when several
        requests all hit a 401 on the same token, each calls this with
        ``force=True`` and the token *it* used. Only the first to acquire the
        lock actually refetches; the rest see that ``self._access_token`` no
        longer matches their ``stale_token`` (a sibling already refreshed it)
        and return the new token without another token request.
        """
        async with self._token_lock:
            if not force and not self._token_needs_refresh():
                assert self._access_token is not None  # guarded above
                return self._access_token
            if (
                force
                and stale_token is not None
                and self._access_token is not None
                and self._access_token != stale_token
            ):
                return self._access_token
            answer = await exchange(
                self._get_session(),
                "POST",
                f"{self._base_url}{TOKEN_PATH}",
                what="Token request",
                client_timeout=self._timeout,
                json={"refresh_token": self._refresh_token},
            )
            if answer.status != HTTPStatus.OK:
                raise MobilityDatabaseAuthenticationError(
                    f"Unable to obtain access token ({answer.status})",
                    status=answer.status,
                    body=_text(answer),
                )
            data = _decode(answer)
            token = _one(AccessToken, data)
            if token.token_type is not None and token.token_type.lower() != "bearer":
                # RFC 6749 section 7.1: a client MUST NOT use an access token
                # whose type it doesn't understand; this one sends Bearer.
                # (The type itself stays out of the message: server text.)
                raise MobilityDatabaseConnectionError(
                    "API returned a token that is no Bearer token"
                )
            if not _B64TOKEN.fullmatch(token.access_token):
                # It goes in an Authorization header: a CR, LF or space
                # there would fail every request, or forge another header.
                raise MobilityDatabaseConnectionError(
                    "API returned an access token that is no Bearer credential"
                )
            expiration = token.expiration_datetime_utc
            if expiration.tzinfo is None:
                expiration = expiration.replace(tzinfo=UTC)
            self._access_token = token.access_token
            self._token_expiration = expiration
            return self._access_token

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        retry_on_auth_fail: bool = True,
    ) -> Any:
        """Perform an authenticated request and return the decoded JSON body.

        On a 401 the token is refreshed and the request retried once (the
        401's connection already released: :func:`._transport.exchange`
        reads every answer whole).
        """
        # Encoded first: a bad value is the caller's error, before any request.
        encoded = encode_params(params) if params else None
        token = await self._async_ensure_token()
        answer = await exchange(
            self._get_session(),
            method,
            f"{self._base_url}{path}",
            what="API request",
            client_timeout=self._timeout,
            params=encoded,
            json=json_body,
            headers={"Authorization": f"Bearer {token}"},
        )
        if answer.status == HTTPStatus.UNAUTHORIZED:
            if not retry_on_auth_fail:
                raise MobilityDatabaseAuthenticationError(
                    "Request unauthorized after token refresh",
                    status=answer.status,
                    body=_text(answer),
                )
            await self._async_ensure_token(force=True, stale_token=token)
            return await self._request(
                method,
                path,
                params=params,
                json_body=json_body,
                retry_on_auth_fail=False,
            )
        if answer.status == HTTPStatus.NOT_FOUND:
            raise MobilityDatabaseNotFoundError("Not found")
        if answer.status == HTTPStatus.TOO_MANY_REQUESTS:
            raise MobilityDatabaseRateLimitError("API rate limit exceeded")
        # Only a 200 or 203 carries the answer (RFC 9110 section 15.3): a 204
        # has none, and a 3xx -- never followed -- is not the resource asked
        # for.
        if answer.status not in (
            HTTPStatus.OK,
            HTTPStatus.NON_AUTHORITATIVE_INFORMATION,
        ):
            raise MobilityDatabaseApiError(answer.status, _text(answer))
        return _decode(answer)

    async def get_metadata(self) -> Metadata:
        """Get metadata about the API."""
        data = await self._request("GET", "/v1/metadata")
        return _one(Metadata, data)

    @_typed
    async def get_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        status: FeedStatus | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        is_official: bool | None = None,
    ) -> list[Feed]:
        """Get feeds of all data types."""
        data = await self._request(
            "GET",
            "/v1/feeds",
            params={
                "limit": limit,
                "offset": offset,
                "status": status,
                "provider": provider,
                "producer_url": producer_url,
                "is_official": is_official,
            },
        )
        return _many(Feed, data)

    @_typed
    async def get_feed(self, feed_id: str) -> Feed:
        """Get a single feed by ID."""
        data = await self._request("GET", f"/v1/feeds/{_quote_segment(feed_id)}")
        return _one(Feed, data)

    @_typed
    async def get_gtfs_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        country_code: str | None = None,
        subdivision_name: str | None = None,
        municipality: str | None = None,
        dataset_latitudes: tuple[float, float] | None = None,
        dataset_longitudes: tuple[float, float] | None = None,
        bounding_filter_method: BoundingFilterMethod | None = None,
        is_official: bool | None = None,
    ) -> list[GtfsFeed]:
        """Get GTFS schedule feeds."""
        data = await self._request(
            "GET",
            "/v1/gtfs_feeds",
            params={
                "limit": limit,
                "offset": offset,
                "provider": provider,
                "producer_url": producer_url,
                "country_code": country_code,
                "subdivision_name": subdivision_name,
                "municipality": municipality,
                "dataset_latitudes": dataset_latitudes,
                "dataset_longitudes": dataset_longitudes,
                "bounding_filter_method": bounding_filter_method,
                "is_official": is_official,
            },
        )
        return _many(GtfsFeed, data)

    @_typed
    async def get_gtfs_feed(self, feed_id: str) -> GtfsFeed:
        """Get a single GTFS feed by ID."""
        data = await self._request("GET", f"/v1/gtfs_feeds/{_quote_segment(feed_id)}")
        return _one(GtfsFeed, data)

    @_typed
    async def get_gtfs_feeds_in(self, zone: Circle) -> list[GtfsFeed]:
        """Get the GTFS schedule feeds whose bounding box meets the zone.

        Exactly: a box that comes within ``zone.radius_m`` of the centre,
        not one that only meets the circle's bounding boxes. Nearest first,
        by the great-circle distance from the centre to the box (0 when the
        centre is inside it), then by id. A feed with no bounding box (or
        an incomplete one) is in no zone, and a zone that holds no point
        (see :meth:`Circle.bounding_boxes`) gives ``[]`` with no request.

        Asks :meth:`get_gtfs_feeds` three queries per bounding box of the
        zone: ``partially_enclosed`` for the box, and
        ``completely_enclosed`` for its latitudes around the globe and for
        its longitudes pole to pole (each a float step wider; a query two
        boxes share is asked once). Together they return every feed whose
        box meets one, a box of zero width or height (a segment or a point)
        too, on GEOS 3.11 and 3.14 alike -- except a flat box reaching
        past a pole or past 180 degrees, which lies in none of the bands
        asked about and is returned only where the API's GEOS finds it
        crossing the query box (see ``_zone_queries``). Every
        page of each is read in turn, one request at a time; a feed found
        more than once is one feed. At a full page adding no feed id to
        those its query has given, the query
        is asked for one feed far past any catalog's end: a server
        answering with feeds ignores ``offset`` (it repeats its first page,
        in any order), and reading on would never end, so
        :class:`MobilityDatabaseConnectionError` is raised; one answering
        none is read on (a feed added between two requests shifts a page
        back; feeds without an id, which are kept, show no progress). An
        error from a page or that request is raised as
        :meth:`get_gtfs_feeds` raises it.
        """
        found: dict[object, GtfsFeed] = {}
        for latitudes, longitudes, method in _zone_queries(zone.bounding_boxes()):
            offset = 0
            paging = _Paging(
                "GTFS",
                functools.partial(
                    self.get_gtfs_feeds,
                    limit=1,
                    offset=_PROBE_OFFSET,
                    dataset_latitudes=latitudes,
                    dataset_longitudes=longitudes,
                    bounding_filter_method=method,
                ),
            )
            while True:
                page = await self.get_gtfs_feeds(
                    limit=_GTFS_FEEDS_MAX_LIMIT,
                    offset=offset,
                    dataset_latitudes=latitudes,
                    dataset_longitudes=longitudes,
                    bounding_filter_method=method,
                )
                _gather(found, page)
                # The GTFS list counts feeds: a short page is the last.
                if len(page) < _GTFS_FEEDS_MAX_LIMIT:
                    break
                await paging.note(page)
                offset += _GTFS_FEEDS_MAX_LIMIT
        return feeds_in(zone, found.values())

    @_typed
    async def get_gtfs_rt_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        entity_types: list[EntityType] | None = None,
        country_code: str | None = None,
        subdivision_name: str | None = None,
        municipality: str | None = None,
        is_official: bool | None = None,
    ) -> list[GtfsRtFeed]:
        """Get GTFS Realtime feeds.

        An empty ``entity_types`` matches no feed: ``[]``, with no request
        (the filter rule; the API would read it as no filter). The other
        arguments are still checked: beside it, a ``limit`` outside 0 to
        1000 or a negative ``offset`` (the API's bounds, where it answers
        422) raises ``ValueError``, as the public catalog's does.
        """
        params: dict[str, Any] = {
            "limit": limit,
            "offset": offset,
            "provider": provider,
            "producer_url": producer_url,
            "entity_types": entity_types,
            "country_code": country_code,
            "subdivision_name": subdivision_name,
            "municipality": municipality,
            "is_official": is_official,
        }
        if _asks_nothing(params, entity_types, max_limit=_GTFS_RT_FEEDS_MAX_LIMIT):
            return []
        data = await self._request("GET", "/v1/gtfs_rt_feeds", params=params)
        return _many(GtfsRtFeed, data)

    @_typed
    async def get_gtfs_rt_feed(self, feed_id: str) -> GtfsRtFeed:
        """Get a single GTFS Realtime feed by ID."""
        data = await self._request(
            "GET", f"/v1/gtfs_rt_feeds/{_quote_segment(feed_id)}"
        )
        return _one(GtfsRtFeed, data)

    @_typed
    async def get_gbfs_feeds(
        self,
        *,
        limit: int | None = None,
        offset: int | None = None,
        provider: str | None = None,
        producer_url: str | None = None,
        country_code: str | None = None,
        subdivision_name: str | None = None,
        municipality: str | None = None,
        system_id: str | None = None,
        version: str | None = None,
    ) -> list[GbfsFeed]:
        """Get GBFS feeds."""
        data = await self._request(
            "GET",
            "/v1/gbfs_feeds",
            params={
                "limit": limit,
                "offset": offset,
                "provider": provider,
                "producer_url": producer_url,
                "country_code": country_code,
                "subdivision_name": subdivision_name,
                "municipality": municipality,
                "system_id": system_id,
                "version": version,
            },
        )
        return _many(GbfsFeed, data)

    @_typed
    async def get_gbfs_feed(self, feed_id: str) -> GbfsFeed:
        """Get a single GBFS feed by ID."""
        data = await self._request("GET", f"/v1/gbfs_feeds/{_quote_segment(feed_id)}")
        return _one(GbfsFeed, data)

    @_typed
    async def get_gbfs_feeds_in(self, zone: Circle) -> list[GbfsFeed]:
        """Get the GBFS feeds whose bounding box meets the zone.

        As :meth:`get_gtfs_feeds_in`: exact, nearest first, then by id; a
        feed without a bounding box is in no zone.

        The GBFS list has no bounding filter, so this reads every system,
        page by page (one request at a time), and tests each box here.
        Upstream counts feeds per page as of mobility-feed-api v1.16.16 (one
        row per feed, by provider then id); this still reads on to an empty
        page, a hedge for older deployments, which applied ``limit`` to
        rows joined with each system's versions, so a short page need not
        be the last and a system split across two pages is one system, with
        the versions of both (a version is its name and source; one on both
        pages is as the later page has it). At a page adding no system id
        or version of one to those read, the list is asked for one system
        far past any catalog's end: a server answering with systems ignores
        ``offset`` (it repeats its first page, in any order, whatever
        timestamps change), and reading on would never end, so
        :class:`MobilityDatabaseConnectionError` is raised; one answering
        none is read on (a split system's tail page repeats its versions;
        systems without an id, which are kept, show no progress). An error
        from a page or that request is raised as :meth:`get_gbfs_feeds`
        raises it.
        """
        if not zone.bounding_boxes():
            return []
        found: dict[object, GbfsFeed] = {}
        offset = 0
        paging = _Paging(
            "GBFS",
            functools.partial(self.get_gbfs_feeds, limit=1, offset=_PROBE_OFFSET),
        )
        while page := await self.get_gbfs_feeds(
            limit=_GBFS_FEEDS_MAX_LIMIT, offset=offset
        ):
            await paging.note(page)
            _gather(found, page)
            offset += _GBFS_FEEDS_MAX_LIMIT
        return feeds_in(zone, found.values())

    @_typed
    async def get_gtfs_feed_datasets(
        self,
        feed_id: str,
        *,
        latest: bool | None = None,
        limit: int | None = None,
        offset: int | None = None,
        downloaded_after: datetime | None = None,
        downloaded_before: datetime | None = None,
    ) -> list[GtfsDataset]:
        """Get datasets for a GTFS feed, sorted newest to oldest."""
        data = await self._request(
            "GET",
            f"/v1/gtfs_feeds/{_quote_segment(feed_id)}/datasets",
            params={
                "latest": latest,
                "limit": limit,
                "offset": offset,
                "downloaded_after": downloaded_after,
                "downloaded_before": downloaded_before,
            },
        )
        return _many(GtfsDataset, data)

    @_typed
    async def get_gtfs_feed_gtfs_rt_feeds(self, feed_id: str) -> list[GtfsRtFeed]:
        """Get GTFS Realtime feeds related to a GTFS feed."""
        data = await self._request(
            "GET", f"/v1/gtfs_feeds/{_quote_segment(feed_id)}/gtfs_rt_feeds"
        )
        return _many(GtfsRtFeed, data)

    @_typed
    async def get_gtfs_feed_availability(
        self,
        feed_id: str,
        *,
        checked_after: datetime | None = None,
        checked_before: datetime | None = None,
        limit: int | None = None,
        offset: int | None = None,
        sort: SortOrder | None = None,
    ) -> GtfsFeedAvailability:
        """Get historical availability checks for a GTFS feed."""
        data = await self._request(
            "GET",
            f"/v1/gtfs_feeds/{_quote_segment(feed_id)}/availability",
            params={
                "from": checked_after,
                "to": checked_before,
                "limit": limit,
                "offset": offset,
                "sort": sort,
            },
        )
        return _one(GtfsFeedAvailability, data)

    @_typed
    async def get_gtfs_feed_reliability(self, feed_id: str) -> FeedReliabilityReport:
        """Get a GTFS feed's Seal of Reliability, with each criterion's state."""
        data = await self._request(
            "GET", f"/v1/gtfs_feeds/{_quote_segment(feed_id)}/reliability"
        )
        return _one(FeedReliabilityReport, data)

    @_typed
    async def get_gtfs_feed_continuous_coverage(
        self,
        feed_id: str,
        *,
        downloaded_after: datetime | None = None,
        downloaded_before: datetime | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> GtfsFeedContinuousCoverage:
        """Get the service coverage of a GTFS feed's datasets, newest first."""
        data = await self._request(
            "GET",
            f"/v1/gtfs_feeds/{_quote_segment(feed_id)}/continuous_coverage",
            params={
                "downloaded_after": downloaded_after,
                "downloaded_before": downloaded_before,
                "limit": limit,
                "offset": offset,
            },
        )
        return _one(GtfsFeedContinuousCoverage, data)

    @_typed
    async def get_gtfs_feed_validation_reports(
        self,
        feed_id: str,
        *,
        validated_after: datetime | None = None,
        validated_before: datetime | None = None,
        min_errors: int | None = None,
        min_warnings: int | None = None,
        severities: list[NoticeSeverity] | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> GtfsFeedValidationReports:
        """Get a GTFS feed's validation report history, newest first.

        ``severities`` limits each report's ``notices`` to those severities;
        the counts are unaffected. It narrows the notices, not the reports:
        an empty one matches no notice (the filter rule), so the reports
        are still asked for, with no severity filter, and come back with
        no notices and the API's counts.
        """
        data = await self._request(
            "GET",
            f"/v1/gtfs_feeds/{_quote_segment(feed_id)}/validation_reports",
            params={
                "validated_after": validated_after,
                "validated_before": validated_before,
                "min_errors": min_errors,
                "min_warnings": min_warnings,
                "severity": _Repeated(severities or ()),
                "limit": limit,
                "offset": offset,
            },
        )
        reports = _one(GtfsFeedValidationReports, data)
        if severities is not None and not severities:
            return _without_notices(reports)
        return reports

    @_typed
    async def get_dataset_gtfs(self, dataset_id: str) -> GtfsDataset:
        """Get a single GTFS dataset by ID."""
        data = await self._request(
            "GET", f"/v1/datasets/gtfs/{_quote_segment(dataset_id)}"
        )
        return _one(GtfsDataset, data)

    @_typed
    async def search_feeds(
        self,
        *,
        search_query: str | None = None,
        limit: int | None = None,
        offset: int | None = None,
        statuses: list[FeedStatus] | None = None,
        feed_id: str | None = None,
        data_types: list[DataType] | None = None,
        is_official: bool | None = None,
        has_seal: bool | None = None,
        version: str | None = None,
        features: list[str] | None = None,
        license_ids: list[str] | None = None,
        license_is_spdx: bool | None = None,
        license_tags: list[str] | None = None,
    ) -> SearchResults:
        """Full-text search for feeds by name, location, and provider.

        An empty ``statuses``, ``data_types``, ``features``,
        ``license_ids`` or ``license_tags`` matches no feed: a total of 0
        and no results, with no request (the filter rule; the API would
        read it as no filter). The other arguments are still checked:
        beside it, a ``limit`` outside 0 to 3500 or a negative ``offset``
        (the API's bounds, where it answers 422) raises ``ValueError``.
        """
        params: dict[str, Any] = {
            "search_query": search_query,
            "limit": limit,
            "offset": offset,
            "status": statuses,
            "feed_id": feed_id,
            "data_type": data_types,
            "is_official": is_official,
            "has_seal": has_seal,
            "version": version,
            "feature": features,
            "license_ids": license_ids,
            "license_is_spdx": license_is_spdx,
            "license_tags": license_tags,
        }
        if _asks_nothing(
            params,
            statuses,
            data_types,
            features,
            license_ids,
            license_tags,
            max_limit=_SEARCH_MAX_LIMIT,
        ):
            return SearchResults(total=0, results=())
        data = await self._request("GET", "/v1/search", params=params)
        return _one(SearchResults, data)

    @_typed
    async def get_locations(
        self,
        *,
        search_query: str | None = None,
        country_code: str | None = None,
        subdivision_code: str | None = None,
        location_type: LocationType | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> LocationSearchResults:
        """Search locations (countries, subdivisions, municipalities)."""
        data = await self._request(
            "GET",
            "/v1/locations",
            params={
                "search_query": search_query,
                "country_code": country_code,
                "subdivision_code": subdivision_code,
                "location_type": location_type,
                "limit": limit,
                "offset": offset,
            },
        )
        return _one(LocationSearchResults, data)

    @_typed
    async def get_licenses(
        self, *, limit: int | None = None, offset: int | None = None
    ) -> list[License]:
        """Get all licenses in the database."""
        data = await self._request(
            "GET", "/v1/licenses", params={"limit": limit, "offset": offset}
        )
        return _many(License, data)

    @_typed
    async def get_license(self, license_id: str) -> LicenseWithRules:
        """Get a single license, including its rules."""
        data = await self._request("GET", f"/v1/licenses/{_quote_segment(license_id)}")
        return _one(LicenseWithRules, data)

    @_typed
    async def get_matching_licenses(self, license_url: str) -> list[MatchingLicense]:
        """Match a license URL against the license database."""
        if not isinstance(license_url, str):
            raise TypeError(
                f"license_url must be a str, not {type(license_url).__name__}"
            )
        data = await self._request(
            "POST",
            "/v1/licenses:match",
            json_body={
                "license_url": require_text(str.__str__(license_url), "license_url")
            },
        )
        return _many(MatchingLicense, data)
