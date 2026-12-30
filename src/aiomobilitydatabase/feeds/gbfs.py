"""GbfsFeedHandle: station and vehicle snapshots for a GBFS system."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Self

from .._geo import _position as _published
from .._http import CREDENTIAL_HEADERS
from .._json import loads as json_loads
from ._documents import cached_document
from ._freshness import FreshnessCache
from ._frozen import FrozenDict
from ._language import is_preferred_language, language_tag
from ._numbers import EXACT_CONTEXT, ascii_number, exact_number, past_limit
from ._redirects import basic_credentials, same_origin
from ._text import plain_text
from ._urls import _require_http_url  # deliberate friend access: shared guard
from ._vocab import vocab_or_none
from .exceptions import (
    FeedParseError,
    SourceAuthenticationError,
    SourceConnectionError,
)
from .geo import Circle, in_circle
from .models import (
    GbfsAlert,
    GbfsAlertType,
    GbfsFormFactor,
    GbfsPricingPlan,
    GbfsPropulsionType,
    GbfsStation,
    GbfsSystemInfo,
    GbfsSystemRegion,
    GbfsVehicle,
    GbfsVehicleType,
)

if TYPE_CHECKING:
    from ..models import GbfsFeed
    from .client import MobilityFeedsClient


# RFC 3339 section 5.6 date-time: the offset is REQUIRED; "T" may be "t"
# or a space (its NOTE). Its own ranges -- hour 00-23, minute 00-59, second
# 00-60 -- not ISO 8601's (Python 3.14's fromisoformat takes 24:00). ASCII
# digits only.
_RFC3339 = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2})[Tt ]"
    r"((?:[01][0-9]|2[0-3]):[0-5][0-9]:(?:[0-5][0-9]|60))(\.[0-9]+)?"
    r"([Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)


# GBFS Date: "ISO 8601 Complete Date Extended Format: YYYY-MM-DD".
_ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

# A GBFS version: dotted ASCII digits ("2.3", "3.0"), optionally a
# pre-release of it ("3.1-RC", "3.1-RC2": letters, then a number or none).
_VERSION = re.compile(r"([0-9]+(?:\.[0-9]+)*)(?:-([A-Za-z]+)([0-9]*))?")
# What no version is: below every one, and comparable with every key.
_NO_VERSION: tuple[tuple[int, ...], int, str, int] = ((), 0, "", 0)


# Every whole number up to here is exactly a float, and back.
_EXACT_FLOAT = 2**53


class _Fractional(float):
    """A JSON number whose double is whole though the number isn't.

    ``1.0000000000000001`` reads as the double 1.0: a number all the same,
    but no count, id or Boolean, which only a whole number is. ``exact`` is
    the number as written, for a limit its double may sit on: the double
    of ``90.0000000000000001`` is the pole, but the number is past it.
    """

    __slots__ = ("exact",)
    exact: Decimal

    def __new__(cls, double: float, exact: Decimal) -> Self:
        """Hold ``double``, the nearest double to ``exact``."""
        number = super().__new__(cls, double)
        number.exact = exact
        return number

    def __getnewargs__(self) -> tuple[float, Decimal]:  # type: ignore[override]
        """Copy and pickle with the exact value too."""
        return float(self), self.exact


def _json_number(text: str) -> int | float:
    """Read one JSON number with a fraction or exponent, as written.

    A whole one (``7.0``, ``1e2``, ``9007199254740993.0``) is the integer
    its digits spell, which its double may not be past 2**53; one whose
    double is whole only by rounding is :class:`_Fractional`. Anything
    else is its double, as ``json`` reads it. An exponent too large for
    Decimal (past about 10**18) leaves a double of 0.0 (one of inf isn't
    whole): zero digits are 0, at any exponent; other digits are a
    fraction too small for any double, :class:`_Fractional` 0.0. Read in
    :data:`._numbers.EXACT_CONTEXT`, so the thread's own decimal context
    -- which may not trap InvalidOperation -- never changes the reading.
    """
    double = float(text)
    if not double.is_integer():  # a fraction, or past every double
        return double
    try:
        exact = Decimal(text, EXACT_CONTEXT)
    except InvalidOperation:
        digits = text.partition("e")[0].partition("E")[0]
        if not digits.strip("-0."):
            return 0
        written = exact_number(text)  # a signed zero: no double is nearer
        assert written is not None  # JSON's grammar is within ASCII numbers'
        return _Fractional(double, written)
    if exact == exact.to_integral_value(context=EXACT_CONTEXT):
        return int(exact)
    return _Fractional(double, exact)


_MALFORMED = object()  # json_loads refused the body


async def _json_document(raw: bytes, shown: str | None) -> dict[str, Any]:
    """Read a GBFS JSON document and check its data envelope."""
    try:
        document = json_loads(raw, parse_float=_json_number)
    except ValueError:
        # Raised below, outside the except: a JSONDecodeError holds the
        # whole body (.doc), and would ride along as the context.
        document = _MALFORMED
    if document is _MALFORMED:
        raise FeedParseError("Malformed GBFS JSON", url=shown)
    if not isinstance(document, dict) or "data" not in document:
        raise FeedParseError("GBFS document missing data envelope", url=shown)
    return document


def _record_id(value: Any) -> str | None:
    """One record's own id as a string, or None when it has none.

    ``str(value)`` would synthesize the literal id ``"None"`` for an
    id-less record — and those synthetic ids COLLIDE across records,
    corrupting any consumer that keys on them (an entity registry, say).
    A blank id (empty or spaces only) collides identically, so it is
    None too (:func:`~._text.plain_text`). Same motivation as
    :func:`_localized`: never surface a stringified None. GBFS ids are
    strings; a number is read as one -- JSON has one number type, so
    ``7.0`` is the id ``"7"``, as ``7`` is -- but a boolean, object, array
    or non-finite number (``NaN`` would make every such id ``"nan"``) is
    no id at all, nor is a whole float past 2**53, whose digits are no
    longer the ones the producer wrote.
    """
    if isinstance(value, _Fractional):
        return None  # its digits aren't those of the double's integer
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        if value.is_integer():
            if abs(value) > _EXACT_FLOAT:
                return None
            value = int(value)
    if isinstance(value, bool) or not isinstance(value, str | int | float):
        return None
    return plain_text(str(value))


def _localized(value: Any) -> str | None:
    """Normalize GBFS text: 3.x localized lists vs 2.x plain strings.

    Also the 3.0 localized URL fields (``terms_url``, ``alerts[].url``):
    a Localized URL has the same ``{text, language}`` shape. Text is a
    non-blank string or nothing -- ``str()`` would show a missing text as
    ``"None"`` and ``false`` as ``"False"`` -- in either version. The
    preferred language's usable text wins, else the first usable entry's.
    """
    if not isinstance(value, list):
        return _plain_text(value)
    texts = [
        (entry.get("language"), text)
        for entry in value
        if isinstance(entry, dict) and (text := _plain_text(entry.get("text")))
    ]
    for language, text in texts:
        if is_preferred_language(language):
            return text
    return texts[0][1] if texts else None


def _version_key(version: str | None) -> tuple[tuple[int, ...], int, str, int]:
    """Sort key of a GBFS version ("2.3", "3.0", "3.1-RC").

    Ranked by the numeric version, a pre-release just below its release
    (3.0 < 3.1-RC < 3.1-RC2 < 3.1); trailing zero components name the same
    version ("3" == "3.0" == "3.0.0"). Anything else -- None included -- is
    no version and ranks below every one. ASCII digits only: ``int()``
    also reads other scripts' digits, spaces and ``_`` grouping, so a
    corrupt "\uff13.0" would sort as 3.0.
    """
    text = plain_text(version)  # read as every value is: trimmed
    match = _VERSION.fullmatch(text) if text is not None else None
    if match is None:
        return _NO_VERSION
    numbers, label, number = match.groups()
    try:
        release = tuple(int(part) for part in numbers.split("."))
        while len(release) > 1 and release[-1] == 0:
            release = release[:-1]
        if label is None:
            return (release, 1, "", 0)
        return (release, 0, label.upper(), int(number or "0"))
    except ValueError:  # past CPython's int-string digit limit
        return _NO_VERSION


def _rental_uris(value: Any) -> Mapping[str, str] | None:
    """Pass through a GBFS ``rental_uris`` object: platform key -> URI.

    Identical shape in 2.x and 3.x (``android``/``ios``/``web`` keys on
    station_information rows and free_bike_status/vehicle_status rows).
    Keys and URIs are read as every value is (:func:`_plain_text`:
    trimmed); a pair with a blank key or a non-string or blank URI is
    dropped rather than coerced, and anything that isn't a non-empty
    object (absent, null, wrong type, or no usable URI left) is None.
    """
    if not isinstance(value, dict):
        return None
    uris = {
        name: text
        for key, uri in value.items()
        if (name := _plain_text(key)) is not None
        and (text := _plain_text(uri)) is not None
    }
    return FrozenDict(uris) if uris else None


def _coordinate(value: Any, limit: int | None = None) -> float | None:
    """Normalize one ``lat``/``lon`` cell to a finite float, else None (unknown).

    :func:`~.geo.in_circle` compares the value and takes its cosine, so a
    string coordinate would raise and a NaN would answer every comparison
    False; both are UNKNOWN instead. Numeric strings are accepted because
    producers ship them, and an integer literal too large for a float
    (JSON allows one of any size) is UNKNOWN rather than an OverflowError.

    Given a ``limit``, a value past ``[-limit, limit]`` as written is None
    too, as stops.txt refuses the same cell: ``90.0000000000000001`` is
    past the pole, though its double is 90.0 (see
    :func:`._numbers.past_limit`).
    """
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        return None
    if isinstance(value, str):
        coordinate = ascii_number(value)  # float() alone takes other scripts' digits
    else:
        try:
            coordinate = float(value)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(coordinate):
            return None
    if coordinate is None or limit is None:
        return coordinate
    if past_limit(coordinate, limit, lambda: _written(value)):
        return None
    return coordinate


def _written(value: int | float | str) -> Decimal | None:
    """Return a coordinate cell's number exactly, as written."""
    if isinstance(value, str):
        return exact_number(value)
    if isinstance(value, _Fractional):
        return value.exact
    return Decimal(value)  # an int, or a double that is what was written


def _position(row: Mapping[str, Any]) -> tuple[float, float] | None:
    """Return a row's ``lat``/``lon`` as given, or None for no position.

    None when either cell is unknown (:func:`_coordinate`: half a position
    is no position) or the two are no place (a latitude past a pole, see
    :func:`~.geo.in_circle`): no place to show or to test against a zone.
    """
    latitude = _coordinate(row.get("lat"), 90)  # a longitude wraps: no limit
    return _published(latitude, _coordinate(row.get("lon")))


def _stated_position(
    row: Mapping[str, Any], found: tuple[float, float] | None
) -> tuple[str, ...]:
    """Name each of a row's ``lat``/``lon`` it states but that isn't shown.

    ``found`` is the row's :func:`_position`. Without one, a coordinate
    the row states (:func:`_unreadable`) is unreadable: not a finite
    number, part of a position that is no place, or half a position.
    ``lat`` before ``lon``.
    """
    latitude, longitude = found or (None, None)
    return _unreadable(row, {"lat": latitude, "lon": longitude})


def _vehicle_types(value: Any) -> Mapping[str, int] | None:
    """Normalize a station's ``vehicle_types_available`` to id -> count.

    ``count`` is a REQUIRED non-negative integer: an entry without a usable
    type id or count (absent, negative, fractional, a string) is dropped
    rather than coerced. An explicitly empty list is {}, i.e. zero of every
    type. Anything that isn't a list, or a non-empty list with no usable
    entry, is None, i.e. "not published".
    """
    if not isinstance(value, list):
        return None
    if not value:
        return FrozenDict({})
    types: dict[str, int] = {}
    for entry in value:
        if not isinstance(entry, Mapping):
            continue
        type_id = _record_id(entry.get("vehicle_type_id"))
        count = _count(entry.get("count"))
        if type_id is not None and count is not None:
            types[type_id] = count
    return FrozenDict(types) if types else None


def _reported_at(value: Any) -> datetime | None:
    """Parse a GBFS ``last_reported``, which changed type across versions.

    2.x ships POSIX seconds, 3.0 ships an RFC 3339 string, whose offset
    is REQUIRED (section 5.6): one without (``2026-07-31T12:13:20``), a
    bare date, or another ISO 8601 form names no instant, so None -- GBFS
    defines no default zone. A leap second (``:60``) reads as the second
    before it. The instant is returned in UTC, as every feeds-layer
    timestamp is; one UTC can't hold (year 1 ahead of UTC, 9999 behind
    it) is None. Anything else -- including a bool, which is an int in
    Python -- degrades to None like every other malformed scalar at this
    boundary.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        try:
            return datetime.fromtimestamp(value, tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None
    text = plain_text(value)  # read as every value is: trimmed
    if text is not None and (match := _RFC3339.fullmatch(text)) is not None:
        day, clock, fraction, offset = match.groups()
        if clock.endswith(":60"):
            clock = clock[:-2] + "59"
        offset = "+00:00" if offset in ("Z", "z") else offset
        try:
            return datetime.fromisoformat(
                f"{day}T{clock}{fraction or ''}{offset}"
            ).astimezone(UTC)
        except (OverflowError, ValueError):
            return None
    return None


def _datetime(value: Any) -> datetime | None:
    """Parse a GBFS Datetime (2.3+), such as a vehicle's ``available_until``.

    A Datetime is always a string, ISO 8601 with its zone, so it is read
    as :func:`_reported_at` reads a 3.0 timestamp (RFC 3339, the offset
    REQUIRED; returned in UTC). A number is no Datetime: unlike a 2.x
    Timestamp, this type was never POSIX seconds, so it is None rather
    than guessed at.
    """
    return _reported_at(value) if isinstance(value, str) else None


def _iso_date(value: Any) -> date | None:
    """Parse a GBFS ``YYYY-MM-DD`` cell, degrading to None on anything else.

    Only that form: ISO 8601's basic (``20260115``) and week dates aren't.
    Read trimmed, as every value is (:func:`_plain_text`).
    """
    text = plain_text(value)
    if text is None or not _ISO_DATE.fullmatch(text):
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _languages(data: Mapping[str, Any]) -> list[str]:
    """GBFS 3.0 ``languages`` (array) or 2.x ``language`` (single string).

    Each tag read as every tag is (:func:`~._language.language_tag`):
    trimmed, and a blank one is none.
    """
    raw = data.get("languages")
    if isinstance(raw, list):
        return [tag for item in raw if (tag := language_tag(item))]
    single = language_tag(data.get("language"))
    return [single] if single else []


def _plain_text(value: Any) -> str | None:
    """Return a string value, trimmed; blank or non-string degrades to None.

    The one rule for every feed (:func:`~._text.plain_text`), as a static
    cell is read: the spaces around a value are no part of it, so an id,
    a date or a URL reads as without them and a name keeps only the
    spacing inside it. Blank is empty or spaces only: a name, address or
    URL of nothing but spaces is no text, as a blank GTFS stop name is no
    name.
    """
    return plain_text(value)


def _count(value: Any) -> int | None:
    """Return a non-negative count; bools and junk degrade to None.

    JSON has one number type: ``2.0`` is the integer 2 (JSON Schema's
    ``integer`` accepts it); ``2.5`` is no count, nor is
    ``1.0000000000000001``, whose double is whole (:class:`_Fractional`).
    """
    if (
        isinstance(value, float)
        and value.is_integer()
        and not isinstance(value, _Fractional)
    ):
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= 0 else None


def _number(value: Any) -> float | None:
    """Return a finite number; bools, strings and junk degrade to None.

    An int wider than a float can hold raises OverflowError from
    ``float()``, so the conversion is guarded rather than the result
    checked -- a producer's absurd integer is malformed input like any
    other, and this boundary degrades instead of raising (see
    ``_ttl_seconds``).
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    try:
        converted = float(value)
    except (OverflowError, ValueError):
        return None
    return converted if math.isfinite(converted) else None


def _id_list(value: Any) -> list[str]:
    """Ids from a GBFS array, dropping entries that are not usable ids."""
    if not isinstance(value, list):
        return []
    return [found for item in value if (found := _record_id(item)) is not None]


def _alert_times(value: Any) -> list[tuple[datetime, datetime | None]]:
    """Return a GBFS alert's ``times`` array as (start, end) pairs.

    ``start`` is REQUIRED: a period without a usable one is dropped, never
    read as active since forever. A missing ``end`` is open-ended.
    """
    if not isinstance(value, list):
        return []
    return [
        (start, _reported_at(item.get("end")))
        for item in value
        if isinstance(item, Mapping)
        and (start := _reported_at(item.get("start"))) is not None
    ]


def _rows(document: Mapping[str, Any], key: str) -> list[Mapping[str, Any]]:
    """Extract the ``data.<key>`` row list, keeping object-shaped rows only.

    A GBFS document's envelope is producer data: ``data`` may be a list,
    the row list a string, a row an int. Every non-conforming shape
    degrades to "no rows" so the snapshot methods stay total.
    """
    data = document.get("data")
    rows = data.get(key) if isinstance(data, Mapping) else None
    if not isinstance(rows, list):
        return []
    return [row for row in rows if isinstance(row, Mapping)]


def _as_bool(value: Any) -> bool | None:
    """Read a GBFS boolean flag without lying on ambiguous input.

    A GBFS Boolean is JSON ``true``/``false``; the numbers ``1`` and ``0``
    are read as them too, as some producers send. Every other value is
    UNKNOWN (``None``) rather than coerced: ``bool("false")`` is ``True``
    in Python, and so would be ``0.5``, ``-1`` or an overflowed ``1e999``.
    """
    if isinstance(value, bool):
        return value
    if (
        isinstance(value, int | float)
        and not isinstance(value, _Fractional)
        and value in (0, 1)
    ):
        return value == 1
    return None


def _unreadable(row: Mapping[str, Any], read: Mapping[str, object]) -> tuple[str, ...]:
    """Name the fields ``row`` states but that were read as None.

    A field the row leaves out, sets to JSON null or gives as blank text
    (empty or spaces only: :func:`~._text.plain_text`) is absent, not
    unreadable: only a value present yet unknown to this library -- an
    enumeration value a newer GBFS adds, a Datetime naming no instant, or
    no string at all -- is listed.
    """
    return tuple(
        name for name, value in read.items() if value is None and _states(row.get(name))
    )


def _states(value: Any) -> bool:
    """Whether a row's cell states a value: not null, not blank text."""
    return value is not None and (not isinstance(value, str) or bool(plain_text(value)))


def _ttl_seconds(value: Any) -> float | None:
    """Read a document's ``ttl`` in seconds; None when it is unusable.

    A ttl that isn't a finite, non-negative number is unusable (None)
    rather than failing a document that otherwise parsed; ``0`` is a real
    declaration ("always refresh"). Plain numeric strings are accepted
    because producers do ship them, and an integer literal too large for a
    float is unusable like any other.
    """
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        return None
    if isinstance(value, str):
        ttl = ascii_number(value)  # float() alone takes other scripts' digits
        return ttl if ttl is not None and ttl >= 0 else None
    try:
        ttl = float(value)
    except (OverflowError, ValueError):
        return None
    return ttl if math.isfinite(ttl) and ttl >= 0 else None


def _document_lifetime(
    document: Mapping[str, Any], header_lifetime: float | None, requested_at: datetime
) -> float | None:
    """How long a GBFS document stays fresh, in seconds from ``requested_at``.

    The document's ``ttl`` counts from its own ``last_updated`` (GBFS: the
    data will be updated again ``ttl`` seconds after it last was), so a
    document already ``n`` seconds old when requested has ``ttl - n`` left,
    and the result never exceeds ``ttl`` (a ``last_updated`` in the future
    is clock skew, not extra freshness). A ``ttl`` that is present but
    unusable -- or can't be placed in time, its REQUIRED ``last_updated``
    missing or unparseable -- declares 0, just as an invalid ``max-age``
    would. When the
    HTTP headers declare a lifetime too (``header_lifetime``, also counted
    from the request), the shorter one wins; neither declaring anything is
    None. Runs on every response, a 304's included (with the stored
    document and the stored headers merged with the 304's), so a CDN's
    long ``max-age`` can never outlast the document's own ttl.
    """
    declared = [header_lifetime] if header_lifetime is not None else []
    if "ttl" in document:
        ttl = _ttl_seconds(document["ttl"])
        updated = _reported_at(document.get("last_updated"))
        if ttl is None or updated is None:
            declared.append(0.0)
        else:
            elapsed = max(0.0, (requested_at - updated).total_seconds())
            declared.append(max(0.0, ttl - elapsed))
    return min(declared, default=None)


def _endpoints_from_discovery(document: Any) -> dict[str, str]:
    """Resolve the name->url endpoint table from a GBFS discovery document.

    GBFS 3.x publishes ``data.feeds`` directly; 2.x nests the feed list
    under language codes (``data.en.feeds``), of which one language's
    feeds are read (:func:`_one_language`, as for a catalog record).
    The result feeds the same endpoint table the catalog path builds from
    version metadata, so every handle method works identically after this.

    Total over arbitrary JSON: any document that yields no usable
    name/url pair raises :class:`FeedParseError` — including an absent or
    wrongly typed ``data``, so a malformed discovery document can never
    surface as a KeyError/TypeError to a caller.
    """
    data = document.get("data") if isinstance(document, Mapping) else None
    blocks: list[tuple[object, list[Any]]] = []
    if isinstance(data, Mapping):
        feeds = data.get("feeds")
        if isinstance(feeds, list):
            blocks = [(None, feeds)]
        else:  # 2.x language-keyed layout
            blocks = [
                (tag, block["feeds"])
                for tag, block in data.items()
                if isinstance(block, Mapping) and isinstance(block.get("feeds"), list)
            ]
    tables: dict[object, dict[str, str]] = {}
    for tag, feeds in blocks:
        table = tables.setdefault(tag, {})
        for feed in feeds:
            if isinstance(feed, Mapping):
                _add_endpoint(table, feed.get("name"), feed.get("url"))
    if endpoints := _one_language(tables):
        return endpoints
    raise FeedParseError("GBFS discovery document lists no usable feeds")


def _add_endpoint(table: dict[str, str], name: object, url: object) -> None:
    """Add one listed endpoint to ``table``, if its name and url are text."""
    if (name := _plain_text(name)) is not None and (url := _plain_text(url)):
        table[name] = url


def _one_language(tables: Mapping[object, dict[str, str]]) -> dict[str, str]:
    """Return one language's endpoint table, from one per language listed.

    GBFS 2.x lists every feed once per language the system publishes, and
    one language's set is read, never a mix of two: the library's
    preferred language, else the language whose table -- the untagged
    endpoints below joined in -- holds the most distinct endpoint names,
    then the tag first in sorted order. The same order tells several
    preferred tags ("en", "en-US") apart, so the listing order never
    picks one. A language listing nothing usable (an empty "en" beside a
    full "fr") offers nothing to prefer.

    Tags are read as every tag is (:func:`~._language.language_tag`): " en"
    and "en" are one language, their tables merged. Endpoints listed with
    no language (none, or a blank tag) are no language of their own.
    MobilityData's catalog adds ``gbfs`` that way to a 2.x version whose
    gbfs.json doesn't list itself, and drops a tag it can't read to none.
    They join the language read, whose own entries win, and are read alone
    only when no language lists any (every 3.x table). ``{}`` when
    nothing usable is listed.
    """
    shared: dict[str, str] = {}
    merged: dict[str, dict[str, str]] = {}
    # Tables merge in a fixed order (None first, then the keys sorted as
    # text), so two naming one endpoint differently never depend on listing
    # order: of " en" and "en", "en"'s entry wins.
    for key in sorted(tables, key=lambda key: (key is not None, str(key))):
        tag = language_tag(key)
        if tag is None:
            shared.update(tables[key])
        else:
            merged.setdefault(tag, {}).update(tables[key])
    languages = {tag: table for tag, table in merged.items() if table}
    if not languages:
        return dict(shared)
    preferred = [tag for tag in languages if is_preferred_language(tag)]

    def merged_size(tag: str) -> int:
        own = languages[tag]
        return len(shared) + sum(1 for name in own if name not in shared)

    best = min(preferred or languages, key=lambda tag: (-merged_size(tag), tag))
    return {**shared, **languages[best]}


class GbfsFeedHandle:
    """Snapshot access to one GBFS system.

    Endpoints resolve either from catalog metadata (:meth:`create`) or
    straight from the system's own auto-discovery document
    (:meth:`create_from_url`); every snapshot method behaves identically
    on both. A discovery document is a GBFS file like any other: once its
    ``ttl`` lapses it is asked again, so a long-lived handle follows
    endpoints the system moves. Catalog endpoints are fixed for the
    handle's life.
    """

    def __init__(
        self,
        client: MobilityFeedsClient,
        feed: GbfsFeed | None,
        endpoints: dict[str, str],
        headers: Mapping[str, str] | None = None,
        *,
        discovery_url: str | None = None,
    ) -> None:
        """Initialize; internal — use MobilityFeedsClient.get_gbfs_feed()."""
        self._client = client
        self._feed = feed
        self._endpoints = endpoints
        self._headers = headers
        self._discovery_url = discovery_url
        # Per-url parsed documents, reused only as the producer allows: its
        # ttl (from last_updated) and HTTP freshness, the shorter winning,
        # or after a 304. Shared between concurrent calls.
        self._docs: FreshnessCache[dict[str, Any]] = FreshnessCache(
            lifetime=_document_lifetime
        )

    @classmethod
    async def create(cls, client: MobilityFeedsClient, feed_id: str) -> GbfsFeedHandle:
        """Resolve endpoint URLs from the newest catalog-listed version."""
        feed = await client.catalog.get_gbfs_feed(feed_id)
        # The highest version with endpoints wins. Versions that rank the
        # same ("3.0" and "3.0.0") are told apart by their text, then their
        # endpoints, so the catalog's listing order never picks the winner.
        ranked: list[tuple[tuple[Any, ...], dict[str, str]]] = []
        for version in feed.versions or []:
            # A 2.x version lists each endpoint once per language.
            tables: dict[object, dict[str, str]] = {}
            for endpoint in version.endpoints or []:
                table = tables.setdefault(endpoint.language, {})
                _add_endpoint(table, endpoint.name, endpoint.url)
            if endpoints := _one_language(tables):
                text = plain_text(version.version) or ""
                rank = (_version_key(version.version), text, sorted(endpoints.items()))
                ranked.append((rank, endpoints))
        best = max(ranked, key=lambda item: item[0])[1] if ranked else {}
        return cls(client, feed, best)

    @classmethod
    async def create_from_url(
        cls,
        client: MobilityFeedsClient,
        discovery_url: str,
        headers: Mapping[str, str] | None = None,
    ) -> GbfsFeedHandle:
        """Resolve endpoint URLs from a GBFS auto-discovery document.

        The discovery document (``gbfs.json``) is the spec's standard
        entry point and already lists every published endpoint, so no
        catalog lookup is needed — its feed list becomes the same endpoint
        table :meth:`create` builds from catalog version metadata.
        ``headers`` apply to the discovery fetch and every subsequent
        document fetch made through this handle -- except that Authorization,
        Cookie and Proxy-Authorization go only to endpoints at the discovery
        URL's own origin: the endpoint URLs are the producer's data, and a
        credential addressed to one origin isn't sent to another (as on a
        redirect, RFC 9110 section 15.4). Credentials in ``discovery_url``
        are carried the same way: sent (Basic auth) to the discovery fetch
        and, as an Authorization header, to every endpoint at its origin
        (the whole origin, as a caller's header is), never to another; they
        count as the caller's (``credentials_sent``) wherever they went. An
        endpoint URL with credentials of its own is fetched with them, in
        place of a carried Authorization header -- the caller's or the
        discovery URL's -- which then doesn't count as sent.
        """
        handle = cls(client, None, {}, headers=headers, discovery_url=discovery_url)
        await handle._endpoint_table()  # fetched now: a bad URL fails here
        return handle

    async def _endpoint_table(self) -> dict[str, str]:
        """Return the endpoint table, re-read from discovery once its ttl lapses.

        A re-read that fails keeps the last table that worked: it only lists
        where the documents are, which are each still fetched fresh. The
        first read, when the handle is created, has none to keep and raises.
        """
        if self._discovery_url is not None:
            try:
                self._endpoints = _endpoints_from_discovery(
                    await self._fetch_cached(self._discovery_url, "GBFS discovery URL")
                )
            except (SourceAuthenticationError, SourceConnectionError, FeedParseError):
                if not self._endpoints:
                    raise
        return self._endpoints

    async def _document(
        self, name: str, endpoints: Mapping[str, str] | None = None
    ) -> dict[str, Any]:
        """One endpoint's document; ``endpoints`` is a table read this call."""
        if endpoints is None:
            endpoints = await self._endpoint_table()
        url = endpoints.get(name)
        if url is None:
            raise SourceConnectionError(f"GBFS endpoint not published: {name}")
        return await self._fetch_cached(url, f"GBFS {name} endpoint URL")

    def _headers_for(self, url: str) -> dict[str, str]:
        """Return the caller's headers for ``url``.

        Credentials only within the discovery URL's origin (see
        :meth:`create_from_url`): the caller's credential headers, and the
        discovery URL's own credentials as an Authorization header -- for
        every URL there but the discovery URL itself, which sends its own.
        The caller can't give both (see :func:`._urls.require_caller_inputs`).
        A URL with credentials of its own sends those instead (see
        :func:`._redirects.get_withholding`).
        """
        headers = dict(self._headers or {})
        if self._discovery_url is None:
            return headers
        if not same_origin(url, self._discovery_url):
            return {
                name: value
                for name, value in headers.items()
                if name.lower() not in CREDENTIAL_HEADERS
            }
        carried = basic_credentials(self._discovery_url)
        if carried is not None and url != self._discovery_url:
            headers["Authorization"] = carried
        return headers

    async def _fetch_cached(self, url: str, context: str) -> dict[str, Any]:
        """One GBFS document, reused as long as the producer allows.

        The cache derives the document's freshness from it (see
        :func:`_document_lifetime`).

        Only the discovery URL given to :meth:`create_from_url` is the
        caller's (its credentials count as sent, at the discovery fetch and
        as the header :meth:`_headers_for` carries them in); endpoint URLs
        are the producer's data.
        """
        _require_http_url(url, context)  # the one check, before _headers_for
        return await cached_document(
            self._docs,
            self._client,
            url,
            headers=self._headers_for(url),
            label="GBFS endpoint",
            missing="a document",
            parse=_json_document,
            caller_url=url == self._discovery_url,
        )

    async def get_system_info(self) -> GbfsSystemInfo:
        """GBFS system information.

        A document without a usable ``system_id`` raises
        :class:`FeedParseError`: the id is this system's identity, and a
        synthesized one would silently key consumer state to nothing.
        """
        data = (await self._document("system_information"))["data"]
        system_id = _record_id(
            data.get("system_id") if isinstance(data, Mapping) else None
        )
        if system_id is None:
            raise FeedParseError("GBFS system_information document has no system_id")
        return GbfsSystemInfo(
            system_id=system_id,
            name=_localized(data.get("name")),
            short_name=_localized(data.get("short_name")),
            operator=_localized(data.get("operator")),
            timezone=_plain_text(data.get("timezone")),
            languages=tuple(_languages(data)),
            url=_plain_text(data.get("url")),
            purchase_url=_plain_text(data.get("purchase_url")),
            start_date=_iso_date(data.get("start_date")),
            phone_number=_plain_text(data.get("phone_number")),
            email=_plain_text(data.get("email")),
            feed_contact_email=_plain_text(data.get("feed_contact_email")),
            license_url=_plain_text(data.get("license_url")),
            terms_url=_localized(data.get("terms_url")) or None,
            privacy_url=_localized(data.get("privacy_url")) or None,
            opening_hours=_plain_text(data.get("opening_hours")),
        )

    async def _optional_rows(self, name: str, key: str) -> list[Mapping[str, Any]]:
        """Rows from a document a system need not publish at all.

        These endpoints are optional in GBFS (``vehicle_types`` only
        conditionally required -- without it every vehicle is a
        non-motorized bicycle), and discovery only lists what a system
        actually serves -- so "not published" is a normal answer meaning
        "no such records", not a failure. So is a listed one answering 404:
        "OPTIONAL files MAY 404. A 404 of an OPTIONAL file SHOULD NOT be
        considered an error." Any other error still raises.
        """
        endpoints = await self._endpoint_table()
        if name not in endpoints:
            return []
        try:
            return _rows(await self._document(name, endpoints), key)
        except SourceConnectionError as err:
            if err.status == HTTPStatus.NOT_FOUND:
                return []
            raise

    async def get_file_names(self) -> frozenset[str]:
        """Names of the files the system publishes, such as ``vehicle_status``.

        For a handle from :meth:`create_from_url`, the feeds ``gbfs.json``
        lists (for 2.x, the language block the handle reads), re-read once
        its ttl lapses; a re-read that fails keeps the last list, so a
        source failure doesn't make this raise once the handle exists (a
        getter reports the system being unreachable). For a handle from
        :meth:`create`, the files the catalog records for the highest
        version that has any, fixed for the handle's life: none when the
        catalog records no endpoints.

        It answers whether a file is published, which an empty getter
        can't: a dockless system with every vehicle rented has no vehicles
        to list.
        """
        return frozenset(await self._endpoint_table())

    async def get_vehicle_types(self) -> list[GbfsVehicleType]:
        """Vehicle types, resolving the ids stations and vehicles reference."""
        types: list[GbfsVehicleType] = []
        for row in await self._optional_rows("vehicle_types", "vehicle_types"):
            type_id = _record_id(row.get("vehicle_type_id"))
            if type_id is None:
                continue
            form_factor = vocab_or_none(GbfsFormFactor, row.get("form_factor"))
            propulsion_type = vocab_or_none(
                GbfsPropulsionType, row.get("propulsion_type")
            )
            types.append(
                GbfsVehicleType(
                    id=type_id,
                    form_factor=form_factor,
                    propulsion_type=propulsion_type,
                    name=_localized(row.get("name")),
                    max_range_m=_number(row.get("max_range_meters")),
                    rider_capacity=_count(row.get("rider_capacity")),
                    unreadable_fields=_unreadable(
                        row,
                        {
                            "form_factor": form_factor,
                            "propulsion_type": propulsion_type,
                        },
                    ),
                )
            )
        return types

    async def get_pricing_plans(self) -> list[GbfsPricingPlan]:
        """Pricing plans, resolving a vehicle's ``pricing_plan_id``."""
        return [
            GbfsPricingPlan(
                id=plan_id,
                name=_localized(row.get("name")),
                currency=_plain_text(row.get("currency")),
                price=_number(row.get("price")),
                is_taxable=_as_bool(row.get("is_taxable")),
                description=_localized(row.get("description")),
            )
            for row in await self._optional_rows("system_pricing_plans", "plans")
            if (plan_id := _record_id(row.get("plan_id"))) is not None
        ]

    async def get_regions(self) -> list[GbfsSystemRegion]:
        """Service regions, resolving a station's ``region_id``."""
        return [
            GbfsSystemRegion(id=region_id, name=_localized(row.get("name")))
            for row in await self._optional_rows("system_regions", "regions")
            if (region_id := _record_id(row.get("region_id"))) is not None
        ]

    async def get_alerts(self) -> list[GbfsAlert]:
        """GBFS system alerts.

        The same name as the transit handle's ``get_alerts``, scoped the
        GBFS way: to stations and regions, not routes and trips.
        """
        return [
            GbfsAlert(
                id=alert_id,
                type=(alert_type := vocab_or_none(GbfsAlertType, row.get("type"))),
                summary=_localized(row.get("summary")),
                description=_localized(row.get("description")),
                url=_localized(row.get("url")) or None,
                station_ids=tuple(_id_list(row.get("station_ids"))),
                region_ids=tuple(_id_list(row.get("region_ids"))),
                last_updated=_reported_at(row.get("last_updated")),
                active_periods=tuple(_alert_times(row.get("times"))),
                unreadable_fields=_unreadable(row, {"type": alert_type}),
            )
            for row in await self._optional_rows("system_alerts", "alerts")
            if (alert_id := _record_id(row.get("alert_id"))) is not None
        ]

    async def get_stations(self, zone: Circle | None = None) -> list[GbfsStation]:
        """Stations with information and status merged by station_id.

        With ``zone``, only stations inside the circle are returned (stations
        without coordinates are excluded when filtering) — this powers both
        the config-flow station multi-select and zone-scoped station sensors.
        Information rows without a usable ``station_id`` are skipped: the
        merge and the returned ``id`` both key on it. Systems that publish no
        ``station_information`` return ``[]``; an empty endpoint table (a
        non-GBFS payload) still raises.
        """
        # Dockless-only systems publish no stations; mirror get_vehicles()'s
        # [] for docked-only systems instead of failing.
        endpoints = await self._endpoint_table()
        if endpoints and "station_information" not in endpoints:
            return []
        info_rows = _rows(
            await self._document("station_information", endpoints), "stations"
        )
        status_rows = _rows(
            await self._document("station_status", endpoints), "stations"
        )
        status_by_id = {_record_id(row.get("station_id")): row for row in status_rows}
        stations: list[GbfsStation] = []
        for info in info_rows:
            found = _position(info)
            latitude, longitude = found or (None, None)
            if zone is not None and (
                latitude is None
                or longitude is None
                or not in_circle(zone, latitude, longitude)
            ):
                continue
            station_id = _record_id(info.get("station_id"))
            if station_id is None:
                continue
            status: Mapping[str, Any] = status_by_id.get(station_id, {})
            stations.append(
                GbfsStation(
                    id=station_id,
                    name=_localized(info.get("name")),
                    short_name=_localized(info.get("short_name")),
                    latitude=latitude,
                    longitude=longitude,
                    # Same _count guard as the disabled counts beside them:
                    # these are declared int | None, and a producer string
                    # would otherwise flow straight through the type.
                    capacity=_count(info.get("capacity")),
                    bikes_available=_count(
                        status.get(
                            "num_bikes_available",
                            status.get("num_vehicles_available"),
                        )
                    ),
                    docks_available=_count(status.get("num_docks_available")),
                    bikes_disabled=_count(
                        status.get(
                            "num_bikes_disabled",
                            status.get("num_vehicles_disabled"),
                        )
                    ),
                    docks_disabled=_count(status.get("num_docks_disabled")),
                    is_installed=_as_bool(status.get("is_installed")),
                    is_renting=_as_bool(status.get("is_renting")),
                    is_returning=_as_bool(status.get("is_returning")),
                    is_virtual_station=_as_bool(info.get("is_virtual_station")),
                    last_reported=_reported_at(status.get("last_reported")),
                    address=_plain_text(info.get("address")),
                    cross_street=_plain_text(info.get("cross_street")),
                    post_code=_plain_text(info.get("post_code")),
                    region_id=_record_id(info.get("region_id")),
                    vehicle_types_available=_vehicle_types(
                        status.get("vehicle_types_available")
                    ),
                    rental_uris=_rental_uris(info.get("rental_uris")),
                    unreadable_fields=_stated_position(info, found),
                )
            )
        return stations

    async def _station_positions(
        self, endpoints: Mapping[str, str]
    ) -> dict[str, tuple[float | None, float | None]]:
        """Each station's published position, by id ({} without stations)."""
        if "station_information" not in endpoints:
            return {}
        rows = _rows(await self._document("station_information", endpoints), "stations")
        return {
            station_id: _position(row) or (None, None)
            for row in rows
            if (station_id := _record_id(row.get("station_id"))) is not None
        }

    async def get_vehicles(self, zone: Circle | None = None) -> list[GbfsVehicle]:
        """Vehicles not in active rental, optionally filtered to a circular zone.

        Uses ``vehicle_status`` (GBFS 3.x) when published, else falls back to
        ``free_bike_status`` (2.x). Returns [] for docked-only systems,
        and for a docked system (one publishing ``station_information``)
        whose listed vehicle file answers 404: the file is OPTIONAL there,
        and "a 404 of an OPTIONAL file SHOULD NOT be considered an error".
        For a dockless system it is REQUIRED, so its 404 still raises.
        Filtering is client-side: GBFS has no server-side geo-query.
        Rows without a usable id are skipped. A vehicle at a station need not
        report coordinates (``lat``/``lon`` are REQUIRED only without a
        ``station_id``): it is kept with None coordinates, and a ``zone``
        places it at its station (from ``station_information``). A row
        with neither is invalid and skipped (a free-floating vehicle IS its
        position).
        """
        endpoints = await self._endpoint_table()
        if "vehicle_status" in endpoints:
            name, key, id_key = "vehicle_status", "vehicles", "vehicle_id"
        elif "free_bike_status" in endpoints:
            name, key, id_key = "free_bike_status", "bikes", "bike_id"
        else:
            return []
        try:
            rows = _rows(await self._document(name, endpoints), key)
        except SourceConnectionError as err:
            # The file is OPTIONAL for a docked system (one publishing
            # station_information) and REQUIRED for a dockless one, so its
            # 404 is "no records" only for the first (see _optional_rows).
            if (
                err.status == HTTPStatus.NOT_FOUND
                and "station_information" in endpoints
            ):
                return []
            raise
        station_at = (
            await self._station_positions(endpoints)
            if zone is not None and any(_position(row) is None for row in rows)
            else {}
        )
        vehicles: list[GbfsVehicle] = []
        for row in rows:
            vehicle_id = _record_id(row.get(id_key))
            found = _position(row)
            latitude, longitude = found or (None, None)
            station_id = _record_id(row.get("station_id"))
            located = found is not None
            if vehicle_id is None or not (located or station_id is not None):
                continue
            position = (
                (latitude, longitude)
                if located
                else station_at.get(station_id or "", (None, None))
            )
            if zone is not None and not (
                position[0] is not None
                and position[1] is not None
                and in_circle(zone, position[0], position[1])
            ):
                continue
            # "If this field is empty, it indicates that the vehicle is
            # available indefinitely": an empty (or blank) string is no
            # deadline, not an unreadable one (_unreadable).
            available_until = _datetime(row.get("available_until"))
            vehicles.append(
                GbfsVehicle(
                    id=vehicle_id,
                    # Half a position is no position.
                    latitude=latitude if located else None,
                    longitude=longitude if located else None,
                    is_reserved=_as_bool(row.get("is_reserved")),
                    is_disabled=_as_bool(row.get("is_disabled")),
                    # _record_id, matching _vehicle_types and
                    # get_vehicle_types: a producer using numeric type ids
                    # would otherwise yield int 7 here and "7" there, and
                    # the GbfsVehicleType join would never match.
                    vehicle_type_id=_record_id(row.get("vehicle_type_id")),
                    current_range_m=_number(row.get("current_range_meters")),
                    current_fuel_percent=_number(row.get("current_fuel_percent")),
                    last_reported=_reported_at(row.get("last_reported")),
                    station_id=station_id,
                    home_station_id=_record_id(row.get("home_station_id")),
                    pricing_plan_id=_record_id(row.get("pricing_plan_id")),
                    rental_uris=_rental_uris(row.get("rental_uris")),
                    available_until=available_until,
                    unreadable_fields=(
                        *_stated_position(row, found),
                        *_unreadable(row, {"available_until": available_until}),
                    ),
                )
            )
        return vehicles
