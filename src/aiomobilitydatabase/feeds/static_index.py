"""Synchronous SQLite index over a static GTFS dataset.

Everything in this module is synchronous by design: callers in async code
MUST invoke build/open/query methods through ``asyncio.to_thread`` so the
event loop is never blocked (a hard Home Assistant requirement).
"""

from __future__ import annotations

import bisect
import csv
import heapq
import io
import itertools
import json
import lzma
import math
import operator
import os
import sqlite3
import sys
import tempfile
import zipfile
import zlib
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import IntEnum
from pathlib import Path
from typing import IO, Any, Literal, NamedTuple, cast
from urllib.parse import quote
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .._json import loads as json_loads
from ._booking import booking_window
from ._numbers import ascii_number, exact_number, past_limit
from ._static_validators import DatasetValidators
from ._text import _trim
from .exceptions import FeedParseError
from .geo import polygon_is_valid
from .models import (
    Agency,
    BikesAllowed,
    BookingRule,
    BookingType,
    BookingWindow,
    FeedInfo,
    FlexLocation,
    FlexPolygon,
    LocationGroup,
    PickupDropOffType,
    Route,
    Stop,
    StopLocationType,
    WheelchairAccess,
)

# v3: descriptive surface sweep (stop desc/url/zone/timezone, route
# desc/sort_order, trip short_name/block_id, feed_info table).
# v4: agencies.email, feed_info.contact_email/contact_url.
# v5: calendar and calendar_dates dates stored canonical (YYYYMMDD, or NULL
#     when unparseable) -- same columns, different contents, so old caches
#     must not be reused.
# v14: every cell read trimmed and CR kept in quoted cells, so text and
#     blank cells store differently; agency.txt's first VALID zone in meta.
#     Same columns, different contents.
# v15: frequencies.txt stored as written, its trips' calls as templates
#     (frequencies, template_stop_times, template_flex_stop_times):
#     repetitions are made at query time; trips loses source_trip_id,
#     start_secs and slot_secs, which only repetitions used.
# v16: calendar_dates indexed by service and date, so a service's
#     exceptions are read without scanning every service's.
# v17: every call carries its trip's service (services, service_key),
#     indexed by stop and service, so a board reads only the services
#     running on its days.
# v18: calls indexed by stop and departure too, so a board or a journey
#     scans a stop's calls in its window where seeking each service would
#     cost more.
# BUMP THIS whenever _SCHEMA changes. A cache stamped with an older
# version is discarded and rebuilt; leaving the number alone makes a
# stale cache pass validation and then fail on the first query for a
# column it does not have. test_schema_fingerprint_matches_version
# fails if the two drift apart.
SCHEMA_VERSION = 18
_BATCH_SIZE = 5000
_SECONDS_OR_MINUTES_PER_UNIT = 60

# Descriptive vocabulary columns are stored as the raw parsed ints, with a
# blank or absent cell resolved to the value GTFS gives "empty" (see
# _defaulted_int) and NULL for unparseable values; the closed-vocabulary
# enums live at the Python model boundary only, where out-of-vocabulary ints
# turn into None.
_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE agencies (
    id TEXT, name TEXT, url TEXT, timezone TEXT,
    lang TEXT, phone TEXT, fare_url TEXT, email TEXT
);
CREATE TABLE stops (
    id TEXT PRIMARY KEY, name TEXT, lat REAL, lon REAL,
    parent_station TEXT, location_type INTEGER,
    stop_code TEXT, platform_code TEXT, wheelchair_boarding INTEGER,
    description TEXT, url TEXT, zone_id TEXT, timezone TEXT
);
CREATE TABLE routes (
    id TEXT PRIMARY KEY, short_name TEXT, long_name TEXT, type INTEGER,
    agency_id TEXT, color TEXT, text_color TEXT, url TEXT,
    description TEXT, sort_order INTEGER
);
CREATE TABLE trips (
    id TEXT PRIMARY KEY, route_id TEXT NOT NULL,
    service_id TEXT NOT NULL, headsign TEXT,
    wheelchair_accessible INTEGER, bikes_allowed INTEGER, direction_id INTEGER,
    short_name TEXT, block_id TEXT,
    -- The trip's first departure (see StaticIndex._store_first_departures),
    -- filled once every stop_time is loaded; NULL with no timed call (a
    -- frequency trip's own row among them: its calls are a template).
    first_secs INTEGER,
    -- Whether the trip's times are as stated: 1 on a plain trip (and on a
    -- frequency trip's own row: each repetition takes its frequencies.txt
    -- row's exact_times); NULL on a frequencies.txt trip the loader
    -- cannot repeat (no timed call: Flex calls alone, windows around
    -- untimed stops, or no calls), whose windows are the template's, no
    -- run's -- read as unknown.
    exact_times INTEGER
);
-- GTFS-RT's alternative trip matching names a trip by route, direction and
-- first departure.
CREATE INDEX ix_trips_route_start ON trips (route_id, direction_id, first_secs);
-- Each service trips.txt names, by a small integer key: a call carries its
-- trip's service by key (see stop_times), a few bytes where an id written
-- out could take dozens on every call.
CREATE TABLE services (
    service_key INTEGER PRIMARY KEY, service_id TEXT NOT NULL UNIQUE
);
-- Single-record feed metadata (feed_info.txt); dates stay raw YYYYMMDD
-- text cells, parsed leniently at the model boundary like every other
-- descriptive value.
CREATE TABLE feed_info (
    publisher_name TEXT, publisher_url TEXT, lang TEXT, version TEXT,
    start_date TEXT, end_date TEXT, contact_email TEXT, contact_url TEXT
);
-- ``service_key`` is the trip's service (see services); NULL for a trip
-- trips.txt doesn't list, which no service runs.
CREATE TABLE stop_times (
    trip_id TEXT NOT NULL, stop_id TEXT NOT NULL,
    arrival_secs INTEGER, departure_secs INTEGER, stop_sequence INTEGER NOT NULL,
    pickup_type INTEGER, drop_off_type INTEGER, timepoint INTEGER,
    stop_headsign TEXT, service_key INTEGER
);
-- A board, or a journey's origin, reads the running services' calls at a
-- stop in its window by whichever index costs less (see
-- StaticIndex._seeks_by_service): seeking each service's, or scanning the
-- stop's in time order, passing over the other services' calls in the
-- index (which holds their service too) without reading their rows.
CREATE INDEX ix_stop_times_stop_service
    ON stop_times (stop_id, service_key, departure_secs);
CREATE INDEX ix_stop_times_stop_departure
    ON stop_times (stop_id, departure_secs, service_key);
-- Per-trip ordered stop calls: RT delay propagation resolves StopTimeUpdates
-- against a trip's full static stop order at query time, and the frequency
-- loader reads whole templates by trip during build.
CREATE INDEX ix_stop_times_trip_sequence ON stop_times (trip_id, stop_sequence);
-- GTFS-Flex calls: a zone (location_id), a stop group (location_group_id),
-- or a stop served within a pickup/drop-off window. Never a timed call, so
-- never on a board or in a journey; kept so a GTFS-RT stop_sequence naming
-- one still marks its place in the trip.
CREATE TABLE flex_stop_times (
    trip_id TEXT NOT NULL, stop_sequence INTEGER NOT NULL,
    stop_id TEXT, location_id TEXT, location_group_id TEXT,
    start_window_secs INTEGER, end_window_secs INTEGER,
    pickup_type INTEGER, drop_off_type INTEGER,
    pickup_booking_rule_id TEXT, drop_off_booking_rule_id TEXT,
    stop_headsign TEXT
);
CREATE INDEX ix_flex_stop_times_trip ON flex_stop_times (trip_id, stop_sequence);
-- On-demand queries find calls by the place they serve.
CREATE INDEX ix_flex_stop_times_location ON flex_stop_times (location_id);
CREATE INDEX ix_flex_stop_times_group ON flex_stop_times (location_group_id);
CREATE INDEX ix_flex_stop_times_stop ON flex_stop_times (stop_id);
-- GTFS-Flex zones (locations.geojson). polygons is JSON: a list of
-- polygons, each a list of rings (the exterior, then its holes), each ring
-- a list of [latitude, longitude] -- swapped at load from GeoJSON's
-- [longitude, latitude].
CREATE TABLE locations (
    id TEXT PRIMARY KEY, name TEXT, description TEXT, polygons TEXT NOT NULL
);
CREATE TABLE location_groups (id TEXT PRIMARY KEY, name TEXT);
CREATE TABLE location_group_stops (
    location_group_id TEXT NOT NULL, stop_id TEXT NOT NULL
);
-- Durations in minutes, as booking_rules.txt gives them; the two Time
-- columns as seconds, like every other GTFS time here. ``unreadable`` names
-- (space-separated) the prior-notice fields the file states but that can't
-- be read (unparseable, or a time past what a duration holds): stored NULL
-- like a blank cell, they are not absent.
CREATE TABLE booking_rules (
    id TEXT PRIMARY KEY, booking_type INTEGER,
    prior_notice_duration_min INTEGER, prior_notice_duration_max INTEGER,
    prior_notice_last_day INTEGER, prior_notice_last_secs INTEGER,
    prior_notice_start_day INTEGER, prior_notice_start_secs INTEGER,
    prior_notice_service_id TEXT, message TEXT, pickup_message TEXT,
    drop_off_message TEXT, phone_number TEXT, info_url TEXT, booking_url TEXT,
    unreadable TEXT
);
-- frequencies.txt, as written, for each trip the loader repeats (see
-- StaticIndex._load_frequencies): its repetitions are made when a query
-- asks about them, never stored. ``row_order`` is the row's place in the
-- file -- a start two rows share is the first one's -- and ``anchor_secs``
-- the template time each repetition's start stands for. Rows holding no
-- start are left out.
CREATE TABLE frequencies (
    trip_id TEXT NOT NULL, row_order INTEGER NOT NULL,
    start_secs INTEGER NOT NULL, end_secs INTEGER NOT NULL,
    headway_secs INTEGER NOT NULL, exact_times INTEGER,
    anchor_secs INTEGER NOT NULL
);
CREATE INDEX ix_frequencies_trip ON frequencies (trip_id, row_order);
-- A repeated trip's calls: the template each repetition moves to its
-- start. Kept apart from stop_times and flex_stop_times, which hold only
-- the calls of trips that run as written. Laid out as stop_times is: the
-- loader copies a template's rows whole.
CREATE TABLE template_stop_times (
    trip_id TEXT NOT NULL, stop_id TEXT NOT NULL,
    arrival_secs INTEGER, departure_secs INTEGER, stop_sequence INTEGER NOT NULL,
    pickup_type INTEGER, drop_off_type INTEGER, timepoint INTEGER,
    stop_headsign TEXT, service_key INTEGER
);
-- A template's times are its repetitions' only once moved: read whole, by
-- stop and service, or by stop, passing over the other services' calls
-- in the index (see StaticIndex._seeks_by_service).
CREATE INDEX ix_template_stop_times_stop_service
    ON template_stop_times (stop_id, service_key);
CREATE INDEX ix_template_stop_times_trip
    ON template_stop_times (trip_id, stop_sequence);
CREATE TABLE template_flex_stop_times (
    trip_id TEXT NOT NULL, stop_sequence INTEGER NOT NULL,
    stop_id TEXT, location_id TEXT, location_group_id TEXT,
    start_window_secs INTEGER, end_window_secs INTEGER,
    pickup_type INTEGER, drop_off_type INTEGER,
    pickup_booking_rule_id TEXT, drop_off_booking_rule_id TEXT,
    stop_headsign TEXT
);
CREATE INDEX ix_template_flex_stop_times_trip
    ON template_flex_stop_times (trip_id, stop_sequence);
CREATE INDEX ix_template_flex_stop_times_location
    ON template_flex_stop_times (location_id);
CREATE INDEX ix_template_flex_stop_times_group
    ON template_flex_stop_times (location_group_id);
CREATE INDEX ix_template_flex_stop_times_stop ON template_flex_stop_times (stop_id);
CREATE TABLE calendar (
    service_id TEXT PRIMARY KEY,
    monday INTEGER, tuesday INTEGER, wednesday INTEGER, thursday INTEGER,
    friday INTEGER, saturday INTEGER, sunday INTEGER,
    start_date TEXT, end_date TEXT
);
CREATE TABLE calendar_dates (
    service_id TEXT NOT NULL, date TEXT NOT NULL, exception_type INTEGER NOT NULL
);
CREATE INDEX ix_calendar_dates_date ON calendar_dates (date);
CREATE INDEX ix_calendar_dates_service_date ON calendar_dates (service_id, date);
"""

_EXCEPTION_SERVICE_ADDED = 1
# Open-ended scans never reach past this instant: a calendar running to year
# 9999 ("forever") would otherwise overflow date arithmetic near datetime.max.
_LATEST_INSTANT = datetime(9999, 12, 1, tzinfo=UTC)
# Nor start before this one: two days past datetime.min, so every local date
# and service-day start a query derives from it stays representable.
_EARLIEST_INSTANT = datetime(1, 1, 3, tzinfo=UTC)
# Departures further past their service day than this are placed row by row,
# not by scanning every day back (see StaticIndex._reach_profile). Any value
# is correct -- it only moves work between the day scan and the placement;
# four days keeps real night and multi-day services in the scan.
_LONG_REACH = 4 * 86_400
_EXCEPTION_SERVICE_REMOVED = 2
# GTFS-RT requires start_date for a trip lasting longer than this.
_ONE_DAY = 86_400
# The SQL stand-in for an id list's place in an ``IN`` clause (``IN _IDS``),
# replaced by one slice's marks (see StaticIndex._select).
_IDS = "(??)"


# What opening or checking a cached index can raise when its file is
# damaged: SQLite's errors, the OS's, text SQLite returns -- or quotes in
# its own message -- that no longer decodes, and a damaged length asking
# for more memory than there is. One definition for every open and check.
_CACHE_DAMAGE: tuple[type[BaseException], ...] = (
    sqlite3.Error,
    OSError,
    UnicodeDecodeError,
    MemoryError,
)
# What reopening a just-built index can raise when it is no index: those,
# but MemoryError -- on a file the build just wrote and closed, that is the
# machine, and propagates (the whole-file check alone reads it as damage,
# as it does for open_cached) -- and an unusable timezone in its meta.
_REOPEN_ERRORS: tuple[type[BaseException], ...] = (
    *(error for error in _CACHE_DAMAGE if error is not MemoryError),
    ZoneInfoNotFoundError,
    ValueError,
    TypeError,
)
# What opening a cached index can raise when it is none to serve: damage
# (MemoryError too: a damaged length can ask for more than there is), and
# an unusable timezone in its meta. Each is a cache miss.
_CACHE_MISSES: tuple[type[BaseException], ...] = (
    *_CACHE_DAMAGE,
    ZoneInfoNotFoundError,
    ValueError,
    TypeError,
)
# What decoding a value the index stored can raise when the value is damaged
# (see StaticIndex._decoded); RecursionError for JSON nested past the stack.
_STORED_DAMAGE: tuple[type[BaseException], ...] = (
    ValueError,
    TypeError,
    AttributeError,
    KeyError,
    IndexError,
    RecursionError,
)
# SQLite's result codes for a damaged database: a malformed page
# (SQLITE_CORRUPT), or a file that is not a database (SQLITE_NOTADB).
_DAMAGE_CODES = frozenset({sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB})
# What a built index's sqlite_master holds: _SCHEMA, as SQLite records it.
_SCHEMA_ROWS_SQL = "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY 1, 2"


def _schema_rows() -> list[tuple[Any, ...]]:
    """Return the sqlite_master rows _SCHEMA creates (root pages aside)."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(_SCHEMA)
        return conn.execute(_SCHEMA_ROWS_SQL).fetchall()
    finally:
        conn.close()


_PRISTINE_SCHEMA = _schema_rows()


def _column_types() -> dict[str, type]:
    """Map each column name in _SCHEMA to the Python type it reads back as.

    Every column is declared INTEGER, REAL or TEXT (none BLOB), and a name
    means one type in every table, so a result column's name -- an
    expression is aliased to the column it computes -- says what its
    values must be. ``rowid`` is an integer, and so is ``counted``, the
    name a count of rows is given.
    """
    kinds = {"INTEGER": int, "REAL": float, "TEXT": str}
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(_SCHEMA)
        found: dict[str, type] = {"rowid": int, "counted": int}
        for (table,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall():
            for _cid, name, declared, *_rest in conn.execute(
                f"PRAGMA table_info({table})"
            ).fetchall():
                # Not an assert: ``python -O`` would strip the setdefault.
                kind = kinds[declared]
                if found.setdefault(name, kind) is not kind:
                    raise RuntimeError(f"column {name} has two types")
        return found
    finally:
        conn.close()


_COLUMN_TYPES = _column_types()
_NONE = type(None)


def _damaged(err: sqlite3.Error) -> bool:
    """Report whether ``err`` says the database file is damaged.

    SQLite's damage codes, or the module's own OperationalError (no code),
    which it raises for a stored value that does not decode as UTF-8 --
    and the build stores nothing else.
    """
    code = getattr(err, "sqlite_errorcode", None)
    if code is None:
        return isinstance(err, sqlite3.OperationalError)
    return code & 0xFF in _DAMAGE_CODES


def _maybe_damaged(err: sqlite3.Error) -> bool:
    """Report whether ``err`` may be damage SQLite has no code for.

    A schema whose text still parses but names other columns ("no such
    column"), a header past what this SQLite reads ("unsupported file
    format"): SQLITE_ERROR, as a mistaken statement would be. Whether the
    file still checks out decides which it is (see StaticIndex._query).
    """
    return (
        isinstance(err, sqlite3.OperationalError)
        and getattr(err, "sqlite_errorcode", None) == sqlite3.SQLITE_ERROR
    )


class _Ids[T: (str, int)](NamedTuple):
    """A caller- or data-sized list of ids (or keys), bound to one ``IN _IDS``."""

    values: tuple[T, ...]


def _ids(values: Iterable[str]) -> _Ids[str]:
    """Collect ``values`` as ids, each once: a repeat matches nothing more."""
    return _Ids(tuple(sorted(set(values))))


def _keyed(column: str, *, by_service: bool) -> str:
    """Return the service key ``column`` as a read keeping some keys names it.

    Read by service (see StaticIndex._seeks_by_service): the bare column,
    which SQLite seeks each key of in an index holding it. Scanned: under a
    unary plus, which keeps SQLite from seeking any index by it
    ("Disqualifying WHERE clause terms" in its query optimizer overview),
    so the scan passes over the other services' calls as it reads them,
    in the index, before joining anything to them.
    """
    return column if by_service else f"+{column}"


# A journey needs a time at both ends, a pickup at the origin and a drop-off
# at the destination: pickup_type/drop_off_type 1 is "No pickup available" /
# "No drop off available". (2 and 3 -- arrange by phone, coordinate with the
# driver -- are still a pickup.) An unparseable cell (NULL) is no evidence
# either way and does not exclude the call.
_USABLE_PAIR_SQL = (
    "AND o.departure_secs IS NOT NULL AND d.arrival_secs IS NOT NULL "
    "AND o.pickup_type IS NOT 1 AND d.drop_off_type IS NOT 1"
)

# The headsign shown at a stop: stop_times.stop_headsign "overrides the
# default trips.trip_headsign when the headsign changes between stops".
_HEADSIGN_SQL = "COALESCE(st.stop_headsign, t.headsign)"

_REQUIRED_FILES = frozenset({"routes.txt", "trips.txt", "stop_times.txt"})

# stops.txt is "Conditionally Required: Optional if demand-responsive zones
# are defined in locations.geojson. Required otherwise."
_ZONES_FILE = "locations.geojson"

# A stop_times row naming one of these is a GTFS-Flex call: a zone or a
# group of stops (stop_id is then "Forbidden"), or an on-demand window at a
# stop (arrival and departure times are then "Forbidden"). Such a call is a
# span of on-demand availability, not a timed stop of a fixed run, and is
# stored in flex_stop_times.
_FLEX_PLACE_COLUMNS = ("location_id", "location_group_id")
_FLEX_COLUMNS = (
    *_FLEX_PLACE_COLUMNS,
    "start_pickup_drop_off_window",
    "end_pickup_drop_off_window",
)


def _required_files(names: set[str]) -> frozenset[str]:
    """Return the files a zip of ``names`` must hold: stops.txt unless zoned."""
    return _REQUIRED_FILES if _ZONES_FILE in names else _REQUIRED_FILES | {"stops.txt"}


_WEEKDAY_COLUMNS = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)


class DamagedIndexError(FeedParseError):
    """A damaged index: its file, or a value stored in it, as a read finds it.

    A :class:`FeedParseError` to callers. Told apart only where a cached
    index is opened (see ``TransitFeedHandle._open_cached``), so damage in
    what an open reads rebuilds the entry rather than failing the open.
    """


class _RefusedError(ValueError):
    """A cell or row the library refused, in the library's own words."""


def _coordinate(value: str, field: str, limit: int) -> float | None:
    """Parse a stop_lat/stop_lon cell: None when blank.

    Anything else that is not a finite ASCII decimal within ``[-limit,
    limit]`` (90 for a latitude, 180 for a longitude: WGS84 has no other)
    raises ValueError, the build's FeedParseError, as an unreadable cell
    always has: a spelling float() alone would accept is no more a
    coordinate than ``abc``, nor is latitude 200 a place. The range is
    the value as written, not its double: ``90.000000000000001`` is past
    the pole, though its double is 90.0 (see :func:`._numbers.past_limit`).
    """
    if not _trim(value):
        return None
    parsed = ascii_number(value)  # trimmed (see _trim): no Unicode strip
    if parsed is None:
        raise _RefusedError(f"{field} is not a finite decimal number: {value!r}")
    if past_limit(parsed, limit, lambda: exact_number(value)):
        raise _RefusedError(f"{field} is outside -{limit} to {limit}: {value!r}")
    return parsed


def _ascii_digits(value: str) -> bool:
    """Report whether a cell component is ASCII digits and nothing else.

    ``int()`` also accepts any unicode decimal ("\u0660\u0668"), a sign prefix
    ("+8") and PEP 515 underscore grouping ("1_0"), each of which turns a
    corrupt GTFS cell into a plausible-looking number instead of a
    detected problem. Every GTFS numeric field is spelled in ASCII digits.
    """
    return bool(value) and value.isascii() and value.isdigit()


# SQLite's INTEGER is a signed 64-bit value, so a Python int above this
# raises OverflowError at INSERT -- thousands of rows away from the cell that
# caused it, and outside every parse guard. Python ints are unbounded, so the
# ceiling has to be stated here rather than discovered at the storage layer.
_SQLITE_INT_MAX = 2**63 - 1


def _ascii_int(value: str) -> int | None:
    """Convert an ASCII-digit cell to a STORABLE int, or None if it is not one.

    Folds the predicate, the conversion and the range check together
    because an all-ASCII-digit cell can still fail to become a usable
    number three different ways: it is not digits, CPython caps
    int-string conversion at 4300 digits, or the value exceeds what
    SQLite can store. All three are the same "not a usable number"
    answer; every caller then decides whether that answer raises or
    degrades.
    """
    if not _ascii_digits(value):
        return None
    try:
        parsed = int(value)
    except ValueError:
        return None
    return None if parsed > _SQLITE_INT_MAX else parsed


def _strict_int(value: str, field: str) -> int:
    """Parse a STRUCTURAL integer cell: anything unparseable raises.

    The counterpart to ``_lenient_int`` for the columns the index
    navigates by -- stop_sequence orders the stop calls realtime delay
    propagation walks positionally, headway_secs sets how many
    repetitions of a template trip exist, exception_type decides whether
    a service day is added or removed. Same ASCII-digit rule as
    ``parse_gtfs_time``, and the same reasoning: a corrupt structural
    value that silently parses is worse than a failed build.
    """
    if (parsed := _ascii_int(_trim(value))) is None:
        raise FeedParseError(f"Invalid GTFS {field}: {value!r}")
    return parsed


_GTFS_TIME_COMPONENTS = 3


def parse_gtfs_time(value: str) -> int | None:
    """Parse an ``HH:MM:SS`` GTFS time (hours may exceed 23) to seconds.

    STRUCTURAL field: a blank cell means "no time here" (None), but
    anything else unparseable raises ``FeedParseError`` rather than
    degrading -- a wrong departure time is worse than a failed build.

    Accepted: exactly three colon-separated ASCII-digit components, any
    zero-padding or none ("8:0:0"), hours past 23 (service days run past
    midnight), minutes and seconds in [0, 60), and whitespace around the
    whole cell (real exporters emit it). Everything else -- unicode
    digits, sign prefixes, underscore grouping, fractional seconds, wrong
    arity, intra-component whitespace -- is rejected.

    Hours are bounded only by what the resulting seconds can be stored
    as: the components are storable individually long before their sum
    is, so an 18-digit hour converts and then overflows at INSERT. The
    total is checked here instead.
    """
    value = _trim(value)
    if not value:
        return None
    parts = value.split(":")
    if len(parts) != _GTFS_TIME_COMPONENTS:
        raise FeedParseError(f"Invalid GTFS time: {value!r}")
    components: list[int] = []
    for part in parts:
        if (parsed := _ascii_int(part)) is None:
            raise FeedParseError(f"Invalid GTFS time: {value!r}")
        components.append(parsed)
    hours, minutes, seconds = components
    if (
        minutes >= _SECONDS_OR_MINUTES_PER_UNIT
        or seconds >= _SECONDS_OR_MINUTES_PER_UNIT
    ):
        raise FeedParseError(f"Invalid GTFS time: {value!r}")
    total = hours * 3600 + minutes * 60 + seconds
    if total > _SQLITE_INT_MAX:
        raise FeedParseError(f"GTFS time out of storable range: {value!r}")
    return total


def _lenient_int(value: str | None) -> int | None:
    """Parse a DESCRIPTIVE integer column leniently: blank/garbage -> None.

    Descriptive metadata (wheelchair flags, pickup types, direction ids)
    must never fail a build the way structural fields (stop_sequence,
    times) do -- a producer's typo in an accessibility column should not
    take the whole schedule down. In-range values are stored as-is, even
    outside the closed vocabulary; the model boundary maps those to None.

    Same ASCII-digit rule as ``parse_gtfs_time`` and ``_lenient_date``
    (every column read through here is a GTFS non-negative integer, so a
    sign prefix is garbage too), but lenient in KIND: garbage yields None
    instead of raising. Whitespace around the cell is tolerated.
    """
    if value is None:
        return None
    return _ascii_int(_trim(value))


_GTFS_DATE_LENGTH = 8  # YYYYMMDD


def _lenient_date(value: str | None) -> date | None:
    """Parse a DESCRIPTIVE ``YYYYMMDD`` date cell leniently: garbage -> None.

    Same contract as ``_lenient_int``: absent, blank, wrong-length,
    non-digit, or calendar-invalid (month 13, day 32) cells become None
    rather than failing the build. ASCII digits only, like every other
    scalar helper here.
    """
    if value is None:
        return None
    value = _trim(value)
    if len(value) != _GTFS_DATE_LENGTH or not _ascii_digits(value):
        return None
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:8]))
    except ValueError:
        return None


def _gtfs_date(day: date) -> str:
    """Format a date as GTFS ``YYYYMMDD``, the year always four digits.

    Never ``strftime("%Y")``: the C library decides its width, and glibc
    writes year 1 as ``1`` (macOS as ``0001``), so stored and looked-up
    dates would disagree on one platform only.
    """
    return f"{day.year:04d}{day.month:02d}{day.day:02d}"


def _canonical_date(value: str | None) -> str | None:
    """Store a service date as canonical ``YYYYMMDD`` text, or None.

    Service activity compares these cells as text, and the scan ceiling
    takes their maximum; both must read the same dates. Canonicalizing at
    load time makes that true: a cell :func:`_lenient_date` rejects (wrong
    length, dashes, month 13) is stored NULL and is never active, instead
    of comparing by accident of its characters.
    """
    parsed = _lenient_date(value)
    return _gtfs_date(parsed) if parsed is not None else None


def _enum_or_none[IntEnumT: IntEnum](
    enum_cls: type[IntEnumT], value: int | None
) -> IntEnumT | None:
    """Model-boundary enum conversion: out-of-vocabulary ints become None."""
    if value is None:
        return None
    try:
        return enum_cls(value)
    except ValueError:
        return None


def _stored_timepoint(value: str | None) -> int | None:
    """Resolve stop_times.timepoint at load time: GTFS's default is EXACT.

    An absent column or blank value means the scheduled times ARE exact
    (stored 1); ``0``/``1`` are stored as-is; anything else (garbage text,
    out-of-vocabulary ints) stores NULL, surfacing as None at the model
    boundary. Resolved here rather than at query time because a NULL in
    the column must mean "unknown", not "absent" -- the absent-means-exact
    default would otherwise be indistinguishable from a bad value.
    """
    if value is None or not _trim(value):
        return 1
    parsed = _lenient_int(value)
    return parsed if parsed in (0, 1) else None


def _defaulted_int(value: str | None, default: int) -> int | None:
    """Parse a descriptive integer whose blank value GTFS defines.

    GTFS gives "empty" a meaning for several vocabulary columns --
    ``pickup_type``/``drop_off_type`` "0 or empty" is a regular stop,
    ``location_type`` "0 (or empty)" a stop or platform, the wheelchair and
    bikes columns "0 or empty" no information -- so an absent column or a
    blank cell is ``default``, not unknown. Anything else parses as
    :func:`_lenient_int` does: garbage stays NULL, surfacing as None.
    """
    if value is None or not _trim(value):
        return default
    return _lenient_int(value)


def _defaulted_text(value: str | None, default: str) -> str:
    """Return a text cell, or GTFS's default when omitted or empty (colours)."""
    return value if value is not None and _trim(value) else default


# What a corrupt archive can raise while it, or one of its members, is
# opened: a damaged central directory or local header (BadZipFile; a seek to
# an offset before the file's start, OSError on a file and ValueError in
# memory), a name flagged UTF-8 that is not (UnicodeDecodeError, a
# ValueError), an unsupported zip version, method or flag
# (NotImplementedError), an encrypted entry (RuntimeError), a truncated
# record (EOFError).
_OPEN_ERRORS = (
    zipfile.BadZipFile,
    OSError,
    ValueError,
    NotImplementedError,
    RuntimeError,
    EOFError,
)
# What each compression method raises for bad data as a member is read: a
# failed CRC or truncated stream (BadZipFile, EOFError), deflate's
# zlib.error, bzip2's bare OSError, LZMA's LZMAError, Zstandard's ZstdError
# (zipfile reads method 93 from Python 3.14, when the module is built).
_ZSTD_ERRORS: tuple[type[Exception], ...] = ()
if sys.version_info >= (3, 14):
    try:
        from compression.zstd import ZstdError
    except ImportError:  # built without zstd: zipfile refuses method 93 at open
        pass
    else:
        _ZSTD_ERRORS = (ZstdError,)
_DECOMPRESS_ERRORS: tuple[type[Exception], ...] = (
    zipfile.BadZipFile,
    EOFError,
    zlib.error,
    OSError,
    lzma.LZMAError,
    *_ZSTD_ERRORS,
)
# ... and everything a member's bytes can raise while read and parsed: those,
# bad bytes (not UTF-8), a field past csv's size limit, a row shorter than
# the header (see _FullRowReader), a missing column the loaders index.
_READ_ERRORS: tuple[type[Exception], ...] = (
    *_DECOMPRESS_ERRORS,
    ValueError,
    KeyError,
    AttributeError,
    TypeError,
    csv.Error,
)


class _TrimmedCells:
    """A csv reader whose every cell, the header's too, is read trimmed.

    GTFS: "Extra spaces between fields or field names should be removed.
    Many parsers consider the spaces to be part of the value, which may
    cause errors." Spaces around a cell are not part of its value, nor of
    a field name: `` stop_id`` names the stop_id column, and a cell of
    spaces is an empty one (as MobilityData's validator reads them, see
    :func:`_trim`: every character at or below U+0020, no other Unicode
    whitespace). One rule for every file and every cell, so no loader
    trims, or forgets to, on its own. Whitespace inside a value is the
    value's.
    """

    def __init__(self, reader: Iterator[list[str]], line_num: Callable[[], int]):
        self._reader = reader
        self._line_num = line_num

    def __next__(self) -> list[str]:
        return [_trim(cell) for cell in next(self._reader)]

    @property
    def line_num(self) -> int:
        """The source line reached, as csv's own reader counts it."""
        return self._line_num()


class _DuplicatedColumnsRow(dict[str, str]):
    """A row of a file whose header names some columns more than once.

    Which cell is such a column's? csv keeps the last; MobilityData's
    validator calls the header an error (duplicated_column). Reading one
    of them -- any column the library reads -- is refused, naming it; the
    duplicates of a column the library never reads are never noticed.
    """

    def __init__(self, row: dict[str, str], duplicated: frozenset[str]) -> None:
        super().__init__(row)
        self._duplicated = duplicated

    def _refuse(self, column: str) -> None:
        if column in self._duplicated:
            raise _RefusedError(f"the header names {column!r} more than once")

    def __getitem__(self, column: str) -> str:
        self._refuse(column)
        return super().__getitem__(column)

    def get(self, column: str, default: Any = None) -> Any:
        self._refuse(column)
        return super().get(column, default)


class _FullRowReader(csv.DictReader[str]):
    """A DictReader that refuses a row whose cells don't fit the header.

    Its cells and field names are read trimmed (see :class:`_TrimmedCells`);
    a column the header names more than once can't be read (see
    :class:`_DuplicatedColumnsRow`).
    RFC 4180 has each record carry the header's field count (maintainer's
    choices, in every file):

    - a short row is malformed, rather than read with its missing trailing
      cells blank. DictReader fills them with ``restval`` (None), which a
      field the row does carry never is;
    - a long row is malformed when a cell past the header holds anything:
      that cell has no column, and an unquoted comma inside a value is what
      usually puts it there, moving every later cell one column right.
      Extra cells that are all blank (``a,b,c,,``) are harmless and dropped.
    """

    def __init__(self, f: Iterable[str]) -> None:
        super().__init__(f)
        raw = self.reader
        self.reader = _TrimmedCells(raw, lambda: raw.line_num)  # type: ignore[assignment]
        self._duplicated: frozenset[str] | None = None

    def __next__(self) -> dict[str, str]:
        row = super().__next__()
        if None in row.values():
            raise _RefusedError(
                f"line {self.line_num} has fewer fields than the header"
            )
        # DictReader keeps a long row's extra cells as a list under restkey.
        extras: list[str] = row.pop(self.restkey, [])  # type: ignore[assignment]
        if any(extras):
            raise _RefusedError(f"line {self.line_num} has more fields than the header")
        if self._duplicated is None:
            counts = Counter(self.fieldnames or ())
            self._duplicated = frozenset(
                name for name, count in counts.items() if count > 1
            )
        return _DuplicatedColumnsRow(row, self._duplicated) if self._duplicated else row


def _reason(err: BaseException) -> str:
    """Why a file is malformed: the library's own text, else the error's type.

    (A cell the dataset published may be quoted there.) Another library's
    text (zipfile, csv, codecs, json) isn't passed on, nor
    the error itself (raised outside the except): its text and attributes
    carry the file's bytes, and messages are the library's alone.
    """
    return str(err) if isinstance(err, _RefusedError) else type(err).__name__


def _read_csv[T](
    archive: zipfile.ZipFile,
    filename: str,
    read: Callable[[IO[bytes], csv.DictReader[str]], T],
) -> T:
    """Read one dataset file as CSV through ``read``.

    Anything wrong with the file, or refused while reading it, is
    FeedParseError. Converted here, in a plain function after the
    ``except`` block ends -- not in a context manager's exit, where the
    error being handled would become the new one's ``__context__``, and
    contextlib's frame, kept on the traceback, would still hold it as a
    local (a codec error carries the file's bytes).

    The text is read with ``newline=""``, as the csv module requires: line
    endings reach csv untranslated, so a quoted field keeps a CR or CRLF it
    holds (RFC 4180) instead of reading back as LF.
    """
    fp = _open_member(archive, filename)
    with fp:
        try:
            text = io.TextIOWrapper(fp, encoding="utf-8-sig", newline="")
            return read(fp, _FullRowReader(text))
        except _READ_ERRORS as err:
            reason = _reason(err)
    raise FeedParseError(f"Malformed {filename}: {reason}")


def _open_zip(zip_path: Path) -> zipfile.ZipFile:
    """Open the dataset; one that isn't a readable zip is FeedParseError."""
    try:
        return zipfile.ZipFile(zip_path)
    except _OPEN_ERRORS as err:
        reason = _reason(err)
    raise FeedParseError(f"Unreadable GTFS zip: {reason}")  # outside: see _reason


def _open_member(archive: zipfile.ZipFile, filename: str) -> IO[bytes]:
    """Open one dataset file; one that can't be opened is FeedParseError."""
    try:
        return archive.open(filename)
    except _OPEN_ERRORS as err:
        reason = _reason(err)
    raise FeedParseError(f"Unreadable {filename}: {reason}")


def _json_member(archive: zipfile.ZipFile, filename: str) -> object:
    """Parse one dataset file as JSON; anything wrong with it is FeedParseError.

    Through the shared strict decoder (:func:`.._json.loads`: strict UTF-8,
    unique names, no ``NaN``), keeping a string with a lone surrogate for the
    Feature it sits in to be judged (skipped, or the name None) rather than
    the whole file. Every number is a coordinate and parses as a float --
    ``int`` refuses a digit string past CPython's length limit, which
    would fail the whole file over one Feature's value (it is out of
    range, and the Feature is skipped) -- except one whose double lands
    exactly on a WGS84 limit, kept as the exact Decimal it spells: its
    range is the value as written (see :func:`._numbers.past_limit`). RecursionError
    too: json raises it for arrays nested deeper than the interpreter's
    stack, which a hostile file can do in a few kilobytes.
    """
    fp = _open_member(archive, filename)
    with fp:
        try:
            return json_loads(
                fp.read(),
                parse_int=_json_number,
                parse_float=_json_number,
                lone_surrogates=True,
            )
        except _READ_ERRORS as err:
            reason = _reason(err)
    raise FeedParseError(f"Malformed {filename}: {reason}")


def _json_number(text: str) -> float | Decimal:
    """One JSON number token: its double, or its exact value on a limit."""
    double = float(text)
    if abs(double) not in _LIMITS:
        return double
    number = exact_number(text)
    assert number is not None  # JSON's number grammar is a subset of ours
    return number


# A GeoJSON linear ring "is a closed LineString with four or more positions".
_RING_MIN_POSITIONS = 4
_MAX_LATITUDE = 90
_MAX_LONGITUDE = 180
# The doubles a coordinate can round onto a limit at (see _numbers.past_limit).
_LIMITS = frozenset({float(_MAX_LATITUDE), float(_MAX_LONGITUDE)})

type _Ring = list[list[float]]


def _ring(value: object) -> _Ring | None:
    """One GeoJSON linear ring as ``[latitude, longitude]`` pairs, or None.

    Each position is an array of numbers, ``[longitude, latitude]`` in
    range -- as written, before it becomes a double, as for stops.txt --
    with an optional altitude after (ignored); the ring has four or more
    positions and is closed -- its first and last positions "MUST contain
    identical values" -- as RFC 7946 requires. Winding order is not
    checked: "parsers SHOULD NOT reject Polygons that do not follow the
    right-hand rule".
    """
    if (
        not isinstance(value, list)
        or len(value) < _RING_MIN_POSITIONS
        or value[0] != value[-1]
    ):
        return None
    ring: _Ring = []
    for position in value:
        if (
            not isinstance(position, list)
            or len(position) < 2  # noqa: PLR2004
            or not all(type(number) in (float, Decimal) for number in position)
        ):
            return None  # see _json_member: every JSON number is one of these
        lon, lat = position[0], position[1]
        # A Decimal only on a limit (see _json_number): exact either way.
        if not (-_MAX_LONGITUDE <= lon <= _MAX_LONGITUDE) or not (
            -_MAX_LATITUDE <= lat <= _MAX_LATITUDE
        ):
            return None
        ring.append([float(lat), float(lon)])
    return ring


def _polygons(geometry: object) -> list[list[_Ring]] | None:
    """Return a Polygon's or MultiPolygon's rings, or None if any is malformed.

    Malformed: a ring that is not a GeoJSON linear ring, or a polygon that
    is not valid as GTFS-Flex requires (see :func:`.geo.polygon_is_valid`;
    a MultiPolygon's parts are each checked, not against one another). One
    bad ring or part discards the whole geometry: keeping the rest would
    offer a zone smaller (or, losing a hole, larger) than the producer's.
    """
    if not isinstance(geometry, dict):
        return None
    coordinates = geometry.get("coordinates")
    if geometry.get("type") == "Polygon":
        parts: object = [coordinates]
    elif geometry.get("type") == "MultiPolygon":
        parts = coordinates
    else:
        return None
    if not isinstance(parts, list) or not parts:
        return None
    polygons: list[list[_Ring]] = []
    for part in parts:
        if not isinstance(part, list) or not part:
            return None
        rings = [_ring(ring) for ring in part]
        valid = [ring for ring in rings if ring is not None]
        if len(valid) < len(rings) or not polygon_is_valid(
            [[(lat, lon) for lat, lon in ring] for ring in valid]
        ):
            return None
        polygons.append(valid)
    return polygons


def _geojson_text(value: object) -> str | None:
    """Read a GeoJSON id or property as text, as a CSV cell is read: else None.

    A string trimmed (see :func:`_trim`), so a padded zone id is the one a
    ``stop_times.location_id`` cell names; one blank once trimmed is
    absent. A JSON string may escape a lone surrogate (U+D800 with no
    pair), which is no character and cannot be stored: that is not text
    either.
    """
    if not isinstance(value, str) or not (value := _trim(value)):
        return None
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return value


def _location_row(feature: object) -> tuple[str, str | None, str | None, str] | None:
    """One locations.geojson Feature as a ``locations`` row, or None to skip it.

    A Feature's ``type`` is ``"Feature"``; "every GeoJSON Feature must have
    an id", a String; its geometry "must be of type" Polygon or
    MultiPolygon. A Feature breaking any of these names no zone a stop_time
    can use, so it is skipped rather than failing the whole dataset.
    ``properties`` hold only descriptive text.
    """
    if not isinstance(feature, dict) or feature.get("type") != "Feature":
        return None
    location_id = _geojson_text(feature.get("id"))
    if location_id is None:
        return None
    polygons = _polygons(feature.get("geometry"))
    if polygons is None:
        return None
    properties = feature.get("properties")
    if not isinstance(properties, dict):
        properties = {}
    return (
        location_id,
        _geojson_text(properties.get("stop_name")),
        _geojson_text(properties.get("stop_desc")),
        json.dumps(polygons),
    )


def _lenient_time(value: str | None) -> int | None:
    """Parse a DESCRIPTIVE GTFS time leniently: blank/garbage -> None."""
    if value is None:
        return None
    try:
        return parse_gtfs_time(value)
    except FeedParseError:
        return None


# booking_rules.txt's prior-notice cells, in table order, and their parsers.
_NOTICE_FIELDS: tuple[tuple[str, Callable[[str | None], int | None]], ...] = (
    ("prior_notice_duration_min", _lenient_int),
    ("prior_notice_duration_max", _lenient_int),
    ("prior_notice_last_day", _lenient_int),
    ("prior_notice_last_time", _lenient_time),
    ("prior_notice_start_day", _lenient_int),
    ("prior_notice_start_time", _lenient_time),
)


def gtfs_time_offset(secs: int | None) -> timedelta | None:
    """Return a stored GTFS time (seconds into its day) as a timedelta.

    None for none, and for a time past ``timedelta``'s range (garbage like
    99999999999:00:00, which still fits the column): unknown, never a
    crash for every query on the feed.
    """
    if secs is None:
        return None
    try:
        return timedelta(seconds=secs)
    except OverflowError:
        return None


def _flex_ring(ring: list[list[float]]) -> tuple[tuple[float, float], ...]:
    return tuple((lat, lon) for lat, lon in ring)


# Decoders of what the index stored, for StaticIndex._decoded: each refuses
# (ValueError or TypeError) a value the build could not have written.


def _stored_date(value: object) -> date | None:
    """Decode a calendar date as stored: canonical ``YYYYMMDD`` text, or NULL."""
    if value is None:
        return None
    if not isinstance(value, str) or _canonical_date(value) != value:
        raise ValueError("not a stored date")
    parsed = _lenient_date(value)
    assert parsed is not None  # canonical text always parses
    return parsed


def _stored_cell_date(value: object) -> date | None:
    """Decode a feed_info date: the raw cell, parsed leniently, or NULL."""
    if value is not None and not isinstance(value, str):
        raise TypeError("not a stored cell")
    return _lenient_date(value)


def _stored_words(value: object) -> tuple[str, ...]:
    """Decode space-separated names (booking_rules.unreadable); NULL is none."""
    if value is None:
        return ()
    if not isinstance(value, str):
        raise TypeError("not stored text")
    return tuple(value.split())


def _stored_offset(value: object) -> timedelta | None:
    """Decode seconds since the service day's start, or NULL."""
    if value is not None and type(value) is not int:
        raise TypeError("not stored seconds")
    return gtfs_time_offset(value)


def _stored_polygons(value: object) -> tuple[FlexPolygon, ...]:
    """Decode a zone's polygons as stored: JSON lists of rings of [lat, lon]."""
    if not isinstance(value, str):
        raise TypeError("not stored JSON")
    polygons = json.loads(value)
    if not isinstance(polygons, list) or not polygons:
        raise ValueError("no polygons")
    found: list[FlexPolygon] = []
    for rings in polygons:
        if not isinstance(rings, list) or not rings:
            raise ValueError("no rings")
        for ring in rings:
            if (
                not isinstance(ring, list)
                or len(ring) < _RING_MIN_POSITIONS
                or not all(
                    isinstance(position, list)
                    and len(position) == 2  # noqa: PLR2004
                    and all(type(number) is float for number in position)
                    for position in ring
                )
            ):
                raise ValueError("not a ring")
        found.append(
            FlexPolygon(
                exterior=_flex_ring(rings[0]),
                holes=tuple(_flex_ring(ring) for ring in rings[1:]),
            )
        )
    return tuple(found)


type _StopRow = tuple[Any, ...]


def _chain_tops(by_id: Mapping[str, _StopRow]) -> dict[str, str]:
    """Map each stop to the top of its ``parent_station`` chain.

    The stop a walk up from it ends at: the first with no (known) parent,
    or -- the walk stopping before it revisits a stop -- on a cycle, the
    cycle member just before where the walk entered it. Each chain is
    followed once, iteratively, and its answer kept for every stop on it,
    so the work is linear in the stops however long their chains (a walk
    per stop was quadratic).
    """
    tops: dict[str, str] = {}
    for first in by_id:
        path: list[str] = []
        on_path: dict[str, int] = {}
        stop_id = first
        while stop_id not in tops:
            on_path[stop_id] = len(path)
            path.append(stop_id)
            parent = by_id[stop_id][4]
            if parent not in by_id:
                top = stop_id  # no (known) parent: the chain's top
                break
            if parent in on_path:
                # A cycle path[entry:]: a walk from any member goes round
                # and stops at the member before it; one from below stops
                # at the member before the entry, the cycle's last.
                entry = on_path[parent]
                cycle = path[entry:]
                for index, member in enumerate(cycle):
                    tops[member] = cycle[index - 1]
                top = cycle[-1]
                path = path[:entry]
                break
            stop_id = parent
        else:
            top = tops[stop_id]
        for stop_id in path:
            tops[stop_id] = top
    return tops


def _resolved_boardings(by_id: Mapping[str, _StopRow]) -> dict[str, int | None]:
    """Resolve each stop's wheelchair_boarding through GTFS's parent inheritance.

    0 or empty (stored 0) "will inherit ... from the parent station, if
    specified in the parent": the nearest ancestor saying 1 or 2 decides;
    none doing so (a 0, an unusable cell, a cycle) leaves 0. Another value
    is the stop's own. Each chain is followed once, as in
    :func:`_chain_tops`: a cycle reached through 0s alone is all 0s, so it
    resolves to 0.
    """
    resolved: dict[str, int | None] = {}
    for first, row in by_id.items():
        if row[8] != 0:
            resolved[first] = row[8]
            continue
        path: list[str] = []
        on_path: set[str] = set()
        stop_id = first
        while True:
            path.append(stop_id)
            on_path.add(stop_id)
            parent = by_id.get(by_id[stop_id][4])
            if parent is None or parent[0] in on_path:
                value: int | None = 0  # no parent, or a cycle of 0s
                break
            if parent[8] != 0:
                value = parent[8] if parent[8] in (1, 2) else 0
                break
            if parent[0] in resolved:
                value = resolved[parent[0]]
                break
            stop_id = parent[0]
        for stop_id in path:
            resolved[stop_id] = value
    return resolved


def _valid_zone(name: str) -> bool:
    """Whether ``name`` is an IANA zone this system can load."""
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, TypeError, ValueError, OSError):
        # OSError: with the tzdata package, a directory name ("America")
        # or an over-long one fails as a file error, not as not-found.
        return False
    return True


def repetition_trip_id(trip_id: str, start_secs: int) -> str:
    """Return the synthetic trip id of one run of a frequency trip.

    A frequencies.txt repetition is ``{trip_id}#{start_secs}`` (e.g.
    ``CITY1#21600``), as is a realtime run of an exact_times=0 trip at its
    own start.
    """
    return f"{trip_id}#{start_secs}"


def _later(when: datetime | None, shift: timedelta) -> datetime | None:
    """Return ``when`` moved by ``shift``; None without it, or past datetime."""
    if when is None:
        return None
    try:
        return when + shift
    except OverflowError:
        return None


def _cell(row: dict[str, str], column: str) -> str | None:
    """Return a row's cell, or None when absent or blank."""
    value = row.get(column) or ""
    return value if _trim(value) else None


_FLEX_INSERT_SQL = "INSERT INTO flex_stop_times VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"


def _flex_stop_time(row: dict[str, str], stop_id: str | None) -> tuple[object, ...]:
    """Return a GTFS-Flex stop_times row as a flex_stop_times record."""
    return (
        row["trip_id"],
        _strict_int(row["stop_sequence"], "stop_sequence"),
        stop_id,
        _cell(row, "location_id"),
        _cell(row, "location_group_id"),
        parse_gtfs_time(row.get("start_pickup_drop_off_window", "")),
        parse_gtfs_time(row.get("end_pickup_drop_off_window", "")),
        _defaulted_int(row.get("pickup_type"), 0),
        _defaulted_int(row.get("drop_off_type"), 0),
        _cell(row, "pickup_booking_rule_id"),
        _cell(row, "drop_off_booking_rule_id"),
        row.get("stop_headsign") or None,
    )


def _require_storable_repetitions(
    trip_id: str,
    template: Sequence[Sequence[Any]],
    flex_template: Sequence[Sequence[Any]],
    last_start: int | None,
    anchor: int,
) -> None:
    """Refuse a frequency trip whose repetitions shift a time past storage.

    Every time was storable as read, but a repetition, made at query time,
    adds its shift: one whose times would pass what a stored time can be
    (an SQLite INTEGER) fails the build here, in words, as an unstorable
    cell does -- so every time a query reads or makes keeps that bound.
    Checked against the last repetition's start (see
    :meth:`_Repetitions.latest_by`).
    """
    times = [
        *(secs for row in template for secs in row[1:3]),
        *(secs for flex in flex_template for secs in flex[5:7]),
    ]
    latest = max((secs for secs in times if secs is not None), default=None)
    if latest is None or last_start is None:
        return
    if latest + last_start - anchor > _SQLITE_INT_MAX:
        raise _RefusedError(
            f"frequency trip {trip_id!r}'s repetition starting at "
            f"{last_start}s has times past what can be stored"
        )


class _FrequencyRow(NamedTuple):
    """One frequencies.txt row: repetitions ``start + n * headway`` < ``end``.

    ``exact_times`` is 0 for an absent or blank cell ("0 or empty"), 0/1
    as written, and None when unparseable or outside that vocabulary.
    """

    start: int
    end: int
    headway: int
    exact_times: int | None

    def holds(self, secs: int) -> bool:
        """Whether the row repeats its trip at ``secs``."""
        return self.start <= secs < self.end and (secs - self.start) % self.headway == 0

    def latest_by(self, secs: int | None) -> int | None:
        """Return the row's last start at or before ``secs`` (None: any)."""
        last = self.end - 1 if secs is None else min(secs, self.end - 1)
        if last < self.start:
            return None
        return self.start + (last - self.start) // self.headway * self.headway

    def earliest_from(self, secs: int) -> int | None:
        """Return the row's first start at or after ``secs``."""
        steps = max(0, -((self.start - secs) // self.headway))
        first = self.start + steps * self.headway
        return first if first < self.end else None


class _RowIndex:
    """A trip's frequencies.txt rows, indexed by the spans they cover.

    Each question finds the rows it needs by bisection and a tree of the
    latest end among rows sorted by start, never by reading every row: its
    work grows with the rows whose spans reach the instant or range asked
    about (one, when the rows overlap nowhere, as GTFS asks), plus their
    log.
    """

    def __init__(self, rows: Sequence[_FrequencyRow]) -> None:
        self._rows = rows
        self._by_start = sorted(range(len(rows)), key=lambda n: rows[n].start)
        self._starts = [rows[n].start for n in self._by_start]
        size = 1
        while size < len(rows):
            size *= 2
        self._size = size
        # A max tree over the rows by start: node k holds the latest end
        # of its leaves, so a walk skips every subtree ending too soon.
        self._tree = [-1] * (2 * size)
        for leaf, n in enumerate(self._by_start):
            self._tree[size + leaf] = rows[n].end
        for node in range(size - 1, 0, -1):
            self._tree[node] = max(self._tree[2 * node], self._tree[2 * node + 1])
        # Each row's last start, by end: the latest start of the rows over
        # by an instant is a prefix's maximum.
        lasts = sorted(
            (row.end, last) for row in rows if (last := row.latest_by(None)) is not None
        )
        self._ends = [end for end, _ in lasts]
        self._last_by_end = list(itertools.accumulate((last for _, last in lasts), max))

    def reaching(self, lo: int, hi: int | None) -> list[int]:
        """Return the rows whose span reaches ``[lo, hi]``, in file order.

        Those starting at or before ``hi`` (None: any) and ending after
        ``lo``.
        """
        count = (
            len(self._starts) if hi is None else bisect.bisect_right(self._starts, hi)
        )
        found: list[int] = []
        stack = [(1, 0, self._size)]
        while stack:
            node, first, past = stack.pop()
            if first >= count or self._tree[node] <= lo:
                continue
            if node >= self._size:
                found.append(self._by_start[node - self._size])
                continue
            middle = (first + past) // 2
            stack.append((2 * node, first, middle))
            stack.append((2 * node + 1, middle, past))
        found.sort()
        return found

    def first_after(self, secs: int) -> int | None:
        """Return the least row start after ``secs``."""
        at = bisect.bisect_right(self._starts, secs)
        return self._starts[at] if at < len(self._starts) else None

    def last_over_by(self, secs: int | None) -> int | None:
        """Return the latest last start of rows ending by ``secs``.

        The rows ending at or before ``secs``; None: every row.
        """
        count = (
            len(self._ends) if secs is None else bisect.bisect_right(self._ends, secs)
        )
        return self._last_by_end[count - 1] if count else None


@dataclass(frozen=True)
class _Repetitions:
    """A frequency trip: its calls repeat at each start its rows hold.

    The rows' starts together, in ascending order, a start two rows share
    made once, by the row listed first: that row's ``exact_times`` and
    headway are the repetition's. ``anchor`` is the template time a start
    stands for: each repetition is the template's calls moved by ``start
    - anchor``. Nothing is ever listed whole unless asked for: each
    question is arithmetic on the rows reaching it (see :class:`_RowIndex`),
    or a walk over the starts in the range asked about.

    ``exact_times`` is the one every row states, None when they differ:
    the call's own exactness (see :meth:`StaticIndex.on_demand_rows`).
    Both it and the index are made once, with the trip's cached rows (see
    :meth:`StaticIndex._frequency_trips_of`), and every query reuses them.
    """

    trip_id: str
    anchor: int
    rows: tuple[_FrequencyRow, ...]
    _index: _RowIndex = dataclass_field(init=False, repr=False, compare=False)
    exact_times: int | None = dataclass_field(init=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_index", _RowIndex(self.rows))
        exact = {row.exact_times for row in self.rows}
        object.__setattr__(
            self, "exact_times", exact.pop() if len(exact) == 1 else None
        )

    def row_of(self, secs: int) -> _FrequencyRow | None:
        """Return the row making the repetition at ``secs``; None if none."""
        return next(
            (
                row
                for n in self._index.reaching(secs, secs)
                if (row := self.rows[n]).holds(secs)
            ),
            None,
        )

    def starts(
        self, lo: int | None = None, hi: int | None = None
    ) -> list[tuple[int, _FrequencyRow]]:
        """Return each start in ``[lo, hi]`` (None: unbounded) with its row.

        Only the rows reaching the range are read, in file order, so a
        start made by an earlier row is already taken when a later one
        makes it again.
        """
        found: dict[int, _FrequencyRow] = {}
        for n in self._index.reaching(-1 if lo is None else lo, hi):
            row = self.rows[n]
            first = row.start if lo is None else row.earliest_from(lo)
            last = row.latest_by(hi)
            if first is None or last is None:
                continue
            for secs in range(first, last + 1, row.headway):
                found.setdefault(secs, row)
        return sorted(found.items(), key=lambda start: start[0])

    def latest_by(self, secs: int | None) -> int | None:
        """Return the last start at or before ``secs`` (None: the last)."""
        over = self._index.last_over_by(secs)
        if secs is None:
            return over
        lasts = [
            last
            for n in self._index.reaching(secs, secs)
            if (last := self.rows[n].latest_by(secs)) is not None
        ]
        if over is not None:
            lasts.append(over)
        return max(lasts, default=None)

    def earliest_from(self, secs: int) -> int | None:
        """Return the first start at or after ``secs``."""
        running = [
            first
            for n in self._index.reaching(secs, secs)
            if (first := self.rows[n].earliest_from(secs)) is not None
        ]
        later = self._index.first_after(secs)
        return min([*running, later] if later is not None else running, default=None)

    def slot_end(self, start: int) -> int:
        """Return where the starts naming the repetition at ``start`` end.

        A realtime start names an exact_times=0 repetition anywhere in its
        headway slot -- from its start for one headway, never past the
        trip's next repetition (see :meth:`StaticIndex.slot_runs`) -- and
        any other repetition only at its own start. Excluded.
        """
        row = self.row_of(start)
        assert row is not None
        if row.exact_times != 0:
            return start + 1
        following = self.earliest_from(start + 1)
        end = start + row.headway
        return end if following is None else min(end, following)

    def slot_of(self, secs: int) -> int | None:
        """Return the repetition a realtime start ``secs`` names, if any.

        The one rule every TripDescriptor's start follows -- a
        TripUpdate's, a detour's start_times, a vehicle's, an alert's:
        an exact_times=0 trip's start "may be arbitrary", and names the
        repetition whose headway slot holds it (:meth:`slot_end`); any
        other repetition is named only by its own start.
        """
        start = self.latest_by(secs)
        return None if start is None or secs >= self.slot_end(start) else start

    def named_by(
        self, starts: Sequence[int], lo: int | None = None, hi: int | None = None
    ) -> Iterator[int]:
        """Yield each repetition one of ``starts`` (ascending) names, ascending.

        Only those starting in ``[lo, hi]`` (None: unbounded). Searched,
        never walked: each step finds the next listed start by bisection
        and either names the repetition whose slot holds it
        (:meth:`slot_end`) or moves on to the next repetition, so the work
        is O(log S) per repetition visited, however many starts lie
        between. A repetition from ``lo`` on is named only by starts from
        ``lo`` on (its slot begins at its start), so the search begins
        there.
        """
        n = 0 if lo is None else bisect.bisect_left(starts, lo)
        while n < len(starts):
            secs = starts[n]
            start = self.slot_of(secs)
            if start is not None:
                if hi is not None and start > hi:
                    return
                if lo is None or start >= lo:
                    yield start
                n = bisect.bisect_left(starts, self.slot_end(start), n)
                continue
            following = self.earliest_from(secs + 1)
            if following is None or (hi is not None and following > hi):
                return
            n = bisect.bisect_left(starts, following, n)


# The day a trip's calls are read on to learn what a detour does to every
# run of it (see StaticIndex.reference_calls): any day far from both ends
# of datetime reads the same offsets -- and a detour moves a time at most
# an int32 of seconds (68 years). A trip whose times reach past 9999-12-31
# from it is read on the earliest day whose start every time zone places,
# the most room any day has: run that far, it can only reach forward.
_REFERENCE_DAY = date(2000, 1, 3)
_EARLIEST_REFERENCE_DAY = date(1, 1, 3)

# The most digits a stored start can have: SQLite's largest integer has 19.
_START_DIGITS = 19


def _repetition_of(trip_id: str) -> tuple[str, int] | None:
    """Split a repetition's id into its trip's and its start; None if none.

    ``{trip_id}#{start_secs}`` (see :func:`repetition_trip_id`): the start
    is the digits after the LAST ``#`` -- a trip id may hold ``#`` itself
    -- written as Python writes an int, so ``F1#060`` names no repetition.
    No start reaches 20 digits: none is past what SQLite stores.
    """
    template, mark, digits = trip_id.rpartition("#")
    if not mark or not _ascii_digits(digits) or len(digits) > _START_DIGITS:
        return None
    if digits != "0" and digits.startswith("0"):
        return None
    return template, int(digits)


type _TimePiece = tuple[int, int | None, int]


def _time_pieces(time_secs: int, other_secs: int, anchor: int) -> list[_TimePiece]:
    """Return where a template time lands on each repetition.

    As ``(lo, hi, offset)`` pieces: on a repetition starting in ``[lo,
    hi]`` (``hi`` None: unbounded) the time is ``start + offset``. A
    repetition moves the time by ``start - anchor``, and one that would
    fall before its day starts is not stored, the call's other time
    standing in for it (see :func:`_repeated_times`) -- so the time is
    ``time_secs`` moved while that is not negative, else ``other_secs``
    moved while that is not, else none. Only a timed call is placed: the
    loader lets a lone arrival or departure stand for both, so a call has
    both times or neither.
    """
    pieces: list[_TimePiece] = [(anchor - time_secs, None, time_secs - anchor)]
    if other_secs > time_secs:
        pieces.append(
            (anchor - other_secs, anchor - time_secs - 1, other_secs - anchor)
        )
    return pieces


def _starts_landing(
    repetitions: _Repetitions,
    pieces: Sequence[_TimePiece],
    lo: float | None = None,
    hi: float | None = None,
    floor: int | None = None,
    *,
    skip: Sequence[tuple[int, int]] = (),
) -> list[tuple[int, _FrequencyRow]]:
    """Return the starts whose repetition puts a time in ``[lo, hi]``.

    ``pieces`` place the time (see :func:`_time_pieces`); ``floor`` is a
    least start; ``skip`` are ranges of starts (inclusive) left out. Each
    piece's range of starts is solved for, less the skipped ranges, so the
    walk covers only the starts whose time lands in the window and that
    are not skipped -- however many the skipped ranges hold.
    """
    found: list[tuple[int, _FrequencyRow]] = []
    for least, most, offset in pieces:
        first, last = least, most
        if floor is not None:
            first = max(first, floor)
        if lo is not None:
            first = max(first, math.ceil(lo) - offset)
        if hi is not None:
            top = math.floor(hi) - offset
            last = top if last is None else min(last, top)
        for part_first, part_last in _less(first, last, skip):
            found.extend(repetitions.starts(part_first, part_last))
    return found


def _less(
    first: int, last: int | None, skip: Sequence[tuple[int, int]]
) -> list[tuple[int, int | None]]:
    """Return ``[first, last]`` (``last`` None: unbounded) less ``skip``.

    The parts left, ascending and apart; ``skip`` holds inclusive ranges,
    in any order, overlapping or not, one whose start is past its end
    holding nothing.
    """
    parts: list[tuple[int, int | None]] = []
    for skip_lo, skip_hi in sorted(part for part in skip if part[0] <= part[1]):
        if last is not None and first > last:
            break
        if skip_hi < first:
            continue
        if last is not None and skip_lo > last:
            break
        if skip_lo > first:
            parts.append((first, skip_lo - 1))
        first = max(first, skip_hi + 1)
    if last is None or first <= last:
        parts.append((first, last))
    return parts


def _skips_by_day(
    skip: Mapping[tuple[str, date], Sequence[tuple[int, int]]] | None,
) -> dict[date, dict[str, Sequence[tuple[int, int]]]]:
    """Return the skipped start ranges by service day, then by trip."""
    days: dict[date, dict[str, Sequence[tuple[int, int]]]] = {}
    for (trip_id, day), ranges in (skip or {}).items():
        days.setdefault(day, {})[trip_id] = ranges
    return days


# A call a scan of a stop's calls passes over in the index (one of a
# service the read doesn't keep) costs about as much as this many index
# seeks: a read scans a stop's calls when they are no more than its seeks
# by service would be over this (see StaticIndex._seeks_by_service). The
# calls it keeps cost the same by either plan.
_SEEKS_PER_CALL = 1

# A service with up to this many calls (on average) at a stop pair's
# origin has its first and last journey there found among all its journeys
# read; one with more, by seeking its first and last in time order (see
# StaticIndex._seek_extremes).
_CALLS_PER_SOUGHT_SERVICE = 2

# A day running up to this many services has each sought for its first
# and last journey at a stop pair, and remembered for the pair; a day
# running more has its first and last read in time order instead, never
# remembered (see StaticIndex._first_and_last_of).
_SERVICES_SOUGHT = 64

# The services an index remembers, over all stop pairs, the first and last
# journey of, or that they have none though calling at both stops (see
# StaticIndex._first_and_last_of): a handle's journey boards, many times
# over. The pair least recently asked about is let go past it.
_PAIR_SERVICES_REMEMBERED = 8192

# A journey candidate in the order first/last are taken by: the origin's
# departure (seconds from the day's start), trip id, origin stop_sequence.
type _PairCandidate = tuple[int, str, int]
# A service's first and last journey of a stop pair (see
# StaticIndex._first_and_last_of).
type _PairExtremes = tuple[_PairCandidate, _PairCandidate]


@dataclass(slots=True)
class _PairJourneys:
    """What an index remembers of one stop pair's journeys, by service.

    ``extremes`` holds each service sought that has a journey at the pair,
    its first and last; ``without`` each one sought that calls at both of
    its stops and has none. A service in neither was never sought, or
    calls at one of the stops at most.
    """

    extremes: dict[str, _PairExtremes] = dataclass_field(default_factory=dict)
    without: set[str] = dataclass_field(default_factory=set)

    def size(self) -> int:
        """Return the services remembered (see _PAIR_SERVICES_REMEMBERED)."""
        return len(self.extremes) + len(self.without)


class _BoardDay(NamedTuple):
    """One service day a board reads (see StaticIndex._service_day_windows).

    ``lo`` and ``hi`` are the board's window in seconds from the day's
    start, both ends inclusive; ``active`` the services running that day.
    """

    service_date: date
    day_start: datetime
    active: set[str]
    lo: float
    hi: float


def _window_runs(days: Sequence[_BoardDay]) -> list[tuple[float, float, list[int]]]:
    """Return the days whose windows meet, together: ``(lo, hi, positions)``.

    A run's window is the union of its days' (each in seconds from its own
    day's start), and the runs' windows are apart, so a stored time falls
    in at most one: a call read once per run is read once. A long window's
    days overlap one another and make one run; a short one's lie apart.
    """
    runs: list[tuple[float, float, list[int]]] = []
    for n in sorted(range(len(days)), key=lambda n: days[n].lo):
        day = days[n]
        if runs and day.lo <= runs[-1][1]:
            lo, hi, members = runs[-1]
            members.append(n)
            runs[-1] = (lo, max(hi, day.hi), members)
        else:
            runs.append((day.lo, day.hi, [n]))
    return runs


def _days_running(days: Sequence[_BoardDay]) -> Callable[[str], list[int]]:
    """Return a map of a service to the positions of the days it runs.

    Each service's found once, when first asked for: so the work grows with
    the services a read returns, not with every service the days run.
    """
    found: dict[str, list[int]] = {}

    def running(service_id: str) -> list[int]:
        positions = found.get(service_id)
        if positions is None:
            positions = found[service_id] = [
                n for n, day in enumerate(days) if service_id in day.active
            ]
        return positions

    return running


def _running_on(days: Sequence[_BoardDay], positions: Sequence[int]) -> set[str]:
    """Return the services running on any of the days at ``positions``."""
    return set().union(*(days[n].active for n in positions))


def _first_and_last(
    extremes: Mapping[str, _PairExtremes], active: set[str]
) -> tuple[tuple[str, int], tuple[str, int]]:
    """Return a day's first and last journey identities (trip, origin sequence).

    The least first and the greatest last of the day's services that have
    a journey (``extremes``: every one there; see
    :meth:`StaticIndex._first_and_last_of`), found from whichever of the
    two is smaller.
    """
    if len(extremes) <= len(active):
        held = [found for service_id, found in extremes.items() if service_id in active]
    else:
        held = [
            found
            for service_id in active
            if (found := extremes.get(service_id)) is not None
        ]
    _secs, first_trip, first_sequence = min(first for first, _ in held)
    _secs, last_trip, last_sequence = max(last for _, last in held)
    return (first_trip, first_sequence), (last_trip, last_sequence)


def _repeated_departure(
    row: Sequence[Any], repetitions: _Repetitions, secs: int, frequency: _FrequencyRow
) -> tuple[Any, ...] | None:
    """Return a template call on the repetition at ``secs``, as a stored row.

    None when the call is untimed on that repetition.
    """
    arrival, departure = _repeated_times(row[6], row[7], secs - repetitions.anchor)
    if departure is None:
        return None
    return (
        repetition_trip_id(row[0], secs),
        *row[1:6],
        arrival,
        departure,
        row[8],
        secs,
        *row[10:15],
        _repeated_timepoint(row[15], frequency.exact_times),
        *row[16:],
    )


def _scheduled_departures(
    day: _BoardDay, rows: Iterable[Sequence[Any]]
) -> list[ScheduledDeparture]:
    """Return board rows on their service day, none past the end of datetime."""
    found: list[ScheduledDeparture] = []
    for (
        trip_id,
        route_id,
        service_id,
        headsign,
        stop_id,
        stop_sequence,
        arr_secs,
        dep_secs,
        source_trip_id,
        start_secs,
        wheelchair,
        bikes,
        direction_id,
        pickup_type,
        drop_off_type,
        timepoint,
        stop_headsign,
        trip_short_name,
        block_id,
    ) in rows:
        try:
            departure = day.day_start + timedelta(seconds=dep_secs)
            arrival = (
                day.day_start + timedelta(seconds=arr_secs)
                if arr_secs is not None
                else None
            )
        except OverflowError:
            continue  # past the end of datetime: no instant to show
        found.append(
            ScheduledDeparture(
                trip_id=trip_id,
                route_id=route_id,
                service_id=service_id,
                headsign=headsign,
                stop_id=stop_id,
                stop_sequence=stop_sequence,
                arrival=arrival,
                departure=departure,
                source_trip_id=source_trip_id,
                start_secs=start_secs,
                service_date=day.service_date,
                wheelchair_accessible=_enum_or_none(WheelchairAccess, wheelchair),
                bikes_allowed=_enum_or_none(BikesAllowed, bikes),
                direction_id=direction_id,
                pickup_type=_enum_or_none(PickupDropOffType, pickup_type),
                drop_off_type=_enum_or_none(PickupDropOffType, drop_off_type),
                timepoint_exact=_timepoint_exact(timepoint),
                stop_headsign=stop_headsign,
                trip_short_name=trip_short_name,
                block_id=block_id,
            )
        )
    return found


def _landing_extremes(
    repetitions: _Repetitions, pieces: Sequence[_TimePiece], floor: int | None
) -> list[tuple[int, int]]:
    """Return each piece's (time, start) at its first and last start.

    A piece's time grows with the start, so its earliest and latest times
    are at its first and last starts at or after ``floor``.
    """
    found: list[tuple[int, int]] = []
    for least, last, offset in pieces:
        first = least if floor is None else max(least, floor)
        earliest = repetitions.earliest_from(first)
        latest = repetitions.latest_by(last)
        if earliest is not None and latest is not None and earliest <= latest:
            found.extend(((earliest + offset, earliest), (latest + offset, latest)))
    return found


def _repeated_times(
    arrival: int | None, departure: int | None, shift: int
) -> tuple[int | None, int | None]:
    """Return a template call's (arrival, departure) on a repetition.

    Each moved by ``shift``; one falling before its day starts is not
    stored, the other standing in for it, as at load.
    """
    arrives = _shifted(arrival, shift)
    departs = _shifted(departure, shift)
    return (
        arrives if arrives is not None else departs,
        departs if departs is not None else arrives,
    )


def _repeated_timepoint(timepoint: int | None, exact_times: int | None) -> int | None:
    """Return a template call's timepoint on a repetition.

    exact_times=0 is service that "does not follow a fixed schedule": its
    times are approximate (0) whatever the template says; an unparseable
    exact_times leaves the call's exactness unknown.
    """
    return timepoint if exact_times == 1 else exact_times


def _shifted(secs: int | None, shift: int) -> int | None:
    """Move a template time onto a repetition; None before its day starts."""
    if secs is None or secs + shift < 0:
        return None
    return secs + shift


def _timepoint_exact(stored: int | None) -> bool | None:
    """Model-boundary read of the load-resolved timepoint column."""
    return None if stored is None else bool(stored)


class BuildCancelledError(Exception):
    """A build stopped because its ``cancelled`` check said so.

    A plain Exception, outside ``_READ_ERRORS``: the CSV readers turn those
    into FeedParseError, and a cancelled build is no parse problem.
    """


def _checkpointed(
    progress: Callable[[int, int | None], None] | None,
    cancelled: Callable[[], bool] | None,
) -> Callable[[int, int | None], None] | None:
    """Return ``progress`` with a cancellation check before each report.

    The loaders report after each file and every ``_BATCH_SIZE`` rows within
    one, so a cancelled build stops within a batch. None when neither is
    given: the loaders then skip reporting entirely.
    """
    if cancelled is None:
        return progress

    def step(done: int, total: int | None) -> None:
        if cancelled():
            raise BuildCancelledError
        if progress is not None:
            progress(done, total)

    return step


def _stop_if_cancelled(cancelled: Callable[[], bool] | None) -> None:
    """Raise :class:`BuildCancelledError` once ``cancelled`` answers True."""
    if cancelled is not None and cancelled():
        raise BuildCancelledError


def _install(
    build_path: str, db_target: str, cancelled: Callable[[], bool] | None
) -> None:
    """Move a finished scratch file over ``db_target``: the last checkpoint.

    A build cancelled at this point, or a rename that fails, removes the
    scratch file and leaves ``db_target`` untouched. Kept out of ``build``
    so its cleanup branches don't push ``build`` past ruff's branch and
    statement limits.
    """
    try:
        _stop_if_cancelled(cancelled)
        Path(build_path).replace(db_target)
    except (BuildCancelledError, OSError):
        Path(build_path).unlink(missing_ok=True)
        raise


def _reporter(
    progress: Callable[[int, int | None], None] | None,
    fp: IO[bytes],
    completed: int,
    total: int | None,
) -> Callable[[], None] | None:
    """Per-file progress closure: completed prior bytes + position in this file."""
    if progress is None:
        return None
    return lambda: progress(completed + fp.tell(), total)


@dataclass(frozen=True)
class TripCall:
    """One stop_time row of a trip, as absolute instants."""

    stop_sequence: int
    stop_id: str
    arrival: datetime | None
    # None for an untimed call (GTFS allows untimed intermediate stops).
    departure: datetime | None
    pickup_type: PickupDropOffType | None
    drop_off_type: PickupDropOffType | None
    timepoint_exact: bool | None
    stop_headsign: str | None
    # A TripModifications replacement stop, not one of the trip's own: its
    # stop_sequence is synthetic, and no StopTimeUpdate addresses it.
    replacement: bool = False
    # A GTFS-Flex call (a zone, a stop group, or a window at a stop): never
    # timed, so it shows on no board, but a StopTimeUpdate or a
    # TripModifications selector may name its stop_sequence. ``stop_id``
    # is then the place it names: the stop, zone, or group id.
    on_demand: bool = False


class OnDemandRow(NamedTuple):
    """One flex_stop_times row with its trip's columns (see on_demand_rows)."""

    trip_id: str
    route_id: str
    service_id: str
    headsign: str | None
    stop_headsign: str | None
    stop_sequence: int
    start_window_secs: int | None
    end_window_secs: int | None
    location_id: str | None
    location_group_id: str | None
    stop_id: str | None
    pickup_type: PickupDropOffType | None
    drop_off_type: PickupDropOffType | None
    pickup_booking_rule_id: str | None
    drop_off_booking_rule_id: str | None
    wheelchair_accessible: WheelchairAccess | None
    exact_times: bool | None
    # A frequency trip's call: its trip's repetitions, the index's own
    # (see _Repetitions); the windows are the template's.
    repetitions: _Repetitions | None = None

    @property
    def frequencies(self) -> tuple[_FrequencyRow, ...]:
        """Return a frequency trip's rows, in file order; () on any other."""
        return () if self.repetitions is None else self.repetitions.rows

    @property
    def template_departure_secs(self) -> int | None:
        """Return the template time a start stands for; None if none repeats."""
        return None if self.repetitions is None else self.repetitions.anchor


class _ServicePattern(NamedTuple):
    """A service's calendar.txt (weekdays, start, end), ADDED and REMOVED dates."""

    weekly: tuple[tuple[bool, ...], date, date] | None
    added: list[date]
    removed: set[date]


class DatableCall(NamedTuple):
    """One on-demand call to date: its service, window and booking rules.

    ``trip_id`` and ``stop_sequence`` order windows starting together. A
    frequency trip's call carries its trip's ``repetitions`` (see
    :class:`OnDemandRow`): its windows are the template's, dated on each
    repetition.
    """

    trip_id: str
    stop_sequence: int
    service_id: str
    start_window_secs: int
    end_window_secs: int
    pickup_booking_rule: BookingRule | None
    drop_off_booking_rule: BookingRule | None
    repetitions: _Repetitions | None = None


# A window queued by on_demand_windows: (window_start, trip id,
# stop_sequence, call, service day, window_end, repetition start or None,
# chained). A repetition's entry is ``chained`` when it is its day's first
# and the next day waits on it.
type _DatingEntry = tuple[datetime, str, int, int, date, datetime, int | None, bool]


class DatedCall(NamedTuple):
    """One call's window on one service date (see on_demand_windows).

    ``start_secs`` is the repetition's start on a frequency trip's call,
    else None.
    """

    call: int
    service_date: date
    window_start: datetime
    window_end: datetime
    pickup_booking: BookingWindow | None
    drop_off_booking: BookingWindow | None
    start_secs: int | None = None


@dataclass(frozen=True)
class TripInstanceCalls:
    """One trip instance's COMPLETE ordered call sequence.

    ``upcoming_departures`` returns only the calls at queried stops, which
    is all a board needs -- but a TripModifications detour replaces a SPAN
    of a trip's calls, so applying one requires the whole sequence (the
    stop before the span is the reference point its replacement times are
    measured from).
    """

    trip_id: str
    source_trip_id: str
    start_secs: int | None
    service_date: date
    day_start_utc: datetime
    route_id: str
    service_id: str
    headsign: str | None
    wheelchair_accessible: WheelchairAccess | None
    bikes_allowed: BikesAllowed | None
    direction_id: int | None
    trip_short_name: str | None
    block_id: str | None
    calls: list[TripCall]


class TripSummary(NamedTuple):
    """A trip's own descriptors, as a replacement run shows them."""

    route_id: str
    headsign: str | None
    direction_id: int | None
    short_name: str | None
    wheelchair_accessible: WheelchairAccess | None


class SlotRun(NamedTuple):
    """A realtime run of an exact_times=0 trip, and the repetition it takes.

    ``run`` is the trip at the run's own start: its slot repetition's calls
    moved there, under the run's own synthetic id. ``slot_start`` is that
    repetition's start, the scheduled run it stands in for, and
    ``slot_end`` where the starts naming it end (excluded; see
    :meth:`_Repetitions.slot_end`).
    """

    slot_start: int
    run: TripInstanceCalls
    slot_end: int


class FrequencyTemplate(NamedTuple):
    """A frequency trip as arithmetic: its starts and its template's times.

    ``repetitions`` answers for the starts in a range (``starts``), and the
    first or last one (``earliest_from``, ``latest_by``), without listing
    the rest; its ``anchor`` is the template time a start stands for, each
    repetition being the template moved by ``start - anchor``. ``times``
    are the template's call times, ascending: a repetition leaves untimed
    a time it would move before its day starts (see
    :func:`_repeated_times`), so which ``anchor - time`` a start reaches
    decides which of its calls are timed -- and nothing else about its
    calls changes from one start to the next.
    """

    repetitions: _Repetitions
    times: tuple[int, ...]


@dataclass(frozen=True)
class ScheduledDeparture:
    """A scheduled stop event resolved to tz-aware datetimes.

    ``source_trip_id``/``start_secs`` form the RT-matching identity: for a
    plain trip they are ``(trip_id, None)``; for a frequencies.txt
    repetition (synthetic ``{trip_id}#{start_secs}`` id) they are the
    template trip id and the repetition start in GTFS seconds -- the pair a
    GTFS-RT ``TripDescriptor`` (trip_id + start_time) addresses.
    ``stop_sequence`` positions this call within its trip so RT delay
    propagation (resolved per stop_sequence) can address it unambiguously,
    including on loop trips where stop_id repeats.
    ``service_date`` is the GTFS service day this row runs on -- the date
    a GTFS-RT ``TripDescriptor.start_date`` addresses. For a >24:00:00
    spillover row it is the GENERATING service day, not the clock day the
    departure lands on.

    The descriptive tail mirrors :class:`~.models.StopArrival`:
    trip-level wheelchair/bikes flags and short-name/block identifiers
    plus this stop_time row's pickup/drop-off/timepoint/headsign
    descriptors.
    """

    trip_id: str
    route_id: str
    service_id: str
    headsign: str | None
    stop_id: str
    stop_sequence: int
    arrival: datetime | None
    departure: datetime
    source_trip_id: str
    start_secs: int | None
    service_date: date
    wheelchair_accessible: WheelchairAccess | None
    bikes_allowed: BikesAllowed | None
    direction_id: int | None
    pickup_type: PickupDropOffType | None
    drop_off_type: PickupDropOffType | None
    timepoint_exact: bool | None
    stop_headsign: str | None
    trip_short_name: str | None
    block_id: str | None


@dataclass(frozen=True)
class ScheduledTrip:
    """A scheduled origin-to-destination journey resolved to tz-aware datetimes.

    ``departure`` is at the origin stop and ``arrival`` at the destination;
    both are non-optional because the producing query's WHERE clauses
    require the underlying GTFS times to be present.
    ``source_trip_id``/``start_secs`` are the RT-matching identity, exactly
    as on :class:`ScheduledDeparture`; ``service_date`` is the journey's
    service day (an origin->destination row is one trip, so one service
    day -- the ORIGIN's, which for >24:00:00 rows is the generating
    service day, not the clock day);
    ``origin_stop_sequence``/``destination_stop_sequence`` position the two
    calls for RT delay propagation (the destination sequence belongs to the
    earliest-arrival destination call the MIN aggregate selected).

    The descriptive tail mirrors :class:`~.models.UpcomingTrip`: trip-level
    wheelchair/bikes/direction, per-end stop_time descriptors, and the
    ``is_first``/``is_last`` service-day flags (see ``upcoming_trips``).
    """

    trip_id: str
    route_id: str
    service_id: str
    headsign: str | None
    origin_stop_id: str
    destination_stop_id: str
    departure: datetime
    arrival: datetime
    source_trip_id: str
    start_secs: int | None
    service_date: date
    origin_stop_sequence: int
    destination_stop_sequence: int
    wheelchair_accessible: WheelchairAccess | None
    bikes_allowed: BikesAllowed | None
    direction_id: int | None
    origin_pickup_type: PickupDropOffType | None
    origin_drop_off_type: PickupDropOffType | None
    origin_timepoint_exact: bool | None
    origin_stop_headsign: str | None
    destination_pickup_type: PickupDropOffType | None
    destination_drop_off_type: PickupDropOffType | None
    destination_timepoint_exact: bool | None
    destination_stop_headsign: str | None
    is_first: bool
    is_last: bool
    trip_short_name: str | None
    block_id: str | None


class _Reach(NamedTuple):
    """How far departures reach past their service day (see _reach_profile).

    ``normal`` is the latest departure short of ``_LONG_REACH``; ``long``
    each later one a stored call has; ``long_runs`` the later ones
    repetitions make, as ``(first, last, step)`` progressions -- none
    listed, however many there are.
    """

    normal: int
    long: tuple[int, ...]
    long_runs: tuple[tuple[int, int, int], ...]


class _TemplateJourney(NamedTuple):
    """One origin call of a frequency trip's template, toward a destination.

    ``trip`` is the trip's (route_id, headsign, wheelchair_accessible,
    bikes_allowed, direction_id, short_name, block_id); ``origin`` and each
    of ``destinations`` (by stop_sequence) a call's (stop_sequence,
    arrival, departure, pickup_type, drop_off_type, timepoint,
    stop_headsign). ``departures`` places the origin's departure on each
    repetition (see :func:`_time_pieces`), and ``floor`` is the least start
    at which some destination is timed: a journey needs both ends timed.
    """

    repetitions: _Repetitions
    service_id: str
    trip: tuple[Any, ...]
    origin: tuple[Any, ...]
    destinations: tuple[tuple[Any, ...], ...]
    departures: list[_TimePiece]
    floor: int

    def ride(self, secs: int, row: _FrequencyRow) -> tuple[Any, ...] | None:
        """Return the journey on the repetition at ``secs``, as _trips_on reads it.

        The destination call first reached -- the earliest timed arrival,
        the first by stop_sequence on a tie -- as the stored journeys' MIN
        picks it. None when an end is untimed on that repetition.
        """
        shift = secs - self.repetitions.anchor
        _, departure = _repeated_times(self.origin[1], self.origin[2], shift)
        best: tuple[int, tuple[Any, ...]] | None = None
        for call in self.destinations:
            arrival, _ = _repeated_times(call[1], call[2], shift)
            if arrival is not None and (best is None or arrival < best[0]):
                best = (arrival, call)
        if departure is None or best is None:
            return None
        arrival, destination = best
        route_id, headsign, wheelchair, bikes, direction_id, short, block = self.trip
        return (
            repetition_trip_id(self.repetitions.trip_id, secs),
            route_id,
            self.service_id,
            headsign,
            departure,
            arrival,
            self.repetitions.trip_id,
            secs,
            wheelchair,
            bikes,
            direction_id,
            self.origin[3],
            self.origin[4],
            _repeated_timepoint(self.origin[5], row.exact_times),
            self.origin[6],
            destination[3],
            destination[4],
            _repeated_timepoint(destination[5], row.exact_times),
            destination[6],
            self.origin[0],
            destination[0],
            short,
            block,
        )


class _RunQuery(NamedTuple):
    """One trip's runs to choose among: its service, span, and the instant."""

    service_id: str
    start_secs: int
    end_secs: int
    now: datetime


def _file_uri(path: str) -> str:
    """Return a ``file:`` URI for ``path`` with an empty authority.

    SQLite refuses any URI authority but ``localhost``; ``Path.as_uri()``
    gives a Windows network path (a UNC share) one. An empty
    authority before the full path (``file:////server/share/...``) is the
    form SQLite passes on unchanged.
    """
    posix = Path(path).absolute().as_posix()
    if not posix.startswith("/"):
        posix = f"/{posix}"  # a drive letter: file:///C:/...
    return "file://" + quote(posix, safe="/:")


def _scratch_path(db_target: str) -> str:
    """Create an empty scratch file beside ``db_target``; return its path.

    Unique per build: a fixed name would be left behind by a build killed
    midway (its tables then make every later build fail), and two builds of
    one target would share it.
    """
    target = Path(db_target)
    fd, path = tempfile.mkstemp(
        dir=target.parent, prefix=f"{target.name}.", suffix=".building"
    )
    os.close(fd)
    return path


# Seeks of a service's exceptions not answering a search (see
# RunDayIndex) before they are read on the days searched instead.
_RUN_DAY_SEEKS = 4


@dataclass(eq=False)
class _ReadExceptions:
    """A service's exceptions read on some of a :class:`RunDayIndex`'s days.

    The ranges of positions read, ascending, disjoint and never touching
    (``starts``, ``stops``); of those, its ADDED days an exception doesn't
    remove, ascending, and its REMOVED ones; and whether it has had more
    rows between a range's first day and its last than days there.
    """

    starts: list[int] = dataclass_field(default_factory=list)
    stops: list[int] = dataclass_field(default_factory=list)
    added: list[int] = dataclass_field(default_factory=list)
    removed: set[int] = dataclass_field(default_factory=set)
    dense: bool = False


@dataclass(eq=False)
class RunDayIndex:
    """Ascending days, indexed to find the first a service runs on.

    Built by :meth:`StaticIndex.run_day_index`. A day as
    :meth:`StaticIndex.run_days` reads it: one whose start can be dated,
    on which :meth:`StaticIndex.active_service_ids` holds the service --
    its calendar row's weekday within its range, or an ADDED exception, a
    REMOVED one winning. Its calendar days are found by arithmetic: for
    each weekday its row runs on, a bisection to the first such day in
    range. Its exceptions on the days are found from where asked, by
    leapfrogging -- each seek on (service_id, date) to its next exception
    from a day on, each bisection to the next day from that exception on
    (see :meth:`_next_exception`) -- so a service with an exception on
    the day found, or none before it, costs a seek, whatever the days
    after. A seek not answering the search -- landing between two days,
    or on one the service doesn't run on -- passes over a day; after
    ``_RUN_DAY_SEEKS`` of those the service's exceptions are read on the
    days each search covers instead (:meth:`_cover`), each day once and
    never one no search reaches: its rows between the first day not
    read yet and the last, up to one more than those days -- or, past
    that, those days each looked up, as then too for each later read.
    Then each search is a bisection to its first
    ADDED day and the calendar's first day it doesn't remove, passing
    over only the days an exception removes or whose start can't be
    dated. A service's
    calendar row is read the first time it is asked about, by its id:
    never another service's.
    """

    index: StaticIndex
    texts: list[str]  # the days as GTFS writes them, ascending
    # Each weekday's days: their positions, and their dates as GTFS writes them.
    weekdays: list[tuple[list[int], list[str]]]
    undated: frozenset[int]  # the days whose start can't be dated
    calendars: dict[str, list[tuple[Any, ...]]] = dataclass_field(default_factory=dict)
    # Each service's seeks not answering a search, until its exceptions are read.
    passed: dict[str, int] = dataclass_field(default_factory=dict)
    # Each service's exceptions read on the days, once it has passed over
    # _RUN_DAY_SEEKS.
    exceptions: dict[str, _ReadExceptions] = dataclass_field(default_factory=dict)

    def _calendar(self, service_id: str) -> list[tuple[Any, ...]]:
        """Return the service's calendar rows, read once."""
        if service_id not in self.calendars:
            self.calendars[service_id] = self.index._query(
                "SELECT monday, tuesday, wednesday, thursday, friday, saturday, "
                "sunday, start_date, end_date FROM calendar WHERE service_id = ?",
                (service_id,),
            )
        return self.calendars[service_id]

    def _cover(self, service_id: str, start: int, end: int) -> _ReadExceptions:
        """Return the service's exceptions read, ``[start, end)`` among them.

        Only the days there not read before are read, a range at a time.
        """
        read = self.exceptions.setdefault(service_id, _ReadExceptions())
        first = bisect.bisect_left(read.stops, start)  # touching ranges merge
        last = bisect.bisect_right(read.starts, end)
        low = start
        for n in range(first, last):
            if read.starts[n] > low:
                self._read_range(service_id, read, low, read.starts[n])
            low = max(low, read.stops[n])
        if low < end:
            self._read_range(service_id, read, low, end)
        if first < last:
            start, end = min(start, read.starts[first]), max(end, read.stops[last - 1])
        read.starts[first:last] = [start]
        read.stops[first:last] = [end]
        return read

    def _read_range(
        self, service_id: str, read: _ReadExceptions, start: int, end: int
    ) -> None:
        """Add the service's exceptions on the days ``[start, end)`` to ``read``."""
        texts = self.texts[start:end]
        rows: list[tuple[Any, ...]] = []
        if not read.dense:
            rows = self.index._query(
                "SELECT date, exception_type FROM calendar_dates "
                "WHERE service_id = ? AND date BETWEEN ? AND ? LIMIT ?",
                (service_id, texts[0], texts[-1], len(texts) + 1),
            )
            read.dense = len(rows) > len(texts)
        if read.dense:  # more rows between than days: each day looked up
            rows = self.index._select(
                "SELECT date, exception_type FROM calendar_dates "
                f"WHERE service_id = ? AND date IN {_IDS}",
                (service_id, _Ids(tuple(texts))),
            )
        kinds: dict[int, set[int]] = {}
        for raw, kind in rows:
            position = bisect.bisect_left(self.texts, raw, start, end)
            if position < end and self.texts[position] == raw:
                kinds.setdefault(position, set()).add(kind)
        at = bisect.bisect_left(read.added, start)
        read.added[at:at] = sorted(
            position
            for position, found in kinds.items()
            if _EXCEPTION_SERVICE_ADDED in found
            and _EXCEPTION_SERVICE_REMOVED not in found
        )
        read.removed.update(
            position
            for position, found in kinds.items()
            if _EXCEPTION_SERVICE_REMOVED in found
        )

    def _next_calendar_day(
        self,
        rows: list[tuple[Any, ...]],
        start: int,
        end: int,
        removed: set[int] | frozenset[int] = frozenset(),
    ) -> int | None:
        """Return the first day in ``[start, end)`` a calendar row runs on.

        Its weekday, in its range, its start dated, and not ``removed``.
        """
        best: int | None = None
        for row in rows:
            first, last = row[7], row[8]
            if first is None or last is None:
                continue
            for weekday, (positions, dates) in enumerate(self.weekdays):
                if row[weekday] != 1:
                    continue
                n = max(
                    bisect.bisect_left(positions, start),
                    bisect.bisect_left(dates, first),
                )
                while (
                    n < len(positions)
                    and dates[n] <= last
                    and positions[n] < (end if best is None else best)
                ):
                    if positions[n] not in removed and positions[n] not in self.undated:
                        best = positions[n]
                        break
                    n += 1
        return best

    def _next_exception(
        self, service_id: str, start: int, end: int
    ) -> tuple[int, set[int]] | Literal[False] | None:
        """Return the first day in ``[start, end)`` the service has exceptions on.

        Its position and their kinds; None if none. Leapfrogged: a seek on
        (service_id, date) to the service's first exception date from a
        day on, then a bisection to the first day from that date on, until
        the two meet -- so never an exception or a day between two met.
        Each seek landing between two days passes one over: False once
        the service has passed over ``_RUN_DAY_SEEKS``, its search not done.
        """
        at = start
        while at < end:
            if self.passed.get(service_id, 0) >= _RUN_DAY_SEEKS:
                return False
            rows = self.index._query(
                "SELECT date, exception_type FROM calendar_dates "
                "WHERE service_id = ? AND date = (SELECT date FROM calendar_dates "
                "WHERE service_id = ? AND date >= ? ORDER BY date LIMIT 1)",
                (service_id, service_id, self.texts[at]),
            )
            if not rows:
                return None
            raw = rows[0][0]
            at = bisect.bisect_left(self.texts, raw, at, end)
            if at < end and self.texts[at] == raw:
                return at, {kind for _, kind in rows}
            self.passed[service_id] = self.passed.get(service_id, 0) + 1
        return None

    def first(
        self, service_id: str, start: int = 0, stop: int | None = None
    ) -> int | None:
        """Return the position of the first day in ``[start, stop)`` it runs on.

        None if none (``stop`` None: to the last day).
        """
        rows = self._calendar(service_id)
        end = len(self.texts) if stop is None else min(stop, len(self.texts))
        at = start
        while at < end:
            if service_id in self.exceptions:
                return self._first_read(service_id, rows, at, end)
            running = self._next_calendar_day(rows, at, end)
            found = self._next_exception(
                service_id, at, end if running is None else running + 1
            )
            if found is False:
                return self._first_read(service_id, rows, at, end)
            if found is None:
                return running
            position, kinds = found
            if _EXCEPTION_SERVICE_REMOVED not in kinds and (
                position == running
                or (_EXCEPTION_SERVICE_ADDED in kinds and position not in self.undated)
            ):
                return position
            self.passed[service_id] = self.passed.get(service_id, 0) + 1
            at = position + 1
        return None

    def runs(self, service_id: str, places: Sequence[tuple[int, int]]) -> list[int]:
        """Return the days at ``places`` (ranges, ascending) the service runs on.

        Each found by :meth:`first` from the one before: so the days it
        runs on, and those it passes over finding them.
        """
        found: list[int] = []
        for start, stop in places:
            at = start
            while (position := self.first(service_id, at, stop)) is not None:
                found.append(position)
                at = position + 1
        return found

    def _first_read(
        self, service_id: str, rows: list[tuple[Any, ...]], start: int, end: int
    ) -> int | None:
        """Return :meth:`first`'s answer from the service's exceptions, read."""
        read = self._cover(service_id, start, end)
        added, removed = read.added, read.removed
        n = bisect.bisect_left(added, start)
        while n < len(added) and added[n] < end and added[n] in self.undated:
            n += 1
        best = added[n] if n < len(added) and added[n] < end else None
        running = self._next_calendar_day(
            rows, start, end if best is None else best, removed
        )
        return best if running is None else running


class StaticIndex:
    """Read interface over the built SQLite database."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        dataset_id: str,
        timezone_name: str,
    ) -> None:
        """Wrap an open connection. Use ``build``/``open_cached`` instead."""
        self._conn = conn
        self.dataset_id = dataset_id
        self.timezone_name = timezone_name
        # The validators of the response that delivered the dataset, as the
        # acquisition learned them: kept beside the file (see
        # save_validators), never in it, and an open never reads them back.
        self.validators: DatasetValidators | None = None
        self._tz = ZoneInfo(timezone_name)
        self._last_dates: dict[str, date] | None = None
        self._first_dates: dict[str, date] | None = None
        self._patterns: dict[str, _ServicePattern | None] = {}
        self._first_date: date | None = None
        self._first_date_known = False
        self._reach: _Reach | None = None
        # The feed's repeating trips, read once; each one's rows, once asked.
        self._frequency_trip_ids: frozenset[str] | None = None
        self._frequency_trips: dict[str, _Repetitions] = {}
        # Each service's key, and those of the services with templates (see
        # _service_keys): read once.
        self._service_key_of: dict[str, int] | None = None
        self._template_services: frozenset[str] = frozenset()
        # Some stop pairs' journeys' first and last per service (see
        # _first_and_last_of), least recently asked about first, and the
        # services they remember, together.
        self._pair_journeys: dict[tuple[str, str], _PairJourneys] = {}
        self._pair_services = 0

    # -- construction ------------------------------------------------------

    @classmethod
    def build(
        cls,
        zip_path: Path,
        db_target: str,
        dataset_id: str,
        timezone_name: str | None,
        progress: Callable[[int, int | None], None] | None = None,
        *,
        cancelled: Callable[[], bool] | None = None,
    ) -> StaticIndex:
        """Parse the GTFS zip into a fresh database.

        ``db_target`` is ``":memory:"`` or a filesystem path; file builds
        write to a scratch file of their own beside it
        (``<name>.<random>.building``) then atomically replace, so a reader
        of the old file is never left with a half-built database, a build
        killed midway never blocks the next one, and two builds of one
        target never write into each other's file. ``progress``,
        when given, is called with ``(done_bytes, total_bytes)`` as each
        source file is parsed (``total_bytes`` may be ``None``).
        ``cancelled``, when given, is asked before the zip is opened, before
        each progress report, before the commit and before the rename; once
        it answers True the build raises :class:`BuildCancelledError`, its
        scratch file removed and ``db_target`` untouched.

        Stop times are "in the time zone specified by
        ``agency.agency_timezone``", so agency.txt's zone wins; the
        catalog's ``timezone_name`` is used only when agency.txt names no
        valid zone in any row (absent file, blank cells, unknown names): the
        first row's unknown name doesn't hide a later row's valid one.
        """
        _stop_if_cancelled(cancelled)
        step = _checkpointed(progress, cancelled)
        with _open_zip(zip_path) as archive:
            names = set(archive.namelist())
            # Before the timezone: a zip whose files sit in a subfolder has
            # no agency.txt either, and should say what is actually wrong.
            if missing := sorted(_required_files(names) - names):
                raise FeedParseError(f"GTFS zip missing required file: {missing[0]}")
            timezone_name = next(
                (
                    name
                    for name in (
                        cls._timezone_from_agency(archive, names),
                        timezone_name,
                    )
                    if name is not None and _valid_zone(name)
                ),
                None,
            )
            if timezone_name is None:
                raise FeedParseError(
                    "No valid agency timezone available (agency.txt or catalog)"
                )
            in_memory = db_target == ":memory:"
            build_path = db_target if in_memory else _scratch_path(db_target)
            conn: sqlite3.Connection | None = None
            try:
                conn = sqlite3.connect(build_path, check_same_thread=False)
                conn.executescript(_SCHEMA)
                cls._load_all(conn, archive, names, step)
                cls._store_first_departures(conn)
                conn.executemany(
                    "INSERT INTO meta (key, value) VALUES (?, ?)",
                    [
                        ("dataset_id", dataset_id),
                        ("schema_version", str(SCHEMA_VERSION)),
                        ("timezone", timezone_name),
                    ],
                )
                _stop_if_cancelled(cancelled)
                # Single commit for the whole build: sqlite3's implicit-BEGIN
                # semantics already wrap everything above in one transaction,
                # so a mid-build commit would only risk leaving a partially
                # visible file on disk. Do not add one.
                conn.commit()
            except BaseException:
                if conn is not None:
                    conn.close()
                if not in_memory:
                    Path(build_path).unlink(missing_ok=True)
                raise
        if in_memory:
            return cls(conn, dataset_id, timezone_name)
        conn.close()
        _install(build_path, db_target, cancelled)
        # Reopened by name: a concurrent build of the same target may have
        # replaced ours since the rename. Label the index with the dataset
        # the file actually holds, so it is never served as another (the
        # caller decides what a different one means). mode=rw: a target
        # purged meanwhile is an error, not a new empty file.
        # Raised after the except blocks end, so nothing is chained.
        problem = "could not be reopened after its build"
        reopened: sqlite3.Connection | None = None
        try:
            reopened = sqlite3.connect(
                f"{_file_uri(db_target)}?mode=rw", uri=True, check_same_thread=False
            )
            problem = "is not a built static index"
            # The rule open_cached serves by: a usable meta over anything
            # less than a whole, intact index (a meta table alone, a damaged
            # page) is no index.
            if (index := cls._adopted(reopened, None)) is not None:
                return index
        except _REOPEN_ERRORS:
            pass
        except BaseException:
            if reopened is not None:
                reopened.close()
            raise
        if reopened is not None:
            reopened.close()
        raise FeedParseError(f"{db_target} {problem}")

    @classmethod
    def open_cached(cls, db_path: Path, dataset_id: str) -> StaticIndex | None:
        """Open an existing DB if it matches dataset ID and schema version.

        Total over whatever sits at ``db_path``: anything that is not a
        usable cached database is a cache miss (None). The caller rebuilds
        on None but lets exceptions propagate, so raising here would brick
        a feed instead of letting a corrupt entry self-heal. Non-regular
        files (a directory, a FIFO) are rejected before connecting --
        sqlite3.connect itself raises on those, outside any query guard.
        A matching file is then checked whole (``PRAGMA quick_check``): a
        damaged page anywhere -- stops and routes the handle reads at once,
        stop_times or an index a later query would meet -- is a miss too, so
        the entry is rebuilt rather than failing every open or query. The
        check reads structure, not cells: a value damaged in a well-formed
        page shows only when read, as :class:`DamagedIndexError` (the
        handle reads what it holds at once before taking a cached index,
        and rebuilds on that error). The
        check reads every page: about a second for a 746 MB index whose
        file is in the OS cache, longer from a cold disk -- once per open,
        on the caller's worker thread. What a damaged file can raise on the
        way is one set, ``_CACHE_DAMAGE``. Every failure path closes the
        connection it opened.
        """
        if not Path(db_path).is_file():
            return None
        try:
            conn = sqlite3.connect(str(db_path), check_same_thread=False)
        except _CACHE_DAMAGE:
            return None
        try:
            index = cls._adopted(conn, dataset_id)
        except _CACHE_MISSES:
            # Unusable cached timezone metadata (unknown key, empty, or a
            # non-string the column's TEXT affinity left as a blob) is a
            # cache miss like any other corruption: ZoneInfo raises in
            # __init__, one layer below _adopted's checks.
            index = None
        if index is None:
            conn.close()
        return index

    @classmethod
    def _adopted(
        cls, conn: sqlite3.Connection, dataset_id: str | None
    ) -> StaticIndex | None:
        """Return the index ``conn``'s file holds, if it is one to serve.

        The one rule both :meth:`open_cached` and a build's reopen take a
        file by: its meta names a dataset (``dataset_id``'s, when given), a
        zone and this schema version, and the file is a whole, intact index
        (:meth:`_intact`, checked last: it reads every page). None when it
        is not; what reading the file or its zone raises propagates, for
        each caller to judge.
        """
        meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        stored = meta.get("dataset_id")
        if (
            not isinstance(stored, str)
            or (dataset_id is not None and stored != dataset_id)
            or meta.get("schema_version") != str(SCHEMA_VERSION)
            or "timezone" not in meta
            or not cls._intact(conn)
        ):
            return None
        return cls(conn, stored, meta["timezone"])

    @staticmethod
    def stored_dataset(db_path: Path) -> str | None:
        """Return the id of the dataset the index at ``db_path`` holds.

        Reads its meta only: :meth:`open_cached` checks the file when the
        index is opened. None when there is no index of this schema there.
        Total, as :meth:`open_cached` is.
        """
        if not Path(db_path).is_file():
            return None
        try:
            conn = sqlite3.connect(
                f"{_file_uri(str(db_path))}?mode=ro", uri=True, check_same_thread=False
            )
        except _CACHE_DAMAGE:
            return None
        try:
            meta = dict(conn.execute("SELECT key, value FROM meta"))
        except _CACHE_DAMAGE:
            return None
        finally:
            conn.close()
        dataset_id = meta.get("dataset_id")
        if meta.get("schema_version") != str(SCHEMA_VERSION):
            return None
        return dataset_id if isinstance(dataset_id, str) else None

    @staticmethod
    def _intact(conn: sqlite3.Connection) -> bool:
        """Report whether the file is well formed and holds the built schema.

        ``PRAGMA quick_check`` answers one row, ``ok``, or the problems it
        found; it doesn't read the schema's text, which damage can leave
        parseable but naming other columns, so that is compared with what
        _SCHEMA creates. A check that itself trips over the damage is no
        better -- running out of memory included, which a damaged length
        can cause.
        """
        try:
            return (
                conn.execute("PRAGMA quick_check").fetchall() == [("ok",)]
                and conn.execute(_SCHEMA_ROWS_SQL).fetchall() == _PRISTINE_SCHEMA
            )
        except _CACHE_DAMAGE:
            return False

    @staticmethod
    def _timezone_from_agency(archive: zipfile.ZipFile, names: set[str]) -> str | None:
        """Return the first valid agency_timezone in agency.txt, if any.

        GTFS requires every agency to name the same zone, so the first one
        that is a zone at all is the feed's: a blank cell or an unknown name
        on an earlier row is passed over, not taken as agency.txt naming
        none. Read before the loaders run, so an unreadable file (not
        UTF-8, a ragged row) fails here as the loaders would:
        FeedParseError.
        """
        if "agency.txt" not in names:
            return None

        def first_zone(_fp: IO[bytes], reader: csv.DictReader[str]) -> str | None:
            for row in reader:
                tz_name = row.get("agency_timezone") or ""
                if tz_name and _valid_zone(tz_name):
                    return tz_name
            return None

        return _read_csv(archive, "agency.txt", first_zone)

    @classmethod
    def _load_all(
        cls,
        conn: sqlite3.Connection,
        archive: zipfile.ZipFile,
        names: set[str],
        progress: Callable[[int, int | None], None] | None = None,
    ) -> None:
        files = (
            ("agency.txt", cls._load_agencies),
            ("stops.txt", cls._load_stops),
            ("routes.txt", cls._load_routes),
            ("trips.txt", cls._load_trips),
            # stop_times.txt MUST follow trips.txt: each call stores its
            # trip's service.
            ("stop_times.txt", cls._load_stop_times),
            # frequencies.txt MUST follow trips.txt and stop_times.txt: its
            # loader reads both tables to set its trips' templates apart.
            ("frequencies.txt", cls._load_frequencies),
            ("calendar.txt", cls._load_calendar),
            ("calendar_dates.txt", cls._load_calendar_dates),
            ("feed_info.txt", cls._load_feed_info),
            ("location_groups.txt", cls._load_location_groups),
            ("location_group_stops.txt", cls._load_location_group_stops),
            ("booking_rules.txt", cls._load_booking_rules),
        )
        parsed = [filename for filename, _ in files if filename in names]
        if _ZONES_FILE in names:
            parsed.append(_ZONES_FILE)
        total = sum(archive.getinfo(filename).file_size for filename in parsed) or None
        completed = 0
        for filename, loader in files:
            if filename not in names:
                continue  # build() has already rejected a missing required file

            def read(
                fp: IO[bytes],
                reader: csv.DictReader[str],
                loader: Callable[..., None] = loader,
                done: int = completed,
            ) -> None:
                loader(conn, reader, _reporter(progress, fp, done, total))

            _read_csv(archive, filename, read)
            completed += archive.getinfo(filename).file_size
            if progress is not None:
                progress(completed, total)
        if _ZONES_FILE in names:
            cls._load_locations(conn, _json_member(archive, _ZONES_FILE))
            completed += archive.getinfo(_ZONES_FILE).file_size
            if progress is not None:
                progress(completed, total)

    @staticmethod
    def _store_first_departures(conn: sqlite3.Connection) -> None:
        """Fill every trip's ``first_secs``: its first departure.

        GTFS-RT reads a trip's start as its first departure: the departure
        of its first TIMED call by stop_sequence (the loader already lets a
        lone arrival or departure stand for both; sequences never repeat
        within a trip); a trip of one call starts at its arrival. Matches
        :meth:`_trip_spans`. Runs once all stop_times are loaded, a
        frequency trip's calls moved to the template tables: no repetition
        is stored, nor its first departure (its start, made at query time),
        and the trip itself, left without calls, has none.
        """
        # Separate statements, not executescript: that commits first, and the
        # build must stay one transaction (see build).
        conn.execute(
            "CREATE TEMP TABLE first_departures "
            "(trip_id TEXT PRIMARY KEY, secs INTEGER)"
        )
        conn.execute(
            """
            INSERT INTO first_departures
            SELECT b.trip_id,
                   CASE WHEN b.first = b.last THEN st.arrival_secs
                        ELSE st.departure_secs END
            FROM (
                SELECT trip_id, MIN(stop_sequence) AS first,
                       MAX(stop_sequence) AS last
                FROM stop_times
                WHERE arrival_secs IS NOT NULL OR departure_secs IS NOT NULL
                GROUP BY trip_id
            ) AS b
            JOIN stop_times st
              ON st.trip_id = b.trip_id AND st.stop_sequence = b.first
             AND (st.arrival_secs IS NOT NULL OR st.departure_secs IS NOT NULL)
            """
        )
        conn.execute(
            "UPDATE trips SET first_secs = "
            "(SELECT secs FROM first_departures WHERE trip_id = trips.id)"
        )
        conn.execute("DROP TABLE first_departures")

    @staticmethod
    def _batched_insert(
        conn: sqlite3.Connection, sql: str, rows: list[tuple[object, ...]]
    ) -> None:
        if rows:
            conn.executemany(sql, rows)
            rows.clear()

    @classmethod
    def _load_agencies(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT INTO agencies VALUES (?,?,?,?,?,?,?,?)"
        for row in reader:
            rows.append(
                (
                    row.get("agency_id") or None,
                    row.get("agency_name") or None,
                    row.get("agency_url") or None,
                    row.get("agency_timezone") or None,
                    row.get("agency_lang") or None,
                    row.get("agency_phone") or None,
                    row.get("agency_fare_url") or None,
                    row.get("agency_email") or None,
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_stops(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT OR REPLACE INTO stops VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)"
        for row in reader:
            latitude = _coordinate(row.get("stop_lat", ""), "stop_lat", _MAX_LATITUDE)
            longitude = _coordinate(row.get("stop_lon", ""), "stop_lon", _MAX_LONGITUDE)
            if latitude is None or longitude is None:
                # Half a pair is no position: neither, as an absent pair.
                latitude = longitude = None
            rows.append(
                (
                    row["stop_id"],
                    row.get("stop_name") or None,
                    latitude,
                    longitude,
                    _cell(row, "parent_station"),  # blank is none
                    _defaulted_int(row.get("location_type"), 0),
                    row.get("stop_code") or None,
                    row.get("platform_code") or None,
                    _defaulted_int(row.get("wheelchair_boarding"), 0),
                    row.get("stop_desc") or None,
                    row.get("stop_url") or None,
                    row.get("zone_id") or None,
                    row.get("stop_timezone") or None,
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_routes(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?,?,?,?,?,?)"
        for row in reader:
            rows.append(
                (
                    row["route_id"],
                    row.get("route_short_name") or None,
                    row.get("route_long_name") or None,
                    _lenient_int(row.get("route_type")),
                    row.get("agency_id") or None,
                    _defaulted_text(row.get("route_color"), "FFFFFF"),
                    _defaulted_text(row.get("route_text_color"), "000000"),
                    row.get("route_url") or None,
                    row.get("route_desc") or None,
                    _lenient_int(row.get("route_sort_order")),
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_trips(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?,?,?,?,?,NULL,1)"
        for row in reader:
            rows.append(
                (
                    row["trip_id"],
                    row["route_id"],
                    row["service_id"],
                    row.get("trip_headsign") or None,
                    _defaulted_int(row.get("wheelchair_accessible"), 0),
                    _defaulted_int(row.get("bikes_allowed"), 0),
                    _lenient_int(row.get("direction_id")),
                    row.get("trip_short_name") or None,
                    row.get("block_id") or None,
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        # Keyed once every trip is read: a trip_id listed twice keeps its
        # last row, and its service with it.
        conn.execute(
            "INSERT INTO services (service_id) "
            "SELECT DISTINCT service_id FROM trips ORDER BY service_id"
        )
        if report is not None:
            report()

    @classmethod
    def _load_stop_times(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        """Load the calls of each trip: fixed calls, then Flex calls apart.

        A GTFS-Flex row (see ``_FLEX_COLUMNS``) goes to flex_stop_times, so
        stop_times holds only calls of fixed runs; a row that names no
        place at all is skipped. A Flex call is not a stop the vehicle calls
        at on a schedule, and storing it as an untimed fixed call would
        misplace it in boards, journeys, and a frequency template's anchor.

        stop_sequence values "MUST increase along the trip": a trip
        repeating one among its calls, fixed or Flex, fails the build (see
        :meth:`_refuse_repeated_sequences`).

        A call names its place by ``stop_id``, ``location_id`` or
        ``location_group_id`` (stop_id is required where neither of the
        others is defined): a header with none of these columns -- field
        names are case-sensitive -- states no call's place and fails the
        build, rather than every row being skipped into an empty schedule.
        """
        if reader.fieldnames is not None and not {
            "stop_id",
            *_FLEX_PLACE_COLUMNS,
        } & set(reader.fieldnames):
            raise _RefusedError(
                "no stop_id, location_id or location_group_id column names a "
                "call's place"
            )
        rows: list[tuple[object, ...]] = []
        flex_rows: list[tuple[object, ...]] = []
        # Each call takes its trip's service key: trips.txt is read first
        # (see _load_all).
        sql = (
            "INSERT INTO stop_times VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,"
            "(SELECT s.service_key FROM trips t JOIN services s "
            "ON s.service_id = t.service_id WHERE t.id = ?1))"
        )
        for row in reader:
            stop_id = _cell(row, "stop_id")
            if any(_cell(row, column) for column in _FLEX_COLUMNS):
                if stop_id is not None or any(
                    _cell(row, column) for column in _FLEX_PLACE_COLUMNS
                ):
                    flex_rows.append(_flex_stop_time(row, stop_id))
                if len(flex_rows) >= _BATCH_SIZE:
                    cls._batched_insert(conn, _FLEX_INSERT_SQL, flex_rows)
                continue
            if stop_id is None:
                continue  # names no place
            arrival = parse_gtfs_time(row.get("arrival_time", ""))
            departure = parse_gtfs_time(row.get("departure_time", ""))
            rows.append(
                (
                    row["trip_id"],
                    stop_id,
                    # "If there are not separate times for arrival and
                    # departure at a stop, arrival_time and departure_time
                    # should be the same": a call timed by one of them alone
                    # (legal for any stop -- departure_time is required for
                    # none but timepoints) arrives and departs at that time.
                    arrival if arrival is not None else departure,
                    departure if departure is not None else arrival,
                    _strict_int(row["stop_sequence"], "stop_sequence"),
                    _defaulted_int(row.get("pickup_type"), 0),
                    _defaulted_int(row.get("drop_off_type"), 0),
                    _stored_timepoint(row.get("timepoint")),
                    row.get("stop_headsign") or None,
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        cls._batched_insert(conn, _FLEX_INSERT_SQL, flex_rows)
        cls._refuse_repeated_sequences(conn)
        if report is not None:
            report()

    @staticmethod
    def _refuse_repeated_sequences(conn: sqlite3.Connection) -> None:
        """Refuse a trip whose stop_times calls repeat a stop_sequence.

        A repeat is no increase, so the trip's call order -- which boards,
        journeys and realtime's StopTimeUpdates all read by stop_sequence
        -- is not stated. Checked once every call is stored, a Flex call
        against fixed ones too (both are stop_times.txt rows), each query
        walking a (trip_id, stop_sequence) index in order.
        """
        for sql in (
            "SELECT trip_id, stop_sequence FROM stop_times "
            "GROUP BY trip_id, stop_sequence HAVING COUNT(*) > 1 LIMIT 1",
            "SELECT trip_id, stop_sequence FROM flex_stop_times "
            "GROUP BY trip_id, stop_sequence HAVING COUNT(*) > 1 LIMIT 1",
            "SELECT f.trip_id, f.stop_sequence FROM flex_stop_times f "
            "WHERE EXISTS (SELECT 1 FROM stop_times s WHERE s.trip_id = f.trip_id "
            "AND s.stop_sequence = f.stop_sequence) LIMIT 1",
        ):
            if (repeat := conn.execute(sql).fetchone()) is not None:
                trip_id, sequence = repeat
                raise _RefusedError(
                    f"trip {trip_id!r} repeats stop_sequence {sequence}: "
                    "it must increase along the trip"
                )

    @classmethod
    def _load_frequencies(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        """Store frequencies.txt as written, its trips' calls as templates.

        frequencies.txt defines a trip's stop_times rows as a TEMPLATE plus
        repetition rules; the template alone is not a real trip. Each
        repetition is the template's calls under a synthetic trip id
        ``{trip_id}#{start_secs}`` (e.g. ``CITY1#21600``), moved so the
        first stop's DEPARTURE lands on the repetition start --
        ``start_time`` is the "time at which the first vehicle departs from
        the first stop" -- while every other call keeps its offset from it.
        A moved time that would fall before its service day starts (an
        origin dwell on a repetition starting at 00:00:00, or a template
        timed backwards) is not representable and is blank, the call's
        other time standing in for it as at load. Repetition starts are
        ``start_time + n * headway_secs`` for n = 0.. while STRICTLY less
        than ``end_time`` (a repetition landing exactly on end_time does
        not run); a start overlapping rows for the same trip share is made
        once, by the row listed first, so synthetic ids stay unique. Both
        exact_times values repeat at the stated headway, the standard
        journey-planner interpretation; but exact_times=0 (or empty) is
        service that "does not follow a fixed schedule", so its
        repetitions' times are approximate (timepoint 0) whatever the
        template says, and an unparseable exact_times leaves timepoint
        unknown. A template's GTFS-Flex calls repeat with it, their windows
        moved alike; the anchor is then the first fixed call that is timed
        when Flex calls come before it (the trip's first stop is a window,
        with no departure to measure from), and a template with no timed
        call -- Flex calls alone, or untimed stops with windows before and
        after them, so that none is the first or last stop whose time the
        spec requires -- has no anchor and is kept as one unrepeated trip,
        its exactness unknown. An exact_times=0 repetition's headway is its
        slot: GTFS-RT names such a run by a start_time that "may be
        arbitrary", and :meth:`slot_runs` finds the repetition whose slot
        it starts in.

        Nothing is repeated here: a repeated trip's calls move to the
        template tables, its frequencies.txt rows to ``frequencies`` with
        their anchor, and every query makes the repetitions it reads from
        them (see :class:`_Repetitions`) -- so a row repeating its trip
        every second for years builds as fast as one repeating it twice,
        and stores no more. The trip's own trips row stays, with no calls
        and no first departure, so realtime lookups keyed by the bare
        template id (e.g. vehicle positions) still resolve a route; each
        repetition reads its trip's row, its id naming the trip and its
        start (see :func:`_repetition_of`) -- the identity a GTFS-RT
        TripDescriptor (trip_id + start_time) addresses, which a query's
        answer carries as ``source_trip_id`` and ``start_secs``. A trip
        whose rows hold no start has no repetition, and no calls. A row
        referencing a trip with no stop_times template is skipped,
        matching the loaders' no-referential-checks policy. A trip id the
        feed uses -- in trips.txt, or on fixed or Flex calls trips.txt
        doesn't list -- that equals a synthetic one (a literal ``#<secs>``
        suffix) fails the build: the two trips would share one id.
        Malformed rows (unparseable or missing times, non-positive
        headway) raise, mirroring stop_times.
        """
        spans = cls._parse_frequency_spans(reader)
        cls._take_feed_trip_ids(conn)
        stored: list[tuple[object, ...]] = []
        for trip_id, rows in spans.items():
            template = conn.execute(
                "SELECT stop_id, arrival_secs, departure_secs, stop_sequence "
                "FROM stop_times WHERE trip_id = ? ORDER BY stop_sequence",
                (trip_id,),
            ).fetchall()
            flex_template = conn.execute(
                "SELECT * FROM flex_stop_times WHERE trip_id = ? "
                "ORDER BY stop_sequence",
                (trip_id,),
            ).fetchall()
            # The loader already lets a lone arrival stand in for a blank
            # departure, so this is None only for an untimed first stop.
            anchor = template[0][2] if template else None
            leading_window = bool(flex_template) and (
                not template or flex_template[0][1] < template[0][3]
            )
            if leading_window:
                # The first fixed call is not the trip's first stop, so its
                # times are optional: anchor on the first timed one.
                anchor = next((row[2] for row in template if row[2] is not None), None)
            # With a window after them too, no fixed call is the last stop
            # either, whose time the spec also requires.
            trailing_window = bool(flex_template) and (
                not template or flex_template[-1][1] > template[-1][3]
            )
            if anchor is None and (
                not template or (leading_window and trailing_window)
            ):
                # Dangling, Flex calls alone, or windows around untimed
                # stops: nothing to anchor, so kept as one trip -- whose
                # times frequencies.txt says repeat, neither exact nor
                # approximate instants: unknown, as is each call's exactness.
                conn.execute(
                    "UPDATE trips SET exact_times = NULL WHERE id = ?", (trip_id,)
                )
                conn.execute(
                    "UPDATE stop_times SET timepoint = NULL WHERE trip_id = ?",
                    (trip_id,),
                )
                continue
            if anchor is None:
                raise _RefusedError(
                    f"frequency trip {trip_id!r} has an untimed first or last "
                    "stop, and no time to anchor repetition offsets"
                )
            repetitions = _Repetitions(
                trip_id, anchor, tuple(row for row in rows if row.start < row.end)
            )
            _require_storable_repetitions(
                trip_id, template, flex_template, repetitions.latest_by(None), anchor
            )
            cls._refuse_a_taken_id(conn, repetitions)
            if repetitions.rows:
                conn.execute(
                    "INSERT INTO template_stop_times "
                    "SELECT * FROM stop_times WHERE trip_id = ?",
                    (trip_id,),
                )
                conn.execute(
                    "INSERT INTO template_flex_stop_times "
                    "SELECT * FROM flex_stop_times WHERE trip_id = ?",
                    (trip_id,),
                )
            conn.execute("DELETE FROM stop_times WHERE trip_id = ?", (trip_id,))
            conn.execute("DELETE FROM flex_stop_times WHERE trip_id = ?", (trip_id,))
            stored.extend(
                (trip_id, order, *row, anchor)
                for order, row in enumerate(repetitions.rows)
            )
        conn.executemany("INSERT INTO frequencies VALUES (?,?,?,?,?,?,?)", stored)
        conn.execute("DROP TABLE feed_trip_ids")
        if report is not None:
            report()

    @staticmethod
    def _take_feed_trip_ids(conn: sqlite3.Connection) -> None:
        """Note every trip id the feed itself uses.

        trips.txt's, and those of calls trips.txt doesn't list (kept, as
        every loader keeps them): a repetition's id must be none of them
        (see :meth:`_refuse_a_taken_id`). Separate statements, not
        executescript: that commits first, and the build must stay one
        transaction (see build). Dropped once frequencies.txt is stored.
        """
        conn.execute("CREATE TEMP TABLE feed_trip_ids (id TEXT PRIMARY KEY)")
        conn.execute(
            "INSERT INTO feed_trip_ids SELECT id FROM trips "
            "UNION SELECT trip_id FROM stop_times "
            "UNION SELECT trip_id FROM flex_stop_times"
        )

    @staticmethod
    def _refuse_a_taken_id(conn: sqlite3.Connection, repetitions: _Repetitions) -> None:
        """Refuse a repetition whose id the feed already uses for a trip.

        The two trips would share one id: one run read for the other, or
        the two merged. Only ids starting ``{trip_id}#`` can be one -- a
        range of the id index -- and each is a repetition's when its rows
        hold the start it names; the earliest such start is reported.
        """
        prefix = f"{repetitions.trip_id}#"
        taken = [
            secs
            for (trip_id,) in conn.execute(
                "SELECT id FROM feed_trip_ids WHERE id > ? AND id < ?",
                # Every id starting with the prefix sorts between it and
                # the prefix with its "#" made the next character, "$".
                (prefix, f"{repetitions.trip_id}$"),
            )
            if (named := _repetition_of(trip_id)) is not None
            and named[0] == repetitions.trip_id
            and repetitions.row_of(secs := named[1]) is not None
        ]
        if taken:
            rep_start = min(taken)
            raise _RefusedError(
                f"trip {repetition_trip_id(repetitions.trip_id, rep_start)!r} has "
                "the id of a repetition of frequency trip "
                f"{repetitions.trip_id!r} (starting at {rep_start}s)"
            )

    @staticmethod
    def _parse_frequency_spans(
        reader: csv.DictReader[str],
    ) -> dict[str, list[_FrequencyRow]]:
        """Parse frequencies rows into per-trip rows, in file order.

        Raises (via the ``_load_all`` wrapping into FeedParseError) on rows
        missing a start/end time or carrying a non-positive headway.
        """
        spans: dict[str, list[_FrequencyRow]] = {}
        for row in reader:
            trip_id = row["trip_id"]
            start_secs = parse_gtfs_time(row.get("start_time", ""))
            end_secs = parse_gtfs_time(row.get("end_time", ""))
            if start_secs is None or end_secs is None:
                raise _RefusedError(
                    f"frequencies row for trip {trip_id!r} lacks a start/end time"
                )
            headway_secs = _strict_int(row["headway_secs"], "headway_secs")
            if headway_secs <= 0:
                raise _RefusedError(
                    f"non-positive headway_secs for trip {trip_id!r}: {headway_secs}"
                )
            exact_times = _defaulted_int(row.get("exact_times"), 0)
            spans.setdefault(trip_id, []).append(
                _FrequencyRow(
                    start_secs,
                    end_secs,
                    headway_secs,
                    exact_times if exact_times in (0, 1) else None,
                )
            )
        return spans

    @classmethod
    def _load_calendar(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        """Load calendar.txt, which GTFS requires every weekday column of.

        A missing column states nothing about its weekday, so it fails the
        build rather than reading as no service that day; an empty cell
        in a present column does read as no service.
        """
        if reader.fieldnames is not None and (
            missing := [day for day in _WEEKDAY_COLUMNS if day not in reader.fieldnames]
        ):
            raise _RefusedError(f"calendar.txt has no {', '.join(missing)} column")
        rows: list[tuple[object, ...]] = []
        sql = "INSERT OR REPLACE INTO calendar VALUES (?,?,?,?,?,?,?,?,?,?)"
        for row in reader:
            rows.append(
                (
                    row["service_id"],
                    *(_strict_int(row[day] or "0", day) for day in _WEEKDAY_COLUMNS),
                    _canonical_date(row.get("start_date")),
                    _canonical_date(row.get("end_date")),
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_calendar_dates(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT INTO calendar_dates VALUES (?,?,?)"
        for row in reader:
            day = _canonical_date(row["date"])
            if day is None:
                # An exception on a date that does not parse can never apply:
                # skip it (it would match no service day anyway).
                continue
            rows.append(
                (
                    row["service_id"],
                    day,
                    _strict_int(row["exception_type"], "exception_type"),
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_feed_info(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        """Load feed_info.txt: a single-record file, so the FIRST data row wins.

        GTFS defines exactly one record; a producer shipping extras is an
        error the loader resolves by keeping row one and ignoring the rest
        (documented on :class:`~.models.FeedInfo`) -- each still read, so a
        malformed one fails the build as in every other file. Date cells
        stay raw text; the model boundary parses them leniently.
        """
        rows = iter(reader)
        for row in rows:
            conn.execute(
                "INSERT INTO feed_info VALUES (?,?,?,?,?,?,?,?)",
                (
                    row.get("feed_publisher_name") or None,
                    row.get("feed_publisher_url") or None,
                    row.get("feed_lang") or None,
                    row.get("feed_version") or None,
                    row.get("feed_start_date") or None,
                    row.get("feed_end_date") or None,
                    row.get("feed_contact_email") or None,
                    row.get("feed_contact_url") or None,
                ),
            )
            break
        for _ in rows:
            pass  # read, not stored: see above
        if report is not None:
            report()

    @staticmethod
    def _load_locations(conn: sqlite3.Connection, document: object) -> None:
        """Load locations.geojson, which "must contain a FeatureCollection".

        A file that is not one says nothing about any zone, so it fails the
        build as malformed JSON does. Within it, a Feature that cannot name
        a zone is skipped (see :func:`_location_row`). Ids "must be unique";
        where they are not -- once trimmed, as a CSV id is -- the last
        Feature with the id wins, as the last row does in stops.txt -- even
        one that names no valid zone, which then leaves none: the earlier
        Feature may be the one it replaced. A blank id is no id.
        """
        features = document.get("features") if isinstance(document, dict) else None
        if (
            not isinstance(document, dict)
            or document.get("type") != "FeatureCollection"
            or not isinstance(features, list)
        ):
            raise FeedParseError("locations.geojson is not a GeoJSON FeatureCollection")
        claims: dict[str, tuple[str, str | None, str | None, str] | None] = {}
        for feature in features:
            row = _location_row(feature)
            if row is not None:
                claims[row[0]] = row
            elif isinstance(feature, dict) and (
                location_id := _geojson_text(feature.get("id"))
            ):
                claims[location_id] = None
        conn.executemany(
            "INSERT INTO locations VALUES (?,?,?,?)",
            [row for row in claims.values() if row is not None],
        )

    @classmethod
    def _load_location_groups(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT OR REPLACE INTO location_groups VALUES (?,?)"
        for row in reader:
            if not (group_id := _cell(row, "location_group_id")):
                continue  # Required: a row without one names no group
            rows.append((group_id, row.get("location_group_name") or None))
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_location_group_stops(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        rows: list[tuple[object, ...]] = []
        sql = "INSERT INTO location_group_stops VALUES (?,?)"
        for row in reader:
            group_id = _cell(row, "location_group_id")
            stop_id = _cell(row, "stop_id")
            if not group_id or not stop_id:
                continue  # both Required: half a pair assigns nothing
            rows.append((group_id, stop_id))
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    @classmethod
    def _load_booking_rules(
        cls,
        conn: sqlite3.Connection,
        reader: csv.DictReader[str],
        report: Callable[[], None] | None = None,
    ) -> None:
        """Load booking_rules.txt: every cell as stated, descriptive (lenient).

        A prior-notice cell that can't be read -- unparseable, or a time
        past what a duration holds -- is stored NULL, like a blank one, and
        named in ``unreadable``: a value the file gives but this library
        can't read is unknown, never "not stated" (which would read as no
        limit).
        """
        rows: list[tuple[object, ...]] = []
        sql = f"INSERT OR REPLACE INTO booking_rules VALUES ({','.join('?' * 16)})"
        for row in reader:
            if not (rule_id := _cell(row, "booking_rule_id")):
                continue  # Required: a row without one is no rule
            notice: dict[str, int | None] = {}
            unreadable: list[str] = []
            for field, parse in _NOTICE_FIELDS:
                cell = row.get(field)
                value = parse(cell)
                if parse is _lenient_time and gtfs_time_offset(value) is None:
                    value = None  # past timedelta's range: not a usable time
                notice[field] = value
                if value is None and cell is not None and _trim(cell):
                    unreadable.append(field)
            rows.append(
                (
                    rule_id,
                    _lenient_int(row.get("booking_type")),
                    *notice.values(),
                    _cell(row, "prior_notice_service_id"),
                    row.get("message") or None,
                    row.get("pickup_message") or None,
                    row.get("drop_off_message") or None,
                    row.get("phone_number") or None,
                    row.get("info_url") or None,
                    row.get("booking_url") or None,
                    " ".join(unreadable) or None,
                )
            )
            if len(rows) >= _BATCH_SIZE:
                cls._batched_insert(conn, sql, rows)
                if report is not None:
                    report()
        cls._batched_insert(conn, sql, rows)
        if report is not None:
            report()

    # -- queries -----------------------------------------------------------

    def _query(self, sql: str, params: Sequence[object] = ()) -> list[tuple[Any, ...]]:
        """Run one read and return its rows: the one place a read meets SQLite.

        Each value must be of its column's declared type (see
        :data:`_COLUMN_TYPES`): one that is not is damage too, so every
        number a read computes with is a number.

        A cached index can be damaged after it was opened and checked (see
        :meth:`open_cached`), or in a cell the check can't judge: a page
        SQLite finds malformed, a file no longer a database at all, text
        that no longer decodes, or an error SQLite has no damage code for
        raised by a file that no longer checks out (a MemoryError too: a
        damaged length can ask for more than there is) -- the index's problem,
        not the caller's -- is FeedParseError in the library's words,
        raised outside the except block so nothing is chained. Every other
        error passes as SQLite raised it: a closed index's ProgrammingError
        stays the caller's misuse.
        """
        try:
            cursor = self._conn.execute(sql, params)
            rows = cursor.fetchall()
            names = [column[0] for column in cursor.description]
        except UnicodeDecodeError:
            pass  # text the build stored as UTF-8 no longer is
        except MemoryError:
            # SQLite's NOMEM: memory, or a damaged length asking for more.
            if self._intact(self._conn):
                raise
        except sqlite3.DatabaseError as err:
            if not _damaged(err) and not (
                _maybe_damaged(err) and not self._intact(self._conn)
            ):
                raise
        else:
            # Every value is of its column's declared type, or NULL: the
            # build stores nothing else, so another storage class -- text
            # in a seconds column, bytes anywhere -- is a damaged cell in a
            # well-formed page, which quick_check can't see.
            kinds = [_COLUMN_TYPES[name] for name in names]
            if not rows or all(
                set(map(type, column)) <= {kind, _NONE}
                for kind, column in zip(kinds, zip(*rows, strict=True), strict=True)
            ):
                return rows
        raise self._damage()

    def _damage(self) -> DamagedIndexError:
        """Return the error a damaged index (its file, or a value in it) raises."""
        return DamagedIndexError(
            f"The static index of dataset {self.dataset_id!r} is damaged: "
            "SQLite reports a malformed database; purge the cache to rebuild it"
        )

    def _decoded[T](self, decode: Callable[[Any], T], value: object) -> T:
        """Decode one value the index stored: the one place a read parses one.

        quick_check reads a file's structure, not its cells: a stored value
        can be damaged in a well-formed page -- JSON that no longer parses,
        a date that is no longer the canonical text the build wrote, a
        number turned into text. ``decode`` refuses what the build could
        not have stored; that is the index's FeedParseError, raised outside
        the except block so nothing is chained.
        """
        try:
            return decode(value)
        except _STORED_DAMAGE:
            pass
        raise self._damage()

    def _select(self, sql: str, params: Sequence[object]) -> list[tuple[Any, ...]]:
        """Run ``sql``, binding each :class:`_Ids` in ``params`` to its ``IN _IDS``.

        The one way an id list reaches SQL: SQLite caps the variables one
        statement binds (the connection's own limit: 32766 by default since
        3.32, 999 before), and a list can be any length. Each list (every
        ``IN _IDS`` a conjunct, in ``params`` order among the scalars) is
        bound in slices -- whole when it fits, shorter lists first -- the
        statement run once per combination of slices, and every
        combination's rows returned. The slices of a list are
        disjoint (its ids appear once), so each row the whole statement
        would return comes back exactly once -- for a statement whose rows
        are each decided by the row alone, or by a group no slice splits.
        An aggregate or LIMIT reaching across slices is combined by the
        caller (a count by :meth:`_at_least`). A list with no ids matches
        nothing, as ``IN ()`` does.
        """
        rows: list[tuple[Any, ...]] = []
        for text, bound in self._runs(sql, params):
            rows.extend(self._query(text, bound))
        return rows

    def _at_least(self, sql: str, params: Sequence[object], rows: int) -> bool:
        """Whether ``sql`` returns at least ``rows`` rows, over all its slices.

        Bound as :meth:`_select` binds it, and counted in SQLite: each
        slice's statement is asked for the last of the rows still wanted
        (OFFSET), which answers once one has it; one short of them, and
        not the last, has its rows counted (to those wanted at most), and
        the next is asked for the rest. So the count is the whole
        statement's, never one slice's. A slice short of the rows is read
        twice (probed, then counted), so all the slices read about twice
        ``rows`` at most; a statement bound whole reads them once.
        """
        wanted = rows
        runs = list(self._runs(sql, [*params, wanted]))
        for at, (text, bound) in enumerate(runs):
            bound[-1] = wanted - 1
            if self._query(f"{text} LIMIT 1 OFFSET ?", bound):
                return True
            if at < len(runs) - 1:
                bound[-1] = wanted
                [(counted,)] = self._query(
                    f"SELECT count(*) AS counted FROM ({text} LIMIT ?)", bound
                )
                wanted -= counted
        return False

    def _runs(
        self, sql: str, params: Sequence[object]
    ) -> Iterator[tuple[str, list[object]]]:
        """Yield the statements :meth:`_select` runs ``sql`` as, with their params.

        One per combination of the lists' slices; none when a list is empty.
        """
        lists = [param for param in params if isinstance(param, _Ids)]
        assert sql.count(_IDS) == len(lists)
        if any(not ids.values for ids in lists):
            return
        widths = self._slice_widths(params)
        for combination in itertools.product(
            *(
                [
                    ids.values[start : start + widths[at]]
                    for start in range(0, len(ids.values), widths[at])
                ]
                for at, ids in enumerate(lists)
            )
        ):
            text = sql
            for chunk in combination:
                text = text.replace(_IDS, f"({','.join('?' * len(chunk))})", 1)
            slices = iter(combination)
            bound: list[object] = []
            for param in params:
                if isinstance(param, _Ids):
                    bound.extend(next(slices))
                else:
                    bound.append(param)
            yield text, bound

    def _slice_widths(self, params: Sequence[object]) -> list[int]:
        """Return the width :meth:`_select` binds each :class:`_Ids` of ``params`` in.

        In ``params`` order; a list no wider than its width is bound whole.
        The connection's variable budget, less the scalars, is shared out
        shortest list first, each taking what it needs up to an even share
        of what is left, so a short list is never sliced to make room for a
        long one.
        """
        lists = [param for param in params if isinstance(param, _Ids)]
        budget = self._conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - (
            len(params) - len(lists)
        )
        widths = [0] * len(lists)
        for left, at in enumerate(
            sorted(range(len(lists)), key=lambda at: len(lists[at].values)), 1
        ):
            share = max(1, budget // (len(lists) - left + 1))
            widths[at] = min(len(lists[at].values), share)
            budget -= widths[at]
        return widths

    def stops(self) -> list[Stop]:
        """All stops (for pickers), by name then id, with parent inheritance.

        A stop whose ``wheelchair_boarding`` is 0 or empty "will inherit its
        wheelchair_boarding behavior from the parent station"; a stop with
        a parent "inherits the parent station's timezone instead of applying
        its own", and one without falls back to ``agency_timezone``. Both
        resolve through the parent's own resolved value, so a boarding area
        under a platform under a station reads the station's. A parent id
        naming no stop, or a ``parent_station`` cycle, ends the chain there.
        Every chain is resolved once, its answers kept for the stops below
        (see :func:`_chain_tops`): linear in the stops, however long their
        chains.
        """
        rows = self._query(
            "SELECT id, name, lat, lon, parent_station, location_type, "
            "stop_code, platform_code, wheelchair_boarding, "
            "description, url, zone_id, timezone "
            "FROM stops ORDER BY name, id"
        )
        by_id = {row[0]: row for row in rows}
        tops = _chain_tops(by_id)
        boardings = _resolved_boardings(by_id)
        return [
            Stop(
                id=row[0],
                name=row[1],
                latitude=row[2],
                longitude=row[3],
                parent_station=row[4],
                location_type=_enum_or_none(StopLocationType, row[5]),
                stop_code=row[6],
                platform_code=row[7],
                wheelchair_boarding=_enum_or_none(WheelchairAccess, boardings[row[0]]),
                description=row[9],
                url=row[10],
                zone_id=row[11],
                timezone=by_id[tops[row[0]]][12] or self.timezone_name,
            )
            for row in rows
        ]

    @staticmethod
    def _route_from_row(row: tuple[Any, ...]) -> Route:
        """One Route from a full-width routes row (shared by both queries)."""
        return Route(
            id=row[0],
            short_name=row[1],
            long_name=row[2],
            type=row[3],
            agency_id=row[4],
            color=row[5],
            text_color=row[6],
            url=row[7],
            description=row[8],
            sort_order=row[9],
        )

    def routes(self) -> list[Route]:
        """All routes (for pickers)."""
        return [
            self._route_from_row(row)
            for row in self._query(
                "SELECT id, short_name, long_name, type, "
                "agency_id, color, text_color, url, description, sort_order "
                "FROM routes ORDER BY id"
            )
        ]

    def feed_info(self) -> FeedInfo | None:
        """Return the feed_info.txt record, or None when the file was absent.

        A single record by definition (the loader keeps only the first
        data row); date columns parse leniently at this boundary, so a
        malformed feed_start_date surfaces as None rather than an error.
        """
        rows = self._query(
            "SELECT publisher_name, publisher_url, lang, version, "
            "start_date, end_date, contact_email, contact_url FROM feed_info "
            "LIMIT 1"
        )
        if not rows:
            return None
        [row] = rows
        return FeedInfo(
            publisher_name=row[0],
            publisher_url=row[1],
            lang=row[2],
            version=row[3],
            start_date=self._decoded(_stored_cell_date, row[4]),
            end_date=self._decoded(_stored_cell_date, row[5]),
            contact_email=row[6],
            contact_url=row[7],
        )

    def agencies(self) -> list[Agency]:
        """All agencies, in agency.txt order (route rows reference them)."""
        return [
            Agency(
                id=row[0],
                name=row[1],
                url=row[2],
                timezone=row[3],
                lang=row[4],
                phone=row[5],
                fare_url=row[6],
                email=row[7],
            )
            for row in self._query(
                "SELECT id, name, url, timezone, lang, phone, fare_url, email "
                "FROM agencies"
            )
        ]

    def flex_locations(self) -> list[FlexLocation]:
        """Every GTFS-Flex zone (locations.geojson), by id."""
        return [
            FlexLocation(
                id=row[0],
                name=row[1],
                description=row[2],
                polygons=self._decoded(_stored_polygons, row[3]),
            )
            for row in self._query(
                "SELECT id, name, description, polygons FROM locations ORDER BY id"
            )
        ]

    def location_groups(self) -> list[LocationGroup]:
        """Every GTFS-Flex stop group, by id; its stops in file order, once each.

        Built from location_groups.txt: a group only location_group_stops.txt
        names is not one (its ``location_group_id`` must reference a group).
        """
        members: dict[str, dict[str, None]] = {}
        for group_id, stop_id in self._query(
            "SELECT location_group_id, stop_id FROM location_group_stops ORDER BY rowid"
        ):
            members.setdefault(group_id, {})[stop_id] = None
        return [
            LocationGroup(
                id=group_id, name=name, stop_ids=tuple(members.get(group_id, ()))
            )
            for group_id, name in self._query(
                "SELECT id, name FROM location_groups ORDER BY id"
            )
        ]

    def booking_rules(self) -> list[BookingRule]:
        """Every GTFS-Flex booking rule, by id."""
        return [
            BookingRule(
                id=row[0],
                booking_type=_enum_or_none(BookingType, row[1]),
                prior_notice_duration_min=row[2],
                prior_notice_duration_max=row[3],
                prior_notice_last_day=row[4],
                prior_notice_last_time=self._decoded(_stored_offset, row[5]),
                prior_notice_start_day=row[6],
                prior_notice_start_time=self._decoded(_stored_offset, row[7]),
                prior_notice_service_id=row[8],
                message=row[9],
                pickup_message=row[10],
                drop_off_message=row[11],
                phone_number=row[12],
                info_url=row[13],
                booking_url=row[14],
                unreadable_fields=self._decoded(_stored_words, row[15]),
            )
            for row in self._query(
                "SELECT id, booking_type, prior_notice_duration_min, "
                "prior_notice_duration_max, prior_notice_last_day, "
                "prior_notice_last_secs, prior_notice_start_day, "
                "prior_notice_start_secs, prior_notice_service_id, message, "
                "pickup_message, drop_off_message, phone_number, info_url, "
                "booking_url, unreadable FROM booking_rules ORDER BY id"
            )
        ]

    def routes_by_id(self) -> dict[str, Route]:
        """Map of route_id to the full Route record.

        Supersedes building a per-attribute map off :meth:`routes`: the
        rows are materialized into Route objects either way, so handing
        back the whole record costs nothing over discarding all but one
        field.
        """
        return {route.id: route for route in self.routes()}

    def stops_by_id(self) -> dict[str, Stop]:
        """Map of stop_id to the full Stop record."""
        return {stop.id: stop for stop in self.stops()}

    def _frequency_trips_of(self, trip_ids: Iterable[str]) -> dict[str, _Repetitions]:
        """Return each of these trips that repeats, its rows read once.

        Only the feed's repeating trips are kept: any other id -- a realtime
        trip's, say -- is looked up in their set, never remembered.
        """
        if self._frequency_trip_ids is None:
            repeating = self._query("SELECT DISTINCT trip_id FROM frequencies")
            self._frequency_trip_ids = frozenset(trip_id for (trip_id,) in repeating)
        wanted = self._frequency_trip_ids.intersection(trip_ids)
        missing = _ids(wanted - self._frequency_trips.keys())
        if missing.values:
            rows: dict[str, list[tuple[int, _FrequencyRow, int]]] = {}
            for trip_id, order, start, end, headway, exact, anchor in self._select(
                "SELECT trip_id, row_order, start_secs, end_secs, headway_secs, "
                f"exact_times, anchor_secs FROM frequencies WHERE trip_id IN {_IDS}",
                [missing],
            ):
                rows.setdefault(trip_id, []).append(
                    (order, _FrequencyRow(start, end, headway, exact), anchor)
                )
            for trip_id, held in rows.items():
                held.sort(key=lambda row: row[0])
                self._frequency_trips[trip_id] = _Repetitions(
                    trip_id, held[0][2], tuple(row for _, row, _ in held)
                )
        return {trip_id: self._frequency_trips[trip_id] for trip_id in wanted}

    def _named_repetitions(
        self, trip_ids: Iterable[str]
    ) -> dict[str, tuple[_Repetitions, int, _FrequencyRow]]:
        """Resolve the repetition ids among ``trip_ids``: trip, start, row.

        An id names a repetition when its trip repeats at the start it
        names (see :func:`_repetition_of`); the build refuses a feed trip
        id equal to one, so no stored trip shares it.
        """
        named = {
            trip_id: parts
            for trip_id in trip_ids
            if (parts := _repetition_of(trip_id)) is not None
        }
        trips = self._frequency_trips_of(template for template, _ in named.values())
        found: dict[str, tuple[_Repetitions, int, _FrequencyRow]] = {}
        for trip_id, (template, secs) in named.items():
            repetitions = trips.get(template)
            if repetitions is not None and (row := repetitions.row_of(secs)):
                found[trip_id] = (repetitions, secs, row)
        return found

    def _per_trip[V](
        self, trip_ids: Sequence[str], read: Callable[[Iterable[str]], dict[str, V]]
    ) -> dict[str, V]:
        """Return ``read`` of each trip, a repetition answering as its trip does.

        ``read`` maps the stored trips among the ids it is given; a
        repetition reads its trip's row.
        """
        found = read(trip_ids)
        named = self._named_repetitions(trip_ids)
        if named:
            rows = read({repetitions.trip_id for repetitions, _, _ in named.values()})
            found.update(
                {
                    trip_id: rows[repetitions.trip_id]
                    for trip_id, (repetitions, _, _) in named.items()
                    if repetitions.trip_id in rows
                }
            )
        return found

    def routes_for_trips(self, trip_ids: list[str]) -> dict[str, str]:
        """Map trip_id -> route_id for the given trips."""
        return self._per_trip(
            trip_ids,
            lambda ids: dict(
                self._select(
                    f"SELECT id, route_id FROM trips WHERE id IN {_IDS}", [_ids(ids)]
                )
            ),
        )

    def trip_summaries(self, trip_ids: Sequence[str]) -> dict[str, TripSummary]:
        """Map each trip to its :class:`TripSummary`."""

        def read(ids: Iterable[str]) -> dict[str, TripSummary]:
            return {
                trip_id: TripSummary(
                    route_id,
                    headsign,
                    direction_id,
                    short,
                    _enum_or_none(WheelchairAccess, wheelchair),
                )
                for (
                    trip_id,
                    route_id,
                    headsign,
                    direction_id,
                    short,
                    wheelchair,
                ) in self._select(
                    "SELECT id, route_id, headsign, direction_id, short_name, "
                    f"wheelchair_accessible FROM trips WHERE id IN {_IDS}",
                    [_ids(ids)],
                )
            }

        return self._per_trip(trip_ids, read)

    def copied_run(
        self,
        source_trip_id: str,
        start_secs: int | None,
        service_date: date,
        copy_start_secs: int,
    ) -> TripInstanceCalls | None:
        """Return a trip's calls copied onto a day, starting at ``copy_start_secs``.

        GTFS-RT DUPLICATED: "Scheduled arrival and departure times for the
        duplicated trip are calculated based on the offset between the
        original trip departure_time and this field". The original is the
        run a TripDescriptor names -- a plain trip (``start_secs`` None or
        its own first departure) or one exact_times=1 repetition -- and
        every call keeps its offset from that trip's first departure. The
        copy runs whether or not the original's service runs that day. None
        for a trip naming no run, one with no timed call, or an
        exact_times=0 repetition: such trips "cannot be duplicated".
        """
        named = self._original_run(source_trip_id, start_secs)
        if named is None:
            return None
        trip_id, service_id, first = named
        try:
            day_start = self._service_day_start(service_date) + timedelta(
                seconds=copy_start_secs - first
            )
        except OverflowError:
            return None
        found = self._instance_calls_on(
            service_date, day_start, [trip_id], {service_id}
        )
        # The calls are placed from the moved instant; the run's day starts
        # where the copy's service day does.
        return (
            replace(found[0], day_start_utc=self._service_day_start(service_date))
            if found
            else None
        )

    def _original_run(
        self, source_trip_id: str, start_secs: int | None
    ) -> tuple[str, str, int] | None:
        """Return the run :meth:`copied_run` copies: (trip, service, first).

        A frequency trip names only its repetitions -- its own row has no
        calls -- and none of exact_times 0.
        """
        repetitions = self._frequency_trips_of([source_trip_id]).get(source_trip_id)
        if repetitions is None:
            trip_id = source_trip_id
            rows = self._query(
                "SELECT service_id, first_secs FROM trips WHERE id = ? "
                "AND first_secs IS NOT NULL",
                (source_trip_id,),
            )
            named = [
                (service_id, first)
                for service_id, first in rows
                if start_secs in (None, first)
            ]
        else:
            if start_secs is None:
                return None
            row = repetitions.row_of(start_secs)
            if row is None or row.exact_times == 0:
                return None
            trip_id = repetition_trip_id(source_trip_id, start_secs)
            first = self._repetition_first(repetitions, start_secs)
            named = [
                (service_id, first)
                for (service_id,) in self._query(
                    "SELECT service_id FROM trips WHERE id = ?", (source_trip_id,)
                )
            ]
        if not named:
            return None
        [(service_id, first)] = named
        return trip_id, service_id, first

    def _repetition_first(self, repetitions: _Repetitions, secs: int) -> int:
        """Return a repetition's first departure (see _store_first_departures)."""
        shift = secs - repetitions.anchor
        timed: list[tuple[int, int]] = []
        for arrival, departure in self._query(
            "SELECT arrival_secs, departure_secs FROM template_stop_times "
            "WHERE trip_id = ? ORDER BY stop_sequence",
            (repetitions.trip_id,),
        ):
            # A moved call keeps both times or neither (see _repeated_times).
            moved_arrival, moved_departure = _repeated_times(arrival, departure, shift)
            if moved_arrival is not None and moved_departure is not None:
                timed.append((moved_arrival, moved_departure))
        # The anchor call departs at the start itself, never before the day.
        assert timed
        return timed[0][0] if len(timed) == 1 else timed[0][1]

    def slot_runs[K: tuple[str, date | None, int | None]](
        self, keys: Iterable[K]
    ) -> dict[K, SlotRun]:
        """Resolve realtime references to exact_times=0 trips to their runs.

        Each key is ``(trip id, start_date, start_secs)``. GTFS-RT: such a
        trip's start_time "may be arbitrary, and is initially expected to be
        the first departure of the trip", so a run is the trip at that
        start. frequencies.txt gives it no schedule of its own, only
        headways: the run takes the place of the repetition whose slot holds
        its start -- from that repetition's start for one headway, but never
        past the trip's next repetition ("New headways may start at the
        exact time the previous headway ends", and an exact_times=1 one is
        a run of its own) -- and is that repetition's calls moved to its
        start (a call the repetition leaves untimed stays so). A key naming
        no such slot, or a day the trip's service does not run, names
        nothing here.
        """
        keys = [key for key in keys if key[1] is not None and key[2] is not None]
        trips = self._frequency_trips_of(source for source, _day, _secs in keys)
        taken: dict[K, tuple[int, int, str, date]] = {}
        for key in keys:
            source, day, secs = key
            assert day is not None and secs is not None
            repetitions = trips.get(source)
            start = None if repetitions is None else repetitions.slot_of(secs)
            if repetitions is None or start is None:
                continue
            row = repetitions.row_of(start)
            assert row is not None
            # Exact times: a run of its own, no slot.
            if row.exact_times == 0:
                end = repetitions.slot_end(start)
                taken[key] = (start, end, repetition_trip_id(source, start), day)
        runs = {
            (run.trip_id, run.service_date): run
            for run in self.instance_trip_calls(
                {(trip_id, day) for _start, _end, trip_id, day in taken.values()}
            )
        }
        found: dict[K, SlotRun] = {}
        for key, (start, end, trip_id, day) in taken.items():
            source, _day, secs = key
            assert secs is not None
            run = runs.get((trip_id, day))
            if run is None:
                continue  # the trip's service does not run that day
            shift = timedelta(seconds=secs - start)
            found[key] = SlotRun(
                start,
                replace(
                    run,
                    trip_id=repetition_trip_id(source, secs),
                    start_secs=secs,
                    calls=[
                        replace(
                            call,
                            arrival=_later(call.arrival, shift),
                            departure=_later(call.departure, shift),
                        )
                        for call in run.calls
                    ],
                ),
                end,
            )
        return found

    def slot_starts[K: tuple[str, date | None, int | None]](
        self, keys: Iterable[K]
    ) -> dict[K, int]:
        """Return the repetition each realtime reference to a repeating trip names.

        Each key is ``(trip id, start_date, start_secs)``; one naming a
        repetition of a frequency trip maps to that repetition's start
        (:meth:`_Repetitions.slot_of`), as every descriptor names it. Keys
        naming no repetition, or another trip's, are left out.
        """
        keys = [key for key in keys if key[2] is not None]
        trips = self._frequency_trips_of(source for source, _day, _secs in keys)
        found: dict[K, int] = {}
        for key in keys:
            source, _day, secs = key
            assert secs is not None
            repetitions = trips.get(source)
            if (
                repetitions is not None
                and (start := repetitions.slot_of(secs)) is not None
            ):
                found[key] = start
        return found

    def instance_trip_calls(
        self, instances: Iterable[tuple[str, date]]
    ) -> list[TripInstanceCalls]:
        """Complete call sequences of specific (concrete trip, service day) runs.

        Keyed on CONCRETE trip ids, so a frequency repetition resolves to
        its own run. A run whose trip's service doesn't operate that day
        doesn't exist and yields nothing. Unlike ``upcoming_departures``
        this filters by trip rather than by stop and does not window the
        calls: a modification's reference stop may be anywhere on the trip.
        """
        by_day: dict[date, set[str]] = {}
        for trip_id, service_date in instances:
            by_day.setdefault(service_date, set()).add(trip_id)
        found: list[TripInstanceCalls] = []
        for service_date in sorted(by_day):
            active = self.active_service_ids(service_date)
            try:
                day_start = self._service_day_start(service_date)
            except OverflowError:
                continue  # a day whose start can't be dated has no runs
            if active:
                found.extend(
                    self._instance_calls_on(
                        service_date,
                        day_start,
                        sorted(by_day[service_date]),
                        active,
                    )
                )
        return found

    def reference_calls(self, trip_ids: Iterable[str]) -> list[TripInstanceCalls]:
        """Each of these (concrete) trips' runs on one ordinary day, run or not.

        A trip's times are offsets from its day's start ("noon minus 12h"),
        so any day's calls are another's moved by the difference in day
        start: what a detour does to every run of a trip can be read from
        these once. The day's service is not asked about. A trip whose
        times reach past 9999-12-31 from that day is read on the earliest
        day instead; one they reach past it from there too has no run on
        any day, and yields none.
        """
        ids = sorted(set(trip_ids))
        found: list[TripInstanceCalls] = []
        for day in (_REFERENCE_DAY, _EARLIEST_REFERENCE_DAY):
            if not ids:
                break
            found.extend(
                self._instance_calls_on(day, self._service_day_start(day), ids, None)
            )
            read = {instance.trip_id for instance in found}
            ids = [trip_id for trip_id in ids if trip_id not in read]
        return found

    def trips_serving(
        self, source_trip_ids: Sequence[str], stop_ids: Sequence[str]
    ) -> set[str]:
        """Return the producer-facing trips (of those given) calling at a stop.

        A frequency trip calls where its repetitions do: where its
        template does.
        """
        return {
            source
            for calls in ("stop_times", "template_stop_times")
            for (source,) in self._select(
                f"SELECT DISTINCT t.id FROM trips t JOIN {calls} st "
                f"ON st.trip_id = t.id WHERE t.id IN {_IDS} AND st.stop_id IN {_IDS}",
                [_ids(source_trip_ids), _ids(stop_ids)],
            )
        }

    def run_days(
        self, instances: Iterable[tuple[str, date]]
    ) -> list[tuple[str, date, datetime]]:
        """Return the (concrete trip, day) runs that exist, with day starts.

        A run exists when its trip's service operates that day. Cheap: no calls
        are read, so a caller can build one run's calls and shift them to
        every other day (GTFS times are offsets from the day's start).
        """
        by_day: dict[date, set[str]] = {}
        for trip_id, service_date in instances:
            by_day.setdefault(service_date, set()).add(trip_id)
        trip_ids = sorted({trip for trips in by_day.values() for trip in trips})
        if not trip_ids:
            return []
        service_of: dict[str, str] = self._per_trip(
            trip_ids,
            lambda ids: dict(
                self._select(
                    f"SELECT id, service_id FROM trips WHERE id IN {_IDS}", [_ids(ids)]
                )
            ),
        )
        found: list[tuple[str, date, datetime]] = []
        for service_date in sorted(by_day):
            try:
                day_start = self._service_day_start(service_date)
            except OverflowError:
                continue  # a day whose start can't be dated has no runs
            active = self.active_service_ids(service_date)
            found.extend(
                (trip_id, service_date, day_start)
                for trip_id in sorted(by_day[service_date])
                if service_of.get(trip_id) in active
            )
        return found

    def run_day_index(self, days: Sequence[date]) -> RunDayIndex:
        """Return ``days`` (ascending) indexed to find where services run.

        Read once: the days by weekday, and which days' starts can be
        dated; each service's calendar and exceptions are read as it is
        asked about. See :class:`RunDayIndex`.
        """
        if any(later <= day for day, later in itertools.pairwise(days)):
            raise ValueError("run_day_index: days must ascend")
        texts = [_gtfs_date(day) for day in days]
        weekdays: list[tuple[list[int], list[str]]] = [([], []) for _ in range(7)]
        undated: set[int] = set()
        for position, day in enumerate(days):
            positions, on = weekdays[day.weekday()]
            positions.append(position)
            on.append(texts[position])
            try:
                self._service_day_start(day)
            except OverflowError:
                undated.add(position)  # a day whose start can't be dated has no runs
        return RunDayIndex(self, texts, weekdays, frozenset(undated))

    def _instance_calls_on(
        self,
        service_date: date,
        day_start_utc: datetime,
        trip_ids: list[str],
        active: set[str] | None,
    ) -> list[TripInstanceCalls]:
        """Return these trips' runs on one day: of ``active`` services (None: any)."""
        instances: list[TripInstanceCalls] = []
        sql = (
            "SELECT t.id, t.id, NULL AS start_secs, t.route_id, "
            "t.service_id, t.headsign, t.wheelchair_accessible, "
            "t.bikes_allowed, t.direction_id, t.short_name, t.block_id, "
            "st.stop_sequence, st.stop_id, st.arrival_secs, "
            "st.departure_secs, st.pickup_type, st.drop_off_type, "
            "st.timepoint, st.stop_headsign "
            "FROM {calls} st JOIN trips t ON t.id = st.trip_id "
            f"WHERE t.id IN {_IDS}"
        )
        serving: list[Any] = []
        if active is not None:
            sql += f" AND t.service_id IN {_IDS}"
            serving.append(_ids(active))
        rows = self._select(sql.format(calls="stop_times"), [_ids(trip_ids), *serving])
        named = self._named_repetitions(trip_ids)
        templates: dict[str, list[Any]] = {}
        for row in self._select(
            sql.format(calls="template_stop_times"),
            [
                _ids(repetitions.trip_id for repetitions, _, _ in named.values()),
                *serving,
            ],
        ):
            templates.setdefault(row[0], []).append(row)
        for trip_id, (repetitions, secs, frequency) in named.items():
            shift = secs - repetitions.anchor
            rows.extend(
                (
                    trip_id,
                    row[1],
                    secs,
                    *row[3:13],
                    *_repeated_times(row[13], row[14], shift),
                    row[15],
                    row[16],
                    _repeated_timepoint(row[17], frequency.exact_times),
                    row[18],
                )
                for row in templates.get(repetitions.trip_id, ())
            )
        # By trip, then stop_sequence (unique within a trip): Python orders
        # str as SQLite's BINARY collation does.
        rows.sort(key=lambda row: (row[0], row[11]))
        by_trip: dict[str, list[Any]] = {}
        for row in rows:
            by_trip.setdefault(row[0], []).append(row)
        on_demand = self._on_demand_calls(list(by_trip))
        for trip_id, trip_rows in by_trip.items():
            head = trip_rows[0]
            try:
                fixed = [
                    TripCall(
                        stop_sequence=row[11],
                        stop_id=row[12],
                        arrival=(
                            day_start_utc + timedelta(seconds=row[13])
                            if row[13] is not None
                            else None
                        ),
                        departure=(
                            day_start_utc + timedelta(seconds=row[14])
                            if row[14] is not None
                            else None
                        ),
                        pickup_type=_enum_or_none(PickupDropOffType, row[15]),
                        drop_off_type=_enum_or_none(PickupDropOffType, row[16]),
                        timepoint_exact=_timepoint_exact(row[17]),
                        stop_headsign=row[18],
                    )
                    for row in trip_rows
                ]
            except OverflowError:
                continue  # a call past the end of datetime: no run to date
            # Fixed and Flex calls never share a stop_sequence (the build
            # refuses a repeat), so the merge is one order.
            calls = sorted(
                [*fixed, *on_demand.get(trip_id, ())],
                key=lambda call: call.stop_sequence,
            )
            instances.append(
                TripInstanceCalls(
                    trip_id=trip_id,
                    source_trip_id=head[1],
                    start_secs=head[2],
                    service_date=service_date,
                    day_start_utc=day_start_utc,
                    route_id=head[3],
                    service_id=head[4],
                    headsign=head[5],
                    wheelchair_accessible=_enum_or_none(WheelchairAccess, head[6]),
                    bikes_allowed=_enum_or_none(BikesAllowed, head[7]),
                    direction_id=head[8],
                    trip_short_name=head[9],
                    block_id=head[10],
                    calls=calls,
                )
            )
        return instances

    def _on_demand_calls(self, trip_ids: list[str]) -> dict[str, list[TripCall]]:
        """Return each trip's GTFS-Flex calls, untimed, by stop_sequence."""
        found: dict[str, list[TripCall]] = {}
        sql = (
            "SELECT trip_id, stop_sequence, "
            "COALESCE(stop_id, location_id, location_group_id) AS stop_id, "
            "pickup_type, drop_off_type, stop_headsign FROM {calls} "
            f"WHERE trip_id IN {_IDS}"
        )
        rows = self._select(sql.format(calls="flex_stop_times"), [_ids(trip_ids)])
        named = self._named_repetitions(trip_ids)
        templates: dict[str, list[Any]] = {}
        for row in self._select(
            sql.format(calls="template_flex_stop_times"),
            [_ids(repetitions.trip_id for repetitions, _, _ in named.values())],
        ):
            templates.setdefault(row[0], []).append(row)
        for trip_id, (repetitions, _secs, _row) in named.items():
            rows.extend(
                (trip_id, *row[1:]) for row in templates.get(repetitions.trip_id, ())
            )
        for row in sorted(rows, key=lambda row: (row[0], row[1])):
            found.setdefault(row[0], []).append(
                TripCall(
                    stop_sequence=row[1],
                    stop_id=row[2],
                    arrival=None,
                    departure=None,
                    pickup_type=_enum_or_none(PickupDropOffType, row[3]),
                    drop_off_type=_enum_or_none(PickupDropOffType, row[4]),
                    timepoint_exact=None,
                    stop_headsign=row[5],
                    on_demand=True,
                )
            )
        return found

    def on_demand_rows(
        self,
        location_ids: Sequence[str],
        location_group_ids: Sequence[str],
        stop_ids: Sequence[str],
    ) -> list[OnDemandRow]:
        """Return the GTFS-Flex calls serving any of these places.

        A zone by ``location_id``, a stop group by ``location_group_id``, a
        stop's window by ``stop_id``; each row once, even one naming two of
        them (which the spec forbids, and the row keeps as stated). A
        frequency trip's call is one row too, its windows the template's,
        carrying its trip's repetitions -- the index's own, read once and
        reused by every query (see :meth:`_frequency_trips_of`): the rows
        read are the feed's, never one per repetition.
        """
        found: dict[tuple[str, int], OnDemandRow] = {}
        sql = (
            "SELECT f.rowid, f.trip_id, t.route_id, t.service_id, "
            "t.headsign, f.stop_headsign, f.stop_sequence, "
            "f.start_window_secs, f.end_window_secs, f.location_id, "
            "f.location_group_id, f.stop_id, f.pickup_type, "
            "f.drop_off_type, f.pickup_booking_rule_id, "
            "f.drop_off_booking_rule_id, t.wheelchair_accessible, "
            "t.exact_times "
            "FROM {calls} f JOIN trips t ON t.id = f.trip_id "
            "WHERE f.{column} IN " + _IDS
        )
        for column, ids in (
            ("location_id", location_ids),
            ("location_group_id", location_group_ids),
            ("stop_id", stop_ids),
        ):
            for rowid, *row, exact_times in self._select(
                sql.format(calls="flex_stop_times", column=column), [_ids(ids)]
            ):
                # A frequencies.txt trip the loader could not repeat
                # (exactness unknown): its windows are the template's, no
                # run's.
                if exact_times is None:
                    row[6:8] = None, None
                found["flex_stop_times", rowid] = self._on_demand_row(row, exact_times)
            templates = self._select(
                sql.format(calls="template_flex_stop_times", column=column),
                [_ids(ids)],
            )
            trips = self._frequency_trips_of(row[1] for row in templates)
            for rowid, trip_id, *row, _exact_times in templates:
                repetitions = trips[trip_id]
                found["template_flex_stop_times", rowid] = self._on_demand_row(
                    [trip_id, *row], repetitions.exact_times
                )._replace(repetitions=repetitions)
        return list(found.values())

    @staticmethod
    def _on_demand_row(row: Sequence[Any], exact_times: int | None) -> OnDemandRow:
        """Return one Flex call as an OnDemandRow (see on_demand_rows)."""
        (
            trip_id,
            route_id,
            service_id,
            headsign,
            stop_headsign,
            stop_sequence,
            start_window,
            end_window,
            location_id,
            location_group_id,
            stop_id,
            pickup_type,
            drop_off_type,
            pickup_rule,
            drop_off_rule,
            wheelchair,
        ) = row
        return OnDemandRow(
            trip_id=trip_id,
            route_id=route_id,
            service_id=service_id,
            headsign=headsign,
            stop_headsign=stop_headsign,
            stop_sequence=stop_sequence,
            start_window_secs=start_window,
            end_window_secs=end_window,
            location_id=location_id,
            location_group_id=location_group_id,
            stop_id=stop_id,
            pickup_type=_enum_or_none(PickupDropOffType, pickup_type),
            drop_off_type=_enum_or_none(PickupDropOffType, drop_off_type),
            pickup_booking_rule_id=pickup_rule,
            drop_off_booking_rule_id=drop_off_rule,
            wheelchair_accessible=_enum_or_none(WheelchairAccess, wheelchair),
            exact_times=None if exact_times is None else exact_times == 1,
        )

    def on_demand_windows(
        self,
        calls: Sequence[DatableCall],
        start: datetime,
        end: datetime | None,
        limit: int | None,
    ) -> list[DatedCall]:
        """Date each call's window on the service days it runs, in order.

        On service date D a call's window spans its offsets from D's start
        (:meth:`_service_day_start`, so DST days measure from noon minus 12
        hours). It is kept when the call's service runs on D and the window
        overlaps ``[start, end]``, both ends inclusive (``end`` None: no
        upper bound) -- the same bounds a departure board keeps. Returned in
        ``(window_start, trip id, stop_sequence)`` order, cut to ``limit``.

        A frequency trip's call is dated on each repetition (see
        :class:`_Repetitions`): its windows move with the repetition's
        start, and one moved before its day starts is never dated.

        Each call walks its days forward, from the first whose window can
        reach ``start`` to the last its service can run, and the walks are
        merged by window start, so an open-ended query stops at its
        ``limit``-th window (see :class:`_OnDemandDating`). Each kept window
        carries its booking rules placed on it (see
        :func:`._booking.booking_window`). A window whose start or end lies
        beyond ``datetime`` (garbage times) is never dated.
        """
        if limit == 0:
            return []
        return _OnDemandDating(self, calls, start, end).dated(limit)

    def _load_patterns(self, service_ids: Iterable[str]) -> None:
        """Read the calendar of each service not read yet (see _patterns).

        Each service's calendar.txt row and calendar_dates exceptions: the
        days it can run on, less the REMOVED ones (which win over an ADDED
        one, as in :meth:`active_service_ids`) -- a superset of its active
        days, which :meth:`_next_service_day` jumps between. Only the
        services a query dates are read, in slices, and kept per service
        (the index never changes): a query over a handful of on-demand
        services never holds a large calendar_dates.txt, though one over
        thousands holds theirs.
        """
        missing = _ids(set(service_ids) - self._patterns.keys())
        if missing.values:
            patterns: dict[str, _ServicePattern | None] = dict.fromkeys(missing.values)
            for service_id, *days, raw_start, raw_end in self._select(
                f"SELECT service_id, {', '.join(_WEEKDAY_COLUMNS)}, start_date, "
                f"end_date FROM calendar WHERE service_id IN {_IDS}",
                [missing],
            ):
                lo = self._decoded(_stored_date, raw_start)
                hi = self._decoded(_stored_date, raw_end)
                weekdays = tuple(day == 1 for day in days)
                if lo is not None and hi is not None and lo <= hi and any(weekdays):
                    patterns[service_id] = _ServicePattern(
                        (weekdays, lo, hi), [], set()
                    )
            for service_id, raw, kind in self._select(
                "SELECT service_id, date, exception_type FROM calendar_dates "
                f"WHERE service_id IN {_IDS} AND exception_type IN (?, ?)",
                [missing, _EXCEPTION_SERVICE_ADDED, _EXCEPTION_SERVICE_REMOVED],
            ):
                if (day := self._decoded(_stored_date, raw)) is None:
                    continue
                pattern = patterns[service_id]
                if pattern is None:
                    pattern = patterns[service_id] = _ServicePattern(None, [], set())
                if kind == _EXCEPTION_SERVICE_ADDED:
                    pattern.added.append(day)
                else:
                    pattern.removed.add(day)
            for pattern in patterns.values():
                if pattern is not None:
                    pattern.added.sort()
            self._patterns.update(patterns)

    def _next_service_day(
        self, service_id: str, day: date, *, backward: bool = False
    ) -> date | None:
        """Return the first day on or after ``day`` the service runs; or before.

        The nearer of its calendar.txt weekdays within range (a week at
        most to look through) and its next ADDED date, skipping REMOVED
        dates; None if neither is left. ``backward``: the last day on or
        before ``day``. Either way a gap between runs is jumped, never
        walked day by day: the work is a week of weekdays plus one step
        per REMOVED date the feed lists.
        """
        self._load_patterns([service_id])
        pattern = self._patterns[service_id]
        if pattern is None:
            return None
        step = timedelta(days=-1 if backward else 1)
        end = date.min if backward else date.max
        candidate = self._next_possible_day(pattern, day, backward=backward)
        while candidate is not None and candidate in pattern.removed:
            if candidate == end:
                return None
            candidate = self._next_possible_day(
                pattern, candidate + step, backward=backward
            )
        return candidate

    @staticmethod
    def _next_possible_day(
        pattern: _ServicePattern, day: date, *, backward: bool = False
    ) -> date | None:
        """Return the nearer of the next weekday in range and next ADDED date.

        ``backward``: the nearer of the previous ones, on or before ``day``.
        """
        best: date | None = None
        if pattern.weekly is not None:
            weekdays, lo, hi = pattern.weekly
            step = timedelta(days=-1 if backward else 1)
            end = date.min if backward else date.max
            candidate = min(day, hi) if backward else max(day, lo)
            for _ in range(7):
                if not lo <= candidate <= hi:
                    break
                if weekdays[candidate.weekday()]:
                    best = candidate
                    break
                if candidate == end:
                    break
                candidate += step
        if backward:
            index = bisect.bisect_right(pattern.added, day) - 1
            if index >= 0 and (best is None or pattern.added[index] > best):
                best = pattern.added[index]
        else:
            index = bisect.bisect_left(pattern.added, day)
            if index < len(pattern.added) and (
                best is None or pattern.added[index] < best
            ):
                best = pattern.added[index]
        return best

    def _first_day_reaching(self, at: datetime, secs: int) -> date | None:
        """Return the first service day D with D's start + ``secs`` >= ``at``.

        None when ``at`` less ``secs`` precedes the dated range, so no day
        can be placed by arithmetic: the caller starts at the service's
        first day and skips windows ending before ``at``. Day starts only
        increase, so it is the day after the one ``at - secs`` falls in,
        unless that day starts exactly then. Past the range's last instant
        the day is placed from that instant instead: an earlier day, whose
        windows ending before ``at`` the caller skips alike.
        """
        try:
            point = at - timedelta(seconds=secs)
        except OverflowError:
            return None
        if point < _EARLIEST_INSTANT:
            return None
        point = min(point, _LATEST_INSTANT - timedelta(microseconds=1))
        day = self._service_day_of(point)
        if self._service_day_start(day) == point:
            return day
        return day + timedelta(days=1)

    def frequency_templates(
        self, trip_ids: Iterable[str]
    ) -> dict[str, FrequencyTemplate]:
        """Return each of these trips that repeats, as arithmetic.

        Nothing is listed: a caller resolving every repetition of a trip
        (a detour naming no start, say) asks one range at a time.
        """
        trips = self._frequency_trips_of(trip_ids)
        if not trips:
            return {}
        times: dict[str, set[int]] = {trip_id: set() for trip_id in trips}
        for trip_id, arrival, departure in self._select(
            "SELECT trip_id, arrival_secs, departure_secs FROM template_stop_times "
            f"WHERE trip_id IN {_IDS}",
            [_ids(trips)],
        ):
            times[trip_id].update(t for t in (arrival, departure) if t is not None)
        return {
            trip_id: FrequencyTemplate(repetitions, tuple(sorted(times[trip_id])))
            for trip_id, repetitions in trips.items()
        }

    def _call_rows(self, sql: str, params: Sequence[object]) -> set[tuple[Any, ...]]:
        """Return a query's distinct rows over stored and template calls.

        ``sql`` reads ``{calls}`` at stops, by ``{index}`` (see _AT_STOPS):
        every repetition makes each of its template's calls, so where a
        frequency trip calls -- not when -- is where its template does.
        """
        return {
            row
            for calls in ("stop_times", "template_stop_times")
            for row in self._select(
                sql.format(calls=calls, index=self._AT_STOPS[calls]), params
            )
        }

    def routes_serving(self, stop_id: str) -> list[Route]:
        """Routes with at least one scheduled stop_time at the stop."""
        rows = self._call_rows(
            "SELECT DISTINCT r.id, r.short_name, r.long_name, r.type, "
            "r.agency_id, r.color, r.text_color, r.url, "
            "r.description, r.sort_order "
            "FROM {calls} st INDEXED BY {index} "
            "JOIN trips t ON t.id = st.trip_id "
            "JOIN routes r ON r.id = t.route_id "
            "WHERE st.stop_id = ?",
            (stop_id,),
        )
        return [
            self._route_from_row(row) for row in sorted(rows, key=lambda row: row[0])
        ]

    def route_ids_serving_stops(self, stop_ids: Sequence[str]) -> list[str]:
        """Return the ids of routes with a scheduled stop_time at the stops, sorted.

        Ids only: the handle takes the routes from its snapshot.
        """
        rows = self._call_rows(
            "SELECT DISTINCT r.id FROM {calls} st INDEXED BY {index} "
            "JOIN trips t ON t.id = st.trip_id "
            "JOIN routes r ON r.id = t.route_id "
            f"WHERE st.stop_id IN {_IDS}",
            [_ids(stop_ids)],
        )
        return sorted(route_id for (route_id,) in rows)

    def route_calls(
        self,
        *,
        stop_ids: Sequence[str] | None,
        route_ids: Sequence[str] | None,
    ) -> set[tuple[str | None, str, int | None]]:
        """Return the distinct (stop_id, route_id, direction_id) of scheduled calls.

        With ``stop_ids``, each call at one of them, by its trip's route and
        ``direction_id`` (None for a trip without one); with ``route_ids``
        too, of those routes only. Without ``stop_ids``, every trip of the
        routes, with stop_id None: the routes run anywhere. One of the two
        must be given.
        """
        if stop_ids is None:
            assert route_ids is not None
            return {
                (None, route_id, direction_id)
                for route_id, direction_id in self._select(
                    "SELECT DISTINCT route_id, direction_id FROM trips "
                    f"WHERE route_id IN {_IDS}",
                    [_ids(route_ids)],
                )
            }
        sql = (
            "SELECT DISTINCT st.stop_id, t.route_id, t.direction_id "
            "FROM {calls} st INDEXED BY {index} JOIN trips t ON t.id = st.trip_id "
            f"WHERE st.stop_id IN {_IDS}"
        )
        params = [_ids(stop_ids)]
        if route_ids is not None:
            sql += f" AND t.route_id IN {_IDS}"
            params.append(_ids(route_ids))
        return self._call_rows(sql, params)

    def headsigns_serving(self, stop_id: str, route_id: str | None = None) -> list[str]:
        """Distinct headsigns shown at a stop, optionally narrowed to one route.

        The headsign at a stop is its stop_headsign where the stop_time row
        sets one -- it "overrides the default trips.trip_headsign" -- and the
        trip's headsign otherwise: the same value the headsign filters
        match, so picker options and filterable values always agree.
        """
        return self.headsigns_serving_stops(
            [stop_id], None if route_id is None else [route_id]
        )

    def headsigns_serving_stops(
        self, stop_ids: Sequence[str], route_ids: Sequence[str] | None = None
    ) -> list[str]:
        """Distinct headsigns shown at any of the stops, sorted.

        The headsign of :meth:`headsigns_serving` (the stop_time's
        stop_headsign, else its trip's), narrowed to the routes in
        ``route_ids`` when given.
        """
        sql = (
            f"SELECT DISTINCT {_HEADSIGN_SQL} AS headsign "
            "FROM {calls} st INDEXED BY {index} "
            "JOIN trips t ON t.id = st.trip_id "
            f"WHERE st.stop_id IN {_IDS} AND {_HEADSIGN_SQL} IS NOT NULL"
        )
        params = [_ids(stop_ids)]
        if route_ids is not None:
            sql += f" AND t.route_id IN {_IDS}"
            params.append(_ids(route_ids))
        return sorted(headsign for (headsign,) in self._call_rows(sql, params))

    def active_service_ids(self, service_date: date) -> set[str]:
        """Service IDs active on the given local service date."""
        [active] = self._active_on([service_date])
        return active

    def _active_on(self, days: Sequence[date]) -> list[set[str]]:
        """Return the services active on each of ``days`` (ascending, distinct).

        A calendar row's service runs on the days of its weekdays within
        its range; an ADDED exception adds a day, a REMOVED one takes it
        away. The calendar rows in force on the days are read in two
        statements, not one a day: those in force from the first day to
        the last, each added to every day of its weekdays whole, then the
        others, each placed on its days by bisection; the exceptions on the
        days in one. So the days cost about the calendar's rows plus the
        days, never the one times the other.
        """
        active: list[set[str]] = [set() for _ in days]
        if not days:
            return active
        texts = [_gtfs_date(day) for day in days]
        weekdays: list[tuple[list[int], list[str]]] = [([], []) for _ in range(7)]
        for position, day in enumerate(days):
            positions, on = weekdays[day.weekday()]
            positions.append(position)
            on.append(texts[position])
        # Only the weekdays the days fall on are read.
        present = [weekday for weekday in range(7) if weekdays[weekday][0]]
        flags = ", ".join(_WEEKDAY_COLUMNS[weekday] for weekday in present)
        running = " OR ".join(f"{_WEEKDAY_COLUMNS[weekday]} = 1" for weekday in present)
        first, last = texts[0], texts[-1]
        # Most rows are in force from the first day to the last: each added
        # to every day of its weekdays whole.
        rows = self._query(
            f"SELECT service_id, {flags} FROM calendar WHERE ({running}) "
            "AND start_date <= ? AND end_date >= ?",
            (first, last),
        )
        for at, weekday in enumerate(present, 1):
            whole = [row[0] for row in rows if row[at] == 1]
            for position in weekdays[weekday][0]:
                active[position].update(whole)
        # The others, each placed on its weekdays' days in its range: none
        # when there is one day.
        if len(days) > 1:
            for service_id, start, end, *runs in self._query(
                f"SELECT service_id, start_date, end_date, {flags} FROM calendar "
                f"WHERE ({running}) AND start_date <= ? AND end_date >= ? "
                "AND (start_date > ? OR end_date < ?)",
                (last, first, first, last),
            ):
                for weekday, flag in zip(present, runs, strict=True):
                    if flag == 1:
                        positions, on = weekdays[weekday]
                        for at in range(
                            bisect.bisect_left(on, start), bisect.bisect_right(on, end)
                        ):
                            active[positions[at]].add(service_id)
        return self._with_exceptions(active, texts)

    def _with_exceptions(
        self, active: list[set[str]], texts: list[str]
    ) -> list[set[str]]:
        """Return ``active`` (each day's calendar services) with its exceptions.

        The days are ``texts`` (as GTFS writes them), their exceptions read
        at once.
        """
        # Each date's additions and removals, gathered a date and type at
        # a time, not a row at a time.
        rows = self._select(
            "SELECT date, service_id, exception_type FROM calendar_dates "
            f"WHERE date IN {_IDS}",
            [_Ids(tuple(texts))],
        )
        by_change = operator.itemgetter(0, 2)
        rows.sort(key=by_change)
        changes = {
            change: set(map(operator.itemgetter(1), group))
            for change, group in itertools.groupby(rows, by_change)
        }
        for position, text in enumerate(texts):
            # All additions, then all removals, so a service with BOTH
            # exception types for the same date resolves the same way
            # regardless of which row the source CSV happened to list
            # first. GTFS doesn't define a tiebreak for this producer error,
            # so "removed wins" is the conservative choice (never show a
            # trip that might not run).
            active[position] |= changes.get((text, _EXCEPTION_SERVICE_ADDED), set())
            active[position] -= changes.get((text, _EXCEPTION_SERVICE_REMOVED), set())
        return active

    def _first_service_date(self) -> date | None:
        """Return the first day any service can run; None for no services.

        From ``calendar`` rows that can run at all and ``calendar_dates``
        ADDED dates: a lower bound, like :meth:`_service_last_dates`'s upper
        one. Computed once; the index never changes.
        """
        if not self._first_date_known:
            weekday_any = " OR ".join(f"{day} = 1" for day in _WEEKDAY_COLUMNS)
            rows = self._query(
                "SELECT start_date FROM calendar "
                f"WHERE ({weekday_any}) AND start_date <= end_date "
                "UNION ALL SELECT MIN(date) FROM calendar_dates "
                "WHERE exception_type = ?",
                (_EXCEPTION_SERVICE_ADDED,),
            )
            dates = [d for (raw,) in rows if (d := self._decoded(_stored_date, raw))]
            self._first_date = min(dates, default=None)
            self._first_date_known = True
        return self._first_date

    def _reach_profile(self) -> _Reach:
        """Return how far departures reach past their day (see _Reach).

        The window scans select rows by departure time, so departures alone
        decide which days they read -- an arrival, however late, never puts
        a row in a window. Most departures fall within a few days of their
        service day; those bound the day scan's look-back. Later ones
        (multi-week trips, or garbage like 30000000:00:00) would drag every
        scan back years, so they are listed separately and placed row by
        row -- a repetition's as one of its row's progression, however
        many it holds. Computed once.
        """
        if self._reach is None:
            [(normal,)] = self._query(
                "SELECT MAX(departure_secs) AS departure_secs FROM stop_times "
                "WHERE departure_secs < ?",
                (_LONG_REACH,),
            )
            normal = normal or 0
            long = self._query(
                "SELECT DISTINCT departure_secs FROM stop_times "
                "WHERE departure_secs >= ? ORDER BY departure_secs",
                (_LONG_REACH,),
            )
            runs: list[tuple[int, int, int]] = []
            templates = self._query(
                "SELECT trip_id, departure_secs, arrival_secs FROM template_stop_times "
                "WHERE departure_secs IS NOT NULL"
            )
            trips = self._frequency_trips_of(row[0] for row in templates)
            for trip_id, departure, arrival in templates:
                repetitions = trips[trip_id]
                # Each row's progression in each piece (see _time_pieces): a
                # start two rows share counts twice, which bounds alike.
                for first, last, offset in _time_pieces(
                    departure, arrival, repetitions.anchor
                ):
                    for row in repetitions.rows:
                        short = row.latest_by(
                            _LONG_REACH - 1 - offset
                            if last is None
                            else min(last, _LONG_REACH - 1 - offset)
                        )
                        if short is not None and short >= first:
                            normal = max(normal, short + offset)
                        lowest = row.earliest_from(max(first, _LONG_REACH - offset))
                        highest = row.latest_by(last)
                        if (
                            lowest is not None
                            and highest is not None
                            and lowest <= highest
                        ):
                            runs.append(
                                (lowest + offset, highest + offset, row.headway)
                            )
            self._reach = _Reach(normal, tuple(row[0] for row in long), tuple(runs))
        return self._reach

    def _reaches(self, service_date: date, secs: int, at: datetime) -> bool:
        """Whether a run on ``service_date`` can still be under way at ``at``."""
        try:
            return self._service_day_start(service_date) + timedelta(seconds=secs) >= at
        except OverflowError:
            # Past the end of datetime it reaches anything; before its start
            # (a year-1 day east of UTC) no run can be dated at all.
            return service_date.year > 1

    def _first_reaching_day(
        self, lower: date, upper: date, secs: int, at: datetime
    ) -> date | None:
        """Return the first day in [lower, upper] whose runs reach ``at``.

        Day starts only increase, so the days that reach are a suffix:
        binary search, O(log days) whatever the stop times hold.
        """
        if lower > upper or not self._reaches(upper, secs, at):
            return None
        low, high = 0, (upper - lower).days
        while low < high:
            middle = (low + high) // 2
            if self._reaches(lower + timedelta(days=middle), secs, at):
                high = middle
            else:
                low = middle + 1
        return lower + timedelta(days=low)

    def _long_reach_days(
        self, window_start: datetime, window_end: datetime, before: date
    ) -> set[date]:
        """Days before ``before`` that a long-reaching departure can put in the window.

        A row ``secs`` past its day lands in the window exactly when its
        day starts within [window_start - secs, window_end - secs]: a
        handful of days per distinct value (the window filter itself stays
        exact), never a scan of every day back. A repetitions' progression
        (see :meth:`_reach_profile`) a day apart or closer lands from one
        range of days, its values' together; a sparser one value by value,
        of those that can land from a day the feed runs before ``before``.
        """
        first = self._first_service_date()
        days: set[date] = set()
        if first is None:
            return days
        spans = [(secs, secs) for secs in self._reach_profile().long]
        last_day = max(self._service_last_dates().values(), default=first)
        # The values that can land in the window from a day in [first,
        # min(before, last_day)]: a day starts within a day of its date's
        # UTC midnight, so two days of margin keep every one.
        earliest_start = datetime.combine(first, time(), tzinfo=UTC)
        latest_start = datetime.combine(min(before, last_day), time(), tzinfo=UTC)
        margin = 2 * _ONE_DAY
        lowest = (window_start - latest_start).total_seconds() - margin
        highest = (window_end - earliest_start).total_seconds() + margin
        for low, high, step in self._reach_profile().long_runs:
            if step <= _ONE_DAY:
                spans.append((low, high))
                continue
            skip = max(0, math.ceil((lowest - low) / step))
            stop = min(high, math.floor(highest))
            spans.extend(
                (secs, secs) for secs in range(low + skip * step, stop + 1, step)
            )
        # No day after the feed's last runs: the walk ends there however far
        # past it the window lies.
        until = before if before <= last_day else last_day + timedelta(days=1)
        for low, high in spans:
            self._add_landing_days(
                days, (window_start, window_end), (low, high), first, until
            )
        return days

    def _add_landing_days(
        self,
        days: set[date],
        window: tuple[datetime, datetime],
        secs: tuple[int, int],
        first: date,
        before: date,
    ) -> None:
        """Add the days before ``before`` a departure in ``secs`` lands from.

        A departure ``low``..``high`` seconds past its day lands in
        ``window`` from a day starting in [window start - high, window end
        - low].
        """
        window_start, window_end = window
        low, high = secs
        try:
            latest = (window_end - timedelta(seconds=low)).astimezone(self._tz).date()
        except OverflowError:
            return  # its day would start before datetime: no such run
        try:
            earliest = (
                (window_start - timedelta(seconds=high)).astimezone(self._tz).date()
            )
        except OverflowError:
            earliest = first
        # A day can start the evening before its date (spring-forward:
        # 23:00 the previous local date), hours after its local midnight
        # (fall-back: 01:00, 02:00 in Troll), or at the NEXT date's
        # midnight (a skipped date, like Apia's 2011-12-30) -- hence a
        # day of margin on both sides.
        day = max(first, earliest - timedelta(days=1)) if earliest > first else first
        last = latest + timedelta(days=1)
        # ``day < before``, never ``before - 1``: before may be 0001-01-01.
        while day < before and day <= last:
            days.add(day)
            day += timedelta(days=1)

    def _scan_start(self, window_start: datetime, local_today: date) -> date:
        """Return the earliest service day whose runs can reach ``window_start``.

        A run on day D reaches D's start plus its latest stop time; with the
        normal reach (see :meth:`_reach_profile`) that is exact in any zone
        -- a two-hour DST jump, a skipped day -- by binary search, never
        before the feed's first service day: a window opening before the
        feed starts scans from that day, not from the window's own date.
        Long-reaching rows are placed separately (:meth:`_long_reach_days`).
        The search alone is exact -- on a fall-back night too, where an
        instant's local date precedes the start of its own service day.
        """
        first = self._first_service_date()
        if first is None:
            return local_today
        if local_today <= first:
            return first  # no earlier day has a service to run
        normal = self._reach_profile().normal
        reaching = self._first_reaching_day(first, local_today, normal, window_start)
        return reaching or local_today

    def _scan_end(self, end_local: date) -> date:
        """Return the last service day a window ending on ``end_local`` reads.

        One day after the window's local end date (enclosure margin for DST
        edge instants), never past the feed's last service day: a window
        reaching centuries beyond the feed reads only the feed's days.
        """
        scan_end = end_local + timedelta(days=1)
        last = max(self._service_last_dates().values(), default=None)
        return scan_end if last is None else min(scan_end, last)

    def _service_last_dates(self) -> dict[str, date]:
        """Map each service id to the last service date it can be active on.

        From ``calendar`` rows that can run at all (some weekday set, start
        not after end) and from ``calendar_dates`` ADDED dates, the later
        winning. Removals can only shorten service, so they are ignored:
        this is an upper bound. Computed once; the index never changes.
        """
        if self._last_dates is not None:
            return self._last_dates
        weekday_any = " OR ".join(f"{day} = 1" for day in _WEEKDAY_COLUMNS)
        last: dict[str, date] = {}
        rows = self._query(
            "SELECT service_id, end_date FROM calendar "
            f"WHERE ({weekday_any}) AND start_date <= end_date "
            "UNION ALL SELECT service_id, MAX(date) FROM calendar_dates "
            "WHERE exception_type = ? GROUP BY service_id",
            (_EXCEPTION_SERVICE_ADDED,),
        )
        for service_id, raw in rows:
            parsed = self._decoded(_stored_date, raw)
            if parsed is not None and (
                service_id not in last or parsed > last[service_id]
            ):
                last[service_id] = parsed
        self._last_dates = last
        return last

    def last_service_dates(self, service_ids: Iterable[str]) -> dict[str, date]:
        """Return the last date each of these services can run on, where any.

        An upper bound, as :meth:`_service_last_dates` reads it.
        """
        last = self._service_last_dates()
        return {
            service_id: last[service_id]
            for service_id in service_ids
            if service_id in last
        }

    def _ceiling_from(self, rows: Iterable[tuple[str, int]]) -> datetime | None:
        """Latest instant across (service id, latest stop-time secs) rows."""
        last_dates = self._service_last_dates()
        best: datetime | None = None
        for service_id, max_secs in rows:
            last = last_dates.get(service_id)
            if last is None or max_secs is None:
                continue
            try:
                day_start = self._service_day_start(last)
            except OverflowError:
                if last.year == 1:
                    continue  # its day would start before datetime: no runs
                instant = _LATEST_INSTANT
            else:
                try:
                    instant = day_start + timedelta(seconds=max_secs)
                except OverflowError:
                    instant = _LATEST_INSTANT
            best = instant if best is None else max(best, instant)
        return None if best is None else min(best, _LATEST_INSTANT)

    def departures_ceiling(
        self,
        stop_ids: list[str],
        route_ids: list[str] | None = None,
        headsigns: list[str] | None = None,
    ) -> datetime | None:
        """Latest instant a departure matching these filters can fall at.

        Considers only the services that actually have a timed departure at
        ``stop_ids`` passing the route/headsign filters, each up to the last
        day it can run. None means no such departure can ever occur, so an
        open-ended query over these filters has nothing to scan for. Far
        tighter than the feed's own end: a filter matching nothing ends at
        once, and a seasonal route ends with its season.

        An upper bound, not an exact last departure: calendar removals and
        a date range that never falls on one of its weekdays are ignored.
        The one costly case is a filter matched only by a placeholder
        service running to a far year with almost no active days, which
        scans day by day to its end -- rare enough to accept.
        """
        where = f"WHERE st.stop_id IN {_IDS} AND st.departure_secs IS NOT NULL"
        params: list[object] = [_ids(stop_ids)]
        if route_ids is not None:
            where += f" AND t.route_id IN {_IDS}"
            params.append(_ids(route_ids))
        if headsigns is not None:
            where += f" AND {_HEADSIGN_SQL} IN {_IDS}"
            params.append(_ids(headsigns))
        # A service's group may span slices: _ceiling_from keeps the latest.
        rows = self._select(
            "SELECT t.service_id, MAX(st.departure_secs) AS departure_secs "
            f"FROM stop_times st INDEXED BY {self._AT_STOPS['stop_times']} "
            f"JOIN trips t ON t.id = st.trip_id {where} "
            "GROUP BY t.service_id",
            params,
        )
        # A template call's latest departure is its last repetition's that
        # times it.
        templates = self._select(
            "SELECT t.service_id, st.trip_id, st.departure_secs, st.arrival_secs "
            "FROM template_stop_times st "
            f"INDEXED BY {self._AT_STOPS['template_stop_times']} "
            f"JOIN trips t ON t.id = st.trip_id {where}",
            params,
        )
        trips = self._frequency_trips_of(row[1] for row in templates)
        for service_id, trip_id, departure, arrival in templates:
            repetitions = trips[trip_id]
            pieces = _time_pieces(departure, arrival, repetitions.anchor)
            rows.extend(
                (service_id, secs)
                for secs, _ in _landing_extremes(repetitions, pieces, None)
            )
        return self._ceiling_from(rows)

    def journeys_ceiling(
        self, origin_stop_id: str, destination_stop_id: str
    ) -> datetime | None:
        """Latest origin departure of any journey from origin to destination.

        The :meth:`departures_ceiling` of the stop pair, under the same
        candidate predicate as :meth:`upcoming_trips` (right direction, both
        ends timed). None means no journey between them can ever occur.
        """
        rows = self._query(
            "SELECT t.service_id, MAX(o.departure_secs) AS departure_secs "
            f"{self._pair_candidates(self._AT_STOPS['stop_times'])} "
            "GROUP BY t.service_id",
            (origin_stop_id, destination_stop_id),
        )
        for journey in self._template_journeys(
            origin_stop_id, destination_stop_id, None
        ):
            rows.extend(
                (journey.service_id, secs)
                for secs, _ in _landing_extremes(
                    journey.repetitions, journey.departures, journey.floor
                )
            )
        return self._ceiling_from(rows)

    def rt_instances[K: tuple[str, date | None, int | None]](
        self, keys: Iterable[K]
    ) -> list[tuple[tuple[str, date], K]]:
        """Resolve matched TripUpdate keys to the concrete runs they address.

        Each key is ``(source trip id, start_date, start_secs or None)``.
        Its trip resolves the way the merge matches rows: a plain trip only
        by a key without start_secs, a frequency repetition only by its own
        start; the key addresses that day's run if the trip's service runs
        that day. A key without a date addresses nothing (matching gives
        every reference that names a run its date first). Returns
        ``((concrete trip id, service date), key)`` pairs.
        """
        keys = [key for key in keys if key[1] is not None]
        if not keys:
            return []
        sources = _ids(source for source, _day, _secs in keys)
        # Only trips with calls: a frequency trip's own row has none (its
        # calls are a template), and a run with no calls is not a run any
        # row could come from.
        service_of: dict[str, str] = dict(
            self._select(
                f"SELECT id, service_id FROM trips t WHERE id IN {_IDS} "
                "AND EXISTS (SELECT 1 FROM stop_times st WHERE st.trip_id = t.id)",
                [sources],
            )
        )
        by_identity: dict[tuple[str, int | None], str] = {
            (trip_id, None): trip_id for trip_id in service_of
        }
        trips = self._frequency_trips_of(sources.values)
        for template, service_id in self._select(
            f"SELECT id, service_id FROM trips WHERE id IN {_IDS}", [_ids(trips)]
        ):
            for source, _day, secs in keys:
                if (
                    source == template
                    and secs is not None
                    and trips[template].row_of(secs) is not None
                ):
                    trip_id = repetition_trip_id(template, secs)
                    by_identity[template, secs] = trip_id
                    service_of[trip_id] = service_id
        active: dict[date, set[str]] = {}
        found: list[tuple[tuple[str, date], K]] = []
        for key in keys:
            source, day, secs = key
            concrete = by_identity.get((source, secs))
            if concrete is None or day is None:
                continue
            if day not in active:
                active[day] = self.active_service_ids(day)
            if service_of[concrete] in active[day]:
                found.append(((concrete, day), key))
        return found

    def alternative_trip_ids(
        self, refs: Iterable[tuple[str, int, date, int]]
    ) -> dict[tuple[str, int, date, int], str]:
        """Resolve trip_id-less TripDescriptors to the one trip each names.

        GTFS-RT's alternative trip matching: a trip that is not frequency
        based "may also be uniquely identified by" ``(route_id,
        direction_id, start_time, start_date)``, "as long as the
        combination of ids provided resolves to a unique trip".
        ``start_time`` is the trip's scheduled first departure (see
        :meth:`plain_trip_starts`) and its service must run on
        ``start_date``. A ref matching no trip, or several, names none; a
        trip with no direction_id matches no direction. Frequency
        repetitions are not candidates (the alternative applies to trips
        "which are not frequency based"), so one leaving at the same time
        does not make a plain trip ambiguous.
        """
        active: dict[date, set[str]] = {}
        found: dict[tuple[str, int, date, int], str] = {}
        for ref in sorted(set(refs)):
            route_id, direction_id, day, secs = ref
            # A frequency trip's own row has no first departure.
            candidates = self._query(
                "SELECT id, service_id FROM trips WHERE route_id = ? "
                "AND direction_id = ? AND first_secs = ?",
                (route_id, direction_id, secs),
            )
            if day not in active:
                active[day] = self.active_service_ids(day)
            running = [
                trip_id
                for trip_id, service_id in candidates
                if service_id in active[day]
            ]
            if len(running) == 1:
                found[ref] = running[0]
        return found

    def current_service_dates(
        self, trip_ids: Sequence[str], now: datetime
    ) -> dict[str, date]:
        """Map each trip to the service day of the run a date-less update means.

        GTFS-RT's TripDescriptor: a ``trip_id`` alone identifies a trip's
        run, but ``start_date`` is required for a trip lasting more than 24
        hours, and ``start_date`` with ``start_time`` for a frequencies.txt
        trip. So a date-less key for a frequency repetition, or for a trip
        lasting more than a day from its first departure to its last
        arrival, names no run -- nor does one whose last arrival precedes
        its first departure (GTFS requires times not to decrease).

        For any other trip it means, among its runs on service days up to
        today -- the service day ``now`` falls in, which on a spring-forward
        eve is already the next date from 23:00 local (see
        :meth:`_service_day_of`) -- the run under way at ``now``, else the
        run nearest in time: to its first departure if still to come, from
        its last arrival if ended. A morning update reaches the afternoon's
        run, not yesterday's; a run running late keeps its updates past
        midnight.
        Two runs equally near -- two under way at once -- collide (the spec
        requires ``start_date`` there): no run. A later day's run is never
        meant. Nothing but the feed's own time decides it, so one snapshot
        binds each update to one run whatever a query asks. A run lasts
        from its first departure to its last arrival, over the whole trip,
        not just the stops a query asked about; a run whose day starts
        before datetime can hold is no run (as in the window scans).

        A ``now`` outside the range service days can be dated in (a
        garbage but representable feed timestamp) has no current run.
        """
        if not trip_ids or not _EARLIEST_INSTANT <= now < _LATEST_INSTANT:
            return {}
        # A frequency repetition needs its start_time: no run here.
        named = self._named_repetitions(trip_ids)
        trips = self._trip_spans(
            [trip_id for trip_id in trip_ids if trip_id not in named]
        )
        today = self._service_day_of(now)
        first_dates = self._service_first_dates()
        last_dates = self._service_last_dates()
        current: dict[str, date] = {}
        for trip_id, service_id, start_secs, end_secs in trips:
            if start_secs is None or end_secs is None:
                continue  # untimed
            if end_secs - start_secs > _ONE_DAY:
                continue  # longer than a day: start_date required
            if end_secs < start_secs:
                continue  # arriving before it departs: times that name no run
            # Only the days its own service runs: the search jumps between
            # them (see _nearest_run), never across a gap day by day.
            lower, upper = first_dates.get(service_id), last_dates.get(service_id)
            if lower is None or upper is None:
                continue
            day = self._nearest_run(
                _RunQuery(service_id, start_secs, end_secs, now),
                lower,
                min(upper, today),
            )
            if day is not None:
                current[trip_id] = day
        return current

    def plain_trip_starts(self, trip_ids: Iterable[str]) -> dict[str, int]:
        """Map each plain (non-frequency) trip to its start time, in seconds.

        GTFS-RT: a non-frequency trip's ``start_time``, if given, "should
        either be omitted or be equal to the value in the GTFS feed" -- its
        first departure (see :meth:`_trip_spans`). A realtime key naming
        that value addresses the trip exactly as one naming none. Frequency
        trips (whose own rows have no first departure: their calls are a
        template), their repetitions, and trips with no timed call are
        left out.
        """
        return dict(
            self._select(
                f"SELECT id, first_secs FROM trips WHERE id IN {_IDS} "
                "AND first_secs IS NOT NULL",
                [_ids(trip_ids)],
            )
        )

    def _trip_spans(
        self, trip_ids: Sequence[str]
    ) -> list[tuple[str, str, int | None, int | None]]:
        """Return (trip, service, first, last) per stored trip.

        A trip lasts from its first departure to its last arrival: the first
        and last TIMED calls by stop_sequence, a departure standing in for a
        missing arrival and vice versa (GTFS-RT reads a trip's start as its
        first departure). A trip of one call lasts that call's own dwell,
        arrival to departure. No timed call: first and last are None.
        """
        ids = _ids(trip_ids)
        trips = self._select(
            f"SELECT id, service_id FROM trips WHERE id IN {_IDS}", [ids]
        )
        calls: dict[str, list[tuple[int, int, int]]] = {}
        for trip_id, sequence, arrival, departure in self._select(
            "SELECT trip_id, stop_sequence, arrival_secs, departure_secs "
            f"FROM stop_times WHERE trip_id IN {_IDS} "
            "AND (arrival_secs IS NOT NULL OR departure_secs IS NOT NULL)",
            [ids],
        ):
            arrives = arrival if arrival is not None else departure
            departs = departure if departure is not None else arrival
            calls.setdefault(trip_id, []).append((sequence, arrives, departs))
        spans: list[tuple[str, str, int | None, int | None]] = []
        for trip_id, service_id in trips:
            rows = calls.get(trip_id)
            if not rows:
                spans.append((trip_id, service_id, None, None))
                continue
            # Sequences never repeat within a trip (the build refuses it).
            _, first_arrives, first_departs = min(rows)
            _, last_arrives, last_departs = max(rows)
            if len(rows) == 1:  # one call: its own dwell, arrival to departure
                start, end = first_arrives, last_departs
            else:
                start, end = first_departs, last_arrives
            spans.append((trip_id, service_id, start, end))
        return spans

    def _nearest_run(self, query: _RunQuery, lower: date, upper: date) -> date | None:
        """Return the day of the run nearest ``query.now`` in [lower, upper].

        Under way is distance zero; otherwise the gap to a run's first
        departure (to come) or from its last arrival (ended). Two equally
        near: None.
        """
        service_id, start_secs, end_secs, now = query

        def running(
            first: date, last: date, most: int, *, backward: bool = False
        ) -> list[date]:
            """Up to ``most`` days in [first, last] the service runs on.

            From ``first`` on, or from ``last`` back: jumping between the
            service's own days (see :meth:`_next_service_day`), so a gap of
            millennia between two runs costs nothing.
            """
            found: list[date] = []
            step = timedelta(days=-1 if backward else 1)
            day = self._next_service_day(
                service_id, last if backward else first, backward=backward
            )
            while day is not None and first <= day <= last and len(found) < most:
                found.append(day)
                if day == (first if backward else last):
                    break  # the range's end; date.min or date.max too
                day = self._next_service_day(service_id, day + step, backward=backward)
            return found

        if lower > upper:
            return None
        # Day starts only increase, so the days whose run hasn't started by
        # ``now`` are a suffix (binary search); nothing is ever subtracted
        # from a date before it, so year 1 is safe.
        to_come = self._first_reaching_day(
            lower, upper, start_secs, now + timedelta(microseconds=1)
        )
        started: list[date] = []
        if to_come is None or to_come > lower:
            last_started = upper if to_come is None else to_come - timedelta(days=1)
            # The latest started run is the nearest of those (later runs end
            # later).
            started = running(lower, last_started, 1, backward=True)
            latest = started[0] if started else None
            run = self._run_span(latest, start_secs, end_secs) if latest else None
            if latest is not None and run is not None and latest > lower:
                # An earlier run can only tie with it if it ends no earlier:
                # under way too, or ended at the same instant (two dates
                # sharing one start, a skipped date). Those days are a suffix
                # ending just before it -- never a walk across a long gap.
                before = latest - timedelta(days=1)
                tie_from = self._first_reaching_day(
                    lower, before, end_secs, min(now, run[1])
                )
                if tie_from is not None:
                    started += running(tie_from, before, 1, backward=True)
        # Two runs to come can tie too: two dates sharing one start.
        coming = running(to_come, upper, 2) if to_come is not None else []
        distances: list[tuple[timedelta, date]] = []
        for day in started:
            if (span := self._run_span(day, start_secs, end_secs)) is not None:
                distances.append((max(now - span[1], timedelta(0)), day))
        for day in coming:
            if (span := self._run_span(day, start_secs, end_secs)) is not None:
                distances.append((span[0] - now, day))
        distances.sort()
        if distances and (len(distances) == 1 or distances[0][0] < distances[1][0]):
            return distances[0][1]
        return None

    def _run_span(
        self, day: date, start_secs: int, end_secs: int
    ) -> tuple[datetime, datetime] | None:
        """Return a run's first and last stop instants; None if undatable."""
        try:
            day_start = self._service_day_start(day)
            return (
                day_start + timedelta(seconds=start_secs),
                day_start + timedelta(seconds=end_secs),
            )
        except OverflowError:
            return None

    def _service_first_dates(self) -> dict[str, date]:
        """Map each service id to the first service date it can be active on.

        The mirror of :meth:`_service_last_dates`: from ``calendar`` rows that
        can run at all and ``calendar_dates`` ADDED dates, the earlier
        winning -- a lower bound. Computed once; the index never changes.
        """
        if self._first_dates is not None:
            return self._first_dates
        weekday_any = " OR ".join(f"{day} = 1" for day in _WEEKDAY_COLUMNS)
        first: dict[str, date] = {}
        rows = self._query(
            "SELECT service_id, start_date FROM calendar "
            f"WHERE ({weekday_any}) AND start_date <= end_date "
            "UNION ALL SELECT service_id, MIN(date) FROM calendar_dates "
            "WHERE exception_type = ? GROUP BY service_id",
            (_EXCEPTION_SERVICE_ADDED,),
        )
        for service_id, raw in rows:
            parsed = self._decoded(_stored_date, raw)
            if parsed is not None and (
                service_id not in first or parsed < first[service_id]
            ):
                first[service_id] = parsed
        self._first_dates = first
        return first

    def _service_day_of(self, at: datetime) -> date:
        """Return the service day ``at`` falls in: the latest day started by then.

        Not always ``at``'s local date: a day starts at noon minus 12
        ELAPSED hours, so a spring-forward day starts at 23:00 the evening
        before (22:00 in Troll), and a fall-back day only at 01:00 (02:00
        in Troll). Day starts never decrease, and every day starts within
        a day of its local midnight, so the answer is the local date or
        one of its neighbours. ``at`` must lie in [``_EARLIEST_INSTANT``,
        ``_LATEST_INSTANT``), where all three days' starts can be dated.
        """
        local = at.astimezone(self._tz).date()
        for day in (local + timedelta(days=1), local):
            if self._service_day_start(day) <= at:
                return day
        return local - timedelta(days=1)

    def _service_day_start(self, service_date: date) -> datetime:
        """Start instant of a GTFS service day: local noon minus 12 hours, UTC.

        GTFS measures times from "noon minus 12h" of the service day --
        "effectively midnight except for days on which daylight savings
        time changes occur". Twelve ELAPSED hours: subtracted in UTC, since
        Python's aware-datetime arithmetic in the local zone is wall-clock
        and would land on local midnight, an hour off on DST days. Raises
        OverflowError for a day whose start can't be represented.
        """
        noon = datetime.combine(service_date, time(12, 0), tzinfo=self._tz)
        return noon.astimezone(UTC) - timedelta(hours=12)

    def _service_day_windows(
        self, now_utc: datetime, lookahead: timedelta, grace: timedelta
    ) -> Iterator[_BoardDay]:
        """Yield each service day the window reads (see :class:`_BoardDay`).

        The window runs from ``now_utc - grace`` to ``now_utc + lookahead``.
        Shared by ``upcoming_departures`` and ``upcoming_trips`` so the
        DST-safe day-window arithmetic exists exactly once. Scans every
        service day that could contribute: from the first whose runs reach
        the window (see :meth:`_scan_start`; times past 24:00:00 are still
        upcoming), plus the few earlier days a long-reaching stop time lands
        from (:meth:`_long_reach_days`), through one day AFTER the window's
        local end date (:meth:`_scan_end`) -- all within the feed's first
        and last service days, however far the window reaches past them.
        The days are only placed here; the calls are read once for them
        all (see :meth:`_departures_in`), so a spare day costs no read,
        while silently narrower bounds cost dropped departures
        (hypothesis-found bug, 2026-07-31: the old hardcoded local_today
        +/- 1 day tuple ignored `lookahead` entirely).
        """
        # In UTC: two aware datetimes sharing a tzinfo (a caller's instant
        # in the feed's own zone, and the local day starts) would otherwise
        # subtract and compare by wall clock, an hour off across DST.
        now = now_utc.astimezone(UTC)
        window_start = now - grace
        # Clamped so a window reaching the end of datetime (an explicit far
        # end, or a calendar running "forever") never overflows date math.
        window_end = now + min(lookahead, _LATEST_INSTANT - now)
        if self._first_service_date() is None:
            return  # no service can run on any day
        local_today = window_start.astimezone(self._tz).date()
        end_local = window_end.astimezone(self._tz).date()
        scan_start = self._scan_start(window_start, local_today)
        scan_end = self._scan_end(end_local)
        days = [
            scan_start + timedelta(days=offset)
            for offset in range((scan_end - scan_start).days + 1)
        ]
        # Plus the few earlier days a long-reaching stop time can land from.
        days[:0] = sorted(self._long_reach_days(window_start, window_end, scan_start))
        for service_date, active in zip(days, self._active_on(days), strict=True):
            if not active:
                continue
            try:
                # Already UTC: GTFS times are elapsed seconds from it.
                day_start_utc = self._service_day_start(service_date)
            except OverflowError:
                continue  # a day whose start can't be dated has no runs
            window_lo = (window_start - day_start_utc).total_seconds()
            window_hi = (window_end - day_start_utc).total_seconds()
            if window_hi < 0:
                continue
            yield _BoardDay(service_date, day_start_utc, active, window_lo, window_hi)

    def upcoming_departures(
        self,
        stop_ids: list[str],
        route_ids: list[str] | None,
        now_utc: datetime,
        lookahead: timedelta,
        per_stop_limit: int | None = None,
        *,
        grace: timedelta = timedelta(0),
        headsigns: list[str] | None = None,
        skip: Mapping[tuple[str, date], Sequence[tuple[int, int]]] | None = None,
    ) -> list[ScheduledDeparture]:
        """Scheduled departures at the given stops within the query window.

        The window runs from ``now_utc - grace`` through ``now_utc +
        lookahead`` (the handle layer defaults ``grace`` to one hour);
        ``grace`` lets callers that overlay realtime
        predictions keep rows whose scheduled time has passed but whose
        vehicle may still be coming. Considers every service day whose
        runs can reach the window (see :meth:`_service_day_windows`), so
        past-midnight trips (>24:00:00 times) surface on the correct clock
        day and long lookaheads are never truncated.
        Results are sorted by departure and, when ``per_stop_limit`` is
        given, truncated to that many rows per stop.

        Frequency-based trips (frequencies.txt) surface as one row per
        repetition, under synthetic ``{trip_id}#{start_secs}`` trip ids
        (see ``_load_frequencies``), made for the window alone; the bare
        template trip id never appears. ``route_ids``/``headsigns`` (the
        headsign at the stop) narrow the rows; None means no narrowing, an empty list
        matches nothing. ``skip`` leaves out, per (frequency trip, service
        day), the repetitions starting in its ranges (seconds after the
        day's start, inclusive) -- solved around, not read and dropped, so
        a skipped range costs nothing however many repetitions it holds.
        """
        results = self._departures_in(
            list(self._service_day_windows(now_utc, lookahead, grace)),
            stop_ids=stop_ids,
            route_ids=route_ids,
            headsigns=headsigns,
            skip=skip,
        )
        # Total sort key: departure alone ties frequently (same-minute
        # departures across trips/stops); trip_id/stop_id/stop_sequence
        # break ties (a loop trip can call at a stop twice at one instant)
        # so repeated identical queries never flap between orderings: the
        # rows come in the order of whichever plan read them (see
        # _seeks_by_service), which the SQL never fixes.
        results.sort(
            key=lambda dep: (dep.departure, dep.trip_id, dep.stop_id, dep.stop_sequence)
        )
        if per_stop_limit is None:
            return results
        limited: list[ScheduledDeparture] = []
        per_stop_counts: dict[str, int] = {}
        for dep in results:
            count = per_stop_counts.get(dep.stop_id, 0)
            if count < per_stop_limit:
                limited.append(dep)
                per_stop_counts[dep.stop_id] = count + 1
        return limited

    def _service_keys(
        self, services: Iterable[str], *, templates: bool = False
    ) -> _Ids[int]:
        """Return the keys of ``services`` (see the services table), as a list.

        Each call carries its trip's service by key, so a list of keys
        finds the calls of those services. With ``templates``, only the
        services some template call has: a frequency trip's, which a feed
        may have none of. A service no trip has has no key, and no call.
        The keys are read once.
        """
        if self._service_key_of is None:
            self._service_key_of = dict(
                self._query("SELECT service_id, service_key FROM services")
            )
            self._template_services = frozenset(
                service_id
                for (service_id,) in self._query(
                    "SELECT service_id FROM services WHERE service_key IN "
                    "(SELECT service_key FROM template_stop_times)"
                )
            )
        if templates:
            services = self._template_services.intersection(services)
        keys: set[int | None] = set(map(self._service_key_of.get, services))
        keys.discard(None)
        return _Ids(tuple(sorted(cast("set[int]", keys))))

    @staticmethod
    def _departure_sql(
        stop_ids: Sequence[str],
        route_ids: Sequence[str] | None,
        headsigns: Sequence[str] | None,
        services: _Ids[int] | None,
    ) -> tuple[str, list[object]]:
        """Return a board's call query and its params.

        ``{calls}`` is its table, ``{index}`` the index it reads them by,
        and ``{service_key}`` its calls' service key column as the plan
        reads by it (see :func:`_keyed`).

        The timed calls at ``stop_ids`` of trips of ``services`` (their
        keys: see :meth:`_service_keys`; None: any) passing the board's
        filters; a caller adds what narrows them further.
        """
        sql = (
            "SELECT st.trip_id, t.route_id, t.service_id, t.headsign, st.stop_id, "
            "st.stop_sequence, "
            "st.arrival_secs, st.departure_secs, t.id, NULL AS start_secs, "
            "t.wheelchair_accessible, t.bikes_allowed, t.direction_id, "
            "st.pickup_type, st.drop_off_type, st.timepoint, st.stop_headsign, "
            "t.short_name, t.block_id "
            "FROM {calls} st INDEXED BY {index} JOIN trips t ON t.id = st.trip_id "
            f"WHERE st.stop_id IN {_IDS} AND st.departure_secs IS NOT NULL"
        )
        params: list[object] = [_ids(stop_ids)]
        if services is not None:
            sql += f" AND {{service_key}} IN {_IDS}"
            params.append(services)
        if route_ids is not None:
            sql += f" AND t.route_id IN {_IDS}"
            params.append(_ids(route_ids))
        if headsigns is not None:
            sql += f" AND {_HEADSIGN_SQL} IN {_IDS}"
            params.append(_ids(headsigns))
        return sql, params

    # The index a read of the calls at stops seeks each service's by, the
    # one it scans each stop's by (see _seeks_by_service), and the one a
    # read of given trips' calls reads by: each read names its own, so no
    # other index's column (a stop's departures) draws the planner away.
    _BY_SERVICE: Mapping[str, str] = {
        "stop_times": "ix_stop_times_stop_service",
        "template_stop_times": "ix_template_stop_times_stop_service",
    }
    _BY_STOP: Mapping[str, str] = {
        "stop_times": "ix_stop_times_stop_departure",
        "template_stop_times": "ix_template_stop_times_stop_service",
    }
    _BY_TRIP: Mapping[str, str] = {
        "stop_times": "ix_stop_times_trip_sequence",
        "template_stop_times": "ix_template_stop_times_trip",
    }
    # The index a read of every call at stops, whatever its time, reads
    # by, named so the planner never picks between them by the feed's
    # shape. Neither wins on every feed: each row read fetches its trip from
    # the table, so the faster index is the one whose order matches the
    # file's. A feed listing one service per date has its rows in departure
    # order, and the index by service there takes about twice as long; a
    # feed with one service per trip gains about a third from it. The one
    # by departure is kept, the planner's own pick before, as the first
    # shape is common and the second is rare.
    _AT_STOPS: Mapping[str, str] = _BY_STOP

    def _seeks_by_service(
        self,
        calls: str,
        stop_ids: _Ids[str],
        keys: _Ids[int],
        window: tuple[float, float] | None,
        read: Sequence[object],
    ) -> bool:
        """Whether a read of ``keys``' calls at ``stop_ids`` seeks each service's.

        The calls of the table ``calls``, in ``window`` when given, read by
        a statement binding ``read`` (``keys`` among them). Two plans read
        them, both keeping just ``keys``' calls: seeking each stop's calls
        of each service, one seek a stop and key, then the calls found; or
        scanning each stop's calls in the index, passing over the other
        services' there (see :func:`_keyed`). A feed with a few services a
        day seeks a few times, where a scan would pass over other days'
        calls too; one with a service a trip would seek once a trip
        running, where a scan passes over just the stop's other calls. So
        the stops' calls are counted first, by the index alone, over all
        the stops and no further than the seeks would cost (see
        _SEEKS_PER_CALL and :meth:`_at_least`): scanned
        when they are that few, sought otherwise. A scan is repeated once
        per slice of the keys (see :meth:`_select`), where the seeks are
        shared among the slices, so the calls are counted against the
        seeks over the slices. Either way the read costs about what the
        cheaper plan does, twice that at most.
        """
        sql = (
            f"SELECT rowid FROM {calls} INDEXED BY {self._BY_STOP[calls]} "
            f"WHERE stop_id IN {_IDS}"
        )
        params: list[object] = [stop_ids]
        if window is not None:
            sql += " AND departure_secs >= ? AND departure_secs <= ?"
            params.extend(window)
        lists = [param for param in read if isinstance(param, _Ids)]
        width = self._slice_widths(read)[
            next(at for at, ids in enumerate(lists) if ids is keys)
        ]
        scans = -(-len(keys.values) // width)
        seeks = len(stop_ids.values) * len(keys.values)
        return self._at_least(sql, params, seeks // (_SEEKS_PER_CALL * scans) + 1)

    def _calls_at(
        self,
        calls: str,
        window: tuple[float, float] | None,
        services: Iterable[str],
        *,
        stop_ids: Sequence[str],
        route_ids: Sequence[str] | None,
        headsigns: Sequence[str] | None,
    ) -> list[tuple[Any, ...]]:
        """Return a board's calls of ``services`` at ``stop_ids``.

        The timed calls of the table ``calls`` (in ``window``, when given)
        passing the board's filters, by the cheaper plan (see
        :meth:`_seeks_by_service`).
        """
        keys = self._service_keys(services, templates=calls == "template_stop_times")
        if not keys.values:
            return []
        sql, params = self._departure_sql(stop_ids, route_ids, headsigns, keys)
        if window is not None:
            sql += " AND st.departure_secs >= ? AND st.departure_secs <= ?"
            params.extend(window)
        by_service = self._seeks_by_service(calls, _ids(stop_ids), keys, window, params)
        sql = sql.format(
            calls=calls,
            index=(self._BY_SERVICE if by_service else self._BY_STOP)[calls],
            service_key=_keyed("st.service_key", by_service=by_service),
        )
        return self._select(sql, params)

    def _departures_in(
        self,
        days: Sequence[_BoardDay],
        *,
        stop_ids: Sequence[str],
        route_ids: Sequence[str] | None,
        headsigns: Sequence[str] | None,
        skip: Mapping[tuple[str, date], Sequence[tuple[int, int]]] | None,
    ) -> list[ScheduledDeparture]:
        """Return the board's timed departures on ``days``, each in its window.

        Read once per window, never once per day: the stored calls by one
        read per run of days whose windows meet (see :func:`_window_runs`;
        each call read at most once), the templates by one, each row then
        placed on every day whose service runs it and whose window holds
        it. Each read seeks the calls at the stops by the services running
        on its days, or scans the stops' calls in its window, whichever
        costs less (see :meth:`_seeks_by_service`). So the reads grow with
        the cheaper of those services' calls at the stops and the seeks,
        or the stops' calls in the window -- never with either times the
        days the window spans. A day's rows come as its stored calls, then
        its repetitions. Never a repetition ``skip`` leaves out (see
        :meth:`upcoming_departures`).
        """
        placed: list[list[tuple[Any, ...]]] = [[] for _ in days]
        # The runs' windows are apart: a row in one run's lands on no day
        # of another.
        running = _days_running(days)

        def calls_at(
            calls: str, window: tuple[float, float] | None, services: Iterable[str]
        ) -> list[tuple[Any, ...]]:
            return self._calls_at(
                calls,
                window,
                services,
                stop_ids=stop_ids,
                route_ids=route_ids,
                headsigns=headsigns,
            )

        for lo, hi, members in _window_runs(days):
            for row in calls_at("stop_times", (lo, hi), _running_on(days, members)):
                for n in running(row[2]):
                    if days[n].lo <= row[7] <= days[n].hi:
                        placed[n].append(row)
        templates = [
            row
            for row in calls_at(
                "template_stop_times", None, _running_on(days, range(len(days)))
            )
            if running(row[2])
        ]
        trips = self._frequency_trips_of(row[0] for row in templates)
        skips = _skips_by_day(skip)
        for row in templates:
            repetitions = trips[row[0]]
            pieces = _time_pieces(row[7], row[6], repetitions.anchor)
            for n in running(row[2]):
                day = days[n]
                for secs, frequency in _starts_landing(
                    repetitions,
                    pieces,
                    day.lo,
                    day.hi,
                    skip=skips.get(day.service_date, {}).get(row[0], ()),
                ):
                    repeated = _repeated_departure(row, repetitions, secs, frequency)
                    if repeated is not None:
                        placed[n].append(repeated)
        return [
            departure
            for day, rows in zip(days, placed, strict=True)
            for departure in _scheduled_departures(day, rows)
        ]

    def _departures_on(
        self,
        day: _BoardDay,
        *,
        stop_ids: Sequence[str],
        route_ids: Sequence[str] | None,
        headsigns: Sequence[str] | None,
        trip_ids: Sequence[str],
    ) -> list[ScheduledDeparture]:
        """One service day's timed departures of ``trip_ids`` at ``stop_ids``.

        Any time of day: the stored calls, then the repetitions'. Read by
        the trips, of any service; those the day doesn't run left out.
        """
        sql, params = self._departure_sql(stop_ids, route_ids, headsigns, None)
        sql += f" AND st.trip_id IN {_IDS}"
        rows = [
            row
            for row in self._select(
                sql.format(calls="stop_times", index=self._BY_TRIP["stop_times"]),
                [*params, _ids(trip_ids)],
            )
            if row[2] in day.active
        ]
        named = self._named_repetitions(trip_ids)
        for row in self._select(
            sql.format(
                calls="template_stop_times",
                index=self._BY_TRIP["template_stop_times"],
            ),
            [*params, _ids(r.trip_id for r, _, _ in named.values())],
        ):
            if row[2] not in day.active:
                continue
            for repetitions, secs, frequency in named.values():
                if repetitions.trip_id == row[0]:
                    repeated = _repeated_departure(row, repetitions, secs, frequency)
                    if repeated is not None:
                        rows.append(repeated)
        return _scheduled_departures(day, rows)

    def instance_departures(
        self,
        instances: Iterable[tuple[str, date]],
        stop_ids: Sequence[str],
        route_ids: Sequence[str] | None = None,
        headsigns: Sequence[str] | None = None,
    ) -> list[ScheduledDeparture]:
        """Every timed departure of specific runs at ``stop_ids``, any time.

        The runs are (concrete trip, service day) pairs, as
        :meth:`rt_instances` resolves them; a run whose service doesn't
        operate that day yields nothing. Rows are exactly the ones
        :meth:`upcoming_departures` builds for these runs, with no window.
        """
        by_day: dict[date, set[str]] = {}
        for trip_id, service_date in instances:
            by_day.setdefault(service_date, set()).add(trip_id)
        if not stop_ids:
            return []
        rows: list[ScheduledDeparture] = []
        for service_date in sorted(by_day):
            active = self.active_service_ids(service_date)
            if not active:
                continue
            try:
                day_start = self._service_day_start(service_date)
            except OverflowError:
                continue  # a day whose start can't be dated has no runs
            trip_ids = sorted(by_day[service_date])
            rows.extend(
                self._departures_on(
                    _BoardDay(service_date, day_start, active, 0, 0),
                    stop_ids=stop_ids,
                    route_ids=route_ids,
                    headsigns=headsigns,
                    trip_ids=trip_ids,
                )
            )
        rows.sort(
            key=lambda dep: (dep.departure, dep.trip_id, dep.stop_id, dep.stop_sequence)
        )
        return rows

    @staticmethod
    def _pair_candidates(index: str) -> str:
        """Return the origin->destination candidates' FROM and WHERE.

        Right direction, both ends timed and usable (see _USABLE_PAIR_SQL),
        the origin's calls read by ``index``, each one's destination calls
        by its trip. One fragment, so the row queries and the
        first/last-of-day queries can NEVER drift apart (the flags are only
        correct if they agree on what a candidate is); each narrows it to
        the calls it reads.
        """
        return (
            f"FROM stop_times o INDEXED BY {index} "
            f"JOIN stop_times d INDEXED BY {StaticIndex._BY_TRIP['stop_times']} "
            "ON d.trip_id = o.trip_id "
            "JOIN trips t ON t.id = o.trip_id "
            "WHERE o.stop_id = ? AND d.stop_id = ? "
            "AND o.stop_sequence < d.stop_sequence "
            f"{_USABLE_PAIR_SQL}"
        )

    def _first_and_last_of(
        self,
        origin_stop_id: str,
        destination_stop_id: str,
        days: Sequence[_BoardDay],
        templates: Sequence[_TemplateJourney] | None,
    ) -> list[tuple[tuple[str, int], tuple[str, int]]]:
        """Return each day's first and last journey identities for the pair.

        Identities are (trip_id, origin stop_sequence), over the WHOLE
        service day, not a query's window: a journey is one origin call,
        which its trip and sequence name (sequences never repeat within a
        trip), ordered by (departure_secs, trip_id, stop_sequence) -- a
        total order, so exactly one journey is a day's first and one its
        last even when departures tie. A frequency trip's origin call
        counts at its first and last repetition timing both ends:
        ``templates`` holds the pair's frequency journeys of every service
        the days run, and maybe others' (None: read here). Each day has a
        journey (callers ask only for days with one).

        A day's first is the least of its services' firsts, its last the
        greatest of their lasts. A day running up to _SERVICES_SOUGHT
        services has each sought for its own first and last at the pair,
        remembered for the pair, or that it has none there though calling
        at both stops (see :meth:`_seek_extremes`): so each is read once for
        the pair, never once a day -- a feed with a service a date runs one
        a day -- and one calling at a stop at most, found so by a seek or
        two a stop, is not remembered at all. A day
        running more -- a feed with a service a trip -- has its first and
        last read in time order among its services' calls (see
        :meth:`_read_first_and_last`), never remembered: the pair would
        remember a service for each of its journeys.
        """
        pair = (origin_stop_id, destination_stop_id)
        journeys = self._pair_journeys.pop(pair, None)
        if journeys is None:
            journeys = _PairJourneys()
        else:
            self._pair_services -= journeys.size()
        sought = [len(day.active) <= _SERVICES_SOUGHT for day in days]
        new = _running_on(days, [n for n, few in enumerate(sought) if few]).difference(
            journeys.extremes, journeys.without
        )
        many = [n for n, few in enumerate(sought) if not few]
        if templates is None:
            templates = self._template_journeys(
                *pair, new.union(_running_on(days, many))
            )
        if new:
            self._seek_extremes(pair, journeys, new, templates)
        if journeys.size():
            # The latest asked about, its services counted again.
            self._pair_journeys[pair] = journeys
            self._pair_services += journeys.size()
            while self._pair_services > _PAIR_SERVICES_REMEMBERED:
                oldest = next(iter(self._pair_journeys))
                self._pair_services -= self._pair_journeys.pop(oldest).size()
        return [
            _first_and_last(journeys.extremes, day.active)
            if few
            else self._read_first_and_last(pair, day, templates)
            for day, few in zip(days, sought, strict=True)
        ]

    def _seek_extremes(
        self,
        pair: tuple[str, str],
        journeys: _PairJourneys,
        services: set[str],
        templates: Sequence[_TemplateJourney],
    ) -> None:
        """Remember each of ``services``' first and last journey at the pair.

        Or, for one calling at both stops, that it has none; ``templates``
        holds their frequency journeys, and maybe others'. Only a service
        with calls at both stops can have a journey there, so each is first
        looked for at either stop, by the index of its calls at a stop: a
        seek a stop among its stored calls, and one among its templates'
        where it has none stored there. One calling at a stop at most is
        not remembered -- looked for so again, each board. Of those calling
        at both, those with few calls stored at the origin (up to
        _CALLS_PER_SOUGHT_SERVICE each, counted first by the index alone,
        over all of them: see :meth:`_at_least`) have all their stored
        journeys there read;
        others are sought: a service's first is the first of its origin
        calls in time order that reaches the destination, its last the last
        such, so the seeks read its calls up to its first and from its
        last. That costs more a service than reading a few calls; and all
        its origin calls for a service with none there (calling at both
        stops the other way only), which is then remembered.
        """
        found = journeys.extremes

        def add(service_id: str, candidate: _PairCandidate) -> None:
            first, last = found.get(service_id) or (candidate, candidate)
            found[service_id] = (min(first, candidate), max(last, candidate))

        def end(order: str) -> str:
            return (
                f"(SELECT o.rowid {candidates} AND o.service_key = s.service_key "
                f"ORDER BY o.departure_secs {order}, o.trip_id {order}, "
                f"o.stop_sequence {order} LIMIT 1)"
            )

        index = self._BY_SERVICE["stop_times"]
        candidates = self._pair_candidates(index)
        calls_at = " OR ".join(
            f"EXISTS (SELECT 1 FROM {calls} INDEXED BY {self._BY_SERVICE[calls]} "
            "WHERE stop_id = ? AND service_key = s.service_key)"
            for calls in ("stop_times", "template_stop_times")
        )
        calling = dict(
            self._select(
                "SELECT s.service_id, s.service_key FROM services s "
                f"WHERE s.service_key IN {_IDS} AND ({calls_at}) AND ({calls_at})",
                [self._service_keys(services), pair[0], pair[0], pair[1], pair[1]],
            )
        )
        keys = _Ids(tuple(sorted(calling.values())))
        if keys.values and self._at_least(
            f"SELECT rowid FROM stop_times INDEXED BY {index} "
            f"WHERE stop_id = ? AND service_key IN {_IDS}",
            [pair[0], keys],
            len(keys.values) * _CALLS_PER_SOUGHT_SERVICE + 1,
        ):
            for service_id, *ends in self._select(
                "SELECT s.service_id, "
                "f.departure_secs, f.trip_id, f.stop_sequence, "
                "l.departure_secs, l.trip_id, l.stop_sequence "
                f"FROM services s JOIN stop_times f ON f.rowid = {end('ASC')} "
                f"JOIN stop_times l ON l.rowid = {end('DESC')} "
                f"WHERE s.service_key IN {_IDS}",
                [*pair, *pair, keys],
            ):
                add(service_id, tuple(ends[:3]))
                add(service_id, tuple(ends[3:]))
        else:
            for service_id, *candidate in self._select(
                "SELECT t.service_id, o.departure_secs, o.trip_id, o.stop_sequence "
                f"{candidates} AND o.service_key IN {_IDS}",
                [*pair, keys],
            ):
                add(service_id, tuple(candidate))
        for journey in templates:
            if journey.service_id not in services:
                continue
            for secs, start in _landing_extremes(
                journey.repetitions, journey.departures, journey.floor
            ):
                add(
                    journey.service_id,
                    (
                        secs,
                        repetition_trip_id(journey.repetitions.trip_id, start),
                        journey.origin[0],
                    ),
                )
        journeys.without.update(set(calling).difference(found))

    def _read_first_and_last(
        self,
        pair: tuple[str, str],
        day: _BoardDay,
        templates: Sequence[_TemplateJourney],
    ) -> tuple[tuple[str, int], tuple[str, int]]:
        """Return one day's first and last journey identities for the pair.

        Read in time order among the origin's calls of the day's services
        (by the index of its calls by departure), each end stopping at the
        first journey found; ``templates`` holds its services' frequency
        journeys, and maybe others'. Each slice of the services gives its
        own (see :meth:`_select`); the day's is the extreme of those.
        """
        keys = self._service_keys(day.active)
        candidates: list[_PairCandidate] = []
        for order in ("ASC", "DESC"):
            candidates.extend(
                self._select(
                    "SELECT o.departure_secs, o.trip_id, o.stop_sequence "
                    f"{self._pair_candidates(self._BY_STOP['stop_times'])} "
                    f"AND o.service_key IN {_IDS} "
                    f"ORDER BY o.departure_secs {order}, o.trip_id {order}, "
                    f"o.stop_sequence {order} LIMIT 1",
                    [*pair, keys],
                )
            )
        for journey in templates:
            if journey.service_id in day.active:
                candidates.extend(
                    (
                        secs,
                        repetition_trip_id(journey.repetitions.trip_id, start),
                        journey.origin[0],
                    )
                    for secs, start in _landing_extremes(
                        journey.repetitions, journey.departures, journey.floor
                    )
                )
        _secs, first_trip, first_sequence = min(candidates)
        _secs, last_trip, last_sequence = max(candidates)
        return (first_trip, first_sequence), (last_trip, last_sequence)

    def _template_journeys(
        self,
        origin_stop_id: str,
        destination_stop_id: str,
        active: Iterable[str] | None,
        trip_ids: Iterable[str] | None = None,
    ) -> list[_TemplateJourney]:
        """Return the frequency trips' origin calls toward the destination.

        Under the stored journeys' candidate predicate (see
        :meth:`_pair_candidates`), applied to the template: a call untimed
        there is untimed on every repetition. Of the services in
        ``active`` (read by the cheaper plan, see :meth:`_seeks_by_service`;
        None: any), and of ``trip_ids`` when given (read by its trips).
        """
        sql = (
            "SELECT o.trip_id, t.service_id, t.route_id, t.headsign, "
            "t.wheelchair_accessible, t.bikes_allowed, t.direction_id, "
            "t.short_name, t.block_id, "
            "o.stop_sequence, o.arrival_secs, o.departure_secs, o.pickup_type, "
            "o.drop_off_type, o.timepoint, o.stop_headsign, "
            "d.stop_sequence, d.arrival_secs, d.departure_secs, d.pickup_type, "
            "d.drop_off_type, d.timepoint, d.stop_headsign "
            "FROM template_stop_times o INDEXED BY {index} "
            "JOIN template_stop_times d INDEXED BY "
            f"{self._BY_TRIP['template_stop_times']} ON d.trip_id = o.trip_id "
            "JOIN trips t ON t.id = o.trip_id "
            "WHERE o.stop_id = ? AND d.stop_id = ? "
            f"AND o.stop_sequence < d.stop_sequence {_USABLE_PAIR_SQL}"
        )
        params: list[object] = [origin_stop_id, destination_stop_id]
        keys: _Ids[int] | None = None
        if active is not None:
            keys = self._service_keys(active, templates=True)
            if not keys.values:
                return []
            sql += f" AND {{service_key}} IN {_IDS}"
            params.append(keys)
        if trip_ids is not None:
            sql += f" AND o.trip_id IN {_IDS}"
            params.append(_ids(trip_ids))
        if keys is not None:
            by_service = self._seeks_by_service(
                "template_stop_times", _Ids((origin_stop_id,)), keys, None, params
            )
            sql = sql.format(
                index=(self._BY_SERVICE if by_service else self._BY_STOP)[
                    "template_stop_times"
                ],
                service_key=_keyed("o.service_key", by_service=by_service),
            )
        else:
            sql = sql.format(
                index=(self._BY_STOP if trip_ids is None else self._BY_TRIP)[
                    "template_stop_times"
                ]
            )
        groups: dict[tuple[str, int], list[tuple[Any, ...]]] = {}
        for row in self._select(sql, params):
            groups.setdefault((row[0], row[9]), []).append(row)
        trips = self._frequency_trips_of(trip_id for trip_id, _ in groups)
        journeys: list[_TemplateJourney] = []
        for (trip_id, _sequence), rows in groups.items():
            repetitions = trips[trip_id]
            head = rows[0]
            destinations = tuple(sorted(row[16:] for row in rows))
            journeys.append(
                _TemplateJourney(
                    repetitions,
                    head[1],
                    head[2:9],
                    head[9:16],
                    destinations,
                    _time_pieces(head[11], head[10], repetitions.anchor),
                    # A call is timed while its later time is (see
                    # _time_pieces).
                    min(
                        repetitions.anchor - max(call[1], call[2])
                        for call in destinations
                    ),
                )
            )
        return journeys

    def _journey_sql(self, by: Literal["service", "stop", "trip"]) -> str:
        """Return the stored journeys' query, by window or by ``trip_ids``.

        By window, the origin calls departing in it of the services given
        (their keys): sought by ``service``, or scanned by ``stop`` (see
        :meth:`_seeks_by_service`). By ``trip``: of ``trip_ids``, of any
        service. One journey per origin call, the destination call first
        reached. The IS NOT NULL clauses (in the shared candidate
        predicate) guarantee ScheduledTrip's non-optional datetimes: a
        stop_time without a departure at the origin (or an arrival at the
        destination) can never produce a row. The bare d.* columns are
        well-defined under GROUP BY because the query has exactly one
        min/max aggregate: SQLite documents that they then come from the
        row MIN(d.arrival_secs) selected, i.e. the destination call
        actually ridden to.
        """
        if by == "trip":
            index = self._BY_TRIP["stop_times"]
            narrowed = f"AND o.trip_id IN {_IDS} "
        else:
            by_service = by == "service"
            index = (self._BY_SERVICE if by_service else self._BY_STOP)["stop_times"]
            narrowed = (
                f"AND {_keyed('o.service_key', by_service=by_service)} IN {_IDS} "
                "AND o.departure_secs >= ? AND o.departure_secs <= ? "
            )
        return (
            "SELECT o.trip_id, t.route_id, t.service_id, t.headsign, "
            "o.departure_secs, MIN(d.arrival_secs) AS arrival_secs, "
            "t.id, NULL AS start_secs, "
            "t.wheelchair_accessible, t.bikes_allowed, t.direction_id, "
            "o.pickup_type, o.drop_off_type, o.timepoint, o.stop_headsign, "
            "d.pickup_type, d.drop_off_type, d.timepoint, d.stop_headsign, "
            "o.stop_sequence, d.stop_sequence, t.short_name, t.block_id "
            f"{self._pair_candidates(index)} {narrowed}"
            # One journey per origin call, which its trip and stop_sequence
            # name (a loop trip leaving the origin twice has two). A trip
            # has one service, so no slice of either id list splits a group.
            "GROUP BY o.trip_id, o.stop_sequence"
        )

    def _trips_in(
        self,
        days: Sequence[_BoardDay],
        *,
        origin_stop_id: str,
        destination_stop_id: str,
        skip: Mapping[tuple[str, date], Sequence[tuple[int, int]]] | None,
    ) -> list[ScheduledTrip]:
        """Return the pair's journeys on ``days``, each leaving in its window.

        Read once per window, as :meth:`_departures_in` reads a board: the
        stored journeys by one read per run of days whose windows meet,
        seeking the origin's calls by service or scanning them by stop,
        whichever costs less; the templates' by one; each placed on the
        days whose service runs it and whose window holds its origin
        departure. First and last of day from :meth:`_first_and_last_of`.
        Never a repetition ``skip`` leaves out (see
        :meth:`upcoming_departures`).
        """
        placed: list[list[tuple[Any, ...]]] = [[] for _ in days]
        pair = (origin_stop_id, destination_stop_id)
        running = _days_running(days)
        for lo, hi, members in _window_runs(days):
            keys = self._service_keys(_running_on(days, members))
            if not keys.values:
                continue
            params = [*pair, keys, lo, hi]
            by_service = self._seeks_by_service(
                "stop_times", _Ids((origin_stop_id,)), keys, (lo, hi), params
            )
            rows = self._select(
                self._journey_sql("service" if by_service else "stop"), params
            )
            for row in rows:
                for n in running(row[2]):
                    if days[n].lo <= row[4] <= days[n].hi:
                        placed[n].append(row)
        skips = _skips_by_day(skip)
        templates = self._template_journeys(*pair, _running_on(days, range(len(days))))
        for journey in templates:
            for n in running(journey.service_id):
                day = days[n]
                placed[n].extend(
                    ride
                    for secs, frequency in _starts_landing(
                        journey.repetitions,
                        journey.departures,
                        day.lo,
                        day.hi,
                        journey.floor,
                        skip=skips.get(day.service_date, {}).get(
                            journey.repetitions.trip_id, ()
                        ),
                    )
                    if (ride := journey.ride(secs, frequency)) is not None
                )
        return self._scheduled_trips(days, placed, *pair, templates)

    def _trips_on(
        self,
        day: _BoardDay,
        *,
        origin_stop_id: str,
        destination_stop_id: str,
        trip_ids: Sequence[str],
    ) -> list[ScheduledTrip]:
        """One service day's origin->destination journeys of ``trip_ids``.

        Read by the trips, of any service; those the day doesn't run left
        out.
        """
        pair = (origin_stop_id, destination_stop_id)
        rows = [
            row
            for row in self._select(self._journey_sql("trip"), [*pair, _ids(trip_ids)])
            if row[2] in day.active
        ]
        named = self._named_repetitions(trip_ids)
        for journey in self._template_journeys(
            *pair, None, {r.trip_id for r, _, _ in named.values()}
        ):
            if journey.service_id not in day.active:
                continue
            rows.extend(
                ride
                for r, secs, frequency in named.values()
                if r.trip_id == journey.repetitions.trip_id
                and (ride := journey.ride(secs, frequency)) is not None
            )
        return self._scheduled_trips([day], [rows], *pair, None)

    def _scheduled_trips(
        self,
        days: Sequence[_BoardDay],
        placed: Sequence[Sequence[tuple[Any, ...]]],
        origin_stop_id: str,
        destination_stop_id: str,
        templates: Sequence[_TemplateJourney] | None,
    ) -> list[ScheduledTrip]:
        """Return each day's journey rows as trips, flagged first/last of day.

        ``templates`` as :meth:`_first_and_last_of` takes them.
        """
        held = [n for n, rows in enumerate(placed) if rows]
        if not held:
            return []
        ends = dict(
            zip(
                held,
                self._first_and_last_of(
                    origin_stop_id,
                    destination_stop_id,
                    [days[n] for n in held],
                    templates,
                ),
                strict=True,
            )
        )
        found: list[ScheduledTrip] = []
        for n, (day, rows) in enumerate(zip(days, placed, strict=True)):
            if not rows:
                continue
            first_key, last_key = ends[n]
            for (
                trip_id,
                route_id,
                service_id,
                headsign,
                dep_secs,
                arr_secs,
                source_trip_id,
                start_secs,
                wheelchair,
                bikes,
                direction_id,
                o_pickup,
                o_drop_off,
                o_timepoint,
                o_stop_headsign,
                d_pickup,
                d_drop_off,
                d_timepoint,
                d_stop_headsign,
                o_sequence,
                d_sequence,
                trip_short_name,
                block_id,
            ) in rows:
                try:
                    departure = day.day_start + timedelta(seconds=dep_secs)
                    arrival = day.day_start + timedelta(seconds=arr_secs)
                except OverflowError:
                    continue  # past the end of datetime: no instant to show
                found.append(
                    ScheduledTrip(
                        trip_id=trip_id,
                        route_id=route_id,
                        service_id=service_id,
                        headsign=headsign,
                        origin_stop_id=origin_stop_id,
                        destination_stop_id=destination_stop_id,
                        departure=departure,
                        arrival=arrival,
                        source_trip_id=source_trip_id,
                        start_secs=start_secs,
                        service_date=day.service_date,
                        origin_stop_sequence=o_sequence,
                        destination_stop_sequence=d_sequence,
                        wheelchair_accessible=_enum_or_none(
                            WheelchairAccess, wheelchair
                        ),
                        bikes_allowed=_enum_or_none(BikesAllowed, bikes),
                        direction_id=direction_id,
                        origin_pickup_type=_enum_or_none(PickupDropOffType, o_pickup),
                        origin_drop_off_type=_enum_or_none(
                            PickupDropOffType, o_drop_off
                        ),
                        origin_timepoint_exact=_timepoint_exact(o_timepoint),
                        origin_stop_headsign=o_stop_headsign,
                        destination_pickup_type=_enum_or_none(
                            PickupDropOffType, d_pickup
                        ),
                        destination_drop_off_type=_enum_or_none(
                            PickupDropOffType, d_drop_off
                        ),
                        destination_timepoint_exact=_timepoint_exact(d_timepoint),
                        destination_stop_headsign=d_stop_headsign,
                        is_first=(trip_id, o_sequence) == first_key,
                        is_last=(trip_id, o_sequence) == last_key,
                        trip_short_name=trip_short_name,
                        block_id=block_id,
                    )
                )
        return found

    def instance_trips(
        self,
        instances: Iterable[tuple[str, date]],
        origin_stop_id: str,
        destination_stop_id: str,
    ) -> list[ScheduledTrip]:
        """Every origin->destination journey of specific runs, any time.

        The runs are (concrete trip, service day) pairs; rows are exactly
        the ones :meth:`upcoming_trips` builds for them (first/last of day
        included), with no window.
        """
        by_day: dict[date, set[str]] = {}
        for trip_id, service_date in instances:
            by_day.setdefault(service_date, set()).add(trip_id)
        rows: list[ScheduledTrip] = []
        for service_date in sorted(by_day):
            active = self.active_service_ids(service_date)
            if not active:
                continue
            try:
                day_start = self._service_day_start(service_date)
            except OverflowError:
                continue  # a day whose start can't be dated has no runs
            trip_ids = sorted(by_day[service_date])
            rows.extend(
                self._trips_on(
                    _BoardDay(service_date, day_start, active, 0, 0),
                    origin_stop_id=origin_stop_id,
                    destination_stop_id=destination_stop_id,
                    trip_ids=trip_ids,
                )
            )
        rows.sort(
            key=lambda trip: (
                trip.departure,
                trip.trip_id,
                trip.arrival,
                trip.origin_stop_sequence,
            )
        )
        return rows

    def upcoming_trips(
        self,
        origin_stop_id: str,
        destination_stop_id: str,
        now_utc: datetime,
        lookahead: timedelta,
        limit: int | None = None,
        *,
        grace: timedelta = timedelta(0),
        skip: Mapping[tuple[str, date], Sequence[tuple[int, int]]] | None = None,
    ) -> list[ScheduledTrip]:
        """Scheduled trips departing the origin that later serve the destination.

        Uses the same service-day scanning as ``upcoming_departures``; the
        window applies to the ORIGIN departure. The ``o.stop_sequence <
        d.stop_sequence`` self-join predicate is what excludes
        wrong-direction trips: a return trip serves both stops too, but its
        destination call precedes its origin call. A loop trip serving the
        destination more than once after the origin collapses to its
        earliest destination arrival (MIN) — ride until the vehicle first
        reaches the destination. The window runs from ``now_utc - grace``
        to ``now_utc + lookahead`` (the handle layer defaults ``grace`` to
        one hour). Results are sorted by origin departure
        and, when ``limit`` is given, truncated to it.

        ``is_first``/``is_last`` are computed per SERVICE DAY, over the
        whole day rather than the query window (legacy ``gtfs`` sensor
        parity): a row is first/last iff it is that day's first/last
        candidate departure for this pair, under the same candidate
        predicate as the rows themselves: from each service's first and
        last for the pair, read once per pair, or from each day's read in
        time order (see :meth:`_first_and_last_of`).
        A >24:00:00 departure carries its own service day's flags, and
        frequency repetitions count as ordinary trips -- those ``skip``
        leaves out too (see :meth:`upcoming_departures`): they are left
        out of the rows, not of the day.
        """
        results = self._trips_in(
            list(self._service_day_windows(now_utc, lookahead, grace)),
            origin_stop_id=origin_stop_id,
            destination_stop_id=destination_stop_id,
            skip=skip,
        )
        # Total sort key, matching upcoming_departures's rationale: arrival,
        # then the origin's stop_sequence, because a degenerate loop trip
        # can depart the origin twice at the identical instant.
        results.sort(
            key=lambda trip: (
                trip.departure,
                trip.trip_id,
                trip.arrival,
                trip.origin_stop_sequence,
            )
        )
        return results[:limit]

    def close(self) -> None:
        """Close the underlying connection."""
        self._conn.close()


class _OnDemandDating:
    """One :meth:`StaticIndex.on_demand_windows` read: walks merged by window.

    A queue holds each call's next window. A plain call's next is its
    window on the next day its service can run; a frequency trip's call
    walks each day's repetitions from the first whose window reaches
    ``start``. The days whose repetitions reach back to ``start`` are
    opened together; every later day's first window comes after the day
    before it's (the same first repetition, a day later), so it is queued
    only once that one is dated. The work grows with the windows dated
    and the days reaching ``start``, never with how many repetitions a
    day holds.
    """

    def __init__(
        self,
        index: StaticIndex,
        calls: Sequence[DatableCall],
        start: datetime,
        end: datetime | None,
    ) -> None:
        self._index = index
        self._calls = calls
        self._start = start
        # Like every scan here, never past _LATEST_INSTANT.
        self._upper = min(end or _LATEST_INSTANT, _LATEST_INSTANT)
        self._first_dates = index._service_first_dates()
        self._last_dates = index._service_last_dates()
        # Only the days some call's service can run on are read, and of
        # each only the services this query asks about: the calls' own and
        # the ones their booking rules count days on.
        self._wanted = {call.service_id for call in calls} | {
            rule.prior_notice_service_id
            for call in calls
            for rule in (call.pickup_booking_rule, call.drop_off_booking_rule)
            if rule is not None and rule.prior_notice_service_id is not None
        }
        self._active: dict[date, set[str]] = {}
        index._load_patterns(call.service_id for call in calls)
        self._heap: list[_DatingEntry] = []
        self._repetitions = {
            n: call.repetitions
            for n, call in enumerate(calls)
            if call.repetitions is not None
        }

    def runs(self, service_id: str, day: date) -> bool:
        """Whether the service runs on ``day``."""
        if day not in self._active:
            self._active[day] = self._index.active_service_ids(day) & self._wanted
        return service_id in self._active[day]

    def dated(self, limit: int | None) -> list[DatedCall]:
        """Return the windows in order, cut to ``limit``."""
        index = self._index
        self._begin()
        dated: list[DatedCall] = []
        while self._heap:
            window_start, _, _, n, day, window_end, secs, chained = heapq.heappop(
                self._heap
            )
            call = self._calls[n]
            if self.runs(call.service_id, day):
                pickup, drop_off = (
                    None
                    if rule is None
                    else booking_window(
                        rule,
                        day,
                        window_start,
                        window_end,
                        day_start=index._service_day_start,
                        runs=self.runs,
                    )
                    for rule in (call.pickup_booking_rule, call.drop_off_booking_rule)
                )
                dated.append(
                    DatedCall(n, day, window_start, window_end, pickup, drop_off, secs)
                )
                if limit is not None and len(dated) >= limit:
                    break
            self._advance(n, day, secs, chained)
        return dated

    def _begin(self) -> None:
        """Queue each call's first window reaching ``start``."""
        index = self._index
        for n, call in enumerate(self._calls):
            first = self._first_dates.get(call.service_id)
            if first is None or call.service_id not in self._last_dates:
                continue  # its service never runs
            rows = self._repetitions.get(n)
            if rows is None:
                reach = call.end_window_secs
            else:
                last_start = rows.latest_by(None)
                assert last_start is not None  # a stored row holds a start
                reach = call.end_window_secs - rows.anchor + last_start
            reaching = index._first_day_reaching(self._start, reach)
            day = first if reaching is None else max(first, reaching)
            if rows is None:
                self._push(n, day)
            else:
                self._open(n, day)

    def _advance(self, n: int, day: date, secs: int | None, chained: bool) -> None:
        """Queue what follows the window just dated (see the class)."""
        if secs is None:
            if day < date.max:
                self._push(n, day + timedelta(days=1))
            return
        later = self._repetitions[n].earliest_from(secs + 1)
        if later is not None:
            self._queue(n, day, self._index._service_day_start(day), later, False)
        if chained and day < date.max:
            self._chain(n, day + timedelta(days=1))

    def _push(self, n: int, day: date) -> None:
        """Queue a plain call's window on ``day``, or the next datable day.

        Nothing is queued once the window starts after ``end``.
        """
        index = self._index
        call = self._calls[n]
        last = self._last_dates[call.service_id]
        candidate = index._next_service_day(call.service_id, day)
        while candidate is not None and candidate <= last:
            try:
                day_start = index._service_day_start(candidate)
                window_start = day_start + timedelta(seconds=call.start_window_secs)
                window_end = day_start + timedelta(seconds=call.end_window_secs)
            except OverflowError:
                if candidate.year == 1:
                    # A year-1 day east of UTC starts before datetime does;
                    # a later one may not.
                    candidate = index._next_service_day(
                        call.service_id, candidate + timedelta(days=1)
                    )
                    continue
                return  # past the end of datetime: nothing later dates
            if window_end < self._start:
                # Before start: only near the dated range's ends, where
                # _first_day_reaching can't place the first reaching day.
                if candidate == date.max:
                    return
                candidate = index._next_service_day(
                    call.service_id, candidate + timedelta(days=1)
                )
                continue
            if window_start <= self._upper:
                heapq.heappush(
                    self._heap,
                    (
                        window_start,
                        call.trip_id,
                        call.stop_sequence,
                        n,
                        candidate,
                        window_end,
                        None,
                        False,
                    ),
                )
            return

    def _day_from(self, service_id: str, day: date) -> tuple[date, datetime] | None:
        """Return the first datable day on or after ``day``, and its start.

        None when none is left to date.
        """
        index = self._index
        last = self._last_dates[service_id]
        candidate = index._next_service_day(service_id, day)
        while candidate is not None and candidate <= last:
            try:
                return candidate, index._service_day_start(candidate)
            except OverflowError:
                if candidate.year != 1:
                    return None  # past the end of datetime: nothing later dates
                # A year-1 day east of UTC starts before datetime does; a
                # later one may not.
                candidate = index._next_service_day(
                    service_id, candidate + timedelta(days=1)
                )
        return None

    def _least_start(self, n: int) -> int | None:
        """Return the first start whose window falls within its day."""
        rows = self._repetitions[n]
        return rows.earliest_from(rows.anchor - self._calls[n].start_window_secs)

    def _queue(
        self, n: int, day: date, day_start: datetime, secs: int, chained: bool
    ) -> None:
        """Queue a repetition's window, unless it starts after ``end``."""
        call = self._calls[n]
        shift = secs - self._repetitions[n].anchor
        try:
            window_start = day_start + timedelta(seconds=call.start_window_secs + shift)
            window_end = day_start + timedelta(seconds=call.end_window_secs + shift)
        except OverflowError:
            return
        if window_start <= self._upper:
            heapq.heappush(
                self._heap,
                (
                    window_start,
                    repetition_trip_id(call.trip_id, secs),
                    call.stop_sequence,
                    n,
                    day,
                    window_end,
                    secs,
                    chained,
                ),
            )

    def _chain(self, n: int, day: date) -> None:
        """Queue the first window of the first day on or after ``day`` it runs.

        Only for days whose every datable repetition ends at or after
        ``start``: their first windows come in day order. The day is the
        service's next running one (:meth:`_next_service_day` skips its
        REMOVED dates); the pop checks it again, as it does every window.
        """
        first = self._least_start(n)
        assert first is not None  # only a call that repeats is chained
        found = self._day_from(self._calls[n].service_id, day)
        if found is not None:
            self._queue(n, *found, first, True)

    def _open(self, n: int, day: date) -> None:
        """Queue each day's first window reaching ``start``, from ``day``.

        The first day whose first reaching repetition is its first datable
        one starts the chain of every later day (see :meth:`_chain`).
        """
        call = self._calls[n]
        rows = self._repetitions[n]
        first = self._least_start(n)
        if first is None:
            return  # every window falls before its day starts
        candidate: date | None = day
        while candidate is not None and (
            found := self._day_from(call.service_id, candidate)
        ):
            candidate, day_start = found
            # The least start whose window ends at or after ``start``.
            reach = -((day_start - self._start) // timedelta(seconds=1)) - (
                call.end_window_secs - rows.anchor
            )
            if reach <= first:
                self._chain(n, candidate)
                return
            secs = rows.earliest_from(reach)
            if secs is not None and self.runs(call.service_id, candidate):
                self._queue(n, candidate, day_start, secs, False)
            candidate = candidate + timedelta(days=1) if candidate < date.max else None
