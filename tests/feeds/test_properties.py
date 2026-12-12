"""Property-based tests (hypothesis) for timing and geo invariants."""

import asyncio
import csv
import io
import math
import sqlite3
import sys
import tempfile
import zipfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from enum import IntEnum
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import aiohttp
import pytest
from google.transit import gtfs_realtime_pb2
from hypothesis import HealthCheck, event, example, given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds import TripQuery
from aiomobilitydatabase.feeds._freshness import FreshnessCache, _Entry
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import (
    FeedParseError,
    SourceAuthenticationError,
    SourceConnectionError,
)
from aiomobilitydatabase.feeds.gbfs import (
    GbfsFeedHandle,
    _as_bool,
    _coordinate,
    _endpoints_from_discovery,
    _localized,
    _record_id,
    _ttl_seconds,
    _vehicle_types,
    _version_key,
)
from aiomobilitydatabase.feeds.geo import Circle, great_circle_m, in_circle
from aiomobilitydatabase.feeds.models import (
    AlertCause,
    AlertEffect,
    AlertSeverity,
    ArrivalsQuery,
    BikesAllowed,
    CongestionLevel,
    FeedInfo,
    OccupancyStatus,
    PickupDropOffType,
    StaticBuildPhase,
    StaticBuildProgress,
    Stop,
    StopArrival,
    StopLocationType,
    UpcomingTrip,
    VehiclePosition,
    VehicleStopStatus,
    WheelchairAccess,
)
from aiomobilitydatabase.feeds.rt import (
    StopPrediction,
    TripStopUpdate,
    TripUpdateEntry,
    TripUpdates,
    _epoch_to_utc,
    _first_translation,
    _trip_start_date,
    alerts_from_message,
    fetch_feed_message,
    resolve_trip_predictions,
    trip_updates_from_message,
    vehicles_from_message,
)
from aiomobilitydatabase.feeds.static_index import (
    _SQLITE_INT_MAX,
    ScheduledDeparture,
    ScheduledTrip,
    StaticIndex,
    TripCall,
    _lenient_date,
    _lenient_int,
    _strict_int,
    parse_gtfs_time,
)
from aiomobilitydatabase.feeds.transit import (
    TransitFeedHandle,
    _Snapshot,
    group_stations,
)

from tests.feeds._blank import as_read, trim
from tests.feeds.fixtures import (
    _FILES,
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    build_frequencies_gtfs_zip_bytes,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.handles import closing_handles
from tests.mock_server import MockApi

# One-hour-DST zones, a no-DST zone, a half-hour-offset zone, and UTC.
TIMEZONES = [
    "America/Los_Angeles",
    "America/New_York",
    "Europe/Berlin",
    "Australia/Sydney",
    "Asia/Kolkata",
    "UTC",
]

CAL_START = date(2026, 1, 1)
CAL_END = date(2027, 12, 31)


def _build_index_from_files(files: dict[str, str]) -> StaticIndex:
    """Build a StaticIndex from in-memory GTFS files via a spooled temp zip."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as fp:
        fp.write(buf.getvalue())
        zip_path = Path(fp.name)
    try:
        return StaticIndex.build(zip_path, ":memory:", "ds-prop", None)
    finally:
        zip_path.unlink(missing_ok=True)


def _single_trip_index(tz_name: str, dep_secs: int) -> StaticIndex:
    """Minimal daily-service feed with one stop and one trip at dep_secs."""
    hours, rem = divmod(dep_secs, 3600)
    minutes, seconds = divmod(rem, 60)
    dep = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    files = {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\n"
            f"A1,T,https://e.com,{tz_name}\n"
        ),
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,Stop,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,ALL,T1,H\n",
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            f"T1,{dep},{dep},S1,1\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            f"ALL,1,1,1,1,1,1,1,{CAL_START.strftime('%Y%m%d')},{CAL_END.strftime('%Y%m%d')}\n"
        ),
    }
    return _build_index_from_files(files)


def _index_from_zip_bytes(zip_bytes: bytes) -> StaticIndex:
    """Build a StaticIndex straight from raw zip bytes via a spooled temp file."""
    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as fp:
        fp.write(zip_bytes)
        zip_path = Path(fp.name)
    try:
        return StaticIndex.build(zip_path, ":memory:", "ds-det", None)
    finally:
        zip_path.unlink(missing_ok=True)


def _oracle_anchor_utc(service_date: date, tz: ZoneInfo) -> datetime:
    """Independent restatement of the GTFS rule: noon minus 12 ELAPSED hours.

    Subtracting in the local zone would be wall-clock arithmetic and land on
    local midnight, an hour off on DST days.
    """
    noon = datetime.combine(service_date, time(12, 0), tzinfo=tz)
    return noon.astimezone(UTC) - timedelta(hours=12)


# DST-transition days (and their neighbors) for every DST-observing zone in
# TIMEZONES, mixed into query_date at a meaningful rate rather than the ~1%
# a uniform two-year date range would produce: US spring-forward/fall-back,
# EU changeovers, and the southern-hemisphere Australian pair, 2026 + 2027.
_DST_TRANSITION_DATES = sorted(
    {
        transition + timedelta(days=offset)
        for transition in (
            date(2026, 3, 8),  # US spring forward (America/Los_Angeles + New_York)
            date(2026, 11, 1),  # US fall back
            date(2027, 3, 14),
            date(2027, 11, 7),
            date(2026, 3, 29),  # Europe/Berlin spring forward
            date(2026, 10, 25),  # Europe/Berlin fall back
            date(2027, 3, 28),
            date(2027, 10, 31),
            date(2026, 4, 5),  # Australia/Sydney end of DST
            date(2026, 10, 4),  # Australia/Sydney start of DST
            date(2027, 4, 4),
            date(2027, 10, 3),
        )
        for offset in (-1, 0, 1)
    }
)

_QUERY_DATES = st.one_of(
    st.dates(min_value=date(2026, 2, 1), max_value=date(2027, 11, 30)),
    st.sampled_from(_DST_TRANSITION_DATES),
)
_NOW_MINUTES = st.sampled_from([0, 30, 59])


def _utc_transitions(tz_name: str) -> tuple[datetime, ...]:
    """Every UTC instant in the calendar range at which ``tz_name`` shifts.

    Derived from zoneinfo, not tabulated, because the instant is per zone
    and a table would silently rot: US Pacific springs forward at 10:00
    UTC but US Eastern at 07:00, Europe/Berlin at 01:00 and
    Australia/Sydney at 16:00, so one hardcoded instant straddles the
    transition for at most one zone.
    """
    tz = ZoneInfo(tz_name)
    minute = timedelta(minutes=1)
    found: list[datetime] = []
    probe = datetime.combine(CAL_START, time(0), tzinfo=UTC)
    end = datetime.combine(CAL_END, time(0), tzinfo=UTC)
    while probe < end:
        following = min(probe + timedelta(days=1), end)
        before = probe.astimezone(tz).utcoffset()
        if before != following.astimezone(tz).utcoffset():
            low, high = 0, int((following - probe) / minute)
            while high - low > 1:
                mid = (low + high) // 2
                if (probe + mid * minute).astimezone(tz).utcoffset() == before:
                    low = mid
                else:
                    high = mid
            found.append(probe + high * minute)
        probe = following
    return tuple(found)


_ZONE_TRANSITIONS = {tz_name: _utc_transitions(tz_name) for tz_name in TIMEZONES}
_DST_ZONES = sorted(
    tz_name for tz_name, transitions in _ZONE_TRANSITIONS.items() if transitions
)
# How far either side of a transition the coupled arm places ``now``.
_STRADDLE_SPAN_S = 3 * 3600


def _straddles_transition(tz_name: str, now: datetime) -> bool:
    """Is ``now`` within an hour of one of ``tz_name``'s own transitions?"""
    return any(
        abs(now - transition) <= timedelta(hours=1)
        for transition in _ZONE_TRANSITIONS[tz_name]
    )


@st.composite
def _zone_and_now(draw: st.DrawFn) -> tuple[str, datetime]:
    """A zone paired with a UTC ``now``, half of them near a transition.

    The zone, the date and the time of day were drawn INDEPENDENTLY, so
    ``now`` landed within an hour of that zone's own transition on only
    0.36% of draws (146/40000) -- 0.14 expected hits across a 40-example
    run. One arm now draws the zone, then one of THAT zone's transition
    instants, then an offset either side of it, so ``now`` sits before, on
    and after the transition; the other arm keeps the independent draws so
    unremarkable instants stay covered. Measured after the change: 41%
    of 1000 draws straddle, and 20-55% (8-22 of 40, never zero) across ten fresh
    40-example runs, of which 12-45% also pin a window boundary ON the
    straddling instant.
    """
    if draw(st.booleans()):
        tz_name = draw(st.sampled_from(_DST_ZONES))
        transition = draw(st.sampled_from(_ZONE_TRANSITIONS[tz_name]))
        offset = draw(
            st.sampled_from([-_STRADDLE_SPAN_S, -3600, -1, 0, 1, 3600])
            | st.integers(min_value=-_STRADDLE_SPAN_S, max_value=_STRADDLE_SPAN_S)
        )
        return tz_name, transition + timedelta(seconds=offset)
    tz_name = draw(st.sampled_from(TIMEZONES))
    now = datetime.combine(
        draw(_QUERY_DATES),
        time(draw(st.integers(min_value=0, max_value=23)), draw(_NOW_MINUTES)),
        tzinfo=UTC,
    )
    return tz_name, now


def _boundary_dep_secs(target: datetime, tz: ZoneInfo, query_date: date) -> int:
    """A dep_secs placing one service day's departure EXACTLY on ``target``.

    Service-day anchors are ~24h apart, so some day within a few days of
    the query date puts ``target`` at a representable [0, 30h) offset.
    """
    for offset in range(-2, 7):
        service_date = query_date + timedelta(days=offset)
        secs = (target - _oracle_anchor_utc(service_date, tz)).total_seconds()
        if 0 <= secs < 30 * 3600 and secs == int(secs):
            return int(secs)
    raise AssertionError(f"no representable boundary dep_secs for {target}")


@settings(
    max_examples=40,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    zone_and_now=_zone_and_now(),
    dep_secs=st.integers(min_value=0, max_value=30 * 3600 - 1),
    lookahead_hours=st.integers(min_value=1, max_value=72),
    # Pin the departure to EXACTLY `now` or EXACTLY `now + lookahead` on a
    # drawn fraction of examples: uniform dep_secs draws essentially never
    # sample the window boundary, so the >= / <= comparisons were only
    # tested strictly inside the window.
    pin=st.sampled_from(["none", "lower", "upper"]),
    limit=st.integers(min_value=1, max_value=3),
)
def test_departures_match_elapsed_seconds_oracle(
    *,
    zone_and_now: tuple[str, datetime],
    dep_secs: int,
    lookahead_hours: int,
    pin: str,
    limit: int,
) -> None:
    tz_name, now = zone_and_now
    query_date = now.date()
    tz = ZoneInfo(tz_name)
    straddles = _straddles_transition(tz_name, now)
    event(f"now straddles this zone's own transition: {straddles}")
    event(
        f"window boundary pinned at a straddling instant: {straddles and pin != 'none'}"
    )
    lookahead = timedelta(hours=lookahead_hours)
    if pin == "lower":
        dep_secs = _boundary_dep_secs(now, tz, query_date)
    elif pin == "upper":
        dep_secs = _boundary_dep_secs(now + lookahead, tz, query_date)
    index = _single_trip_index(tz_name, dep_secs)
    try:
        got = {
            dep.departure
            for dep in index.upcoming_departures(["S1"], None, now, lookahead, 1000)
        }
        # Oracle: every active service day whose anchor+secs falls in the window.
        expected = set()
        for offset in range(-2, lookahead_hours // 24 + 3):
            service_date = query_date + timedelta(days=offset)
            if not (CAL_START <= service_date <= CAL_END):
                continue
            instant = _oracle_anchor_utc(service_date, tz) + timedelta(seconds=dep_secs)
            if now <= instant <= now + lookahead:
                expected.add(instant)
        assert got == expected
        # The window boundary is INCLUSIVE at both ends: the pinned instant
        # must itself be returned (non-vacuous by construction).
        if pin == "lower":
            assert now in got
        elif pin == "upper":
            assert now + lookahead in got
        # Per-stop limit law: a small limit keeps exactly the NEAREST-N of
        # the oracle set, in order -- never the farthest N.
        limited = index.upcoming_departures(["S1"], None, now, lookahead, limit)
        assert [dep.departure for dep in limited] == sorted(expected)[:limit]
    finally:
        index.close()


# Garbage for ONE time component: letters, non-ASCII digits (the
# ASCII-only hole), sign prefixes, a decimal point, and whitespace. ASCII
# digits are excluded because any count of them in any component is VALID
# GTFS ("8:0:0", "0008:00:00") -- generating them would be a broken oracle.
_TIME_GARBAGE = st.one_of(
    st.text(
        alphabet=st.characters(
            categories=["L", "N"],
            exclude_characters="0123456789",
            include_characters="+-. \t",
        ),
        min_size=1,
        max_size=8,
    ),
    # Sampled explicitly as well: free text draws non-ASCII digits and sign
    # prefixes only rarely, and those are the exact forms a bare int()
    # silently accepted.
    st.sampled_from(
        ["\u0660\u0668", "\uff10\uff18", "+8", "-1", "-0", "1_0", "0 8", " 8 "]
    ),
)


@given(
    hours=st.integers(min_value=0, max_value=500),
    minutes=st.integers(min_value=0, max_value=59),
    seconds=st.integers(min_value=0, max_value=59),
    pad=st.tuples(st.booleans(), st.booleans(), st.booleans()),
)
def test_parse_gtfs_time_matches_component_oracle(
    hours: int, minutes: int, seconds: int, pad: tuple[bool, bool, bool]
) -> None:
    """Oracle test (there is no formatter inverse to round-trip against):
    any zero-padding combination of any in-range components parses to the
    arithmetic the GTFS spec defines.
    """
    # Single-digit UNPADDED components ("8:0:0") are valid GTFS -- int()
    # accepts them and real feeds ship them. Hours are deliberately drawn
    # well past 47: a service day may run arbitrarily far past midnight,
    # so the function has no hour ceiling to find.
    cells = tuple(
        f"{component:02d}" if padded else str(component)
        for component, padded in zip((hours, minutes, seconds), pad, strict=True)
    )
    assert parse_gtfs_time(":".join(cells)) == hours * 3600 + minutes * 60 + seconds


@given(garbage=_TIME_GARBAGE, position=st.integers(min_value=0, max_value=2))
def test_parse_gtfs_time_rejects_garbage_in_any_component(
    garbage: str, position: int
) -> None:
    """Garbage in ANY of the three components is rejected, not just the hour
    -- a validation gap in minutes or seconds would otherwise be invisible.
    """
    cells = ["00", "00", "00"]
    cells[position] = garbage
    with pytest.raises(FeedParseError):
        parse_gtfs_time(":".join(cells))


@given(
    value=st.integers(min_value=60, max_value=999),
    in_seconds=st.booleans(),
    pad=st.booleans(),
)
def test_parse_gtfs_time_rejects_out_of_range_minutes_and_seconds(
    value: int, in_seconds: bool, pad: bool
) -> None:
    """Minutes and seconds are bounded to [0, 60) even though they are
    spelled in valid ASCII digits (subsumes the hand-written "08:75:00"/
    "08:00:99" cases). Hours have no such bound.
    """
    cell = f"{value:02d}" if pad else str(value)
    bad = f"08:{cell}:00" if not in_seconds else f"08:00:{cell}"
    with pytest.raises(FeedParseError):
        parse_gtfs_time(bad)


@given(
    components=st.lists(
        st.integers(min_value=0, max_value=59).map(lambda n: f"{n:02d}"),
        min_size=0,
        max_size=6,
    ).filter(lambda parts: len(parts) != 3)
)
def test_parse_gtfs_time_rejects_wrong_arity(components: list[str]) -> None:
    """Exactly three colon-separated components, by explicit check rather
    than by an incidental generator-unpack ValueError: "08:00" and
    "1:2:3:4" are rejected, and a blank cell stays None (not an arity
    failure).
    """
    value = ":".join(components)
    if not value:
        assert parse_gtfs_time(value) is None
        return
    with pytest.raises(FeedParseError):
        parse_gtfs_time(value)


@given(
    whole=st.integers(min_value=0, max_value=59),
    frac=st.integers(min_value=1, max_value=999),
    position=st.integers(min_value=0, max_value=2),
)
def test_parse_gtfs_time_rejects_fractional_components(
    whole: int, frac: int, position: int
) -> None:
    """GTFS times have no sub-second resolution in any component."""
    cells = ["00", "00", "00"]
    cells[position] = f"{whole}.{frac}"
    with pytest.raises(FeedParseError):
        parse_gtfs_time(":".join(cells))


# CPython caps int-string conversion at 4300 digits by default, so a cell
# can be nothing but ASCII digits and still refuse to convert. No other
# generator in this suite draws strings that long, so the boundary is drawn
# explicitly: the last accepted lengths, the first rejected ones, and a few
# thousand digits past the cap.
_DIGIT_LIMIT = sys.get_int_max_str_digits()
_CONVERTIBLE_LENGTHS = st.sampled_from([_DIGIT_LIMIT - 1, _DIGIT_LIMIT])
_UNCONVERTIBLE_LENGTHS = st.sampled_from(
    [_DIGIT_LIMIT + 1, _DIGIT_LIMIT + 2, _DIGIT_LIMIT + 3000]
)


# Constructive: one below the quotient, so adding any minutes and seconds
# still cannot cross the ceiling. Filtering afterwards would discard draws.
_MAX_STORABLE_HOUR = _SQLITE_INT_MAX // 3600 - 1


@settings(max_examples=25, deadline=None)
@given(
    hours=st.integers(min_value=0, max_value=_MAX_STORABLE_HOUR),
    minutes=st.integers(min_value=0, max_value=59),
    seconds=st.integers(min_value=0, max_value=59),
)
def test_parse_gtfs_time_accepts_any_storable_hour(
    hours: int, minutes: int, seconds: int
) -> None:
    """GTFS does not cap the hour and neither does the parser -- up to the
    point where the resulting SECONDS stop fitting in a SQLite INTEGER.

    The components convert long before their sum is storable (an 18-digit
    hour is a fine int and an impossible column value), so the ceiling has
    to sit on the total. Hours past 23 are the normal case here: service
    days run past midnight.
    """
    assert (
        parse_gtfs_time(f"{hours}:{minutes:02d}:{seconds:02d}")
        == hours * 3600 + minutes * 60 + seconds
    )


def test_parse_gtfs_time_storable_boundary_is_exact() -> None:
    """The last storable instant parses and the next one does not."""
    assert parse_gtfs_time("2562047788015215:30:07") == _SQLITE_INT_MAX
    with pytest.raises(FeedParseError):
        parse_gtfs_time("2562047788015215:30:08")


@settings(max_examples=10, deadline=None)
@given(length=_UNCONVERTIBLE_LENGTHS, position=st.integers(min_value=0, max_value=2))
def test_parse_gtfs_time_rejects_components_past_the_digit_limit(
    length: int, position: int
) -> None:
    """Past the cap, any component is rejected the way every other
    unparseable component is -- FeedParseError, never the raw ValueError
    int() raises (which callers catching FeedParseError would miss).
    """
    cells = ["00", "00", "00"]
    cells[position] = "1" * length
    with pytest.raises(FeedParseError):
        parse_gtfs_time(":".join(cells))


@settings(max_examples=10, deadline=None)
@given(length=st.one_of(_CONVERTIBLE_LENGTHS, _UNCONVERTIBLE_LENGTHS))
def test_lenient_helpers_answer_none_across_the_digit_limit(length: int) -> None:
    """The lenient helpers answer, never raise, on both sides of the cap.

    Every length here is thousands of digits past what a SQLite INTEGER
    holds, so the answer is None on both sides: a convertible 4299-digit int
    is still not a storable one, and conflating the two is what let a
    descriptive cell abort a build with OverflowError. _lenient_date rejects
    them all on length alone.
    """
    cell = "1" * length
    assert _lenient_int(cell) is None
    assert _lenient_date(cell) is None


@settings(max_examples=50, deadline=None)
@given(
    value=st.integers(min_value=0, max_value=2**70),
    field=st.sampled_from(["stop_sequence", "headway_secs", "exception_type"]),
)
def test_int_helpers_split_at_the_storable_ceiling(value: int, field: str) -> None:
    """Across the SQLite INTEGER ceiling the two helpers keep their kinds:
    the descriptive one degrades to None, the structural one raises. Neither
    may hand back an int the index cannot store.
    """
    cell = str(value)
    if value <= _SQLITE_INT_MAX:
        assert _lenient_int(cell) == value
        assert _strict_int(cell, field) == value
    else:
        assert _lenient_int(cell) is None
        with pytest.raises(FeedParseError):
            _strict_int(cell, field)


@given(
    zone_lat=st.floats(min_value=-84.0, max_value=84.0),
    zone_lon=st.floats(min_value=-179.0, max_value=179.0),
    radius_m=st.floats(min_value=1.0, max_value=100_000.0),
    dlat=st.floats(min_value=-2.0, max_value=2.0),
    dlon=st.floats(min_value=-2.0, max_value=2.0),
)
def test_in_circle_equivalent_to_exact_distance(
    zone_lat: float, zone_lon: float, radius_m: float, dlat: float, dlon: float
) -> None:
    zone = Circle(latitude=zone_lat, longitude=zone_lon, radius_m=radius_m)
    lat, lon = zone_lat + dlat, zone_lon + dlon
    # The bbox prefilter may only admit candidates, never change the answer.
    assert in_circle(zone, lat, lon) == (
        great_circle_m(zone_lat, zone_lon, lat, lon) <= radius_m
    )


def _normalize_lon(lon_deg: float) -> float:
    """Wrap a longitude to (-180, 180], matching real-world GPS coordinates."""
    return (lon_deg + 180.0) % 360.0 - 180.0


def _point_at(
    lat: float, lon: float, bearing_deg: float, distance_m: float
) -> tuple[float, float]:
    """Exact spherical destination point (independent forward great-circle formula).

    The returned longitude is normalized to (-180, 180] -- real-world
    coordinates are always normalized, and an earlier version of this helper
    returned the raw (potentially >180 or <-180) angle, which is precisely
    why ``test_bbox_safety_factor_admits_boundary_points`` never tripped the
    dateline-wraparound bug in ``in_circle``'s bbox prefilter (Task 15R-b
    item 1): an unnormalized point near +180 landing at e.g. 180.4 degrees
    never lands anywhere close to a zone whose longitude is a normalized
    -179.6, so the naive linear bbox comparison happened to still "work" by
    accident.
    """
    radius = 6_371_000.0  # must match _geo._EARTH_RADIUS_M
    delta = distance_m / radius
    theta = math.radians(bearing_deg)
    phi1 = math.radians(lat)
    lambda1 = math.radians(lon)
    phi2 = math.asin(
        math.sin(phi1) * math.cos(delta)
        + math.cos(phi1) * math.sin(delta) * math.cos(theta)
    )
    lambda2 = lambda1 + math.atan2(
        math.sin(theta) * math.sin(delta) * math.cos(phi1),
        math.cos(delta) - math.sin(phi1) * math.sin(phi2),
    )
    return math.degrees(phi2), _normalize_lon(math.degrees(lambda2))


@settings(max_examples=500)
@given(
    zone_lat=st.floats(min_value=-84.0, max_value=84.0),
    zone_lon=st.floats(min_value=-179.0, max_value=179.0),
    radius_m=st.floats(min_value=1.0, max_value=100_000.0),
    bearing=st.floats(min_value=0.0, max_value=360.0),
    fraction=st.floats(min_value=0.90, max_value=0.999),
)
def test_bbox_safety_factor_admits_boundary_points(
    zone_lat: float, zone_lon: float, radius_m: float, bearing: float, fraction: float
) -> None:
    """Stress the 1.01 prefilter padding: points just inside the true circle
    boundary, at any bearing/latitude/radius, must NEVER be excluded. If this
    ever fails, the shrunk counterexample tells us the padding is too small --
    raise _BBOX_SAFETY rather than weakening the test.
    """
    zone = Circle(latitude=zone_lat, longitude=zone_lon, radius_m=radius_m)
    lat, lon = _point_at(zone_lat, zone_lon, bearing, fraction * radius_m)
    assert in_circle(zone, lat, lon)


# Zone longitude close enough to +-180 that an eastbound/westbound point a
# fraction of the radius away crosses the antimeridian and wraps sign.
_ZONE_LON_NEAR_DATELINE = st.builds(
    lambda abs_lon, sign: abs_lon * sign,
    st.floats(min_value=178.0, max_value=179.9),
    st.sampled_from([1.0, -1.0]),
)


@settings(max_examples=200, deadline=None)
@given(
    zone_lat=st.floats(min_value=-60.0, max_value=60.0),
    zone_lon=_ZONE_LON_NEAR_DATELINE,
    radius_m=st.floats(min_value=10_000.0, max_value=100_000.0),
    bearing=st.sampled_from(
        [90.0, 270.0]
    ),  # due east / due west: crosses the antimeridian
    # Capped at 0.995 (not 0.999) so the true-distance sanity check below has
    # headroom over floating-point rounding in the independent _point_at oracle.
    fraction=st.floats(min_value=0.90, max_value=0.995),
)
def test_in_circle_admits_points_across_the_antimeridian(
    zone_lat: float,
    zone_lon: float,
    radius_m: float,
    bearing: float,
    fraction: float,
) -> None:
    """Task 15R-b item 1: zones sitting near +-180 longitude, with a point a
    true distance well inside the radius but on the OTHER side of the
    antimeridian (e.g. zone at 179.5, point at -179.9), must still be
    admitted. ``in_circle``'s bbox prefilter compared raw (non-wrapped)
    longitude deltas, so a point that wrapped from ~180.4 to ~-179.6 looked
    (falsely) like it was ~360 degrees away instead of ~0.8 degrees away,
    and got rejected by the prefilter before the distance ever ran.

    Falsifying example captured pre-fix (verbatim, via a standalone repro
    script, not shrunk by hypothesis): zone_lat=20.0, zone_lon=179.5,
    radius_m=100_000.0, bearing=90.0 (due east), fraction=0.95 ->
    point normalizes to lon=-179.590823..., true distance=95000.0m (0.95 *
    radius, i.e. comfortably inside) but ``in_circle`` returned False.
    """
    zone = Circle(latitude=zone_lat, longitude=zone_lon, radius_m=radius_m)
    lat, lon = _point_at(zone_lat, zone_lon, bearing, fraction * radius_m)
    # Sanity-check the oracle itself: the point must actually be well inside
    # the circle by true great-circle distance, independent of in_circle.
    true_distance = great_circle_m(zone_lat, zone_lon, lat, lon)
    assert true_distance <= 0.999 * radius_m
    assert in_circle(zone, lat, lon)


# Each drawn exception date carries a ROLE, so the added/removed/both
# partition is constructed rather than left to two independent date draws
# colliding by chance (which put a date in both lists on ~4% of examples).
_EXCEPTION_ROLES = st.lists(
    st.tuples(
        st.dates(min_value=CAL_START, max_value=CAL_END),
        st.sampled_from(["added", "removed", "both"]),
    ),
    max_size=3,
    unique_by=lambda pair: pair[0],
)


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    weekdays=st.lists(st.booleans(), min_size=7, max_size=7),
    exceptions=_EXCEPTION_ROLES,
    free_probe=st.dates(min_value=date(2025, 12, 1), max_value=date(2028, 1, 31)),
    # Probe an EXCEPTION date on a drawn majority of examples (same trick as
    # test_departures_match_elapsed_seconds_oracle's `pin`): a free date draw
    # landed on one of at most three exception dates in a two-year range on
    # ~7% of examples, so the override paths were almost never reached.
    probe_on_exception=st.integers(min_value=0, max_value=9),
    probe_pick=st.integers(min_value=0, max_value=2),
)
def test_active_service_ids_matches_naive_oracle(
    weekdays: list[bool],
    exceptions: list[tuple[date, str]],
    free_probe: date,
    probe_on_exception: int,
    probe_pick: int,
) -> None:
    added = [d for d, role in exceptions if role in ("added", "both")]
    removed = [d for d, role in exceptions if role in ("removed", "both")]
    probe = free_probe
    if exceptions and probe_on_exception < 7:
        probe = exceptions[probe_pick % len(exceptions)][0]
    event(f"probe on exception date: {probe in set(added) | set(removed)}")
    event(f"probe added AND removed: {probe in set(added) & set(removed)}")
    bits = ",".join("1" if flag else "0" for flag in weekdays)
    # A date may be drawn as BOTH added and removed -- a real producer error
    # GTFS leaves undefined. The oracle below encodes the library's
    # documented resolution (two passes, removed wins) instead of filtering
    # the collision out of the generated data.
    exceptions = [(d, 1) for d in added] + [(d, 2) for d in removed]
    exception_rows = "".join(
        f"SVC,{d.strftime('%Y%m%d')},{etype}\n" for d, etype in exceptions
    )
    files = {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\nA1,T,https://e.com,UTC\n"
        ),
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,Stop,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,L,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,SVC,T1,H\n",
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            f"SVC,{bits},{CAL_START.strftime('%Y%m%d')},{CAL_END.strftime('%Y%m%d')}\n"
        ),
        "calendar_dates.txt": "service_id,date,exception_type\n" + exception_rows,
    }
    index = _build_index_from_files(files)
    try:
        # Naive oracle, restated from the GTFS rules plus the library's
        # documented removed-wins tiebreak for a date carrying both
        # exception types (static_index.active_service_ids's two passes).
        in_range = CAL_START <= probe <= CAL_END
        base_active = in_range and weekdays[probe.weekday()]
        if probe in set(removed):
            oracle_active = False
        elif probe in set(added):
            oracle_active = True
        else:
            oracle_active = base_active
        assert index.active_service_ids(probe) == ({"SVC"} if oracle_active else set())
    finally:
        index.close()


# --- messy-format properties (Task 13b) ---


# Localized entries with an OPTIONAL "text" key: real GBFS documents ship
# entries missing text, and the selected entry must then yield None -- never
# the literal string "None" (the pre-0.3.0 str() coercion bug).
def _localized_entry(language: st.SearchStrategy[str]) -> st.SearchStrategy[dict]:
    return st.fixed_dictionaries(
        {"language": language},
        optional={"text": st.text(min_size=1, max_size=20)},
    )


# Keys, string leaves, and one whole list arm are biased toward the GBFS
# localized-entry schema:
# with free-form text keys only, 0 of 500 draws carried a "language" key at
# all, so _localized's preferred-language branch was unreachable from here.
_JSONISH = st.recursive(
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False)
    | st.sampled_from(["en", "fr", "de", "Dock A", ""])
    | st.text(max_size=20),
    lambda children: (
        st.lists(children, max_size=4)
        | st.lists(_localized_entry(st.sampled_from(["en", "fr", "de"])), max_size=3)
        | st.dictionaries(
            st.sampled_from(["language", "text", "name"]) | st.text(max_size=8),
            children,
            max_size=4,
        )
    ),
    max_leaves=10,
)


@pytest.mark.parametrize("tag", ["en", "EN", "en-US", "en_GB"])
def test_localized_prefers_any_english_tag(tag: str) -> None:
    """GBFS and GTFS-RT share one preference: a tag names English by its
    primary subtag, so "en-US" is English for GBFS text as for GTFS-RT."""
    value = [{"text": "Hallo", "language": "de"}, {"text": "Hi", "language": tag}]
    assert _localized(value) == "Hi"


@given(value=_JSONISH)
def test_localized_is_total(value: object) -> None:
    """Any JSON value yields a string or None, never a raise. The event
    tags record how often a draw actually reaches the preferred-language
    branch (it was 0% before the schema bias above).
    """
    entries = (
        [entry for entry in value if isinstance(entry, dict)]
        if isinstance(value, list)
        else []
    )
    event(
        f"localized: entry with a language key: {any('language' in e for e in entries)}"
    )
    # "en" is the library's GBFS_LANGUAGE_PREFERENCE.
    preferred = any(entry.get("language") == "en" for entry in entries)
    event(f"localized: preferred-language branch: {preferred}")
    result = _localized(value)
    assert result is None or isinstance(result, str)


@given(
    entries=st.lists(
        _localized_entry(st.sampled_from(["de", "fr", "es", " de", " "])),
        min_size=1,
        max_size=4,
    ),
    en_entry=_localized_entry(st.sampled_from(["en", " en", "en-US\t"])),
    include_en=st.booleans(),
)
def test_localized_prefers_en_else_first(
    entries: list[dict], en_entry: dict, include_en: bool
) -> None:
    """The preferred language's usable text (a non-blank string), else the
    first usable entry's; an entry without one is skipped, never shown as
    "None"."""
    payload = list(entries)
    if include_en:
        payload.insert(len(payload) // 2, en_entry)

    def usable(entry: dict) -> str | None:
        text = entry.get("text")
        return as_read(text) if isinstance(text, str) else None

    expected = (usable(en_entry) if include_en else None) or next(
        (text for entry in payload if (text := usable(entry))), None
    )
    assert _localized(payload) == expected


def test_localized_entry_without_text_is_none() -> None:
    """Deterministic regression for the "None"-string bug: an entry lacking
    "text" (or carrying an explicit null) yields None on BOTH the
    preferred-language branch and the first-entry fallback.
    """
    assert _localized([{"language": "en"}]) is None  # preferred-language branch
    assert _localized([{"language": "de"}]) is None  # first-entry fallback
    assert _localized([{"language": "en", "text": None}]) is None
    assert _localized([{"language": "de"}, {"language": "en", "text": "x"}]) == "x"


@given(
    left=st.lists(st.integers(0, 20), min_size=1, max_size=4),
    right=st.lists(st.integers(0, 20), min_size=1, max_size=4),
)
def test_version_key_orders_like_its_components(
    left: list[int], right: list[int]
) -> None:
    """The ordering law GbfsFeedHandle.create relies on to pick the newest
    version: comparing two dotted version strings through _version_key
    agrees with comparing their component tuples (so "2.3" < "2.3.1" and
    "9.5" < "10.0", lexicographic string order notwithstanding).
    """
    key_left = _version_key(".".join(str(part) for part in left))
    key_right = _version_key(".".join(str(part) for part in right))
    assert key_left[0] == _trimmed(left)
    assert (key_left < key_right) is (_trimmed(left) < _trimmed(right))
    assert (key_left == key_right) is (_trimmed(left) == _trimmed(right))


def _trimmed(parts: list[int]) -> tuple[int, ...]:
    """A version's components without trailing zeros: 3 == 3.0 == 3.0.0."""
    trimmed = list(parts)
    while len(trimmed) > 1 and trimmed[-1] == 0:
        trimmed.pop()
    return tuple(trimmed)


@given(
    left=st.lists(st.integers(0, 20), min_size=1, max_size=4),
    right=st.lists(st.integers(0, 20), min_size=1, max_size=4),
    label=st.sampled_from(["RC", "rc", "beta", "alpha"]),
    number=st.sampled_from(["", "1", "2", "10"]),
)
def test_a_pre_release_ranks_just_below_its_release_whatever_the_versions(
    left: list[int], right: list[int], label: str, number: str
) -> None:
    """A pre-release (X.Y-RC, X.Y-RC2) ranks by its numeric version, just
    below that version's release: above every lower release, below every
    release from its own on."""
    base = ".".join(str(part) for part in left)
    other = ".".join(str(part) for part in right)
    pre = _version_key(f"{base}-{label}{number}")
    assert pre < _version_key(base)
    if _trimmed(right) < _trimmed(left):
        assert _version_key(other) < pre
    else:
        assert pre < _version_key(other)


@given(version=st.text(max_size=12), other=st.text(max_size=12))
def test_version_key_is_total(version: str, other: str) -> None:
    """Catalog junk never raises, and ANY two keys stay mutually
    comparable -- create() sorts a whole version list by this key, so one
    unparseable entry must not break the sort with a TypeError.
    """
    key, other_key = _version_key(version), _version_key(other)
    assert key < other_key or other_key <= key


def test_version_key_orders_numerically() -> None:
    assert _version_key("10.0") > _version_key("9.5")
    assert _version_key("3.0") > _version_key("2.3")


# Duck-typed catalog stand-ins: create() only reads these attributes, and
# defining them here keeps this property independent of catalog parsing.
class _StubEndpoint:
    def __init__(self, name: str | None, url: str | None) -> None:
        self.name = name
        self.url = url
        self.language: str | None = None


class _StubVersion:
    def __init__(self, version: str, endpoints: list[_StubEndpoint]) -> None:
        self.version = version
        self.endpoints = endpoints


class _StubCatalog:
    def __init__(self, feed: object) -> None:
        self._feed = feed

    async def get_gbfs_feed(self, feed_id: str) -> object:
        return self._feed


class _StubClient:
    def __init__(self, feed: object) -> None:
        self.catalog = _StubCatalog(feed)


@given(
    versions=st.lists(
        st.tuples(
            st.lists(st.integers(0, 9), min_size=1, max_size=3),
            st.booleans(),
        ),
        min_size=1,
        max_size=5,
        unique_by=lambda item: tuple(item[0]),
    )
)
def test_create_picks_newest_version_that_has_endpoints(
    versions: list[tuple[list[int], bool]],
) -> None:
    """create() resolves the _version_key-MAXIMAL version that actually
    carries endpoints -- a newer version listing none must not shadow an
    older one that does, and a feed with no endpoints anywhere resolves to
    an empty table rather than raising.
    """
    stub_versions = [
        _StubVersion(
            ".".join(str(part) for part in parts),
            [_StubEndpoint("station_information", f"https://e.com/{index}")]
            if has_endpoints
            else [],
        )
        for index, (parts, has_endpoints) in enumerate(versions)
    ]
    feed = _StubVersion("feed", [])  # any object carrying .versions below
    feed.versions = stub_versions  # type: ignore[attr-defined]
    client = _StubClient(feed)
    handle = asyncio.run(GbfsFeedHandle.create(client, "f"))  # type: ignore[arg-type]
    usable = [
        (
            _trimmed(parts),
            ".".join(str(part) for part in parts),
            f"https://e.com/{index}",
        )
        for index, (parts, has_endpoints) in enumerate(versions)
        if has_endpoints
    ]
    # Equal-ranked versions ("1" and "1.0") are told apart by their text.
    expected = {"station_information": max(usable)[2]} if usable else {}
    assert handle._endpoints == expected


@given(
    versions=st.lists(
        st.tuples(
            st.sampled_from(["3", "3.0", "3.0.0", "3.0-RC", "3-RC", "2.3", "junk"]),
            st.sampled_from(["https://e.com/a", "https://e.com/b", None]),
        ),
        min_size=1,
        max_size=6,
    ),
    data=st.data(),
)
def test_create_picks_the_same_version_whatever_the_catalog_order(
    versions: list[tuple[str, str | None]], data: st.DataObject
) -> None:
    """Versions that rank the same ("3.0" and "3.0.0"), or that repeat with
    other endpoints, never leave the choice to the catalog's listing order:
    every order of the same versions resolves the same endpoints."""

    def resolve(order: list[tuple[str, str | None]]) -> dict[str, str]:
        feed = _StubVersion("feed", [])
        feed.versions = [  # type: ignore[attr-defined]
            _StubVersion(version, [_StubEndpoint("station_information", url)])
            for version, url in order
        ]
        handle = asyncio.run(GbfsFeedHandle.create(_StubClient(feed), "f"))  # type: ignore[arg-type]
        return handle._endpoints

    shuffled = data.draw(st.permutations(versions))
    assert resolve(shuffled) == resolve(versions) == resolve(versions[::-1])


# Text at the edge of the blank rule, drawn often so every run meets it:
# characters at or below U+0020 alone are blank (U+001B among them); other
# Unicode whitespace is the value's; a padded id reads trimmed.
_EDGE_TEXT = ["\x1b", " \t", "\x00", "\u3000", "\xa0", " S1"]


# Station ids distinct as read (trimmed): two rows naming one station are a
# different property's concern.
_STATION_IDS = st.lists(
    st.text(min_size=1, max_size=6) | st.sampled_from(_EDGE_TEXT),
    max_size=5,
    unique_by=trim,
)


@given(info_ids=_STATION_IDS, status_ids=_STATION_IDS, data=st.data())
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_station_merge_invariants(
    info_ids: list[str], status_ids: list[str], data: st.DataObject
) -> None:
    """Merged stations: ids come only from information, read trimmed (a
    blank one is no id); never raises; every shared id carries EXACTLY the
    drawn status-row values -- including the
    2.x ``num_bikes_available`` vs 3.x ``num_vehicles_available`` fallback
    (a present-but-null num_bikes_available key must NOT fall through).
    """
    info_rows = [
        {
            "station_id": sid,
            "name": data.draw(st.text(max_size=10) | st.none()),
            "lat": data.draw(st.floats(-85, 85) | st.none()),
            "lon": data.draw(st.floats(-179, 179) | st.none()),
        }
        for sid in info_ids
    ]
    status_rows: list[dict[str, object]] = []
    expected_status: dict[str, tuple[int | None, bool | None]] = {}
    for sid in status_ids:
        row: dict[str, object] = {"station_id": sid}
        bikes_keys = data.draw(st.sampled_from(["bikes", "vehicles", "both", "none"]))
        bikes_value = data.draw(st.integers(0, 50) | st.none())
        vehicles_value = data.draw(st.integers(0, 50) | st.none())
        if bikes_keys in ("bikes", "both"):
            row["num_bikes_available"] = bikes_value
        if bikes_keys in ("vehicles", "both"):
            row["num_vehicles_available"] = vehicles_value
        renting = data.draw(st.sampled_from([0, 1, True, False]) | st.none())
        row["is_renting"] = renting
        status_rows.append(row)
        # Oracle from the drawn values: dict.get semantics mean a PRESENT
        # num_bikes_available key wins even when its value is null; the
        # num_vehicles_available fallback applies only when the 2.x key is
        # absent entirely. is_renting: 0/1/bool coerce, null stays None.
        expected_bikes = (
            bikes_value
            if bikes_keys in ("bikes", "both")
            else vehicles_value
            if bikes_keys == "vehicles"
            else None
        )
        expected_status[as_read(sid) or ""] = (
            expected_bikes,
            None if renting is None else bool(renting),
        )
    handle = _gbfs_handle(
        {
            "station_information": {"stations": info_rows},
            "station_status": {"stations": status_rows},
        }
    )
    stations = asyncio.run(handle.get_stations())
    # An id is read trimmed; a blank one is no id: skipped.
    usable_ids = [read for sid in info_ids if (read := as_read(sid)) is not None]
    assert {s.id for s in stations} == set(usable_ids)
    by_id = {s.id: s for s in stations}
    for sid in usable_ids:
        station = by_id[sid]
        if sid in expected_status:
            expected_bikes, expected_renting = expected_status[sid]
            assert station.bikes_available == expected_bikes
            assert station.is_renting is expected_renting
        else:
            # No status row at all: everything status-derived is unknown.
            assert station.bikes_available is None
            assert station.is_renting is None


def _maybe_fill_vehicle_entity(
    entity: gtfs_realtime_pb2.FeedEntity, data: st.DataObject
) -> dict[str, object]:
    """Fill a vehicle entity; return its expected descriptive surface.

    Every vehicle entity surfaces, positioned or not. Draws exercise the
    whole VehiclePosition descriptive surface: position presence,
    current_status across EVERY protobuf value and absent, congestion
    across every value and absent, stop_id / current_stop_sequence
    presence, and license_plate. The expected values restate the spec
    from the drawn values: current_status is "Ignored if
    current_stop_sequence is missing" (None), and with one an unset status
    is IN_TRANSIT_TO; congestion only when set.
    """
    entity.vehicle.SetInParent()  # a vehicle entity, even with no field set
    has_position = data.draw(st.booleans())
    position: tuple[float, float] | None = None
    if has_position:
        position = (data.draw(st.floats(-90, 90)), data.draw(st.floats(-180, 180)))
        entity.vehicle.position.latitude = position[0]
        entity.vehicle.position.longitude = position[1]
    if data.draw(st.booleans()):
        entity.vehicle.trip.trip_id = data.draw(st.text(max_size=6))
    if data.draw(st.booleans()):
        entity.vehicle.vehicle.id = data.draw(st.text(max_size=6))
    license_plate = data.draw(
        st.none() | st.sampled_from(_EDGE_TEXT) | st.text(min_size=1, max_size=8)
    )
    if license_plate is not None:
        entity.vehicle.vehicle.license_plate = license_plate
    stop_id = data.draw(
        st.none() | st.sampled_from(_EDGE_TEXT) | st.text(min_size=1, max_size=6)
    )
    if stop_id is not None:
        entity.vehicle.stop_id = stop_id
    stop_sequence = data.draw(st.none() | st.integers(0, 50))
    if stop_sequence is not None:
        entity.vehicle.current_stop_sequence = stop_sequence
    status_value = data.draw(
        st.none()
        | st.sampled_from(
            list(gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.values())
        )
    )
    if status_value is not None:
        entity.vehicle.current_status = status_value
    congestion_value = data.draw(
        st.none()
        | st.sampled_from(
            list(gtfs_realtime_pb2.VehiclePosition.CongestionLevel.values())
        )
    )
    if congestion_value is not None:
        entity.vehicle.congestion_level = congestion_value
    if stop_sequence is None:
        expected_status: VehicleStopStatus | None = None
    elif status_value is not None:
        expected_status = VehicleStopStatus(
            gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name(status_value)
        )
    else:
        expected_status = VehicleStopStatus.IN_TRANSIT_TO
    return {
        "position": position,
        "current_status": expected_status,
        "congestion_level": (
            CongestionLevel(
                gtfs_realtime_pb2.VehiclePosition.CongestionLevel.Name(congestion_value)
            )
            if congestion_value is not None
            else None
        ),
        # An id or plate is read trimmed, and a blank one is none.
        "stop_id": None if stop_id is None else as_read(stop_id),
        "current_stop_sequence": stop_sequence,
        "license_plate": None if license_plate is None else as_read(license_plate),
    }


# Sampled TripDescriptor.start_time values with their expected parsed
# start_secs component: absent (or blank) keys as None; garbage names no
# run (_UNREADABLE_STARTS), so its entity contributes no key at all.
_START_TIME_SAMPLES: dict[str, int | None] = {
    "": None,
    " ": None,
    "06:10:00": 22200,
    "25:00:00": 90000,
    "not-a-time": None,
}

# Sampled TripDescriptor.start_date values with their expected parsed
# start_date component: absent (or blank) keys as None; wrong-length,
# non-digit and calendar-invalid cells name no run.
_START_DATE_SAMPLES: dict[str, date | None] = {
    "": None,
    " ": None,
    "20260730": date(2026, 7, 30),
    "20261332": None,
    "2026073": None,
    "garbage!": None,
    "00000101": None,
}
_UNREADABLE_STARTS = frozenset(
    {"not-a-time", "20261332", "2026073", "garbage!", "00000101"}
)


def _maybe_fill_trip_update_entity(
    entity: gtfs_realtime_pb2.FeedEntity, data: st.DataObject
) -> tuple[
    set[tuple[str, date | None, int | None]],
    set[tuple[str, date | None, int | None]],
    set[tuple[str, date | None, int | None]],
    set[tuple[str, date | None, int | None]],
]:
    """Fill a trip_update entity; return ``(eligible, canceled, deleted,
    replaced)``: the (trip_id, start_date, start_secs) key it contributes as
    a trip entry, a cancellation, a deletion or a replacement (NEW, ADDED and
    DUPLICATED entities, any without a trip_id, and any whose start can't
    be read, contribute none). Tracking every set lets the property assert
    the parsed trips index EXACTLY (a subset check would pass on an empty
    parse). Draws exercise the full
    StopTimeUpdate surface: per-stop schedule_relationship (all valid
    values), stop_id and/or stop_sequence presence, delays, explicit times,
    the trip-level TripUpdate.delay, and start_date/start_time cells across
    valid, invalid, and absent forms.
    """
    trip_id = data.draw(st.text(max_size=6))
    entity.trip_update.trip.trip_id = trip_id
    start_time = data.draw(st.sampled_from(sorted(_START_TIME_SAMPLES)))
    if start_time:
        entity.trip_update.trip.start_time = start_time
    start_secs = _START_TIME_SAMPLES[start_time]
    start_date_cell = data.draw(st.sampled_from(sorted(_START_DATE_SAMPLES)))
    if start_date_cell:
        entity.trip_update.trip.start_date = start_date_cell
    start_date = _START_DATE_SAMPLES[start_date_cell]
    relationship = data.draw(st.sampled_from([0, 1, 2, 3, 5, 6, 7, 8]))
    entity.trip_update.trip.schedule_relationship = relationship
    if data.draw(st.booleans()):
        entity.trip_update.delay = data.draw(st.integers(-3600, 3600))
    for _ in range(data.draw(st.integers(0, 2))):
        stu = entity.trip_update.stop_time_update.add()
        stu.schedule_relationship = data.draw(st.sampled_from([0, 1, 2, 3]))
        if data.draw(st.booleans()):
            stu.stop_id = data.draw(st.text(max_size=6))
        if data.draw(st.booleans()):
            stu.stop_sequence = data.draw(st.integers(0, 50))
        if data.draw(st.booleans()):
            stu.arrival.time = data.draw(st.integers(0, 2_000_000_000))
        if data.draw(st.booleans()):
            stu.departure.delay = data.draw(st.integers(-3600, 3600))
    # A trip_id is read trimmed; a blank one is the absent "".
    trip_id = as_read(trip_id) or ""
    key = (trip_id, start_date, start_secs)
    descriptor = gtfs_realtime_pb2.TripDescriptor
    by_relationship = {
        descriptor.CANCELED: 1,
        descriptor.DELETED: 2,
        descriptor.REPLACEMENT: 3,
    }
    keys: tuple[set[tuple[str, date | None, int | None]], ...] = (
        set(),
        set(),
        set(),
        set(),
    )
    # NEW, ADDED and DUPLICATED trips (a copy is its own trip), and any
    # without a trip_id, name no scheduled run.
    extras = (descriptor.ADDED, descriptor.NEW, descriptor.DUPLICATED)
    names_no_run = bool({start_time, start_date_cell} & _UNREADABLE_STARTS)
    if trip_id and relationship not in extras and not names_no_run:
        keys[by_relationship.get(relationship, 0)].add(key)
    return keys  # type: ignore[return-value]


def _maybe_fill_alert_entity(
    entity: gtfs_realtime_pb2.FeedEntity, data: st.DataObject
) -> list[str]:
    """Fill an alert entity; return the EXACT trip_ids the parsed alert
    must carry (sorted, deduplicated, blank trip ids excluded)."""
    # Force the alert submessage to exist even when every draw below
    # declines, so the entity ALWAYS surfaces and the expected list zips
    # 1:1 with the parsed alerts.
    entity.alert.SetInParent()
    if data.draw(st.booleans()):
        translation = entity.alert.header_text.translation.add()
        translation.text = data.draw(st.text(max_size=10))
    if data.draw(st.booleans()):
        informed = entity.alert.informed_entity.add()
        informed.route_id = data.draw(st.text(max_size=6))
    trip_ids: set[str] = set()
    for _ in range(data.draw(st.integers(0, 2))):
        informed_trip = entity.alert.informed_entity.add()
        trip_id = data.draw(st.text(max_size=6))
        informed_trip.trip.trip_id = trip_id
        if (read := as_read(trip_id)) is not None:  # a blank one names no run
            trip_ids.add(read)
    if data.draw(st.booleans()):
        entity.alert.cause = data.draw(
            st.sampled_from(list(gtfs_realtime_pb2.Alert.Cause.values()))
        )
    if data.draw(st.booleans()):
        entity.alert.effect = data.draw(
            st.sampled_from(list(gtfs_realtime_pb2.Alert.Effect.values()))
        )
    if data.draw(st.booleans()):
        entity.alert.severity_level = data.draw(
            st.sampled_from(list(gtfs_realtime_pb2.Alert.SeverityLevel.values()))
        )
    return sorted(trip_ids)


def _assert_trip_update_keys(
    updates: TripUpdates,
    eligible: set[tuple[str, date | None, int | None]],
    canceled: set[tuple[str, date | None, int | None]],
    deleted: set[tuple[str, date | None, int | None]],
    replaced: set[tuple[str, date | None, int | None]],
) -> None:
    """EXACT key-set equalities (a `<=` check passed even on an empty
    parse): every eligible entity's key survives unless removed, a deletion
    wins over a cancellation, and the removal sets are exactly the drawn
    keys. A run takes one update: one both predicted and replaced keeps
    whichever came later, so only a replaced key nothing else names must
    surface as replaced."""
    assert updates.canceled_trips.isdisjoint(set(updates.trips))
    assert updates.deleted_trips == deleted
    assert updates.canceled_trips == canceled - deleted
    operating = eligible - canceled - deleted
    assert set(updates.trips) | updates.replaced_trips >= operating
    assert set(updates.trips) <= operating
    assert updates.replaced_trips <= replaced
    assert replaced - eligible - canceled - deleted <= updates.replaced_trips


def _assert_position(
    vehicle: VehiclePosition, position: tuple[float, float] | None
) -> None:
    """A vehicle has the drawn position (float32 on the wire), else none."""
    if position is None:
        assert (vehicle.latitude, vehicle.longitude) == (None, None)
    else:
        assert vehicle.latitude == pytest.approx(position[0], abs=1e-4)
        assert vehicle.longitude == pytest.approx(position[1], abs=1e-4)


@given(data=st.data())
@settings(max_examples=100, deadline=None)
def test_rt_parsers_are_total_over_field_presence(data: st.DataObject) -> None:
    """Random field-presence combinations must never crash any RT parser,
    trip entries only come from eligible entities, drawn enum values map to
    typed members (or None), and resolving any parsed entry against an
    arbitrary stop order never raises and stays inside that order.
    """
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    fillers = {
        "vehicle": _maybe_fill_vehicle_entity,
        "trip_update": _maybe_fill_trip_update_entity,
        "alert": _maybe_fill_alert_entity,
        "empty": None,
    }
    expected_vehicles: list[dict[str, object]] = []
    expected_alert_trip_ids: list[list[str]] = []
    eligible_keys: set[tuple[str, date | None, int | None]] = set()
    canceled_keys: set[tuple[str, date | None, int | None]] = set()
    deleted_keys: set[tuple[str, date | None, int | None]] = set()
    replaced_keys: set[tuple[str, date | None, int | None]] = set()
    for i in range(data.draw(st.integers(0, 4))):
        entity = msg.entity.add()
        entity.id = f"e{i}"
        kind = data.draw(st.sampled_from(list(fillers)))
        filler = fillers[kind]
        if filler is None:
            continue
        result = filler(entity, data)
        if kind == "vehicle":
            expected_vehicles.append(result)  # type: ignore[arg-type]
        elif kind == "trip_update":
            entity_keys = result
            eligible_keys |= entity_keys[0]
            canceled_keys |= entity_keys[1]
            deleted_keys |= entity_keys[2]
            replaced_keys |= entity_keys[3]
        elif kind == "alert":
            expected_alert_trip_ids.append(result)  # type: ignore[arg-type]
    vehicles = vehicles_from_message(
        msg, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert len(vehicles) == len(expected_vehicles)
    for vehicle, expected in zip(vehicles, expected_vehicles, strict=True):
        _assert_position(vehicle, expected["position"])  # type: ignore[arg-type]
        assert vehicle.occupancy_status is None or isinstance(
            vehicle.occupancy_status, OccupancyStatus
        )
        # The descriptive status surface maps EXACTLY per the drawn spec:
        # explicit status verbatim, the IN_TRANSIT_TO default only behind
        # a stop referent, and raw pass-through for the rest.
        assert vehicle.current_status is expected["current_status"]
        assert vehicle.congestion_level is expected["congestion_level"]
        assert vehicle.stop_id == expected["stop_id"]
        assert vehicle.current_stop_sequence == expected["current_stop_sequence"]
        assert vehicle.license_plate == expected["license_plate"]
        # Every drawn value is readable: a finite in-range position, no
        # start, no timestamp.
        assert vehicle.unreadable_fields == ()
    updates = trip_updates_from_message(msg)
    _assert_trip_update_keys(
        updates, eligible_keys, canceled_keys, deleted_keys, replaced_keys
    )
    # Resolution totality: any entry against any stop order never raises,
    # and its outcomes never leave that order.
    stop_calls = [
        _trip_call(
            seq,
            data.draw(st.sampled_from(["A", "B", "C"])),
            _PROP_ANCHOR + timedelta(minutes=seq),
            _PROP_ANCHOR + timedelta(minutes=seq),
        )
        for seq in sorted(data.draw(st.sets(st.integers(0, 50), max_size=4)))
    ]
    known_seqs = {call.stop_sequence for call in stop_calls}
    for entry in updates.trips.values():
        resolved = resolve_trip_predictions(entry, stop_calls)
        assert set(resolved.predictions) <= known_seqs
        assert resolved.skipped <= known_seqs
        assert resolved.skipped.isdisjoint(resolved.predictions)
    alerts = alerts_from_message(msg)  # must simply not raise
    for alert, expected_trip_ids in zip(alerts, expected_alert_trip_ids, strict=True):
        assert alert.cause is None or isinstance(alert.cause, AlertCause)
        assert alert.effect is None or isinstance(alert.effect, AlertEffect)
        assert alert.severity is None or isinstance(alert.severity, AlertSeverity)
        # Informed-entity trip descriptors map to the EXACT trip_ids list.
        assert alert.trip_ids == tuple(expected_trip_ids)


_GARBAGE_NUMERICS = ["abc", "1.2.3", "NaN?", "--", "1e999x", " ", "12a"]


@given(
    target=st.sampled_from(
        [
            ("stops.txt", "stop_lat"),
            ("routes.txt", "route_type"),
            ("stop_times.txt", "stop_sequence"),
            ("calendar_dates.txt", "exception_type"),
        ]
    ),
    garbage=st.sampled_from(_GARBAGE_NUMERICS),
)
@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_build_error_contract_on_garbage_values(
    target: tuple[str, str], garbage: str
) -> None:
    """build() either succeeds or raises FeedParseError — never raw ValueError."""
    filename, column = target
    original = _FILES[filename]
    reader = csv.DictReader(io.StringIO(original))
    rows = list(reader)
    assert reader.fieldnames is not None
    rows[0][column] = garbage
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(reader.fieldnames))
    writer.writeheader()
    writer.writerows(rows)
    corrupted = dict(_FILES)
    corrupted[filename] = out.getvalue()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in corrupted.items():
            zf.writestr(name, content)
    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as fp:
        fp.write(buf.getvalue())
        zip_path = Path(fp.name)
    try:
        try:
            index = StaticIndex.build(zip_path, ":memory:", "ds-garbage", "UTC")
            index.close()
        except FeedParseError:
            pass  # the ONLY acceptable failure type
    finally:
        zip_path.unlink(missing_ok=True)


# --- status-code totality (Task 13c): the input space is NOT finite, so prove
# --- totality over it instead of enumerating the handled subset.


def _run_fetch_probe(status: int, body: bytes) -> str:
    """Serve one scripted response and CLASSIFY the fetch outcome.

    A connection failure reports its status too, so the 4xx/5xx branch is
    pinned to the response that produced it rather than just to "one of
    our three exception types" -- which is what let the 401 and 500
    branches be swapped without any test noticing.
    """

    async def scenario() -> str:
        api = MockApi()
        await api.start()
        try:
            api.get("/rt", status=status, body=body, content_type="application/x-pb")
            async with aiohttp.ClientSession() as session:
                try:
                    await fetch_feed_message(session, api.url("/rt"))
                except SourceAuthenticationError:
                    return "auth"
                except SourceConnectionError as err:
                    return f"connection:{err.status}"
                except FeedParseError:
                    return "parse"
                return "success"
        finally:
            await api.stop()

    return asyncio.run(scenario())


def _valid_rt_bytes() -> bytes:
    """A serialized FeedMessage covering all three entity kinds."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    msg.header.timestamp = 1_784_000_000
    vehicle = msg.entity.add()
    vehicle.id = "v1"
    vehicle.vehicle.trip.trip_id = "TP"
    vehicle.vehicle.position.latitude = 34.05
    vehicle.vehicle.position.longitude = -118.25
    vehicle.vehicle.current_stop_sequence = 3
    trip_update = msg.entity.add()
    trip_update.id = "tu1"
    trip_update.trip_update.trip.trip_id = "TP"
    trip_update.trip_update.trip.start_date = "20260730"
    stu = trip_update.trip_update.stop_time_update.add()
    stu.stop_id = "S0"
    stu.departure.delay = 120
    alert = msg.entity.add()
    alert.id = "a1"
    alert.alert.informed_entity.add().route_id = "R1"
    alert.alert.header_text.translation.add().text = "Delays"
    return msg.SerializeToString()


_VALID_RT_BYTES = _valid_rt_bytes()


@st.composite
def _rt_response_body(draw: st.DrawFn) -> tuple[str, bytes]:
    """A response body plus its kind: arbitrary binary, a pristine
    serialized FeedMessage, or that message with drawn bytes flipped.

    Flipped-byte bodies probe the protobuf parser far harder than
    st.binary, which is almost never even plausibly a wire message: they
    keep the tag/length structure mostly intact, so they reach deeper
    decode paths (truncated submessages, bogus wire types, lengths that
    overrun) instead of failing on the first byte.
    """
    kind = draw(st.sampled_from(["binary", "valid", "flipped"]))
    if kind == "binary":
        return kind, draw(st.binary(max_size=64))
    if kind == "valid":
        return kind, _VALID_RT_BYTES
    raw = bytearray(_VALID_RT_BYTES)
    for _ in range(draw(st.integers(1, 6))):
        raw[draw(st.integers(0, len(raw) - 1))] ^= draw(st.integers(1, 255))
    return kind, bytes(raw)


# 1xx statuses are excluded: aiohttp's web.Response (which the in-repo mock
# server uses) does not support serving informational responses as a normal
# handler return value, so status < 200 is untestable through a real HTTP
# round-trip here. 200-599 is the servable range and is what a real producer
# can actually send. content_type is NOT drawn: fetch_feed_message never
# inspects it, so varying it only spent budget on an axis that provably
# cannot change the outcome.
# The classification claim hinges on 401/403, which a uniform draw over 400
# values reaches ~0.5% of the time -- so the auth branch went unexercised in
# about half of runs. Union the decision-boundary statuses in explicitly.
@given(
    status=st.sampled_from([200, 204, 304, 400, 401, 403, 404, 429, 500, 599])
    | st.integers(min_value=200, max_value=599),
    body=_rt_response_body(),
)
@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_rt_fetch_total_over_status_and_body(
    status: int, body: tuple[str, bytes]
) -> None:
    """Every servable status maps to its DOCUMENTED classification: 401 and
    403 are authentication failures, any other status at or above 400 is a
    connection failure carrying that status, and so is any other status
    that carries no feed (anything but 200 and 203: a 204, a 3xx left
    unfollowed, an unsolicited 304); a 200 or 203 either parses or raises
    FeedParseError -- never anything else, and never a crash.
    """
    kind, raw = body
    outcome = _run_fetch_probe(status, raw)
    if status in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
        assert outcome == "auth"
    elif status >= HTTPStatus.BAD_REQUEST:
        assert outcome == f"connection:{status}"
    else:
        # A 304 to an unconditional request (no validators were sent) has
        # no previous parse to reuse, so it is a connection failure. 204
        # carries no body on the wire, so the parser sees b"" and succeeds
        # whatever was queued; a pristine message always parses.
        if status not in (HTTPStatus.OK, HTTPStatus.NON_AUTHORITATIVE_INFORMATION):
            assert outcome == f"connection:{status}"
            return
        allowed = {"success"} if kind == "valid" else {"success", "parse"}
        assert outcome in allowed


def _run_gbfs_probe(status: int, body: bytes, content_type: str) -> str:
    """Serve one scripted response and classify the _document outcome."""

    async def scenario() -> str:
        api = MockApi()
        await api.start()
        try:
            api.get(
                "/gbfs/doc.json", status=status, body=body, content_type=content_type
            )
            async with MobilityFeedsClient("t", base_url=api.url()) as client:
                handle = GbfsFeedHandle(
                    client,
                    feed=None,
                    endpoints={"system_information": api.url("/gbfs/doc.json")},
                )
                try:
                    await handle._document("system_information")
                except (
                    SourceAuthenticationError,
                    SourceConnectionError,
                    FeedParseError,
                ):
                    return "ours"
                return "success"
        finally:
            await api.stop()

    return asyncio.run(scenario())


# JSON-shaped bodies are assembled from spec-ish fragments because 0 of 1000
# st.binary() draws parse as a JSON OBJECT (4 parse as scalars): with binary
# alone the probe never got past "malformed JSON", leaving the data-envelope
# and ttl branches of _document unreached.
_GBFS_DATA_FRAGMENTS = [
    b"{}",
    b"[]",
    b"null",
    b'"data"',
    b'{"stations":[]}',
    b'{"stations":"nope"}',
    b'{"stations":[1,null,{"station_id":null}]}',
    b'{"stations":[{"station_id":"s1","lat":34.05,"lon":-118.25}]}',
    b'{"stations":[{"station_id":"s1","lat":1' + b"0" * 400 + b',"lon":1e999}]}',
    b'{"vehicles":[{"vehicle_id":"v1","lat":"34.05","lon":-118.25}]}',
    b'{"bikes":{}}',
    b'{"feeds":"nope"}',
    b'{"en":{"feeds":[{"name":"system_information","url":"https://e.com/s"}]}}',
    b'{"system_id":null}',
]
_GBFS_TTL_FRAGMENTS = [
    b"0",
    b"60",
    b'"60"',
    b'"60s"',
    b"{}",
    b"[60]",
    b"null",
    b"-1",
    b"1e308",
    b"1e999",
    b"1" + b"0" * 400,
]


@st.composite
def _gbfs_document_body(draw: st.DrawFn) -> bytes:
    """One JSON-shaped GBFS response body: an envelope plus a ttl."""
    data = draw(st.sampled_from(_GBFS_DATA_FRAGMENTS))
    ttl = draw(st.sampled_from(_GBFS_TTL_FRAGMENTS))
    missing_envelope = draw(st.booleans())
    return b'{"ttl":' + ttl + (b"}" if missing_envelope else b',"data":' + data + b"}")


@given(
    status=st.integers(min_value=200, max_value=599),
    body=st.binary(max_size=64) | _gbfs_document_body(),
    content_type=st.sampled_from(["application/json", "text/html"]),
)
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_gbfs_document_total_over_status_and_body(
    status: int, body: bytes, content_type: str
) -> None:
    """_document() either returns a document or raises one of the library's
    own exceptions, for any status and any body -- including the JSON-shaped
    bodies that actually reach its envelope and ttl handling.
    """
    event(f"gbfs probe: json-shaped body: {body.startswith(b'{')}")
    outcome = _run_gbfs_probe(status, body, content_type)
    assert outcome in ("success", "ours")


# --- generative feed-data properties (Task 13d) ---


# Uniform draws over 64 bits land in the representable range (below about
# 2**31) in well under 1% of examples, so the success path needs its own
# arm. The boundary samples straddle the 32-bit wall where
# fromtimestamp starts raising.
_EPOCHS = st.one_of(
    # The field is uint64, so the domain runs to 2**64 - 1; stopping the broad
    # arm at 2**63 - 1 left the whole upper half of the stated domain untested.
    st.integers(min_value=0, max_value=2**64 - 1),
    st.integers(min_value=0, max_value=2**31),
    st.sampled_from(
        [0, 1, 2**31 - 1, 2**31, 2**32, 2**53, 2**63 - 1, 2**63, 2**64 - 1]
    ),
)


@settings(max_examples=300, deadline=None)
@given(epoch=_EPOCHS)
def test_epoch_to_utc_is_total(epoch: int) -> None:
    """Any uint64 producer timestamp converts to a UTC datetime of exactly
    that epoch, or to None when it is unrepresentable -- never a wrong
    instant, and never a crash. ``tzinfo is not None`` alone was
    guaranteed by the literal ``tz=UTC`` argument.
    """
    result = _epoch_to_utc(epoch)
    event(f"representable: {result is not None}")
    assert result is None or (result.tzinfo is not None and result.timestamp() == epoch)


def test_epoch_to_utc_zero_is_absent() -> None:
    """Epoch 0 is the proto2 default for an unset timestamp, so it means
    "no timestamp" rather than 1970-01-01 -- the falsy guard the value
    property cannot state (0 IS representable).
    """
    assert _epoch_to_utc(0) is None
    assert _epoch_to_utc(1) == datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC)


@given(
    raw=st.booleans()
    | st.integers()
    | st.floats(allow_nan=True)
    | st.text()
    | st.none()
    | st.lists(st.integers())
    | st.dictionaries(st.text(), st.text())
)
def test_station_bool_coercion_never_lies(raw: object) -> None:
    """Over any JSON value, _as_bool answers only True/False/None, and it
    answers None for exactly the values that aren't already numeric
    booleans -- so no truthy container or string is ever coerced.
    """
    result = _as_bool(raw)
    assert result in (True, False, None)
    readable = isinstance(raw, bool) or (isinstance(raw, int | float) and raw in (0, 1))
    assert (result is None) is not readable
    if readable:
        assert result == bool(raw)


@given(
    raw=st.integers().filter(lambda n: n not in (0, 1))
    | st.floats(allow_nan=True, allow_infinity=True).filter(lambda x: x not in (0, 1))
)
def test_a_number_other_than_0_or_1_is_no_gbfs_boolean(raw: float) -> None:
    """A GBFS Boolean is true/false (0/1 as some producers send them): 0.5,
    -1, 2 or an overflowed 1e999 (inf) is an unknown, never True."""
    assert _as_bool(raw) is None


@given(raw=st.text())
def test_station_bool_coercion_rejects_every_string(raw: str) -> None:
    """bool("false") is True in Python, so NO string is a GBFS boolean --
    not "true" either: a producer shipping strings is shipping unknowns.
    """
    assert _as_bool(raw) is None


_IDS = st.text(
    # EN DASH is intentional: exercising unicode-in-id robustness, not a typo.
    alphabet=st.characters(categories=["L", "N"], include_characters="–_🚌"),  # noqa: RUF001
    min_size=1,
    max_size=8,
)


@st.composite
def _random_gtfs_zip(draw: st.DrawFn) -> bytes:
    """A structurally coherent-but-messy GTFS feed: orphans, dupes, unicode,
    shuffled columns, boundary times, calendar absurdities.

    One ANCHOR exists amid the mess: the first trip keeps its real service
    id, its first calendar row a non-degenerate end date, and its first two
    stop_times rows real trip/stop ids -- so query properties can bias
    toward data that CAN produce rows (their non-vacuity guards depend on
    it) while everything around the anchor stays adversarial.
    """
    stop_ids = draw(st.lists(_IDS, min_size=1, max_size=5, unique=True))
    route_ids = draw(st.lists(_IDS, min_size=1, max_size=3, unique=True))
    service_ids = draw(st.lists(_IDS, min_size=1, max_size=3, unique=True))
    trip_ids = draw(st.lists(_IDS, min_size=1, max_size=6, unique=True))
    fake = draw(_IDS)

    def maybe_fake(pool: list[str]) -> str:
        return draw(st.sampled_from([*pool, fake]))  # referential orphans

    def clean_name() -> str:
        # Strip CSV-framing-breaking characters: comma (field sep) and
        # bare CR/LF (row terminators) would otherwise shift columns.
        raw = draw(st.text(max_size=12))
        for bad in (",", "\n", "\r"):
            raw = raw.replace(bad, " ")
        return raw

    stops_rows = [
        f"{sid},{clean_name()},"
        # WGS84's edges and blanks: a coordinate past them fails the build
        # (tested in test_static_build), and this generator wants buildable
        # feeds that are messy in every other way.
        f"{draw(st.sampled_from(['34.05', '90', '-90', '']))},"
        f"{draw(st.sampled_from(['-118.25', '180', '-180', '']))},,"
        for sid in stop_ids
    ]
    if draw(st.booleans()):
        stops_rows.append(stops_rows[0])  # duplicate stop row
    trips_rows = [
        # Anchor: the first trip's service reference is always real.
        f"{maybe_fake(route_ids)},"
        f"{service_ids[0] if t_idx == 0 else maybe_fake(service_ids)},{tid},"
        f"{draw(st.sampled_from(['Downtown', '終点🚌', '']))}"
        for t_idx, tid in enumerate(trip_ids)
    ]
    # 47:30:00 and 60:00:00: a night service and a multi-day trip, whose
    # runs reach two and more days past their service day; 100:00:00 and
    # 250:00:00 reach past four days, where rows are placed one by one.
    times = [
        "00:00:00",
        "08:00:00",
        "24:00:00",
        "47:30:00",
        "47:59:59",
        "60:00:00",
        "100:00:00",
        "250:00:00",
        "",
    ]
    stop_times_rows = []
    for t_idx, tid in enumerate(trip_ids):
        n_rows = draw(st.integers(2, 3)) if t_idx == 0 else draw(st.integers(1, 3))
        for seq in range(n_rows):
            # Anchor: the first trip's first two calls keep real ids.
            anchored = t_idx == 0 and seq < 2
            row_tid = tid if anchored else maybe_fake([tid])
            row_stop = (
                stop_ids[seq % len(stop_ids)] if anchored else maybe_fake(stop_ids)
            )
            stop_times_rows.append(
                f"{row_tid},{draw(st.sampled_from(times))},"
                f"{draw(st.sampled_from(times))},{row_stop},{seq}"
            )

    def cal_end(s_idx: int) -> str:
        # Anchor: the first service keeps a sane end date; later rows may
        # end before they start.
        return (
            "20271231"
            if s_idx == 0
            else draw(st.sampled_from(["20271231", "20250101"]))
        )

    cal_rows = [
        f"{sid},1,1,1,1,1,{draw(st.sampled_from(['0', '1']))},1,"
        f"{draw(st.sampled_from(['20260101', '20270101']))},{cal_end(s_idx)}"
        for s_idx, sid in enumerate(service_ids[:-1] or service_ids)
    ]
    files = {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\nA1,T,https://e.com,UTC\n"
        ),
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon,parent_station,location_type\n"
            + "\n".join(stops_rows)
            + "\n"
        ),
        "routes.txt": "route_id,route_short_name,route_long_name,route_type,extra_col\n"
        + "\n".join(f"{rid},{rid},Line {rid},3,x" for rid in route_ids)
        + "\n",
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\n"
        + "\n".join(trips_rows)
        + "\n",
        "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        + "\n".join(stop_times_rows)
        + "\n",
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            + "\n".join(cal_rows)
            + "\n"
        ),
        "calendar_dates.txt": "service_id,date,exception_type\n"
        + (f"{service_ids[-1]},20260704,1\n" if len(service_ids) > 1 else ""),
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


# --- exhaustive property sweep (Task 13e) ---


# Non-vacuity accounting for the two generated-feed query properties: the
# review found upcoming_trips non-empty on ~1.5% of draws (3/206) and the
# determinism property on ~17% -- low enough that most assertions ran on
# empty results. The biased strategies below must keep the non-empty rate
# healthy, and the *_nonvacuity_rate guard tests fail the suite if it
# collapses.
#
# Non-vacuity tallies for the two generated-feed query properties below.
#
# These stay module-level because the properties that write to them are
# plain @given functions. Each guard measures the rate itself, with a
# derandomized run of its property's body over the same strategies (see
# _measured_tally): its own fixed draws, never the property's random ones
# or the example database, so the guard's verdict is the same on every run
# -- correct when selected alone with -k, under a random-order plugin, and
# on an xdist worker that received the guard but not the property. A
# random run could fall under the floor by chance (one did: 2 of ~10).
#
# Honest-measurement caveat: a count is bumped once per example that
# reached the assertions; examples a feed's build rejects never do, so
# "examples" can be below max_examples.
_DEPARTURES_VACUITY = {"examples": 0, "nonempty": 0}
_TRIPS_VACUITY = {"examples": 0, "nonempty": 0}
# The draws of both properties, and of their guards' measured runs: one
# definition, so a guard always measures the strategies its property uses.
_GENERATED_FEED_DRAWS: dict[str, st.SearchStrategy[object]] = {
    "zip_bytes": _random_gtfs_zip(),
    "data": st.data(),
}


def _measured_tally(
    tally: dict[str, int], property_test: Callable[..., None]
) -> dict[str, int]:
    """Return ``tally`` as a derandomized run of ``property_test`` fills it.

    The property's body (its ``inner_test``) under the same strategies
    (:data:`_GENERATED_FEED_DRAWS`, which the property is given), with
    fixed draws and no example database.
    """
    tally.update(examples=0, nonempty=0)
    inner = property_test.hypothesis.inner_test  # type: ignore[attr-defined]

    def body(**drawn: object) -> None:
        # A plain function: the inner test carries the property's settings.
        inner(**drawn)

    measured = settings(
        max_examples=25,
        deadline=None,
        derandomize=True,
        database=None,
        suppress_health_check=[HealthCheck.too_slow],
    )(given(**_GENERATED_FEED_DRAWS)(body))
    measured()
    return tally


# The generator's calendar rows start service in 2026 OR 2027; probing one
# Thursday in each year finds in-window schedule data for most feeds that
# have any at all (2026-07-30 and 2027-07-29 are both Thursdays, and the
# generator's weekday bits are all-on except Saturday).
_GEN_PROBE_NOWS = (
    datetime(2026, 7, 30, 12, 0, tzinfo=UTC),
    datetime(2027, 7, 29, 12, 0, tzinfo=UTC),
)


@given(**_GENERATED_FEED_DRAWS)
@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_upcoming_departures_deterministic(
    zip_bytes: bytes, data: st.DataObject
) -> None:
    """Identical queries must return identical row sequences (HA sensors must
    not flap between tied departures), and a drawn route_ids subset returns
    exactly the oracle-side filter of the unfiltered rows.

    Determinism is checked against a SEPARATELY BUILT index over the same
    bytes, not just a repeated call on one connection: two calls through one
    connection only catch set/dict iteration order leaking into results,
    while a fresh build also re-runs the loaders and gets a new query plan,
    which is what "the sensor shows the same thing after a restart" means.
    """
    try:
        index = _index_from_zip_bytes(zip_bytes)
    except FeedParseError:
        return  # acceptable outcome for genuinely unbuildable feeds
    try:
        stops = [s.id for s in index.stops()]
        if not stops:
            return
        now = _GEN_PROBE_NOWS[0]
        lookahead = timedelta(hours=30)
        # Bias toward a query date and stops that actually have departures
        # so the invariants are exercised on non-empty results, while still
        # drawing arbitrary (often-empty) stops on a fraction of examples.
        pool = stops
        if data.draw(st.integers(0, 9)) < 8:
            for probe_now in _GEN_PROBE_NOWS:
                served = sorted(
                    {
                        dep.stop_id
                        for dep in index.upcoming_departures(
                            stops, None, probe_now, lookahead, 10_000
                        )
                    }
                )
                if served:
                    pool, now = served, probe_now
                    break
        queried = data.draw(
            st.lists(st.sampled_from(pool), min_size=1, max_size=3, unique=True)
        )
        first = index.upcoming_departures(queried, None, now, lookahead, 5)
        second = index.upcoming_departures(queried, None, now, lookahead, 5)
        assert first == second
        rebuilt = _index_from_zip_bytes(zip_bytes)
        try:
            assert (
                rebuilt.upcoming_departures(queried, None, now, lookahead, 5) == first
            )
        finally:
            rebuilt.close()
        assert first == sorted(
            first, key=lambda dep: (dep.departure, dep.trip_id, dep.stop_id)
        )
        _DEPARTURES_VACUITY["examples"] += 1
        if first:
            _DEPARTURES_VACUITY["nonempty"] += 1
            event("upcoming_departures non-empty")
        # route_ids filter law (oracle-side filter over an unlimited query,
        # so the per-stop limit cannot mask a filter bug).
        unfiltered = index.upcoming_departures(queried, None, now, lookahead, 10_000)
        route_pool = sorted({dep.route_id for dep in unfiltered})
        if route_pool:
            subset = data.draw(
                st.lists(
                    st.sampled_from(route_pool), min_size=1, max_size=2, unique=True
                )
            )
            filtered = index.upcoming_departures(
                queried, subset, now, lookahead, 10_000
            )
            assert filtered == [
                dep for dep in unfiltered if dep.route_id in set(subset)
            ]
    finally:
        index.close()


def test_upcoming_departures_nonvacuity_rate() -> None:
    """Guard for the property above: fail if its non-empty rate collapses."""
    tally = _measured_tally(_DEPARTURES_VACUITY, test_upcoming_departures_deterministic)
    examples = tally["examples"]
    assert examples > 0, "no example reached the assertions"
    assert tally["nonempty"] >= max(3, examples // 5)


@given(**_GENERATED_FEED_DRAWS)
@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_upcoming_trips_invariants(zip_bytes: bytes, data: st.DataObject) -> None:
    """Over messy generated feeds: identical origin→destination queries are
    deterministic, echo the queried stop pair, keep every origin departure
    tz-aware and inside the window, stay sorted by the total key, and
    respect the limit. (Departure <= arrival is deliberately NOT asserted:
    generated feeds may contain non-monotonic stop times, and the query
    reports the schedule as-is rather than repairing producer errors.)
    """
    try:
        index = _index_from_zip_bytes(zip_bytes)
    except FeedParseError:
        return  # acceptable outcome for genuinely unbuildable feeds
    try:
        stops = [s.id for s in index.stops()]
        if not stops:
            return
        now = _GEN_PROBE_NOWS[0]
        lookahead = timedelta(hours=30)
        # Bias the pair toward two stops SHARING a trip: pick an in-window
        # DEPARTURE row (its stop is a known-good origin with a non-null,
        # in-window departure) and a LATER call of the same trip as the
        # destination, probing both generator calendar years. A fraction of
        # examples still draws arbitrary (usually unrelated) stops.
        origin: str | None = None
        destination: str | None = None
        if data.draw(st.integers(0, 9)) < 8:
            for probe_now in _GEN_PROBE_NOWS:
                deps = index.upcoming_departures(
                    stops, None, probe_now, lookahead, 10_000
                )
                if not deps:
                    continue
                calls_by_trip = _stop_calls_of(index, deps)
                candidates = [
                    (dep.stop_id, later)
                    for dep in deps
                    if (
                        later := [
                            call
                            for call in calls_by_trip.get(dep.trip_id, [])
                            if call[0] > dep.stop_sequence
                        ]
                    )
                ]
                if not candidates:
                    continue
                origin, later_calls = data.draw(st.sampled_from(candidates))
                destination = data.draw(st.sampled_from(later_calls))[1]
                now = probe_now
                break
        if origin is None or destination is None:
            origin = data.draw(st.sampled_from(stops))
            destination = data.draw(st.sampled_from(stops))
        first = index.upcoming_trips(origin, destination, now, lookahead, 5)
        second = index.upcoming_trips(origin, destination, now, lookahead, 5)
        assert first == second
        assert len(first) <= 5
        for trip in first:
            assert trip.origin_stop_id == origin
            assert trip.destination_stop_id == destination
            assert trip.departure.tzinfo is not None
            assert trip.arrival.tzinfo is not None
            assert now <= trip.departure <= now + lookahead
        assert first == sorted(
            first, key=lambda trip: (trip.departure, trip.trip_id, trip.arrival)
        )
        _TRIPS_VACUITY["examples"] += 1
        if first:
            _TRIPS_VACUITY["nonempty"] += 1
            event("upcoming_trips non-empty")
    finally:
        index.close()


def test_upcoming_trips_nonvacuity_rate() -> None:
    """Guard for the property above: fail if its non-empty rate collapses."""
    tally = _measured_tally(_TRIPS_VACUITY, test_upcoming_trips_invariants)
    examples = tally["examples"]
    assert examples > 0, "no example reached the assertions"
    assert tally["nonempty"] >= max(3, examples // 5)


# --- descriptive attribute-surface properties --------------------------------

# Cells a real producer might put in a DESCRIPTIVE integer column: ints in
# and around every vocabulary (incl. negative), huge ints, decimals,
# garbage text, empty, whitespace-only.
_INT_CELL = st.one_of(
    st.integers(min_value=-5, max_value=12).map(str),
    st.sampled_from(["", " ", "x", "1.5", "abc", "999999999999", "--"]),
    # Spellings a bare int() used to accept, turning a corrupt cell into a
    # plausible vocabulary value: unicode decimals, sign prefixes and
    # PEP 515 underscore grouping are all garbage (-> None).
    st.sampled_from(["\u0665", "\uff11\uff12", "+1", "1_0"]),
    # Past CPython's int-string conversion cap: all ASCII digits, and still
    # not a number. Only lengths past the cap are drawn here -- a
    # convertible 4300-digit int is outside SQLite's INTEGER range, which is
    # a storage limit rather than a parsing rule.
    _UNCONVERTIBLE_LENGTHS.map(lambda length: "1" * length),
)
# Text-column cells: empty (-> None) or CSV-safe text kept verbatim
# (including whitespace-only and digit-only values).
_TEXT_CELL = st.one_of(
    st.just(""),
    st.text(
        alphabet=st.characters(categories=["L", "N"], include_characters=" -_"),
        min_size=1,
        max_size=8,
    ),
)
# Text values whose CSV encoding needs quoting or quote-doubling. Written
# through a real csv.writer below, so the loader's reader has to unquote
# them to recover the value verbatim.
_FRAMED_TEXT_CELL = st.one_of(
    _TEXT_CELL,
    # Line breaks inside a quoted field are its own, CR and CRLF included
    # (RFC 4180); whitespace around a value is not part of it.
    st.sampled_from(
        ["a,b", ",", 'x"y', '"q"', "a\nb", "a\rb", "a\r\nb", "a\tb", " a ", " "]
    ),
)


def _csv_row(*values: str) -> str:
    """Encode one CSV data row, quoting exactly as a producer's writer would."""
    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerow(values)
    return buf.getvalue()


# GTFS trims every character at or below U+0020 around a cell, no other.
_GTFS_SPACES = "".join(map(chr, range(0x21)))


def _expected_lenient_int(cell: str) -> int | None:
    """Oracle for descriptive int cells: a cell of nothing but ASCII digits
    is that int (even outside every vocabulary); anything else -- blank,
    signed, unicode-digit, underscore-grouped, past the int-string
    conversion cap, garbage -- is None."""
    cell = cell.strip(_GTFS_SPACES)
    if not cell or not (cell.isascii() and cell.isdigit()):
        return None
    if len(cell) > _DIGIT_LIMIT:
        return None
    return int(cell)


def _expected_enum(enum_cls: type[IntEnum], cell: str) -> IntEnum | None:
    """Oracle for closed-vocabulary cells: in-vocabulary int -> the exact
    member; anything else -> None."""
    parsed = _expected_lenient_int(cell)
    members = {member.value: member for member in enum_cls}
    return None if parsed is None else members.get(parsed)


class _ExactTimes(IntEnum):
    """frequencies.txt ``exact_times`` (the library keeps it internal)."""

    FREQUENCY_BASED = 0
    SCHEDULE_BASED = 1


def _expected_defaulted_enum(
    enum_cls: type[IntEnum], cell: str, default: int
) -> IntEnum | None:
    """Oracle for vocabulary cells whose empty value GTFS defines ("0 or
    empty"): blank -> that member; anything else as :func:`_expected_enum`."""
    if not cell.strip(_GTFS_SPACES):
        return enum_cls(default)
    return _expected_enum(enum_cls, cell)


def _expected_defaulted_text(cell: str, default: str) -> str:
    """Oracle for route colours: "defaults to ... when omitted or left empty"
    (whitespace-only included); anything else as written, trimmed."""
    return cell.strip(_GTFS_SPACES) or default


def _expected_text(cell: str) -> str | None:
    """Oracle for text cells: as written less the whitespace around it
    (GTFS: extra spaces "should be removed"); blank -> None."""
    return cell.strip(_GTFS_SPACES) or None


def _expected_timepoint(cell: str | None) -> bool | None:
    """Oracle for the timepoint tri-state: absent column (None) or blank ->
    True (GTFS default: times are exact), 0 -> False, 1 -> True, anything
    else -> None."""
    if cell is None or not cell.strip(_GTFS_SPACES):
        return True
    parsed = _expected_lenient_int(cell)
    return {0: False, 1: True}.get(parsed) if parsed is not None else None


_ONE_DAY_CALENDAR = (
    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
    "start_date,end_date\nONE,1,1,1,1,1,1,1,20260730,20260730\n"
)
_UTC_AGENCY = (
    "agency_id,agency_name,agency_url,agency_timezone\nA1,T,https://e.com,UTC\n"
)
# The catalog fixture's agency timezone: agency.txt's own zone wins over the
# catalog's, so a feed meant to run on Los Angeles time says so itself.
_LA_AGENCY = (
    "agency_id,agency_name,agency_url,agency_timezone\n"
    "A1,T,https://e.com,America/Los_Angeles\n"
)

_DESCRIPTIVE_ROW_CELLS = st.fixed_dictionaries(
    {
        "wheelchair_boarding": _INT_CELL,
        "wheelchair_accessible": _INT_CELL,
        "bikes_allowed": _INT_CELL,
        "direction_id": _INT_CELL,
        "pickup_type": _INT_CELL,
        "drop_off_type": _INT_CELL,
        "timepoint": _INT_CELL,
        "stop_code": _FRAMED_TEXT_CELL,
        "platform_code": _FRAMED_TEXT_CELL,
        "stop_headsign": _FRAMED_TEXT_CELL,
        "agency_id": _FRAMED_TEXT_CELL,
        "route_color": _FRAMED_TEXT_CELL,
        "route_text_color": _FRAMED_TEXT_CELL,
        "route_url": _FRAMED_TEXT_CELL,
        "stop_desc": _FRAMED_TEXT_CELL,
        "stop_url": _FRAMED_TEXT_CELL,
        "zone_id": _FRAMED_TEXT_CELL,
        "stop_timezone": _FRAMED_TEXT_CELL,
        "route_desc": _FRAMED_TEXT_CELL,
        "route_sort_order": _INT_CELL,
        "trip_short_name": _FRAMED_TEXT_CELL,
        "block_id": _FRAMED_TEXT_CELL,
    }
)


@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(cells=_DESCRIPTIVE_ROW_CELLS)
def test_descriptive_cells_parse_total_and_map_per_rules(cells: dict[str, str]) -> None:
    """Arbitrary producer cells in EVERY descriptive column at once: the
    build never raises, in-vocabulary ints surface as the exact enum member
    (matching .value), a blank cell takes the value GTFS gives "empty" where
    the spec defines one (route colours too), everything else
    (out-of-vocabulary, negative, huge, decimal, garbage) is None,
    open-vocabulary direction_id keeps any parseable int verbatim, and text
    columns pass through as written, less the whitespace around them, with
    blank (empty or whitespace only) -> None.
    """
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon,stop_code,platform_code,"
            "wheelchair_boarding,stop_desc,stop_url,zone_id,stop_timezone\n"
            + _csv_row(
                "S1",
                "A",
                "0",
                "0",
                cells["stop_code"],
                cells["platform_code"],
                cells["wheelchair_boarding"],
                cells["stop_desc"],
                cells["stop_url"],
                cells["zone_id"],
                cells["stop_timezone"],
            )
            + "S2,B,0,0,,,,,,,\n"
        ),
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type,agency_id,"
            "route_color,route_text_color,route_url,route_desc,"
            "route_sort_order\n"
            + _csv_row(
                "R1",
                "1",
                "Line",
                "3",
                cells["agency_id"],
                cells["route_color"],
                cells["route_text_color"],
                cells["route_url"],
                cells["route_desc"],
                cells["route_sort_order"],
            )
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign,wheelchair_accessible,"
            "bikes_allowed,direction_id,trip_short_name,block_id\n"
            + _csv_row(
                "R1",
                "ONE",
                "T1",
                "H",
                cells["wheelchair_accessible"],
                cells["bikes_allowed"],
                cells["direction_id"],
                cells["trip_short_name"],
                cells["block_id"],
            )
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence,"
            "pickup_type,drop_off_type,timepoint,stop_headsign\n"
            + _csv_row(
                "T1",
                "08:00:00",
                "08:00:00",
                "S1",
                "1",
                cells["pickup_type"],
                cells["drop_off_type"],
                cells["timepoint"],
                cells["stop_headsign"],
            )
            + "T1,08:10:00,08:10:00,S2,2,,,,\n"
        ),
        "calendar.txt": _ONE_DAY_CALENDAR,
    }
    index = _build_index_from_files(files)  # totality: must never raise
    try:
        stop = next(s for s in index.stops() if s.id == "S1")
        assert stop.stop_code == _expected_text(cells["stop_code"])
        assert stop.platform_code == _expected_text(cells["platform_code"])
        assert stop.wheelchair_boarding is _expected_defaulted_enum(
            WheelchairAccess, cells["wheelchair_boarding"], 0
        )
        assert stop.description == _expected_text(cells["stop_desc"])
        assert stop.url == _expected_text(cells["stop_url"])
        assert stop.zone_id == _expected_text(cells["zone_id"])
        # A parentless stop with an empty stop_timezone is in the agency's.
        assert stop.timezone == (_expected_text(cells["stop_timezone"]) or "UTC")
        (route,) = index.routes()
        assert route.agency_id == _expected_text(cells["agency_id"])
        assert route.color == _expected_defaulted_text(cells["route_color"], "FFFFFF")
        assert route.text_color == _expected_defaulted_text(
            cells["route_text_color"], "000000"
        )
        assert route.url == _expected_text(cells["route_url"])
        assert route.description == _expected_text(cells["route_desc"])
        assert route.sort_order == _expected_lenient_int(cells["route_sort_order"])
        now = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)
        (dep,) = index.upcoming_departures(["S1"], None, now, timedelta(hours=24), 10)
        assert dep.wheelchair_accessible is _expected_defaulted_enum(
            WheelchairAccess, cells["wheelchair_accessible"], 0
        )
        assert dep.bikes_allowed is _expected_defaulted_enum(
            BikesAllowed, cells["bikes_allowed"], 0
        )
        assert dep.direction_id == _expected_lenient_int(cells["direction_id"])
        pickup = _expected_defaulted_enum(PickupDropOffType, cells["pickup_type"], 0)
        assert dep.pickup_type is pickup
        assert dep.drop_off_type is _expected_defaulted_enum(
            PickupDropOffType, cells["drop_off_type"], 0
        )
        assert dep.timepoint_exact == _expected_timepoint(cells["timepoint"])
        assert dep.stop_headsign == _expected_text(cells["stop_headsign"])
        assert dep.trip_short_name == _expected_text(cells["trip_short_name"])
        assert dep.block_id == _expected_text(cells["block_id"])
        # A journey needs a pickup at its origin; an unknown cell is no
        # evidence against one.
        trips = index.upcoming_trips("S1", "S2", now, timedelta(hours=24), 10)
        assert len(trips) == (0 if pickup is PickupDropOffType.NONE else 1)
        for trip in trips:  # the journey query maps the same cells
            assert (
                trip.wheelchair_accessible,
                trip.bikes_allowed,
                trip.direction_id,
                trip.origin_pickup_type,
                trip.origin_drop_off_type,
                trip.origin_timepoint_exact,
                trip.origin_stop_headsign,
                trip.trip_short_name,
                trip.block_id,
            ) == (
                dep.wheelchair_accessible,
                dep.bikes_allowed,
                dep.direction_id,
                dep.pickup_type,
                dep.drop_off_type,
                dep.timepoint_exact,
                dep.stop_headsign,
                dep.trip_short_name,
                dep.block_id,
            )
        # Non-None enum results from a non-blank cell are exact members whose
        # .value round-trips to the raw cell int.
        for member, cell in (
            (stop.wheelchair_boarding, cells["wheelchair_boarding"]),
            (dep.bikes_allowed, cells["bikes_allowed"]),
            (dep.pickup_type, cells["pickup_type"]),
        ):
            if member is not None and cell.strip(_GTFS_SPACES):
                assert member.value == int(cell)
    finally:
        index.close()


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    column_present=st.booleans(),
    cells=st.lists(
        st.sampled_from(["", " ", "0", "1", "01", "2", "7", "-1", "x", "1.5"]),
        min_size=1,
        max_size=5,
    ),
)
def test_timepoint_tristate_oracle(column_present: bool, cells: list[str]) -> None:
    """timepoint is a tri-state at the model boundary: True for an absent
    COLUMN (whole file without the header) and for blank cells (GTFS
    default: times are exact), False for 0, True for 1, None for anything
    outside the 0/1 vocabulary.
    """
    if column_present:
        header = "trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n"
        rows = "".join(
            f"T{i},08:00:00,08:00:00,S1,1,{cell}\n" for i, cell in enumerate(cells)
        )
    else:
        header = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        rows = "".join(f"T{i},08:00:00,08:00:00,S1,1\n" for i in range(len(cells)))
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,A,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R1,ONE,T{i},H\n" for i in range(len(cells))),
        "stop_times.txt": header + rows,
        "calendar.txt": _ONE_DAY_CALENDAR,
    }
    index = _build_index_from_files(files)
    try:
        now = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)
        departures = index.upcoming_departures(
            ["S1"], None, now, timedelta(hours=24), 100
        )
        got = {dep.trip_id: dep.timepoint_exact for dep in departures}
        assert got == {
            f"T{i}": _expected_timepoint(cell if column_present else None)
            for i, cell in enumerate(cells)
        }
    finally:
        index.close()


# Producer date cells for feed_info: every valid calendar date plus the
# malformed shapes real feeds ship (wrong length, non-digits,
# calendar-invalid months/days, year zero, whitespace, blank).
_DATE_CELL = st.one_of(
    st.dates().map(lambda d: f"{d.year:04d}{d.month:02d}{d.day:02d}"),
    st.sampled_from(
        [
            "",
            " ",
            "garbage!",
            "2026073",
            "202607301",
            "20261332",
            "00000000",
            "20260230",
            # Eight characters that str.isdigit() accepts but a GTFS date
            # can never contain -- the only cells the isascii() guard
            # exists for, and the shape int() would have happily parsed.
            "\uff12\uff10\uff12\uff16\uff10\uff17\uff13\uff10",
            "2026\u0660\u0667\u0663\u0660",
        ]
    ),
    # Past the int-string conversion cap: _lenient_date's length check
    # rejects it before any conversion is attempted.
    _UNCONVERTIBLE_LENGTHS.map(lambda length: "1" * length),
)


def _expected_lenient_date(cell: str) -> date | None:
    """Oracle for lenient YYYYMMDD cells: exactly 8 ASCII digits forming a
    real calendar date -> that date; anything else -> None."""
    cell = cell.strip(_GTFS_SPACES)
    if len(cell) != 8 or not (cell.isascii() and cell.isdigit()):
        return None
    try:
        return date(int(cell[:4]), int(cell[4:6]), int(cell[6:8]))
    except ValueError:
        return None


_FEED_INFO_CELLS = st.fixed_dictionaries(
    {
        "publisher_name": _FRAMED_TEXT_CELL,
        "publisher_url": _FRAMED_TEXT_CELL,
        "lang": _FRAMED_TEXT_CELL,
        "version": _FRAMED_TEXT_CELL,
        "start": _DATE_CELL,
        "end": _DATE_CELL,
    }
)


@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(cells=_FEED_INFO_CELLS)
def test_feed_info_cells_parse_total_and_map_per_rules(cells: dict[str, str]) -> None:
    """Arbitrary producer cells across EVERY feed_info column at once: the
    build never raises, text columns pass through trimmed (blank -> None),
    and the date columns map per the lenient-date oracle (valid YYYYMMDD ->
    the exact date, every malformed shape -> None).
    """
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,A,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,ONE,T1,H\n",
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
        ),
        "calendar.txt": _ONE_DAY_CALENDAR,
        "feed_info.txt": (
            "feed_publisher_name,feed_publisher_url,feed_lang,feed_version,"
            "feed_start_date,feed_end_date\n"
            + _csv_row(
                cells["publisher_name"],
                cells["publisher_url"],
                cells["lang"],
                cells["version"],
                cells["start"],
                cells["end"],
            )
        ),
    }
    index = _build_index_from_files(files)  # totality: must never raise
    try:
        assert index.feed_info() == FeedInfo(
            publisher_name=_expected_text(cells["publisher_name"]),
            publisher_url=_expected_text(cells["publisher_url"]),
            lang=_expected_text(cells["lang"]),
            version=_expected_text(cells["version"]),
            start_date=_expected_lenient_date(cells["start"]),
            end_date=_expected_lenient_date(cells["end"]),
            contact_email=None,
            contact_url=None,
        )
    finally:
        index.close()


@pytest.mark.parametrize(
    "cell",
    [
        "\uff12\uff10\uff12\uff16\uff10\uff17\uff13\uff10",
        "2026\u0660\u0667\u0663\u0660",
    ],
)
def test_unicode_digit_feed_info_dates_are_none(cell: str) -> None:
    """Asserted against the INTENDED rule, not the oracle restatement: these
    cells are eight characters that str.isdigit() accepts, so only the
    ASCII guard rejects them. A GTFS date is ASCII, so the answer is None.
    """
    assert len(cell) == 8 and cell.isdigit() and not cell.isascii()
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,A,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,ONE,T1,H\n",
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
        ),
        "calendar.txt": _ONE_DAY_CALENDAR,
        "feed_info.txt": (
            "feed_publisher_name,feed_publisher_url,feed_lang,feed_version,"
            "feed_start_date,feed_end_date\n"
            + _csv_row("P", "https://e.com", "en", "1", cell, cell)
        ),
    }
    index = _build_index_from_files(files)
    try:
        info = index.feed_info()
        assert info is not None
        assert info.start_date is None
        assert info.end_date is None
    finally:
        index.close()


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    trip_cells=st.fixed_dictionaries(
        {
            "wheelchair": _INT_CELL,
            "bikes": _INT_CELL,
            "direction": _INT_CELL,
            "short_name": _TEXT_CELL,
            "block": _TEXT_CELL,
        }
    ),
    stop_cells=st.lists(
        st.fixed_dictionaries(
            {
                "pickup": _INT_CELL,
                "drop_off": _INT_CELL,
                "timepoint": _INT_CELL,
                "headsign": _TEXT_CELL,
            }
        ),
        min_size=2,
        max_size=3,
    ),
    start_offset=st.integers(min_value=0, max_value=7200),
    headway=st.sampled_from([600, 1800]),
    reps=st.integers(min_value=1, max_value=4),
    exact_times=st.sampled_from(["", " ", "0", "1", "01", "2", "x"]),
)
def test_frequency_repetitions_carry_template_descriptors(
    *,
    trip_cells: dict[str, str],
    stop_cells: list[dict[str, str]],
    start_offset: int,
    headway: int,
    reps: int,
    exact_times: str,
) -> None:
    """EVERY materialized repetition carries, at EVERY stop, descriptors
    equal to what the DRAWN template cells map to (oracle from the drawn
    values, not another repetition) -- materialization may never drop or
    garble trip-level or stop_time descriptive metadata. The one exception
    is timepoint: headway-based service (exact_times "0 or empty") follows
    no fixed schedule, so its times are approximate whatever the template
    says, and an unparseable exact_times leaves them unknown.
    """
    template_base = 28800  # template anchored at 08:00:00 (arbitrary)
    start = 21600 + start_offset
    end = start + headway * reps  # strict-<: exactly `reps` repetitions
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n"
        + "".join(f"S{i},Stop,0,0\n" for i in range(len(stop_cells))),
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign,wheelchair_accessible,"
            "bikes_allowed,direction_id,trip_short_name,block_id\n"
            f"R1,ONE,F1,H,{trip_cells['wheelchair']},{trip_cells['bikes']},"
            f"{trip_cells['direction']},{trip_cells['short_name']},"
            f"{trip_cells['block']}\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence,"
            "pickup_type,drop_off_type,timepoint,stop_headsign\n"
            + "".join(
                f"F1,{_format_gtfs_time(template_base + i * 300)},"
                f"{_format_gtfs_time(template_base + i * 300)},S{i},{i + 1},"
                f"{cell['pickup']},{cell['drop_off']},{cell['timepoint']},"
                f"{cell['headsign']}\n"
                for i, cell in enumerate(stop_cells)
            )
        ),
        "calendar.txt": _ONE_DAY_CALENDAR,
        "frequencies.txt": (
            "trip_id,start_time,end_time,headway_secs,exact_times\n"
            f"F1,{_format_gtfs_time(start)},{_format_gtfs_time(end)},{headway},"
            f"{exact_times}\n"
        ),
    }
    schedule = _expected_defaulted_enum(_ExactTimes, exact_times, 0)
    index = _build_index_from_files(files)
    try:
        now = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)
        departures = index.upcoming_departures(
            [f"S{i}" for i in range(len(stop_cells))],
            None,
            now,
            timedelta(hours=30),
            1000,
        )
        expected_ids = {f"F1#{start + n * headway}" for n in range(reps)}
        assert {dep.trip_id for dep in departures} == expected_ids
        assert len(departures) == reps * len(stop_cells)
        by_key = {(dep.trip_id, dep.stop_id): dep for dep in departures}
        for rep_id in expected_ids:
            for i, cell in enumerate(stop_cells):
                dep = by_key[(rep_id, f"S{i}")]
                assert dep.wheelchair_accessible is _expected_defaulted_enum(
                    WheelchairAccess, trip_cells["wheelchair"], 0
                )
                assert dep.bikes_allowed is _expected_defaulted_enum(
                    BikesAllowed, trip_cells["bikes"], 0
                )
                assert dep.pickup_type is _expected_defaulted_enum(
                    PickupDropOffType, cell["pickup"], 0
                )
                assert dep.drop_off_type is _expected_defaulted_enum(
                    PickupDropOffType, cell["drop_off"], 0
                )
                if schedule is _ExactTimes.SCHEDULE_BASED:
                    timepoint = _expected_timepoint(cell["timepoint"])
                else:  # headway-based: approximate; unparseable: unknown
                    timepoint = None if schedule is None else False
                assert dep.timepoint_exact == timepoint
                assert dep.stop_headsign == _expected_text(cell["headsign"])
                assert dep.trip_short_name == _expected_text(trip_cells["short_name"])
                assert dep.block_id == _expected_text(trip_cells["block"])
        trip_rows = index.upcoming_trips("S0", "S1", now, timedelta(hours=30), 1000)
        # A journey needs a pickup at S0 and a drop-off at S1.
        pickup = _expected_defaulted_enum(PickupDropOffType, stop_cells[0]["pickup"], 0)
        drop_off = _expected_defaulted_enum(
            PickupDropOffType, stop_cells[1]["drop_off"], 0
        )
        boardable = PickupDropOffType.NONE not in (pickup, drop_off)
        assert len(trip_rows) == (reps if boardable else 0)
        for trip in trip_rows:
            assert trip.direction_id == _expected_lenient_int(trip_cells["direction"])
            assert trip.trip_short_name == _expected_text(trip_cells["short_name"])
            assert trip.block_id == _expected_text(trip_cells["block"])
    finally:
        index.close()


@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    first_offset=st.integers(min_value=0, max_value=82_800),
    mid_gaps=st.lists(
        st.integers(min_value=2, max_value=86_000), min_size=1, max_size=4
    ),
    spill_offset=st.integers(min_value=86_400, max_value=107_999),
    tie_at_max=st.booleans(),
)
def test_exactly_one_first_and_one_last_per_service_day_pair(
    first_offset: int, mid_gaps: list[int], spill_offset: int, tie_at_max: bool
) -> None:
    """Over generated TWO-service-day schedules -- duplicate departure times
    allowed, always including one guaranteed >24:00:00 spillover trip, and
    on drawn examples a SECOND trip TYING the spillover at the day's
    maximum departure -- every service day flags EXACTLY one is_first and
    one is_last row for the pair, the flagged rows ARE the min/max of the
    (departure, trip_id) total order over the WHOLE service day (the tie at
    the last slot pins the DESC trip_id tiebreak), and the spillover row
    (which runs on the next clock day, interleaved with that day's
    departures) is flagged as its OWN day's last, never the next day's.

    A second query then sits `now` MID-DAY with a sub-day window: the
    day's true first departure precedes the window by construction, so the
    flags on the returned rows can only be right if the extremes are
    computed over the whole service day, never the query window.
    """
    # A guaranteed strictly-later-than-first mid-day trip on every example
    # (so the mid-day window below always returns a row that is NOT the
    # day's first); duplicates among mids are allowed and welcome.
    mid_offsets = [min(first_offset + gap, 86_399) for gap in mid_gaps]
    dep_offsets = [first_offset, *mid_offsets, spill_offset]
    if tie_at_max:
        dep_offsets.append(spill_offset)  # departure tie at the day's LAST slot
    trip_rows = "".join(f"R1,TWO,T{i},H\n" for i in range(len(dep_offsets)))
    stop_time_rows = "".join(
        f"T{i},{_format_gtfs_time(secs)},{_format_gtfs_time(secs)},S1,1\n"
        f"T{i},{_format_gtfs_time(secs + 300)},{_format_gtfs_time(secs + 300)},S2,2\n"
        for i, secs in enumerate(dep_offsets)
    )
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,A,0,0\nS2,B,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\n" + trip_rows,
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            + stop_time_rows
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
            "start_date,end_date\nTWO,1,1,1,1,1,1,1,20260730,20260731\n"
        ),
    }
    index = _build_index_from_files(files)
    try:
        day_one = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)  # day 1's UTC anchor
        # 55h reaches 31h of elapsed seconds even on day 2, so BOTH service
        # days are fully inside the window and nothing is clipped.
        trips = index.upcoming_trips("S1", "S2", day_one, timedelta(hours=55), 1000)
        assert len(trips) == 2 * len(dep_offsets)
        offset_of = {f"T{i}": secs for i, secs in enumerate(dep_offsets)}
        by_day: dict[datetime, list[ScheduledTrip]] = {}
        for trip in trips:
            anchor = trip.departure - timedelta(seconds=offset_of[trip.trip_id])
            by_day.setdefault(anchor, []).append(trip)
        assert set(by_day) == {
            day_one,
            datetime(2026, 7, 31, 0, 0, tzinfo=UTC),
        }
        ordered = sorted((secs, trip_id) for trip_id, secs in offset_of.items())
        first_key, last_key = ordered[0], ordered[-1]
        # first/mid offsets stay below 24:00:00, so the spillover slot is the
        # maximum departure; when a second trip ties it, the DESC trip_id
        # tiebreak makes the higher trip_id the day's unique last.
        assert last_key == (spill_offset, f"T{len(dep_offsets) - 1}")
        assert first_key == (first_offset, "T0")
        for day_trips in by_day.values():
            assert len(day_trips) == len(dep_offsets)
            assert sum(trip.is_first for trip in day_trips) == 1
            assert sum(trip.is_last for trip in day_trips) == 1
            for trip in day_trips:
                key = (offset_of[trip.trip_id], trip.trip_id)
                assert trip.is_first == (key == first_key)
                assert trip.is_last == (key == last_key)
        # Mid-day query: `now` sits just past the day's first departure with
        # a sub-day (23:59:59) window. T1's departure is inside the window
        # by construction, the day's first is NOT -- so any row flagged
        # is_first here would prove the extremes were window-restricted.
        now_mid = day_one + timedelta(seconds=first_offset + 1)
        windowed = index.upcoming_trips(
            "S1", "S2", now_mid, timedelta(seconds=86_399), 1000
        )
        assert windowed  # the guaranteed mid trip is always inside
        for trip in windowed:
            key = (offset_of[trip.trip_id], trip.trip_id)
            assert trip.is_first == (key == first_key)
            assert trip.is_last == (key == last_key)
    finally:
        index.close()


def _with_agency_timezone(zip_bytes: bytes, tz_name: str) -> bytes:
    """Re-emit a generated feed carrying ``tz_name`` in agency.txt.

    ``_random_gtfs_zip`` hard-codes UTC and is shared with other
    properties, so the cache roundtrip substitutes the timezone here
    instead of widening the generator.
    """
    buf = io.BytesIO()
    with (
        zipfile.ZipFile(io.BytesIO(zip_bytes)) as src,
        zipfile.ZipFile(buf, "w") as dst,
    ):
        for name in src.namelist():
            content = src.read(name)
            if name == "agency.txt":
                content = (
                    "agency_id,agency_name,agency_url,agency_timezone\n"
                    f"A1,T,https://e.com,{tz_name}\n"
                ).encode()
            dst.writestr(name, content)
    return buf.getvalue()


@given(zip_bytes=_random_gtfs_zip(), tz_name=st.sampled_from(TIMEZONES), data=st.data())
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_cache_roundtrip_equivalent(
    zip_bytes: bytes, tz_name: str, data: st.DataObject
) -> None:
    """A reopened cached index answers every query identically to the builder.

    The stored timezone is the DB's most important piece of non-table
    state and is drawn rather than fixed: with a hard-coded UTC feed, an
    index that failed to persist it and defaulted to UTC would still pass.
    """
    with tempfile.TemporaryDirectory() as tmp_dir:
        zip_path = Path(tmp_dir) / "feed.zip"
        zip_path.write_bytes(_with_agency_timezone(zip_bytes, tz_name))
        db_path = Path(tmp_dir) / "static.db"
        try:
            built = StaticIndex.build(zip_path, str(db_path), "ds-rt", None)
        except FeedParseError:
            return
        try:
            assert built.timezone_name == tz_name
            baseline_stops = built.stops()
            baseline_routes = built.routes()
            baseline_agencies = built.agencies()
            baseline_feed_info = built.feed_info()
            stops = [s.id for s in baseline_stops]
            queried = (
                data.draw(
                    st.lists(
                        st.sampled_from(stops), min_size=1, max_size=3, unique=True
                    )
                )
                if stops
                else ["none"]
            )
            origin, destination = queried[0], queried[-1]
            now = datetime(2026, 7, 30, 12, 0, tzinfo=UTC)
            baseline_deps = built.upcoming_departures(
                queried, None, now, timedelta(hours=30), 5
            )
            baseline_trips = built.upcoming_trips(
                origin, destination, now, timedelta(hours=30), 5
            )
        finally:
            built.close()
        reopened = StaticIndex.open_cached(db_path, "ds-rt")
        assert reopened is not None
        try:
            assert reopened.timezone_name == tz_name
            assert reopened.stops() == baseline_stops
            assert reopened.routes() == baseline_routes
            assert reopened.agencies() == baseline_agencies
            assert reopened.feed_info() == baseline_feed_info
            assert (
                reopened.upcoming_departures(queried, None, now, timedelta(hours=30), 5)
                == baseline_deps
            )
            assert (
                reopened.upcoming_trips(
                    origin, destination, now, timedelta(hours=30), 5
                )
                == baseline_trips
            )
        finally:
            reopened.close()


# Degenerate, traversal, separator, unicode and percent-encoded feed ids.
# Every arm stays inside the per-example sandbox and absolute ids are
# filtered out of the free-text arms, so even a broken containment guard
# could only damage the sandbox. Root-like ids ("/" and friends) are too
# destructive to hand to a real rmtree and are covered instead by
# test_purge_cache_rejects_root_like_feed_ids, which stubs rmtree out.
_HOSTILE_FEED_IDS = [
    "",
    " ",
    ".",
    "./",
    "..",
    "../",
    "../victim",
    "..\\victim",
    "mdb-100",
    "mdb-100/",
    "./mdb-100",
    "mdb-100/..",
    "mdb-100/nested",
    "nested/mdb-100",
    "a/../b",
    "..//..",
    "%2e%2e",
    "%2e%2e%2f",
    "..%2fvictim",
    "\u002e\u002e",
    "\uff0e\uff0e",  # fullwidth full stops
    "mdb\u2011100",  # non-breaking hyphen
    "\x00",
]


@given(
    feed_id=st.one_of(
        st.sampled_from(_HOSTILE_FEED_IDS),
        st.text(max_size=12),
        st.text(alphabet=st.characters(categories=["L", "N", "P", "Zs"]), max_size=12),
    ).filter(lambda drawn: not drawn.startswith("/")),
    # Each arm but "drawn" is built from the sandbox inside the test, so
    # the generator cannot name a path outside it.
    arm=st.sampled_from(
        [
            "drawn",
            "absolute_outside",
            "absolute_child",
            "absolute_dot_child",
            "traversal_to_child",
            "separator_to_child",
            "symlink_to_child",
        ]
    ),
)
@settings(
    max_examples=200,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_purge_cache_removes_only_the_named_feed(
    tmp_path: Path, feed_id: str, arm: str
) -> None:
    """purge_cache either removes exactly ``cache_dir/<feed_id>`` or raises
    ValueError, never touches another entry under cache_dir, and is
    idempotent. This is the property that would have caught
    ``purge_cache("")`` deleting the whole cache root.
    """
    sandbox = Path(tempfile.mkdtemp(dir=tmp_path))
    root = sandbox / "cache"
    root.mkdir()
    siblings = ("mdb-100", "mdb-200", "url-abcdef0123456789")
    for name in siblings:
        (root / name).mkdir()
        (root / name / "static.db").write_bytes(b"x")
    (root / "sentinel").write_bytes(b"s")
    victim = sandbox / "victim"
    victim.mkdir()
    (victim / "data").write_bytes(b"precious")
    if arm == "symlink_to_child":
        (root / "evil").symlink_to(root / "mdb-200", target_is_directory=True)
    drawn = {
        "drawn": feed_id,
        "absolute_outside": str(victim / "data"),
        "absolute_child": str(root / "mdb-200"),
        "absolute_dot_child": str(root / "." / "mdb-200"),
        "traversal_to_child": "mdb-100/../mdb-200",
        "separator_to_child": "mdb-100/nested/../../mdb-200",
        "symlink_to_child": "evil",
    }[arm]
    # Absolute ids are only ever built from the sandbox, keeping the
    # generator incapable of naming anything outside tmp_path.
    assert not Path(drawn.replace("\x00", "")).is_absolute() or drawn.startswith(
        str(tmp_path)
    )

    async def scenario() -> bool:
        async with MobilityFeedsClient(cache_dir=root) as client:
            try:
                await client.purge_cache(drawn)
            except ValueError:
                return True
            await client.purge_cache(drawn)  # idempotent: same effect as once
            return False

    rejected = asyncio.run(scenario())
    event(f"purge_cache rejected={rejected}")
    # Only a bare child name is in contract; every constructed arm reaches
    # a feed (or a path outside the cache) by a spelling purge_cache must
    # refuse, so it has to raise rather than purge whatever it resolves to.
    assert rejected or arm == "drawn"
    assert (root / "sentinel").read_bytes() == b"s"
    assert (victim / "data").read_bytes() == b"precious"
    survivors = {name for name in siblings if (root / name / "static.db").is_file()}
    if rejected:
        assert survivors == set(siblings)
        return
    assert not (root / drawn).exists()
    assert len(survivors) >= len(siblings) - 1
    assert survivors >= {name for name in siblings if name != Path(drawn).name}


# Values that are stored happily by the TEXT NOT NULL meta column but are
# not usable ZoneInfo keys. The blob arm survives TEXT affinity as bytes,
# so open_cached sees a non-string timezone.
def _is_unusable_timezone(value: str | bytes) -> bool:
    try:
        ZoneInfo(value)  # type: ignore[arg-type]
    except (KeyError, TypeError, ValueError):  # ZoneInfoNotFoundError is a KeyError
        return True
    return False


_BAD_TIMEZONES = st.one_of(
    st.sampled_from(
        ["", " ", ".", "..", "/", "/UTC", "../escape", "Not/A/Zone", "123"]
    ),
    st.text(max_size=12),
    st.binary(min_size=1, max_size=8),
).filter(_is_unusable_timezone)


def _open_fd_count(path: Path) -> int:
    """Open descriptors in this process pointing at path (0 without /proc)."""
    fd_dir = Path("/proc/self/fd")
    if not fd_dir.is_dir():
        return 0
    target = str(path)
    count = 0
    for entry in fd_dir.iterdir():
        try:
            link = str(entry.readlink())
        except OSError:
            continue  # fd closed while scanning
        count += link == target
    return count


@given(
    payload=st.binary(max_size=64),
    kind=st.sampled_from(
        ["bytes", "valid", "directory", "missing_parent", "bad_timezone"]
    ),
    bad_timezone=_BAD_TIMEZONES,
)
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_open_cached_is_total_over_cache_path_contents(
    payload: bytes, kind: str, bad_timezone: str | bytes
) -> None:
    """open_cached returns an index or None for anything at db_path, never
    raises, and the index it returns carries the requested dataset id. A
    cache whose only defect is unusable timezone metadata is structurally
    valid down to StaticIndex.__init__, so it exercises the deepest layer
    the rebuild-on-None contract has to cover; a rejected cache must not
    leave the connection it opened behind.
    """
    with tempfile.TemporaryDirectory() as tmp_dir:
        db_path = Path(tmp_dir) / "static.db"
        if kind == "bytes":
            db_path.write_bytes(payload)
        elif kind in {"valid", "bad_timezone"}:
            zip_path = Path(tmp_dir) / "feed.zip"
            zip_path.write_bytes(build_gtfs_zip_bytes())
            StaticIndex.build(zip_path, str(db_path), "ds-cache", None).close()
        elif kind == "directory":
            db_path.mkdir()
        else:
            db_path = Path(tmp_dir) / "gone" / "static.db"
        if kind == "bad_timezone":
            with sqlite3.connect(db_path) as conn:
                conn.execute(
                    "UPDATE meta SET value = ? WHERE key = 'timezone'", (bad_timezone,)
                )
            conn.close()
        fds_before = _open_fd_count(db_path)
        index = StaticIndex.open_cached(db_path, "ds-cache")
        event(f"open_cached({kind}) -> {'index' if index is not None else 'None'}")
        if index is None:
            assert _open_fd_count(db_path) == fds_before  # no leaked connection
            return
        try:
            assert kind == "valid"  # only a real cached DB may open
            assert index.dataset_id == "ds-cache"
            assert index.stops()
        finally:
            index.close()


@given(zip_bytes=_random_gtfs_zip(), data=st.data())
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_generated_feeds_end_to_end_totality(
    zip_bytes: bytes, data: st.DataObject
) -> None:
    """build + every query is total over messy-but-structured feeds; arrivals
    only ever reference queried stops and carry tz-aware datetimes.
    """
    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as fp:
        fp.write(zip_bytes)
        zip_path = Path(fp.name)
    try:
        try:
            index = StaticIndex.build(zip_path, ":memory:", "ds-gen", None)
        except FeedParseError:
            return  # acceptable outcome for genuinely unbuildable feeds
    finally:
        zip_path.unlink(missing_ok=True)
    try:
        all_stops = index.stops()
        index.routes()
        probe_stop = data.draw(
            st.sampled_from([s.id for s in all_stops] + ["missing-stop"])
        )
        index.routes_serving(probe_stop)
        index.headsigns_serving(probe_stop)
        queried = data.draw(
            st.lists(
                st.sampled_from([s.id for s in all_stops] + ["missing-stop"]),
                min_size=1,
                max_size=3,
                unique=True,
            )
        )
        now = datetime(2026, 7, 30, 12, 0, tzinfo=UTC)
        departures = index.upcoming_departures(
            queried, None, now, timedelta(hours=30), per_stop_limit=5
        )
        for dep in departures:
            assert dep.stop_id in queried
            assert dep.departure.tzinfo is not None
            assert now <= dep.departure <= now + timedelta(hours=30)
        assert departures == sorted(
            departures, key=lambda dep: (dep.departure, dep.trip_id, dep.stop_id)
        )
        per_stop: dict[str, int] = {}
        for dep in departures:
            per_stop[dep.stop_id] = per_stop.get(dep.stop_id, 0) + 1
        assert all(count <= 5 for count in per_stop.values())
        route_ids = {route.id for route in index.routes()}
        assert {r.id for r in index.routes_serving(probe_stop)} <= route_ids
        # Two-sided zone law against the REAL TransitFeedHandle.stops_in (a
        # detached instance, per the plan note — reuses production logic
        # rather than re-deriving it, so a bug in stops_in's filter (e.g. a
        # dropped coordinate-null check) would be caught here).
        zone = Circle(latitude=34.05, longitude=-118.25, radius_m=500_000.0)
        handle = TransitFeedHandle.__new__(TransitFeedHandle)
        handle._snapshot = _Snapshot.of(index)
        returned = handle.stops_in(zone)
        assert all(
            s.latitude is not None
            and s.longitude is not None
            and in_circle(zone, s.latitude, s.longitude)
            for s in returned
        )
        in_circle_with_coords = {
            s.id
            for s in all_stops
            if s.latitude is not None
            and s.longitude is not None
            and in_circle(zone, s.latitude, s.longitude)
        }
        assert {s.id for s in returned} == in_circle_with_coords
    finally:
        index.close()


_FIXTURE_TRIPS = ["T1", "T2", "T4"]
_FIXTURE_HEADSIGNS = {"T1": "Downtown", "T2": "Downtown", "T4": "Holiday"}
_MERGE_STOPS = ["S1", "S2"]
# 2026-07-30 is a Thursday, so WKDY runs and SPECIAL does not: the fixture
# board holds exactly these three scheduled rows (08:00:30 PDT = 15:00:30Z).
_MERGE_BASE = datetime(2026, 7, 30, 15, 0, 30, tzinfo=UTC)
_MERGE_SCHEDULE = [
    ("T1", "S1", _MERGE_BASE),
    ("T1", "S2", _MERGE_BASE + timedelta(minutes=10)),
    ("T2", "S1", _MERGE_BASE + timedelta(minutes=30)),
]
# The one explicit S1 departure prediction every drawn "predicted" trip gets.
_MERGE_PREDICTED_AT = _MERGE_BASE + timedelta(minutes=5)
# Each candidate `now` sits inside the one-hour grace window of all three
# scheduled rows, so which rows are CANDIDATES never varies with the draw --
# only whether the post-merge past-row drop fires on them.
_MERGE_NOWS = [
    datetime(2026, 7, 30, 14, 45, tzinfo=UTC),  # ahead of every row
    datetime(2026, 7, 30, 15, 1, 30, tzinfo=UTC),
    datetime(2026, 7, 30, 15, 5, 30, tzinfo=UTC),
    datetime(2026, 7, 30, 15, 11, tzinfo=UTC),
]
_MERGE_NOW = _MERGE_NOWS[0]
# A limit big enough that it can never bind on these scenarios, used to read
# the whole merged board as the oracle input for the limited queries.
_UNLIMITED = 100
# The fixture's own trips all run on R1, so ADDED rows announcing R2 are what
# make a route filter discriminate.
_ADDED_ROUTES = ["R1", "R2"]


def _expected_route(trip_id: str | None, added_routes: dict[str, str]) -> str | None:
    """The route a row MUST carry, read off the fixture rather than the row.

    Keeping the oracle independent of ``row.route_id`` means a plumbing bug
    that mislabels a row's route cannot agree with the filter oracle.
    """
    if trip_id is None:
        return None
    return added_routes.get(trip_id, "R1")


def _expected_headsign(trip_id: str | None, added_ids: set[str]) -> str | None:
    """The TRIP-level headsign the fixture gives ``trip_id``; RT-added: None."""
    if trip_id is None or trip_id in added_ids:
        return None
    return _FIXTURE_HEADSIGNS[trip_id]


def _model_effective_departure(row: StopArrival, now: datetime) -> datetime:
    """The documented fallback chain, written out independently of the source.

    Predicted departure, else scheduled departure, else the predicted
    arrival of an arrival-only RT-added call, else ``now`` for a row that
    announces no time at all.
    """
    for candidate in (
        row.predicted_departure,
        row.scheduled_departure,
        row.predicted_arrival,
    ):
        if candidate is not None:
            return candidate
    return now


def _model_sort_key(row: StopArrival, now: datetime) -> tuple[datetime, str, str]:
    """The documented total order: effective departure, trip id, stop id."""
    return (_model_effective_departure(row, now), row.trip_id or "", row.stop_id)


# An ADDED stop call: (trip_id, route_id, stop_id, arrival, departure).
_AddedCall = tuple[str, str | None, str, datetime | None, datetime | None]


def _arrivals_rt_message(
    canceled: list[str],
    predicted: list[tuple[str, datetime]],
    added: list[_AddedCall],
) -> gtfs_realtime_pb2.FeedMessage:
    """Cancellations, explicit S1 departure predictions, and ADDED stop calls.

    A None arrival/departure in an ADDED call leaves that field off the
    StopTimeUpdate entirely, so a call with neither announces no time at all.
    """
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    for trip_id in canceled:
        entity = msg.entity.add()
        entity.id = f"c-{trip_id}"
        entity.trip_update.trip.trip_id = trip_id
        entity.trip_update.trip.schedule_relationship = (
            gtfs_realtime_pb2.TripDescriptor.CANCELED
        )
    for trip_id, predicted_at in predicted:
        entity = msg.entity.add()
        entity.id = f"p-{trip_id}"
        entity.trip_update.trip.trip_id = trip_id
        stu = entity.trip_update.stop_time_update.add()
        stu.stop_id = "S1"
        stu.departure.time = int(predicted_at.timestamp())
    # One TripUpdate per added trip ("at most one trip_update per actual
    # trip"), its calls in order.
    entities: dict[str, gtfs_realtime_pb2.FeedEntity] = {}
    for trip_id, route_id, stop_id, arrival, departure in added:
        entity = entities.get(trip_id)
        if entity is None:
            entity = entities[trip_id] = msg.entity.add()
            entity.id = f"a-{len(entities)}"
            entity.trip_update.trip.trip_id = trip_id
            if route_id is not None:
                entity.trip_update.trip.route_id = route_id
            entity.trip_update.trip.schedule_relationship = (
                gtfs_realtime_pb2.TripDescriptor.ADDED
            )
        stu = entity.trip_update.stop_time_update.add()
        stu.stop_id = stop_id
        if arrival is not None:
            stu.arrival.time = int(arrival.timestamp())
        if departure is not None:
            stu.departure.time = int(departure.timestamp())
    return msg


def _run_arrivals_merge_scenario(
    msg: gtfs_realtime_pb2.FeedMessage,
    batches: list[list[ArrivalsQuery]],
    now: datetime,
    lookahead: timedelta = timedelta(hours=1),
) -> tuple[list[list[list[StopArrival]]], list[int]]:
    """Serve the fixture feed plus ``msg``, then one get_arrivals call per batch.

    Returns each call's per-query boards and how many realtime TripUpdates
    fetches that call issued -- the realtime route is scripted with spare
    responses, so an implementation that fetches per query records a higher
    count instead of erroring on an exhausted queue.
    """

    async def scenario() -> tuple[list[list[list[StopArrival]]], list[int]]:
        api = MockApi()
        await api.start()
        try:
            base = api.url()
            api.post("/v1/tokens", payload=TOKEN_RESPONSE)
            api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get(
                "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
                payload=[with_base(GTFS_RT_FEED, base)],
            )
            api.get(
                "/hosted/mdb-100.zip",
                body=build_gtfs_zip_bytes(),
                content_type="application/zip",
            )
            body = msg.SerializeToString()
            spare = sum(len(queries) for queries in batches) + len(batches)
            for _ in range(spare):
                api.get("/rt/all", body=body, content_type="application/octet-stream")
            boards: list[list[list[StopArrival]]] = []
            fetches: list[int] = []
            async with (
                MobilityFeedsClient("t", base_url=base) as client,
                closing_handles(client),
            ):
                handle = await client.get_transit_feed("mdb-100")
                for queries in batches:
                    before = _rt_fetch_count(api)
                    boards.append(
                        await handle.get_arrivals(
                            queries, start=now, end=now + lookahead
                        )
                    )
                    fetches.append(_rt_fetch_count(api) - before)
            return boards, fetches
        finally:
            await api.stop()

    return asyncio.run(scenario())


def _rt_fetch_count(api: MockApi) -> int:
    """How many realtime TripUpdates fetches the mock server has served."""
    return sum(1 for request in api.requests if request.path == "/rt/all")


def _expected_rt_fetches(queries: list[ArrivalsQuery]) -> int:
    """Realtime fetches one get_arrivals call over ``queries`` must issue.

    One per CALL, never per query -- except that a batch whose every query
    matches nothing (an empty stop, route or headsign list: None is no
    filter) or asks for no row (``limit=0``) short-circuits to empty boards
    before any fetch.
    """
    return (
        1
        if any(
            query.stop_ids
            and query.route_ids != ()
            and query.headsigns != ()
            and query.limit != 0
            for query in queries
        )
        else 0
    )


@dataclass(frozen=True)
class _MergeScenario:
    """One drawn merge example: the RT message plus what it must imply."""

    msg: gtfs_realtime_pb2.FeedMessage
    canceled: list[str]
    predicted: list[str]
    added_routes: dict[str, str]
    added_departures: dict[str, datetime]
    now: datetime
    limit: int


@st.composite
def _merge_scenarios(draw: st.DrawFn) -> _MergeScenario:
    """A cancellation/prediction/ADDED draw over the fixture feed.

    The cancelable pool includes the generated ADDED ids (which are disjoint
    from ``_FIXTURE_TRIPS``), so cancellation-over-added is reachable at all;
    a forced boolean cancels GEN-ADDED-0 on a fraction of examples rather
    than leaving that case to sampling luck.
    """
    added_count = draw(st.integers(0, 3))
    added_ids = [f"GEN-ADDED-{i}" for i in range(added_count)]
    added_routes = {
        trip_id: draw(st.sampled_from(_ADDED_ROUTES)) for trip_id in added_ids
    }
    added_departures = {
        trip_id: _MERGE_BASE + timedelta(seconds=60 * (index + 1))
        for index, trip_id in enumerate(added_ids)
    }
    cancel_first_added = draw(st.booleans())
    canceled = draw(
        st.lists(
            st.sampled_from([*_FIXTURE_TRIPS, *added_ids]), max_size=3, unique=True
        )
    )
    if added_ids and cancel_first_added and added_ids[0] not in canceled:
        canceled.append(added_ids[0])
    predicted = draw(st.lists(st.sampled_from(_FIXTURE_TRIPS), max_size=3, unique=True))
    return _MergeScenario(
        msg=_arrivals_rt_message(
            canceled,
            [(trip_id, _MERGE_PREDICTED_AT) for trip_id in predicted],
            [
                (trip_id, added_routes[trip_id], "S1", None, added_departures[trip_id])
                for trip_id in added_ids
            ],
        ),
        canceled=canceled,
        predicted=predicted,
        added_routes=added_routes,
        added_departures=added_departures,
        now=draw(st.sampled_from(_MERGE_NOWS)),
        limit=draw(st.integers(0, len(_MERGE_SCHEDULE) + 3)),
    )


@given(scenario=_merge_scenarios())
@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_arrivals_merge_invariants(scenario: _MergeScenario) -> None:
    """The merged board equals a FULL independent model of it: canceled
    fixture trips shown at their scheduled times, flagged, canceled ADDED
    trips absent, each predicted trip's S1 row at its announced epoch, every
    non-canceled ADDED call present exactly once at its announced stop,
    rows whose effective departure is before ``now`` dropped, and the whole
    list in documented sort order.

    ``limit`` is then pinned as a cap on the board AS A WHOLE -- drawn small
    enough to bind, asserted equal to a plain truncation of the unlimited
    board, so per-stop limiting cannot pass -- and a route-filtered sibling
    query in the SAME batch pins filter-before-limit: it keeps its own R1
    rows even where the unfiltered board's limit crowded them out.

    Deleting the ADDED-row merge loop entirely once survived the suite,
    hence the exactly-once ADDED claims; the realtime flag claim stays
    one-sided-free (``==``, not ``is True``) so a flag that spreads to
    unpredicted rows fails too.
    """
    now = scenario.now
    added_ids = set(scenario.added_departures)
    boards, fetches = _run_arrivals_merge_scenario(
        scenario.msg,
        [
            [
                ArrivalsQuery(_MERGE_STOPS, limit=_UNLIMITED),
                ArrivalsQuery(_MERGE_STOPS, limit=scenario.limit),
                ArrivalsQuery(_MERGE_STOPS, ["R1"], limit=scenario.limit),
            ]
        ],
        now,
    )
    [[unlimited, limited, route_limited]] = boards
    assert fetches == [1]  # one TripUpdates fetch for the whole batch

    # A predicted trip's S1 departure time is its delay at S1 ("a delay
    # computed by comparing the time against the GTFS schedule time"),
    # carried on to the trip's later calls.
    s1_at = {trip: at for trip, stop, at in _MERGE_SCHEDULE if stop == "S1"}

    def predicted_at(trip_id: str, stop_id: str, scheduled: datetime) -> datetime:
        if trip_id not in scenario.predicted or trip_id in scenario.canceled:
            return scheduled
        if stop_id == "S1":
            return _MERGE_PREDICTED_AT
        return scheduled + (_MERGE_PREDICTED_AT - s1_at[trip_id])

    candidates = [
        (trip_id, stop_id, predicted_at(trip_id, stop_id, scheduled))
        for trip_id, stop_id, scheduled in _MERGE_SCHEDULE
    ] + [
        (trip_id, "S1", departure)
        for trip_id, departure in scenario.added_departures.items()
        if trip_id not in scenario.canceled
    ]
    expected = sorted(
        (row for row in candidates if row[2] >= now),
        key=lambda row: (row[2], row[0], row[1]),
    )
    event(f"past-row drop fired: {len(expected) < len(candidates)}")
    event(f"limit binds: {scenario.limit < len(unlimited)}")
    assert [
        (row.trip_id, row.stop_id, _model_effective_departure(row, now))
        for row in unlimited
    ] == expected

    for row in unlimited:
        assert row.route_id == _expected_route(row.trip_id, scenario.added_routes)
        assert row.headsign == _expected_headsign(row.trip_id, added_ids)
        if row.trip_id in added_ids:
            assert row.realtime is True
            assert row.canceled is False
            assert row.scheduled_departure is None
        else:
            canceled = row.trip_id in scenario.canceled
            assert row.canceled is canceled
            assert row.realtime == (canceled or row.trip_id in scenario.predicted)
            if canceled:
                assert row.predicted_arrival is row.predicted_departure is None
    for trip_id, departure in scenario.added_departures.items():
        rows = [row for row in unlimited if row.trip_id == trip_id]
        if trip_id in scenario.canceled or departure < now:
            assert rows == []
            continue
        (row,) = rows
        assert row.stop_id == "S1"
        assert row.predicted_departure == departure

    assert len(limited) <= scenario.limit
    assert limited == unlimited[: scenario.limit]
    assert (
        route_limited
        == [
            row
            for row in unlimited
            if _expected_route(row.trip_id, scenario.added_routes) == "R1"
        ][: scenario.limit]
    )
    for board in (unlimited, limited, route_limited):
        keys = [_model_sort_key(row, now) for row in board]
        assert keys == sorted(keys)


_BATCH_STOPS = ["S1", "S2", "S3"]
_BATCH_ROUTE_FILTERS: list[list[str] | None] = [
    None,
    [],
    ["R1"],
    ["R2"],
    ["R1", "R2"],
    ["NOPE"],
]
_BATCH_HEADSIGN_FILTERS: list[list[str] | None] = [
    None,
    [],
    ["Downtown"],
    ["Holiday"],
    ["Downtown", "Nope"],
]


@st.composite
def _arrivals_batches(
    draw: st.DrawFn,
) -> tuple[gtfs_realtime_pb2.FeedMessage, list[ArrivalsQuery]]:
    """An RT message plus 1-4 queries whose stop lists overlap each other,
    repeat ids within one query, and (on a fraction of draws) include an
    EMPTY stop list alongside non-empty ones, with per-query filters and
    limits drawn independently.
    """
    count = draw(st.integers(1, 4))
    # == count leaves every query non-empty; otherwise that query is empty.
    empty_at = draw(st.integers(0, count))
    queries = []
    for index in range(count):
        size = 0 if index == empty_at else draw(st.integers(1, 3))
        queries.append(
            ArrivalsQuery(
                draw(
                    st.lists(
                        st.sampled_from(_BATCH_STOPS), min_size=size, max_size=size
                    )
                ),
                draw(st.sampled_from(_BATCH_ROUTE_FILTERS)),
                draw(st.sampled_from(_BATCH_HEADSIGN_FILTERS)),
                limit=draw(st.integers(0, 4)),
            )
        )
    added_count = draw(st.integers(0, 2))
    added_ids = [f"GEN-ADDED-{index}" for index in range(added_count)]
    canceled = draw(
        st.lists(
            st.sampled_from([*_FIXTURE_TRIPS, *added_ids]), max_size=2, unique=True
        )
    )
    predicted = draw(st.lists(st.sampled_from(_FIXTURE_TRIPS), max_size=2, unique=True))
    msg = _arrivals_rt_message(
        canceled,
        [(trip_id, _MERGE_PREDICTED_AT) for trip_id in predicted],
        [
            (
                trip_id,
                draw(st.sampled_from(_ADDED_ROUTES)),
                draw(st.sampled_from(_BATCH_STOPS)),
                None,
                _MERGE_BASE + timedelta(seconds=60 * (index + 1)),
            )
            for index, trip_id in enumerate(added_ids)
        ],
    )
    return msg, queries


@given(scenario=_arrivals_batches())
@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_arrivals_batch_equals_per_query_calls(
    scenario: tuple[gtfs_realtime_pb2.FeedMessage, list[ArrivalsQuery]],
) -> None:
    """Batching is pure factorization: one call over n queries returns exactly
    what n single-query calls return, element for element -- so the shared
    scheduled query over the UNION of stops, the single merge, and the
    per-query filter/limit pass cannot leak across queries (a query seeing
    another query's stops, or losing its own, breaks this).

    Separately: the batch issues exactly ONE realtime fetch no matter how
    many queries it carries, which is the whole point of the batched shape.
    """
    msg, queries = scenario
    boards, fetches = _run_arrivals_merge_scenario(
        msg, [queries, *([query] for query in queries)], _MERGE_NOW
    )
    batched, *singletons = boards
    event(f"queries: {len(queries)}")
    event(f"non-empty boards: {sum(1 for board in batched if board)}")
    assert batched == [board for [board] in singletons]
    assert fetches == [
        _expected_rt_fetches(batch) for batch in [queries, *([q] for q in queries)]
    ]


# 2026-07-31 is a Friday with the SPECIAL calendar_dates exception, so WKDY
# (T1/T2, headsign Downtown) and SPECIAL (T4, headsign Holiday) both run: a
# two-hour window holds four scheduled rows under two distinct headsigns.
_HEADSIGN_NOW = datetime(2026, 7, 31, 14, 45, tzinfo=UTC)
_HEADSIGN_LOOKAHEAD = timedelta(hours=2)
_HEADSIGN_ADDED_AT = datetime(2026, 7, 31, 15, 20, tzinfo=UTC)


@st.composite
def _headsign_scenarios(
    draw: st.DrawFn,
) -> tuple[gtfs_realtime_pb2.FeedMessage, set[str], list[str], int]:
    """A headsign subset (possibly empty), a limit, and 0-2 ADDED calls."""
    headsigns = draw(
        st.lists(
            st.sampled_from(["Downtown", "Holiday", "Nope"]), max_size=3, unique=True
        )
    )
    added_ids = [f"GEN-ADDED-{index}" for index in range(draw(st.integers(0, 2)))]
    msg = _arrivals_rt_message(
        [],
        [],
        [
            (
                trip_id,
                "R1",
                "S1",
                None,
                _HEADSIGN_ADDED_AT + timedelta(seconds=60 * (index + 1)),
            )
            for index, trip_id in enumerate(added_ids)
        ],
    )
    return msg, set(added_ids), headsigns, draw(st.integers(0, 4))


@given(scenario=_headsign_scenarios())
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_arrivals_headsign_filter_matches_oracle(
    scenario: tuple[gtfs_realtime_pb2.FeedMessage, set[str], list[str], int],
) -> None:
    """A query's ``headsigns`` returns exactly the TRIP-level-headsign subset
    of the merged board, truncated to ``limit`` AFTER filtering -- with the
    oracle reading each row's expected headsign off the FIXTURE rather than
    off the row, so a filter matching the per-stop ``stop_headsign`` (or
    letting a None headsign through) cannot agree with it.

    RT-added rows announce no headsign, so a non-empty filter never returns
    one; an EMPTY list matches nothing, for ``headsigns`` and ``route_ids``
    alike, RT-added rows included.
    """
    msg, added_ids, headsigns, limit = scenario
    allowed = set(headsigns)
    boards, _ = _run_arrivals_merge_scenario(
        msg,
        [
            [
                ArrivalsQuery(_MERGE_STOPS, limit=_UNLIMITED),
                ArrivalsQuery(_MERGE_STOPS, headsigns=headsigns, limit=limit),
                ArrivalsQuery(_MERGE_STOPS, [], [], limit=_UNLIMITED),
            ]
        ],
        _HEADSIGN_NOW,
        _HEADSIGN_LOOKAHEAD,
    )
    [[board, filtered, nothing]] = boards
    # Non-vacuity: both fixture headsigns must actually be on the board.
    assert {_expected_headsign(row.trip_id, added_ids) for row in board} >= {
        "Downtown",
        "Holiday",
    }
    for row in board:
        assert row.headsign == _expected_headsign(row.trip_id, added_ids)
    event(f"limit binds: {limit < len(board)}")

    keep = [
        row for row in board if _expected_headsign(row.trip_id, added_ids) in allowed
    ]
    assert filtered == keep[:limit]
    assert all(row.trip_id not in added_ids for row in filtered)
    assert nothing == []  # empty filter lists match nothing


_SORT_ADDED_POOL = ["GEN-A", "GEN-B"]
_SORT_CALL_KINDS = ["departure", "arrival_only", "both", "none"]


@st.composite
def _sort_scenarios(
    draw: st.DrawFn,
) -> tuple[gtfs_realtime_pb2.FeedMessage, list[tuple[str, str, datetime | None]]]:
    """ADDED calls spanning every time shape: departure-only, arrival-only,
    both, and NEITHER (the row that sorts at ``now``), at offsets that
    include times before ``now``. Repeating a trip id across stops at the
    same instant is deliberate: that is the only way the stop_id tie-break
    can bite.
    """
    calls: list[_AddedCall] = []
    expected: list[tuple[str, str, datetime | None]] = []
    for _ in range(draw(st.integers(0, 4))):
        trip_id = draw(st.sampled_from(_SORT_ADDED_POOL))
        stop_id = draw(st.sampled_from(_MERGE_STOPS))
        kind = draw(st.sampled_from(_SORT_CALL_KINDS))
        when = _MERGE_BASE + timedelta(minutes=draw(st.integers(-30, 40)))
        arrival = when if kind in ("arrival_only", "both") else None
        departure = when if kind in ("departure", "both") else None
        calls.append((trip_id, "R1", stop_id, arrival, departure))
        expected.append((trip_id, stop_id, departure or arrival))
    return _arrivals_rt_message([], [], calls), expected


@given(scenario=_sort_scenarios())
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_arrivals_sort_order_is_total(
    scenario: tuple[
        gtfs_realtime_pb2.FeedMessage, list[tuple[str, str, datetime | None]]
    ],
) -> None:
    """Every returned board is in ``(effective departure, trip_id or "",
    stop_id)`` order under the FULL fallback chain -- including arrival-only
    RT-added rows. An RT-added call with no time at all has nowhere on a
    board to go and is not shown.

    The expected board is modelled end to end, so a timeless row showing up
    anywhere fails here rather than passing an order-only check.
    """
    msg, added = scenario
    now = _MERGE_NOW
    boards, _ = _run_arrivals_merge_scenario(
        msg, [[ArrivalsQuery(_MERGE_STOPS, limit=_UNLIMITED)]], now
    )
    [[board]] = boards
    candidates = [
        *_MERGE_SCHEDULE,
        *(
            (trip_id, stop_id, when)
            for trip_id, stop_id, when in added
            if when is not None
        ),
    ]
    expected = sorted(
        (row for row in candidates if row[2] >= now),
        key=lambda row: (row[2], row[0], row[1]),
    )
    event(f"timeless rows: {sum(1 for _, _, when in added if when is None)}")
    assert [
        (row.trip_id, row.stop_id, _model_effective_departure(row, now))
        for row in board
    ] == expected
    keys = [_model_sort_key(row, now) for row in board]
    assert keys == sorted(keys)


_GBFS_ZONE = Circle(latitude=34.05, longitude=-118.25, radius_m=2_000.0)
# Points are drawn CONSTRUCTIVELY, as a metre offset from the zone centre: a
# wide lat/lon box (the previous ~22km x 18km one, against a 2km radius) put
# only 1 of 1015 generated rows inside the zone, so the filter's "keep" path
# was effectively never exercised. A +-2.5km square puts ~50% inside.
_ZONE_OFFSET_M = st.floats(-2_500.0, 2_500.0)
_M_PER_DEG = 111_320.0


def _gbfs_id_text(max_size: int) -> st.SearchStrategy[str]:
    """Row ids that never spell the sentinel the "None"-coercion properties use.

    A producer may legitimately send the string "None" as an id, and the
    library passes it through verbatim -- which the properties cannot tell
    apart from the library synthesizing str(None). Mapped rather than
    filtered so no draw is rejected.
    """
    return st.text(min_size=1, max_size=max_size).map(
        lambda value: "id" if trim(value) in _STRINGIFIED else value  # as read
    )


# What stringifying a non-id JSON value spells: None, a boolean, a
# non-finite number. Properties assert no id reads as one of these.
_STRINGIFIED = frozenset({"None", "True", "False", "nan", "inf", "-inf"})


@st.composite
def _zone_row(draw: st.DrawFn, id_key: str) -> dict[str, object]:
    """One GBFS row offset from the zone centre, sometimes coordinate-less.

    Real documents ship rows without coordinates, and both filters must
    drop those rather than place them at (0, 0).
    """
    north = draw(_ZONE_OFFSET_M)
    east = draw(_ZONE_OFFSET_M)
    latitude = _GBFS_ZONE.latitude + north / _M_PER_DEG
    longitude = _GBFS_ZONE.longitude + east / (
        _M_PER_DEG * math.cos(math.radians(_GBFS_ZONE.latitude))
    )
    return {
        id_key: draw(_gbfs_id_text(6)),
        "lat": draw(st.just(latitude) | st.none()),
        "lon": draw(st.just(longitude) | st.none()),
    }


def _gbfs_handle(documents: dict[str, object]) -> GbfsFeedHandle:
    """A detached handle whose named endpoints serve pre-cached documents.

    The cache entries never expire, so no method of the handle ever reaches
    the network; ``documents`` maps an endpoint name to that document's
    ``data`` envelope.
    """
    handle = GbfsFeedHandle.__new__(GbfsFeedHandle)
    handle._endpoints = {name: f"https://gbfs.invalid/{name}" for name in documents}
    handle._discovery_url = None
    # Never fetches (all cached); only asked what a request would carry.
    session = SimpleNamespace(
        headers={},
        cookie_jar=SimpleNamespace(filter_cookies=lambda _url: {}),
        auth=None,
    )
    handle._client = SimpleNamespace(_get_session=lambda: session)  # type: ignore[assignment]
    handle._headers = None
    handle._docs = FreshnessCache()
    for name, data in documents.items():
        handle._docs._entries[handle._endpoints[name]] = _Entry(
            value={"data": data},
            fields={},
            stored_at=0.0,
            lifetime=float("inf"),
        )
    return handle


@given(rows=st.lists(_zone_row("bike_id"), max_size=8))
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_gbfs_vehicles_zone_filter_law(rows: list[dict[str, object]]) -> None:
    """get_vehicles(zone) keeps exactly the coord-having rows inside the
    zone; nothing else.
    """
    handle = _gbfs_handle({"free_bike_status": {"bikes": rows}})
    unfiltered = asyncio.run(handle.get_vehicles(None))
    filtered = asyncio.run(handle.get_vehicles(_GBFS_ZONE))
    event(f"vehicles: any row inside the zone: {bool(filtered)}")
    assert filtered == [
        v for v in unfiltered if in_circle(_GBFS_ZONE, v.latitude, v.longitude)
    ]


@given(data=st.data())
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_gbfs_stations_zone_filter_and_merge_law(data: st.DataObject) -> None:
    """get_stations: the zone keeps exactly the coord-having rows inside the
    circle, and the status merge is keyed by station_id -- each station gets
    ITS OWN status row's values, a station with no status row reads
    all-unknown, status rows for unknown ids are ignored, and the result
    does not depend on the order the status rows arrive in.
    """
    info_rows = data.draw(
        st.lists(
            _zone_row("station_id"),
            max_size=6,
            unique_by=lambda row: trim(str(row["station_id"])),  # distinct as read
        )
    )
    # An id is read trimmed; a blank one is no id: skipped.
    station_ids = [
        read for row in info_rows if (read := as_read(str(row["station_id"])))
    ]
    covered = data.draw(
        st.lists(st.booleans(), min_size=len(station_ids), max_size=len(station_ids))
    )
    # Distinct per-station counts: a merge keyed on anything but station_id
    # would hand a station the wrong one.
    expected_bikes = {
        station_id: index
        for index, (station_id, include) in enumerate(
            zip(station_ids, covered, strict=True)
        )
        if include
    }
    status_rows: list[dict[str, object]] = [
        {"station_id": station_id, "num_bikes_available": bikes, "is_renting": True}
        for station_id, bikes in expected_bikes.items()
    ]
    # Orphan ids are 8+ chars, so they cannot collide with a drawn id.
    status_rows += [
        {"station_id": f"orphan-{index}", "num_bikes_available": 99, "docks": 1}
        for index in range(data.draw(st.integers(0, 3)))
    ]

    def documents(status: list[dict[str, object]]) -> dict[str, object]:
        return {
            "station_information": {"stations": info_rows},
            "station_status": {"stations": status},
        }

    handle = _gbfs_handle(documents(status_rows))
    unfiltered = asyncio.run(handle.get_stations(None))
    filtered = asyncio.run(handle.get_stations(_GBFS_ZONE))
    event(f"stations: any row inside the zone: {bool(filtered)}")
    assert [station.id for station in unfiltered] == station_ids
    assert filtered == [
        station
        for station in unfiltered
        if station.latitude is not None
        and station.longitude is not None
        and in_circle(_GBFS_ZONE, station.latitude, station.longitude)
    ]
    for station in unfiltered:
        assert station.bikes_available == expected_bikes.get(station.id)
        assert station.is_renting is (True if station.id in expected_bikes else None)
    reversed_handle = _gbfs_handle(documents(list(reversed(status_rows))))
    shuffled_handle = _gbfs_handle(documents(data.draw(st.permutations(status_rows))))
    assert asyncio.run(reversed_handle.get_stations(None)) == unfiltered
    assert asyncio.run(shuffled_handle.get_stations(None)) == unfiltered


_EARTH_HALF_CIRCUMFERENCE_M = math.pi * 6_371_000.0
# Metres per degree of latitude along a meridian, for the calibration law
# below. Written from first principles (R * pi / 180), NOT imported from
# geo.py, so a wrong radius there cannot cancel out of the oracle.
_M_PER_DEG_LAT = 6_371_000.0 * math.pi / 180.0


@given(
    # Full domain, including the poles, where cos(phi) -> 0. The previous
    # +-85/+-179 clipping excluded them and nothing else covered them.
    lat1=st.floats(-90, 90),
    lon1=st.floats(-180, 180),
    lat2=st.floats(-90, 90),
    lon2=st.floats(-180, 180),
    third=st.tuples(st.floats(-90, 90), st.floats(-180, 180)),
)
def test_great_circle_metric_laws(
    lat1: float,
    lon1: float,
    lat2: float,
    lon2: float,
    third: tuple[float, float],
) -> None:
    """Non-negativity, symmetry, identity-of-indiscernibles (same point),
    the trivial upper bound (half the Earth's circumference), and the
    triangle inequality via a third drawn point.

    The triangle inequality does NOT catch a lat/lon argument swap:
    measured over 2000 examples the swapped implementation produces zero
    violations, because swapping the coordinates is a bijection of the
    sphere and the composition is still a metric. The calibration law
    below is what catches that.
    """
    lat3, lon3 = third
    d_ab = great_circle_m(lat1, lon1, lat2, lon2)
    d_bc = great_circle_m(lat2, lon2, lat3, lon3)
    d_ac = great_circle_m(lat1, lon1, lat3, lon3)
    assert d_ab >= 0
    assert abs(d_ab - great_circle_m(lat2, lon2, lat1, lon1)) < 1e-6
    assert great_circle_m(lat1, lon1, lat1, lon1) < 1e-6
    assert d_ab <= _EARTH_HALF_CIRCUMFERENCE_M + 1.0
    # Epsilon in metres: these distances reach ~2e7, so float rounding in
    # sqrt/asin is worth more slack than the 1e-6 used for the exact laws.
    assert d_ac <= d_ab + d_bc + 1e-3


@given(lat1=st.floats(-90, 90), lat2=st.floats(-90, 90), lon=st.floats(-180, 180))
def test_great_circle_along_a_meridian_equals_arc_length(
    lat1: float, lat2: float, lon: float
) -> None:
    """Calibration, not just structure: two points on the SAME meridian are
    exactly |dlat| degrees of arc apart, so the distance must equal
    |dlat| * R * pi / 180 whatever longitude they share.

    This is the law the metric laws cannot express. All of them -- including
    the triangle inequality -- survive a lat/lon argument swap and a wrong
    Earth radius; this one fails on both (verified over a 150-point probe
    grid: 58 violations under the swap, 145 under a halved radius).
    """
    distance = great_circle_m(lat1, lon, lat2, lon)
    expected = abs(lat2 - lat1) * _M_PER_DEG_LAT
    assert math.isclose(distance, expected, rel_tol=1e-9, abs_tol=1e-6)


@given(
    entries=st.lists(
        st.tuples(
            st.sampled_from(["", " \x1b", "Bonjour", " Hello\t", "Hallo", "\u3000"]),
            st.sampled_from(
                ["de", "fr", "en", "EN", "en-US", "en_GB", " en\t", "eng", "", " "]
            ),
        ),
        max_size=5,
    )
)
def test_first_translation_follows_the_spec_order(
    entries: list[tuple[str, str]],
) -> None:
    """TranslatedString: the (default UI language) English translation --
    any tag whose primary subtag is "en" -- else "If some translation has
    an unspecified language code, that translation is picked", else the
    first; a translation without text (blank: at or below U+0020 only)
    is none, and none at all is None. A tag is read trimmed, so " " is
    unspecified and " en\t" English. "eng" is not English's BCP 47
    primary subtag.
    """
    translated = gtfs_realtime_pb2.TranslatedString()
    for text, language in entries:
        entry = translated.translation.add()
        entry.text = text
        entry.language = language
    usable = [
        (read, trim(language))
        for text, language in entries
        if (read := as_read(text)) is not None
    ]
    english = [
        t
        for t, lang in usable
        if lang.replace("_", "-").split("-")[0].casefold() == "en"
    ]
    unspecified = [t for t, lang in usable if not lang]
    expected = (english or unspecified or [t for t, _ in usable] or [None])[0]
    assert _first_translation(translated) == expected


def test_first_translation_of_empty_is_none() -> None:
    """Deterministic companion: the property above draws the empty list on
    only about 1 example in 200 (measured), too rare to rely on for the
    branch that distinguishes None from "".
    """
    assert _first_translation(gtfs_realtime_pb2.TranslatedString()) is None


# --- frequencies.txt materialization properties -----------------------------

# One UTC service day (2026-07-30) so the oracle is a plain arithmetic
# progression from a single anchor -- no adjacent-day instances to model.
_FREQ_ANCHOR = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)
_FREQ_TEMPLATE_BASE = 28800  # templates anchored at 08:00:00 (arbitrary)
_FREQ_LOOKAHEAD = timedelta(hours=48)


def _format_gtfs_time(secs: int) -> str:
    hours, rem = divmod(secs, 3600)
    minutes, seconds = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def _frequency_index(
    template: list[tuple[int, int]], freq_rows: list[tuple[int, int, int, str]]
) -> StaticIndex:
    """One frequency trip F1 over the single UTC service day 2026-07-30.

    ``template`` holds per-stop (arrival, departure) offsets from the
    template's first arrival; ``freq_rows`` are (start, end, headway,
    exact_times) with start/end in absolute seconds.
    """
    stop_rows = "".join(f"S{i},Stop {i},0,0\n" for i in range(len(template)))
    stop_time_rows = "".join(
        f"F1,{_format_gtfs_time(_FREQ_TEMPLATE_BASE + arr)},"
        f"{_format_gtfs_time(_FREQ_TEMPLATE_BASE + dep)},S{i},{i + 1}\n"
        for i, (arr, dep) in enumerate(template)
    )
    frequency_rows = "".join(
        f"F1,{_format_gtfs_time(start)},{_format_gtfs_time(end)},{headway},{exact}\n"
        for start, end, headway, exact in freq_rows
    )
    files = {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\nA1,T,https://e.com,UTC\n"
        ),
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n" + stop_rows,
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,ONE,F1,H\n",
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            + stop_time_rows
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
            "start_date,end_date\nONE,1,1,1,1,1,1,1,20260730,20260730\n"
        ),
        "frequencies.txt": (
            "trip_id,start_time,end_time,headway_secs,exact_times\n" + frequency_rows
        ),
    }
    return _build_index_from_files(files)


def _expected_rep_starts(freq_rows: list[tuple[int, int, int, str]]) -> set[int]:
    """Independent restatement of the GTFS rule: start + n*headway, n while
    STRICTLY under end_time, deduplicated across overlapping rows.
    """
    starts: set[int] = set()
    for start, end, headway, _ in freq_rows:
        rep = start
        while rep < end:
            starts.add(rep)
            rep += headway
    return starts


@st.composite
def _frequency_template_strategy(draw: st.DrawFn) -> list[tuple[int, int]]:
    """Per-stop (arrival, departure) offsets: non-decreasing, first arrival 0."""
    template: list[tuple[int, int]] = []
    current = 0
    for i in range(draw(st.integers(1, 4))):
        if i:
            current += draw(st.integers(30, 600))
        dwell = draw(st.integers(0, 60))
        template.append((current, current + dwell))
        current += dwell
    return template


# end = start + span; span may be non-positive, producing a degenerate
# [start, end) window that must contribute zero repetitions. On drawn
# examples span is an EXACT MULTIPLE of the headway, so a repetition
# landing precisely on end_time (which must NOT run: the bound is strict)
# is generated deliberately rather than only via zero-bias luck.
@st.composite
def _freq_row(draw: st.DrawFn) -> tuple[int, int, int, str]:
    start = draw(st.integers(0, 26 * 3600))
    headway = draw(st.integers(60, 1800))
    exact = draw(st.sampled_from(["", "0", "1"]))
    if draw(st.booleans()):
        span = headway * draw(st.integers(0, 4))  # end lands ON a repetition
    else:
        span = draw(st.integers(-600, 5400))
    return (start, max(0, start + span), headway, exact)


_FREQ_ROW_STRATEGY = _freq_row()


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    template=_frequency_template_strategy(),
    freq_rows=st.lists(_FREQ_ROW_STRATEGY, min_size=1, max_size=3),
)
def test_frequency_departures_match_progression_oracle(
    template: list[tuple[int, int]], freq_rows: list[tuple[int, int, int, str]]
) -> None:
    """Materialized first-stop departures are EXACTLY the union of each row's
    arithmetic progression within [start, end) -- start_time is "the time
    at which the first vehicle departs from the first stop", whatever the
    first stop's dwell -- one row per repetition, so synthetic ids never
    duplicate. The oracle restates the GTFS rule in pure Python arithmetic,
    independent of the parse/SQL/service-day path under test.
    """
    index = _frequency_index(template, freq_rows)
    try:
        departures = index.upcoming_departures(
            ["S0"], None, _FREQ_ANCHOR, _FREQ_LOOKAHEAD, 100_000
        )
        expected = {
            (f"F1#{s}", _FREQ_ANCHOR + timedelta(seconds=s))
            for s in _expected_rep_starts(freq_rows)
        }
        assert {(d.trip_id, d.departure) for d in departures} == expected
        assert len(departures) == len(expected)  # no duplicated repetitions
    finally:
        index.close()


@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    template=_frequency_template_strategy(),
    freq_rows=st.lists(_FREQ_ROW_STRATEGY, min_size=1, max_size=2),
)
def test_frequency_offsets_preserved_on_every_repetition(
    template: list[tuple[int, int]], freq_rows: list[tuple[int, int, int, str]]
) -> None:
    """EVERY stop of EVERY repetition keeps the template's elapsed offset
    from the first-stop departure: arrival/departure at stop i equal
    repetition_start + (template offset - first dwell), for all repetitions.
    The one exception: an origin arrival that would fall before its service
    day starts (a dwell on a repetition starting at 00:00:00) has no
    representable time, and the call arrives when it departs.
    """
    index = _frequency_index(template, freq_rows)
    try:
        stop_ids = [f"S{i}" for i in range(len(template))]
        departures = index.upcoming_departures(
            stop_ids, None, _FREQ_ANCHOR, _FREQ_LOOKAHEAD, 100_000
        )
        by_key = {(d.trip_id, d.stop_id): d for d in departures}
        assert len(by_key) == len(departures)
        anchor = template[0][1]
        for start in _expected_rep_starts(freq_rows):
            for i, (arr, dep) in enumerate(template):
                row = by_key[(f"F1#{start}", f"S{i}")]
                arrival = start + arr - anchor
                departure = start + dep - anchor
                if arrival < 0:
                    arrival = departure
                assert row.arrival == _FREQ_ANCHOR + timedelta(seconds=arrival)
                assert row.departure == _FREQ_ANCHOR + timedelta(seconds=departure)
    finally:
        index.close()


@pytest.mark.parametrize(
    ("template", "rows"),
    [
        pytest.param(
            [(0, 0), (300, 330), (900, 900)],
            [(21_600, 3_600, 600), (43_200, 1_800, 900)],
            id="two-spans-three-stops",
        )
    ],
)
def test_frequency_exact_times_changes_only_whether_times_are_exact(
    template: list[tuple[int, int]], rows: list[tuple[int, int, int]]
) -> None:
    """exact_times=0 (headway service, "does not follow a fixed schedule")
    and exact_times=1 (an exact schedule) materialize the same repetitions
    at the same times; only timepoint_exact differs -- False for every
    headway-based repetition, the template's (here exact) for scheduled.
    """
    results = []
    for exact in ("0", "1"):
        freq_rows = [
            (start, start + span, headway, exact) for start, span, headway in rows
        ]
        index = _frequency_index(template, freq_rows)
        try:
            results.append(
                index.upcoming_departures(
                    ["S0"], None, _FREQ_ANCHOR, _FREQ_LOOKAHEAD, 100_000
                )
            )
        finally:
            index.close()
    headway, scheduled = results
    assert [replace(dep, timepoint_exact=True) for dep in headway] == scheduled
    assert all(dep.timepoint_exact is False for dep in headway)
    assert all(dep.timepoint_exact is True for dep in scheduled)
    # Not vacuous: the fixed feed really materializes repetitions.
    assert scheduled


@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    template=_frequency_template_strategy(),
    start=st.integers(0, 24 * 3600),
    spans=st.tuples(st.integers(1, 3600), st.integers(1, 3600)),
    headways=st.tuples(st.integers(60, 900), st.integers(60, 900)),
)
def test_frequency_overlapping_rows_dedupe_shared_repetitions(
    template: list[tuple[int, int]],
    start: int,
    spans: tuple[int, int],
    headways: tuple[int, int],
) -> None:
    """Two rows sharing a start (guaranteed overlap: both progressions begin
    at ``start``) must yield UNIQUE synthetic ids covering the union of both
    progressions -- never a duplicated repetition row.
    """
    freq_rows: list[tuple[int, int, int, str]] = [
        (start, start + spans[0], headways[0], ""),
        (start, start + spans[1], headways[1], ""),
    ]
    index = _frequency_index(template, freq_rows)
    try:
        departures = index.upcoming_departures(
            ["S0"], None, _FREQ_ANCHOR, _FREQ_LOOKAHEAD, 100_000
        )
        trip_ids = [d.trip_id for d in departures]
        assert len(trip_ids) == len(set(trip_ids))
        assert set(trip_ids) == {f"F1#{s}" for s in _expected_rep_starts(freq_rows)}
    finally:
        index.close()


@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    template=_frequency_template_strategy(),
    start=st.integers(85_800, 86_399),  # 23:50:00 .. 23:59:59
    span=st.integers(1200, 10_800),
    headway=st.integers(60, 600),
)
def test_frequency_repetitions_cross_midnight_correctly(
    template: list[tuple[int, int]], start: int, span: int, headway: int
) -> None:
    """Repetitions whose start crosses 24:00:00 stay on the GENERATING
    service day's timeline (anchor + seconds, landing on the next clock
    day), match the progression oracle, and the board stays sorted. The
    parameter ranges guarantee at least one repetition at or past 24:00:00,
    so the crossing is exercised on every example (asserted, not assumed).
    """
    freq_rows: list[tuple[int, int, int, str]] = [(start, start + span, headway, "")]
    index = _frequency_index(template, freq_rows)
    try:
        departures = index.upcoming_departures(
            ["S0"], None, _FREQ_ANCHOR, _FREQ_LOOKAHEAD, 100_000
        )
        expected = {
            (f"F1#{s}", _FREQ_ANCHOR + timedelta(seconds=s))
            for s in _expected_rep_starts(freq_rows)
        }
        assert {(d.trip_id, d.departure) for d in departures} == expected
        instants = [d.departure for d in departures]
        assert instants == sorted(instants)
        assert any(t >= _FREQ_ANCHOR + timedelta(days=1) for t in instants)
    finally:
        index.close()


def _run_frequencies_rt_scenario(
    msg: gtfs_realtime_pb2.FeedMessage,
) -> list[StopArrival]:
    """Serve the frequencies fixture zip plus one scripted RT message."""

    async def scenario() -> list[StopArrival]:
        api = MockApi()
        await api.start()
        try:
            base = api.url()
            api.post("/v1/tokens", payload=TOKEN_RESPONSE)
            api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get(
                "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
                payload=[with_base(GTFS_RT_FEED, base)],
            )
            api.get(
                "/hosted/mdb-100.zip",
                body=build_frequencies_gtfs_zip_bytes(),
                content_type="application/zip",
            )
            api.get(
                "/rt/all",
                body=msg.SerializeToString(),
                content_type="application/octet-stream",
            )
            async with (
                MobilityFeedsClient("t", base_url=base) as client,
                closing_handles(client),
            ):
                handle = await client.get_transit_feed("mdb-100")
                # One query per stop: the 10-row limit is per query, and the
                # property counts all 15 rows the window holds across the
                # three stops.
                per_stop = await handle.get_arrivals(
                    [
                        ArrivalsQuery([stop_id], limit=10)
                        for stop_id in ("S1", "S2", "S3")
                    ],
                    start=datetime(2026, 7, 30, 12, 45, tzinfo=UTC),
                    end=datetime(2026, 7, 30, 12, 45, tzinfo=UTC) + timedelta(hours=2),
                )
                return [row for rows in per_stop for row in rows]
        finally:
            await api.stop()

    return asyncio.run(scenario())


# The frequencies fixture zip's F1 repetition starts (see fixtures.py):
# 06:00-06:30 every 600 s with exact_times blank (frequency-based: each
# repetition stands for a headway slot), then 07:00-07:20 with exact times.
_F1_SLOT_STARTS = (21600, 22200, 22800)
_F1_EXACT_STARTS = (25200, 25800)
_F1_REP_STARTS = (*_F1_SLOT_STARTS, *_F1_EXACT_STARTS)


# The frequencies fixture's F1 template offsets from a repetition start
# (see fixtures.py): S1 arr=dep at +0, S2 +600/+630, S3 +1200. The service
# day anchor for 2026-07-30 in America/Los_Angeles (PDT) is 07:00 UTC.
_F1_STOP_POS = {"S1": 0, "S2": 1, "S3": 2}
_F1_ARR_OFFSETS = {"S1": 0, "S2": 600, "S3": 1200}
_F1_DEP_OFFSETS = {"S1": 0, "S2": 630, "S3": 1200}
_F1_DAY_ANCHOR = datetime(2026, 7, 30, 7, 0, tzinfo=UTC)


def _f1_message(
    start: int | None,
    *,
    canceled: bool,
    stop_id: str,
    delay: int,
    departure: datetime | None,
) -> gtfs_realtime_pb2.FeedMessage:
    """One TripUpdate for F1 on 2026-07-30 at ``start``: a cancellation, or
    one StopTimeUpdate at ``stop_id`` with a departure delay and time."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "tu-gen"
    entity.trip_update.trip.trip_id = "F1"
    # A frequency trip's update needs its start_date (GTFS-RT); the
    # property using this is about start_time.
    entity.trip_update.trip.start_date = "20260730"
    if start is not None:
        entity.trip_update.trip.start_time = _format_gtfs_time(start)
    if canceled:
        entity.trip_update.trip.schedule_relationship = (
            gtfs_realtime_pb2.TripDescriptor.CANCELED
        )
        return msg
    stu = entity.trip_update.stop_time_update.add()
    stu.stop_id = stop_id
    stu.departure.delay = delay
    if departure is not None:
        stu.departure.time = int(departure.timestamp())
    return msg


# 60+ examples: the drawn space is ~360 discrete combos (5 reps x 3 modes
# x 2 kinds x 3 stops x 2 event forms).
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    rep=st.sampled_from(_F1_REP_STARTS),
    mode=st.sampled_from(["aligned", "misaligned", "missing"]),
    kind=st.sampled_from(["prediction", "cancellation"]),
    stop_id=st.sampled_from(["S1", "S2", "S3"]),
    delay=st.integers(-600, 1800),
    misalign=st.integers(1, 599),
    timed=st.booleans(),
)
def test_frequency_rt_start_time_names_one_run(
    *,
    rep: int,
    mode: str,
    kind: str,
    stop_id: str,
    delay: int,
    misalign: int,
    timed: bool,
) -> None:
    """Over generated updates against the frequencies fixture, the run a
    start_time names. An exact_times=1 repetition is a scheduled run: only
    a start_time ALIGNED to it names it, and its update predicts the STU
    stop and, propagated, that repetition's SUBSEQUENT stops -- never a
    sibling, never an earlier stop. An exact_times=0 repetition stands for
    the headway slot [start, start + 600): a start_time anywhere in it
    names a run that "may be arbitrary" -- the trip moved to that start,
    under its own id, in the repetition's place -- predicted by its
    update's time alone ("Delay can only be used in case the trip update
    refers to a scheduled GTFS trip"), and a cancellation there cancels the
    repetition, shown flagged. A MISALIGNED start_time (off by 1..599 s, so
    never on a sibling) names no exact repetition, and a MISSING one names
    nothing. The window holds 15 rows (5 runs x 3 stops) either way.
    """
    slotted = rep in _F1_SLOT_STARTS
    named = mode == "aligned" or (mode == "misaligned" and slotted)
    start = rep + misalign if mode == "misaligned" else rep
    # The time agrees with the delay against the REPETITION's schedule
    # ("time should be equal to scheduled time + delay").
    explicit_departure = _F1_DAY_ANCHOR + timedelta(
        seconds=rep + _F1_DEP_OFFSETS[stop_id] + delay
    )
    msg = _f1_message(
        None if mode == "missing" else start,
        canceled=kind == "cancellation",
        stop_id=stop_id,
        delay=delay,
        departure=explicit_departure if timed else None,
    )
    arrivals = _run_frequencies_rt_scenario(msg)
    all_ids = {f"F1#{secs}" for secs in _F1_REP_STARTS}
    got_ids = {row.trip_id for row in arrivals}
    assert len(arrivals) == 15
    if kind == "cancellation":
        canceled = {f"F1#{rep}"} if named else set()
        assert got_ids == all_ids
        for row in arrivals:
            assert row.canceled is (row.trip_id in canceled)
            assert row.realtime is row.canceled
            assert row.predicted_departure is None
        return
    run_id = f"F1#{start}" if named else None
    assert got_ids == (all_ids - {f"F1#{rep}"}) | {run_id} if named else all_ids
    for row in arrivals:
        assert row.stop_id is not None
        if row.trip_id != run_id:
            assert row.realtime is False
            assert row.predicted_departure is None
            assert row.delay_seconds is None
            continue
        assert row.scheduled_departure == _F1_DAY_ANCHOR + timedelta(
            seconds=start + _F1_DEP_OFFSETS[row.stop_id]
        )
        reached = _F1_STOP_POS[row.stop_id] >= _F1_STOP_POS[stop_id]
        # A run in a slot is realtime's own row; a repetition's row is
        # realtime where its update reaches.
        assert row.realtime is (slotted or reached)
        # A run in a slot drops a delay; its time against the run's own
        # schedule is the offset that propagates, but no delay is reported
        # against a schedule such service does not keep.
        stated = (rep + delay - start) if slotted else delay
        if not reached or (slotted and not timed):
            assert row.predicted_departure is None
            assert row.delay_seconds is None
            continue
        assert row.delay_seconds == (None if slotted else stated)
        if row.stop_id == stop_id and timed:
            assert row.predicted_departure == explicit_departure
        else:
            assert row.predicted_departure == _F1_DAY_ANCHOR + timedelta(
                seconds=start + _F1_DEP_OFFSETS[row.stop_id] + stated
            )
        if row.stop_id != stop_id:
            assert row.predicted_arrival == _F1_DAY_ANCHOR + timedelta(
                seconds=start + _F1_ARR_OFFSETS[row.stop_id] + stated
            )


# --- delay-propagation properties (spec-correct GTFS-RT overlay) ------------

# One service day so the oracle timeline is anchor + elapsed seconds. The
# generated agency.txt runs on America/Los_Angeles, so the 2026-07-30
# service day starts at local midnight PDT = 07:00 UTC.
_PROP_ANCHOR = datetime(2026, 7, 30, 7, 0, tzinfo=UTC)
_PROP_NOW = datetime(2026, 7, 30, 14, 0, tzinfo=UTC)  # 07:00 PDT
_PROP_BASE = 28800  # TP's first-stop arrival: 08:00:00
_PROP_STEP = 600
_PROP_DWELL = 60
_PROP_OTHER_SHIFT = 30  # OTHER trip runs 30s behind TP at every stop


def _prop_arr_secs(i: int) -> int:
    return _PROP_BASE + _PROP_STEP * i


def _case_call_stops(n_stops: int, loop: tuple[int, int] | None) -> list[str]:
    """The trip's ordered stop ids: position ``dup_at`` REVISITS ``dup_from``'s
    stop when ``loop`` is set, making the trip a loop (duplicated stop id).
    """
    call_stops = [f"S{i}" for i in range(n_stops)]
    if loop is not None:
        dup_from, dup_at = loop
        call_stops[dup_at] = f"S{dup_from}"
    return call_stops


def _propagation_zip(
    n_stops: int, seq_gap: int, loop: tuple[int, int] | None = None
) -> bytes:
    """One-day UTC feed: trip TP plus an RT-untouched OTHER trip over the
    same stops, with stop_sequence values spaced by ``seq_gap`` (gaps prove
    sequence ADDRESSING, not list indexing). ``loop`` makes both trips
    revisit an earlier stop (see :func:`_case_call_stops`). OTHER runs on
    its own route R2 so route_ids filtering has two distinguishable rows.
    """
    call_stops = _case_call_stops(n_stops, loop)
    stop_rows = "".join(f"S{i},Stop {i},0,0\n" for i in range(n_stops))
    stop_time_rows = ""
    for trip_id, shift in (("TP", 0), ("OTHER", _PROP_OTHER_SHIFT)):
        for i in range(n_stops):
            arr = _format_gtfs_time(_prop_arr_secs(i) + shift)
            dep = _format_gtfs_time(_prop_arr_secs(i) + shift + _PROP_DWELL)
            sequence = seq_gap * (i + 1)
            stop_time_rows += f"{trip_id},{arr},{dep},{call_stops[i]},{sequence}\n"
    files = {
        "agency.txt": _LA_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n" + stop_rows,
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\n"
            "R1,1,Line,3\nR2,2,Other Line,3\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign\nR1,ONE,TP,H\nR2,ONE,OTHER,H\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            + stop_time_rows
        ),
        "calendar.txt": _ONE_DAY_CALENDAR,
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _run_propagation_scenario(
    zip_bytes: bytes,
    msg: gtfs_realtime_pb2.FeedMessage,
    stop_ids: list[str],
    pairs: list[tuple[str, str]],
    *,
    lookahead: timedelta = timedelta(hours=6),
    now: datetime = _PROP_NOW,
) -> tuple[list[StopArrival], dict[tuple[str, str], list[UpcomingTrip]]]:
    """Serve a generated zip + one RT message; run arrivals and pair queries."""

    async def scenario() -> tuple[
        list[StopArrival], dict[tuple[str, str], list[UpcomingTrip]]
    ]:
        api = MockApi()
        await api.start()
        try:
            base = api.url()
            api.post("/v1/tokens", payload=TOKEN_RESPONSE)
            api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get(
                "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
                payload=[with_base(GTFS_RT_FEED, base)],
            )
            api.get(
                "/hosted/mdb-100.zip", body=zip_bytes, content_type="application/zip"
            )
            body = msg.SerializeToString()
            for _ in range(1 + len(pairs)):  # one RT fetch per merging call
                api.get("/rt/all", body=body, content_type="application/octet-stream")
            async with (
                MobilityFeedsClient("t", base_url=base) as client,
                closing_handles(client),
            ):
                handle = await client.get_transit_feed("mdb-100")
                [arrivals] = await handle.get_arrivals(
                    [ArrivalsQuery(stop_ids, limit=150)], start=now, end=now + lookahead
                )
                trips = {}
                for origin, destination in pairs:
                    trips[(origin, destination)] = (
                        await handle.get_upcoming_trips(
                            [TripQuery(origin, destination)],
                            start=now,
                            end=now + lookahead,
                        )
                    )[0]
                return arrivals, trips
        finally:
            await api.stop()

    return asyncio.run(scenario())


def _draw_stu_spec(
    draw: st.DrawFn, i: int, call_stops: list[str], *, forced: bool
) -> dict[str, object] | None:
    """Draw one StopTimeUpdate spec for call position ``i`` (None = no STU).

    Kinds: a delay STU (departure-side, arrival-side, or BOTH with a
    different arrival value, each event keeping its own), an explicit-time
    STU (departure epoch, arrival epoch, or both), both combined, an empty
    SCHEDULED STU, a SKIPPED marker, or a NO_DATA marker. Addressing:
    stop_id, stop_sequence, both (consistent), or CONFLICTING both --
    stop_sequence names call ``i`` while stop_id names a different call,
    which names no call at all.
    """
    kinds = ["delay", "explicit", "delay_explicit", "empty", "skipped", "no_data"]
    if not forced:
        kinds = ["none", "none", *kinds]
    kind = draw(st.sampled_from(kinds))
    if kind == "none":
        return None
    spec: dict[str, object] = {"kind": kind}
    if kind in ("delay", "delay_explicit"):
        side = draw(st.sampled_from(["departure", "arrival", "both"]))
        spec["delay_side"] = side
        delay = draw(st.integers(-300, 900))
        spec["delay"] = delay
        if side == "both":
            # The arrival carries a DIFFERENT value, so mixing the two
            # events' delays up is observable, never masked by an equal draw.
            spec["shadow_delay"] = delay + draw(st.sampled_from([-97, 61, 293]))
    if kind in ("explicit", "delay_explicit"):
        ends = draw(st.sampled_from(["departure", "arrival", "both"]))
        if ends in ("departure", "both"):
            spec["dep_time"] = _PROP_ANCHOR + timedelta(
                seconds=_prop_arr_secs(i) + _PROP_DWELL + draw(st.integers(-120, 1200))
            )
        if ends in ("arrival", "both"):
            spec["arr_time"] = _PROP_ANCHOR + timedelta(
                seconds=_prop_arr_secs(i) + draw(st.integers(-120, 1200))
            )
    addressing_options = ["stop_id", "stop_sequence", "both"]
    conflict_pool = [
        k for k in range(len(call_stops)) if call_stops[k] != call_stops[i]
    ]
    if conflict_pool:
        addressing_options.append("conflict")
    addressing = draw(st.sampled_from(addressing_options))
    spec["addressing"] = addressing
    if addressing == "conflict":
        spec["conflict_index"] = draw(st.sampled_from(conflict_pool))
    return spec


@st.composite
def _propagation_case(draw: st.DrawFn) -> dict[str, object]:
    """A static trip (3-8 stops) plus a drawn StopTimeUpdate set.

    Per stop: no STU or a :func:`_draw_stu_spec` draw. Optional loop trip
    (a later call revisits an earlier stop id, so a bare stop_id STU
    resolves by feed order), optional trip-level delay, optional
    unplaceable "ghost" STU, optional DUPLICATE trailing STU for one call
    (the last one in feed order must win), drawn feed order.
    """
    # Up to 14 calls: the deep-structure regime where a propagated delay
    # has to survive many intervening stops, which an 8-stop cap never
    # reached.
    n_stops = draw(st.integers(3, 14))
    loop: tuple[int, int] | None = None
    if draw(st.booleans()):
        dup_at = draw(st.integers(2, n_stops - 1))
        dup_from = draw(st.integers(0, dup_at - 1))
        loop = (dup_from, dup_at)
    call_stops = _case_call_stops(n_stops, loop)
    specs: dict[int, dict[str, object]] = {}
    for i in range(n_stops):
        spec = _draw_stu_spec(draw, i, call_stops, forced=False)
        if spec is not None:
            specs[i] = spec
    extra: tuple[int, dict[str, object]] | None = None
    if draw(st.booleans()):
        target = draw(st.integers(0, n_stops - 1))
        extra_spec = _draw_stu_spec(draw, target, call_stops, forced=True)
        assert extra_spec is not None
        extra = (target, extra_spec)
    return {
        "n_stops": n_stops,
        "seq_gap": draw(st.sampled_from([1, 10])),
        "loop": loop,
        "trip_delay": draw(st.none() | st.integers(-300, 900)),
        "specs": specs,
        "extra": extra,
        "ghost": draw(st.booleans()),
        "reverse_order": draw(st.booleans()),
    }


def _case_feed_order(case: dict[str, object]) -> list[int]:
    """The order the message writer emits the per-call STUs in."""
    specs: dict[int, dict[str, object]] = case["specs"]  # type: ignore[assignment]
    order = sorted(specs)
    if case["reverse_order"]:
        order.reverse()  # feed order must not matter for PLACEMENT
    return order


def _write_stu(
    entity: gtfs_realtime_pb2.FeedEntity,
    i: int,
    spec: dict[str, object],
    seq_gap: int,
    call_stops: list[str],
) -> None:
    """Encode one drawn STU spec for call position ``i``."""
    stu = entity.trip_update.stop_time_update.add()
    addressing = spec["addressing"]
    if addressing in ("stop_id", "both"):
        stu.stop_id = call_stops[i]
    if addressing == "conflict":
        # CONFLICTING addressing: stop_sequence names call i while stop_id
        # names a different call -- together they name no call.
        stu.stop_id = call_stops[spec["conflict_index"]]  # type: ignore[index]
    if addressing in ("stop_sequence", "both", "conflict"):
        stu.stop_sequence = seq_gap * (i + 1)
    kind = spec["kind"]
    if kind == "skipped":
        stu.schedule_relationship = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED
        return
    if kind == "no_data":
        stu.schedule_relationship = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.NO_DATA
        return
    if "delay" in spec:
        side = spec["delay_side"]
        if side in ("departure", "both"):
            stu.departure.delay = spec["delay"]  # type: ignore[assignment]
        elif side == "arrival":
            stu.arrival.delay = spec["delay"]  # type: ignore[assignment]
        if side == "both":
            stu.arrival.delay = spec["shadow_delay"]  # type: ignore[assignment]
    if "dep_time" in spec:
        stu.departure.time = int(spec["dep_time"].timestamp())  # type: ignore[union-attr]
    if "arr_time" in spec:
        stu.arrival.time = int(spec["arr_time"].timestamp())  # type: ignore[union-attr]


def _propagation_message(case: dict[str, object]) -> gtfs_realtime_pb2.FeedMessage:
    """Encode a drawn case as a TripUpdates FeedMessage for trip TP."""
    specs: dict[int, dict[str, object]] = case["specs"]  # type: ignore[assignment]
    seq_gap: int = case["seq_gap"]  # type: ignore[assignment]
    call_stops = _case_call_stops(case["n_stops"], case["loop"])  # type: ignore[arg-type]
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "tu-prop"
    entity.trip_update.trip.trip_id = "TP"
    if case["trip_delay"] is not None:
        entity.trip_update.delay = case["trip_delay"]  # type: ignore[assignment]
    for i in _case_feed_order(case):
        _write_stu(entity, i, specs[i], seq_gap, call_stops)
    if case["extra"] is not None:
        # A DUPLICATE STU for one call, deliberately emitted LAST so it is
        # the one that must win its placement slot (last-wins, rt.py).
        target, extra_spec = case["extra"]  # type: ignore[misc]
        _write_stu(entity, target, extra_spec, seq_gap, call_stops)
    if case["ghost"]:
        ghost = entity.trip_update.stop_time_update.add()
        ghost.stop_id = "GHOST"  # matches no static call: must change nothing
        ghost.departure.delay = 999
    return msg


def _stop_calls_of(
    index: StaticIndex, departures: Sequence[ScheduledDeparture]
) -> dict[str, list[tuple[int, str]]]:
    """Each departure's trip's (stop_sequence, stop_id) calls on its day."""
    return {
        run.trip_id: [(call.stop_sequence, call.stop_id) for call in run.calls]
        for run in index.instance_trip_calls(
            sorted({(dep.trip_id, dep.service_date) for dep in departures})
        )
    }


def _trip_call(
    stop_sequence: int, stop_id: str, arrival: datetime, departure: datetime
) -> TripCall:
    """A scheduled call, for resolving updates against a run directly."""
    return TripCall(
        stop_sequence=stop_sequence,
        stop_id=stop_id,
        arrival=arrival,
        departure=departure,
        pickup_type=None,
        drop_off_type=None,
        timepoint_exact=None,
        stop_headsign=None,
    )


def _case_placements(case: dict[str, object]) -> dict[int, dict[str, object]]:
    """Which call each emitted STU lands on, straight from the spec.

    A stop_sequence names call ``i`` unless a stop_id sent with it names
    another stop ("conflict"). A bare stop_id names call ``i`` only when
    no other call shares its stop (stop_sequence "is required for trips
    that visit the same stop_id more than once"). Later STUs overwrite.
    """
    specs: dict[int, dict[str, object]] = case["specs"]  # type: ignore[assignment]
    call_stops = _case_call_stops(case["n_stops"], case["loop"])  # type: ignore[arg-type]
    emitted = [(i, specs[i]) for i in _case_feed_order(case)]
    if case["extra"] is not None:
        emitted.append(case["extra"])  # type: ignore[arg-type]
    placed: dict[int, dict[str, object]] = {}
    for i, spec in emitted:
        if spec["addressing"] == "conflict":
            continue
        if spec["addressing"] == "stop_id" and call_stops.count(call_stops[i]) > 1:
            continue
        placed[i] = spec
    return placed


def _prop_scheduled(i: int) -> tuple[datetime, datetime]:
    arrival = _PROP_ANCHOR + timedelta(seconds=_prop_arr_secs(i))
    return arrival, arrival + timedelta(seconds=_PROP_DWELL)


def _spec_event(
    spec: dict[str, object], event: str, scheduled: datetime
) -> tuple[datetime | None, int | None, bool]:
    """One event of a drawn STU: (explicit time, the delay it states, stated?).

    A time states its difference from the schedule ("time will take
    precedence"); without one, the event's own delay.
    """
    side = spec.get("delay_side")
    if event == "arrival":
        given = spec["delay"] if side == "arrival" else spec.get("shadow_delay")
        explicit = spec.get("arr_time")
    else:
        given = spec["delay"] if side in ("departure", "both") else None
        explicit = spec.get("dep_time")
    if explicit is not None:
        given = int((explicit - scheduled).total_seconds())  # type: ignore[operator]
    return explicit, given, given is not None  # type: ignore[return-value]


def _spec_stated(spec: dict[str, object], i: int) -> int | None:
    """The delay a drawn STU at call ``i`` states: departure's, else arrival's."""
    sched_arr, sched_dep = _prop_scheduled(i)
    departure = _spec_event(spec, "departure", sched_dep)[1]
    return (
        departure
        if departure is not None
        else _spec_event(spec, "arrival", sched_arr)[1]
    )


def _propagation_oracle(
    case: dict[str, object],
) -> dict[int, object]:
    """Independent restatement of the spec, from the DRAWN values.

    Per stop index: ``"skipped"``, ``None`` (schedule-only), or a dict of
    the predicted ``arrival``/``departure`` instants and the ``delay``.
    Each stop looks BACK at the STUs at or before it that are not SKIPPED
    ("SKIPPED will not stop delay propagation, but ... SCHEDULED ... or
    NO_DATA will"). Until one of them is NO_DATA or states a delay, the
    trip-level delay applies (it is "only propagated until the next stop
    ... with a StopTimeUpdate delay value specified"). After that, the
    nearest one governs: NO_DATA -> no prediction; another stop's STU ->
    the delay it states (possibly none) at both events; the stop's own STU
    -> each event it gives, from its time or else its delay, and nothing
    for an event it does not give.
    """
    placed = _case_placements(case)
    trip_delay: int | None = case["trip_delay"]  # type: ignore[assignment]
    outcomes: dict[int, object] = {}

    def acting(j: int) -> bool:
        return placed.get(j, {}).get("kind") not in (None, "skipped")

    def covers(j: int) -> bool:
        return acting(j) and (
            placed[j]["kind"] == "no_data" or _spec_stated(placed[j], j) is not None
        )

    def at(when: datetime, delay: int | None) -> datetime | None:
        return None if delay is None else when + timedelta(seconds=delay)

    for i in range(case["n_stops"]):  # type: ignore[arg-type]
        sched_arr, sched_dep = _prop_scheduled(i)
        if placed.get(i, {}).get("kind") == "skipped":
            outcomes[i] = "skipped"
            continue
        covered_before = any(covers(j) for j in range(i))
        source = next((j for j in range(i, -1, -1) if acting(j)), None)
        if source is not None and placed[source]["kind"] == "no_data":
            outcomes[i] = None
            continue
        if source != i:
            delay = (
                _spec_stated(placed[source], source)  # type: ignore[index]
                if covered_before
                else trip_delay
            )
            arrival, departure = at(sched_arr, delay), at(sched_dep, delay)
        else:
            arr_time, arr_delay, arr_given = _spec_event(
                placed[i], "arrival", sched_arr
            )
            dep_time, dep_delay, dep_given = _spec_event(
                placed[i], "departure", sched_dep
            )
            arrival = arr_time or at(sched_arr, arr_delay if arr_given else None)
            departure = dep_time or at(sched_dep, dep_delay if dep_given else None)
            delay = dep_delay if dep_delay is not None else arr_delay
        outcomes[i] = (
            None
            if arrival is None and departure is None and delay is None
            else {"arrival": arrival, "departure": departure, "delay": delay}
        )
    return outcomes


def _assert_prediction_matches_outcome(
    predicted: StopArrival | StopPrediction, outcome: dict[str, object]
) -> None:
    """One merged row or resolved prediction against one oracle outcome."""
    if isinstance(predicted, StopArrival):
        assert predicted.realtime is True
        got = (predicted.predicted_arrival, predicted.predicted_departure)
    else:
        got = (predicted.arrival, predicted.departure)
    assert got == (outcome["arrival"], outcome["departure"])
    assert predicted.delay_seconds == outcome["delay"]


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(case=_propagation_case())
def test_propagation_matches_piecewise_oracle(case: dict[str, object]) -> None:
    """THE load-bearing propagation property: for EVERY stop of a generated
    trip under a drawn StopTimeUpdate set, the merged arrival row equals
    the piecewise oracle computed independently from the drawn values --
    and the RT-untouched sibling trip stays schedule-only throughout.
    Rows are keyed by scheduled departure, not stop_id: loop trips visit a
    stop twice, and both visits must resolve independently.
    """
    n_stops: int = case["n_stops"]  # type: ignore[assignment]
    call_stops = _case_call_stops(n_stops, case["loop"])  # type: ignore[arg-type]
    stop_ids = [f"S{i}" for i in range(n_stops)]
    arrivals, _ = _run_propagation_scenario(
        _propagation_zip(n_stops, case["seq_gap"], case["loop"]),  # type: ignore[arg-type]
        _propagation_message(case),
        stop_ids,
        [],
    )
    outcomes = _propagation_oracle(case)
    by_key = {(a.trip_id, a.scheduled_departure): a for a in arrivals}
    assert len(by_key) == len(arrivals)
    for i in range(n_stops):
        sched_arr = _PROP_ANCHOR + timedelta(seconds=_prop_arr_secs(i))
        sched_dep = sched_arr + timedelta(seconds=_PROP_DWELL)
        # The RT-untouched sibling: always present, always schedule-only.
        other = by_key[("OTHER", sched_dep + timedelta(seconds=_PROP_OTHER_SHIFT))]
        assert other.stop_id == call_stops[i]
        assert other.realtime is False
        assert other.predicted_departure is None
        assert other.delay_seconds is None
        outcome = outcomes[i]
        if outcome == "skipped":
            assert ("TP", sched_dep) not in by_key
            continue
        row = by_key[("TP", sched_dep)]
        assert row.stop_id == call_stops[i]
        assert row.scheduled_departure == sched_dep
        if outcome is None:
            assert row.realtime is False
            assert row.predicted_arrival is None
            assert row.predicted_departure is None
            assert row.delay_seconds is None
            continue
        assert isinstance(outcome, dict)
        _assert_prediction_matches_outcome(row, outcome)


# The PURE volume property: same drawn cases and the same oracle, but run
# straight through trip_updates_from_message + resolve_trip_predictions with
# no server, zip build, or SQLite in the loop -- so the example budget can
# be two orders of magnitude higher than the merged end-to-end property's.
@settings(
    max_examples=1000, deadline=None, suppress_health_check=[HealthCheck.too_slow]
)
@given(case=_propagation_case())
def test_propagation_pure_oracle_matches_resolver(case: dict[str, object]) -> None:
    n_stops: int = case["n_stops"]  # type: ignore[assignment]
    seq_gap: int = case["seq_gap"]  # type: ignore[assignment]
    call_stops = _case_call_stops(n_stops, case["loop"])  # type: ignore[arg-type]
    updates = trip_updates_from_message(_propagation_message(case))
    entry = updates.trips[("TP", None, None)]
    resolved = resolve_trip_predictions(
        entry,
        [
            _trip_call(seq_gap * (i + 1), call_stops[i], *_prop_scheduled(i))
            for i in range(n_stops)
        ],
    )
    outcomes = _propagation_oracle(case)
    assert resolved.skipped == {
        seq_gap * (i + 1) for i, outcome in outcomes.items() if outcome == "skipped"
    }
    for i in range(n_stops):
        seq = seq_gap * (i + 1)
        outcome = outcomes[i]
        if outcome == "skipped" or outcome is None:
            assert seq not in resolved.predictions
            continue
        assert isinstance(outcome, dict)
        _assert_prediction_matches_outcome(resolved.predictions[seq], outcome)


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    n_stops=st.integers(3, 5),
    data=st.data(),
)
def test_skipped_totality_over_arrivals_and_trips(
    n_stops: int, data: st.DataObject
) -> None:
    """SKIPPED totality: any drawn subset of skipped stops (optionally
    alongside a real delay) removes exactly those stops from arrivals and
    kills exactly the origin->destination rows whose boarding OR alighting
    stop is skipped -- every other row, including the whole RT-untouched
    sibling trip, is unaffected.

    The delay update and the SKIPPED marker are allowed to land on the
    SAME call (S0), the case this property used to exclude: both address
    stop S0, the SKIPPED one is emitted later, and last-wins placement
    therefore DISCARDS the delay entirely -- so no stop of the trip is
    realtime. That silent discard is asserted rather than avoided.
    """
    skipped = data.draw(st.sets(st.integers(0, n_stops - 1), max_size=n_stops))
    with_delay = data.draw(st.booleans())
    # The S0 delay survives only when no SKIPPED marker takes its call.
    delay_applies = with_delay and 0 not in skipped
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "tu-skip"
    entity.trip_update.trip.trip_id = "TP"
    if with_delay:
        first = entity.trip_update.stop_time_update.add()
        first.stop_id = "S0"
        first.departure.delay = 240
    for i in sorted(skipped):
        stu = entity.trip_update.stop_time_update.add()
        stu.stop_id = f"S{i}"
        stu.schedule_relationship = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED
    stop_ids = [f"S{i}" for i in range(n_stops)]
    pairs = [(f"S{i}", f"S{j}") for i in range(n_stops) for j in range(i + 1, n_stops)]
    arrivals, trips_by_pair = _run_propagation_scenario(
        _propagation_zip(n_stops, 1), msg, stop_ids, pairs
    )
    tp_stops = {a.stop_id for a in arrivals if a.trip_id == "TP"}
    assert tp_stops == {f"S{i}" for i in range(n_stops) if i not in skipped}
    other_stops = {a.stop_id for a in arrivals if a.trip_id == "OTHER"}
    assert other_stops == set(stop_ids)  # sibling trip fully unaffected
    for (origin, destination), rows in trips_by_pair.items():
        i, j = int(origin[1:]), int(destination[1:])
        got = {row.trip_id for row in rows}
        expected = {"OTHER"}  # never touched by RT: every pair keeps its row
        if i not in skipped and j not in skipped:
            expected.add("TP")
        assert got == expected
        for row in rows:
            expected_delay = 240 if delay_applies and row.trip_id == "TP" else None
            assert row.realtime is (expected_delay is not None)
            assert row.delay_seconds == expected_delay
    for arrival in arrivals:
        expected_delay = 240 if delay_applies and arrival.trip_id == "TP" else None
        assert arrival.realtime is (expected_delay is not None)
        assert arrival.delay_seconds == expected_delay


# --- TripDescriptor.start_date service-day matching properties ---------------

# Garbage start_date cells: wrong lengths, non-digits, calendar-invalid
# dates, year zero -- all must parse to None and behave as absent.
_GARBAGE_START_DATES = ["20261332", "2026073", "202607301", "garbage!", "00000000"]


# Arms that actually REACH the date() call: eight ASCII digits is the only
# input shape that gets past the guard, and st.text over the default
# alphabet essentially never produces one. The Arabic-Indic arm probes the
# ``raw.isascii() and raw.isdigit()`` ordering specifically -- isdigit() is
# True for those code points while isascii() is False, and int() accepts
# them, so dropping the isascii() half yields a date that cannot re-render
# to the cell it came from.
_ASCII_DIGITS = "0123456789"
_ARABIC_INDIC_DIGITS = "\u0660\u0661\u0662\u0663\u0664\u0665\u0666\u0667\u0668\u0669"
_CALENDAR_INVALID_START_DATES = [
    "20261332",
    "00000000",
    "20260230",
    "20260100",
    "20261301",
]
_START_DATE_RAW = st.one_of(
    st.text(max_size=12),
    st.text(alphabet=_ASCII_DIGITS, max_size=12),
    st.text(alphabet=_ASCII_DIGITS, min_size=8, max_size=8),
    st.text(alphabet=_ARABIC_INDIC_DIGITS, min_size=8, max_size=8),
    st.text(alphabet=_ASCII_DIGITS + _ARABIC_INDIC_DIGITS, min_size=8, max_size=8),
    st.sampled_from(_GARBAGE_START_DATES + _CALENDAR_INVALID_START_DATES),
    st.dates().map(lambda day: f"{day.year:04d}{day.month:02d}{day.day:02d}"),
)


@settings(max_examples=500, deadline=None)
@given(raw=_START_DATE_RAW)
def test_trip_start_date_parse_is_total(raw: str) -> None:
    """Any producer string in start_date parses to a date or None -- never
    raises -- and a parsed date re-renders to EXACTLY the cell it came
    from, so a calendar-invalid cell, a non-ASCII digit cell, or any other
    garbage can only yield None.
    """
    trip = gtfs_realtime_pb2.TripDescriptor()
    trip.start_date = raw
    result = _trip_start_date(trip)
    event(f"reaches date(): {len(raw) == 8 and raw.isascii() and raw.isdigit()}")
    assert result is None or isinstance(result, date)
    assert (
        result is None or f"{result.year:04d}{result.month:02d}{result.day:02d}" == raw
    )


@given(day=st.dates())
def test_trip_start_date_round_trips_valid_dates(day: date) -> None:
    """Every valid YYYYMMDD cell parses back to exactly its date."""
    trip = gtfs_realtime_pb2.TripDescriptor()
    trip.start_date = f"{day.year:04d}{day.month:02d}{day.day:02d}"
    assert _trip_start_date(trip) == day


# Two-service-day schedule for the disambiguation oracle: plain trip TP and
# frequency trip FQ (repetitions FQ#32400 / FQ#33000), each running on BOTH
# 2026-07-30 and 2026-07-31 (America/Los_Angeles via the catalog fixture, so
# anchors are 07:00 UTC). Any two same-identity instances are exactly 24h
# apart -- the collision start_date exists to resolve.
_TWO_DAY_ANCHOR_A = datetime(2026, 7, 30, 7, 0, tzinfo=UTC)
_TWO_DAY_ANCHOR_B = datetime(2026, 7, 31, 7, 0, tzinfo=UTC)
_TWO_DAY_A = date(2026, 7, 30)
_TWO_DAY_B = date(2026, 7, 31)
_TWO_DAY_NOW = datetime(2026, 7, 30, 14, 0, tzinfo=UTC)
_TWO_DAY_CONCRETE_IDS = ("TP", "FQ#32400", "FQ#33000")
# Per-stop departure offsets from the service-day anchor, per concrete trip.
_TWO_DAY_DEP_OFFSETS = {
    "TP": {"S0": 28810, "S1": 29410},
    # Repetitions depart their first stop at their start (frequencies.txt's
    # start_time is a departure), 10 s after the template's arrival there.
    "FQ#32400": {"S0": 32400, "S1": 33000},
    "FQ#33000": {"S0": 33000, "S1": 33600},
}


def _two_instance_zip() -> bytes:
    files = {
        "agency.txt": _LA_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS0,A,0,0\nS1,B,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign\nR1,TWO,TP,H\nR1,TWO,FQ,H\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "TP,08:00:00,08:00:10,S0,1\n"
            "TP,08:10:00,08:10:10,S1,2\n"
            "FQ,09:00:00,09:00:10,S0,1\n"
            "FQ,09:10:00,09:10:10,S1,2\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
            "start_date,end_date\nTWO,1,1,1,1,1,1,1,20260730,20260731\n"
        ),
        # Repetitions 09:00:00 (32400) and 09:10:00 (33000); 09:20:00 lands
        # on end_time and does not run. Exact times: each repetition is a
        # scheduled run, predicted by delay like any other.
        "frequencies.txt": (
            "trip_id,start_time,end_time,headway_secs,exact_times\n"
            "FQ,09:00:00,09:20:00,600,1\n"
        ),
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _two_instance_message(
    *,
    variant: str,
    kind: str,
    start_date_cell: str,
    rep: int,
    delay: int,
) -> gtfs_realtime_pb2.FeedMessage:
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "tu-two-day"
    trip = entity.trip_update.trip
    trip.trip_id = "TP" if variant == "plain" else "FQ"
    if variant == "frequency":
        trip.start_time = _format_gtfs_time(rep)
    if start_date_cell:
        trip.start_date = start_date_cell
    if kind == "cancellation":
        trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.CANCELED
    else:
        stu = entity.trip_update.stop_time_update.add()
        stu.stop_id = "S0"
        stu.departure.delay = delay
    return msg


def _instance_day(scheduled_departure: datetime) -> date:
    return _TWO_DAY_A if scheduled_departure < _TWO_DAY_ANCHOR_B else _TWO_DAY_B


# The four discrete dimensions are PARAMETRIZED (2 variants x 2 kinds x 4
# date modes x 2 reps = all 32 combinations run every time); sampling them
# inside @given left about 9 combinations untouched on a typical run.
# @given keeps the continuous dimensions.
@pytest.mark.parametrize("variant", ["plain", "frequency"])
@pytest.mark.parametrize("kind", ["prediction", "cancellation"])
@pytest.mark.parametrize("date_mode", ["day_a", "day_b", "absent", "garbage"])
@pytest.mark.parametrize("rep", [32400, 33000])
@settings(max_examples=8, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    delay=st.integers(-600, 1800) | st.just(0),
    lookahead_hours=st.integers(27, 48),
    garbage=st.sampled_from(_GARBAGE_START_DATES),
)
def test_two_instance_start_date_disambiguation_oracle(
    *,
    variant: str,
    kind: str,
    date_mode: str,
    rep: int,
    delay: int,
    lookahead_hours: int,
    garbage: str,
) -> None:
    """THE start_date property: with BOTH daily instances of every identity
    in a >=27h window, a drawn prediction or cancellation affects exactly
    one instance and never its 24h-apart sibling. A date naming day A or
    day B affects that day's instance; an absent date affects the
    run nearest the feed's time -- day A -- for a plain trip, and nothing
    for a frequency repetition (the spec requires its start_date); a
    garbage date names no run, so it affects nothing. Every other trip
    instance -- the sibling day AND the sibling repetition/plain trip --
    stays schedule-only, in both the arrivals merge and the
    origin->destination overlay.
    """
    start_date_cell = {
        "day_a": "20260730",
        "day_b": "20260731",
        "absent": "",
        "garbage": garbage,
    }[date_mode]
    target_id = "TP" if variant == "plain" else f"FQ#{rep}"
    affected_day = _TWO_DAY_B if date_mode == "day_b" else _TWO_DAY_A
    undated = date_mode == "absent"
    # A frequency trip's update needs its start_date to name any run; a
    # garbage date names none, whatever the trip.
    affected = (
        set()
        if date_mode == "garbage" or (variant == "frequency" and undated)
        else {(target_id, affected_day)}
    )
    msg = _two_instance_message(
        variant=variant,
        kind=kind,
        start_date_cell=start_date_cell,
        rep=rep,
        delay=delay,
    )
    arrivals, trips_by_pair = _run_propagation_scenario(
        _two_instance_zip(),
        msg,
        ["S0", "S1"],
        [("S0", "S1")],
        lookahead=timedelta(hours=lookahead_hours),
        now=_TWO_DAY_NOW,
    )
    all_rows = {
        (trip_id, day, stop)
        for trip_id in _TWO_DAY_CONCRETE_IDS
        for day in (_TWO_DAY_A, _TWO_DAY_B)
        for stop in ("S0", "S1")
    }
    got_rows = {
        (a.trip_id, _instance_day(a.scheduled_departure), a.stop_id)
        for a in arrivals
        if a.scheduled_departure is not None and a.trip_id is not None
    }
    assert len(got_rows) == len(arrivals)
    if kind == "cancellation":
        # Exactly the affected instance's rows are shown cancelled; nothing
        # else is touched (all others schedule-only).
        assert got_rows == all_rows
        for a in arrivals:
            assert a.scheduled_departure is not None
            is_target = (a.trip_id, _instance_day(a.scheduled_departure)) in affected
            assert a.canceled is is_target
            assert a.realtime is is_target
            assert a.predicted_departure is None
    else:
        assert got_rows == all_rows
        anchor = {
            _TWO_DAY_A: _TWO_DAY_ANCHOR_A,
            _TWO_DAY_B: _TWO_DAY_ANCHOR_B,
        }
        for row in arrivals:
            assert row.trip_id is not None
            assert row.scheduled_departure is not None
            inst_day = _instance_day(row.scheduled_departure)
            is_target = (row.trip_id, inst_day) in affected
            assert row.realtime is is_target
            if is_target:
                # S0 carries the STU's own delay; S1 the propagated one.
                assert row.delay_seconds == delay
                offset = _TWO_DAY_DEP_OFFSETS[row.trip_id][row.stop_id]
                assert row.predicted_departure == anchor[inst_day] + timedelta(
                    seconds=offset + delay
                )
            else:
                assert row.predicted_departure is None
                assert row.delay_seconds is None
    # The origin->destination overlay resolves instances identically.
    journeys = trips_by_pair[("S0", "S1")]
    got_journeys = {(t.trip_id, _instance_day(t.scheduled_departure)) for t in journeys}
    all_journeys = {
        (trip_id, day)
        for trip_id in _TWO_DAY_CONCRETE_IDS
        for day in (_TWO_DAY_A, _TWO_DAY_B)
    }
    if kind == "cancellation":
        assert got_journeys == all_journeys
        for t in journeys:
            is_target = (t.trip_id, _instance_day(t.scheduled_departure)) in affected
            assert t.canceled is is_target
            assert t.realtime is is_target
    else:
        assert got_journeys == all_journeys
        for journey in journeys:
            inst_day = _instance_day(journey.scheduled_departure)
            is_target = (journey.trip_id, inst_day) in affected
            assert journey.realtime is is_target
            if is_target:
                assert journey.delay_seconds == delay


def _short_window_message(
    kind: str, start_date_cell: str, delay: int
) -> gtfs_realtime_pb2.FeedMessage:
    """One TP update against the one-day propagation zip, optionally dated."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "tu-short"
    entity.trip_update.trip.trip_id = "TP"
    if start_date_cell:
        entity.trip_update.trip.start_date = start_date_cell
    if kind == "cancellation":
        entity.trip_update.trip.schedule_relationship = (
            gtfs_realtime_pb2.TripDescriptor.CANCELED
        )
    else:
        stu = entity.trip_update.stop_time_update.add()
        stu.stop_id = "S0"
        stu.departure.delay = delay
    return msg


# delay=0 is unioned in explicitly: a PRESENT but zero delay must still
# mark a row realtime, and a range strategy picks it only by luck.
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    kind=st.sampled_from(["prediction", "cancellation"]),
    absent_form=st.sampled_from(["absent", "garbage"]),
    garbage=st.sampled_from(_GARBAGE_START_DATES),
    delay=st.integers(-600, 1800) | st.just(0),
)
def test_short_window_start_date_invariance(
    kind: str, absent_form: str, garbage: str, delay: int
) -> None:
    """With a <24h window (single instance per identity, the pre-start_date
    regime), a matching date (2026-07-30, the propagation fixture's only
    service day) and an absent one behave IDENTICALLY, pinning that
    single-instance behavior did not change. A different day's date and an
    unreadable one both attach nowhere: no prediction, no cancellation. An
    unreadable date names no run; it never falls back to the scheduled one.
    """
    zip_bytes = _propagation_zip(3, 1)
    stop_ids = ["S0", "S1", "S2"]
    matching, matching_trips = _run_propagation_scenario(
        zip_bytes,
        _short_window_message(kind, "20260730", delay),
        stop_ids,
        [("S0", "S2")],
    )
    # Guard against vacuous equality: the matching-date run really attached.
    tp_rows = [a for a in matching if a.trip_id == "TP"]
    if kind == "cancellation":
        assert tp_rows and all(a.canceled for a in tp_rows)
    else:
        assert tp_rows and all(a.realtime is True for a in tp_rows)
    if absent_form == "absent":
        absent, absent_trips = _run_propagation_scenario(
            zip_bytes,
            _short_window_message(kind, "", delay),
            stop_ids,
            [("S0", "S2")],
        )
        assert matching == absent
        assert matching_trips == absent_trips
    for start_date in ("20260731", garbage):
        nowhere, nowhere_trips = _run_propagation_scenario(
            zip_bytes,
            _short_window_message(kind, start_date, delay),
            stop_ids,
            [("S0", "S2")],
        )
        assert {(a.trip_id, a.stop_id) for a in nowhere} == {
            (trip_id, stop) for trip_id in ("TP", "OTHER") for stop in stop_ids
        }
        assert all(a.realtime is False and not a.canceled for a in nowhere)
        assert {t.trip_id for t in nowhere_trips[("S0", "S2")]} == {"TP", "OTHER"}
        assert all(t.realtime is False for t in nowhere_trips[("S0", "S2")])


# done_bytes is drawn non-negative deliberately. Both producers in
# transit.py accumulate len(chunk) / a row counter from 0, so a negative
# value is unreachable; the dataclass accepts one and `fraction` would
# return a negative float, but asserting a clamp the code does not perform
# would be asserting a wish. The ceiling is well past 2**53: this code path
# divides two ints into a float, the documented precision-loss hot spot.
_PROGRESS_BYTES = st.integers(0, 2**70)


@given(done=_PROGRESS_BYTES, total=_PROGRESS_BYTES | st.none())
def test_build_progress_fraction_laws(done: int, total: int | None) -> None:
    """``fraction`` is None if and only if ``total_bytes`` is falsy, and
    otherwise lands in [0, 1].

    The iff is the real claim: total_bytes == 0 yields None rather than
    0.0, a deliberate-looking choice ("unknown total", same as missing
    Content-Length) that nothing asserted before. The lower bound alone is
    vacuous by construction over this domain.
    """
    fraction = StaticBuildProgress(
        phase=StaticBuildPhase.INDEX, done_bytes=done, total_bytes=total
    ).fraction
    assert (fraction is None) is (not total)
    assert fraction is None or 0.0 <= fraction <= 1.0


@given(total=st.integers(1, 2**70), dones=st.lists(_PROGRESS_BYTES, min_size=2))
def test_build_progress_fraction_is_monotonic_in_done_bytes(
    total: int, dones: list[int]
) -> None:
    """More bytes done never means less progress reported, including past
    the clamp where done_bytes exceeds total_bytes."""
    fractions = [
        StaticBuildProgress(
            phase="download", done_bytes=done, total_bytes=total
        ).fraction
        for done in sorted(dones)
    ]
    assert fractions == sorted(fractions)


def test_build_progress_fraction_saturates_beyond_float_precision() -> None:
    """Pinned, not a bug to fix: int/int -> float, so a total above 2**53
    reports 1.0 while bytes remain. Unreachable at real dataset sizes
    (2**53 bytes is 9 PB), which is why this is documented rather than
    fixed with integer arithmetic.
    """
    total = 2**60
    assert (
        StaticBuildProgress(
            phase="download", done_bytes=total - 1, total_bytes=total
        ).fraction
        == 1.0
    )


# --- station grouping properties (transit.group_stations) --------------------

# Names drawn from a small pool with deliberate collisions, exact and by
# case (plus None, the empty name and a blank one), so same-named parentless stops --
# which must stay apart -- turn up on most examples.
_GROUP_NAMES = (
    st.sampled_from(
        [
            "Metro Center",
            "metro center",
            "METRO CENTER",
            "Union Sq",
            "union sq",
            "",
            " ",
        ]
    )
    | st.none()
)


def _mk_stop(
    stop_id: str,
    name: str | None = None,
    parent: str | None = None,
    location_type: StopLocationType | None = None,
) -> Stop:
    return Stop(
        id=stop_id,
        name=name,
        latitude=None,
        longitude=None,
        parent_station=parent,
        location_type=location_type,
        stop_code=None,
        platform_code=None,
        wheelchair_boarding=None,
        description=None,
        url=None,
        zone_id=None,
        timezone=None,
    )


@given(data=st.data())
@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_group_stations_partition_oracle(data: st.DataObject) -> None:
    """Over drawn hierarchies -- parent links (including dangling ones),
    every location type, casefold-colliding names -- every boarding stop
    lands in EXACTLY one group, entrances/nodes/boarding areas, stops of
    unknown type and station records themselves in none, the parent
    station's name wins over member names, and the output is sorted by name
    then id. Oracle restated from the drawn values: group key = parent
    station id, else the stop's own id -- names never group stops; group
    name = the parent station's name, else the first member with a name,
    else the key (a blank name is none).
    """
    stations = [
        _mk_stop(
            f"ST{k}",
            name=data.draw(_GROUP_NAMES),
            location_type=StopLocationType.STATION,
        )
        for k in range(data.draw(st.integers(0, 3)))
    ]
    parent_pool = [station.id for station in stations] + ["MISSING"]
    boarding = [
        _mk_stop(
            f"B{k}",
            name=data.draw(_GROUP_NAMES),
            parent=data.draw(st.none() | st.sampled_from(parent_pool)),
            location_type=StopLocationType.STOP,
        )
        for k in range(data.draw(st.integers(0, 6)))
    ]
    never_grouped = [
        _mk_stop(
            f"X{k}",
            name=data.draw(_GROUP_NAMES),
            parent=data.draw(st.none() | st.sampled_from(parent_pool)),
            location_type=data.draw(
                st.sampled_from(
                    [
                        None,  # an unparseable location_type: unknown
                        StopLocationType.ENTRANCE_EXIT,
                        StopLocationType.GENERIC_NODE,
                        StopLocationType.BOARDING_AREA,
                    ]
                )
            ),
        )
        for k in range(data.draw(st.integers(0, 3)))
    ]
    ordered = data.draw(st.permutations(stations + boarding + never_grouped))
    groups = group_stations(ordered)
    # Independent oracle from the drawn stops, in the same input order.
    station_names = {station.id: station.name for station in stations}
    members: dict[str, list[Stop]] = {}
    for stop in ordered:
        if stop.location_type is StopLocationType.STOP:
            members.setdefault(stop.parent_station or stop.id, []).append(stop)
    expected = {
        key: (
            next(
                (
                    read  # a name is read trimmed; a blank one is none
                    for name in (
                        station_names.get(key),
                        *(stop.name for stop in stops),
                    )
                    if name and (read := as_read(name))
                ),
                key,
            ),
            [stop.id for stop in stops],
        )
        for key, stops in members.items()
    }
    assert {g.id: (g.name, list(g.stop_ids)) for g in groups} == expected
    assert [(g.name, g.id) for g in groups] == sorted((g.name, g.id) for g in groups)
    # Partition: every boarding stop in exactly one group; nothing else in any.
    member_ids = [stop_id for g in groups for stop_id in g.stop_ids]
    assert sorted(member_ids) == sorted(stop.id for stop in boarding)
    assert len(member_ids) == len(set(member_ids))


# --- multi-RT-feed aggregation properties (direct-URL, two TU sources) -------

# The propagation feed's agency.txt runs on America/Los_Angeles, so the
# 2026-07-30 service day anchors at 07:00 UTC and the TP/OTHER trips run
# 08:00-09:1x PDT; the window opens at 07:00 PDT.
_MULTI_RT_NOW = _PROP_NOW


_MULTI_RT_STOPS = ["S0", "S1", "S2"]


def _multi_rt_message(
    kind: str, delay: int, stop_index: int
) -> gtfs_realtime_pb2.FeedMessage:
    """One TU source's message about TP: a delay AT A NAMED STOP, a
    cancellation, or nothing.

    Which stop the delay addresses is what makes "wins wholesale"
    observable: aggregation replaces the whole TripUpdateEntry, so only
    the winning source's stop (and the stops after it, by propagation)
    may be realtime. A field-level merge would light up every source's
    stop at once.
    """
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    if kind == "absent":
        return msg
    entity = msg.entity.add()
    entity.id = "tu"
    entity.trip_update.trip.trip_id = "TP"
    if kind == "cancel":
        entity.trip_update.trip.schedule_relationship = (
            gtfs_realtime_pb2.TripDescriptor.CANCELED
        )
    else:
        stu = entity.trip_update.stop_time_update.add()
        stu.stop_id = _MULTI_RT_STOPS[stop_index]
        stu.departure.delay = delay
    return msg


def _run_multi_rt_scenario(
    messages: list[gtfs_realtime_pb2.FeedMessage],
) -> list[StopArrival]:
    """Several scripted TU sources behind one DIRECT-URL handle, in the
    order they are passed (which IS the handle's catalog order)."""

    async def scenario() -> list[StopArrival]:
        api = MockApi()
        await api.start()
        try:
            api.head("/static.zip")  # no validators: the sha256 path is fine
            api.get(
                "/static.zip",
                body=_propagation_zip(3, 1),
                content_type="application/zip",
            )
            for index, message in enumerate(messages):
                api.get(
                    f"/rt/{index}",
                    body=message.SerializeToString(),
                    content_type="application/octet-stream",
                )
            async with (
                MobilityFeedsClient() as client,
                closing_handles(client),
            ):
                handle = await client.get_transit_feed_from_urls(
                    api.url("/static.zip"),
                    trip_updates_urls=[
                        api.url(f"/rt/{index}") for index in range(len(messages))
                    ],
                )
                [arrivals] = await handle.get_arrivals(
                    [ArrivalsQuery(_MULTI_RT_STOPS, limit=150)],
                    start=_MULTI_RT_NOW,
                    end=_MULTI_RT_NOW + timedelta(hours=6),
                )
                return arrivals
        finally:
            await api.stop()

    return asyncio.run(scenario())


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    kinds=st.lists(
        st.sampled_from(["delay", "cancel", "absent"]), min_size=2, max_size=4
    ),
    stop_indices=st.lists(st.integers(0, 2), min_size=4, max_size=4),
    base_delay=st.integers(-300, 900),
    delay_gap=st.integers(1, 500),
)
def test_multi_rt_aggregation_last_feed_wins_and_cancellation_suppresses(
    kinds: list[str],
    stop_indices: list[int],
    base_delay: int,
    delay_gap: int,
) -> None:
    """Two to four TU-capable sources sharing the TP identity: the LAST
    source in catalog order that sent an entry wins WHOLESALE, a
    cancellation in ANY source cancels the rows end-to-end -- including
    the delay+cancel mix where the identity sits in both ``trips`` and
    ``canceled_trips`` after aggregation -- and the RT-untouched sibling
    trip is never affected.

    "Wholesale" is observable because each source addresses a drawn stop:
    replacement predicts a delay from the winning source's stop onward and
    leaves the earlier stops schedule-only, whereas a field-level merge
    would surface a losing source's stop as realtime too. Delays are
    distinct per source so a tiebreak flip can never be masked.
    """
    delays = [base_delay + index * delay_gap for index in range(len(kinds))]
    arrivals = _run_multi_rt_scenario(
        [
            _multi_rt_message(kind, delays[index], stop_indices[index])
            for index, kind in enumerate(kinds)
        ]
    )
    other_rows = [row for row in arrivals if row.trip_id == "OTHER"]
    assert {row.stop_id for row in other_rows} == set(_MULTI_RT_STOPS)
    assert all(row.realtime is False for row in other_rows)
    tp_rows = [row for row in arrivals if row.trip_id == "TP"]
    assert {row.stop_id for row in tp_rows} == set(_MULTI_RT_STOPS)
    if "cancel" in kinds:
        # Cancellation wins over any sibling entry: shown, flagged.
        assert all(row.canceled for row in tp_rows)
        assert all(row.predicted_departure is None for row in tp_rows)
        return
    assert not any(row.canceled for row in tp_rows)
    winners = [index for index, kind in enumerate(kinds) if kind == "delay"]
    if not winners:
        assert all(row.realtime is False for row in tp_rows)
        return
    winner = winners[-1]  # last source in catalog order
    first_affected = stop_indices[winner]
    for row in tp_rows:
        affected = _MULTI_RT_STOPS.index(row.stop_id) >= first_affected
        assert row.realtime is affected
        assert row.delay_seconds == (delays[winner] if affected else None)


# --- get_arrivals route_ids filter properties --------------------------------


# The scenario board carries 7 rows (TP and OTHER at S0/S1/S2 plus the added
# row), of which 3 pass a single-route filter: a limit of 2 therefore BINDS,
# which is what makes filter-before-limit observable at all.
_ROUTE_FILTER_LIMIT = 2
# The route each trip in the scenario zip runs on, per the fixture: the
# oracle never reads ``row.route_id``, so mislabelling a row cannot agree
# with the filter.
_ROUTE_FILTER_ROUTES: dict[str | None, str | None] = {"TP": "R1", "OTHER": "R2"}


def _route_filter_added_message(
    added_route: str | None,
) -> gtfs_realtime_pb2.FeedMessage:
    """A TP delay plus one ADDED trip at S0 announcing ``added_route``."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "tu-tp"
    entity.trip_update.trip.trip_id = "TP"
    stu = entity.trip_update.stop_time_update.add()
    stu.stop_id = "S0"
    stu.departure.delay = 120
    added = msg.entity.add()
    added.id = "tu-added"
    added.trip_update.trip.trip_id = "GEN-ADDED-R"
    if added_route is not None:
        added.trip_update.trip.route_id = added_route
    added.trip_update.trip.schedule_relationship = (
        gtfs_realtime_pb2.TripDescriptor.ADDED
    )
    added_stu = added.trip_update.stop_time_update.add()
    added_stu.stop_id = "S0"
    added_stu.departure.time = int(
        datetime(2026, 7, 30, 15, 10, tzinfo=UTC).timestamp()
    )
    return msg


def _run_route_filter_scenario(
    msg: gtfs_realtime_pb2.FeedMessage, route_ids: list[str]
) -> tuple[list[StopArrival], list[StopArrival]]:
    """The catalog propagation scenario, queried unfiltered THEN filtered."""

    async def scenario() -> tuple[list[StopArrival], list[StopArrival]]:
        api = MockApi()
        await api.start()
        try:
            base = api.url()
            api.post("/v1/tokens", payload=TOKEN_RESPONSE)
            api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
            api.get(
                "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
                payload=[with_base(GTFS_RT_FEED, base)],
            )
            api.get(
                "/hosted/mdb-100.zip",
                body=_propagation_zip(3, 1),
                content_type="application/zip",
            )
            body = msg.SerializeToString()
            for _ in range(2):  # one RT fetch per get_arrivals call
                api.get("/rt/all", body=body, content_type="application/octet-stream")
            async with (
                MobilityFeedsClient("t", base_url=base) as client,
                closing_handles(client),
            ):
                handle = await client.get_transit_feed("mdb-100")
                [unfiltered] = await handle.get_arrivals(
                    [ArrivalsQuery(["S0", "S1", "S2"], limit=_UNLIMITED)],
                    start=_PROP_NOW,
                    end=_PROP_NOW + timedelta(hours=6),
                )
                [filtered] = await handle.get_arrivals(
                    [
                        ArrivalsQuery(
                            ["S0", "S1", "S2"], route_ids, limit=_ROUTE_FILTER_LIMIT
                        )
                    ],
                    start=_PROP_NOW,
                    end=_PROP_NOW + timedelta(hours=6),
                )
                return unfiltered, filtered
        finally:
            await api.stop()

    return asyncio.run(scenario())


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    route_ids=st.sampled_from([["R1"], ["R2"], ["R1", "R2"], ["NOPE"]]),
    added_route=st.sampled_from(["R1", "R2", None]),
)
def test_arrivals_route_filter_matches_oracle(
    route_ids: list[str], added_route: str | None
) -> None:
    """An ArrivalsQuery's route_ids returns EXACTLY the fixture-side filter of
    the unfiltered merge, truncated to the limit AFTER filtering: scheduled
    rows by their trip's route (TP on R1, OTHER on R2), RT-ADDED rows by
    their announced route -- and an added row announcing NO route never
    passes any filter.

    The limit BINDS here (2 against 3 passing rows), so an implementation
    that truncated the merged board before applying the filter would return
    the wrong rows -- the promise the batched API exists to make.
    """
    unfiltered, filtered = _run_route_filter_scenario(
        _route_filter_added_message(added_route), route_ids
    )
    # Sanity: the unfiltered merge carries both trips and the added row.
    assert {row.trip_id for row in unfiltered} == {"TP", "OTHER", "GEN-ADDED-R"}
    routes: dict[str | None, str | None] = {
        **_ROUTE_FILTER_ROUTES,
        "GEN-ADDED-R": added_route,
    }
    allowed: set[str | None] = set(route_ids)
    for row in unfiltered:
        assert row.route_id == routes[row.trip_id]
    keep = [row for row in unfiltered if routes[row.trip_id] in allowed]
    event(f"limit binds: {len(keep) > _ROUTE_FILTER_LIMIT}")
    assert filtered == keep[:_ROUTE_FILTER_LIMIT]


# --- GBFS discovery-document and endpoint-preference properties --------------

# A feed entry the library reads.
_USABLE_FEED: st.SearchStrategy[object] = st.fixed_dictionaries(
    {
        "name": st.sampled_from(
            [
                "system_information",
                "station_status",
                "free_bike_status",
                "vehicle_status",
            ]
        ),
        "url": st.sampled_from(
            ["https://e.com/a", "https://e.com/b", " https://e.com/c\t"]
        ),
    }
)

_DISCOVERY_FEED_ENTRY: st.SearchStrategy[object] = st.one_of(
    _USABLE_FEED,
    st.fixed_dictionaries(
        {
            "name": st.sampled_from(
                [
                    "system_information",
                    "station_status",
                    "free_bike_status",
                    "",
                    " \x1b",  # blank: at or below U+0020 only
                ]
            ),
            "url": st.sampled_from(["https://e.com/a", "https://e.com/b", "", "\t"]),
        }
    ),
    st.fixed_dictionaries(
        {"name": st.sampled_from(["system_information", "vehicle_status"])}
    ),  # url missing entirely
    st.just("not-a-feed-object"),
    st.just(None),
)


# 2.x language keys as producers write them: padded tags name their
# language, a blank one names none, and "en-US" is English beside "en".
_DISCOVERY_TAGS = ["en", " en", "en-US", "fr", "fr\t", "de", "", " "]

# The library's preference, English: the tags above whose primary subtag
# is "en", as read (trimmed).
_ENGLISH_TAGS = {"en", "en-US"}


def _draw_language_blocks(data: st.DataObject) -> dict[str, object]:
    """Drawn 2.x ``data`` payload: language -> feeds block / junk."""
    languages = data.draw(
        st.lists(st.sampled_from(_DISCOVERY_TAGS), min_size=1, max_size=4, unique=True)
    )
    blocks: dict[str, object] = {}
    for language in languages:
        block_kind = data.draw(
            st.sampled_from(
                ["usable", "usable", "feeds", "no_feeds", "bad_feeds", "garbage"]
            )
        )
        if block_kind == "usable":  # often, so the pick has tables to weigh
            blocks[language] = {
                "feeds": data.draw(st.lists(_USABLE_FEED, min_size=1, max_size=4))
            }
        elif block_kind == "feeds":
            blocks[language] = {
                "feeds": data.draw(st.lists(_DISCOVERY_FEED_ENTRY, max_size=4))
            }
        elif block_kind == "no_feeds":
            blocks[language] = {}
        elif block_kind == "bad_feeds":
            blocks[language] = {"feeds": "not-a-list"}
        else:
            blocks[language] = "garbage-block"
    return blocks


def _usable(feeds: list[object]) -> dict[str, str]:
    """A feeds list's name -> url table: both text, read trimmed, neither
    blank; the last listing of a name wins."""
    return {
        name: url
        for feed in feeds
        if isinstance(feed, dict)
        and isinstance(feed.get("name"), str)
        and (name := as_read(feed["name"])) is not None
        and isinstance(feed.get("url"), str)
        and (url := as_read(feed["url"])) is not None
    }


def _expected_language_table(blocks: dict[str, object]) -> dict[str, str]:
    """Oracle for a 2.x discovery document: one language's endpoints,
    never a mix of two.

    A tag is read trimmed, so blocks whose tags trim alike are one
    language, merged in their keys' sorted order. A blank tag is no
    language: its endpoints join the language read (whose own entries
    win), and are read alone only when no language lists a usable one.
    The language read: English, else the one whose table, the untagged
    endpoints joined in, has the most names; ties go to the tag first in
    sorted order. Never the listing order.
    """
    shared: dict[str, str] = {}
    languages: dict[str, dict[str, str]] = {}
    for key in sorted(blocks):
        block = blocks[key]
        feeds = block.get("feeds") if isinstance(block, dict) else None
        if not isinstance(feeds, list):
            continue
        tag = trim(key)
        (languages.setdefault(tag, {}) if tag else shared).update(_usable(feeds))
    languages = {tag: table for tag, table in languages.items() if table}
    if not languages:
        return shared
    candidates = sorted(languages.keys() & _ENGLISH_TAGS or languages)
    # max() keeps the first of equals: the first tag in sorted order.
    best = max(candidates, key=lambda tag: len(shared.keys() | languages[tag].keys()))
    return {**shared, **languages[best]}


@given(data=st.data())
@settings(max_examples=300, deadline=None)
def test_endpoints_from_discovery_layouts_oracle(data: st.DataObject) -> None:
    """Generated 3.x direct (``data.feeds``) and 2.x language-keyed
    (``data.<lang>.feeds``) discovery layouts -- with invalid entries,
    blank names/urls, garbage language blocks, feeds-less blocks, padded
    and blank tags -- resolve to exactly the oracle's name->url table
    (:func:`_expected_language_table` for 2.x), and FeedParseError is
    raised IFF no usable feeds remain.
    """
    layout = data.draw(st.sampled_from(["3.x", "2.x"]))
    if layout == "3.x":
        chosen = data.draw(st.lists(_DISCOVERY_FEED_ENTRY, max_size=4))
        document: dict[str, object] = {"data": {"feeds": chosen}}
        expected = _usable(chosen)
    else:
        blocks = _draw_language_blocks(data)
        document = {"data": blocks}
        expected = _expected_language_table(blocks)
    if expected:
        assert _endpoints_from_discovery(document) == expected
    else:
        with pytest.raises(FeedParseError):
            _endpoints_from_discovery(document)


def _feeds(**urls: str) -> dict[str, object]:
    return {"feeds": [{"name": name, "url": url} for name, url in urls.items()]}


@pytest.mark.parametrize(
    ("blocks", "expected"),
    [
        pytest.param(
            {
                "fr": _feeds(system_information="a"),
                "en": {"feeds": []},
                "de": _feeds(system_information="b"),
            },
            {"system_information": "b"},
            id="tie-goes-to-the-sorted-tag-not-the-listed-one",
        ),
        pytest.param(
            {
                "": _feeds(system_information="s", station_status="s"),
                "de": _feeds(system_information="d", station_status="d"),
                "fr": _feeds(vehicle_status="f"),
            },
            {"system_information": "s", "station_status": "s", "vehicle_status": "f"},
            id="size-counts-the-untagged-endpoints-joined-in",
        ),
        pytest.param(
            {
                "en": _feeds(system_information="b", station_status="c"),
                " en": _feeds(system_information="a", vehicle_status="v"),
                "fr": _feeds(
                    system_information="f", station_status="f", vehicle_status="f"
                ),
            },
            # One language: "en" sorts after " en", so its entry wins.
            {"system_information": "b", "station_status": "c", "vehicle_status": "v"},
            id="padded-tags-merge-in-sorted-key-order",
        ),
        pytest.param(
            {" ": _feeds(system_information="u"), "fr": {"feeds": []}},
            {"system_information": "u"},
            id="untagged-alone-when-no-language-lists-any",
        ),
    ],
)
def test_discovery_oracle_cases(
    blocks: dict[str, object], expected: dict[str, str]
) -> None:
    """Deterministic companions to the property above, for the cases its
    draws reach least often: the oracle and the library both give the
    hand-worked table."""
    assert _expected_language_table(blocks) == expected
    assert _endpoints_from_discovery({"data": blocks}) == expected


@st.composite
def _equivalence_row(draw: st.DrawFn) -> dict[str, object]:
    """One descriptive vehicle row, keyed on a neutral ``id``.

    The id is rewritten to each spec version's own key by the test; the
    rest of the descriptive surface is drawn so the two paths have
    something to disagree about.
    """
    return {
        **draw(_zone_row("id")),
        "is_reserved": draw(st.booleans() | st.none()),
        "is_disabled": draw(st.booleans() | st.none()),
        "vehicle_type_id": draw(st.text(min_size=1, max_size=4) | st.none()),
        "current_range_meters": draw(st.floats(0, 50_000) | st.none()),
    }


@given(rows=st.lists(_equivalence_row(), max_size=6))
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_gbfs_vehicle_status_and_free_bike_status_equivalent(
    rows: list[dict[str, object]],
) -> None:
    """Metamorphic 3.x/2.x path law: IDENTICAL drawn rows served as
    ``vehicle_status`` (3.x: ``vehicles``/``vehicle_id``) vs
    ``free_bike_status`` (2.x: ``bikes``/``bike_id``) parse to identical
    vehicles, and a system publishing BOTH endpoints reads 3.x -- proven
    with a decoy 2.x document that must NOT surface.
    """
    v_rows = [
        {**{k: v for k, v in row.items() if k != "id"}, "vehicle_id": row["id"]}
        for row in rows
    ]
    b_rows = [
        {**{k: v for k, v in row.items() if k != "id"}, "bike_id": row["id"]}
        for row in rows
    ]
    via_30 = asyncio.run(
        _gbfs_handle({"vehicle_status": {"vehicles": v_rows}}).get_vehicles()
    )
    via_23 = asyncio.run(
        _gbfs_handle({"free_bike_status": {"bikes": b_rows}}).get_vehicles()
    )
    assert via_30 == via_23
    decoy = [{"bike_id": "DECOY", "lat": 34.05, "lon": -118.25}]
    via_both = asyncio.run(
        _gbfs_handle(
            {
                "vehicle_status": {"vehicles": v_rows},
                "free_bike_status": {"bikes": decoy},
            }
        ).get_vehicles()
    )
    assert via_both == via_30
    assert all(vehicle.id != "DECOY" for vehicle in via_both)


# JSON permits an arbitrarily large integer literal and Python's json parses
# it into an unbounded int, so a producer document can carry a number that no
# float can represent -- float(10**400) raises OverflowError -- and "1e999"
# parses to inf, which int() refuses in turn. 1e308 is the largest power of
# ten that IS representable and is kept, so the boundary stays pinned.
# The exponents stop at 400 because json.loads itself rejects an integer
# literal over 4300 digits (CPython's int/str limit), and that ValueError is
# already mapped to FeedParseError at the fetch boundary.
_TOO_LARGE_FOR_FLOAT = [10**400, -(10**400)]
_TOO_LARGE_FOR_INT = [1e309, -1e309]


# Dictionary keys are drawn from the GBFS vocabulary, since free-form keys
# would never spell "stations"/"lat"/"ttl" and the documents would all be
# uniformly empty rather than adversarially mis-shaped.
_GBFS_KEY = st.sampled_from(
    [
        "data",
        "ttl",
        "feeds",
        "name",
        "url",
        "en",
        "stations",
        "vehicles",
        "bikes",
        "station_id",
        "vehicle_id",
        "bike_id",
        "system_id",
        "lat",
        "lon",
        "count",
        "vehicle_type_id",
        "vehicle_types_available",
        "num_bikes_available",
        "num_vehicles_available",
        "is_renting",
        "rental_uris",
    ]
) | st.text(max_size=6)
_GBFS_JSON = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(-200, 200)
    | st.sampled_from(_TOO_LARGE_FOR_FLOAT + _TOO_LARGE_FOR_INT)
    | st.floats(allow_nan=True)
    | st.sampled_from(["", "34.05", "nope", "s1", "en"])
    | st.text(max_size=6),
    lambda children: (
        st.lists(children, max_size=3)
        | st.dictionaries(_GBFS_KEY, children, max_size=4)
    ),
    max_leaves=12,
)


# A row whose numeric cells are unrepresentable: _GBFS_JSON on its own
# almost never spells one of those numbers into a "lat"/"lon"/"count" key,
# so the coordinate and vehicle-count coercions were never handed one.
@st.composite
def _unrepresentable_row(draw: st.DrawFn, id_key: str) -> dict[str, object]:
    unrepresentable = st.sampled_from(_TOO_LARGE_FOR_FLOAT + _TOO_LARGE_FOR_INT)
    return {
        id_key: draw(_gbfs_id_text(4)),
        "lat": draw(unrepresentable),
        "lon": draw(unrepresentable),
        "vehicle_types_available": [
            {"vehicle_type_id": "v1", "count": draw(unrepresentable)}
        ],
    }


# Half-valid envelopes: real rows (near the zone, so the filter has work to
# do) mixed with junk rows. Pure _GBFS_JSON almost never spells a usable
# document, so on its own it proves totality without proving non-vacuity.
_MESSY_STATION_DOC = st.builds(
    lambda rows: {"stations": rows},
    st.lists(
        _zone_row("station_id") | _unrepresentable_row("station_id") | _GBFS_JSON,
        max_size=3,
    ),
)
_MESSY_VEHICLE_DOC = st.builds(
    # Both id keys on every row: one document serves either endpoint.
    lambda rows: {"vehicles": rows, "bikes": rows},
    st.lists(
        (_zone_row("vehicle_id") | _unrepresentable_row("vehicle_id")).map(
            lambda row: {**row, "bike_id": row["vehicle_id"]}
        )
        | _GBFS_JSON,
        max_size=3,
    ),
)


@given(
    info=_GBFS_JSON | _MESSY_STATION_DOC,
    status=_GBFS_JSON | _MESSY_STATION_DOC,
    zone=st.none() | st.just(_GBFS_ZONE),
)
@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_get_stations_total_over_json_documents(
    info: object, status: object, zone: Circle | None
) -> None:
    """get_stations is TOTAL over arbitrary JSON ``data`` envelopes: a list
    of stations, never a KeyError/TypeError/AttributeError leaking producer
    data shapes. Every returned station carries a real id: never empty and
    never the synthesized literal "None" (duplicates are NOT asserted
    against -- a document with two rows sharing an id really does describe
    two stations with that id, and the library does not dedupe).
    """
    stations = asyncio.run(
        _gbfs_handle(
            {"station_information": info, "station_status": status}
        ).get_stations(zone)
    )
    event(f"stations parsed from arbitrary json: {bool(stations)}")
    ids = [station.id for station in stations]
    assert all(ids)
    assert not _STRINGIFIED & set(ids)
    # A position is whole or absent, never half of one.
    for station in stations:
        assert (station.latitude is None) is (station.longitude is None)


@given(
    document=_GBFS_JSON | _MESSY_VEHICLE_DOC,
    endpoint=st.sampled_from(["vehicle_status", "free_bike_status"]),
    zone=st.none() | st.just(_GBFS_ZONE),
)
@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
# Half a position beside a station: shown at the station, not half-placed.
@example(
    document={
        "vehicles": [{"vehicle_id": "v", "station_id": "s", "lat": 1.5, "lon": "x"}],
        "bikes": [{"bike_id": "v", "station_id": "s", "lat": 1.5, "lon": "x"}],
    },
    endpoint="vehicle_status",
    zone=None,
)
def test_get_vehicles_total_over_json_documents(
    document: object, endpoint: str, zone: Circle | None
) -> None:
    """get_vehicles is TOTAL over arbitrary JSON ``data`` envelopes on both
    the 3.x and 2.x endpoint, and every surfaced vehicle has a real id (never
    the synthesized literal "None", nor one stringified from a JSON boolean)
    and a place: real float coordinates, or -- lat/lon being "REQUIRED if
    station_id is not provided" -- the station it is at.
    """
    vehicles = asyncio.run(_gbfs_handle({endpoint: document}).get_vehicles(zone))
    event(f"vehicles parsed from arbitrary json: {bool(vehicles)}")
    ids = [vehicle.id for vehicle in vehicles]
    assert all(ids)
    assert not _STRINGIFIED & set(ids)
    for vehicle in vehicles:
        located = isinstance(vehicle.latitude, float) and isinstance(
            vehicle.longitude, float
        )
        assert located or (
            vehicle.latitude is None
            and vehicle.longitude is None
            and vehicle.station_id is not None
            and vehicle.station_id not in _STRINGIFIED
        )


@given(document=_GBFS_JSON)
@settings(max_examples=200, deadline=None)
def test_endpoints_from_discovery_total_over_json_documents(document: object) -> None:
    """_endpoints_from_discovery is TOTAL over arbitrary JSON: either a
    NON-EMPTY name->url table of strings, or FeedParseError. A missing
    ``data`` key used to escape as KeyError.
    """
    endpoints: dict[str, str] | None
    try:
        endpoints = _endpoints_from_discovery(document)
    except FeedParseError:
        endpoints = None
    event(f"discovery resolved endpoints: {endpoints is not None}")
    assert endpoints is None or (
        endpoints
        and all(
            isinstance(name, str) and isinstance(url, str)
            for name, url in endpoints.items()
        )
    )


@given(
    number=st.sampled_from(_TOO_LARGE_FOR_FLOAT + _TOO_LARGE_FOR_INT),
    count=st.sampled_from(_TOO_LARGE_FOR_INT),
)
def test_numeric_helpers_treat_unrepresentable_numbers_as_unknown(
    number: float, count: float
) -> None:
    """A number no float can hold is UNKNOWN, not an escaping OverflowError.

    Each helper answers with what it already answers for other malformed
    input: no coordinate, no declared ttl, and a dropped vehicle-type count.
    """
    assert _coordinate(number) is None
    assert _ttl_seconds(number) is None
    assert _vehicle_types([{"vehicle_type_id": "v1", "count": count}]) is None
    assert _coordinate(1e308) == 1e308
    assert _ttl_seconds(1e308) == 1e308


# --- static-index query-method properties (Task 16: pair semantics, window
# monotonicity, limit truncation, call ordering) ------------------------------


def _raw_trip_rows(
    index: StaticIndex,
) -> dict[str, list[tuple[int, str, int | None, int | None]]]:
    """Stored ``(stop_sequence, stop_id, arrival_secs, departure_secs)`` per trip.

    Read straight from the table so the oracles below never route through a
    query method under test. A trip never repeats a stop_sequence (the
    build refuses it), so each row is one call.
    """
    rows: dict[str, list[tuple[int, str, int | None, int | None]]] = {}
    for trip_id, seq, stop_id, arrival, departure in index._conn.execute(
        "SELECT trip_id, stop_sequence, stop_id, arrival_secs, departure_secs "
        "FROM stop_times"
    ):
        rows.setdefault(trip_id, []).append((seq, stop_id, arrival, departure))
    return rows


def _oracle_service_days(
    index: StaticIndex, now: datetime, lookahead: timedelta, grace: timedelta
) -> list[tuple[date, datetime, set[str]]]:
    """``(service_date, anchor_utc, active_ids)`` for every day that can contribute.

    Margin before the window of the feed's longest stored time in days plus
    two, and one day after: a day outside this range can never land a
    departure in the window whatever the clocks do — which makes the range a
    bound on the production scan, not a copy of it, and the oracle therefore
    catches under-scanning.
    """
    tz = ZoneInfo(index.timezone_name)
    longest = index._conn.execute(
        "SELECT MAX(MAX(COALESCE(arrival_secs, 0), COALESCE(departure_secs, 0))) "
        "FROM stop_times"
    ).fetchone()[0]
    margin = timedelta(days=(longest or 0) // 86_400 + 2)
    first = (now - grace).astimezone(tz).date() - margin
    last = (now + lookahead).astimezone(tz).date() + timedelta(days=1)
    return [
        (service_date, _oracle_anchor_utc(service_date, tz), active)
        for offset in range((last - first).days + 1)
        if (service_date := first + timedelta(days=offset))
        and (active := index.active_service_ids(service_date))
    ]


def _pair_oracle(
    index: StaticIndex,
    origin: str,
    destination: str,
    *,
    now: datetime,
    lookahead: timedelta,
    grace: timedelta,
) -> dict[tuple[date, str, int, datetime], tuple[set[datetime], datetime, set[int]]]:
    """Expected ``upcoming_trips`` rows keyed by ``(day, trip, origin seq, departure)``.

    A row is expected iff the trip's service is active that day, the origin
    call has a departure inside the window, and SOME later-sequence call at
    the destination has an arrival. The value is the departure, the EARLIEST qualifying
    destination arrival, and the destination sequences achieving it.
    """
    services: dict[str, str] = dict(
        index._conn.execute("SELECT id, service_id FROM trips")
    )
    trip_rows = _raw_trip_rows(index)
    expected: dict[
        tuple[date, str, int, datetime], tuple[set[datetime], datetime, set[int]]
    ] = {}
    for service_date, anchor, active in _oracle_service_days(
        index, now, lookahead, grace
    ):
        for trip_id, rows in trip_rows.items():
            if services.get(trip_id) not in active:
                continue
            for o_seq, o_stop, _o_arrival, o_departure in rows:
                if o_stop != origin or o_departure is None:
                    continue
                departure = anchor + timedelta(seconds=o_departure)
                if not now - grace <= departure <= now + lookahead:
                    continue
                later = [
                    (d_arrival, d_seq)
                    for d_seq, d_stop, d_arrival, _d_departure in rows
                    if d_stop == destination and d_seq > o_seq and d_arrival is not None
                ]
                if not later:
                    continue
                earliest = min(arrival for arrival, _ in later)
                key = (service_date, trip_id, o_seq, departure)
                departures = expected[key][0] if key in expected else set()
                expected[key] = (
                    departures | {departure},
                    anchor + timedelta(seconds=earliest),
                    {seq for arrival, seq in later if arrival == earliest},
                )
    return expected


def _biased_pair(
    index: StaticIndex, data: st.DataObject
) -> tuple[str, str, datetime] | None:
    """An origin/destination pair plus a probe instant, biased toward rows.

    Picks an in-window departure (a known-good origin: non-null, in-window
    departure time) and a LATER call of the same trip as the destination,
    probing both generator calendar years. A drawn fraction of examples still
    uses arbitrary — usually unrelated — stops.
    """
    stops = [stop.id for stop in index.stops()]
    if not stops:
        return None
    lookahead = timedelta(hours=30)
    if data.draw(st.integers(0, 9)) < 8:
        for probe_now in _GEN_PROBE_NOWS:
            departures = index.upcoming_departures(
                stops, None, probe_now, lookahead, 10_000
            )
            calls = _stop_calls_of(index, departures)
            candidates = [
                (dep.stop_id, later)
                for dep in departures
                if (
                    later := [
                        call
                        for call in calls.get(dep.trip_id, [])
                        if call[0] > dep.stop_sequence
                    ]
                )
            ]
            if candidates:
                origin, later_calls = data.draw(st.sampled_from(candidates))
                return origin, data.draw(st.sampled_from(later_calls))[1], probe_now
    return (
        data.draw(st.sampled_from(stops)),
        data.draw(st.sampled_from(stops)),
        _GEN_PROBE_NOWS[0],
    )


@given(zip_bytes=_random_gtfs_zip(), data=st.data())
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_upcoming_trips_matches_pair_semantics_oracle(
    zip_bytes: bytes, data: st.DataObject
) -> None:
    """The pair semantics `upcoming_trips` exists for, against an oracle built
    from the stored rows plus ``active_service_ids``: a row exists exactly
    when a later-sequence destination call is reachable from an in-window
    origin departure, and its arrival is the EARLIEST such call (a loop trip
    serving the destination twice must report the first one). The direction
    law is asserted on every row — nothing in the repo asserted
    ``origin_stop_sequence`` at all before this.
    """
    try:
        index = _index_from_zip_bytes(zip_bytes)
    except FeedParseError:
        return  # acceptable outcome for genuinely unbuildable feeds
    try:
        probe = _biased_pair(index, data)
        if probe is None:
            return
        origin, destination, now = probe
        lookahead = timedelta(hours=data.draw(st.sampled_from([1, 6, 30, 36])))
        grace = timedelta(minutes=data.draw(st.sampled_from([0, 30, 90])))
        rows = index.upcoming_trips(
            origin, destination, now, lookahead, None, grace=grace
        )
        expected = _pair_oracle(
            index, origin, destination, now=now, lookahead=lookahead, grace=grace
        )
        event(f"pair oracle non-empty: {bool(expected)}")
        got: dict[tuple[date, str, int, datetime], ScheduledTrip] = {}
        for trip in rows:
            assert trip.origin_stop_sequence < trip.destination_stop_sequence
            key = (
                trip.service_date,
                trip.trip_id,
                trip.origin_stop_sequence,
                trip.departure,
            )
            assert key not in got, "one row per (service day, trip, origin call)"
            got[key] = trip
        assert set(got) == set(expected)
        for key, trip in got.items():
            departures, earliest, destination_seqs = expected[key]
            assert trip.departure in departures
            assert trip.arrival == earliest
            assert trip.destination_stop_sequence in destination_seqs
    finally:
        index.close()


@given(zip_bytes=_random_gtfs_zip(), data=st.data())
@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_query_windows_are_monotone(zip_bytes: bytes, data: st.DataObject) -> None:
    """Widening the window may only ADD rows, never move or drop one.

    Both methods sort by a total key whose first component is the departure,
    so a longer ``lookahead`` must leave the shorter query's result as an
    exact PREFIX, and a longer ``grace`` must keep every shorter-grace row,
    in the same relative order. No hand-built oracle is involved, which is
    what makes this a direct guard on the regression class recorded in
    ``_service_day_windows``: a scan range that ignores ``lookahead``
    silently truncates the longer query.
    """
    try:
        index = _index_from_zip_bytes(zip_bytes)
    except FeedParseError:
        return  # acceptable outcome for genuinely unbuildable feeds
    try:
        probe = _biased_pair(index, data)
        if probe is None:
            return
        origin, destination, now = probe
        stops = [stop.id for stop in index.stops()]
        short = timedelta(hours=data.draw(st.integers(1, 24)))
        long = short + timedelta(hours=data.draw(st.integers(0, 48)))
        narrow = timedelta(minutes=data.draw(st.sampled_from([0, 15])))
        wide = narrow + timedelta(minutes=data.draw(st.sampled_from([0, 45, 600])))

        few = index.upcoming_departures(stops, None, now, short)
        many = index.upcoming_departures(stops, None, now, long)
        event(f"lookahead prefix non-empty: {bool(few)}")
        assert many[: len(few)] == few
        few_trips = index.upcoming_trips(origin, destination, now, short)
        many_trips = index.upcoming_trips(origin, destination, now, long)
        assert many_trips[: len(few_trips)] == few_trips

        # Window COMPOSITION: splitting the long window at the short one's end
        # must return the same rows as querying it whole. The prefix law above
        # cannot see rows the long query never produced (an under-scanning bug
        # only drops TRAILING rows), while the split query -- whose own scan
        # starts later -- does find them.
        rest = index.upcoming_departures(stops, None, now + short, long - short)
        assert set(many) == set(few) | set(rest)
        rest_trips = index.upcoming_trips(
            origin, destination, now + short, long - short
        )
        assert set(many_trips) == set(few_trips) | set(rest_trips)

        tight = index.upcoming_departures(stops, None, now, short, grace=narrow)
        loose = index.upcoming_departures(stops, None, now, short, grace=wide)
        kept = set(tight)
        assert kept <= set(loose)
        assert [dep for dep in loose if dep in kept] == tight
        tight_trips = index.upcoming_trips(
            origin, destination, now, short, grace=narrow
        )
        loose_trips = index.upcoming_trips(origin, destination, now, short, grace=wide)
        kept_trips = set(tight_trips)
        assert kept_trips <= set(loose_trips)
        assert [trip for trip in loose_trips if trip in kept_trips] == tight_trips
    finally:
        index.close()


@given(zip_bytes=_random_gtfs_zip(), data=st.data())
@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_query_limits_truncate_the_unlimited_result(
    zip_bytes: bytes, data: st.DataObject
) -> None:
    """A limited query is exactly the unlimited one, truncated.

    For ``per_stop_limit`` over SEVERAL stops that means the greedy per-stop
    truncation of the globally sorted rows: a quota consumed at one stop must
    never drop a nearer row at another stop. For ``upcoming_trips``'s
    ``limit`` it means a plain prefix, so a limiter that keeps the farthest
    rows rather than the nearest fails. (Truncating before the final sort is
    NOT caught, and is not a defect: the scan already yields these rows in
    departure order, so the two orderings coincide.)
    """
    try:
        index = _index_from_zip_bytes(zip_bytes)
    except FeedParseError:
        return  # acceptable outcome for genuinely unbuildable feeds
    try:
        probe = _biased_pair(index, data)
        if probe is None:
            return
        origin, destination, now = probe
        stops = [stop.id for stop in index.stops()]
        lookahead = timedelta(hours=data.draw(st.sampled_from([6, 30, 36])))

        # The per-stop law only bites on a MULTI-stop result, so probe both
        # generator calendar years for the instant that yields departures
        # (the pair probe above optimizes for the origin/destination pair,
        # which is a different, sometimes emptier, target).
        now_departures = now
        unlimited = index.upcoming_departures(stops, None, now_departures, lookahead)
        for probe_now in _GEN_PROBE_NOWS:
            if unlimited:
                break
            now_departures = probe_now
            unlimited = index.upcoming_departures(
                stops, None, now_departures, lookahead
            )
        event(f"stops with departures: {len({dep.stop_id for dep in unlimited})}")
        # A limit at or above every stop's row count makes the law vacuous, so
        # draw it BELOW the busiest stop's count on most examples -- the
        # quota then really runs out at one stop while another still has
        # nearer rows, which is the asymmetry a naive limiter gets wrong.
        rows_per_stop: dict[str, int] = {}
        for dep in unlimited:
            rows_per_stop[dep.stop_id] = rows_per_stop.get(dep.stop_id, 0) + 1
        busiest = max(rows_per_stop.values(), default=0)
        per_stop_limit = data.draw(st.integers(1, 3))
        if busiest > 1 and data.draw(st.integers(0, 9)) < 8:
            per_stop_limit = data.draw(st.integers(1, busiest - 1))
        counts: dict[str, int] = {}
        greedy = []
        for dep in unlimited:
            if counts.get(dep.stop_id, 0) < per_stop_limit:
                counts[dep.stop_id] = counts.get(dep.stop_id, 0) + 1
                greedy.append(dep)
        event(f"per_stop_limit truncated rows: {len(greedy) < len(unlimited)}")
        assert (
            index.upcoming_departures(
                stops, None, now_departures, lookahead, per_stop_limit
            )
            == greedy
        )

        limit = data.draw(st.integers(1, 3))
        all_trips = index.upcoming_trips(origin, destination, now, lookahead)
        assert (
            index.upcoming_trips(origin, destination, now, lookahead, limit)
            == all_trips[:limit]
        )
    finally:
        index.close()


@st.composite
def _shuffled_calls_feed(
    draw: st.DrawFn,
) -> tuple[bytes, dict[str, list[tuple[int, str]]]]:
    """A feed whose ``stop_times`` rows are written SHUFFLED, plus the expected
    per-trip ordered calls.

    Source order is exactly what a dropped ``ORDER BY`` silently inherits, so
    rows that happen to be stored in sequence order cannot witness the
    ordering law at all. ``TEMPTY`` is declared in ``trips.txt`` with no
    ``stop_times`` rows, pinning the documented "absent, not empty" result.
    """
    stops = [f"S{index}" for index in range(3)]
    trips: dict[str, list[tuple[int, str]]] = {}
    for trip_index in range(draw(st.integers(1, 3))):
        sequences = sorted(
            draw(st.lists(st.integers(0, 40), min_size=1, max_size=4, unique=True))
        )
        trips[f"T{trip_index}"] = [
            (sequence, draw(st.sampled_from(stops))) for sequence in sequences
        ]
    rows = draw(
        st.permutations(
            [
                f"{trip_id},08:00:00,08:00:00,{stop_id},{sequence}"
                for trip_id, calls in trips.items()
                for sequence, stop_id in calls
            ]
        )
    )
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n"
        + "".join(f"{stop_id},{stop_id},0,0\n" for stop_id in stops),
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R1,ONE,{trip_id},H\n" for trip_id in [*trips, "TEMPTY"]),
        "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        + "".join(f"{row}\n" for row in rows),
        "calendar.txt": _ONE_DAY_CALENDAR,
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue(), trips


@given(feed=_shuffled_calls_feed(), data=st.data())
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_instance_trip_calls_ordered_and_scoped(
    feed: tuple[bytes, dict[str, list[tuple[int, str]]]], data: st.DataObject
) -> None:
    """``instance_trip_calls`` returns each run's calls in ``stop_sequence``
    order, only for requested runs, and omits trips with no ``stop_times``.

    RT delay propagation walks these lists POSITIONALLY, so a drifting
    ``ORDER BY`` would misattribute every delay rather than fail loudly.
    """
    zip_bytes, trips = feed
    index = _index_from_zip_bytes(zip_bytes)
    try:
        requested = data.draw(
            st.lists(
                st.sampled_from([*trips, "TEMPTY", "MISSING"]),
                min_size=1,
                max_size=5,
                unique=True,
            )
        )
        calls = {
            run.trip_id: [(call.stop_sequence, call.stop_id) for call in run.calls]
            for run in index.instance_trip_calls(
                [(trip_id, date(2026, 7, 30)) for trip_id in requested]
            )
        }
        assert set(calls) <= set(requested)
        assert "TEMPTY" not in calls
        assert "MISSING" not in calls
        for trip_id, trip_calls in calls.items():
            sequences = [sequence for sequence, _stop_id in trip_calls]
            assert sequences == sorted(set(sequences))
            assert trip_calls == trips[trip_id]
        assert set(calls) == {trip_id for trip_id in requested if trip_id in trips}
    finally:
        index.close()


def _hms(seconds: int) -> str:
    """Format elapsed seconds as a GTFS ``HH:MM:SS`` cell (hours may exceed 23)."""
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


@st.composite
def _loop_pair_feed(draw: st.DrawFn) -> tuple[bytes, int, int, int]:
    """A feed engineered for the pair semantics the generated feeds rarely hit.

    ``T1`` calls the destination SEVERAL times after the origin with
    non-monotonic arrival times, so the earliest arrival is not simply the
    first later call: ``MIN`` and "the first destination call after the
    origin" give different answers, and so does ``MAX``. ``T9`` serves the
    same two stops in reverse (destination call first, both ends timed), so
    only the ``o.stop_sequence < d.stop_sequence`` predicate excludes it.
    Returns the zip plus the expected origin departure, earliest destination
    arrival, and that arrival's stop_sequence, all in GTFS seconds.
    """
    origin_seq = draw(st.integers(1, 3))
    destination_seqs = draw(
        st.lists(st.integers(4, 9), min_size=2, max_size=3, unique=True)
    )
    arrivals = draw(
        st.lists(
            st.integers(8 * 3600, 26 * 3600),
            min_size=len(destination_seqs),
            max_size=len(destination_seqs),
            unique=True,
        )
    )
    departure = draw(st.integers(0, 7 * 3600))
    rows = [
        f"T1,{_hms(departure)},{_hms(departure)},S1,{origin_seq}",
        # A later destination call with no arrival time can never be ridden
        # to, so it must not become the "earliest" one.
        "T1,,,S2,10",
        # The return trip: its destination call PRECEDES its origin call.
        "T9,09:00:00,09:00:00,S2,1",
        "T9,09:30:00,09:30:00,S1,2",
        *(
            f"T1,{_hms(arrival)},{_hms(arrival)},S2,{seq}"
            for seq, arrival in zip(destination_seqs, arrivals, strict=True)
        ),
    ]
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,A,0,0\nS2,B,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign\nR1,ONE,T1,Out\nR1,ONE,T9,Back\n"
        ),
        "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        + "".join(f"{row}\n" for row in draw(st.permutations(rows))),
        "calendar.txt": _ONE_DAY_CALENDAR,
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    earliest = min(arrivals)
    earliest_seq = destination_seqs[arrivals.index(earliest)]
    return buf.getvalue(), departure, earliest, earliest_seq


@given(feed=_loop_pair_feed())
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_upcoming_trips_rides_to_the_earliest_destination_call(
    feed: tuple[bytes, int, int, int],
) -> None:
    """A loop trip serving the destination repeatedly reports the EARLIEST
    arrival (ride until the vehicle first gets there), and the reverse trip
    is excluded in both query directions. Non-vacuous by construction: the
    outbound row always exists.
    """
    zip_bytes, departure, earliest, earliest_seq = feed
    index = _index_from_zip_bytes(zip_bytes)
    try:
        # _ONE_DAY_CALENDAR serves 2026-07-30 only, and the feed is UTC, so
        # the service-day anchor is exactly midnight UTC.
        anchor = datetime(2026, 7, 30, tzinfo=UTC)
        lookahead = timedelta(hours=30)
        outbound = index.upcoming_trips("S1", "S2", anchor, lookahead)
        assert [trip.trip_id for trip in outbound] == ["T1"]
        trip = outbound[0]
        assert trip.departure == anchor + timedelta(seconds=departure)
        assert trip.arrival == anchor + timedelta(seconds=earliest)
        assert trip.destination_stop_sequence == earliest_seq
        assert trip.origin_stop_sequence < trip.destination_stop_sequence
        # Symmetry: the reverse query keeps T9 and drops T1.
        assert [
            trip.trip_id for trip in index.upcoming_trips("S2", "S1", anchor, lookahead)
        ] == ["T9"]
        # The generated-feed oracle must reach the same verdict here.
        assert _pair_oracle(
            index, "S1", "S2", now=anchor, lookahead=lookahead, grace=timedelta(0)
        ) == {
            (date(2026, 7, 30), "T1", trip.origin_stop_sequence, trip.departure): (
                {trip.departure},
                trip.arrival,
                {earliest_seq},
            )
        }
    finally:
        index.close()


@st.composite
def _descending_pair_feed(draw: st.DrawFn) -> tuple[bytes, list[tuple[int, str]]]:
    """One stop pair served by several trips, rows written in DESCENDING
    departure order, plus the expected ``(departure_secs, trip_id)`` sequence.

    Writing the rows backwards is the point: the SQL scan order then differs
    from the sorted order, so applying a limit before the final sort keeps
    the LATEST departures instead of the earliest.
    """
    departures = draw(
        st.lists(st.integers(0, 20 * 3600), min_size=2, max_size=5, unique=True)
    )
    expected = sorted((departure, f"T{i}") for i, departure in enumerate(departures))
    rows = [
        row
        for departure, trip_id in sorted(expected, reverse=True)
        for row in (
            f"{trip_id},{_hms(departure)},{_hms(departure)},S1,1",
            f"{trip_id},{_hms(departure + 600)},{_hms(departure + 600)},S2,2",
        )
    ]
    files = {
        "agency.txt": _UTC_AGENCY,
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,A,0,0\nS2,B,0,0\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\nR1,1,Line,3\n"
        ),
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R1,ONE,{trip_id},Out\n" for _departure, trip_id in expected),
        "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        + "".join(f"{row}\n" for row in rows),
        "calendar.txt": _ONE_DAY_CALENDAR,
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue(), expected


@given(feed=_descending_pair_feed(), limit=st.integers(min_value=1, max_value=5))
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_limits_keep_the_earliest_departures_not_the_scan_order(
    feed: tuple[bytes, list[tuple[int, str]]], limit: int
) -> None:
    """Both limits keep the EARLIEST rows even when the scan order is the exact
    reverse of the sorted order -- the case a limit applied before the final
    sort gets backwards. Non-vacuous by construction: at least two rows exist.
    """
    zip_bytes, expected = feed
    index = _index_from_zip_bytes(zip_bytes)
    try:
        anchor = datetime(2026, 7, 30, tzinfo=UTC)
        lookahead = timedelta(hours=30)
        trips = index.upcoming_trips("S1", "S2", anchor, lookahead)
        assert [
            (int((trip.departure - anchor).total_seconds()), trip.trip_id)
            for trip in trips
        ] == expected
        assert (
            index.upcoming_trips("S1", "S2", anchor, lookahead, limit)
            == (trips[:limit])
        )
        departures = index.upcoming_departures(["S1"], None, anchor, lookahead)
        assert (
            index.upcoming_departures(["S1"], None, anchor, lookahead, limit)
            == (departures[:limit])
        )
    finally:
        index.close()


def test_zone_transitions_are_per_zone_and_non_empty() -> None:
    """Guard the coupled strategy's transition table against silent rot.

    _zone_and_now draws from it, so a tzdata change or a narrowed calendar
    range that emptied it would quietly stop exercising the straddle case
    rather than fail. The per-zone instants are the reason the table is
    keyed by zone at all: US Pacific and US Eastern spring forward on the
    same DATE three hours apart in UTC.
    """
    assert _DST_ZONES == [
        "America/Los_Angeles",
        "America/New_York",
        "Australia/Sydney",
        "Europe/Berlin",
    ]
    # Two transitions per year over CAL_START..CAL_END, and none where the
    # zone does not observe DST.
    assert [len(_ZONE_TRANSITIONS[tz_name]) for tz_name in _DST_ZONES] == [4, 4, 4, 4]
    assert _ZONE_TRANSITIONS["UTC"] == ()
    assert _ZONE_TRANSITIONS["Asia/Kolkata"] == ()
    assert (
        datetime(2026, 3, 8, 10, tzinfo=UTC) in _ZONE_TRANSITIONS["America/Los_Angeles"]
    )
    assert datetime(2026, 3, 8, 7, tzinfo=UTC) in _ZONE_TRANSITIONS["America/New_York"]
    # Every derived instant is where zoneinfo's own offset changes.
    offsets = {
        (tz_name, transition): (
            (transition - timedelta(minutes=1))
            .astimezone(ZoneInfo(tz_name))
            .utcoffset(),
            transition.astimezone(ZoneInfo(tz_name)).utcoffset(),
        )
        for tz_name in _DST_ZONES
        for transition in _ZONE_TRANSITIONS[tz_name]
    }
    assert all(before != after for before, after in offsets.values())


# --- VehiclePosition.current_status tri-rule oracle --------------------------


def _status_vehicle_message(
    *,
    status_value: int | None,
    has_sequence: bool,
    has_stop_id: bool,
) -> gtfs_realtime_pb2.FeedMessage:
    """One positioned vehicle with the drawn current_status presence lattice."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "v"
    entity.vehicle.position.latitude = 34.05
    entity.vehicle.position.longitude = -118.25
    if status_value is not None:
        entity.vehicle.current_status = status_value
    if has_sequence:
        entity.vehicle.current_stop_sequence = 7
    if has_stop_id:
        entity.vehicle.stop_id = "S0"
    return msg


@pytest.mark.parametrize("has_sequence", [True, False])
@pytest.mark.parametrize("has_stop_id", [True, False])
@settings(max_examples=40, deadline=None)
@given(
    status_value=st.none()
    | st.sampled_from(
        list(gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.values())
    )
)
def test_vehicle_current_status_tri_rule_oracle(
    has_sequence: bool, has_stop_id: bool, status_value: int | None
) -> None:
    """The spec's current_status rule over the WHOLE presence lattice
    (status set or not x sequence set or not x stop_id set or not): it is
    "Ignored if current_stop_sequence is missing" -- a stop_id alone does
    not count -- and with a current_stop_sequence a set status surfaces
    verbatim while an unset one is IN_TRANSIT_TO ("If current_status is
    missing IN_TRANSIT_TO is assumed").
    """
    msg = _status_vehicle_message(
        status_value=status_value,
        has_sequence=has_sequence,
        has_stop_id=has_stop_id,
    )
    [vehicle] = vehicles_from_message(
        msg, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    if not has_sequence:
        expected: VehicleStopStatus | None = None
    elif status_value is not None:
        expected = VehicleStopStatus(
            gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name(status_value)
        )
    else:
        expected = VehicleStopStatus.IN_TRANSIT_TO
    assert vehicle.current_status is expected


# --- unrecognized per-stop schedule_relationship -----------------------------

# Relationship values that are NEITHER SKIPPED nor NO_DATA and are not
# SCHEDULED either: UNSCHEDULED (a real member the propagation generators
# never draw) plus out-of-vocabulary ints standing in for members the spec
# may add later. TripStopUpdate's docstring commits to all of them
# resolving exactly as SCHEDULED.
_UNRECOGNIZED_RELATIONSHIPS = [
    gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.UNSCHEDULED,
    4,
    7,
    99,
    2**31 - 1,
]
_RELATIONSHIP_POOL = [
    gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SCHEDULED,
    gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED,
    gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.NO_DATA,
    *_UNRECOGNIZED_RELATIONSHIPS,
]


def _draw_relationship_stu(
    draw: st.DrawFn, position: int, relationship: int
) -> TripStopUpdate:
    """One stop_sequence-addressed STU at ``position`` with drawn content."""
    delay = draw(st.none() | st.integers(-300, 900))
    arrival = draw(
        st.none() | st.just(_PROP_ANCHOR + timedelta(seconds=_prop_arr_secs(position)))
    )
    departure = draw(
        st.none()
        | st.just(
            _PROP_ANCHOR + timedelta(seconds=_prop_arr_secs(position) + _PROP_DWELL)
        )
    )
    return TripStopUpdate(
        stop_id=f"S{position}",
        stop_sequence=10 * (position + 1),
        relationship=relationship,
        arrival=arrival,
        departure=departure,
        arrival_delay=draw(st.none() | st.integers(-300, 900)),
        departure_delay=delay,
    )


@st.composite
def _unrecognized_relationship_case(
    draw: st.DrawFn,
) -> tuple[TripUpdateEntry, list[TripCall]]:
    """An entry whose STUs span the relationship pool, with at least one
    STU forced to a non-SCHEDULED unrecognized value so no example is
    vacuous.
    """
    n_calls = draw(st.integers(3, 8))
    stop_calls = [
        _trip_call(10 * (i + 1), f"S{i}", *_prop_scheduled(i)) for i in range(n_calls)
    ]
    by_position: dict[int, TripStopUpdate] = {}
    for position in range(n_calls):
        if draw(st.booleans()):
            by_position[position] = _draw_relationship_stu(
                draw, position, draw(st.sampled_from(_RELATIONSHIP_POOL))
            )
    forced = draw(st.integers(0, n_calls - 1))
    by_position[forced] = _draw_relationship_stu(
        draw, forced, draw(st.sampled_from(_UNRECOGNIZED_RELATIONSHIPS))
    )
    entry = TripUpdateEntry(
        stop_updates=tuple(by_position[pos] for pos in sorted(by_position)),
        delay_seconds=draw(st.none() | st.integers(-300, 900)),
        vehicle_id="V1",
    )
    return entry, stop_calls


def _as_scheduled(entry: TripUpdateEntry) -> TripUpdateEntry:
    """The same entry with every unrecognized relationship rewritten to
    SCHEDULED (SKIPPED and NO_DATA, the only two the resolver recognizes,
    are left alone)."""
    recognized = (
        gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED,
        gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.NO_DATA,
    )
    return TripUpdateEntry(
        stop_updates=tuple(
            stu
            if stu.relationship in recognized
            else TripStopUpdate(
                stop_id=stu.stop_id,
                stop_sequence=stu.stop_sequence,
                relationship=gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SCHEDULED,
                arrival=stu.arrival,
                departure=stu.departure,
                arrival_delay=stu.arrival_delay,
                departure_delay=stu.departure_delay,
            )
            for stu in entry.stop_updates
        ),
        delay_seconds=entry.delay_seconds,
        vehicle_id=entry.vehicle_id,
    )


@settings(max_examples=300, deadline=None)
@given(case=_unrecognized_relationship_case())
def test_unrecognized_relationship_resolves_as_scheduled(
    case: tuple[TripUpdateEntry, list[TripCall]],
) -> None:
    """Metamorphic law for TripStopUpdate's documented commitment: any
    per-stop schedule_relationship outside {SKIPPED, NO_DATA} -- including
    UNSCHEDULED and future/out-of-vocabulary values -- resolves EXACTLY as
    SCHEDULED, delay propagation included. The generators behind the
    propagation oracles only ever draw SCHEDULED/SKIPPED/NO_DATA, so this
    documented branch had no coverage at all.
    """
    entry, stop_calls = case
    assert resolve_trip_predictions(entry, stop_calls) == resolve_trip_predictions(
        _as_scheduled(entry), stop_calls
    )


# --- alert scoping ------------------------------------------------------------

# Drawn from a small pool so duplicates across informed entities actually
# occur and the dedup/sort claim is exercised; "" is the producer's "field
# absent" form and must never reach a scope list.
_SCOPE_IDS = ["", "R1", "R2", "S1", "S2", "T1", "T2"]


@settings(max_examples=200, deadline=None)
@given(
    informed=st.lists(
        st.tuples(
            st.sampled_from(_SCOPE_IDS),
            st.sampled_from(_SCOPE_IDS),
            st.sampled_from(_SCOPE_IDS),
        ),
        max_size=5,
    )
)
def test_alert_scope_lists_index_exactly_the_named_ids(
    informed: list[tuple[str, str, str]],
) -> None:
    """Each of route_ids, stop_ids and trip_ids is exactly the sorted,
    distinct, empty-free set of ids the informed entities named, and the
    alert applies to nothing when they name nothing.
    """
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    entity = msg.entity.add()
    entity.id = "a1"
    entity.alert.SetInParent()
    for route_id, stop_id, trip_id in informed:
        target = entity.alert.informed_entity.add()
        target.route_id = route_id
        target.stop_id = stop_id
        if trip_id:  # a trip without one would not name a run
            target.trip.trip_id = trip_id
    [alert] = alerts_from_message(msg)
    expected_routes = sorted({r for r, _, _ in informed if r})
    expected_stops = sorted({s for _, s, _ in informed if s})
    expected_trips = sorted({t for _, _, t in informed if t})
    assert alert.route_ids == tuple(expected_routes)
    assert alert.stop_ids == tuple(expected_stops)
    assert alert.trip_ids == tuple(expected_trips)
    for scope in (alert.route_ids, alert.stop_ids, alert.trip_ids):
        assert scope == tuple(sorted(set(scope)))
        assert "" not in scope
    if not any(value for triple in informed for value in triple):
        assert not alert.applies_to(route_id="R", stop_id="S", trip_id="T")


@given(
    languages=st.lists(st.sampled_from(["de", "en", "fr"]), max_size=3),
)
def test_first_translation_without_text_entries_is_none(
    languages: list[str],
) -> None:
    """An empty ``translation`` list (and a message with no such field at
    all) reads as "no text" rather than raising or inventing an empty
    string -- the branch the en-else-first property never reaches because
    it always adds at least one entry.
    """
    translated = gtfs_realtime_pb2.TranslatedString()
    assert _first_translation(translated) is None
    assert _first_translation(gtfs_realtime_pb2.FeedHeader()) is None
    for language in languages:
        entry = translated.translation.add()
        entry.text = ""
        entry.language = language
    # A translation without text is no text.
    assert _first_translation(translated) is None


# --- trip_updates_from_message laws ------------------------------------------

_TU_RELATIONSHIPS = [
    gtfs_realtime_pb2.TripDescriptor.SCHEDULED,
    gtfs_realtime_pb2.TripDescriptor.ADDED,
    gtfs_realtime_pb2.TripDescriptor.UNSCHEDULED,
    gtfs_realtime_pb2.TripDescriptor.CANCELED,
]


def _draw_tu_entity_specs(
    draw: st.DrawFn, *, distinct_keys: bool
) -> list[dict[str, object]]:
    """Draw TripUpdate entity specs over a two-id, few-date identity space.

    ``distinct_keys`` gives every entity its own service day, so the
    TripUpdateKeys are pairwise distinct by construction (what the
    order-independence law needs); otherwise dates collide and duplicate
    identities -- the documented last-wins exception -- occur.
    """
    count = draw(st.integers(1, 5))
    return [
        {
            "trip_id": draw(st.sampled_from(["T0", "T1"])),
            "start_date": (
                f"2026080{index + 1}"
                if distinct_keys
                else draw(st.sampled_from(["", "20260801", "20260802"]))
            ),
            "relationship": draw(st.sampled_from(_TU_RELATIONSHIPS)),
            "delay": draw(st.none() | st.integers(-300, 900)),
            "stops": draw(st.lists(st.sampled_from(["S0", "S1", "S2"]), max_size=3)),
        }
        for index in range(count)
    ]


def _tu_message(specs: list[dict[str, object]]) -> gtfs_realtime_pb2.FeedMessage:
    """Encode entity specs in list order."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    for index, spec in enumerate(specs):
        entity = msg.entity.add()
        entity.id = f"tu{index}"
        trip = entity.trip_update.trip
        trip.trip_id = spec["trip_id"]  # type: ignore[assignment]
        if spec["start_date"]:
            trip.start_date = spec["start_date"]  # type: ignore[assignment]
        trip.schedule_relationship = spec["relationship"]  # type: ignore[assignment]
        if spec["delay"] is not None:
            entity.trip_update.delay = spec["delay"]  # type: ignore[assignment]
        for stop_id in spec["stops"]:  # type: ignore[attr-defined]
            stu = entity.trip_update.stop_time_update.add()
            stu.stop_id = stop_id
            stu.departure.delay = 60
    return msg


@settings(max_examples=200, deadline=None)
@given(data=st.data())
def test_trip_updates_cancellation_wins_as_an_invariant(data: st.DataObject) -> None:
    """Cancellation-wins stated as an invariant of ANY message rather than
    one hand-built message in two orderings: ``canceled_trips`` and
    ``trips`` are disjoint, and no added stop time belongs to a trip id
    that any cancellation in the message named.

    Note the scope: this is the PER-MESSAGE law. An identity delayed in
    one feed and canceled in another is reconciled only at the merge
    layer, which the multi-RT aggregation property covers.
    """
    specs = _draw_tu_entity_specs(data.draw, distinct_keys=False)
    updates = trip_updates_from_message(_tu_message(specs))
    assert updates.canceled_trips.isdisjoint(set(updates.trips))
    canceled_ids = {trip_id for trip_id, _, _ in updates.canceled_trips}
    assert all(trip.trip_id not in canceled_ids for trip in updates.realtime_trips)
    # Exactness, so the law cannot pass on an empty parse: every drawn
    # cancellation key is present, and every uncanceled non-ADDED entity
    # keeps its entry.
    expected_canceled = {
        (spec["trip_id"], _trip_start_date_of(spec), None)
        for spec in specs
        if spec["relationship"] == gtfs_realtime_pb2.TripDescriptor.CANCELED
    }
    assert updates.canceled_trips == expected_canceled
    expected_trips = {
        (spec["trip_id"], _trip_start_date_of(spec), None)
        for spec in specs
        if spec["relationship"]
        not in (
            gtfs_realtime_pb2.TripDescriptor.CANCELED,
            gtfs_realtime_pb2.TripDescriptor.ADDED,
        )
    }
    assert set(updates.trips) == expected_trips - expected_canceled


def _trip_start_date_of(spec: dict[str, object]) -> date | None:
    cell: str = spec["start_date"]  # type: ignore[assignment]
    return date.fromisoformat(cell) if cell else None


@settings(max_examples=200, deadline=None)
@given(data=st.data())
def test_trip_updates_parse_is_entity_order_independent(data: st.DataObject) -> None:
    """For a message whose TripUpdateKeys are pairwise distinct, parsing is
    invariant under shuffling the entity list (``realtime_trips`` modulo
    order, since they are a list).

    This documents where order DOES matter as the single intentional
    exception -- duplicate keys resolve last-wins -- instead of leaving it
    folklore. ADDED-vs-cancellation interactions are included: added rows
    are dropped on a bare trip-id match, which a per-entity (rather than
    post-pass) implementation would resolve order-dependently.
    """
    specs = _draw_tu_entity_specs(data.draw, distinct_keys=True)
    order = data.draw(st.permutations(range(len(specs))))
    baseline = trip_updates_from_message(_tu_message(specs))
    shuffled = trip_updates_from_message(_tu_message([specs[i] for i in order]))
    assert shuffled.trips == baseline.trips
    assert shuffled.canceled_trips == baseline.canceled_trips
    # An extra trip is its trip_id, the last sent: of extras sharing one id
    # (on different days) which survives is order -- the documented
    # last-wins exception -- so only the ids are order-free.
    assert {trip.trip_id for trip in shuffled.realtime_trips} == {
        trip.trip_id for trip in baseline.realtime_trips
    }
    sent = [
        spec["trip_id"]
        for spec in specs
        if spec["relationship"] == gtfs_realtime_pb2.TripDescriptor.ADDED
    ]
    assert sorted(
        (t for t in shuffled.realtime_trips if sent.count(t.trip_id) == 1), key=repr
    ) == sorted(
        (t for t in baseline.realtime_trips if sent.count(t.trip_id) == 1), key=repr
    )


# HTTP token characters only, so one name strategy is legal as a header name
# AND awkward as a query-parameter name (&, %, + and # all need encoding).
_RT_NAME_ALPHABET = "abXY09" + "!#$%&'*+-.^_`|~"
# Legal header-value bytes (latin-1, no CTL) that also need URL encoding in a
# query string. Edge whitespace is trimmed away by the composite: an HTTP
# parser strips optional whitespace around a header value, which is transport
# semantics rather than key placement.
_RT_KEY_ALPHABET = "ab09" + " \t&=?#%/+:;ü"


@st.composite
def _rt_key_value(draw: st.DrawFn) -> str:
    """An awkward-but-legal API key, including the empty string."""
    return draw(st.text(alphabet=_RT_KEY_ALPHABET, min_size=0, max_size=8)).strip(" \t")


_RT_KEY_NAME = st.one_of(
    st.just(""),
    st.sampled_from(["X-Api-Key", "api_key", "a%b&c", "k+1"]),
    st.text(alphabet=_RT_NAME_ALPHABET, min_size=1, max_size=6),
)


@dataclass(frozen=True)
class _RtAuthCase:
    """One drawn configuration of the fetch_feed_message auth knobs."""

    auth_type: int | None
    api_key_name: str
    api_key: str | None
    headers: dict[str, str]
    collide_name: str | None


@dataclass(frozen=True)
class _RtAuthWire:
    """What the producer actually saw, with and without the auth knobs."""

    query: dict[str, str]
    headers: dict[str, str]
    baseline_query: dict[str, str]
    baseline_headers: dict[str, str]


@st.composite
def _rt_auth_case(draw: st.DrawFn) -> _RtAuthCase:
    """Draw the auth knobs plus caller headers that may collide by name.

    Caller header values are derived from their index rather than drawn, so
    they can never coincide with the drawn key -- "the key is nowhere in the
    headers" then means what it says.
    """
    auth_type = draw(st.sampled_from([1, 2]) | st.sampled_from([None, 0, 3, -1, 1024]))
    api_key_name = draw(_RT_KEY_NAME)
    api_key = draw(st.none() | _rt_key_value())
    # Non-colliding caller headers, drawn as a size-explicit set of names
    # that differ from api_key_name case-insensitively.
    extra_names = draw(
        st.lists(
            st.text(alphabet="cdefgh", min_size=1, max_size=4),
            min_size=0,
            max_size=3,
            unique_by=str.lower,
        )
    )
    headers = {
        name: f"caller-{index}"
        for index, name in enumerate(extra_names)
        if name.lower() != api_key_name.lower()
    }
    collide_name: str | None = None
    if api_key_name and draw(st.booleans()):
        # A same-named caller header, either exactly or differing only in
        # case: HTTP header names are case-insensitive, so both are "the
        # same header" to a producer.
        collide_name = draw(st.sampled_from([api_key_name, api_key_name.swapcase()]))
        headers[collide_name] = "caller-collision"
    return _RtAuthCase(
        auth_type=auth_type,
        api_key_name=api_key_name,
        api_key=api_key,
        headers=headers,
        collide_name=collide_name,
    )


def _run_rt_auth_probe(case: _RtAuthCase) -> _RtAuthWire:
    """Fetch once with the drawn knobs and once with auth dropped entirely.

    Both fetches share one session against one server, so every header
    aiohttp adds itself is identical between them and "identical to the
    no-auth request" can be asserted as plain dict equality.
    """

    async def scenario() -> _RtAuthWire:
        api = MockApi()
        await api.start()
        try:
            for _ in range(2):
                api.get("/rt", body=_VALID_RT_BYTES, content_type="application/x-pb")
            async with aiohttp.ClientSession() as session:
                await fetch_feed_message(
                    session,
                    api.url("/rt"),
                    auth_type=case.auth_type,
                    api_key_name=case.api_key_name,
                    api_key=case.api_key,
                    headers=case.headers,
                )
                await fetch_feed_message(session, api.url("/rt"), headers=case.headers)
            authed, baseline = api.requests[0], api.requests[1]
            return _RtAuthWire(
                query=authed.query,
                headers=authed.headers,
                baseline_query=baseline.query,
                baseline_headers=baseline.headers,
            )
        finally:
            await api.stop()

    return asyncio.run(scenario())


def _rt_header_variants(headers: dict[str, str], name: str) -> list[tuple[str, str]]:
    """Recorded header entries matching ``name`` case-insensitively."""
    return [
        (key, value) for key, value in headers.items() if key.lower() == name.lower()
    ]


@given(case=_rt_auth_case())
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_rt_auth_knob_placement(case: _RtAuthCase) -> None:
    """The auth knobs place the key EXACTLY where the catalog says.

    auth_type 1 puts the key in the query string under api_key_name and
    never in a header; auth_type 2 puts it in that header and never in the
    query string, overriding a same-named caller header (case-insensitively
    -- a producer sees one header, and it carries the explicit key). Any
    other combination -- no key, a blank name, an auth_type outside {1, 2}
    -- sends byte-for-byte what a no-auth fetch sends. Caller headers that
    do not collide always arrive untouched.

    A misplaced key reaches the user only as an authentication failure from
    a remote producer, with nothing locally to point at.
    """
    wire = _run_rt_auth_probe(case)
    applies = (
        case.api_key is not None
        and bool(case.api_key_name)
        and case.auth_type in (1, 2)
    )
    event(f"applies={applies} type={case.auth_type} collide={case.collide_name}")
    for name, value in case.headers.items():
        if name == case.collide_name:
            continue
        assert wire.headers[name] == value
        assert wire.baseline_headers[name] == value
    if not applies:
        assert wire.query == wire.baseline_query
        assert wire.headers == wire.baseline_headers
        return
    if case.auth_type == 1:
        assert wire.query == {case.api_key_name: case.api_key}
        assert case.api_key not in wire.headers.values()
        # Query auth leaves a same-named caller HEADER alone: it is a
        # different namespace, so there is nothing to override there.
        if case.collide_name is not None:
            assert wire.headers[case.collide_name] == "caller-collision"
        return
    assert wire.query == {}
    assert _rt_header_variants(wire.headers, case.api_key_name) == [
        (case.api_key_name, case.api_key)
    ]


def test_json_values_that_are_no_id_or_text_are_dropped() -> None:
    """A boolean, object, array or non-finite number is no GBFS id, and
    no localized text: ``false`` never becomes ``"False"``, nor ``NaN``
    ``"nan"`` (json.loads accepts it). JSON has one number type, so ``7.0``
    is the id ``"7"``, as ``7`` is. A vehicle whose ``station_id`` is
    ``false`` and that has no position is no vehicle; discovery skips an
    entry whose url is not a string."""
    assert [_record_id(v) for v in ("v1", 7, 7.0, 7.5)] == ["v1", "7", "7", "7.5"]
    assert {
        _record_id(v) for v in (False, True, {}, [], None, "", math.nan, math.inf)
    } == {None}
    assert _record_id(2.0**53) == str(2**53)
    assert _record_id(2.0**53 + 2) is None  # past exact: digits invented
    for empty in ("", [{"text": "", "language": "en"}], [{"text": False}]):
        assert _localized(empty) is None
    # An unusable preferred entry yields to a usable one.
    assert _localized([{"text": 42, "language": "en"}, {"text": "Foo"}]) == "Foo"
    rows = [
        {"vehicle_id": "a", "station_id": False},
        {"vehicle_id": False, "lat": 1.0, "lon": 2.0},
        {"vehicle_id": "b", "station_id": 7.0, "lat": True, "lon": 2.0},
    ]
    vehicles = asyncio.run(
        _gbfs_handle({"vehicle_status": {"vehicles": rows}}).get_vehicles()
    )
    assert [(v.id, v.station_id, v.latitude, v.longitude) for v in vehicles] == [
        ("b", "7", None, None)
    ]
    assert _endpoints_from_discovery(
        {
            "data": {
                "feeds": [
                    {"name": "vehicle_status", "url": True},
                    {"name": "free_bike_status", "url": "https://e.com/f.json"},
                ]
            }
        }
    ) == {"free_bike_status": "https://e.com/f.json"}
