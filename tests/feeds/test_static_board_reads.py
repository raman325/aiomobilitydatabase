"""A static board reads its calls once per query window, never once per day.

The board's window covers some service days; each day's calls used to be
read by a query of their own: a board over D dates of a feed running a
service per date read D times D calls. Now the stored calls are read once
per run of meeting windows and the frequency templates once, each row
placed on its days in Python; and each read seeks the calls at the stop by
the services running on its days (every call carries its trip's service),
so a short board never reads another date's. Counted in SQLite's own work
(:func:`sql_ops_taken`), which no clock flake moves.
"""

from __future__ import annotations

import contextlib
import gc
import re
import sqlite3
import tracemalloc
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any
from unittest import mock

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds import static_index
from aiomobilitydatabase.feeds.static_index import ScheduledDeparture, StaticIndex

from tests.feeds._steps import sql_ops_taken, steps_taken
from tests.feeds.test_gtfs_schedule_conformance import _feed
from tests.feeds.test_properties import _build_index_from_files
from tests.feeds.test_time_window_properties import (
    _NEAR_RUN,
    _SETTINGS,
    _STARTS,
    _anchor,
    _build,
    _feed_variant,
    _near_run_start,
    _stop_choices,
)

_FIRST = date(2026, 1, 5)
_DATES = 160
_HEADER = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
_FIRST_MIDNIGHT = datetime.combine(_FIRST, datetime.min.time(), UTC)


def _a_service_per_date(dates: int = _DATES) -> StaticIndex:
    """Service V{j} runs on date j alone (calendar_dates only), with a plain
    trip P{j} (A 08:00, B 08:10) and a frequency trip F{j} repeated hourly
    from 08:00 to 152:00, its runs reaching six days past their own.

    Each date's day-independent reads (the feed's reach, the trips'
    repetitions) are made once beforehand, by a board at B.
    """
    days = [_FIRST + timedelta(days=j) for j in range(dates)]
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\n",
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"R,V{j},P{j},H\nR,V{j},F{j},H\n" for j in range(dates)),
            stop_times=_HEADER
            + "".join(
                f"P{j},08:00:00,08:00:00,A,1\nP{j},08:10:00,08:10:00,B,2\n"
                f"F{j},00:00:00,00:00:00,A,1\nF{j},00:10:00,00:10:00,B,2\n"
                for j in range(dates)
            ),
            frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
            + "".join(f"F{j},08:00:00,152:00:00,3600,1\n" for j in range(dates)),
            calendar_dates="service_id,date,exception_type\n"
            + "".join(f"V{j},{day:%Y%m%d},1\n" for j, day in enumerate(days)),
        )
    )
    index.upcoming_departures(["B"], None, _MIDDLE, timedelta(hours=1))
    return index


_MIDDLE = datetime.combine(
    _FIRST + timedelta(days=_DATES // 2), datetime.min.time(), UTC
)
# (start, lookahead, rows): every date's runs -- its plain trip's and its
# frequency trip's 144, less those past the window's end -- or one day's,
# which seven days' runs reach.
_WINDOWS = {
    "every date": (
        _FIRST_MIDNIGHT,
        timedelta(days=_DATES + 4),
        23_162,
    ),
    "one day": (_MIDDLE, timedelta(days=1), 151),
}
# SQLite ops per date: the stop's calls read once, with room to spare.
# Each budget fails when the calls were read once per day the window
# covers: every date's board took 601,700 ops (3,761 a date), its
# journeys 2,041,000 (12,756); one day's board 20,100 (126), its journeys
# 79,900 (499).
_BUDGETS = {
    ("every date", "board"): 160,
    ("every date", "journeys"): 400,
    ("one day", "board"): 50,
    ("one day", "journeys"): 80,
}


@pytest.mark.parametrize("window", list(_WINDOWS))
def test_a_board_reads_its_stop_s_calls_once(window: str) -> None:
    """A board over every date, or over one day of a feed with as many
    dates: its reads grow with the stop's calls, not with them times the
    days its window covers."""
    start, lookahead, expected = _WINDOWS[window]
    index = _a_service_per_date()
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_departures(["A"], None, start, lookahead),
            budget=_BUDGETS[window, "board"] * _DATES,
        )
    finally:
        index.close()
    assert len(rows) == expected


@pytest.mark.parametrize("window", list(_WINDOWS))
def test_a_journey_board_reads_its_pair_s_journeys_once(window: str) -> None:
    """As a board, so the pair's journeys; and each day's first and last
    come from every service's first and last, read once for the pair --
    counted over every date, read already by an earlier board for one
    day's, as a polled board finds them."""
    start, lookahead, expected = _WINDOWS[window]
    index = _a_service_per_date()
    if window == "one day":
        earlier = _MIDDLE - timedelta(days=30, hours=-8)
        assert index.upcoming_trips("A", "B", earlier, timedelta(hours=1))
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_trips("A", "B", start, lookahead),
            budget=_BUDGETS[window, "journeys"] * _DATES,
        )
    finally:
        index.close()
    assert len(rows) == expected
    days = {row.service_date for row in rows}
    assert sum(row.is_first for row in rows) <= len(days)


# A short board's SQLite ops: the services running on its days are sought
# at the stop, by stop and service, however many other dates' services
# call there. Each budget fails when the stop's calls are read for every
# service, then narrowed to the day's.
_ONE_DAY_BUDGETS = {"board": 2_000, "journeys": 5_000}


@pytest.mark.parametrize("dates", [_DATES, 4 * _DATES])
def test_a_one_day_board_reads_its_day_s_services_alone(dates: int) -> None:
    """A day's board costs the same over 160 dates as over 640."""
    index = _a_service_per_date(dates)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_departures(["A"], None, _MIDDLE, timedelta(days=1)),
            budget=_ONE_DAY_BUDGETS["board"],
        )
    finally:
        index.close()
    assert len(rows) == _WINDOWS["one day"][2]


@pytest.mark.parametrize("dates", [_DATES, 4 * _DATES])
def test_a_one_day_journey_board_reads_its_day_s_services_alone(dates: int) -> None:
    """So a day's journeys, the pair's first and last read for the first
    time among them: of the services running that day alone."""
    index = _a_service_per_date(dates)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_trips("A", "B", _MIDDLE, timedelta(days=1)),
            budget=_ONE_DAY_BUDGETS["journeys"],
        )
    finally:
        index.close()
    assert len(rows) == _WINDOWS["one day"][2]
    assert sum(row.is_first for row in rows) <= len({row.service_date for row in rows})


def _a_calendar_row_per_date(dates: int) -> StaticIndex:
    """Service V{j} runs on date j alone, by its calendar.txt row, with a
    plain trip P{j} (A 08:00, B 08:10); warmed as _a_service_per_date is."""
    days = [_FIRST + timedelta(days=j) for j in range(dates)]
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\n",
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"R,V{j},P{j},H\n" for j in range(dates)),
            stop_times=_HEADER
            + "".join(
                f"P{j},08:00:00,08:00:00,A,1\nP{j},08:10:00,08:10:00,B,2\n"
                for j in range(dates)
            ),
            calendar="service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\n"
            + "".join(
                f"V{j},1,1,1,1,1,1,1,{day:%Y%m%d},{day:%Y%m%d}\n"
                for j, day in enumerate(days)
            ),
        )
    )
    index.upcoming_departures(["B"], None, _MIDDLE, timedelta(hours=1))
    return index


@pytest.mark.parametrize("dates", [_DATES, 4 * _DATES])
def test_a_board_reads_the_calendar_once(dates: int) -> None:
    """A board over every date of a calendar.txt row per date reads the
    rows once for its days, not once a day: its ops per date stay flat
    however many dates (and rows) there are."""
    index = _a_calendar_row_per_date(dates)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_departures(
                ["A"], None, _FIRST_MIDNIGHT, timedelta(days=dates + 2)
            ),
            budget=150 * dates,
        )
    finally:
        index.close()
    assert len(rows) == dates


def _in_board_order(rows: list[Any]) -> list[Any]:
    """Return board rows in the boards' total order (see upcoming_departures
    and upcoming_trips)."""
    return sorted(
        rows,
        key=lambda row: (
            (row.departure, row.trip_id, row.stop_id, row.stop_sequence)
            if isinstance(row, ScheduledDeparture)
            else (row.departure, row.trip_id, row.arrival, row.origin_stop_sequence)
        ),
    )


@contextlib.contextmanager
def _plans(by_service: bool | None, sought: int, calls: int) -> Iterator[None]:
    """Read by the plans given: seeking by service or scanning by stop
    (None: whichever costs less), sought first and last for days running up
    to ``sought`` services, read whole for services with up to ``calls``
    calls each."""
    with contextlib.ExitStack() as stack:
        if by_service is not None:
            stack.enter_context(
                mock.patch.object(
                    StaticIndex, "_seeks_by_service", lambda *_: by_service
                )
            )
        stack.enter_context(mock.patch.object(static_index, "_SERVICES_SOUGHT", sought))
        stack.enter_context(
            mock.patch.object(static_index, "_CALLS_PER_SOUGHT_SERVICE", calls)
        )
        yield


@settings(_SETTINGS, max_examples=150)
@given(
    zip_bytes=_feed_variant(),
    start=_STARTS,
    near=_NEAR_RUN,
    hours=st.sampled_from([1, 2, 24, 30, 24 * 9, 24 * 40]),
    grace=st.sampled_from([0, 1, 26]),
    stop_picks=st.lists(st.integers(0, 10), min_size=1, max_size=3),
    skipping=st.booleans(),
    by_service=st.sampled_from([None, True, False]),
    sought=st.sampled_from([0, 1, 64]),
    calls=st.sampled_from([0, 2, 10**9]),
)
def test_a_window_answers_as_its_days_read_one_by_one(
    *,
    zip_bytes: bytes,
    start: datetime,
    near: tuple[date, int] | None,
    hours: int,
    grace: int,
    stop_picks: list[int],
    skipping: bool,
    by_service: bool | None,
    sought: int,
    calls: int,
) -> None:
    """Read once for the window, a board and a journey board answer what
    reading each of their days alone answers, by whichever plans read them:
    the same rows, first and last of day included -- across DST in New
    York, Sydney and Troll, frequency trips and skipped repetitions too.
    (In the order of whichever plan read them: compared in the boards'
    total order.)"""
    index = _build(zip_bytes)
    try:
        trip_id, (origin, *rest) = _anchor(index)
        start, _ = _near_run_start(index, start, near)
        stops = sorted({*_stop_choices(index, stop_picks), origin})
        days = list(
            index._service_day_windows(
                start, timedelta(hours=hours), timedelta(hours=grace)
            )
        )
        # The anchor trip repeats from 06:00 in a frequencies variant: its
        # 06:00 and 07:00 repetitions skipped on every day.
        skip = (
            {(trip_id, day.service_date): [(21_600, 25_200)] for day in days}
            if skipping
            else None
        )
        board = {"stop_ids": stops, "route_ids": None, "headsigns": None, "skip": skip}
        departures = _in_board_order(index._departures_in(days, **board))
        event(f"departures: {min(len(departures), 2)}+")
        event(f"repetitions: {any(row.start_secs is not None for row in departures)}")
        with _plans(by_service, sought, calls):
            assert _in_board_order(index._departures_in(days, **board)) == departures
            assert (
                _in_board_order(
                    [
                        row
                        for day in days
                        for row in index._departures_in([day], **board)
                    ]
                )
                == departures
            )
        for destination in rest or [origin]:
            pair = {"origin_stop_id": origin, "destination_stop_id": destination}
            index._pair_journeys.clear()
            index._pair_services = 0
            journeys = _in_board_order(index._trips_in(days, skip=skip, **pair))
            event(f"journeys: {min(len(journeys), 2)}+")
            with _plans(by_service, sought, calls):
                index._pair_journeys.clear()
                index._pair_services = 0
                assert (
                    _in_board_order(index._trips_in(days, skip=skip, **pair))
                    == journeys
                )
                index._pair_journeys.clear()
                index._pair_services = 0
                assert (
                    _in_board_order(
                        [
                            row
                            for day in days
                            for row in index._trips_in([day], skip=skip, **pair)
                        ]
                    )
                    == journeys
                )
    finally:
        index.close()


def _daily(stop_times: str) -> StaticIndex:
    """Daily service S (2026) running ``stop_times``' trips, each of route R."""
    trips = sorted({line.split(",")[0] for line in stop_times.splitlines()})
    return _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\n"
            + "".join(f"{stop},{stop},0,0\n" for stop in "ABC"),
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"R,S,{trip},H\n" for trip in trips),
            stop_times=_HEADER + stop_times,
            calendar="service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260101,20261231\n",
        )
    )


def test_a_window_over_days_keeps_both_its_ends() -> None:
    """Read once for several days, a window still holds a departure at its
    very start and one at its very end, on every day between."""
    index = _daily("T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n")
    start = datetime(2026, 6, 2, 8, tzinfo=UTC)
    try:
        departures = index.upcoming_departures(["A"], None, start, timedelta(days=2))
        journeys = index.upcoming_trips("A", "B", start, timedelta(days=2))
    finally:
        index.close()
    days = [date(2026, 6, day) for day in (2, 3, 4)]
    assert [row.service_date for row in departures] == days
    assert [row.service_date for row in journeys] == days


def test_each_pair_s_first_and_last_are_its_own() -> None:
    """Two pairs from one origin, their journeys' first and last of day
    told apart: U reaches C first and B last, T the other way round."""
    index = _daily(
        "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n"
        "U,09:00:00,09:00:00,A,1\nU,09:10:00,09:10:00,B,2\n"
        "U,09:20:00,09:20:00,C,3\nV,07:00:00,07:00:00,A,1\n"
        "V,07:10:00,07:10:00,C,2\n"
    )
    start = datetime(2026, 6, 2, tzinfo=UTC)
    try:
        flags = {
            destination: [
                (row.trip_id, row.is_first, row.is_last)
                for row in index.upcoming_trips(
                    "A", destination, start, timedelta(hours=23)
                )
            ]
            for destination in "BC"
        }
    finally:
        index.close()
    assert flags == {
        "B": [("T", True, False), ("U", False, True)],
        "C": [("V", True, False), ("U", False, True)],
    }


def test_a_day_s_first_and_last_count_every_service_running() -> None:
    """Each service's first and last journey is read the first time a
    board asks about it: a day running a service no earlier board did
    still takes its first and last from every service running -- and a
    later day from its own services alone, not every one read so far."""
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\n",
            trips="route_id,service_id,trip_id,trip_headsign\nR,S,T,H\nR,W,U,H\n",
            stop_times=_HEADER + "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n"
            "U,07:00:00,07:00:00,A,1\nU,07:10:00,07:10:00,B,2\n"
            "U,09:00:00,09:00:00,A,3\nU,09:10:00,09:10:00,B,4\n",
            calendar="service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260101,20261231\n"
            "W,0,0,1,0,0,0,0,20260101,20261231\n",
        )
    )

    def flags(day: int) -> list[tuple[str, int, bool, bool]]:
        start = datetime(2026, 6, day, 8, tzinfo=UTC)
        return [
            (row.trip_id, row.origin_stop_sequence, row.is_first, row.is_last)
            for row in index.upcoming_trips("A", "B", start, timedelta(minutes=1))
        ]

    try:
        # Tuesday runs S alone; Wednesday W too, whose U leaves first and last.
        assert flags(2) == [("T", 1, True, True)]
        assert flags(3) == [("T", 1, False, False)]
        assert flags(9) == [("T", 1, True, True)]
    finally:
        index.close()


@pytest.mark.parametrize("sought", [0, 64])
def test_a_day_s_first_and_last_count_its_repetitions(
    monkeypatch: pytest.MonkeyPatch, sought: int
) -> None:
    """A frequency trip's repetitions count for the day's first and last
    whichever way they are found: its services each sought, or the day
    read in time order (a day running more services than are sought)."""
    monkeypatch.setattr(static_index, "_SERVICES_SOUGHT", sought)
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\n",
            trips="route_id,service_id,trip_id,trip_headsign\nR,S,T,H\nR,S,F,H\n",
            stop_times=_HEADER + "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n"
            "F,00:00:00,00:00:00,A,1\nF,00:10:00,00:10:00,B,2\n",
            frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
            "F,06:00:00,07:00:00,3600,1\n",
        )
    )
    try:
        flags = [
            (row.trip_id, row.is_first, row.is_last)
            for row in index.upcoming_trips(
                "A", "B", datetime(2026, 6, 2, 7, 30, tzinfo=UTC), timedelta(hours=1)
            )
        ]
    finally:
        index.close()
    assert flags == [("T", False, True)]


def test_an_index_remembers_the_pairs_latest_asked_about(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each pair's first and last are kept for the boards that poll it, up
    to the services an index remembers: the pair least recently asked about
    is let go past them -- a pair asked about again is the latest, however
    long ago it was first -- and read again, the same, when asked for once
    more."""
    monkeypatch.setattr(static_index, "_PAIR_SERVICES_REMEMBERED", 2)
    index = _daily(
        "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\nT,08:20:00,08:20:00,C,3\n"
    )
    start = datetime(2026, 6, 2, tzinfo=UTC)

    def flags(origin: str, destination: str) -> list[tuple[str, bool, bool]]:
        return [
            (row.trip_id, row.is_first, row.is_last)
            for row in index.upcoming_trips(
                origin, destination, start, timedelta(hours=23)
            )
        ]

    try:
        first = flags("A", "B")
        assert flags("A", "C") == first == [("T", True, True)]
        assert flags("A", "B") == first
        assert flags("B", "C") == first
        assert list(index._pair_journeys) == [("A", "B"), ("B", "C")]
        assert flags("A", "C") == first
        assert list(index._pair_journeys) == [("B", "C"), ("A", "C")]
        monkeypatch.setattr(static_index, "_PAIR_SERVICES_REMEMBERED", 0)
        assert flags("A", "B") == first
        assert not index._pair_journeys
    finally:
        index.close()


_DAY = date(2026, 6, 3)
_DAY_START = datetime.combine(_DAY, datetime.min.time(), UTC)


def _clock(secs: int) -> str:
    hours, rest = divmod(secs, 3600)
    return f"{hours:02d}:{rest // 60:02d}:{rest % 60:02d}"


def _many_trips(trips: int, stops: int, every: int, *, shape: str) -> StaticIndex:
    """Trips T{i} along stops S0..S{stops-1}, a minute apart, T{i} leaving
    S0 at 04:00 and ``every`` seconds times i; each running on _DAY alone
    (calendar_dates only), by a service of its own (V{i}) when ``shape``
    is "a service a trip", else all by one (V).

    Warmed as _a_service_per_date is, by a board at a stop no trip calls at.
    """
    per_trip = shape == "a service a trip"
    services = [f"V{i}" if per_trip else "V" for i in range(trips)]
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\n"
            + "".join(f"S{k},S{k},0,0\n" for k in range(stops + 1)),
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"R,{service},T{i},H\n" for i, service in enumerate(services)),
            stop_times=_HEADER
            + "".join(
                f"T{i},{clock},{clock},S{k},{k + 1}\n"
                for i in range(trips)
                for k in range(stops)
                for clock in [_clock(4 * 3600 + every * i + 60 * k)]
            ),
            calendar_dates="service_id,date,exception_type\n"
            + "".join(f"{service},{_DAY:%Y%m%d},1\n" for service in set(services)),
        )
    )
    index.upcoming_departures([f"S{stops}"], None, _DAY_START, timedelta(hours=1))
    return index


_SHAPES = ["a service a trip", "a service a day"]
# A board at 30 stops over an hour of 600 trips: 915 departures. A feed
# with a service a trip used to seek each stop's calls of each of the 600
# services, 18,000 seeks: 266,800 SQLite ops. Now its stops' calls in the
# hour are scanned instead: 33,300, about what a feed with one service for
# every trip reads (26,200).
_MANY_STOPS_OPS = 60_000


@pytest.mark.parametrize("shape", _SHAPES)
def test_a_board_at_many_stops_reads_the_cheaper_way(shape: str) -> None:
    """A board's reads cost about as much whether its day's trips run by a
    service each or all by one: never the stops times the services."""
    index = _many_trips(600, 30, 120, shape=shape)
    stops = [f"S{k}" for k in range(30)]
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_departures(
                stops, None, _DAY_START + timedelta(hours=8), timedelta(hours=1)
            ),
            budget=_MANY_STOPS_OPS,
        )
    finally:
        index.close()
    assert len(rows) == 915


# A short board at one stop of 2,000 trips, each running by a service of
# its own. The library's steps used to grow with the day's services, seven
# a service as it read the day's calendar and mapped each service to its
# days: 37,600. Now its Python passes over the services it reads, not every
# one running: 4,000, as with one service for every trip (3,800); mapping
# every service running to its days would take 7,800.
_MANY_SERVICES_STEPS = 6_000


@pytest.mark.parametrize("shape", _SHAPES)
def test_a_board_maps_its_day_s_services_once(shape: str) -> None:
    """The board's Python work over its day's services: once a service."""
    index = _many_trips(2_000, 2, 30, shape=shape)
    try:
        rows, _steps = steps_taken(
            lambda: index.upcoming_departures(
                ["S0"], None, _DAY_START + timedelta(hours=8), timedelta(minutes=15)
            ),
            budget=_MANY_SERVICES_STEPS,
        )
    finally:
        index.close()
    assert len(rows) == 31


# A pair's first journey board, cold: 600 trips a day, each from S0 to S1.
# Every journey of the day used to be read for each service's first and
# last: 23,000 SQLite ops by a service a day, 44,600 by a service a trip.
# Now a day's few services are each sought for theirs (3,400), and a day's
# many have its first and last read in time order (11,200).
_COLD_JOURNEYS_OPS = 15_000


@pytest.mark.parametrize("shape", _SHAPES)
def test_a_pair_s_first_board_reads_its_day_s_ends_alone(shape: str) -> None:
    """The first board of a pair reads its window's journeys and its days'
    first and last, not every journey of its days."""
    index = _many_trips(600, 2, 120, shape=shape)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_trips(
                "S0", "S1", _DAY_START + timedelta(hours=8), timedelta(hours=1)
            ),
            budget=_COLD_JOURNEYS_OPS,
        )
    finally:
        index.close()
    assert len(rows) == 31
    assert not any(row.is_first or row.is_last for row in rows)


# The memory an index keeps for 45 pairs' boards, of a day with a service
# a trip, 400 of them: each pair used to remember every service running,
# 5.2 MB over all. Now it remembers none (29 kB is the boards' own): a day
# with that many has its first and last read in time order, each board.
_PAIRS_MEMORY = 200_000


def test_a_day_with_a_service_a_trip_leaves_no_pair_memory() -> None:
    """Polling many pairs of a feed with a service a trip keeps no service
    per pair."""
    index = _many_trips(400, 10, 120, shape="a service a trip")
    start = _DAY_START + timedelta(hours=8)
    pairs = [(f"S{a}", f"S{b}") for a in range(10) for b in range(a + 1, 10)]
    try:
        index.upcoming_trips("S9", "S0", start, timedelta(hours=1))
        gc.collect()
        tracemalloc.start()
        try:
            before, _peak = tracemalloc.get_traced_memory()
            for origin, destination in pairs:
                assert index.upcoming_trips(
                    origin, destination, start, timedelta(hours=1)
                )
            gc.collect()
            after, _peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    finally:
        index.close()
    assert after - before < _PAIRS_MEMORY


@pytest.mark.parametrize(
    ("sought", "calls"), [(64, 0), (64, 10**9), (0, 0)], ids=["seek", "read", "order"]
)
def test_tied_journeys_are_first_and_last_by_trip(
    monkeypatch: pytest.MonkeyPatch, sought: int, calls: int
) -> None:
    """Journeys of one service leaving together: the day's first is the
    least trip id, its last the greatest, however they are found -- each
    service's ends sought in time order, its journeys all read, or the day
    read in time order -- in whatever order their trips are stored."""
    monkeypatch.setattr(static_index, "_SERVICES_SOUGHT", sought)
    monkeypatch.setattr(static_index, "_CALLS_PER_SOUGHT_SERVICE", calls)
    index = _daily(
        "".join(
            f"{trip},08:00:00,08:00:00,A,1\n{trip},08:10:00,08:10:00,B,2\n"
            for trip in ["T2", "T1", "T4", "T3"]
        )
    )
    try:
        flags = [
            (row.trip_id, row.is_first, row.is_last)
            for row in index.upcoming_trips(
                "A", "B", datetime(2026, 6, 2, 7, tzinfo=UTC), timedelta(hours=2)
            )
        ]
    finally:
        index.close()
    assert flags == [
        ("T1", True, False),
        ("T2", False, False),
        ("T3", False, False),
        ("T4", False, True),
    ]


# A pair's second board, of a day running S, with one journey there, and
# N, whose 2,000 trips call at both stops the other way round. Were N
# sought again each board, its calls at the origin would be read for the
# first that reaches the destination, all of them: 46,200 SQLite ops. The
# pair remembers N has none: 200.
_NO_JOURNEY_OPS = 4_000


def test_a_pair_remembers_a_service_with_no_journey_there() -> None:
    """A service calling at both stops but never from the origin on to the
    destination is remembered as such: the pair's next board doesn't seek
    it again."""
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\n",
            trips="route_id,service_id,trip_id,trip_headsign\nR,S,T,H\n"
            + "".join(f"R,N,N{i},H\n" for i in range(2_000)),
            stop_times=_HEADER
            + "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n"
            + "".join(
                f"N{i},{clock},{clock},B,1\nN{i},{clock},{clock},A,2\n"
                for i in range(2_000)
                for clock in [_clock(12 * 3600 + 5 * i)]
            ),
            calendar="service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\n"
            + "".join(f"{s},1,1,1,1,1,1,1,20260101,20261231\n" for s in "SN"),
        )
    )
    start = datetime(2026, 6, 2, 7, tzinfo=UTC)
    try:
        assert index.upcoming_trips("A", "B", start, timedelta(hours=2))
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_trips("A", "B", start, timedelta(hours=2)),
            budget=_NO_JOURNEY_OPS,
        )
    finally:
        index.close()
    assert [(row.trip_id, row.is_first, row.is_last) for row in rows] == [
        ("T", True, True)
    ]


def test_a_pair_remembers_a_frequency_service_with_no_journey_there() -> None:
    """A service whose trips are all frequency trips, calling at both stops
    but never from the origin on to the destination, is remembered as
    such, as a service with stored calls is: the pair's next board doesn't
    look for it at either stop again."""
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\n",
            trips="route_id,service_id,trip_id,trip_headsign\nR,S,T,H\nR,F,G,H\n",
            stop_times=_HEADER
            + "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n"
            + "G,06:00:00,06:00:00,B,1\nG,06:10:00,06:10:00,A,2\n",
            frequencies="trip_id,start_time,end_time,headway_secs\n"
            "G,06:00:00,20:00:00,600\n",
            calendar="service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\n"
            + "".join(f"{s},1,1,1,1,1,1,1,20260101,20261231\n" for s in "SF"),
        )
    )
    start = datetime(2026, 6, 2, 7, tzinfo=UTC)
    try:
        rows = index.upcoming_trips("A", "B", start, timedelta(hours=2))
        journeys = index._pair_journeys[("A", "B")]
        remembered = (set(journeys.extremes), journeys.without)
    finally:
        index.close()
    assert [row.trip_id for row in rows] == ["T"]
    assert remembered == ({"S"}, {"F"})


def _a_service_a_route(routes: int) -> StaticIndex:
    """Routes R0.. each run daily by a service of their own (V0..), a trip
    every ten minutes from 06:00 to 18:00 from the shared stop T to the
    route's own stop (R0..).

    Warmed by a board the other way, which has no journey.
    """
    trips = [(r, k) for r in range(routes) for k in range(72)]
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nT,T,0,0\n"
            + "".join(f"R{r},R{r},0,0\n" for r in range(routes)),
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"X{r},V{r},X{r}T{k},H\n" for r, k in trips),
            stop_times=_HEADER
            + "".join(
                f"X{r}T{k},{_clock(secs)},{_clock(secs)},T,1\n"
                f"X{r}T{k},{_clock(secs + 600)},{_clock(secs + 600)},R{r},2\n"
                for r, k in trips
                for secs in [6 * 3600 + 600 * k + r]
            ),
            calendar="service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\n"
            + "".join(f"V{r},1,1,1,1,1,1,1,20260101,20261231\n" for r in range(routes)),
        )
    )
    start = datetime(2026, 6, 2, 8, tzinfo=UTC)
    assert not index.upcoming_trips("R0", "T", start, timedelta(hours=1))
    return index


# A first board from the shared stop T to one route's own, of 20 routes a
# service each: every other route's service calls at T too, 72 times. Each
# used to be sought for its first and last journey there, all its calls at
# T read for one reaching the route's stop: 37,000 SQLite ops. Now each is
# looked for at the route's stop first, one seek, and found to call there
# never: 5,100.
_ONE_ROUTE_OPS = 15_000


def test_a_pair_seeks_only_the_services_calling_at_both_stops() -> None:
    """A pair's first and last are sought among the services calling at
    both its stops, not every service running at its origin."""
    index = _a_service_a_route(20)
    start = datetime(2026, 6, 2, 8, tzinfo=UTC)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_trips("T", "R0", start, timedelta(hours=1)),
            budget=_ONE_ROUTE_OPS,
        )
    finally:
        index.close()
    assert len(rows) == 7


# Boards from T to each of 20 routes' own stops, polled twice, an index
# remembering as many services as there are pairs. Each pair used to
# remember every service running, 20 each: one pair at a time fit, and each
# board sought its 20 services again -- 741,400 SQLite ops a poll. Now each
# remembers its route's alone, so all 20 fit: 99,200 the second poll.
_ROUTES_POLL_OPS = 300_000


def test_pairs_remember_only_the_services_calling_at_both_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each pair remembers the services calling at both its stops alone: a
    service a route leaves each pair one to remember, not every one."""
    monkeypatch.setattr(static_index, "_PAIR_SERVICES_REMEMBERED", 20)
    index = _a_service_a_route(20)
    start = datetime(2026, 6, 2, 8, tzinfo=UTC)

    def poll() -> int:
        return sum(
            len(index.upcoming_trips("T", f"R{r}", start, timedelta(hours=1)))
            for r in range(20)
        )

    try:
        assert poll() == 121
        rows, _ops = sql_ops_taken(index._conn, poll, budget=_ROUTES_POLL_OPS)
        remembered = {
            pair: journeys.size() for pair, journeys in index._pair_journeys.items()
        }
    finally:
        index.close()
    assert rows == 121
    assert remembered == {("T", f"R{r}"): 1 for r in range(20)}


def _a_service_a_trip_a_date(dates: int) -> StaticIndex:
    """Trips along S0..S9, a minute apart, leaving S0 every ten minutes
    from 05:00 to 28:50, each run by a service of its own on one of
    ``dates`` dates a week apart from _DAY (calendar_dates only), each
    date's trips at the same times. And 400 services more on _DAY, each with one call at
    Z: so many that seeking a board's stops' calls by service costs more
    than scanning them, other dates' calls in its hour included.

    Warmed by a board at Z.
    """
    trips = [(n, k) for n in range(dates) for k in range(144)]
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nZ,Z,0,0\n"
            + "".join(f"S{s},S{s},0,0\n" for s in range(10)),
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"R,V{n}_{k},T{n}_{k},H\n" for n, k in trips)
            + "".join(f"R,Z{f},Z{f},H\n" for f in range(400)),
            stop_times=_HEADER
            + "".join(
                f"T{n}_{k},{clock},{clock},S{s},{s + 1}\n"
                for n, k in trips
                for s in range(10)
                for clock in [_clock(5 * 3600 + 600 * k + 60 * s)]
            )
            + "".join(
                f"Z{f},{_clock(3600 + f)},{_clock(3600 + f)},Z,1\n" for f in range(400)
            ),
            calendar_dates="service_id,date,exception_type\n"
            + "".join(
                f"V{n}_{k},{_DAY + timedelta(weeks=n):%Y%m%d},1\n" for n, k in trips
            )
            + "".join(f"Z{f},{_DAY:%Y%m%d},1\n" for f in range(400)),
        )
    )
    index.upcoming_departures(["Z"], None, _DAY_START, timedelta(hours=1))
    return index


# A board scanning its stops' calls in its hour (10 stops, 61 departures;
# or a journey board from S0 to S9, 7 journeys) passes over 19 other dates'
# calls there: 1,159 at the stops, 133 at the origin. Each used to be read
# whole and joined to its trip (and, for a journey, to its destination
# call) before being let go: 31 SQLite ops each on the board, 74 on the
# journeys. Now each is counted, then passed over in the index: 15 and 20.
_PASSED_OVER_OPS = {"departures": 22, "journeys": 40}


@pytest.mark.parametrize("board", ["departures", "journeys"])
def test_a_scan_passes_over_the_other_services_calls(board: str) -> None:
    """A board scanning its stops' calls keeps its services' alone as it
    reads them: another date's call costs a few SQLite ops, never its row
    read and joined."""
    start = _DAY_START + timedelta(hours=8)
    stops = [f"S{s}" for s in range(10)]

    def ops(dates: int) -> int:
        index = _a_service_a_trip_a_date(dates)
        try:
            rows, taken = sql_ops_taken(
                index._conn,
                lambda: (
                    index.upcoming_departures(stops, None, start, timedelta(hours=1))
                    if board == "departures"
                    else index.upcoming_trips("S0", "S9", start, timedelta(hours=1))
                ),
                budget=10**9,
            )
        finally:
            index.close()
        assert len(rows) == {"departures": 61, "journeys": 7}[board]
        return taken

    passed_over = {"departures": 19 * 61, "journeys": 19 * 7}[board]
    assert ops(20) - ops(1) <= _PASSED_OVER_OPS[board] * passed_over


# The board at 10 stops above, of 20 dates' trips, on a connection binding
# 60 variables a statement: its 544 service keys are bound 48 at a time,
# so a scan of its stops' calls (1,220 in the hour) would run once a
# slice, 12 times: 184,400 SQLite ops. The seeks by service (5,440) are
# shared among the slices, so the stops' calls are counted against them
# over the slices, and sought: 80,600.
_SLICED_OPS = 120_000


def test_a_scan_counts_once_a_slice_of_its_keys() -> None:
    """A read whose keys are bound in slices scans its stops' calls once a
    slice, and so seeks them by service when that costs less."""
    index = _a_service_a_trip_a_date(20)
    index._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 60)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_departures(
                [f"S{s}" for s in range(10)],
                None,
                _DAY_START + timedelta(hours=8),
                timedelta(hours=1),
            ),
            budget=_SLICED_OPS,
        )
    finally:
        index.close()
    assert len(rows) == 61


# A board at 300 stops, of 10 trips a date on 20 dates a week apart, each
# by a service of its own: 3,000 departures in its hour, of 60,000 calls
# at the stops then. The read seeks the 300 stops' calls of the day's 10
# services: 3,000 seeks. On a connection binding 6 variables a statement,
# the chooser's count of the stops' calls is bound 3 stops at a time: it
# used to ask each slice for more calls than the seeks, which none has
# (600), and so scanned: 2,686,100 SQLite ops. Counted over all the
# slices: 164,200, of which the seeks are 157,600.
_SPLIT_COUNT_OPS = 400_000


def test_a_count_of_calls_spans_the_slices_of_its_stops() -> None:
    """The chooser counts the calls at every stop of a board, however its
    stops are bound: a board at many stops seeks where scanning would
    read far more, at any variable limit."""
    trips = [(n, k) for n in range(20) for k in range(10)]
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\n"
            + "".join(f"S{s},S{s},0,0\n" for s in range(300)),
            trips="route_id,service_id,trip_id,trip_headsign\n"
            + "".join(f"R,V{n}_{k},T{n}_{k},H\n" for n, k in trips),
            stop_times=_HEADER
            + "".join(
                f"T{n}_{k},{clock},{clock},S{s},{s + 1}\n"
                for n, k in trips
                for s in range(300)
                for clock in [_clock(8 * 3600 + 60 * k + s % 30)]
            ),
            calendar_dates="service_id,date,exception_type\n"
            + "".join(
                f"V{n}_{k},{_DAY + timedelta(weeks=n):%Y%m%d},1\n" for n, k in trips
            ),
        )
    )
    index._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 6)
    start = _DAY_START + timedelta(hours=8)
    index.upcoming_departures(["S0"], None, start, timedelta(minutes=1))
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: index.upcoming_departures(
                [f"S{s}" for s in range(300)], None, start, timedelta(hours=1)
            ),
            budget=_SPLIT_COUNT_OPS,
        )
    finally:
        index.close()
    assert len(rows) == 3_000


@pytest.mark.parametrize("by_service", [True, False], ids=["seek", "scan"])
def test_a_loop_trip_s_calls_together_board_in_its_order(by_service: bool) -> None:
    """A trip calling at a stop twice at one time boards those calls in
    its stop order, whichever way they are read and however stored: the
    stop's first departure is its earlier call."""
    index = _daily(
        "T,08:00:00,08:00:00,A,3\nT,08:00:00,08:00:00,B,2\nT,08:00:00,08:00:00,A,1\n"
    )
    start = datetime(2026, 6, 2, 7, tzinfo=UTC)
    try:
        with _plans(by_service, 64, 2):
            every = index.upcoming_departures(["A"], None, start, timedelta(hours=2))
            first = index.upcoming_departures(
                ["A"], None, start, timedelta(hours=2), per_stop_limit=1
            )
    finally:
        index.close()
    assert [row.stop_sequence for row in every] == [1, 3]
    assert [row.stop_sequence for row in first] == [1]


# Three runs' departures at S0, and journeys to S1, of 2,000 trips a day by
# one service. Read by the stops' calls, as SQLite's planner chose with no
# index named, they cost every call there: 22,000 and 92,300 SQLite ops
# (18,000 and 22,500 once a stop's calls were indexed by departure too).
# Read by their trips: 100, and 500 with the day's first and last journey.
_INSTANCE_OPS = 1_000


def test_runs_are_read_by_their_trips() -> None:
    """A run's calls and journeys are read by its trip, never by its stop's
    calls, however many there are."""
    index = _many_trips(2_000, 2, 30, shape="a service a day")
    runs = [(f"T{i}", _DAY) for i in (5, 600, 1500)]
    try:
        departures, _ops = sql_ops_taken(
            index._conn,
            lambda: index.instance_departures(runs, ["S0"]),
            budget=_INSTANCE_OPS,
        )
        trips, _ops = sql_ops_taken(
            index._conn,
            lambda: index.instance_trips(runs, "S0", "S1"),
            budget=_INSTANCE_OPS,
        )
    finally:
        index.close()
    assert len(departures) == len(trips) == 3


def _a_frequency_trip_a_service(trips: int) -> StaticIndex:
    """A frequency trip F from S to D, every ten minutes from 06:00 to
    20:00 on _DAY, by service V; and ``trips`` more the same way from stops
    Z0.. to D, each by a service of its own: so many services running
    templates that seeking S's template calls by each costs more than
    scanning its one.

    Warmed by a board at D.
    """
    others = range(trips)
    index = _build_index_from_files(
        _feed(
            stops="stop_id,stop_name,stop_lat,stop_lon\nS,S,0,0\nD,D,0,0\n"
            + "".join(f"Z{n},Z{n},0,0\n" for n in others),
            trips="route_id,service_id,trip_id,trip_headsign\nR,V,F,H\n"
            + "".join(f"R,W{n},G{n},H\n" for n in others),
            stop_times=_HEADER
            + "F,06:00:00,06:00:00,S,1\nF,06:10:00,06:10:00,D,2\n"
            + "".join(
                f"G{n},06:00:00,06:00:00,Z{n},1\nG{n},06:10:00,06:10:00,D,2\n"
                for n in others
            ),
            frequencies="trip_id,start_time,end_time,headway_secs\n"
            + "".join(
                f"{trip},06:00:00,20:00:00,600\n"
                for trip in ["F", *(f"G{n}" for n in others)]
            ),
            calendar_dates="service_id,date,exception_type\n"
            + "".join(
                f"{service},{_DAY:%Y%m%d},1\n"
                for service in ["V", *(f"W{n}" for n in others)]
            ),
        )
    )
    index.upcoming_departures(["D"], None, _DAY_START, timedelta(hours=1))
    return index


# An hour's board at S, its one template call repeated 7 times (or an
# hour's journeys from S to D, 7), of 1,001 services running templates.
# Scanned with the services' keys as a seek column, SQLite would seek S's
# template calls of each: 17,100 SQLite ops. Scanned with them passing
# over the call: 10,100, most of it the day's calendar rows.
_TEMPLATE_SCAN_OPS = 14_000


@pytest.mark.parametrize("board", ["departures", "journeys"])
def test_a_template_scan_never_seeks_by_service(board: str) -> None:
    """A board scanning a stop's template calls passes over the other
    services' there, never seeking the stop's calls of each service."""
    index = _a_frequency_trip_a_service(1_000)
    start = _DAY_START + timedelta(hours=8)
    try:
        rows, _ops = sql_ops_taken(
            index._conn,
            lambda: (
                index.upcoming_departures(["S"], None, start, timedelta(hours=1))
                if board == "departures"
                else index.upcoming_trips("S", "D", start, timedelta(hours=1))
            ),
            budget=_TEMPLATE_SCAN_OPS,
        )
    finally:
        index.close()
    assert len(rows) == 7


# A read of calls (stored or a template's) not naming its index, and its
# alias: a stop's calls are indexed by service and by departure, and which
# the planner reads them by is the library's to say, not the feed's.
_UNNAMED = re.compile(
    r"\b(?:FROM|JOIN) (?:template_)?stop_times"
    r"(?: (?!(?:INDEXED|WHERE|JOIN|ON|GROUP|ORDER|LIMIT)\b)(\w+))?+(?! INDEXED)"
)


def test_every_read_of_calls_at_stops_names_its_index() -> None:
    """Every statement reading calls by their stop names the index it reads
    them by: boards, journeys, the routes and headsigns serving stops, and
    the latest departure a board's filters or a pair can have."""
    index = _a_service_a_route(3)
    start = datetime(2026, 6, 2, 8, tzinfo=UTC)
    seen: list[str] = []
    index._conn.set_trace_callback(seen.append)
    try:
        index.upcoming_departures(["T", "R1"], None, start, timedelta(hours=1))
        index.upcoming_trips("T", "R1", start, timedelta(hours=1))
        index.routes_serving("T")
        index.route_ids_serving_stops(["T", "R1"])
        index.route_calls(stop_ids=["T"], route_ids=["X1"])
        index.headsigns_serving("T", "X1")
        index.departures_ceiling(["T"])
        index.journeys_ceiling("T", "R1")
    finally:
        index._conn.set_trace_callback(None)
        index.close()
    unnamed = [
        sql
        for sql in seen
        for match in _UNNAMED.finditer(sql)
        if re.search(
            rf"(?<![\w.]){re.escape(match[1] + '.') if match[1] else ''}"
            r"stop_id (?:=|IN) ",
            sql,
        )
    ]
    assert seen
    assert unnamed == []
