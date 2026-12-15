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
def _plans(by_service: bool | None) -> Iterator[None]:
    """Read by the plan given: seeking by service or scanning by stop
    (None: whichever costs less)."""
    with contextlib.ExitStack() as stack:
        if by_service is not None:
            stack.enter_context(
                mock.patch.object(
                    StaticIndex, "_seeks_by_service", lambda *_: by_service
                )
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
        with _plans(by_service):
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
            index._pair_extremes_of.clear()
            journeys = _in_board_order(index._trips_in(days, skip=skip, **pair))
            event(f"journeys: {min(len(journeys), 2)}+")
            with _plans(by_service):
                index._pair_extremes_of.clear()
                assert (
                    _in_board_order(index._trips_in(days, skip=skip, **pair))
                    == journeys
                )
                index._pair_extremes_of.clear()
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


def test_an_index_remembers_the_latest_pairs_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each pair's first and last are kept for the boards that poll it, the
    oldest let go past the pairs an index keeps -- and read again, the same,
    when asked for once more."""
    monkeypatch.setattr(static_index, "_PAIRS_REMEMBERED", 1)
    index = _daily(
        "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\nT,08:20:00,08:20:00,C,3\n"
    )
    start = datetime(2026, 6, 2, tzinfo=UTC)

    def flags(destination: str) -> list[tuple[str, bool, bool]]:
        return [
            (row.trip_id, row.is_first, row.is_last)
            for row in index.upcoming_trips(
                "A", destination, start, timedelta(hours=23)
            )
        ]

    try:
        first = flags("B")
        assert flags("C") == first == [("T", True, True)]
        assert list(index._pair_extremes_of) == [("A", "C")]
        assert flags("B") == first
        assert list(index._pair_extremes_of) == [("A", "B")]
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
        with _plans(by_service):
            every = index.upcoming_departures(["A"], None, start, timedelta(hours=2))
            first = index.upcoming_departures(
                ["A"], None, start, timedelta(hours=2), per_stop_limit=1
            )
    finally:
        index.close()
    assert [row.stop_sequence for row in every] == [1, 3]
    assert [row.stop_sequence for row in first] == [1]
