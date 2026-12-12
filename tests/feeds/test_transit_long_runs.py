"""Runs that reach days past their service day, and runs no date can carry.

GTFS times are offsets from the service day's start and may pass 24:00:00
-- or 48:00:00, for a multi-day trip -- so the window scan must look back
exactly as far as the feed's times reach, whatever the clocks do. A run dated on
the last representable day (a "forever" calendar's 9999-12-31) can't be
dated at all, and must be skipped rather than overflow.
"""

import io
import zipfile
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from google.transit import gtfs_realtime_pb2
from hypothesis import example, given
from hypothesis import strategies as st

from aiomobilitydatabase.feeds import transit as transit_module
from aiomobilitydatabase.feeds.exceptions import FeedParseError
from aiomobilitydatabase.feeds.models import ArrivalsQuery, StopArrival, TripQuery
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.test_properties import _index_from_zip_bytes
from tests.feeds.test_time_window_properties import _run


def _feed(
    stop_times: str,
    *,
    timezone: str = "UTC",
    calendar: str = "DAILY,1,1,1,1,1,1,1,20260101,20261231",
    trips: str = "R,DAILY,T\n",
    extra: dict[str, str] | None = None,
) -> bytes:
    files = {
        "agency.txt": "agency_id,agency_name,agency_url,agency_timezone\n"
        f"A,A,https://a.example,{timezone}\n",
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nA,A,0,0\nB,B,0,0\nX,X,0,0\n",
        "routes.txt": "route_id,agency_id,route_short_name,route_type\nR,A,R,3\n",
        "trips.txt": "route_id,service_id,trip_id\n" + trips,
        "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        + stop_times,
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,"
        "saturday,sunday,start_date,end_date\n" + calendar + "\n",
        **(extra or {}),
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


def _times(rows: Sequence[StopArrival]) -> list[datetime | None]:
    return [row.scheduled_departure for row in rows]


def _canceled(rows: Sequence[StopArrival]) -> list[datetime | None]:
    """Scheduled departures of the rows shown as cancelled."""
    return [row.scheduled_departure for row in rows if row.canceled]


def test_a_multi_day_trips_late_calls_are_read() -> None:
    """A at 00:00, B at 60:00:00: the runs of two and three days ago reach B
    inside a 48h window, with or without realtime naming them.
    """
    index = _index_from_zip_bytes(
        _feed("T,00:00:00,00:00:00,A,1\nT,60:00:00,60:00:00,B,2\n")
    )
    start = datetime(2026, 6, 10, tzinfo=UTC)
    end = start + timedelta(hours=48)
    expected = [
        datetime(2026, 6, 10, 12, tzinfo=UTC),
        datetime(2026, 6, 11, 12, tzinfo=UTC),
    ]

    async def body(handle: TransitFeedHandle) -> None:
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["B"], limit=None)], start=start, end=end
        )
        [arrivals] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=None)], start=start, end=end
        )
        assert _times(scheduled) == expected
        assert _times(arrivals) == expected

    _run(index, body)


def test_a_night_run_across_spring_forward_is_read() -> None:
    """Saturday's run calls at 47:30:00 -- Monday 00:30 EDT, after a 23-hour
    Sunday -- two days past its service day, though under 48 hours.
    """
    index = _index_from_zip_bytes(
        _feed(
            "N,47:30:00,47:30:00,X,1\n",
            timezone="America/New_York",
            calendar="SAT,0,0,0,0,0,1,0,20260101,20261231",
            trips="R,SAT,N\n",
        )
    )
    start = datetime(2026, 3, 9, 4, tzinfo=UTC)  # Monday 00:00 EDT

    async def body(handle: TransitFeedHandle) -> None:
        for board in (
            await handle.get_scheduled_departures(
                [ArrivalsQuery(["X"], limit=1)], start=start
            ),
            await handle.get_arrivals([ArrivalsQuery(["X"], limit=1)], start=start),
        ):
            assert _times(board[0]) == [datetime(2026, 3, 9, 4, 30, tzinfo=UTC)]

    _run(index, body)


def test_realtime_dated_on_the_last_representable_day_is_skipped() -> None:
    """A "forever" calendar (99991231) in Los Angeles: a TripUpdate and a
    detour dated 9999-12-31 name a run whose 20:00 call falls in year 10000,
    which no datetime can carry -- skipped, not an OverflowError for the
    whole batch.
    """
    index = _index_from_zip_bytes(
        _feed(
            "T,00:00:00,00:00:00,A,1\nT,20:00:00,20:00:00,B,2\n",
            timezone="America/Los_Angeles",
            calendar="DAILY,1,1,1,1,1,1,1,20260101,99991231",
        )
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    update = message.entity.add()
    update.id = "tu"
    update.trip_update.trip.trip_id = "T"
    update.trip_update.trip.start_date = "99991231"
    update.trip_update.delay = 60
    detour = message.entity.add()
    detour.id = "mod"
    detour.trip_modifications.selected_trips.add().trip_ids.append("T")
    detour.trip_modifications.service_dates.append("99991231")
    modification = detour.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["A", "B"], limit=2)], start=start
        )
        [trips] = await handle.get_upcoming_trips(
            [TripQuery("A", "B", limit=2)], start=start
        )
        assert len(board) == 2
        assert len(trips) == 2

    _run(index, body, message)


def _detour_message(trip_id: str, days: int) -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    entity.trip_modifications.selected_trips.add().trip_ids.append(trip_id)
    for offset in range(days):
        day = date(2026, 6, 10) + timedelta(days=offset)
        entity.trip_modifications.service_dates.append(day.strftime("%Y%m%d"))
    modification = entity.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 600
    return message


def test_a_detour_is_rebuilt_once_a_day_and_only_where_it_can_show() -> None:
    """Cost, not just correctness: a week of service dates rebuilds the run
    once a day it names -- each from its own day, no more, after the one
    run on a reference day that tells what the detour does -- and a detour
    on a trip that serves none of the queried stops isn't rebuilt at all.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n"
        "U,09:00:00,09:00:00,X,1\nU,09:10:00,09:10:00,X,2\n",
        trips="R,DAILY,T\nR,DAILY,U\n",
    )
    rebuilds: list[tuple[str, date]] = []
    original = transit_module._modified_calls

    def counting(instance, *args, **kwargs):  # type: ignore[no-untyped-def]
        rebuilds.append((instance.trip_id, instance.service_date))
        return original(instance, *args, **kwargs)

    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        transit_module._modified_calls = counting  # type: ignore[assignment]
        try:
            [board] = await handle.get_arrivals(
                [ArrivalsQuery(["B"], limit=None)],
                start=start,
                end=start + timedelta(days=7),
            )
        finally:
            transit_module._modified_calls = original
        # Seven days of T, each shifted +10 minutes by the detour.
        assert _times(board) == [
            datetime(2026, 6, 10 + offset, 8, 20, tzinfo=UTC) for offset in range(7)
        ]
        assert rebuilds == [
            ("T", date(2000, 1, 3)),
            *(("T", date(2026, 6, 10 + offset)) for offset in range(7)),
        ]

    message = _detour_message("T", days=7)
    _run(_index_from_zip_bytes(feed), body, message)

    rebuilds.clear()
    other = _detour_message("U", days=7)

    async def unrelated(handle: TransitFeedHandle) -> None:
        transit_module._modified_calls = counting  # type: ignore[assignment]
        try:
            [board] = await handle.get_arrivals(
                [ArrivalsQuery(["B"], limit=1)], start=start
            )
        finally:
            transit_module._modified_calls = original
        assert _times(board) == [datetime(2026, 6, 10, 8, 10, tzinfo=UTC)]
        assert rebuilds == []  # U never serves B

    _run(_index_from_zip_bytes(feed), unrelated, other)


def test_a_detour_applies_to_a_run_reaching_eight_thousand_years_on() -> None:
    """A trip whose calls are 71 million hours (8,100 years) after its day
    starts runs only on days early enough to place them: from year 1, not
    from the ordinary day its detour is learned on. Its detour applies
    there all the same -- the run's stop A removed, B ten minutes late.
    """
    hours = 71_000_000
    feed = _feed(
        f"T,{hours}:00:00,{hours}:00:00,A,1\nT,{hours}:10:00,{hours}:10:00,B,2\n",
        calendar="DAILY,1,1,1,1,1,1,1,00010101,00010131",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    entity.trip_modifications.selected_trips.add().trip_ids.append("T")
    entity.trip_modifications.service_dates.append("00010110")
    modification = entity.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 600
    day_start = datetime(1, 1, 10, tzinfo=UTC) + timedelta(hours=hours)

    async def body(handle: TransitFeedHandle) -> None:
        [a, b] = await handle.get_arrivals(
            [ArrivalsQuery(["A"], limit=None), ArrivalsQuery(["B"], limit=None)],
            start=day_start,
            end=day_start + timedelta(minutes=30),
        )
        assert a == []
        assert [(row.trip_id, row.realtime) for row in b] == [("T", True)]
        assert _times(b) == [day_start + timedelta(minutes=20)]

    _run(_index_from_zip_bytes(feed), body, message)


def test_a_loop_trip_keeps_both_calls_at_a_stop_on_every_path() -> None:
    """A trip calling at A twice keeps both rows -- whether the run is read
    up front (realtime names it) or by the scan -- so the answer can't
    depend on which path read it.
    """
    feed = _feed(
        "T,00:00:00,00:00:00,A,0\nT,08:00:00,08:00:00,A,1\nT,09:00:00,09:00:00,B,2\n"
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "tu"
    entity.trip_update.trip.trip_id = "T"
    entity.trip_update.trip.start_date = "20260611"
    entity.trip_update.delay = 0
    start = datetime(2026, 6, 10, 23, tzinfo=UTC)
    end = start + timedelta(hours=12)
    expected = [
        datetime(2026, 6, 11, 0, tzinfo=UTC),
        datetime(2026, 6, 11, 8, tzinfo=UTC),
    ]

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["A"], limit=None)], start=start, end=end
        )
        assert _times(board) == expected

    _run(_index_from_zip_bytes(feed), body, message)
    _run(_index_from_zip_bytes(feed), body)


@pytest.mark.parametrize(
    ("timezone", "stop_time", "calendar", "local_start", "expected"),
    [
        # Troll jumps TWO hours (UTC+0 -> +2): Saturday's 46:30 is Monday 00:30.
        pytest.param(
            "Antarctica/Troll",
            "46:30:00",
            "SVC,0,0,0,0,0,1,0,20260101,20261231",
            datetime(2026, 3, 30),
            datetime(2026, 3, 29, 22, 30, tzinfo=UTC),
            id="two-hour-dst",
        ),
        # Samoa skipped 2011-12-30: Thursday's 24:30 is Saturday 00:30.
        pytest.param(
            "Pacific/Apia",
            "24:30:00",
            "SVC,0,0,0,1,0,0,0,20110101,20121231",
            datetime(2011, 12, 31),
            datetime(2011, 12, 30, 10, 30, tzinfo=UTC),
            id="skipped-day",
        ),
    ],
)
def test_the_look_back_is_exact_whatever_the_clock_does(
    timezone: str,
    stop_time: str,
    calendar: str,
    local_start: datetime,
    expected: datetime,
) -> None:
    """No fixed margin covers every zone; the look-back walks the actual
    day starts. ``start`` is given in the feed's own zone, as a caller
    would -- which must not shift it by the DST jump either.
    """
    index = _index_from_zip_bytes(
        _feed(
            f"N,{stop_time},{stop_time},X,1\n",
            timezone=timezone,
            calendar=calendar,
            trips="R,SVC,N\n",
        )
    )
    start = local_start.replace(tzinfo=ZoneInfo(timezone))
    end = start + timedelta(hours=2)

    async def body(handle: TransitFeedHandle) -> None:
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["X"], limit=None)], start=start, end=end
        )
        [arrivals] = await handle.get_arrivals(
            [ArrivalsQuery(["X"], limit=None)], start=start, end=end
        )
        assert _times(scheduled) == [expected]
        assert _times(arrivals) == [expected]

    _run(index, body)


@pytest.mark.parametrize("hours", [30_000_000, 80_000_000])
def test_a_garbage_stop_time_costs_nothing_and_crashes_nothing(hours: int) -> None:
    """One absurd stop time on an unrelated trip -- 3,400 years, or past the
    end of datetime altogether: the look-back stops at the feed's first
    service day instead of reaching back millennia (or overflowing).
    """
    index = _index_from_zip_bytes(
        _feed(
            f"T,08:00:00,08:00:00,A,1\nG,{hours}:00:00,{hours}:00:00,X,1\n",
            trips="R,DAILY,T\nR,DAILY,G\n",
        )
    )
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A"], limit=1)], start=start
        )
        [arrivals] = await handle.get_arrivals(
            [ArrivalsQuery(["A"], limit=1)], start=start
        )
        assert (
            _times(board) == _times(arrivals) == [datetime(2026, 6, 10, 8, tzinfo=UTC)]
        )

    _run(index, body)


def test_a_naive_start_is_rejected() -> None:
    index = _index_from_zip_bytes(_feed("T,08:00:00,08:00:00,A,1\n"))

    async def body(handle: TransitFeedHandle) -> None:
        with pytest.raises(ValueError, match="timezone-aware"):
            await handle.get_scheduled_departures(
                [ArrivalsQuery(["A"], limit=1)], start=datetime(2026, 6, 10)
            )

    _run(index, body)


def test_two_entities_detour_one_trip_on_different_days() -> None:
    """Each run gets the modifications naming ITS day: +10 min on the
    10th, +20 min on the 11th -- the rebuild is cached per (trip, the
    modifications that apply), never per trip alone, and applicability is
    the run's day, not the template's.
    """
    feed = _feed("T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\n")
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for n, (day, delay) in enumerate((("20260610", 600), ("20260611", 1200))):
        entity = message.entity.add()
        entity.id = f"mod{n}"
        entity.trip_modifications.selected_trips.add().trip_ids.append("T")
        entity.trip_modifications.service_dates.append(day)
        modification = entity.trip_modifications.modifications.add()
        modification.start_stop_selector.stop_sequence = 1
        modification.end_stop_selector.stop_sequence = 1
        modification.propagated_modification_delay = delay
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=None)],
            start=start,
            end=start + timedelta(days=2),
        )
        assert _times(board) == [
            datetime(2026, 6, 10, 8, 20, tzinfo=UTC),
            datetime(2026, 6, 11, 8, 30, tzinfo=UTC),
        ]

    _run(_index_from_zip_bytes(feed), body, message)


def test_a_detour_naming_start_times_changes_only_those_repetitions() -> None:
    """A frequency template repeats every 30 min from 06:00; the detour
    names the 06:30 repetition only. Its template's own trips row has no
    calls (they moved to the repetitions) and is skipped, not a crash.
    """
    feed = _feed(
        "F,06:00:00,06:00:00,A,1\nF,06:10:00,06:10:00,B,2\n",
        trips="R,DAILY,F\n",
        extra={
            "frequencies.txt": "trip_id,start_time,end_time,headway_secs\n"
            "F,06:00:00,07:00:00,1800\n"
        },
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    entity.trip_modifications.selected_trips.add().trip_ids.append("F")
    entity.trip_modifications.service_dates.append("20260610")
    entity.trip_modifications.start_times.append("06:30:00")
    modification = entity.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 600
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=None)],
            start=start,
            end=start + timedelta(hours=12),
        )
        assert _times(board) == [
            datetime(2026, 6, 10, 6, 10, tzinfo=UTC),
            datetime(2026, 6, 10, 6, 50, tzinfo=UTC),
        ]

    _run(_index_from_zip_bytes(feed), body, message)


def test_a_detour_shifted_past_the_end_of_datetime_is_skipped() -> None:
    """One entity detours T on 2026-06-10 and on 9999-12-31 ("forever"): the
    run is rebuilt on the first day and shifted to each; the 9999 run's 20:00
    call lands in year 10000 and is skipped, not an OverflowError.
    """
    feed = _feed(
        "T,00:00:00,00:00:00,A,1\nT,20:00:00,20:00:00,B,2\n",
        timezone="America/Los_Angeles",
        calendar="DAILY,1,1,1,1,1,1,1,20260101,99991231",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    entity.trip_modifications.selected_trips.add().trip_ids.append("T")
    entity.trip_modifications.service_dates.extend(["20260610", "99991231"])
    modification = entity.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 600
    start = datetime(2026, 6, 10, 7, tzinfo=UTC)  # 00:00 PDT

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=None)],
            start=start,
            end=start + timedelta(days=2),
        )
        assert _times(board) == [
            datetime(2026, 6, 11, 3, 10, tzinfo=UTC),  # the 10th's run, +10 min
            datetime(2026, 6, 12, 3, 0, tzinfo=UTC),
        ]

    _run(_index_from_zip_bytes(feed), body, message)


@pytest.mark.parametrize(
    ("calendar", "dates"),
    [
        pytest.param(
            "NEVER,0,0,0,0,0,0,0,20260101,20261231",
            "SVC,20260601,1\n",
            id="calendar-dates-only",
        ),
        pytest.param(
            "SVC,1,1,1,1,1,1,1,20260701,20261231",
            "SVC,20260601,1\n",
            id="added-before-start-date",
        ),
        pytest.param(
            "SVC,1,1,1,1,1,1,1,2026-01-01,20261231\nX,1,1,1,1,1,1,1,00000000,20261231",
            "SVC,20260601,1\nSVC,2026-05-01,1\nSVC,,1\nSVC,20261399,1\n",
            id="unparseable-dates-around",
        ),
    ],
)
def test_the_first_service_day_never_cuts_a_run(calendar: str, dates: str) -> None:
    """The look-back stops at the first day any service runs -- which may
    come only from calendar_dates, or precede every calendar start_date. A
    run of 06-01 reaching B at 60:00:00 must still show on 06-03.
    """
    feed = _feed(
        "T,00:00:00,00:00:00,A,1\nT,60:00:00,60:00:00,B,2\n",
        trips="R,SVC,T\n",
        calendar=calendar,
        extra={"calendar_dates.txt": "service_id,date,exception_type\n" + dates},
    )
    start = datetime(2026, 6, 3, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["B"], limit=None)],
            start=start,
            end=start + timedelta(hours=4),
        )
        [arrivals] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=1)], start=start
        )
        assert (
            _times(scheduled)
            == _times(arrivals)
            == [datetime(2026, 6, 3, 12, tzinfo=UTC)]
        )

    _run(_index_from_zip_bytes(feed), body)


def test_a_long_reaching_stop_time_is_placed_exactly_and_cheaply() -> None:
    """A ten-day trip (X at 240:00:00), and one garbage stop time, on a
    calendar started in 1900: the run of ten days ago reaches X now. Long
    reaches are placed row by row, so it shows -- without the scan
    visiting every day since 1900 for the garbage one.
    """
    feed = _feed(
        "L,00:00:00,00:00:00,A,1\nL,240:00:00,240:00:00,X,2\n"
        "G,30000000:00:00,30000000:00:00,A,1\n",  # and one garbage time
        trips="R,DAILY,L\nR,DAILY,G\n",
        calendar="DAILY,1,1,1,1,1,1,1,19000101,20261231",
    )
    index = _index_from_zip_bytes(feed)
    start = datetime(2026, 6, 10, tzinfo=UTC)
    scanned: list[date] = []
    original = index.active_service_ids

    def counting(service_date: date) -> set[str]:
        scanned.append(service_date)
        return original(service_date)

    index.active_service_ids = counting  # type: ignore[method-assign]

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["X"], limit=None)],
            start=start,
            end=start + timedelta(hours=1),
        )
        assert _times(board) == [datetime(2026, 6, 10, tzinfo=UTC)]
        assert len(scanned) < 20  # a few days, not 46,000

    _run(index, body)


def test_a_year_one_calendar_east_of_utc_crashes_nothing() -> None:
    """A calendar from 0001-01-01 in Tokyo plus a garbage stop time: the
    first day's start can't be represented, so it simply has no runs.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nG,30000000:00:00,30000000:00:00,X,1\n",
        timezone="Asia/Tokyo",
        trips="R,DAILY,T\nR,DAILY,G\n",
        calendar="DAILY,1,1,1,1,1,1,1,00010101,20991231",
    )
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A"], limit=1)], start=start
        )
        assert _times(board) == [datetime(2026, 6, 10, 23, tzinfo=UTC)]

    _run(_index_from_zip_bytes(feed), body)


def test_a_dateless_update_for_a_garbage_trip_crashes_nothing() -> None:
    """A date-less TripUpdate for a trip with a 30,000,000-hour stop time:
    finding its current run walks back by binary search, bounded by the
    first service day -- not past the start of datetime.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nG,30000000:00:00,30000000:00:00,X,1\n",
        trips="R,DAILY,T\nR,DAILY,G\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    # Stamped at 07:00: T's 08:00 run is the current one (judged at the
    # feed's own time); G's garbage run is still "under way" from 2026-01-01.
    message.header.timestamp = int(datetime(2026, 6, 10, 7, tzinfo=UTC).timestamp())
    for n, trip in enumerate(("G", "T")):
        entity = message.entity.add()
        entity.id = f"tu{n}"
        entity.trip_update.trip.trip_id = trip
        entity.trip_update.delay = 60
        vehicle = message.entity.add()
        vehicle.id = f"vp{n}"
        vehicle.vehicle.trip.trip_id = trip
        vehicle.vehicle.vehicle.id = f"V{n}"
        vehicle.vehicle.position.latitude = 0
        vehicle.vehicle.position.longitude = 0
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["A"], limit=1)], start=start, with_vehicles=True
        )
        assert [row.predicted_departure for row in board] == [
            datetime(2026, 6, 10, 8, 1, tzinfo=UTC)
        ]

    _run(_index_from_zip_bytes(feed), body, message)


def test_the_index_reads_a_local_instant_as_an_instant() -> None:
    """Given an instant in the feed's own zone on a DST-change day, the
    index works in UTC rather than by wall clock against its day starts.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\n",
        timezone="America/Los_Angeles",
        calendar="DAILY,1,1,1,1,1,1,1,20260101,20261231",
    )
    index = _index_from_zip_bytes(feed)
    local = ZoneInfo("America/Los_Angeles")
    # 2026-03-08 is spring-forward: noon PDT minus 12h is 07:00 UTC, so the
    # 08:00:00 run departs at 15:00 UTC (08:00 PDT).
    now = datetime(2026, 3, 8, 7, 30, tzinfo=local)
    [dep] = index.upcoming_departures(["A"], None, now, timedelta(hours=1))
    assert dep.departure == datetime(2026, 3, 8, 15, tzinfo=UTC)
    index.close()


def test_an_unrepresentable_start_is_rejected() -> None:
    index = _index_from_zip_bytes(_feed("T,08:00:00,08:00:00,A,1\n"))
    edge = datetime.min.replace(tzinfo=ZoneInfo("Asia/Tokyo"))

    async def body(handle: TransitFeedHandle) -> None:
        with pytest.raises(ValueError, match="representable"):
            await handle.get_scheduled_departures(
                [ArrivalsQuery(["A"], limit=1)], start=edge
            )

    _run(index, body)


def test_a_long_reach_from_spring_forward_day_is_placed() -> None:
    """Spring-forward day's start (noon PDT minus 12h) is 23:00 PST the
    evening before, so a ten-day stop time from it lands in a window whose
    ten-days-earlier instant still reads as the previous local date.
    """
    feed = _feed(
        "L,00:00:00,00:00:00,A,1\nL,240:00:00,240:00:00,X,2\n",
        timezone="America/Los_Angeles",
        trips="R,DAILY,L\n",
    )
    start = datetime(2026, 3, 18, 6, 30, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["X"], limit=None)],
            start=start,
            end=start + timedelta(hours=1),
        )
        # The 2026-03-08 run: 07:00 UTC + 240h.
        assert _times(board) == [datetime(2026, 3, 18, 7, tzinfo=UTC)]

    _run(_index_from_zip_bytes(feed), body)


def test_runs_dated_where_no_day_start_exists_are_skipped() -> None:
    """Tokyo, a calendar from 0001-01-01: that day's start (noon minus 12h,
    in UTC) falls before datetime itself. A TripUpdate and a detour dated
    00010101, and a stop time that would land from that day into today's
    window, all name runs that can't be dated -- skipped on every path.
    """
    window_start = datetime(2026, 6, 10, tzinfo=UTC)
    # Exactly half an hour after datetime.min, counted back from the window:
    # only the window's far end still lands on a representable (year-1) day.
    reach = int((window_start - datetime.min.replace(tzinfo=UTC)).total_seconds())
    reach += 1800
    far = f"{reach // 3600}:{reach % 3600 // 60:02d}:{reach % 60:02d}"
    feed = _feed(
        f"T,08:00:00,08:00:00,A,1\nT,08:10:00,08:10:00,B,2\nG,{far},{far},A,1\n",
        timezone="Asia/Tokyo",
        trips="R,DAILY,T\nR,DAILY,G\n",
        calendar="DAILY,1,1,1,1,1,1,1,00010101,20991231",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    update = message.entity.add()
    update.id = "tu"
    update.trip_update.trip.trip_id = "T"
    update.trip_update.trip.start_date = "00010101"
    update.trip_update.delay = 60
    detour = message.entity.add()
    detour.id = "mod"
    detour.trip_modifications.selected_trips.add().trip_ids.append("T")
    detour.trip_modifications.service_dates.append("00010101")
    modification = detour.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1

    async def body(handle: TransitFeedHandle) -> None:
        end = window_start + timedelta(hours=1)
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A"], limit=None)], start=window_start, end=end
        )
        [arrivals] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=1)], start=window_start
        )
        [trips] = await handle.get_upcoming_trips(
            [TripQuery("A", "B", limit=1)], start=window_start
        )
        assert scheduled == []
        # 08:10 in Tokyo is 23:10 UTC the day before.
        assert _times(arrivals) == [datetime(2026, 6, 10, 23, 10, tzinfo=UTC)]
        assert handle._index.instance_trip_calls([("T", date(1, 1, 1))]) == []
        assert [trip.scheduled_departure for trip in trips] == [
            datetime(2026, 6, 10, 23, tzinfo=UTC)
        ]

    _run(_index_from_zip_bytes(feed), body, message)


def _dateless_message(
    at: datetime, trip_id: str = "T"
) -> gtfs_realtime_pb2.FeedMessage:
    """A feed stamped ``at``: a date-less delay and vehicle for ``trip_id``."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = int(at.timestamp())
    update = message.entity.add()
    update.id = "tu"
    update.trip_update.trip.trip_id = trip_id
    update.trip_update.delay = 300
    vehicle = message.entity.add()
    vehicle.id = "vp"
    vehicle.vehicle.trip.trip_id = trip_id
    vehicle.vehicle.vehicle.id = "BUS1"
    vehicle.vehicle.position.latitude = 0
    vehicle.vehicle.position.longitude = 0
    return message


@pytest.mark.parametrize(
    ("timezone", "now", "day"),
    [
        # Spring-forward eve: 2026-03-08 starts at noon EDT minus 12h, 04:00
        # UTC -- 23:00 EST on the 7th, a local date before its own.
        ("America/New_York", datetime(2026, 3, 8, 4, 20, tzinfo=UTC), date(2026, 3, 8)),
        # An ordinary night, twenty minutes after midnight: one hour of grace
        # reaches back into yesterday, but "today" is still today.
        ("UTC", datetime(2026, 6, 10, 0, 20, tzinfo=UTC), date(2026, 6, 10)),
    ],
)
def test_a_dateless_update_reaches_the_run_under_way(
    timezone: str, now: datetime, day: date
) -> None:
    """A run that left at 00:10 is under way at ``now``: it is the current
    run, so a date-less delay and vehicle attach to it.
    """
    feed = _feed(
        "T,00:10:00,00:10:00,A,1\nT,00:40:00,00:40:00,B,2\n", timezone=timezone
    )
    index = _index_from_zip_bytes(feed)
    assert index.current_service_dates(["T"], now) == {"T": day}

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=1)], start=now, with_vehicles=True
        )
        [row] = board
        assert row.realtime
        assert row.delay_seconds == 300
        assert row.vehicle is not None and row.vehicle.vehicle_id == "BUS1"

    _run(index, body, _dateless_message(now))


def test_a_year_one_service_day_never_raises_the_ceiling() -> None:
    """A service added only on 0001-01-01, in Tokyo: that day can't be
    dated, so it has no runs -- it must not make open-ended queries read
    toward year 9999.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nOLD,09:00:00,09:00:00,A,1\n",
        timezone="Asia/Tokyo",
        trips="R,DAILY,T\nR,OLD,OLD\n",
        extra={
            "calendar_dates.txt": "service_id,date,exception_type\nOLD,00010101,1\n"
        },
    )
    index = _index_from_zip_bytes(feed)
    # The last DAILY run: 2026-12-31 08:00 in Tokyo.
    assert index.departures_ceiling(["A"]) == datetime(2026, 12, 30, 23, tzinfo=UTC)
    index.close()


_UNDATABLE = r"start - grace must be at or after|must not be negative"


@pytest.mark.parametrize(
    ("timezone", "start", "grace"),
    [
        ("America/New_York", datetime(1, 1, 1, 1, tzinfo=UTC), timedelta(0)),
        ("UTC", datetime(1, 1, 1, 1, tzinfo=UTC), timedelta(0)),
        ("Asia/Tokyo", datetime(9999, 12, 31, 20, tzinfo=UTC), timedelta(0)),
        # A negative grace would open the window after ``start``.
        ("UTC", datetime(2026, 6, 10, tzinfo=UTC), timedelta(hours=-2)),
        # Representable, but the grace before it reaches past the floor --
        # or past datetime itself.
        ("UTC", datetime(1, 1, 3, 12, tzinfo=UTC), timedelta(hours=13)),
        ("UTC", datetime(2026, 6, 10, tzinfo=UTC), timedelta.max),
    ],
)
def test_a_start_outside_the_dated_range_is_rejected(
    timezone: str, start: datetime, grace: timedelta
) -> None:
    """Every dated query takes local dates and day starts around ``start``;
    one too close to either end of datetime is a ValueError, not an
    OverflowError from deep inside the scan.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nT,09:00:00,09:00:00,B,2\n", timezone=timezone
    )

    async def body(handle: TransitFeedHandle) -> None:
        with pytest.raises(ValueError, match=_UNDATABLE):
            await handle.get_arrivals(
                [ArrivalsQuery(["A"], limit=1)], start=start, grace=grace
            )
        with pytest.raises(ValueError, match=_UNDATABLE):
            await handle.get_upcoming_trips(
                [TripQuery("A", "B", limit=1)], start=start, grace=grace
            )
        if not grace:
            with pytest.raises(ValueError, match=_UNDATABLE):
                await handle.get_scheduled_departures(
                    [ArrivalsQuery(["A"], limit=1)], start=start
                )

    _run(_index_from_zip_bytes(feed), body)


def test_a_departure_is_placed_by_its_own_time_not_its_arrival() -> None:
    """Arrival 100:00:00, departure 60:00:00: the window is read by
    departure, so the row is found from two and a half days back, not
    placed four days back by its arrival.
    """
    feed = _feed("T,00:00:00,00:00:00,B,1\nT,100:00:00,60:00:00,A,2\n")
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A"], limit=1)], start=start
        )
        # The 2026-06-07 run: 00:00 UTC + 60h.
        assert _times(board) == [datetime(2026, 6, 10, 12, tzinfo=UTC)]

    _run(_index_from_zip_bytes(feed), body)


def test_a_long_reach_from_year_one_is_placed() -> None:
    """A window a few days past datetime.min: counting a 100-hour departure
    back from it passes the start of datetime, so its day is found from
    the feed's first service day instead.
    """
    feed = _feed(
        "L,100:00:00,100:00:00,A,1\nL,101:00:00,101:00:00,B,2\n",
        trips="R,DAILY,L\n",
        calendar="DAILY,1,1,1,1,1,1,1,00010101,00010131",
    )
    start = datetime(1, 1, 3, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A"], limit=None)],
            start=start,
            end=datetime(1, 1, 6, tzinfo=UTC),
        )
        # The 0001-01-01 run: its day start plus 100h. (The 01-02 run's
        # lands just past the window's end.)
        assert _times(board) == [datetime(1, 1, 5, 4, tzinfo=UTC)]

    _run(_index_from_zip_bytes(feed), body)


def test_a_long_reach_from_a_skipped_date_is_placed() -> None:
    """Apia skipped 2011-12-30: that service day starts at the NEXT date's
    midnight, so a window exactly 100 hours after it holds the 12-30 and
    12-31 runs alike, though counting back reads the 31st.
    """
    feed = _feed(
        "L,100:00:00,100:00:00,A,1\n",
        timezone="Pacific/Apia",
        trips="R,DAILY,L\n",
        calendar="DAILY,1,1,1,1,1,1,1,20111201,20120131",
    )
    index = _index_from_zip_bytes(feed)
    day_start = index._service_day_start(date(2011, 12, 30))
    assert day_start == index._service_day_start(date(2011, 12, 31))
    instant = day_start + timedelta(hours=100)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A"], limit=None)], start=instant, end=instant
        )
        assert _times(board) == [instant, instant]

    _run(index, body)


def test_a_dateless_update_before_its_days_start_on_fall_back_keeps_today() -> None:
    """New York, 2026-11-01 00:30 EDT: the fall-back day starts only at
    01:00 EST (noon EST minus 12h), so it is still 10-31's service day.
    The 11-01 run belongs to a later day and is never meant; 10-31's,
    though over, is the nearest run up to today. Once 11-01 has started,
    its run is under way and is the one meant.
    """
    feed = _feed(
        "T,00:10:00,00:10:00,A,1\nT,00:40:00,00:40:00,B,2\n",
        timezone="America/New_York",
    )
    index = _index_from_zip_bytes(feed)
    now = datetime(2026, 11, 1, 4, 30, tzinfo=UTC)
    assert index._service_day_of(now) == date(2026, 10, 31)
    assert index.current_service_dates(["T"], now) == {"T": date(2026, 10, 31)}
    later = datetime(2026, 11, 1, 5, 20, tzinfo=UTC)
    assert index.current_service_dates(["T"], later) == {"T": date(2026, 11, 1)}
    index.close()


def test_the_nearest_run_is_meant_and_a_garbage_time_means_none() -> None:
    """At midnight, today's 08:00 run (8h ahead) is nearer than yesterday's
    (16h ago); at 21:00 today's (13h ago) is the only one up to today worth
    meaning -- tomorrow's is never. A feed time outside the range days can
    be dated in means no run.
    """
    index = _index_from_zip_bytes(_feed("T,08:00:00,08:00:00,A,1\n"))
    midnight = datetime(2026, 6, 10, tzinfo=UTC)
    assert index.current_service_dates(["T"], midnight) == {"T": date(2026, 6, 10)}
    evening = datetime(2026, 6, 10, 21, tzinfo=UTC)
    assert index.current_service_dates(["T"], evening) == {"T": date(2026, 6, 10)}
    assert index.current_service_dates(["T"], datetime(1, 1, 1, tzinfo=UTC)) == {}
    index.close()


def test_a_run_equidistant_from_two_others_names_neither() -> None:
    """A daily 12:00 run: at midnight yesterday's ended 12h ago and today's
    starts in 12h -- equally near, so a date-less update names neither.
    """
    index = _index_from_zip_bytes(_feed("T,12:00:00,12:00:00,A,1\n"))
    midnight = datetime(2026, 6, 10, tzinfo=UTC)
    assert index.current_service_dates(["T"], midnight) == {}
    index.close()


def test_a_run_under_way_beats_one_that_ended_within_grace() -> None:
    """A trip from 08:00 to 31:30 (07:30 next morning). At 08:05 yesterday's
    run ended 35 minutes ago -- inside the default hour of grace -- but
    today's left at 08:00 and is running: a date-less update is today's.
    """
    feed = _feed("T,08:00:00,08:00:00,A,1\nT,31:30:00,31:30:00,B,2\n")
    index = _index_from_zip_bytes(feed)
    now = datetime(2026, 6, 10, 8, 5, tzinfo=UTC)
    assert index.current_service_dates(["T"], now) == {"T": date(2026, 6, 10)}

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=1)], start=now, with_vehicles=True
        )
        [row] = board
        # Today's run reaches B at 07:30 tomorrow, five minutes late.
        assert row.scheduled_departure == datetime(2026, 6, 11, 7, 30, tzinfo=UTC)
        assert row.delay_seconds == 300

    _run(index, body, _dateless_message(now))


# A daily trip running 26 hours: 08:00 at A to 10:00 the next morning at B.
# From 08:00 to 10:00 two runs are under way at once -- they collide.
_LONG_DAILY = "T,08:00:00,08:00:00,A,1\nT,34:00:00,34:00:00,B,2\n"


def _cancellation(
    at: datetime, start_date: str | None = None
) -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = int(at.timestamp())
    entity = message.entity.add()
    entity.id = "cancel"
    entity.trip_update.trip.trip_id = "T"
    entity.trip_update.trip.schedule_relationship = (
        gtfs_realtime_pb2.TripDescriptor.CANCELED
    )
    if start_date is not None:
        entity.trip_update.trip.start_date = start_date
    return message


def test_a_trip_longer_than_a_day_takes_no_dateless_update() -> None:
    """A 26-hour trip needs start_date (GTFS-RT). At 09:00 yesterday's run
    (due at B at 10:00) and today's (left A at 08:00) are both under way;
    a date-less delay or vehicle applies to neither -- both rows stay
    schedule-only.
    """
    index = _index_from_zip_bytes(_feed(_LONG_DAILY))
    now = datetime(2026, 6, 10, 9, tzinfo=UTC)
    assert index.current_service_dates(["T"], now) == {}

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=2)], start=now, with_vehicles=True
        )
        assert _times(board) == [
            datetime(2026, 6, 10, 10, tzinfo=UTC),  # yesterday's run
            datetime(2026, 6, 11, 10, tzinfo=UTC),  # today's run
        ]
        assert all(row.predicted_departure is None for row in board)
        assert all(row.vehicle is None for row in board)

    _run(index, body, _dateless_message(now))


def test_a_dated_update_still_reaches_one_of_two_colliding_runs() -> None:
    """start_date is how a producer disambiguates colliding runs: a dated
    delay reaches exactly the run it names.
    """
    index = _index_from_zip_bytes(_feed(_LONG_DAILY))
    now = datetime(2026, 6, 10, 9, tzinfo=UTC)
    message = _dateless_message(now)
    message.entity[0].trip_update.trip.start_date = "20260609"

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals([ArrivalsQuery(["B"], limit=2)], start=now)
        assert [row.predicted_departure for row in board] == [
            datetime(2026, 6, 10, 10, 5, tzinfo=UTC),  # the named run, late
            None,
        ]

    _run(index, body, message)


def test_a_dateless_cancellation_of_colliding_runs_cancels_neither() -> None:
    """Conservative for cancellations too: with no way to tell which run
    is cancelled, both stay on the board as running; a dated one cancels
    its run, which stays on the board shown as cancelled.
    """
    now = datetime(2026, 6, 10, 9, tzinfo=UTC)
    both = [
        datetime(2026, 6, 10, 10, tzinfo=UTC),
        datetime(2026, 6, 11, 10, tzinfo=UTC),
    ]
    for message, expected in (
        (_cancellation(now), []),
        (_cancellation(now, "20260609"), both[:1]),
    ):

        async def body(
            handle: TransitFeedHandle, expected: list[datetime] = expected
        ) -> None:
            [board] = await handle.get_arrivals(
                [ArrivalsQuery(["B"], limit=None)],
                start=now,
                end=now + timedelta(days=1, hours=2),
            )
            assert _times(board) == both
            assert _canceled(board) == expected

        _run(_index_from_zip_bytes(_feed(_LONG_DAILY)), body, message)


def test_a_trip_longer_than_a_day_stays_undated_with_one_run_under_way() -> None:
    """At 10:30 yesterday's run has reached B and only today's is under
    way -- still, a trip longer than a day needs start_date: the date-less
    delay applies to no run.
    """
    index = _index_from_zip_bytes(_feed(_LONG_DAILY))
    now = datetime(2026, 6, 10, 10, 30, tzinfo=UTC)
    assert index.current_service_dates(["T"], now) == {}

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals([ArrivalsQuery(["B"], limit=1)], start=now)
        [row] = board
        assert row.scheduled_departure == datetime(2026, 6, 11, 10, tzinfo=UTC)
        assert row.predicted_departure is None

    _run(index, body, _dateless_message(now))


def test_a_forever_calendar_west_of_utc_caps_the_ceiling() -> None:
    """UTC-12, a calendar to 9999-12-31: that day's start can't be dated
    (its noon is past datetime's end), so the ceiling is the latest instant
    any scan reads to -- not an error, not a skipped service.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\n",
        timezone="Etc/GMT+12",
        calendar="DAILY,1,1,1,1,1,1,1,20260101,99991231",
    )
    index = _index_from_zip_bytes(feed)
    assert index.departures_ceiling(["A"]) == datetime(9999, 12, 1, tzinfo=UTC)
    index.close()


def test_the_window_itself_rejects_a_negative_grace() -> None:
    """Checked where the window is formed, before any index read."""
    with pytest.raises(ValueError, match="grace must not be negative"):
        transit_module._utc_window(
            datetime(2026, 6, 10, tzinfo=UTC), None, timedelta(hours=-2)
        )


_FLOOR = datetime(1, 1, 3, tzinfo=UTC)
_CEILING = datetime(9999, 12, 1, tzinfo=UTC)
_TICK = timedelta(microseconds=1)


@pytest.mark.parametrize(
    ("start", "grace", "accepted"),
    [
        # start - grace may sit exactly on the floor, not a tick before it.
        (_FLOOR, timedelta(0), True),
        (_FLOOR + timedelta(hours=1), timedelta(hours=1), True),
        (_FLOOR - _TICK, timedelta(0), False),
        (_FLOOR + timedelta(hours=1), timedelta(hours=1) + _TICK, False),
        # start must be before the ceiling, whatever grace reaches back.
        (_CEILING - _TICK, timedelta(0), True),
        (_CEILING - _TICK, timedelta(days=30), True),
        (_CEILING, timedelta(0), False),
        (_CEILING, timedelta(days=30), False),
    ],
)
def test_the_window_bounds_are_exactly_as_documented(
    start: datetime, grace: timedelta, accepted: bool
) -> None:
    """``start - grace`` no earlier than 0001-01-03 00:00 UTC and ``start``
    before 9999-12-01 00:00 UTC (excluded) -- the docstrings' and the
    message's words."""
    if accepted:
        assert transit_module._utc_window(start, None, grace) == (start, None)
    else:
        with pytest.raises(ValueError) as caught:
            transit_module._utc_window(start, None, grace)
        assert str(caught.value) == (
            "start - grace must be at or after 0001-01-03 00:00:00+00:00, and "
            "start before 9999-12-01 00:00:00+00:00; "
            f"got start={start!r}, grace={grace!r}"
        )


@given(
    start=st.datetimes(
        min_value=datetime(1, 1, 1),
        timezones=st.just(UTC),
    ),
    grace=st.timedeltas(min_value=timedelta(0), max_value=timedelta(days=10)),
)
@example(start=_FLOOR, grace=timedelta(0))
@example(start=_FLOOR, grace=_TICK)
@example(start=_CEILING - _TICK, grace=timedelta(days=1))
@example(start=_CEILING, grace=timedelta(days=1))
def test_the_window_accepts_exactly_the_documented_range(
    start: datetime, grace: timedelta
) -> None:
    """For any start and grace: accepted iff start - grace >= the floor and
    start < the ceiling."""
    try:
        opens = start - grace >= _FLOOR
    except OverflowError:  # reaches back past datetime itself
        opens = False
    expected = opens and start < _CEILING
    try:
        transit_module._utc_window(start, None, grace)
    except ValueError:
        assert not expected
    else:
        assert expected


def test_a_stop_time_longer_than_datetime_spans_crashes_nothing() -> None:
    """A garbage departure longer than timedelta can hold, on an unrelated
    trip, lands in no window: every dated query still answers.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nT,09:00:00,09:00:00,B,2\n"
        "G,99999999999:00:00,99999999999:00:00,X,1\n",
        trips="R,DAILY,T\nR,DAILY,G\n",
    )
    start = datetime(2026, 6, 10, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A", "X"], limit=1)], start=start
        )
        [arrivals] = await handle.get_arrivals(
            [ArrivalsQuery(["A", "X"], limit=1)], start=start
        )
        [trips] = await handle.get_upcoming_trips(
            [TripQuery("A", "B", limit=1)], start=start
        )
        assert (
            _times(scheduled)
            == _times(arrivals)
            == [datetime(2026, 6, 10, 8, tzinfo=UTC)]
        )
        assert [trip.scheduled_departure for trip in trips] == [
            datetime(2026, 6, 10, 8, tzinfo=UTC)
        ]

    _run(_index_from_zip_bytes(feed), body)


def _forever_feed() -> bytes:
    return _feed(
        "T,00:00:00,00:00:00,A,1\nT,01:00:00,01:00:00,B,2\n",
        calendar="DAILY,1,1,1,1,1,1,1,20260101,99991231",
    )


def test_a_delay_past_the_end_of_datetime_is_no_prediction() -> None:
    """A 33-day delay on the 9999-11-30 run lands in year 10000: that end
    has no predicted instant, and the rest of the board is untouched. (The
    last row any board shows is at 9999-12-01 00:00.)
    """
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    update = message.entity.add()
    update.id = "tu"
    update.trip_update.trip.trip_id = "T"
    update.trip_update.trip.start_date = "99991130"
    update.trip_update.delay = 33 * 86_400
    start = datetime(9999, 11, 29, tzinfo=UTC)
    last = datetime(9999, 11, 30, 1, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=None)],
            start=start,
            end=datetime(9999, 12, 31, 1, tzinfo=UTC),
        )
        assert _times(board) == [datetime(9999, 11, 29, 1, tzinfo=UTC), last]
        [row] = [row for row in board if row.scheduled_departure == last]
        assert row.predicted_departure is None

    _run(_index_from_zip_bytes(_forever_feed()), body, message)


def test_detour_times_past_the_end_of_datetime_are_untimed() -> None:
    """On the 9999-12-31 run, a replacement stop two days after its
    reference and a propagated two-day delay both land in year 10000: the
    replacement is not placed and the shifted call is untimed -- neither
    is a row, and nothing raises.
    """
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    entity.trip_modifications.selected_trips.add().trip_ids.append("T")
    entity.trip_modifications.service_dates.append("99991231")
    modification = entity.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 2 * 86_400
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "X"
    replacement.travel_time_to_stop = 2 * 86_400
    start = datetime(9999, 11, 30, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B", "X"], limit=None)],
            start=start,
            end=datetime(9999, 12, 31, 23, tzinfo=UTC),
        )
        times = _times(board)
        assert times[0] == datetime(9999, 11, 30, 1, tzinfo=UTC)
        assert all(row.stop_id == "B" for row in board)
        assert datetime(9999, 12, 31, 1, tzinfo=UTC) not in times

    _run(_index_from_zip_bytes(_forever_feed()), body, message)


def test_a_detour_placing_nothing_on_its_day_leaves_the_run_scheduled() -> None:
    """A stop X inserted before B, 33 days after A, is placed on the
    ordinary day the detour is learned on, but on the 9999-11-30 run it
    lands in year 10000 and is not: that run, rebuilt as the window reaches
    it, is unchanged, so it stays on its schedule -- no realtime row.
    """
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    entity.trip_modifications.selected_trips.add().trip_ids.append("T")
    entity.trip_modifications.service_dates.append("99991130")
    modification = entity.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "X"
    replacement.travel_time_to_stop = 33 * 86_400
    start = datetime(9999, 11, 30, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["A", "B", "X"], limit=None)],
            start=start,
            end=start + timedelta(hours=2),
        )
        assert [(row.stop_id, row.realtime) for row in board] == [
            ("A", False),
            ("B", False),
        ]
        assert _times(board) == [start, start + timedelta(hours=1)]

    _run(_index_from_zip_bytes(_forever_feed()), body, message)


def test_a_year_one_calendar_west_of_utc_crashes_nothing() -> None:
    """UTC, a calendar from 0001-01-01, and a trip whose only stop time is
    garbage (30,000,000 hours): every run is still to come, the earliest
    -- 0001-01-01's -- nearest. Finding it subtracts nothing from that
    date, and a date-less update for it leaves the rest of the board alone.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nG,30000000:00:00,30000000:00:00,X,1\n",
        trips="R,DAILY,T\nR,DAILY,G\n",
        calendar="DAILY,1,1,1,1,1,1,1,00010101,20991231",
    )
    index = _index_from_zip_bytes(feed)
    now = datetime(2026, 6, 10, 7, tzinfo=UTC)
    assert index.current_service_dates(["G"], now) == {"G": date(1, 1, 1)}

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals([ArrivalsQuery(["A"], limit=1)], start=now)
        assert _times(board) == [datetime(2026, 6, 10, 8, tzinfo=UTC)]

    _run(index, body, _dateless_message(now, "G"))


def test_a_scan_starting_on_year_one_places_long_reach_rows() -> None:
    """UTC, service from 0001-01-01 with a 95-hour (scanned) and a
    100-hour (placed) departure: a board from 0001-01-03 scans from
    0001-01-01 itself, and placing rows before that day must not reach
    for a day before year 1.
    """
    feed = _feed(
        "L,95:00:00,95:00:00,A,1\nL,100:00:00,100:00:00,B,2\n",
        trips="R,DAILY,L\n",
        calendar="DAILY,1,1,1,1,1,1,1,00010101,00010131",
    )
    start = datetime(1, 1, 3, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["A", "B"], limit=2)], start=start
        )
        assert _times(board) == [
            datetime(1, 1, 4, 23, tzinfo=UTC),  # 0001-01-01 + 95h
            datetime(1, 1, 5, 4, tzinfo=UTC),  # 0001-01-01 + 100h
        ]

    _run(_index_from_zip_bytes(feed), body)


def test_two_runs_under_way_across_a_short_day_name_neither() -> None:
    """New York's 2026-03-07 lasts 23 hours (03-08 starts at 23:00 EST). A
    23.5-hour trip's 03-07 run is still under way when 03-08's begins:
    between 04:00 and 04:30 UTC two runs are under way, equally near, so a
    date-less update names neither -- before and after, exactly one.
    """
    feed = _feed(
        "T,00:00:00,00:00:00,A,1\nT,23:30:00,23:30:00,B,2\n",
        timezone="America/New_York",
    )
    index = _index_from_zip_bytes(feed)
    both = datetime(2026, 3, 8, 4, 15, tzinfo=UTC)
    assert index.current_service_dates(["T"], both) == {}
    before = datetime(2026, 3, 8, 3, 55, tzinfo=UTC)
    assert index.current_service_dates(["T"], before) == {"T": date(2026, 3, 7)}
    after = datetime(2026, 3, 8, 4, 35, tzinfo=UTC)
    assert index.current_service_dates(["T"], after) == {"T": date(2026, 3, 8)}
    index.close()


def test_two_runs_to_come_on_a_skipped_date_name_neither() -> None:
    """Apia skipped 2011-12-30: that day and 12-31 start at the same
    instant, so a 12:00 run on each is equally near -- still to come at
    11:00 UTC on the 30th, 11 hours away. Neither is meant.
    """
    feed = _feed(
        "T,12:00:00,12:00:00,A,1\nT,13:00:00,13:00:00,B,2\n",
        timezone="Pacific/Apia",
        calendar="DAILY,1,1,1,1,1,1,1,20111229,20120102",
    )
    index = _index_from_zip_bytes(feed)
    now = datetime(2011, 12, 30, 11, tzinfo=UTC)
    assert index._service_day_start(date(2011, 12, 30)) == index._service_day_start(
        date(2011, 12, 31)
    )
    assert index.current_service_dates(["T"], now) == {}
    index.close()


def test_the_search_for_a_tying_run_never_crosses_a_long_gap() -> None:
    """A week of service in 2016 and one added date on 2026-11-09: the
    second run worth comparing with 11-09's is a day or two back at most,
    so the search reads a handful of days, not ten years of them.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nT,09:00:00,09:00:00,B,2\n",
        calendar="DAILY,1,1,1,1,1,1,1,20160101,20160107",
        extra={
            "calendar_dates.txt": "service_id,date,exception_type\nDAILY,20261109,1\n"
        },
    )
    index = _index_from_zip_bytes(feed)
    reads: list[date] = []
    active = index.active_service_ids

    def counted(day: date) -> set[str]:
        reads.append(day)
        return active(day)

    index.active_service_ids = counted  # type: ignore[method-assign]
    now = datetime(2026, 11, 10, 7, tzinfo=UTC)
    assert index.current_service_dates(["T"], now) == {"T": date(2026, 11, 9)}
    assert len(reads) < 10
    index.close()


@pytest.mark.parametrize(
    ("stop_times", "names_a_run"),
    [
        # Dwell at either end doesn't count: departs 00:30, arrives 24:20 --
        # 23h50, a day or less.
        ("T,00:00:00,00:30:00,A,1\nT,24:20:00,24:40:00,B,2\n", True),
        # Departs 00:00, arrives 24:00:01: just over a day.
        ("T,00:00:00,00:00:00,A,1\nT,24:00:01,24:00:01,B,2\n", False),
        # Arrives before it departs (times decreasing): no run.
        ("T,10:00:00,10:00:00,A,1\nT,09:00:00,09:00:00,B,2\n", False),
        # One call: it lasts its own dwell.
        ("T,10:00:00,10:05:00,A,1\n", True),
    ],
)
def test_a_trip_lasts_from_its_first_departure_to_its_last_arrival(
    stop_times: str, names_a_run: bool
) -> None:
    index = _index_from_zip_bytes(_feed(stop_times))
    now = datetime(2026, 6, 10, 12, tzinfo=UTC)
    assert bool(index.current_service_dates(["T"], now)) is names_a_run
    index.close()


@pytest.mark.parametrize(
    ("calendar", "dates"),
    [
        # A service only in calendar_dates: its first date is its earliest.
        ("OTHER,1,1,1,1,1,1,1,20260101,20261231", "SVC,20261109,1\nSVC,20261120,1\n"),
        # An added date before its calendar starts comes first.
        ("SVC,1,1,1,1,1,1,1,20261115,20261231", "SVC,20261109,1\n"),
    ],
)
def test_a_services_first_date_counts_every_source(calendar: str, dates: str) -> None:
    feed = _feed(
        "T,14:00:00,14:00:00,A,1\nT,15:00:00,15:00:00,B,2\n",
        calendar=calendar,
        trips="R,SVC,T\n",
        extra={"calendar_dates.txt": "service_id,date,exception_type\n" + dates},
    )
    index = _index_from_zip_bytes(feed)
    now = datetime(2026, 11, 10, 9, tzinfo=UTC)
    assert index.current_service_dates(["T"], now) == {"T": date(2026, 11, 9)}
    index.close()


def test_two_ended_runs_on_a_skipped_date_name_neither() -> None:
    """Apia's 2011-12-30 and 12-31 runs share one start, so they also end
    at the same instant: at 19:00 local on the 31st both ended six hours
    ago, equally near, and 2012-01-01's run belongs to a later day.
    """
    feed = _feed(
        "T,12:00:00,12:00:00,A,1\nT,13:00:00,13:00:00,B,2\n",
        timezone="Pacific/Apia",
        calendar="DAILY,1,1,1,1,1,1,1,20111229,20120102",
    )
    index = _index_from_zip_bytes(feed)
    now = datetime(2011, 12, 31, 5, tzinfo=UTC)
    assert index._service_day_of(now) == date(2011, 12, 31)
    assert index.current_service_dates(["T"], now) == {}
    index.close()


def test_the_tie_search_reaches_back_a_day_not_across_a_gap() -> None:
    """A 24-hour trip read at the instant its 11-09 run departs: the run
    before it would end right then, so a tie is possible and the search
    runs -- reading the day before, not ten years back to 2016.
    """
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nT,32:00:00,32:00:00,B,2\n",
        calendar="NEVER,0,0,0,0,0,0,0,20160101,20160101",
        trips="R,S,T\n",
        extra={
            "calendar_dates.txt": "service_id,date,exception_type\n"
            "S,20160101,1\nS,20261109,1\n"
        },
    )
    index = _index_from_zip_bytes(feed)
    reads: list[date] = []
    active = index.active_service_ids

    def counted(day: date) -> set[str]:
        reads.append(day)
        return active(day)

    index.active_service_ids = counted  # type: ignore[method-assign]
    now = datetime(2026, 11, 9, 8, tzinfo=UTC)
    assert index.current_service_dates(["T"], now) == {"T": date(2026, 11, 9)}
    assert len(reads) < 10
    index.close()


@pytest.mark.parametrize(
    ("start_time", "start_date", "applies"),
    [
        ("08:00:00", "20260610", True),  # its own start time, dated
        ("08:00:00", "", True),  # its own start time, date-less: current run
        ("08:05:00", "20260610", False),  # not its GTFS value: names no run
        ("", "20260610", True),  # omitted, as before
    ],
)
def test_a_plain_trip_named_with_its_own_start_time(
    start_time: str, start_date: str, applies: bool
) -> None:
    """GTFS-RT: a non-frequency trip's start_time "should either be omitted
    or be equal to the value in the GTFS feed" -- so naming T's first
    departure addresses T exactly as naming none does: the delay, the
    vehicle and the cancellation all land.
    """
    feed = _feed("T,08:00:00,08:00:00,A,1\nT,08:30:00,08:30:00,B,2\n")
    now = datetime(2026, 6, 10, 7, tzinfo=UTC)
    message = _dateless_message(now)
    for holder in (message.entity[0].trip_update.trip, message.entity[1].vehicle.trip):
        if start_time:
            holder.start_time = start_time
        if start_date:
            holder.start_date = start_date

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=1)], start=now, with_vehicles=True
        )
        [row] = board
        assert (row.delay_seconds == 300) is applies
        assert (row.vehicle is not None) is applies

    _run(_index_from_zip_bytes(feed), body, message)

    cancel = _cancellation(now, start_date or None)
    if start_time:
        cancel.entity[0].trip_update.trip.start_time = start_time

    async def cancelled(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=None)], start=now, end=now + timedelta(hours=2)
        )
        assert _times(board) == [datetime(2026, 6, 10, 8, 30, tzinfo=UTC)]
        assert [row.canceled for row in board] == [applies]

    _run(_index_from_zip_bytes(feed), cancelled, cancel)


def test_a_loop_trips_two_origin_calls_are_two_journeys() -> None:
    """A trip leaving the origin twice has two origin calls: two journeys,
    whichever read finds them."""
    feed = _feed(
        "T,08:00:00,08:00:00,A,1\nT,08:20:00,08:20:00,A,2\nT,09:00:00,09:00:00,B,3\n"
    )
    index = _index_from_zip_bytes(feed)
    now = datetime(2026, 6, 10, 7, tzinfo=UTC)
    journeys = index.upcoming_trips("A", "B", now, timedelta(hours=3))
    assert [trip.departure for trip in journeys] == [
        datetime(2026, 6, 10, 8, tzinfo=UTC),
        datetime(2026, 6, 10, 8, 20, tzinfo=UTC),
    ]
    later = index.upcoming_trips(
        "A", "B", now + timedelta(hours=1, minutes=10), timedelta(hours=1)
    )
    assert [trip.departure for trip in later] == [
        datetime(2026, 6, 10, 8, 20, tzinfo=UTC)
    ]
    index.close()


def test_plain_trip_starts_leave_out_what_is_not_a_plain_trip() -> None:
    index = _index_from_zip_bytes(
        _feed("T,08:00:00,08:00:00,A,1\nT,08:30:00,08:30:00,B,2\n")
    )
    assert index.plain_trip_starts([]) == {}
    assert index.plain_trip_starts(["NOPE"]) == {}
    assert index.plain_trip_starts(["T", "NOPE"]) == {"T": 8 * 3600}
    index.close()


def test_a_bare_vehicle_claim_wins_over_its_start_time_equivalent() -> None:
    """Two vehicles name T's run, one bare and one with T's own start time:
    as for TripUpdates, the bare claim is kept, not both dropped."""
    feed = _feed("T,08:00:00,08:00:00,A,1\nT,08:30:00,08:30:00,B,2\n")
    now = datetime(2026, 6, 10, 7, tzinfo=UTC)
    message = _dateless_message(now)
    other = message.entity.add()
    other.id = "vp2"
    other.vehicle.trip.trip_id = "T"
    other.vehicle.trip.start_time = "08:00:00"
    other.vehicle.vehicle.id = "BUS2"
    other.vehicle.position.latitude = 0
    other.vehicle.position.longitude = 0

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["B"], limit=1)], start=now, with_vehicles=True
        )
        [row] = board
        assert row.vehicle is not None and row.vehicle.vehicle_id == "BUS1"

    _run(_index_from_zip_bytes(feed), body, message)


def test_a_plain_trips_own_start_time_reaches_its_journey() -> None:
    """The same rule through get_upcoming_trips: a delay naming T's first
    departure lands on the journey."""
    feed = _feed("T,08:00:00,08:00:00,A,1\nT,08:30:00,08:30:00,B,2\n")
    now = datetime(2026, 6, 10, 7, tzinfo=UTC)
    message = _dateless_message(now)
    message.entity[0].trip_update.trip.start_time = "08:00:00"

    async def body(handle: TransitFeedHandle) -> None:
        [trips] = await handle.get_upcoming_trips(
            [TripQuery("A", "B", limit=1)], start=now
        )
        [trip] = trips
        assert trip.delay_seconds == 300

    _run(_index_from_zip_bytes(feed), body, message)


_STORABLE = 2**63 - 1  # SQLite's INTEGER


def _clock(secs: int) -> str:
    hours, rest = divmod(secs, 3600)
    return f"{hours}:{rest // 60:02}:{rest % 60:02}"


@given(
    first=st.integers(0, 10**6),
    span=st.integers(0, 10**6),
    start=st.integers(_STORABLE - 3 * 10**6, _STORABLE - 1),
)
@example(first=0, span=3600, start=_STORABLE - 3600)  # the last storable second
@example(first=0, span=3600, start=_STORABLE - 3599)  # one past it
def test_a_repetition_past_what_can_be_stored_fails_the_build_in_words(
    first: int, span: int, start: int
) -> None:
    """Every time was storable as read, but a frequency repetition adds its
    shift: the build fails naming the trip, not with an OverflowError at
    INSERT, and only when a repeated time can't be stored."""
    feed = _feed(
        f"T,{_clock(first)},{_clock(first)},A,1\n"
        f"T,{_clock(first + span)},{_clock(first + span)},B,2\n",
        extra={
            "frequencies.txt": "trip_id,start_time,end_time,headway_secs\n"
            f"T,{_clock(start)},{_clock(start + 1)},600\n"
        },
    )
    if start + span <= _STORABLE:  # the one repetition's last call
        _index_from_zip_bytes(feed).close()
    else:
        with pytest.raises(FeedParseError, match="frequency trip 'T'"):
            _index_from_zip_bytes(feed)
