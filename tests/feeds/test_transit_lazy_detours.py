"""A repeating trip's detour is rebuilt as queries reach it, exactly as if up front.

A TripModifications entity naming a frequency trip without start_times
selects every repetition on its days -- however many there are. Only the
runs a query can see are rebuilt: those with a call in a slice of its
window, and those whose scheduled rows it read (which the detour hides).
No answer may depend on that. Generated feeds check it against a reference
that rebuilds every selected run up front, and a trip repeating ten
billion times checks that no query pays for every repetition.
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
from google.transit import gtfs_realtime_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds import transit as transit_module
from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    StopArrival,
    TripQuery,
    UpcomingTrip,
)
from aiomobilitydatabase.feeds.rt import TripUpdateEntry
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.repetitions import concrete_trip_ids
from tests.feeds.test_gtfs_schedule_conformance import _feed
from tests.feeds.test_properties import _build_index_from_files
from tests.feeds.test_time_window_properties import _run

_DAY = date(2026, 7, 30)
_MIDNIGHT = datetime(2026, 7, 30, tzinfo=UTC)
_STOPS = "stop_id,stop_name,stop_lat,stop_lon\n" + "".join(
    f"S{n},{n},0,0\n" for n in range(4)
)
_HEADER = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
_TRIPS = "route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\nR,S,P,Plain\n"
_CALENDAR = (
    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
    "start_date,end_date\nS,1,1,1,1,1,1,1,20260728,20260801\n"
)
_BOARDS = [["S0"], ["S1"], ["S2"], ["S3"], ["POPUP"], ["S1", "POPUP"]]
_PAIRS = [("S0", "S3"), ("S0", "POPUP"), ("POPUP", "S3"), ("S1", "S2")]


def _clock(secs: int) -> str:
    return f"{secs // 3600:02d}:{secs % 3600 // 60:02d}:{secs % 60:02d}"


# -- generated feeds ---------------------------------------------------------


@st.composite
def _feeds(draw: st.DrawFn) -> dict[str, str]:
    """F repeats by frequencies.txt; P runs once a day.

    F's first call may dwell, so a repetition starting before the dwell
    ends leaves its first arrival untimed (the departure stands in); its
    second call may be untimed outright. Its rows may overlap, and mix
    exact and headway-based service.
    """
    base = draw(st.sampled_from([8 * 3600, 10 * 3600, 26 * 3600]))
    dwell = draw(st.sampled_from([0, 600, 3600]))
    second = (
        "," if draw(st.booleans()) else f"{_clock(base + 600)},{_clock(base + 600)}"
    )
    stop_times = (
        _HEADER
        + f"F,{_clock(base - dwell)},{_clock(base)},S0,1\n"
        + f"F,{second},S1,2\n"
        + f"F,{_clock(base + 1200)},{_clock(base + 1200)},S2,3\n"
        + f"F,{_clock(base + 1800)},{_clock(base + 1800)},S3,4\n"
        + "P,09:00:00,09:00:00,S0,1\nP,09:20:00,09:20:00,S2,2\n"
    )
    rows = draw(
        st.lists(
            st.tuples(
                st.sampled_from([0, 300, 5 * 3600, 7 * 3600 + 1800, 8 * 3600]),
                st.sampled_from([1800, 2 * 3600, 5 * 3600]),
                st.sampled_from([300, 900, 1800, 3600]),
                st.sampled_from(["0", "1", ""]),
            ),
            min_size=1,
            max_size=2,
        )
    )
    frequencies = "trip_id,start_time,end_time,headway_secs,exact_times\n" + "".join(
        f"F,{_clock(start)},{_clock(start + span)},{headway},{exact}\n"
        for start, span, headway, exact in rows
    )
    return _feed(
        stops=_STOPS,
        trips=_TRIPS,
        stop_times=stop_times,
        calendar=_CALENDAR,
        frequencies=frequencies,
    )


_DATES = st.sampled_from([-1, 0, 0, 1, 5])
_REPLACEMENT = st.tuples(
    st.sampled_from(["POPUP", "POPUP", "S1", "S3"]),
    st.one_of(st.none(), st.integers(-1800, 3600)),
)
_MODIFICATION = st.tuples(
    st.integers(1, 4),
    st.one_of(st.none(), st.integers(1, 4)),
    st.lists(_REPLACEMENT, max_size=2),
    st.sampled_from([0, 0, 60, -120, 900]),
)
_ENTITY = st.tuples(
    st.sampled_from(["F", "F", "F", "P"]),
    st.lists(_DATES, min_size=1, max_size=2),
    # No start_times (every repetition), a start, or a start that names none.
    st.sampled_from([None, None, "start", "garbage"]),
    st.lists(_MODIFICATION, min_size=1, max_size=2),
)
_UPDATE = st.tuples(
    st.sampled_from(["cancel", "delay"]),
    _DATES,
    st.sampled_from([0, 300, 5 * 3600, 7 * 3600 + 1800, 8 * 3600, 9 * 3600]),
)


def _message(
    entities: Sequence[tuple[Any, ...]],
    updates: Sequence[tuple[Any, ...]],
    starts: Sequence[int],
) -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    popup = message.entity.add()
    popup.id = "popup"
    popup.stop.stop_id = "POPUP"
    popup.stop.stop_lat = 34.0
    popup.stop.stop_lon = -118.0
    for n, (trip_id, offsets, start_choice, modifications) in enumerate(entities):
        entity = message.entity.add()
        entity.id = f"mod{n}"
        selection = entity.trip_modifications
        selection.selected_trips.add().trip_ids.append(trip_id)
        for offset in offsets:
            day = _DAY + timedelta(days=offset)
            selection.service_dates.append(day.strftime("%Y%m%d"))
        if start_choice == "start":
            selection.start_times.append(_clock(starts[n % len(starts)]))
        elif start_choice == "garbage":
            selection.start_times.append("99:99:99")
        for first, last, replacements, delay in modifications:
            modification = selection.modifications.add()
            modification.start_stop_selector.stop_sequence = first
            if last is not None:
                modification.end_stop_selector.stop_sequence = last
            modification.propagated_modification_delay = delay
            for stop_id, travel in replacements:
                replacement = modification.replacement_stops.add()
                replacement.stop_id = stop_id
                if travel is not None:
                    replacement.travel_time_to_stop = travel
    for n, (kind, offset, start) in enumerate(updates):
        entity = message.entity.add()
        entity.id = f"tu{n}"
        trip = entity.trip_update.trip
        trip.trip_id = "F"
        trip.start_date = (_DAY + timedelta(days=offset)).strftime("%Y%m%d")
        trip.start_time = _clock(start)
        if kind == "cancel":
            trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.CANCELED
        else:
            entity.trip_update.stop_time_update.add().stop_sequence = 3
            entity.trip_update.stop_time_update[0].departure.delay = 240
    return message


# -- the reference: every selected run, up front ------------------------------


def _up_front(handle: TransitFeedHandle) -> None:
    """Make ``handle`` rebuild every run its detours select, up front.

    Each named run rebuilt on its own day -- every repetition of a trip a
    detour names with no start among them -- and nothing left to rebuild
    as a query goes: the answer a lazy rebuild must give.
    """
    index = handle._index

    async def every_run(
        updates: Any,
        modifications: Sequence[Any],
        *,
        rt_stops: Any,
        stops_by_id: Any,
        wanted_stops: Any,
        window: Any,
    ) -> tuple[list[Any], list[Any]]:
        if not modifications:
            return [], []
        removed = (
            updates.canceled_trips | updates.deleted_trips | updates.replaced_trips
        )
        source_ids = sorted({trip for mod in modifications for trip in mod.trip_ids})
        concrete = concrete_trip_ids(index, source_ids)
        plain_starts = index.plain_trip_starts(source_ids)
        runs = {
            (trip_id, service_date)
            for mod in modifications
            for source_id in mod.trip_ids
            for trip_id in concrete.get(source_id, ())
            for service_date in mod.service_dates
        }
        no_update = TripUpdateEntry(
            stop_updates=(), delay_seconds=None, vehicle_id=None
        )
        trips: list[Any] = []
        for instance in index.instance_trip_calls(sorted(runs)):
            source = instance.source_trip_id
            applicable = transit_module._applicable(
                modifications,
                source,
                instance.service_date,
                instance.start_secs
                if instance.start_secs is not None
                else plain_starts.get(source),
            )
            run = (source, instance.service_date, instance.start_secs)
            if not applicable or run in removed:
                continue
            calls = transit_module._modified_calls(
                instance, applicable, rt_stops, stops_by_id
            )
            if calls == instance.calls:
                continue
            if not transit_module._run_reaches(calls, window):
                calls = []
            trips.append(
                transit_module._detoured_run(
                    instance, calls, updates.trips.pop(run, no_update)
                )
            )
        return trips, []

    handle._detoured_runs = every_run  # type: ignore[method-assign]


def _arrival(row: StopArrival) -> tuple[object, ...]:
    return (
        row.trip_id,
        row.stop_id,
        row.service_date,
        row.scheduled_arrival,
        row.scheduled_departure,
        row.predicted_departure,
        row.realtime,
        row.canceled,
        row.delay_seconds,
    )


def _journey(row: UpcomingTrip) -> tuple[object, ...]:
    return (
        row.trip_id,
        row.origin_stop_id,
        row.destination_stop_id,
        row.service_date,
        row.scheduled_departure,
        row.scheduled_arrival,
        row.predicted_departure,
        row.realtime,
        row.canceled,
    )


async def _answers(
    handle: TransitFeedHandle,
    message: gtfs_realtime_pb2.FeedMessage,
    window: dict[str, Any],
    limit: int | None,
) -> tuple[object, ...]:
    boards = await handle.get_arrivals(
        [ArrivalsQuery(stops, limit=limit) for stops in _BOARDS], **window
    )
    journeys = await handle.get_upcoming_trips(
        [TripQuery(origin, destination, limit=limit) for origin, destination in _PAIRS],
        **window,
    )
    stop_set = await handle.get_upcoming_trips(
        [
            TripQuery(
                origin_stop_ids=["S0", "POPUP"],
                destination_stop_ids=["S3", "POPUP"],
                limit=limit,
            )
        ],
        **window,
    )
    scopes = await handle._board_scopes(
        [(("S1", "POPUP"), None), (None, ("R",)), (("S3",), ("R",))], [message]
    )
    return (
        [[_arrival(row) for row in board] for board in boards],
        [[_journey(row) for row in rows] for rows in (*journeys, *stop_set)],
        [scope.entries for scope in scopes],
    )


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    files=_feeds(),
    entities=st.lists(_ENTITY, min_size=1, max_size=3),
    updates=st.lists(_UPDATE, max_size=2),
    start_minutes=st.integers(-24 * 60, 3 * 24 * 60),
    span=st.one_of(st.none(), st.sampled_from([30, 180, 24 * 60, 3 * 24 * 60])),
    limit=st.sampled_from([1, 3, 8]),
    grace=st.sampled_from([0, 60]),
)
def test_a_lazy_detour_answers_as_one_built_up_front(
    *,
    files: dict[str, str],
    entities: list[tuple[Any, ...]],
    updates: list[tuple[Any, ...]],
    start_minutes: int,
    span: int | None,
    limit: int,
    grace: int,
) -> None:
    """Boards, journeys and alert scopes, bounded and open-ended, read the
    same whether a repeating trip's detoured runs are rebuilt as each
    slice reaches them or all up front.
    """
    index = _build_index_from_files(files)
    starts = [
        start
        for start, _row in index.frequency_templates(["F"])["F"].repetitions.starts()
    ]
    message = _message(entities, updates, starts)
    start = _MIDNIGHT + timedelta(minutes=start_minutes)
    window: dict[str, Any] = {
        "start": start,
        "end": None if span is None else start + timedelta(minutes=span),
        "grace": timedelta(minutes=grace),
    }

    async def body(handle: TransitFeedHandle) -> tuple[object, object]:
        limited = await _answers(handle, message, window, limit)
        unlimited = (
            None if span is None else await _answers(handle, message, window, None)
        )
        _up_front(handle)
        assert await _answers(handle, message, window, limit) == limited
        if span is not None:
            assert await _answers(handle, message, window, None) == unlimited
        return limited, unlimited

    _run(index, body, message)


# -- a trip repeating ten billion times ---------------------------------------

# F repeats every minute for 600 billion seconds -- ten billion starts, the
# runs after year 9999 never existing -- on 07-29 .. 07-31. A detour of
# 07-30 with no start_times takes S1 out for POPUP, five minutes after S0,
# and delays the rest a minute.
_ENDLESS = _feed(
    stops=_STOPS,
    trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
    stop_times=_HEADER
    + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
    + "F,00:20:00,00:20:00,S2,3\n",
    calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
    "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260729,20260731\n",
    frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
    "F,00:00:00,166666666:40:00,60,1\n",
)


def _endless_detour() -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    popup = message.entity.add()
    popup.id = "popup"
    popup.stop.stop_id = "POPUP"
    popup.stop.stop_lat = 34.0
    popup.stop.stop_lon = -118.0
    entity = message.entity.add()
    entity.id = "mod"
    selection = entity.trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.append("20260730")
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = 60
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "POPUP"
    replacement.travel_time_to_stop = 300
    return message


def _run_of(day: date, at: datetime, offset_minutes: int) -> str:
    """Return the id of the run of ``day`` calling ``offset_minutes`` in at ``at``."""
    day_start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    secs = int((at - day_start).total_seconds()) - offset_minutes * 60
    return f"F#{secs}"


def test_a_detour_of_ten_billion_repetitions_costs_only_what_is_read() -> None:
    """Every query reads the minutes it shows, not the trip's ten billion
    starts: boards, journeys, departures and alert scopes come back at
    once, and right.
    """
    index = _build_index_from_files(_ENDLESS)
    assert index.frequency_templates(["F"])["F"].repetitions.latest_by(None) == (
        600_000_000_000 - 60
    )
    message = _endless_detour()
    noon = datetime(2026, 7, 30, 12, tzinfo=UTC)
    yesterday, today = date(2026, 7, 29), date(2026, 7, 30)
    timings: dict[str, float] = {}

    async def timed(name: str, call: Any) -> Any:
        began = time.perf_counter()
        result = await call
        timings[name] = time.perf_counter() - began
        return result

    async def body(handle: TransitFeedHandle) -> None:
        minute = timedelta(minutes=1)
        [removed, popup, kept] = await timed(
            "boards",
            handle.get_arrivals(
                [
                    ArrivalsQuery(["S1"], limit=2),
                    ArrivalsQuery(["POPUP"], limit=2),
                    ArrivalsQuery(["S2"], limit=2),
                ],
                start=noon,
            ),
        )
        # S1: today's runs no longer call; yesterday's still do, every minute.
        assert [(r.trip_id, r.scheduled_departure, r.realtime) for r in removed] == [
            (_run_of(yesterday, noon, 10), noon, False),
            (_run_of(yesterday, noon + minute, 10), noon + minute, False),
        ]
        # POPUP: five minutes after S0, today only, realtime's own call.
        assert [(r.trip_id, r.scheduled_departure, r.realtime) for r in popup] == [
            (_run_of(today, noon, 5), noon, True),
            (_run_of(today, noon + minute, 5), noon + minute, True),
        ]
        # S2: yesterday's run on time, today's a minute late, both at noon.
        assert sorted((r.trip_id, r.realtime) for r in kept) == sorted(
            [(_run_of(yesterday, noon, 20), False), (_run_of(today, noon, 21), True)]
        )
        [window] = await timed(
            "bounded board",
            handle.get_arrivals(
                [ArrivalsQuery(["POPUP"], limit=None)],
                start=noon,
                end=noon + 5 * minute,
                grace=timedelta(0),
            ),
        )
        assert [r.scheduled_departure for r in window] == [
            noon + n * minute for n in range(6)
        ]
        [to_popup, to_s1] = await timed(
            "journeys",
            handle.get_upcoming_trips(
                [TripQuery("S0", "POPUP", limit=2), TripQuery("S0", "S1", limit=2)],
                start=noon,
            ),
        )
        assert [(t.trip_id, t.scheduled_arrival) for t in to_popup] == [
            (_run_of(today, noon, 0), noon + 5 * minute),
            (_run_of(today, noon + minute, 0), noon + 6 * minute),
        ]
        assert [t.trip_id for t in to_s1] == [
            _run_of(yesterday, noon, 0),
            _run_of(yesterday, noon + minute, 0),
        ]
        [scheduled] = await timed(
            "departures",
            handle.get_scheduled_departures(
                [ArrivalsQuery(["S1"], limit=2)], start=noon
            ),
        )
        assert sorted(r.trip_id for r in scheduled) == sorted(
            [_run_of(yesterday, noon, 10), _run_of(today, noon, 10)]
        )
        [scope] = await timed(
            "alert scope",
            handle._board_scopes([(("POPUP",), ("R",))], [message]),
        )
        assert any(entry[-1] == "POPUP" for entry in scope.entries)

    _run(index, body, message)
    assert max(timings.values()) < 5, timings


def test_a_board_three_thousand_years_on_reads_only_the_days_the_feed_runs(
    monkeypatch: Any,
) -> None:
    """F's runs of 07-29 .. 07-31 2026 still call in year 5000. A board
    there reads those three days -- the only ones the feed runs -- not
    every day from 2026 to the window, of which none could run.
    """
    index = _build_index_from_files(_ENDLESS)
    noon = datetime(5000, 7, 30, 12, tzinfo=UTC)
    days: list[date] = []
    original = index.active_service_ids

    def counting(service_date: date) -> set[str]:
        days.append(service_date)
        return original(service_date)

    async def body(handle: TransitFeedHandle) -> None:
        monkeypatch.setattr(index, "active_service_ids", counting)
        [board] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1"], limit=3)], start=noon
        )
        assert sorted((r.service_date, r.scheduled_departure) for r in board) == [
            (date(2026, 7, day), noon) for day in (29, 30, 31)
        ]
        assert len(days) < 100, len(days)

    _run(index, body)


def test_a_lazy_detour_rebuilds_only_the_runs_a_query_reaches(
    monkeypatch: Any,
) -> None:
    """Cost, not just correctness: a two-minute board at POPUP rebuilds the
    runs calling there in those minutes (and the representative of their
    stretch), not one per repetition of the day.
    """
    index = _build_index_from_files(_ENDLESS)
    message = _endless_detour()
    noon = datetime(2026, 7, 30, 12, tzinfo=UTC)
    rebuilds: list[str] = []
    original = transit_module._modified_calls

    def counting(instance: Any, *args: Any, **kwargs: Any) -> Any:
        rebuilds.append(instance.trip_id)
        return original(instance, *args, **kwargs)

    async def body(handle: TransitFeedHandle) -> None:
        monkeypatch.setattr(transit_module, "_modified_calls", counting)
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=None)],
            start=noon,
            end=noon + timedelta(minutes=1),
            grace=timedelta(0),
        )
        assert len(board) == 2
        assert len(rebuilds) < 10, rebuilds

    _run(index, body, message)


# -- the ends of datetime -----------------------------------------------------


def _forever(frequencies: str) -> dict[str, str]:
    """F (S0, S1 ten minutes on, S2 twenty) every day up to 9999-12-31."""
    return _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,99991201,99991231\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        + frequencies,
    )


@pytest.mark.parametrize(
    ("frequencies", "delay", "travel"),
    [
        # Runs of the last day whose calls, or whose detour, pass year 10000.
        ("F,20:00:00,30:00:00,1200,1\n", 3 * 3600, 600),
        ("F,20:00:00,30:00:00,1200,1\n", -3 * 3600, -1800),
        # A detour moving times by more than a day: no start is safe.
        ("F,00:00:00,30:00:00,3600,0\n", 30 * 3600, 0),
        ("F,22:00:00,23:50:00,300,1\n", 0, 3600),
    ],
)
def test_a_lazy_detour_at_the_end_of_datetime_answers_as_one_built_up_front(
    frequencies: str, delay: int, travel: int
) -> None:
    """Near 9999-12-31 a run's times, moved by the detour, may have no
    instant: there each run is rebuilt on its own, and boards, journeys
    and scopes still read as if every run were built up front.
    """
    index = _build_index_from_files(_forever(frequencies))
    message = _endless_detour()
    entity = message.entity[1].trip_modifications
    del entity.service_dates[:]
    entity.service_dates.extend(["99991230", "99991231"])
    entity.modifications[0].propagated_modification_delay = delay
    entity.modifications[0].replacement_stops[0].travel_time_to_stop = travel
    # As late as a query can start: the scan reads on to the detoured days.
    start = datetime(9999, 11, 30, 23, tzinfo=UTC)

    async def answers(handle: TransitFeedHandle) -> tuple[object, ...]:
        bounded: dict[str, Any] = {
            "start": start,
            "end": datetime(9999, 12, 31, 23, 59, tzinfo=UTC),
        }
        boards = await handle.get_arrivals(
            [ArrivalsQuery(stops, limit=None) for stops in (["S1"], ["S2"], ["POPUP"])],
            **bounded,
        )
        open_ended = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=1000), ArrivalsQuery(["POPUP"], limit=40)],
            start=start,
        )
        journeys = await handle.get_upcoming_trips(
            [TripQuery("S0", "POPUP", limit=None), TripQuery("S0", "S2", limit=None)],
            **bounded,
        )
        scopes = await handle._board_scopes([(("POPUP", "S1"), None)], [message])
        return (
            [[_arrival(row) for row in board] for board in (*boards, *open_ended)],
            [[_journey(row) for row in rows] for rows in journeys],
            [scope.entries for scope in scopes],
        )

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await answers(handle)
        assert any(lazy[0])  # non-vacuous
        _up_front(handle)
        assert await answers(handle) == lazy

    _run(index, body, message)
