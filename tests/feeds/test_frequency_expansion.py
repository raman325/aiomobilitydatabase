"""frequencies.txt repetitions, made at query time, answer as stored ones do.

The oracle expands a generated feed's frequencies.txt into the feed itself
-- every repetition written out as a plain trip under its
``{trip_id}#{start}`` id, by the spec's arithmetic alone (``start_time +
n * headway_secs`` while strictly before ``end_time``, a start two rows
share made once, by the row listed first) -- and every query on the
original feed must answer what the same query answers on the expanded
one, once a repetition's realtime identity (its template's id and its
start) is put back on it. The expanded feed's index is the materialized
behaviour itself: each repetition a stored trip, with stored calls.
"""

from __future__ import annotations

import dataclasses
import io
import random
import tempfile
import zipfile
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple
from zoneinfo import ZoneInfo

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds.static_index import (
    DatableCall,
    OnDemandRow,
    ScheduledDeparture,
    ScheduledTrip,
    SlotRun,
    StaticIndex,
    TripInstanceCalls,
    parse_gtfs_time,
    repetition_trip_id,
)

from tests.feeds.on_demand import repeated_rows
from tests.feeds.repetitions import concrete_trip_ids

_BASE_DAY = date(2026, 3, 6)  # a Friday; New York springs forward on the 8th
_DAYS = 6
_STOPS = ("S0", "S1", "S2", "S3")
_TEMPLATE_IDS = ("F1", "F2#7", "F3")


def _gtfs_time(secs: int) -> str:
    hours, rest = divmod(secs, 3600)
    minutes, seconds = divmod(rest, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def _zip_index(files: dict[str, str]) -> StaticIndex:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as fp:
        fp.write(buf.getvalue())
        zip_path = Path(fp.name)
    try:
        return StaticIndex.build(zip_path, ":memory:", "ds-freq", None)
    finally:
        zip_path.unlink(missing_ok=True)


class _Call(NamedTuple):
    """One stop_times.txt row, as cells."""

    sequence: int
    stop_id: str
    group_id: str
    arrival: str
    departure: str
    start_window: str
    end_window: str
    pickup: str
    drop_off: str
    timepoint: str
    headsign: str

    def cells(self, trip_id: str) -> str:
        return ",".join(
            (
                trip_id,
                self.arrival,
                self.departure,
                self.stop_id,
                str(self.sequence),
                self.group_id,
                self.start_window,
                self.end_window,
                self.pickup,
                self.drop_off,
                self.timepoint,
                self.headsign,
            )
        )


_STOP_TIMES_HEADER = (
    "trip_id,arrival_time,departure_time,stop_id,stop_sequence,"
    "location_group_id,start_pickup_drop_off_window,end_pickup_drop_off_window,"
    "pickup_type,drop_off_type,timepoint,stop_headsign\n"
)


class _Repetition(NamedTuple):
    template: str
    start: int
    exact_times: int | None
    headway: int


class _Feed(NamedTuple):
    files: dict[str, str]
    expanded: dict[str, str]
    repetitions: dict[str, _Repetition]
    trip_ids: list[str]  # every trip id the feed states, repetitions too
    sources: list[str]  # every trip id a producer could name
    base_day: date  # the first of the days queries ask about


def _exactness(cell: str) -> int | None:
    if not cell.strip("".join(map(chr, range(0x21)))):
        return 0
    return int(cell) if cell in ("0", "1") else None


def _draw_calls(rnd: random.Random) -> list[_Call]:
    """A frequency template: timed first fixed call, maybe a Flex call."""
    count = rnd.randint(1, 4)
    while True:
        clock = rnd.randint(0, 26 * 3600)
        times: list[tuple[int, int]] = []
        for _ in range(count):
            dwell = rnd.choice((0, 30, 90))
            times.append((clock, clock + dwell))
            clock += dwell + rnd.randint(120, 1800)
        if rnd.random() < 0.35:
            times.reverse()  # timed backwards: later calls before the anchor
        if rnd.random() < 0.3:
            i = rnd.randrange(count)
            # Departs long before it arrives: a repetition can time its
            # arrival while its departure falls before the day starts.
            times[i] = (times[i][1] + rnd.randint(600, 20_000), times[i][1])
        # No two calls share a time: every order the queries read is total.
        values = [secs for arrival, departure in times for secs in {arrival, departure}]
        if len(set(values)) == len(values):
            break
    calls: list[_Call] = []
    sequence = 0
    for i, (arrival, departure) in enumerate(times):
        sequence += rnd.randint(1, 3)
        arrival_cell, departure_cell = _gtfs_time(arrival), _gtfs_time(departure)
        if i and rnd.random() < 0.15:
            arrival_cell = departure_cell = ""  # an untimed stop
        elif rnd.random() < 0.15:
            arrival_cell = ""  # its departure stands in for its arrival
        calls.append(
            _Call(
                sequence,
                rnd.choice(_STOPS),
                "",
                arrival_cell,
                departure_cell,
                "",
                "",
                rnd.choice(("", "0", "1", "3")),
                rnd.choice(("", "0", "1", "3")),
                rnd.choice(("", "0", "1", "x")),
                rnd.choice(("", "", "Downtown")),
            )
        )
    if rnd.random() < 0.35:
        where = rnd.choice(("lead", "trail", "mid"))
        flex_sequence = {
            "lead": 0,
            "trail": sequence + 1,
            "mid": calls[0].sequence + 1,
        }[where]
        if where == "mid" and len(calls) > 1 and calls[1].sequence == flex_sequence:
            flex_sequence = sequence + 1
        opens = rnd.randint(0, 28 * 3600)
        calls.append(
            _Call(
                flex_sequence,
                "",
                "G1",
                "",
                "",
                _gtfs_time(opens),
                rnd.choice((_gtfs_time(opens + rnd.randint(0, 7200)), "")),
                rnd.choice(("", "2")),
                rnd.choice(("", "2")),
                "",
                "",
            )
        )
    return sorted(calls)


def _draw_rows(rnd: random.Random) -> list[tuple[int, int, int, str]]:
    """frequencies.txt rows: past 24:00, overlapping, empty, long-reaching,
    seconds apart, or many."""
    rows: list[tuple[int, int, int, str]] = []
    if rnd.random() < 0.1:  # many rows, a few repetitions each
        for _ in range(rnd.randint(10, 80)):
            start = rnd.randint(0, 30 * 3600)
            headway = rnd.randint(1, 900)
            span = headway * rnd.randint(1, 3) - rnd.randint(0, headway - 1)
            rows.append((start, start + span, headway, rnd.choice(("", "0", "1"))))
        return rows
    for _ in range(rnd.randint(1, 3)):
        exact = rnd.choice(("", "0", "1", "x"))
        if rnd.random() < 0.1:  # a headway of seconds
            headway = rnd.randint(1, 30)
            start = rnd.randint(0, 30 * 3600)
            rows.append((start, start + rnd.randint(1, 300), headway, exact))
            continue
        if rnd.random() < 0.15:  # repetitions reaching days past their day
            headway = rnd.randint(36_000, 200_000)
            start = rnd.randint(0, 30 * 3600)
            rows.append((start, start + headway * rnd.randint(1, 4), headway, exact))
            continue
        start = 0 if rnd.random() < 0.25 else rnd.randint(0, 30 * 3600)
        headway = rnd.randint(300, 5400)
        span = (
            headway * rnd.randint(0, 6)
            if rnd.random() < 0.5
            else rnd.randint(-600, 6 * 3600)
        )
        rows.append((start, max(0, start + span), headway, exact))
        if rnd.random() < 0.3:  # a start the row above holds too
            rows.append((start, start + rnd.randint(1, 4 * 3600), headway * 2, "1"))
        if rnd.random() < 0.15:
            rows.append(rows[-1])
    return rows


def _starts(rows: list[tuple[int, int, int, str]]) -> dict[int, tuple[int, str]]:
    """Each repetition start, with the (headway, exact_times) of its row."""
    found: dict[int, tuple[int, str]] = {}
    for start, end, headway, exact in rows:
        repetition = start
        while repetition < end:
            found.setdefault(repetition, (headway, exact))  # the first row wins
            repetition += headway
    return found


def _stored(cell: str) -> int | None:
    return parse_gtfs_time(cell) if cell else None


def _moved(cell: str, shift: int) -> str:
    secs = _stored(cell)
    return "" if secs is None or secs + shift < 0 else _gtfs_time(secs + shift)


def _repeated(call: _Call, trip_id: str, shift: int, exact: int | None) -> str:
    """One call of a repetition, written as a plain trip's."""
    arrival = call.arrival or call.departure
    departure = call.departure or call.arrival
    timepoint = call.timepoint if exact == 1 else {0: "0", None: "x"}[exact]
    if call.group_id:
        timepoint = ""
    return call._replace(
        arrival=_moved(arrival, shift),
        departure=_moved(departure, shift),
        start_window=_moved(call.start_window, shift),
        end_window=_moved(call.end_window, shift),
        timepoint=timepoint,
    ).cells(trip_id)


type _Template = tuple[list[_Call], list[tuple[int, int, int, str]]]


def _gtfs_date(day: date) -> str:
    return f"{day.year:04d}{day.month:02d}{day.day:02d}"


def _draw_feed(  # noqa: PLR0915 -- one draw per feed file, kept in file order
    rnd: random.Random,
    given: Sequence[_Template] | None = None,
    base_day: date = _BASE_DAY,
) -> _Feed:
    """Draw a feed, or one with the ``given`` frequency templates (calls, rows).

    Its service runs ``_DAYS`` days from ``base_day`` -- or, one time in
    five, years either side of them (a long calendar), within datetime's.
    """
    timezone = rnd.choice(("UTC", "America/New_York"))
    weekdays = [rnd.choice(("0", "1")) for _ in range(7)]
    weekdays[rnd.randrange(7)] = "1"
    first, last = base_day, base_day + timedelta(days=_DAYS - 1)
    if given is None and rnd.random() < 0.2:
        first -= timedelta(days=min(rnd.randint(1, 4000), (first - date.min).days))
        last += timedelta(days=min(rnd.randint(1, 4000), (date.max - last).days))
    end_day = _gtfs_date(last)
    start_day = _gtfs_date(first)
    calendar = (
        "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
        "start_date,end_date\n"
        f"WK,{','.join(weekdays)},{start_day},{end_day}\n"
        f"ALL,1,1,1,1,1,1,1,{start_day},{end_day}\n"
    )
    removed = _gtfs_date(base_day + timedelta(days=rnd.randrange(_DAYS)))
    calendar_dates = "service_id,date,exception_type\n"
    if given is None:
        calendar_dates += f"ALL,{removed},2\n"

    trips: list[str] = []
    stop_times: list[str] = []
    expanded_trips: list[str] = []
    expanded_stop_times: list[str] = []
    frequencies: list[str] = []
    repetitions: dict[str, _Repetition] = {}
    trip_ids: list[str] = []
    sources: list[str] = []

    def trip_row(trip_id: str, row: tuple[str, ...]) -> str:
        return ",".join((row[0], row[1], trip_id, *row[2:]))

    templates = (
        list(_TEMPLATE_IDS[: len(given)])
        if given is not None
        else rnd.sample(_TEMPLATE_IDS, rnd.randint(1, len(_TEMPLATE_IDS)))
    )
    for n, template in enumerate(templates):
        calls, rows = (
            given[n] if given is not None else (_draw_calls(rnd), _draw_rows(rnd))
        )
        if given is None and rnd.random() < 0.1:
            rows = [(start, start, headway, exact) for start, _, headway, exact in rows]
        fields = (
            rnd.choice(("R1", "R2")),
            "ALL" if given is not None else rnd.choice(("WK", "ALL")),
            rnd.choice(("", "North")),
            rnd.choice(("", "0", "1")),
            rnd.choice(("", "1", "2")),
        )
        orphan = given is None and rnd.random() < 0.1  # calls, no trips.txt row
        if not orphan:
            trips.append(trip_row(template, fields))
            expanded_trips.append(trip_row(template, fields))
            trip_ids.append(template)
        sources.append(template)
        stop_times.extend(call.cells(template) for call in calls)
        frequencies.extend(
            f"{template},{_gtfs_time(start)},{_gtfs_time(end)},{headway},{exact}"
            for start, end, headway, exact in rows
        )
        fixed = [call for call in calls if not call.group_id]
        anchor = _stored(fixed[0].departure or fixed[0].arrival)
        assert anchor is not None
        for start, (headway, exact_cell) in sorted(_starts(rows).items()):
            exact = _exactness(exact_cell)
            trip_id = f"{template}#{start}"
            repetitions[trip_id] = _Repetition(template, start, exact, headway)
            if not orphan:
                expanded_trips.append(trip_row(trip_id, fields))
                trip_ids.append(trip_id)
            expanded_stop_times.extend(
                _repeated(call, trip_id, start - anchor, exact) for call in calls
            )
    # Plain trips, some with ids a repetition's could have but doesn't.
    plain_ids = ["P1", "P2"]
    for template in templates:
        held = [r.start for r in repetitions.values() if r.template == template]
        plain_ids.append(f"{template}#{max(held, default=0) + 1}")
        if held:
            plain_ids.append(f"{template}#0{rnd.choice(held)}")
    for trip_id in plain_ids:
        if given is not None or rnd.random() < 0.3:
            continue
        fields = (rnd.choice(("R1", "R2")), rnd.choice(("WK", "ALL")), "", "0", "")
        trips.append(trip_row(trip_id, fields))
        expanded_trips.append(trip_row(trip_id, fields))
        trip_ids.append(trip_id)
        sources.append(trip_id)
        clock = rnd.randint(0, 30 * 3600)
        for sequence, stop_id in enumerate(rnd.sample(_STOPS, rnd.randint(1, 3))):
            row = _Call(
                sequence,
                stop_id,
                "",
                _gtfs_time(clock),
                _gtfs_time(clock + 30),
                "",
                "",
                "",
                "",
                "",
                "",
            ).cells(trip_id)
            stop_times.append(row)
            clock += rnd.randint(300, 3600)

    common = {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\n"
            f"A1,T,https://e.com,{timezone}\n"
        ),
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n"
        + "".join(f"{stop},Stop {stop},0,0\n" for stop in _STOPS),
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_type\n"
            "R1,1,One,3\nR2,2,Two,3\n"
        ),
        "calendar.txt": calendar,
        "calendar_dates.txt": calendar_dates,
    }
    trips_header = (
        "route_id,service_id,trip_id,trip_headsign,direction_id,wheelchair_accessible\n"
    )
    files = {
        **common,
        "trips.txt": trips_header + "".join(f"{row}\n" for row in trips),
        "stop_times.txt": _STOP_TIMES_HEADER
        + "".join(f"{row}\n" for row in stop_times),
        "frequencies.txt": "trip_id,start_time,end_time,headway_secs,exact_times\n"
        + "".join(f"{row}\n" for row in frequencies),
    }
    template_ids = set(templates)
    expanded = {
        **common,
        "trips.txt": trips_header + "".join(f"{row}\n" for row in expanded_trips),
        "stop_times.txt": _STOP_TIMES_HEADER
        + "".join(
            f"{row}\n"
            for row in [
                *(row for row in stop_times if row.split(",")[0] not in template_ids),
                *expanded_stop_times,
            ]
        ),
    }
    return _Feed(files, expanded, repetitions, trip_ids, sources, base_day)


class _Pair(NamedTuple):
    """The two indexes, and how to read the expanded one's answers."""

    lazy: StaticIndex
    stored: StaticIndex
    repetitions: dict[str, _Repetition]

    def identity(self, value: Any) -> Any:
        """Put each repetition's realtime identity back on a stored answer."""
        if isinstance(value, list):
            return [self.identity(item) for item in value]
        if isinstance(value, SlotRun):
            return value._replace(run=self.identity(value.run))
        repetition = self.repetitions.get(getattr(value, "trip_id", ""))
        if repetition is None:
            return value
        if isinstance(value, OnDemandRow):
            exact = {0: False, 1: True}.get(repetition.exact_times)
            return value._replace(exact_times=exact)
        if isinstance(value, ScheduledDeparture | ScheduledTrip | TripInstanceCalls):
            return dataclasses.replace(
                value,
                source_trip_id=repetition.template,
                start_secs=repetition.start,
            )
        return value


def _instant(rnd: random.Random, base_day: date) -> datetime:
    """An instant from the day before ``base_day`` to days after the feed's."""
    start = datetime.combine(base_day, datetime.min.time(), tzinfo=UTC)
    room = (datetime.max.replace(tzinfo=UTC) - start) // timedelta(seconds=1)
    return start + timedelta(
        seconds=rnd.randint(-86_400, min((_DAYS + 3) * 86_400, room))
    )


def _days(base_day: date) -> list[date]:
    """The days queries name: the feed's own, and one either side (if any)."""
    room = (date.max - base_day).days
    return [
        base_day + timedelta(days=offset)
        for offset in range(-1, _DAYS + 1)
        if offset <= room
    ]


def _check_windows(pair: _Pair, rnd: random.Random, base_day: date) -> None:
    lazy, stored = pair.lazy, pair.stored
    for _ in range(3):
        now = _instant(rnd, base_day)
        lookahead = timedelta(seconds=rnd.randint(0, 40 * 3600))
        grace = rnd.choice((timedelta(0), timedelta(hours=1)))
        stops = rnd.sample(_STOPS, rnd.randint(1, len(_STOPS)))
        routes = rnd.choice((None, ["R1"], ["R2", "R1"], []))
        headsigns = rnd.choice((None, ["Downtown"], ["North", "Downtown"]))
        limit = rnd.choice((None, 1, 3))
        assert lazy.upcoming_departures(
            stops, routes, now, lookahead, limit, grace=grace, headsigns=headsigns
        ) == pair.identity(
            stored.upcoming_departures(
                stops, routes, now, lookahead, limit, grace=grace, headsigns=headsigns
            )
        )
        origin, destination = rnd.choice(_STOPS), rnd.choice(_STOPS)
        assert lazy.upcoming_trips(
            origin, destination, now, lookahead, grace=grace
        ) == pair.identity(
            stored.upcoming_trips(origin, destination, now, lookahead, grace=grace)
        )
        assert lazy.departures_ceiling(stops, routes, headsigns) == (
            stored.departures_ceiling(stops, routes, headsigns)
        )
        assert lazy.journeys_ceiling(origin, destination) == (
            stored.journeys_ceiling(origin, destination)
        )


def _check_runs(pair: _Pair, feed: _Feed, rnd: random.Random) -> None:
    lazy, stored = pair.lazy, pair.stored
    days = _days(feed.base_day)
    named = [*feed.trip_ids, "F1#x", "F1#", "nope", "F2#7#", "F3#-60"]
    instances = [
        (rnd.choice(named), rnd.choice(days)) for _ in range(rnd.randint(0, 12))
    ]
    # And runs of the last day, whose long-reaching times pass datetime's
    # last instant from a day near it.
    instances += [
        (trip_id, days[-1]) for trip_id in rnd.sample(named, min(len(named), 8))
    ]
    stops = rnd.sample(_STOPS, rnd.randint(1, len(_STOPS)))
    assert lazy.instance_trip_calls(instances) == pair.identity(
        stored.instance_trip_calls(instances)
    )
    assert lazy.run_days(instances) == stored.run_days(instances)
    assert lazy.instance_departures(instances, stops) == pair.identity(
        stored.instance_departures(instances, stops)
    )
    origin, destination = rnd.choice(_STOPS), rnd.choice(_STOPS)
    assert lazy.instance_trips(instances, origin, destination) == pair.identity(
        stored.instance_trips(instances, origin, destination)
    )
    assert lazy.routes_for_trips(named) == stored.routes_for_trips(named)
    assert lazy.trip_summaries(named) == stored.trip_summaries(named)
    now = _instant(rnd, feed.base_day)
    plain = [trip_id for trip_id in named if trip_id not in pair.repetitions]
    assert lazy.current_service_dates(named, now) == (
        stored.current_service_dates(plain, now)
    )
    assert lazy.plain_trip_starts(named) == stored.plain_trip_starts(plain)


def _check_places(pair: _Pair, rnd: random.Random, base_day: date) -> None:
    lazy, stored = pair.lazy, pair.stored
    for stop_id in _STOPS:
        assert lazy.routes_serving(stop_id) == stored.routes_serving(stop_id)
        assert lazy.headsigns_serving(stop_id) == stored.headsigns_serving(stop_id)
        assert lazy.headsigns_serving(stop_id, "R1") == (
            stored.headsigns_serving(stop_id, "R1")
        )
    for stops in ([], ["S0"], ["S1", "S3"], list(_STOPS)):
        assert lazy.route_ids_serving_stops(stops) == (
            stored.route_ids_serving_stops(stops)
        )
        assert lazy.headsigns_serving_stops(stops, ["R2"]) == (
            stored.headsigns_serving_stops(stops, ["R2"])
        )
        assert lazy.headsigns_serving_stops(stops) == (
            stored.headsigns_serving_stops(stops)
        )
        for routes in (None, ["R1"]):
            assert lazy.route_calls(stop_ids=stops, route_ids=routes) == (
                stored.route_calls(stop_ids=stops, route_ids=routes)
            )
    assert lazy.route_calls(stop_ids=None, route_ids=["R1", "R2"]) == (
        stored.route_calls(stop_ids=None, route_ids=["R1", "R2"])
    )

    def by_call(rows: Iterable[OnDemandRow]) -> list[OnDemandRow]:
        return sorted(rows, key=lambda row: (row.trip_id, row.stop_sequence))

    calls = lazy.on_demand_rows([], ["G1"], list(_STOPS))
    # One row per call the feed states, however often its trip repeats.
    assert len(calls) <= sum(
        1
        for flex_table in ("flex_stop_times", "template_flex_stop_times")
        for _ in lazy._conn.execute(f"SELECT 1 FROM {flex_table}")
    )
    assert by_call(repeated_rows(calls)) == by_call(
        pair.identity(stored.on_demand_rows([], ["G1"], list(_STOPS)))
    )
    _check_on_demand_windows(pair, calls, rnd, base_day)


def _datable(row: OnDemandRow) -> DatableCall | None:
    """A call to date, as get_on_demand_windows picks them; None if not datable."""
    start, end = row.start_window_secs, row.end_window_secs
    if start is None or end is None or start > end:
        return None
    return DatableCall(
        trip_id=row.trip_id,
        stop_sequence=row.stop_sequence,
        service_id=row.service_id,
        start_window_secs=start,
        end_window_secs=end,
        pickup_booking_rule=None,
        drop_off_booking_rule=None,
        repetitions=row.repetitions,
    )


def _dated(
    index: StaticIndex,
    rows: list[OnDemandRow],
    start: datetime,
    end: datetime | None,
    limit: int | None,
) -> list[tuple[datetime, str, int, date, datetime]]:
    """Each dated window as (start, the run's trip id, stop_sequence, day, end)."""
    calls = [call for row in rows if (call := _datable(row)) is not None]
    return [
        (
            dated.window_start,
            calls[dated.call].trip_id
            if dated.start_secs is None
            else repetition_trip_id(calls[dated.call].trip_id, dated.start_secs),
            calls[dated.call].stop_sequence,
            dated.service_date,
            dated.window_end,
        )
        for dated in index.on_demand_windows(calls, start, end, limit)
    ]


def _check_on_demand_windows(
    pair: _Pair, calls: list[OnDemandRow], rnd: random.Random, base_day: date
) -> None:
    """Dated windows: a repetition's are those of its trip written out."""
    stored_calls = pair.stored.on_demand_rows([], ["G1"], list(_STOPS))
    for _ in range(3):
        # Half a second past one: a window ending in that second is gone.
        start = _instant(rnd, base_day) + rnd.choice(
            [timedelta(0), timedelta(seconds=0.5)]
        )
        latest = datetime.max.replace(tzinfo=UTC)
        end = rnd.choice(
            [
                None,
                min(latest - timedelta(hours=60), start)
                + timedelta(hours=rnd.randint(0, 60)),
            ]
        )
        limit = rnd.choice([1, 3, 40]) if end is None else rnd.choice([None, 2])
        assert _dated(pair.lazy, calls, start, end, limit) == _dated(
            pair.stored, stored_calls, start, end, limit
        )


def _check_realtime(pair: _Pair, feed: _Feed, rnd: random.Random) -> None:
    """The lookups realtime names runs by: a template's id and a start."""
    lazy, stored = pair.lazy, pair.stored
    by_template: dict[str, list[str]] = {}
    for trip_id, repetition in pair.repetitions.items():
        by_template.setdefault(repetition.template, []).append(trip_id)
    named = [*feed.sources, "nope"]
    expected_concrete = {
        source: sorted(
            trip_id
            for trip_id in (source, *by_template.get(source, ()))
            if trip_id in feed.trip_ids
        )
        for source in named
    }
    assert concrete_trip_ids(lazy, named) == {
        source: trips for source, trips in expected_concrete.items() if trips
    }
    for stops in (["S0"], ["S2", "S3"]):
        expected = {
            source
            for source in named
            if stored.trips_serving(by_template.get(source, [source]), stops)
        }
        assert lazy.trips_serving(named, stops) == expected
    days = _days(feed.base_day)
    keys: list[tuple[str, date | None, int | None]] = []
    for _ in range(12):
        source = rnd.choice(named)
        starts = [pair.repetitions[t].start for t in by_template.get(source, ())]
        secs = rnd.choice(
            [None, 0, 61, *starts, *(start + rnd.randint(1, 900) for start in starts)]
        )
        keys.append((source, rnd.choice([None, *days]), secs))
    assert lazy.rt_instances(keys) == [
        (instance, key)
        for key in keys
        for instance, _ in stored.rt_instances([_stored_key(pair, key)])
    ]
    assert lazy.slot_runs(keys) == _slot_runs(pair, by_template, keys)
    for source, day, secs in keys:
        if day is None:
            continue
        copy_start = rnd.randint(0, 30 * 3600)
        repetition = pair.repetitions.get(f"{source}#{secs}")
        if repetition is None or repetition.exact_times == 0:
            expected_copy = (
                None
                if repetition is not None or source in by_template
                else stored.copied_run(source, secs, day, copy_start)
            )
        else:
            expected_copy = pair.identity(
                stored.copied_run(f"{source}#{secs}", None, day, copy_start)
            )
        assert lazy.copied_run(source, secs, day, copy_start) == expected_copy


def _stored_key(
    pair: _Pair, key: tuple[str, date | None, int | None]
) -> tuple[str, date | None, int | None]:
    """The key naming the same run in the expanded feed: no start but its own."""
    source, day, secs = key
    if f"{source}#{secs}" in pair.repetitions:
        return f"{source}#{secs}", day, None
    if any(r.template == source for r in pair.repetitions.values()):
        return "no such trip", day, None  # a template's own row has no calls
    return key


def _past(when: datetime | None, shift: timedelta) -> datetime | None:
    """A call's time moved to a run's start; untimed past datetime's last."""
    if when is None or when > datetime.max.replace(tzinfo=when.tzinfo) - shift:
        return None
    return when + shift


def _slot_runs(
    pair: _Pair,
    by_template: dict[str, list[str]],
    keys: list[tuple[str, date | None, int | None]],
) -> dict[tuple[str, date | None, int | None], SlotRun]:
    """slot_runs, restated over the expanded feed's repetitions."""
    found: dict[tuple[str, date | None, int | None], SlotRun] = {}
    for key in keys:
        source, day, secs = key
        if day is None or secs is None:
            continue
        runs = sorted(pair.repetitions[t] for t in by_template.get(source, ()))
        starts = [run.start for run in runs]
        for n, run in enumerate(runs):
            end = min([run.start + run.headway, *starts[n + 1 : n + 2]])
            if run.exact_times == 0 and run.start <= secs < end:
                [*calls] = pair.stored.instance_trip_calls(
                    [(f"{source}#{run.start}", day)]
                )
                if calls:
                    shift = timedelta(seconds=secs - run.start)
                    moved = dataclasses.replace(
                        pair.identity(calls[0]),
                        trip_id=f"{source}#{secs}",
                        start_secs=secs,
                        calls=[
                            dataclasses.replace(
                                call,
                                arrival=_past(call.arrival, shift),
                                departure=_past(call.departure, shift),
                            )
                            for call in calls[0].calls
                        ],
                    )
                    found[key] = SlotRun(run.start, moved, end)
                break
    return found


def _check_skip(pair: _Pair, feed: _Feed, rnd: random.Random) -> None:
    """Repetitions left out by ``skip`` are those the stored answer drops."""
    templates = sorted({r.template for r in feed.repetitions.values()})
    skip: dict[tuple[str, date], list[tuple[int, int]]] = {}
    for _ in range(rnd.randint(0, 6) if templates else 0):
        template, day = rnd.choice(templates), rnd.choice(_days(feed.base_day))
        starts = [r.start for r in feed.repetitions.values() if r.template == template]
        lo = rnd.choice([*starts, rnd.randint(-100, 200_000)])
        hi = lo + rnd.choice([0, 1, 600, 5000, 100_000])
        skip.setdefault((template, day), []).append((lo, hi))

    def kept(rows: list[Any]) -> list[Any]:
        return [
            row
            for row in rows
            if (repetition := feed.repetitions.get(row.trip_id)) is None
            or not any(
                lo <= repetition.start <= hi
                for lo, hi in skip.get((repetition.template, row.service_date), ())
            )
        ]

    for _ in range(3):
        now = _instant(rnd, feed.base_day)
        lookahead = timedelta(seconds=rnd.randint(0, 40 * 3600))
        grace = rnd.choice((timedelta(0), timedelta(hours=1)))
        stops = rnd.sample(_STOPS, rnd.randint(1, len(_STOPS)))
        assert pair.lazy.upcoming_departures(
            stops, None, now, lookahead, None, grace=grace, skip=skip
        ) == kept(
            pair.identity(
                pair.stored.upcoming_departures(
                    stops, None, now, lookahead, None, grace=grace
                )
            )
        )
        origin, destination = rnd.choice(_STOPS), rnd.choice(_STOPS)
        assert pair.lazy.upcoming_trips(
            origin, destination, now, lookahead, grace=grace, skip=skip
        ) == kept(
            pair.identity(
                pair.stored.upcoming_trips(
                    origin, destination, now, lookahead, grace=grace
                )
            )
        )


# Days at datetime's ends too: around the last instant a scan reads
# (9999-12-01), runs whose times pass datetime's last (a calendar ending
# 9999-12-31), and days that start before its first or near it.
_BASE_DAYS = [
    _BASE_DAY,
    date(9999, 11, 27),
    date(9999, 12, 20),
    date(9999, 12, 26),
    date(1, 1, 4),
    date(1, 1, 5),
]


@pytest.mark.parametrize("base_day", _BASE_DAYS)
@settings(
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
@given(st.integers(0, 2**32))
def test_queries_answer_as_stored_repetitions_do(base_day: date, seed: int) -> None:
    """Every schedule query sees each repetition as if it were stored.

    Generated feeds hold exact_times 0, 1, empty and unparseable rows,
    spans past 24:00:00 and days past their service day, rows sharing
    starts (the first row listed wins one), rows with no repetition,
    headways of seconds, trips of many rows, calendars of years, templates
    timed backwards, departing before arriving, starting on Flex windows,
    with untimed stops, with no trips.txt row, and trip ids shaped like
    repetition ids that are none; days at datetime's ends included.
    """
    rnd = random.Random(seed)
    feed = _draw_feed(rnd, base_day=base_day)
    pair = _Pair(_zip_index(feed.files), _zip_index(feed.expanded), feed.repetitions)
    try:
        _check_windows(pair, rnd, base_day)
        _check_runs(pair, feed, rnd)
        _check_places(pair, rnd, base_day)
        _check_realtime(pair, feed, rnd)
        _check_skip(pair, feed, rnd)
    finally:
        pair.lazy.close()
        pair.stored.close()


def _call(sequence: int, stop_id: str, secs: int) -> _Call:
    """A fixed call arriving and departing at ``secs``."""
    time_cell = _gtfs_time(secs)
    return _Call(sequence, stop_id, "", time_cell, time_cell, *[""] * 6)


def _given_pair(*templates: _Template) -> tuple[_Pair, datetime]:
    """Index a feed of these templates both ways; and its first day's start."""
    feed = _draw_feed(random.Random(0), templates)
    pair = _Pair(_zip_index(feed.files), _zip_index(feed.expanded), feed.repetitions)
    timezone = feed.files["agency.txt"].split(",")[-1].strip()
    day = datetime.combine(_BASE_DAY, datetime.min.time(), tzinfo=ZoneInfo(timezone))
    return pair, day.astimezone(UTC)


def test_a_journey_needs_only_one_destination_call_timed() -> None:
    """A repetition rides to whichever destination call it times.

    Timed backwards, the template's two calls at S2 come before its anchor:
    starting at 01:00, a repetition times the first (09:00 less 9 hours)
    but not the second (08:30 less 9 hours falls before its day starts) --
    a journey all the same, to the one it times; from 01:30 on it times
    both, and rides to the one it reaches first.
    """
    calls = [
        _call(1, "S0", 36_000),
        _call(2, "S1", 34_200),
        _call(3, "S2", 32_400),
        _call(4, "S2", 30_600),
    ]
    pair, day = _given_pair((calls, [(0, 7200, 1800, "1")]))
    try:
        trips = pair.lazy.upcoming_trips("S0", "S2", day, timedelta(hours=3))
        assert [(trip.trip_id, trip.destination_stop_sequence) for trip in trips] == [
            ("F1#3600", 3),
            ("F1#5400", 4),
        ]
        assert trips == pair.identity(
            pair.stored.upcoming_trips("S0", "S2", day, timedelta(hours=3))
        )
        assert trips[0].is_first and trips[-1].is_last
        assert pair.lazy.journeys_ceiling("S0", "S2") == (
            pair.stored.journeys_ceiling("S0", "S2")
        )
    finally:
        pair.lazy.close()
        pair.stored.close()


def test_a_named_repetition_rides_only_where_it_times_both_ends() -> None:
    """A run named outright still needs its origin and destination timed.

    Timed backwards from its 10:00 anchor, the template's S0 call (09:00)
    falls before the day starts on the repetition starting at 00:00, and
    so does its S1 call (09:30); its S3 call (10:30) does not. Named by id,
    that repetition has no S0 journey (no departure) and no S2->S1 one (no
    arrival), while the one starting at 10:00 has both.
    """
    calls = [
        _call(1, "S2", 36_000),
        _call(2, "S0", 32_400),
        _call(3, "S1", 34_200),
        _call(4, "S3", 37_800),
    ]
    pair, _ = _given_pair((calls, [(0, 600, 600, "1"), (36_000, 36_600, 600, "1")]))
    instances = [("F1#0", _BASE_DAY), ("F1#36000", _BASE_DAY)]
    try:
        for origin, destination in (("S0", "S3"), ("S2", "S1")):
            trips = pair.lazy.instance_trips(instances, origin, destination)
            assert [trip.trip_id for trip in trips] == ["F1#36000"]
            assert trips == pair.identity(
                pair.stored.instance_trips(instances, origin, destination)
            )
    finally:
        pair.lazy.close()
        pair.stored.close()


def test_a_tie_between_destination_calls_reads_as_stored() -> None:
    """Two destination calls reached at once: a repetition picks as a trip does.

    The journeys query's MIN picks the destination call; a repetition's
    journey picks the same one a stored trip's would.
    """
    for first, second in ((2, 3), (3, 2)):
        calls = sorted(
            [
                _call(1, "S0", 36_000),
                _call(first, "S2", 36_600)._replace(headsign="A"),
                _call(second, "S2", 36_600)._replace(headsign="B"),
            ]
        )
        pair, day = _given_pair((calls, [(36_000, 36_001, 600, "1")]))
        try:
            trips = pair.lazy.upcoming_trips("S0", "S2", day, timedelta(hours=12))
            assert len(trips) == 1
            assert trips == pair.identity(
                pair.stored.upcoming_trips("S0", "S2", day, timedelta(hours=12))
            )
        finally:
            pair.lazy.close()
            pair.stored.close()


@pytest.mark.parametrize(
    ("since", "lookahead", "shown"),
    [
        (timedelta(hours=10, microseconds=500_000), timedelta(hours=1), False),
        (timedelta(hours=9, microseconds=500_000), timedelta(seconds=3599.5), True),
        (timedelta(hours=9, microseconds=500_000), timedelta(seconds=3599.4), False),
    ],
)
def test_a_window_ending_between_seconds_keeps_whole_seconds(
    since: timedelta, lookahead: timedelta, shown: bool
) -> None:
    """A repetition departs on a whole second: a window edge between two cuts there.

    One departing at 10:00:00 is before a window opening at 10:00:00.5, in
    one closing at 10:00:00.0, and after one closing at 09:59:59.9.
    """
    pair, day = _given_pair(([_call(1, "S0", 36_000)], [(36_000, 36_001, 600, "1")]))
    try:
        board = pair.lazy.upcoming_departures(["S0"], None, day + since, lookahead)
        assert [dep.trip_id for dep in board] == (["F1#36000"] if shown else [])
        assert board == pair.identity(
            pair.stored.upcoming_departures(["S0"], None, day + since, lookahead)
        )
        trips = pair.lazy.upcoming_trips("S0", "S0", day + since, lookahead)
        assert trips == []
    finally:
        pair.lazy.close()
        pair.stored.close()


def _flex_call(sequence: int, opens: int, closes: int) -> _Call:
    """A GTFS-Flex call at the stop group G1, open from ``opens`` to ``closes``."""
    return _Call(
        sequence,
        "",
        "G1",
        "",
        "",
        _gtfs_time(opens),
        _gtfs_time(closes),
        "2",
        "2",
        "",
        "",
    )


def test_windows_opening_together_are_ordered_by_their_run() -> None:
    """Two repetitions' windows opening at once sort by the run's own id.

    Repeating hourly for 26 hours, the trip's run starting at 24:00 one day
    opens its window at the moment the next day's run starting at 00:00
    does: ``F1#0`` comes before ``F1#86400``, as the two trips written out
    would.
    """
    template = (
        [_call(1, "S0", 0), _flex_call(2, 3600, 7200)],
        [(0, 93_600, 3600, "1")],
    )
    pair, day = _given_pair(template)
    try:
        start = day + timedelta(days=1, minutes=30)
        calls = pair.lazy.on_demand_rows([], ["G1"], [])
        stored_calls = pair.stored.on_demand_rows([], ["G1"], [])
        dated = _dated(pair.lazy, calls, start, start + timedelta(hours=1), None)
        assert [
            (run, service_date - _BASE_DAY) for _, run, _, service_date, _ in dated
        ] == [
            ("F1#82800", timedelta(0)),
            ("F1#0", timedelta(days=1)),
            ("F1#86400", timedelta(0)),
        ]
        assert dated == _dated(
            pair.stored, stored_calls, start, start + timedelta(hours=1), None
        )
    finally:
        pair.lazy.close()
        pair.stored.close()


@pytest.mark.parametrize(("past", "first"), [(0.0, "F1#0"), (0.5, "F1#3600")])
def test_a_window_ending_a_moment_before_the_start_is_not_dated(
    past: float, first: str
) -> None:
    """A window ending at 02:00:00 overlaps a read from 02:00:00, not 02:00:00.5.

    The run starting at 00:00 is open 01:00-02:00; the one at 01:00,
    02:00-03:00.
    """
    pair, day = _given_pair(
        ([_call(1, "S0", 0), _flex_call(2, 3600, 7200)], [(0, 7200, 3600, "1")])
    )
    try:
        start = day + timedelta(hours=2, seconds=past)
        calls = pair.lazy.on_demand_rows([], ["G1"], [])
        dated = _dated(pair.lazy, calls, start, None, 2)
        _, run, _, service_date, _ = dated[0]
        assert (run, service_date) == (first, _BASE_DAY)
        stored_calls = pair.stored.on_demand_rows([], ["G1"], [])
        assert dated == _dated(pair.stored, stored_calls, start, None, 2)
    finally:
        pair.lazy.close()
        pair.stored.close()
