"""A repeating trip's detour is rebuilt as queries reach it, exactly as if up front.

A TripModifications entity naming a frequency trip without start_times
selects every repetition on its days -- however many there are. Only the
runs a query can see are rebuilt: those with a call it shows in a slice of
its window; the schedule of the runs the detour hides is not read at all.
No answer may depend on that. Generated feeds check it against a reference
that rebuilds every selected run up front, and a trip repeating ten
billion times checks that no query pays for every repetition.
"""

from __future__ import annotations

import bisect
import dataclasses
import random
from collections import Counter
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence, Set
from datetime import UTC, date, datetime, timedelta
from typing import Any, NamedTuple

import pytest
from google.transit import gtfs_realtime_pb2
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds import transit as transit_module
from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    StopArrival,
    TripQuery,
    UpcomingTrip,
)
from aiomobilitydatabase.feeds.rt import (
    TripModifications,
    trip_modifications_from_message,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds._steps import sql_ops_taken, steps_taken
from tests.feeds.test_gtfs_schedule_conformance import _feed
from tests.feeds.test_properties import _build_index_from_files
from tests.feeds.test_time_window_properties import _run, naive_detoured_runs

_DAY = date(2026, 7, 30)
_MIDNIGHT = datetime(2026, 7, 30, tzinfo=UTC)
_STOPS = "stop_id,stop_name,stop_lat,stop_lon\n" + "".join(
    f"S{n},{n},0,0\n" for n in range(4)
)
_HEADER = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
_CALENDAR = (
    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
    "start_date,end_date\nS,1,1,1,1,1,1,1,20260728,20260801\n"
)
_BOARDS = [["S0"], ["S1"], ["S2"], ["S3"], ["POPUP"], ["S1", "POPUP"]]
# Boards filtered by route or headsign, in the same batch as the rest:
# (stops, route_ids, headsigns).
_FILTERED: list[tuple[list[str], list[str] | None, list[str] | None]] = [
    (["S0", "S2"], None, ["Loop"]),
    (["S2"], None, ["Plain"]),
    (["POPUP", "S3"], None, ["Nowhere"]),
    (["S1", "POPUP"], ["X"], None),
    (["POPUP"], ["R"], ["Loop"]),
    (["S0", "S2"], ["R2"], None),
    (["S2", "POPUP"], None, ["Alt"]),
]
# More rows than any generated feed holds: a board never fills, and an
# open-ended one reads to its ceiling.
_NEVER_FILLS = 10_000
_PAIRS = [("S0", "S3"), ("S0", "POPUP"), ("POPUP", "S3"), ("S1", "S2")]


def _clock(secs: int) -> str:
    return f"{secs // 3600:02d}:{secs % 3600 // 60:02d}:{secs % 60:02d}"


# -- generated feeds ---------------------------------------------------------

# Where a feed's days fall: mid-calendar, or against either end of
# datetime -- the service day each entity's dates count from, and the
# calendar around it.
_REGIMES = {
    "2026": (_DAY, "20260728", "20260801"),
    "year 9999": (date(9999, 11, 29), "99991125", "99991231"),
    "year 1": (date(1, 1, 5), "00010101", "00010110"),
}
# Calls of F after its run's start (its first arrival, where it dwells,
# before), and P's departures in its day.
_F_CALLS = (-3600, -600, 0, 600, 1200, 1800)
_P_START = 9 * 3600


@st.composite
def _feeds(draw: st.DrawFn) -> tuple[str, dict[str, str]]:
    """F repeats by frequencies.txt; P runs once a day, on route R or R2.

    F's first call may dwell, so a repetition starting before the dwell
    ends leaves its first arrival untimed (the departure stands in); its
    second call may be untimed outright. Each of F's calls may refuse
    pickups or drop-offs, and S2 may carry its own headsign. Its rows may
    overlap, and mix exact and headway-based service. The calendar is one
    of :data:`_REGIMES` (returned with the files).
    """
    regime = draw(st.sampled_from(sorted(_REGIMES)))
    _day, first, last = _REGIMES[regime]
    base = draw(st.sampled_from([8 * 3600, 10 * 3600, 26 * 3600]))
    dwell = draw(st.sampled_from([0, 600, 3600, 3600]))
    timed = [
        (_clock(base - dwell), _clock(base)),
        ("", "") if draw(st.booleans()) else (_clock(base + 600),) * 2,
        (_clock(base + 1200),) * 2,
        (_clock(base + 1800),) * 2,
    ]
    flags = draw(st.lists(st.sampled_from(["", "1"]), min_size=8, max_size=8))
    headsign = draw(st.sampled_from(["", "", "Alt"]))
    stop_times = (
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence,"
        "pickup_type,drop_off_type,stop_headsign\n"
        + "".join(
            f"F,{arrival},{departure},S{n},{n + 1},{flags[2 * n]},"
            f"{flags[2 * n + 1]},{headsign if n == 2 else ''}\n"
            for n, (arrival, departure) in enumerate(timed)
        )
        + "P,09:00:00,09:00:00,S0,1,,,\nP,09:20:00,09:20:00,S2,2,,,\n"
    )
    rows = draw(
        st.lists(
            st.tuples(
                st.sampled_from([0, 0, 300, 300, 5 * 3600, 7 * 3600 + 1800, 8 * 3600]),
                st.sampled_from([1800, 2 * 3600, 5 * 3600]),
                st.sampled_from([300, 900, 1800, 3600]),
                st.sampled_from(["0", "1", "1", ""]),
            ),
            min_size=1,
            max_size=2,
        )
    )
    frequencies = "trip_id,start_time,end_time,headway_secs,exact_times\n" + "".join(
        f"F,{_clock(start)},{_clock(start + span)},{headway},{exact}\n"
        for start, span, headway, exact in rows
    )
    p_route = draw(st.sampled_from(["R", "R2"]))
    return regime, _feed(
        stops=_STOPS,
        routes="route_id,route_short_name,route_type\nR,R,3\nR2,R2,3\n",
        trips="route_id,service_id,trip_id,trip_headsign\n"
        f"R,S,F,Loop\n{p_route},S,P,Plain\n",
        stop_times=stop_times,
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        f"sunday,start_date,end_date\nS,1,1,1,1,1,1,1,{first},{last}\n",
        frequencies=frequencies,
    )


_DATES = st.sampled_from([-1, 0, 0, 1, 5])
# A replacement's travel time: often one placing it on the call grid,
# from its reference stop's arrival or departure -- so a window edged on a
# call edges on it too, whichever of the two a run keeps.
_REPLACEMENT = st.tuples(
    st.sampled_from(["POPUP", "POPUP", "S1", "S3"]),
    st.one_of(st.none(), st.sampled_from([0, 600, 1800]), st.integers(-1800, 3600)),
)
# A modification's start and end stop_sequence: one of the trip's calls,
# or 9, naming none -- so the modification, and an entity of only such,
# changes nothing.
_SELECTOR = st.sampled_from([1, 2, 3, 4, 1, 2, 3, 4, 9])
_MODIFICATION = st.tuples(
    _SELECTOR,
    st.one_of(st.none(), _SELECTOR),
    st.lists(_REPLACEMENT, max_size=2),
    st.sampled_from([0, 0, 60, -120, 900]),
)
# A run's start, as an entity or update names it: (which of F's starts,
# seconds into its slot) -- or P's own start, or one that names nothing.
# Which of F's starts: often among the first few, or one TripUpdates
# address by itself (see _Runs), so entities, updates and windows meet on
# one run.
_INDEX = st.one_of(
    st.integers(0, 3),
    st.integers(0, 1000),
    st.integers(0, 3).map(lambda n: ("aimed", n)),
)
_START = st.one_of(
    st.tuples(_INDEX, st.sampled_from([0, 0, 0, 1, 299, 899])),
    st.sampled_from(["plain", "garbage"]),
)
_ENTITY = st.tuples(
    st.sampled_from(["F", "F", "F", "P"]),
    st.lists(_DATES, min_size=1, max_size=2),
    # No start_times (every repetition), or a few.
    st.one_of(st.none(), st.none(), st.lists(_START, min_size=1, max_size=3)),
    st.lists(_MODIFICATION, min_size=1, max_size=2),
)
_UPDATE = st.tuples(
    st.sampled_from(["cancel", "delete", "replace", "delay", "delay"]),
    st.sampled_from(["F", "F", "F", "P"]),
    # A day of an entity (by its index), of the first detouring every run
    # of F, or one of its own.
    st.one_of(
        st.integers(0, 2),
        st.just("every"),
        _DATES.map(lambda offset: ("own", offset)),
    ),
    # Mostly a run's own start: one an entity may have named.
    st.one_of(st.tuples(_INDEX, st.just(0)), _START),
)


class _Runs(NamedTuple):
    """F's starts, and those TripUpdates address by themselves (``aimed``:
    an exact_times=1 row's; every start where there are none)."""

    starts: Sequence[int]
    aimed: Sequence[int]

    def start_of(self, index: Any) -> int:
        """The start ``_INDEX`` drew."""
        if isinstance(index, tuple):
            return self.aimed[index[1] % len(self.aimed)]
        return self.starts[index % len(self.starts)]


def _start_secs(start: Any, runs: _Runs) -> int | None:
    """The start ``_START`` drew, in seconds; None for one naming nothing."""
    if start == "plain":
        return _P_START
    if start == "garbage":
        return None
    index, into = start
    return runs.start_of(index) + into


def _day_of(when: Any, entities: Sequence[tuple[Any, ...]]) -> int:
    """The day (as an offset) an update's ``when`` drew."""
    if isinstance(when, tuple):
        return int(when[1])
    if when == "every":
        every = [entity for entity in entities if entity[0] == "F" and not entity[2]]
        return int((every or entities)[0][1][0])
    return int(entities[when % len(entities)][1][0])


def _message(
    day: date,
    entities: Sequence[tuple[Any, ...]],
    updates: Sequence[tuple[Any, ...]],
    runs: _Runs,
) -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    popup = message.entity.add()
    popup.id = "popup"
    popup.stop.stop_id = "POPUP"
    popup.stop.stop_lat = 34.0
    popup.stop.stop_lon = -118.0
    for n, (trip_id, offsets, listed, modifications) in enumerate(entities):
        entity = message.entity.add()
        entity.id = f"mod{n}"
        selection = entity.trip_modifications
        selection.selected_trips.add().trip_ids.append(trip_id)
        for offset in offsets:
            selection.service_dates.append(_yyyymmdd(day + timedelta(days=offset)))
        for start in listed or ():
            secs = _start_secs(start, runs)
            selection.start_times.append("99:99:99" if secs is None else _clock(secs))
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
    for n, update in enumerate(updates):
        _add_update(
            message.entity.add(id=f"tu{n}"), update, day, entities=entities, runs=runs
        )
    return message


def _add_update(
    entity: Any,
    update: tuple[Any, ...],
    day: date,
    *,
    entities: Sequence[tuple[Any, ...]],
    runs: _Runs,
) -> None:
    kind, trip_id, when, start = update
    trip = entity.trip_update.trip
    trip.trip_id = trip_id
    trip.start_date = _yyyymmdd(day + timedelta(days=_day_of(when, entities)))
    if (secs := _start_secs(start, runs)) is not None:
        trip.start_time = _clock(secs)
    relationship = gtfs_realtime_pb2.TripDescriptor
    if kind == "cancel":
        trip.schedule_relationship = relationship.CANCELED
    elif kind == "delete":
        trip.schedule_relationship = relationship.DELETED
    else:
        if kind == "replace":
            trip.schedule_relationship = relationship.REPLACEMENT
        stop_update = entity.trip_update.stop_time_update.add(stop_id="S2")
        stop_update.departure.delay = 240


def _yyyymmdd(day: date) -> str:
    return f"{day.year:04d}{day.month:02d}{day.day:02d}"


# -- the reference: every selected run, up front ------------------------------


def _up_front(handle: TransitFeedHandle) -> None:
    """Make ``handle`` rebuild every run its detours select, up front.

    Each named run rebuilt on its own day -- every repetition of a trip a
    detour names with no start among them -- and nothing left to rebuild
    as a query goes: the answer a lazy rebuild must give (see
    :func:`naive_detoured_runs`).
    """
    naive_detoured_runs(handle)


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
        [
            *(ArrivalsQuery(stops, limit=limit) for stops in _BOARDS),
            *(
                ArrivalsQuery(stops, routes, headsigns, limit=limit)
                for stops, routes, headsigns in _FILTERED
            ),
        ],
        **window,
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


# A window's start: free, or on the call grid -- a call of F's (by its
# run's start) or of P's, on a day -- less the span a scan slice ends at
# (2 h doubling, see transit._horizons) or none, give or take a second.
_GRID = st.tuples(
    _INDEX,
    st.sampled_from([*_F_CALLS, "P"]),
    st.integers(-1, 2),
    st.sampled_from([-1, 0, 0, 1]),
)
_WINDOW_START = st.one_of(
    st.integers(-24 * 3600, 3 * 24 * 3600),
    st.tuples(_GRID, st.sampled_from([None, 0, 1, 2, 3])),
)
_WINDOW_END = st.one_of(
    st.none(), st.sampled_from([30, 180, 24 * 60, 3 * 24 * 60]), _GRID
)
_FIRST_START = datetime(1, 1, 3, tzinfo=UTC)
_LAST_START = datetime(9999, 11, 30, 23, 59, 59, tzinfo=UTC)


def _on_grid(midnight: datetime, grid: tuple[Any, ...], runs: _Runs) -> datetime:
    index, call, days, nudge = grid
    secs = _P_START if call == "P" else runs.start_of(index) + call
    return midnight + timedelta(days=days, seconds=secs + nudge)


def _window(
    midnight: datetime,
    start: Any,
    end: Any,
    grace: int,
    runs: _Runs,
) -> dict[str, Any]:
    """The query window drawn, its start where a query may start."""
    if isinstance(start, int):
        at = midnight + timedelta(seconds=start)
    else:
        grid, doublings = start
        at = _on_grid(midnight, grid, runs)
        if doublings is not None:
            at -= timedelta(hours=2 * 2**doublings)
    at = min(max(at, _FIRST_START + timedelta(minutes=grace)), _LAST_START)
    return {
        "start": at,
        "end": None
        if end is None
        else at + timedelta(minutes=end)
        if isinstance(end, int)
        else _on_grid(midnight, end, runs),
        "grace": timedelta(minutes=grace),
    }


def _drawn(
    regime: str,
    entities: Sequence[tuple[Any, ...]],
    updates: Sequence[tuple[Any, ...]],
    start: Any,
    *,
    runs: _Runs,
    exact: Collection[int],
) -> list[str]:
    """Name what an example exercises, for the coverage guard.

    ``exact`` are F's starts made by an exact_times=1 row: TripUpdates
    address those runs themselves (others, by their slot).
    """
    seen = [f"regime {regime}", *(f"update {update[0]}" for update in updates)]
    if not isinstance(start, int):
        seen.append("window on the grid")
        if start[1] is not None:
            seen.append("window at a slice edge")
    if any(entity[2] for entity in entities):
        seen.append("listed starts")
    f_days = {
        offset for trip, offsets, _, _ in entities if trip == "F" for offset in offsets
    }
    every_days = {
        offset
        for trip, offsets, listed, _ in entities
        if trip == "F" and not listed
        for offset in offsets
    }
    for kind, trip, when, start_drawn in updates:
        offset = _day_of(when, entities)
        if (
            trip == "F"
            and offset in f_days
            and isinstance(start_drawn, tuple)
            and start_drawn[1] == 0
        ):
            seen.append("update on a detoured day's run")
            if (
                kind == "delay"
                and offset in every_days
                and runs.start_of(start_drawn[0]) in exact
            ):
                seen.append("prediction for a lazily detoured exact run")
    return seen


# Every kind the 150 examples must reach at least once. A random run's
# counts vary widely (one fell to 3 where a dozen seeds gave 20 or more),
# so a higher floor would fail by luck; missing a kind outright means the
# generator lost it.
_COVERAGE = (
    "regime 2026",
    "regime year 9999",
    "regime year 1",
    "update cancel",
    "update delete",
    "update replace",
    "update delay",
    "window on the grid",
    "window at a slice edge",
    "listed starts",
    "update on a detoured day's run",
    "realtime rows shown",
    "prediction for a lazily detoured exact run",
    "window edged on a named run's call",
    "window edged on a named run's call, before its dwell ends",
    "a later entity changing nothing",
    "entities naming one run by different starts",
)
# One more entity, naming one of F's first runs by its start (the last,
# so the run is its): it adds POPUP, timed from S0 (from its own call, or
# the next one's reference stop), in place of that call or before it --
# and a window edged on POPUP's time where S0's departure times it. A run
# starting before S0's dwell ends has no arrival there, so its departure
# stands in; a later run's arrival times it, a dwell earlier. (Which run
# -- mostly the last to start in the dwell --, S0's stop_sequence or the
# next, whether the call is replaced, POPUP's travel time -- up to two
# days, longer than F runs --, give or take a second, and the slice edge
# it is at, as on the grid: mostly none, as a
# slice reaching a dwell earlier finds the run by its arrival's time too.)
_EDGE = st.one_of(
    st.none(),
    st.tuples(
        st.sampled_from(["in the dwell", "in the dwell", "in the dwell", 0, 1]),
        st.sampled_from([1, 2]),
        st.booleans(),
        st.sampled_from([0, 600, 1800, 3600, 2 * 86400]),
        st.sampled_from([-1, 0, 0, 1]),
        st.sampled_from([None, None, None, 0, 1]),
    ),
)


# One more entity, naming a start a second or 299 seconds after the
# first an earlier entity names of F's (or two more, the first naming F's
# first start with the first entity's modifications): in that run's slot
# where F runs by headway, so two entities name one run by different
# starts, each with its own detour.
_ECHO = st.one_of(
    st.none(),
    st.tuples(
        st.sampled_from([1, 299]), st.lists(_MODIFICATION, min_size=1, max_size=2)
    ),
)


def _echoed(
    entities: Sequence[tuple[Any, ...]],
    later: int,
    modifications: list[tuple[Any, ...]],
) -> list[tuple[Any, ...]]:
    """The entities ``_ECHO`` draws.

    The last names a run of F an earlier entity names, ``later`` seconds
    on: the first start an entity names of F's, or else F's first run,
    named by one more entity with the first's modifications.
    """
    named = [
        ([], days, start)
        for trip, days, listed, _modifications in entities
        for start in (listed or () if trip == "F" else ())
        if isinstance(start, tuple)
    ]
    first = ([("F", [0], [(0, 0)], entities[0][3])], [0], (0, 0))
    lead, days, (index, into) = [*named, first][0]
    return [*lead, ("F", days, [(index, into + later)], modifications)]


def _overlaps(
    entities: Sequence[tuple[Any, ...]], runs: _Runs, template: Any
) -> list[str]:
    """Name the overlaps of entities an example draws, for the guard."""
    seen = []
    if any(
        all(
            first == 9 or (last is not None and (last == 9 or last < first))
            for first, last, _replacements, _delay in modifications
        )
        for _trip, _days, _listed, modifications in entities[1:]
    ):
        seen.append("a later entity changing nothing")
    by_slot: dict[int, set[tuple[int, int]]] = {}
    for n, (trip, _days, listed, _modifications) in enumerate(entities):
        for start in listed or () if trip == "F" else ():
            secs = None if start == "plain" else _start_secs(start, runs)
            slot = None if secs is None else template.repetitions.slot_of(secs)
            if slot is not None:
                by_slot.setdefault(slot, set()).add((n, secs))
    if any(
        len({n for n, _secs in named}) > 1 and len({secs for _n, secs in named}) > 1
        for named in by_slot.values()
    ):
        seen.append("entities naming one run by different starts")
    return seen


def test_a_lazy_detour_answers_as_one_built_up_front() -> None:
    """Boards, journeys and alert scopes, bounded and open-ended, filled
    or never filling, filtered or not, read the same whether a repeating
    trip's detoured runs are rebuilt as each slice reaches them -- their
    schedule never read -- or all built up front: against either end of
    datetime too, with runs named by start (in their slot, as plain
    trips), removed or predicted, and windows edged on the calls and
    slices. The examples must reach each of :data:`_COVERAGE`.
    """
    seen: Counter[str] = Counter()

    @settings(
        max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow]
    )
    @given(
        feed=_feeds(),
        entities=st.lists(_ENTITY, min_size=1, max_size=3),
        updates=st.lists(_UPDATE, max_size=2),
        start=_WINDOW_START,
        end=_WINDOW_END,
        aimed=st.one_of(
            st.none(), st.sampled_from(["cancel", "delete", "replace", "delay"])
        ),
        limit=st.sampled_from([1, 3, 8, _NEVER_FILLS]),
        grace=st.sampled_from([0, 60]),
        edge=_EDGE,
        echo=_ECHO,
    )
    def check(
        *,
        feed: tuple[str, dict[str, str]],
        entities: list[tuple[Any, ...]],
        updates: list[tuple[Any, ...]],
        aimed: str | None,
        start: Any,
        end: Any,
        limit: int,
        grace: int,
        edge: tuple[int | str, int, bool, int, int, int | None] | None,
        echo: tuple[int, list[tuple[Any, ...]]] | None,
    ) -> None:
        regime, files = feed
        if aimed is not None:
            # A detour of every run of F, with a prediction for one run
            # TripUpdates address by itself and a removal (or another
            # prediction) of the next: runs the lazy rebuild must leave to
            # them.
            _trip, days, _listed, modifications = entities[0]
            entities = [("F", days, None, modifications), *entities[1:]]
            updates = [
                ("delay", "F", "every", (("aimed", 0), 0)),
                (aimed, "F", "every", (("aimed", 1), 0)),
                *updates,
            ]
        day = _REGIMES[regime][0]
        midnight = datetime(day.year, day.month, day.day, tzinfo=UTC)
        index = _build_index_from_files(files)
        template = index.frequency_templates(["F"])["F"]
        repetitions = template.repetitions.starts()
        starts = [secs for secs, _row in repetitions]
        exact = {secs for secs, row in repetitions if row.exact_times == 1}
        runs = _Runs(starts, sorted(exact) or starts)
        # A repetition starting before its first call's dwell ends loses
        # that arrival: its departure stands in.
        dwell = template.repetitions.anchor - template.times[0]
        edged = []
        if echo is not None:
            entities = [*entities, *_echoed(entities, *echo)]
        if edge is not None:
            which, first, replaced, travel, nudge, doublings = edge
            if which == "in the dwell":
                which = max(bisect.bisect_left(starts, dwell) - 1, 0)
            modification = (first, first if replaced else None, [("POPUP", travel)], 0)
            entities = [*entities, ("F", [0], [(which, 0)], [modification])]
            # No grace: the window (or a slice) begins at POPUP's time.
            start, grace = ((which, travel, 0, nudge), doublings), 0
            edged.append("window edged on a named run's call")
            if runs.start_of(which) < dwell:
                edged.append(
                    "window edged on a named run's call, before its dwell ends"
                )
        message = _message(day, entities, updates, runs)
        window = _window(midnight, start, end, grace, runs)
        drawn = [
            *_drawn(regime, entities, updates, start, runs=runs, exact=exact),
            *edged,
            *_overlaps(entities, runs, template),
        ]

        async def body(handle: TransitFeedHandle) -> None:
            limited = await _answers(handle, message, window, limit)
            unlimited = (
                None
                if window["end"] is None
                else await _answers(handle, message, window, None)
            )
            if any(row[6] for board in limited[0] for row in board):
                drawn.append("realtime rows shown")
            _up_front(handle)
            assert await _answers(handle, message, window, limit) == limited
            if unlimited is not None:
                assert await _answers(handle, message, window, None) == unlimited

        _run(index, body, message)
        for name in drawn:
            event(name)
        seen.update(set(drawn))

    check()
    assert [name for name in _COVERAGE if not seen[name]] == []


def test_a_run_two_detours_select_takes_only_the_later_one_s() -> None:
    """One entity delays every repetition a minute from S1 on; a later
    one, naming the 08:30 run by start, moves it a minute early. A trip
    "MUST NOT" be assigned to two on one date; where a feed does, the run
    takes the later's detour alone -- a minute early, not the two summed
    -- as the later of two TripUpdates for a run wins. Every run around
    it takes the first's, their schedule left unread.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,09:00:00,600,1\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for entity_id, delay, start_time in (("every", 60, None), ("one", -60, "08:30:00")):
        entity = message.entity.add()
        entity.id = entity_id
        selection = entity.trip_modifications
        selection.selected_trips.add().trip_ids.append("F")
        selection.service_dates.append("20260730")
        if start_time is not None:
            selection.start_times.append(start_time)
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 1
        modification.propagated_modification_delay = delay
    window = {
        "start": _MIDNIGHT + timedelta(hours=8),
        "end": _MIDNIGHT + timedelta(hours=10),
    }

    async def board(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)], **window
        )
        return [_arrival(row) for row in rows]

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await board(handle)
        named = [row for row in lazy if row[0] == "F#30600"]
        assert [(row[4], row[6]) for row in named] == [
            (_MIDNIGHT + timedelta(hours=8, minutes=49), True)
        ]
        late = [row for row in lazy if row[0] != "F#30600"]
        assert all(row[4].minute % 10 == 1 and row[6] for row in late), late
        assert len(late) == 5
        _up_front(handle)
        assert await board(handle) == lazy

    _run(index, body, message)


def _popup_then_delay(
    popup: Sequence[tuple[str, Sequence[str]]],
    delay: Sequence[tuple[str, Sequence[str]]],
) -> gtfs_realtime_pb2.FeedMessage:
    """Entities, each as (trip, its days in July 2026), a trip ``F@08:10:00``
    naming one run by start: each of ``popup`` sends its trip by POPUP in
    S1's place, then each of ``delay`` holds its trip a minute from S1 on."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    for n, (trip, days) in enumerate([*popup, *delay]):
        selection = message.entity.add(id=f"mod{n}").trip_modifications
        trip_id, _, start = trip.partition("@")
        selection.selected_trips.add().trip_ids.append(trip_id)
        selection.service_dates.extend(f"202607{day}" for day in days)
        if start:
            selection.start_times.append(start)
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        if n < len(popup):
            modification.end_stop_selector.stop_sequence = 2
            replacement = modification.replacement_stops.add()
            replacement.stop_id = "POPUP"
            replacement.travel_time_to_stop = 300
        else:
            modification.propagated_modification_delay = 60
    return message


@pytest.mark.parametrize(
    ("popup", "delay"),
    [
        # P's run of 07-30: the later entity takes it.
        ([("P", ["30"])], [("P", ["30"])]),
        # The later takes 07-30's; the first still has 07-31's.
        ([("P", ["30", "31"])], [("P", ["30"])]),
        # Every one of F's runs on 07-30 is the later entity's, the one the
        # first names among them.
        ([("F@08:10:00", ["30"])], [("F", ["30"])]),
        # The first names one of F's runs; the later names another.
        ([("F", ["30"])], [("F@08:10:00", ["30"])]),
        # The later names the first's every run, by its start.
        ([("F@08:10:00", ["30"])], [("F@08:10:00", ["30"])]),
    ],
    ids=[
        "the later takes its run",
        "it keeps a day",
        "every run is the later's",
        "the later names another",
        "the later names its own",
    ],
)
def test_an_alert_scope_holds_every_entity_naming_a_run(
    popup: list[tuple[str, list[str]]],
    delay: list[tuple[str, list[str]]],
) -> None:
    """A board's alert scope holds where detoured runs call: those of
    every entity naming a run where it runs, even one a later entity
    takes -- which of them takes each run is no question a scope asks.
    The first entity sends its runs by POPUP, so POPUP's board is in
    route R's scope whatever the later one names, as one built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "P,00:00:00,00:00:00,S0,1\nP,00:10:00,00:10:00,S1,2\n"
        + "P,00:20:00,00:20:00,S2,3\n"
        + "F,08:00:00,08:00:00,S0,1\nF,08:10:00,08:10:00,S1,2\n"
        + "F,08:20:00,08:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,08:20:00,600,1\n",
    )
    message = _popup_then_delay(popup, delay)
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        for sent in (message, _popup_then_delay(popup, []), _popup_then_delay([], [])):
            [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [sent])
            scopes.append(scope.entries)
        _up_front(handle)
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        scopes.append(scope.entries)

    _run(_build_index_from_files(files), body, message)
    both, first_alone, neither, up_front = scopes
    assert first_alone != neither  # the first alone sends its runs by POPUP
    assert both == first_alone == up_front


def test_a_board_shows_none_of_an_entity_a_later_one_overrides_on_a_day() -> None:
    """One entity sends every run of F by POPUP on 07-30; a later one
    delays every run a minute that day, taking them all: POPUP's board is
    empty, S2's shows each run a minute late -- the first's detour hides
    no row and shows none, as one built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,08:00:00,08:00:00,S0,1\nF,08:10:00,08:10:00,S1,2\n"
        + "F,08:20:00,08:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,08:20:00,600,1\n",
    )
    message = _popup_then_delay([("F", ["30"])], [("F", ["30"])])
    window = {
        "start": _MIDNIGHT + timedelta(hours=7),
        "end": _MIDNIGHT + timedelta(hours=10),
    }

    async def boards(handle: TransitFeedHandle) -> list[list[tuple[object, ...]]]:
        found = await handle.get_arrivals(
            [ArrivalsQuery(stops, limit=None) for stops in (["POPUP"], ["S2"])],
            **window,
        )
        return [[_arrival(row) for row in rows] for rows in found]

    async def body(handle: TransitFeedHandle) -> None:
        popup, s2 = await boards(handle)
        assert popup == []
        assert [(row[4], row[6]) for row in s2] == [
            (_MIDNIGHT + timedelta(hours=8, minutes=minutes), True)
            for minutes in (21, 31)
        ]
        _up_front(handle)
        assert await boards(handle) == [popup, s2]

    _run(_build_index_from_files(files), body, message)


# Many plain trips, P0.. each S0 at 08:00 then S1 at 08:10, every day of
# June and July 2026; and entities naming every one on many days.
_MANY = 120
_MANY_FILES = _feed(
    stops=_STOPS,
    trips="route_id,service_id,trip_id,trip_headsign\n"
    + "".join(f"R,S,P{n},Plain\n" for n in range(_MANY)),
    stop_times=_HEADER
    + "".join(
        f"P{n},08:00:00,08:00:00,S0,1\nP{n},08:10:00,08:10:00,S1,2\n"
        for n in range(_MANY)
    ),
    calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
    "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260601,20260731\n",
)


def _naming_many(
    entities: Sequence[tuple[str, date, str | None]],
) -> gtfs_realtime_pb2.FeedMessage:
    """Entities, each (its replacement stop for S1, its first day, the start
    it names or None), naming every one of _MANY trips on _MANY days."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    for n, (replacement_stop, first, start) in enumerate(entities):
        selection = message.entity.add(id=f"mod{n}").trip_modifications
        selection.selected_trips.add().trip_ids.extend(
            f"P{trip}" for trip in range(_MANY)
        )
        selection.service_dates.extend(
            f"{first + timedelta(days=day):%Y%m%d}" for day in range(_MANY)
        )
        if start is not None:
            selection.start_times.append(start)
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        modification.end_stop_selector.stop_sequence = 2
        replacement = modification.replacement_stops.add()
        replacement.stop_id = replacement_stop
        replacement.travel_time_to_stop = 300
    return message


def test_an_addressed_run_its_detour_leaves_alone_keeps_its_schedule() -> None:
    """A TripUpdate delays P's run of 07-30 a minute from S1; an entity
    names that run with a modification naming no call of P (stop_sequence
    9), so it changes nothing. The run, built up front as the update
    addresses it, is no detoured run: S2's board shows it as with no
    entity at all, scheduled and predicted.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n"
        + "P,08:20:00,08:20:00,S2,3\n",
        calendar=_CALENDAR,
    )

    def message(entity: bool) -> gtfs_realtime_pb2.FeedMessage:
        sent = gtfs_realtime_pb2.FeedMessage()
        sent.header.gtfs_realtime_version = "2.0"
        if entity:
            selection = sent.entity.add(id="mod").trip_modifications
            selection.selected_trips.add().trip_ids.append("P")
            selection.service_dates.append("20260730")
            modification = selection.modifications.add()
            modification.start_stop_selector.stop_sequence = 9
            modification.propagated_modification_delay = 60
        trip_update = sent.entity.add(id="tu").trip_update
        trip_update.trip.trip_id = "P"
        trip_update.trip.start_date = "20260730"
        stop_update = trip_update.stop_time_update.add(stop_sequence=2)
        stop_update.departure.delay = 60
        return sent

    boards = []
    for entity in (True, False):

        async def body(handle: TransitFeedHandle) -> None:
            [rows] = await handle.get_arrivals(
                [ArrivalsQuery(["S2"], limit=None)],
                start=_MIDNIGHT + timedelta(hours=7),
                end=_MIDNIGHT + timedelta(hours=10),
            )
            boards.append([_arrival(row) for row in rows])

        _run(_build_index_from_files(files), body, message(entity))
    with_entity, without = boards
    assert with_entity == without
    assert [(row[4], row[5], row[6]) for row in with_entity] == [
        (
            _MIDNIGHT + timedelta(hours=8, minutes=20),
            _MIDNIGHT + timedelta(hours=8, minutes=21),
            True,
        )
    ]


def test_a_detour_of_a_trip_whose_service_never_runs_rebuilds_nothing() -> None:
    """P's service runs on no day at all; an entity sends it by POPUP on
    07-30: it detours no run, so POPUP's board is empty and in no alert
    scope of route R's, as when built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,0,0,0,0,0,0,0,20260101,20261231\n",
    )
    message = _popup_then_delay([("P", ["30"])], [])
    window = {
        "start": _MIDNIGHT + timedelta(hours=7),
        "end": _MIDNIGHT + timedelta(hours=10),
    }

    async def answers(handle: TransitFeedHandle) -> tuple[object, ...]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=None)], **window
        )
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        return [_arrival(row) for row in rows], scope.entries

    async def body(handle: TransitFeedHandle) -> None:
        rows, entries = await answers(handle)
        assert rows == []
        assert not any(entry[1:] == ("R", 3, None, "POPUP") for entry in entries)
        _up_front(handle)
        assert await answers(handle) == (rows, entries)

    _run(_build_index_from_files(files), body, message)


def test_a_detour_on_days_its_trips_never_run_asks_each_service_once() -> None:
    """One entity names 120 trips on 120 days, none of which their service
    runs on (it starts after the last): it takes no run, so POPUP is in no
    alert scope. Asking whether it takes one is a question per service --
    the first of its days that service runs on -- not one per trip and
    day, 14,400 of them.
    """
    index = _build_index_from_files(_MANY_FILES)
    message = _naming_many([("POPUP", date(2026, 1, 1), None)])

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        [alone] = await handle._board_scopes([(("POPUP",), ("R",))], [])
        assert scope.entries == alone.entries

    # About 51,000 steps; one read per trip and day, 3,600,000.
    steps_taken(lambda: _run(index, body, message), budget=100_000)


def test_an_entity_a_later_one_overrides_everywhere_still_counts() -> None:
    """One entity sends 120 trips by POPUP on 120 days; a later one names
    the same trips' runs, by their start, on the same days, and sends them
    by S2: every run is the later one's, yet both POPUP and S2 are in
    route R's alert scope -- each entity counts on every run it names --
    found per entity and trip, not per trip and day.
    """
    index = _build_index_from_files(_MANY_FILES)
    june = date(2026, 6, 1)
    message = _naming_many([("POPUP", june, None), ("S2", june, "08:00:00")])

    async def body(handle: TransitFeedHandle) -> None:
        boards = [(("POPUP",), ("R",)), (("S2",), ("R",))]
        both = await handle._board_scopes(boards, [message])
        # Route R calls at POPUP and S2.
        assert [
            any(entry[1:] == ("R", 3, None, stop) for entry in scope.entries)
            for scope, stop in zip(both, ["POPUP", "S2"], strict=True)
        ] == [True, True]

    # About 185,000 steps; one question per trip and day, 780,000.
    steps_taken(lambda: _run(index, body, message), budget=400_000)


@pytest.mark.parametrize(
    ("days", "popup", "s3"),
    [
        (["00010101"], False, True),
        (["99991231"], True, False),
        (["00010101", "99991231"], True, True),
        (["00010101", "20260730", "99991231"], True, True),
        (["00010102", "00010101"], True, True),
    ],
    ids=["first day", "last day", "both ends", "and between", "first two"],
)
def test_an_alert_scope_reads_where_the_runs_taken_call(
    days: list[str], popup: bool, s3: bool
) -> None:
    """P runs every day there is: S0 at 01:00, S1 at 23:30, S2 at 23:40.
    One entity sends it by POPUP two hours before S0, in S0's place, and
    by S3 two hours after S1, in S2's: on the first day there is POPUP's
    time falls before datetime -- no call -- and on the last S3's falls
    after it. A board's alert scope holds where the runs taken call, as
    if each were rebuilt on its own day: never a stop only a run it
    doesn't take calls at.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,01:00:00,01:00:00,S0,1\n"
        "P,23:30:00,23:30:00,S1,2\nP,23:40:00,23:40:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,99991231\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.extend(days)
    for sequence, replacement_stop, travel in ((1, "POPUP", -7200), (3, "S3", 7200)):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = sequence
        modification.end_stop_selector.stop_sequence = sequence
        replacement = modification.replacement_stops.add()
        replacement.stop_id = replacement_stop
        replacement.travel_time_to_stop = travel
    boards = [(("POPUP",), ("R",)), (("S3",), ("R",))]
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        scopes.append(await handle._board_scopes(boards, [message]))
        _up_front(handle)
        scopes.append(await handle._board_scopes(boards, [message]))

    _run(_build_index_from_files(files), body, message)
    lazy, up_front = ([scope.entries for scope in found] for found in scopes)
    assert lazy == up_front
    assert [
        any(entry[1:] == ("R", 3, None, stop) for entry in scope)
        for scope, stop in zip(lazy, ["POPUP", "S3"], strict=True)
    ] == [popup, s3]


@pytest.mark.parametrize(
    ("days", "popup"),
    [(["99991231"], False), (["99991230", "99991231"], True)],
    ids=["no run", "the day before"],
)
def test_an_alert_scope_holds_no_run_past_datetime(
    days: list[str], popup: bool
) -> None:
    """Q leaves S0 at 23:00 and reaches S1 at 25:00, so on the last day
    there is it has no run: a detour sending it by POPUP that day alone
    rebuilds none, and POPUP is in no alert scope; one naming the day
    before too rebuilds that day's run.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,Q,Late\n",
        stop_times=_HEADER + "Q,23:00:00,23:00:00,S0,1\n"
        "Q,25:00:00,25:00:00,S1,2\nQ,25:10:00,25:10:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,99991201,99991231\n",
    )
    message = _popup_then_delay([("Q", [])], [])
    del message.entity[1].trip_modifications.service_dates[:]
    message.entity[1].trip_modifications.service_dates.extend(days)
    boards = [(("POPUP",), ("R",))]
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        scopes.append(await handle._board_scopes(boards, [message]))
        _up_front(handle)
        scopes.append(await handle._board_scopes(boards, [message]))

    _run(_build_index_from_files(files), body, message)
    [[lazy], [up_front]] = ([scope.entries for scope in found] for found in scopes)
    assert lazy == up_front
    assert any(entry[1:] == ("R", 3, None, "POPUP") for entry in lazy) is popup


@pytest.mark.parametrize(
    ("named", "popup"),
    [(["24:00:00", "24:30:00"], False), (["23:30:00", "24:00:00"], True)],
    ids=["none there is", "one there is"],
)
def test_an_alert_scope_holds_no_repetition_past_datetime(
    named: list[str], popup: bool
) -> None:
    """F repeats every half hour from 22:00 to 26:00, reaching S1 ten
    minutes on: on the last day there is, the runs from 24:00 have no
    instant, so none. One entity sends the runs it names by start that
    day by POPUP. Where it names none there is, it rebuilds none, and
    POPUP is in no alert scope.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Late\n",
        stop_times=_HEADER + "F,00:00:00,00:00:00,S0,1\n"
        "F,00:10:00,00:10:00,S1,2\nF,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,99991201,99991231\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,22:00:00,26:00:00,1800,1\n",
    )
    message = _popup_then_delay([("F", [])], [])
    selection = message.entity[1].trip_modifications
    selection.service_dates.append("99991231")
    selection.start_times.extend(named)
    boards = [(("POPUP",), ("R",))]
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        scopes.append(await handle._board_scopes(boards, [message]))
        _up_front(handle)
        scopes.append(await handle._board_scopes(boards, [message]))

    _run(_build_index_from_files(files), body, message)
    [[lazy], [up_front]] = ([scope.entries for scope in found] for found in scopes)
    assert lazy == up_front
    assert any(entry[1:] == ("R", 3, None, "POPUP") for entry in lazy) is popup


@pytest.mark.parametrize(
    ("named", "popup"),
    [
        (["03:30:00"], True),
        (["00:00:00", "01:30:00"], False),
    ],
    ids=["the last", "only those before 02:00"],
)
def test_an_alert_scope_reads_the_latest_run_named_at_the_start(
    named: list[str], popup: bool
) -> None:
    """F repeats every half hour from 00:00 to 04:00 on the first day there
    is. One entity sends the runs it names by start by POPUP two hours
    before S0, in S0's place: before datetime, so no call, on the runs
    before 02:00. Where it names only those, POPUP is in no alert scope.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,00010101\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,04:00:00,1800,1\n",
    )
    message = _popup_then_delay([("F", [])], [])
    selection = message.entity[1].trip_modifications
    selection.service_dates.append("00010101")
    selection.start_times.extend(named)
    first = selection.modifications[0]
    first.start_stop_selector.stop_sequence = 1
    first.end_stop_selector.stop_sequence = 1
    first.replacement_stops[0].travel_time_to_stop = -7200
    boards = [(("POPUP",), ("R",))]
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        scopes.append(await handle._board_scopes(boards, [message]))
        _up_front(handle)
        scopes.append(await handle._board_scopes(boards, [message]))

    _run(_build_index_from_files(files), body, message)
    [[lazy], [up_front]] = ([scope.entries for scope in found] for found in scopes)
    assert lazy == up_front
    assert any(entry[1:] == ("R", 3, None, "POPUP") for entry in lazy) is popup


_INT32_MAX = 2**31 - 1


@pytest.mark.parametrize(
    "move",
    [
        "a replacement stop nothing defines",
        "a delay with no call after it",
        "a selector naming no call",
        "a delay of a later call",
    ],
)
def test_a_detour_reaches_only_the_runs_its_moves_place_there(
    move: str, monkeypatch: Any
) -> None:
    """One entity skips S1 on 120 trips over 60 days; another modification
    of its moves a time by an int32 of seconds, 68 years -- one no run
    makes (a stop nothing defines, a delay of no call, a selector naming
    none), or a delay of S1 alone. A two-hour board at S0 on the last day
    rebuilds that day's runs, not every day's: S0 keeps its time on every
    run, and nothing lands there from 68 years away. Nor does the scan of
    an open-ended board read on 68 years for a time no run has.
    """
    index = _build_index_from_files(_MANY_FILES)
    message = _naming_many([("S1", date(2026, 6, 1), None)])
    selection = message.entity[1].trip_modifications
    del selection.service_dates[60:]
    skip = selection.modifications[0]
    del skip.replacement_stops[:]
    if move == "a replacement stop nothing defines":
        extra = selection.modifications.add()
        extra.start_stop_selector.stop_sequence = 1
        replacement = extra.replacement_stops.add()
        replacement.stop_id = "NOWHERE"
        replacement.travel_time_to_stop = _INT32_MAX
    elif move == "a delay with no call after it":
        skip.propagated_modification_delay = _INT32_MAX
    elif move == "a selector naming no call":
        extra = selection.modifications.add()
        extra.start_stop_selector.stop_sequence = 99
        extra.propagated_modification_delay = _INT32_MAX
    else:  # S1 held 68 years, nothing skipped
        skip.ClearField("end_stop_selector")
        skip.start_stop_selector.stop_sequence = 1
        skip.propagated_modification_delay = _INT32_MAX
    rebuilt: list[str] = []
    ceilings: list[datetime] = []
    original_run = transit_module._rebuilt_run
    original_ceiling = transit_module._Family.ceiling

    def counting(instance: Any, *args: Any, **kwargs: Any) -> Any:
        rebuilt.append(instance.trip_id)
        return original_run(instance, *args, **kwargs)

    def ceiling(family: Any) -> datetime:
        ceilings.append(original_ceiling(family))
        return ceilings[-1]

    monkeypatch.setattr(transit_module, "_rebuilt_run", counting)
    monkeypatch.setattr(transit_module._Family, "ceiling", ceiling)
    seven = datetime(2026, 7, 30, 7, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=None)],
            start=seven,
            end=seven + timedelta(hours=2),
        )
        assert len(board) == _MANY
        assert len(rebuilt) <= 2 * _MANY, len(rebuilt)
        await handle.get_arrivals([ArrivalsQuery(["S0"], limit=_MANY)], start=seven)
        assert ceilings
        if move == "a delay of a later call":  # S1 really calls 68 years on
            assert max(ceilings) > datetime(2094, 1, 1, tzinfo=UTC)
        else:
            assert max(ceilings) < datetime(2026, 8, 1, tzinfo=UTC)

    _run(index, body, message)


def test_a_detour_leaving_a_run_no_time_hides_it_and_shows_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A detour replaces both of P's calls by POPUP, with no travel time:
    an untimed replacement is no call, so P's rebuilt run keeps no time
    at all. S0's board hides P's scheduled departure, and POPUP's
    open-ended board, which no run can reach, has no ceiling to read to
    and ends empty -- as with every run built up front.
    """
    ceilings: list[datetime | None] = []
    original_ceiling = transit_module._Family.ceiling

    def ceiling(family: Any) -> datetime | None:
        ceilings.append(original_ceiling(family))
        return ceilings[-1]

    monkeypatch.setattr(transit_module._Family, "ceiling", ceiling)
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n",
        calendar=_CALENDAR,
    )
    message = _popup_then_delay([("P", ["30"])], [])
    first = message.entity[1].trip_modifications.modifications[0]
    first.start_stop_selector.stop_sequence = 1
    first.replacement_stops[0].ClearField("travel_time_to_stop")
    seven = _MIDNIGHT + timedelta(hours=7)

    async def answers(handle: TransitFeedHandle) -> list[list[tuple[object, ...]]]:
        boards = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=None), ArrivalsQuery(["POPUP"], limit=1)],
            start=seven,
            end=seven + timedelta(hours=2),
        )
        [popup] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=1)], start=seven
        )
        return [[_arrival(row) for row in board] for board in [*boards, popup]]

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await answers(handle)
        assert lazy == [[], [], []]
        assert ceilings == [None] * len(ceilings) != []
        _up_front(handle)
        assert await answers(handle) == lazy

    _run(_build_index_from_files(files), body, message)


# Many plain trips, Q0.. each S0 every four minutes of the day from
# midnight, then S1 ten minutes on: each calling at its own stop_sequence
# there, so no two call alike. One entity names them all, with one
# modification each, sending S1's call by POPUP.
_SHAPES = 360
_SHAPES_FILES = _feed(
    stops=_STOPS,
    trips="route_id,service_id,trip_id,trip_headsign\n"
    + "".join(f"R,S,Q{n},Plain\n" for n in range(_SHAPES)),
    stop_times=_HEADER
    + "".join(
        f"Q{n},{_clock(240 * n)},{_clock(240 * n)},S0,1\n"
        f"Q{n},{_clock(240 * n + 600)},{_clock(240 * n + 600)},S1,{n + 2}\n"
        for n in range(_SHAPES)
    ),
    calendar=_CALENDAR,
)


def _shapes_message() -> gtfs_realtime_pb2.FeedMessage:
    """The entity naming every trip of _SHAPES_FILES on _DAY."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.extend(f"Q{n}" for n in range(_SHAPES))
    selection.service_dates.append(f"{_DAY:%Y%m%d}")
    for n in range(_SHAPES):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = n + 2
        modification.end_stop_selector.stop_sequence = n + 2
        replacement = modification.replacement_stops.add()
        replacement.stop_id = "POPUP"
        replacement.travel_time_to_stop = 300
    return message


def test_a_one_row_board_reads_the_placements_only_of_trips_it_can_reach(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entity names 360 trips, no two calling alike, with 360
    modifications. A board of S0's next departure from 07:00, to 09:00 or
    open-ended, reads where the detour can place the times only of the
    trips whose runs can call by then -- each bounded first by how far
    any of the entity's modifications moves a time -- not every trip
    times every modification; and answers as with every run built up
    front.
    """
    index = _build_index_from_files(_SHAPES_FILES)
    message = _shapes_message()
    seven = _MIDNIGHT + timedelta(hours=7)
    read: list[int] = []
    original_placements = transit_module._placements

    def placements(calls: Any, *args: Any) -> Any:
        read.append(len(calls))
        return original_placements(calls, *args)

    monkeypatch.setattr(transit_module, "_placements", placements)

    async def answers(handle: TransitFeedHandle) -> list[list[tuple[object, ...]]]:
        [bounded] = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=1)],
            start=seven,
            end=seven + timedelta(hours=2),
        )
        [open_ended] = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=1)], start=seven
        )
        return [[_arrival(row) for row in board] for board in [bounded, open_ended]]

    found: list[list[list[tuple[object, ...]]]] = []

    async def lazily(handle: TransitFeedHandle) -> None:
        found.append(await answers(handle))

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        assert await answers(handle) == found[0]

    # About 461,000 steps (764,000 with twice the trips and
    # modifications); the moves of every trip read up front, 6,000,000
    # (22,000,000).
    steps_taken(lambda: _run(index, lazily, message), budget=1_000_000)
    assert [len(board) for board in found[0]] == [1, 1]
    # For each board, those of the trips calling from about 05:00 to 09:00,
    # and the open-ended one's latest few: 104 of the 720 read up front.
    assert len(read) < 2 * _SHAPES // 4, len(read)
    _run(_build_index_from_files(_SHAPES_FILES), up_front, message)


def test_a_rebuild_resolves_each_selector_at_once() -> None:
    """L calls 600 times, every six seconds from 08:00; one entity sends
    it by 600 modifications, each naming a stop_sequence L never has. Its
    rebuild resolves each selector by looking it up among L's calls, read
    once -- not by reading them all again, 600 times 600.
    """
    calls = 600
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,L,Long\n",
        stop_times=_HEADER
        + "".join(
            f"L,{_clock(8 * 3600 + 6 * n)},{_clock(8 * 3600 + 6 * n)},"
            f"S{n % 4},{n + 1}\n"
            for n in range(calls)
        ),
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("L")
    selection.service_dates.append(f"{_DAY:%Y%m%d}")
    for n in range(calls):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = calls + n + 1
        modification.propagated_modification_delay = 60
    seven = _MIDNIGHT + timedelta(hours=7)
    found: list[list[tuple[object, ...]]] = []

    async def answers(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"], limit=1)],
            start=seven,
            end=seven + timedelta(hours=2),
        )
        return [_arrival(row) for row in board]

    async def lazily(handle: TransitFeedHandle) -> None:
        found.append(await answers(handle))

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        assert await answers(handle) == found[0]

    # About 260,000 steps; each selector resolved by reading every call,
    # 1,600,000.
    steps_taken(
        lambda: _run(_build_index_from_files(files), lazily, message),
        budget=600_000,
    )
    assert [row[0] for row in found[0]] == ["L"]
    _run(_build_index_from_files(files), up_front, message)


@pytest.mark.parametrize("by", ["stop_sequence", "stop_id"])
def test_a_detour_moves_a_run_where_a_board_finds_it(by: str) -> None:
    """A detour holds P three hours from S0 on, its start naming S0 by
    stop_sequence or by stop_id alone: S1's board from 11:00 finds P at
    11:10, where the detour moves it -- each selector bounds how far it
    can, as with every run built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n",
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.append(f"{_DAY:%Y%m%d}")
    modification = selection.modifications.add()
    if by == "stop_id":
        modification.start_stop_selector.stop_id = "S0"
    else:
        modification.start_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 3 * 3600
    eleven = _MIDNIGHT + timedelta(hours=11)
    found: list[list[tuple[object, ...]]] = []

    async def answers(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"], limit=None)],
            start=eleven,
            end=eleven + timedelta(minutes=30),
        )
        return [_arrival(row) for row in board]

    async def body(handle: TransitFeedHandle) -> None:
        found.append(await answers(handle))
        _up_front(handle)
        assert await answers(handle) == found[0]

    _run(_build_index_from_files(files), body, message)
    [(trip, stop, *_rest)] = found[0]
    assert (trip, stop) == ("P", "S1")


def test_a_rebuild_reads_only_the_modifications_naming_its_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entity sends each of 120 trips' S1 call by POPUP, among 2,000
    modifications the rest of which start at stops the trips never call
    at. S0's board shows all 120 runs, each rebuilt from the one
    modification naming its calls, not by reading all 2,000 again per run.
    """
    index = _build_index_from_files(_MANY_FILES)
    message = _naming_many([("POPUP", _DAY, None)])
    selection = message.entity[1].trip_modifications
    del selection.service_dates[:]
    selection.service_dates.append(f"{_DAY:%Y%m%d}")
    for n in range(1999):
        selection.modifications.add().start_stop_selector.stop_id = f"X{n}"
    applied: list[int] = []
    original_run = transit_module._rebuilt_run

    def counting(instance: Any, modifications: Any, **kwargs: Any) -> Any:
        applied.append(len(modifications))
        return original_run(instance, modifications, **kwargs)

    monkeypatch.setattr(transit_module, "_rebuilt_run", counting)
    seven = _MIDNIGHT + timedelta(hours=7)
    found: list[list[tuple[object, ...]]] = []

    async def answers(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S0", "POPUP"], limit=None)],
            start=seven,
            end=seven + timedelta(hours=2),
        )
        return [_arrival(row) for row in board]

    async def lazily(handle: TransitFeedHandle) -> None:
        found.append(await answers(handle))

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        assert await answers(handle) == found[0]

    # About 255,000 steps, most of them reading the message (350,000 with
    # twice the modifications); every one read per run, 2,700,000
    # (5,200,000).
    steps_taken(lambda: _run(index, lazily, message), budget=600_000)
    assert sorted({row[1] for row in found[0]}) == ["POPUP", "S0"]
    assert len(found[0]) == 2 * _MANY
    assert applied == [1] * _MANY
    _run(_build_index_from_files(_MANY_FILES), up_front, message)


@pytest.mark.parametrize("first", ["stop_id", "stop_sequence"])
def test_two_modifications_naming_one_call_apply_in_feed_order(first: str) -> None:
    """Two modifications of one entity replace P's S1 call, one naming it
    by stop_id (by POPUP), one by stop_sequence (by S3). They overlap,
    which the spec forbids; where a feed does, the first in the feed
    replaces the call and the other, naming a call no longer there, is
    dropped -- however each names it, as with every run built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n"
        "P,08:20:00,08:20:00,S2,3\n",
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.append(f"{_DAY:%Y%m%d}")
    for by in [first, *({"stop_id", "stop_sequence"} - {first})]:
        modification = selection.modifications.add()
        if by == "stop_id":
            modification.start_stop_selector.stop_id = "S1"
            modification.end_stop_selector.stop_id = "S1"
        else:
            modification.start_stop_selector.stop_sequence = 2
            modification.end_stop_selector.stop_sequence = 2
        replacement = modification.replacement_stops.add()
        replacement.stop_id = "POPUP" if by == "stop_id" else "S3"
        replacement.travel_time_to_stop = 300
    seven = _MIDNIGHT + timedelta(hours=7)
    found: list[list[tuple[object, ...]]] = []

    async def answers(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP", "S3"], limit=None)],
            start=seven,
            end=seven + timedelta(hours=2),
        )
        return [_arrival(row) for row in board]

    async def body(handle: TransitFeedHandle) -> None:
        found.append(await answers(handle))
        _up_front(handle)
        assert await answers(handle) == found[0]

    _run(_build_index_from_files(files), body, message)
    assert [row[:2] for row in found[0]] == [
        ("P", "POPUP" if first == "stop_id" else "S3")
    ]


def test_an_update_naming_no_repetition_takes_no_detoured_run() -> None:
    """F repeats every ten minutes from 08:00 at exact times, every run
    held a minute from S1 on; a TripUpdate names F at 08:05, which no
    repetition starts at: it is no run's, so every run keeps its detour
    alone, as with no update at all.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,09:00:00,600,1\n",
    )

    def message(update: bool) -> gtfs_realtime_pb2.FeedMessage:
        sent = gtfs_realtime_pb2.FeedMessage()
        sent.header.gtfs_realtime_version = "2.0"
        selection = sent.entity.add(id="mod").trip_modifications
        selection.selected_trips.add().trip_ids.append("F")
        selection.service_dates.append("20260730")
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        modification.propagated_modification_delay = 60
        if update:
            trip_update = sent.entity.add(id="tu").trip_update
            trip_update.trip.trip_id = "F"
            trip_update.trip.start_date = "20260730"
            trip_update.trip.start_time = "08:05:00"
            stop_update = trip_update.stop_time_update.add(stop_sequence=3)
            stop_update.departure.delay = 240
        return sent

    boards = []
    for update in (True, False):

        async def body(handle: TransitFeedHandle) -> None:
            [rows] = await handle.get_arrivals(
                [ArrivalsQuery(["S2"], limit=None)],
                start=_MIDNIGHT + timedelta(hours=8),
                end=_MIDNIGHT + timedelta(hours=10),
            )
            boards.append([_arrival(row) for row in rows])

        _run(_build_index_from_files(files), body, message(update))
    with_update, without = boards
    assert with_update == without
    assert len(without) == 6


def test_a_detour_on_a_day_its_trip_does_not_run_hides_nothing() -> None:
    """An entity holds every run of F a minute from S1 on 07-24, a day
    before F's calendar starts, and on 07-30: 07-24 has no run to detour
    and no schedule to hide, so a board then is empty, and 07-30's runs
    are held -- as when every run is rebuilt up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,09:00:00,600,1\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.extend(["20260724", "20260730"])
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = 60

    async def boards(handle: TransitFeedHandle) -> list[list[tuple[object, ...]]]:
        return [
            [_arrival(row) for row in rows]
            for day in (24, 30)
            for rows in await handle.get_arrivals(
                [ArrivalsQuery(["S2"], limit=None)],
                start=datetime(2026, 7, day, 8, tzinfo=UTC),
                end=datetime(2026, 7, day, 10, tzinfo=UTC),
            )
        ]

    async def body(handle: TransitFeedHandle) -> None:
        before, held = await boards(handle)
        assert before == []
        assert [row[4].minute for row in held] == [21, 31, 41, 51, 1, 11]
        _up_front(handle)
        assert await boards(handle) == [before, held]

    _run(_build_index_from_files(files), body, message)


def test_a_later_entity_changing_nothing_leaves_the_run_it_names_scheduled() -> None:
    """One entity holds every run of F a minute from S0 on; a later one
    names the 08:30 run by start, with a modification naming no call of
    F. That run is the later entity's, which changes nothing: it shows
    its schedule, S2 at 08:50, not the first entity's minute -- built up
    front or as the board reaches it.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,09:00:00,600,1\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for entity_id, start_time, stop_sequence in (
        ("every", None, 1),
        ("one", "08:30:00", 99),
    ):
        selection = message.entity.add(id=entity_id).trip_modifications
        selection.selected_trips.add().trip_ids.append("F")
        selection.service_dates.append("20260730")
        if start_time is not None:
            selection.start_times.append(start_time)
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = stop_sequence
        modification.propagated_modification_delay = 60

    async def board(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)],
            start=_MIDNIGHT + timedelta(hours=8),
            end=_MIDNIGHT + timedelta(hours=10),
        )
        return [(row[0], row[4] - _MIDNIGHT, row[6]) for row in map(_arrival, rows)]

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await board(handle)
        assert lazy == [
            (
                f"F#{start}",
                timedelta(seconds=start + 1200 + (0 if start == 30600 else 60)),
                start != 30600,
            )
            for start in range(28800, 32400, 600)
        ]
        _up_front(handle)
        assert await board(handle) == lazy

    _run(_build_index_from_files(files), body, message)


def test_a_trip_two_selected_trips_groups_name_is_detoured_once() -> None:
    """One entity whose two SelectedTrips groups both name P delays it a
    minute from S0 on, once: P reaches S2 at 00:21, not 00:22.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "P,00:00:00,00:00:00,S0,1\nP,00:10:00,00:10:00,S1,2\n"
        + "P,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.append("20260730")
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 60

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)],
            start=_MIDNIGHT,
            end=_MIDNIGHT + timedelta(hours=1),
        )
        assert [
            (row.trip_id, row.scheduled_departure, row.realtime) for row in rows
        ] == [("P", _MIDNIGHT + timedelta(minutes=21), True)]

    _run(_build_index_from_files(files), body, message)


# -- which entity a run takes -------------------------------------------------

_OWNER_DAYS = [date(2026, 1, 1) + timedelta(days=n) for n in range(3)]
# An entity: its trips, its days, and its starts -- none (every run), some
# that parse to none (no run), or a few in 0..99, where runs' slots are
# each ten seconds wide.
_OWNER_ENTITY = st.tuples(
    st.sets(st.sampled_from(["a", "b"]), min_size=1),
    st.sets(st.sampled_from(_OWNER_DAYS), min_size=1),
    st.one_of(
        st.none(),
        st.just(()),
        st.lists(st.integers(0, 99), min_size=1, max_size=6).map(
            lambda starts: tuple(sorted(set(starts)))
        ),
    ),
)


@settings(max_examples=1000, deadline=None)
@given(st.lists(_OWNER_ENTITY, min_size=1, max_size=8), st.randoms())
def test_a_run_takes_the_last_entity_naming_it_however_asked(
    entities: list[tuple[set[str], set[date], tuple[int, ...] | None]],
    rng: Any,
) -> None:
    """Whichever order its runs ask in, and however often -- so both before
    and after a day's entities' starts are indexed -- each run takes the
    last entity in feed order that names its trip, its day and, by start
    in its slot, the run: as found by asking every entity in turn.
    """
    owners = transit_module._Owners(
        [
            transit_module.TripModifications(
                frozenset(trips), frozenset(days), starts, []
            )
            for trips, days, starts in entities
        ]
    )
    asked: list[tuple[str, date, tuple[int, int] | None]] = [
        (trip, day, slot)
        for trip in ("a", "b")
        for day in _OWNER_DAYS
        for slot in [None, *((lo, lo + 10) for lo in range(0, 100, 10))]
    ] * 2
    rng.shuffle(asked)
    for trip, day, slot in asked:
        last = None
        for claim in owners.claims:
            if trip in claim.trip_ids and day in claim.days and claim.names(slot):
                last = claim
        assert owners.owner(trip, day, slot) is last, (trip, day, slot)


# -- a dwell a run starts in ---------------------------------------------------


def _popup_from_s0(
    start_times: Sequence[str], travel: int = 600
) -> gtfs_realtime_pb2.FeedMessage:
    """POPUP in S1's place, ``travel`` seconds after S0, on F's runs of 07-30."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    popup = message.entity.add(id="popup")
    popup.stop.stop_id = "POPUP"
    popup.stop.stop_lat = 1.0
    popup.stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.append("20260730")
    selection.start_times.extend(start_times)
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "POPUP"
    replacement.travel_time_to_stop = travel
    return message


def _popup_board(
    files: dict[str, str], message: gtfs_realtime_pb2.FeedMessage, start: datetime
) -> list[tuple[str, date, datetime]]:
    """POPUP's board from ``start`` for ten minutes, no grace: the same
    rebuilt as queries reach each run, and up front."""
    answers = []

    async def board(handle: TransitFeedHandle) -> list[tuple[str, date, datetime]]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=None)],
            start=start,
            end=start + timedelta(minutes=10),
            grace=timedelta(0),
        )
        return [(r.trip_id, r.service_date, r.scheduled_departure) for r in rows]

    async def body(handle: TransitFeedHandle) -> None:
        answers.append(await board(handle))
        _up_front(handle)
        answers.append(await board(handle))

    _run(_build_index_from_files(files), body, message)
    lazy, up_front = answers
    assert lazy == up_front
    return lazy


@pytest.mark.parametrize("travel", [600, 2 * 86400], ids=["near", "two days on"])
def test_a_run_named_by_start_in_its_first_stop_s_dwell_is_found(
    travel: int,
) -> None:
    """F dwells an hour at S0 (07:00 to 08:00) and repeats every ten minutes
    from midnight: the 00:30 run, which the entity names, starts before
    the dwell ends, so it has no arrival at S0 -- its departure (00:30)
    times POPUP, ``travel`` on, not an hour earlier as a later run's
    arrival would. The board finds it, however far on POPUP is: longer
    than F runs, too.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,07:00:00,08:00:00,S0,1\nF,08:10:00,08:10:00,S1,2\n"
        + "F,08:20:00,08:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,24:00:00,600,1\n",
    )
    popup = _MIDNIGHT + timedelta(minutes=30, seconds=travel)
    start = popup - timedelta(minutes=5)
    assert _popup_board(files, _popup_from_s0(["00:30:00"], travel), start) == [
        ("F#1800", _DAY, popup)
    ]


@pytest.mark.parametrize("travel", [600, 3 * 86400], ids=["near", "three days on"])
def test_a_run_detoured_whole_in_its_first_stop_s_dwell_is_found(
    travel: int,
) -> None:
    """F dwells 50 hours at S0 and runs at 49:00 and 50:00 on 07-30, both
    detoured: the 49:00 run starts before the dwell ends, so S0's
    departure (49:00) times POPUP, ``travel`` on -- not 50 hours earlier
    as the 50:00 run's arrival times its own. The board then finds it,
    however far on POPUP is: longer than F runs, too.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,50:00:00,S0,1\nF,50:10:00,50:10:00,S1,2\n"
        + "F,50:20:00,50:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,49:00:00,50:00:01,3600,1\n",
    )
    popup = _MIDNIGHT + timedelta(hours=49, seconds=travel)
    start = popup - timedelta(minutes=5)
    assert _popup_board(files, _popup_from_s0([], travel), start) == [
        ("F#176400", _DAY, popup)
    ]


def test_an_alert_scope_finds_a_last_day_run_by_its_dwell() -> None:
    """F dwells an hour at S0 (07:00 to 08:00) and repeats at 00:30, 01:00
    and 01:30 up to 9999-12-31, detoured that day with POPUP 86,000
    seconds after S0. Each run starts in the dwell, so its departure
    times POPUP: 23:23:20 for the 00:30 run, past datetime for the later
    two -- no arrival an hour earlier brings them back. POPUP's scope
    holds what the up-front build's holds, the 00:30 run.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,07:00:00,08:00:00,S0,1\nF,08:10:00,08:10:00,S1,2\n"
        + "F,08:20:00,08:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,99991201,99991231\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:30:00,02:00:00,1800,1\n",
    )
    message = _popup_from_s0([], 86_000)
    del message.entity[1].trip_modifications.service_dates[:]
    message.entity[1].trip_modifications.service_dates.append("99991231")
    boards = [(("POPUP",), ("R",))]
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        scopes.append(await handle._board_scopes(boards, [message]))
        _up_front(handle)
        scopes.append(await handle._board_scopes(boards, [message]))

    _run(_build_index_from_files(files), body, message)
    [[lazy], [up_front]] = ([scope.entries for scope in found] for found in scopes)
    assert lazy == up_front
    assert any(entry[1:] == ("R", 3, None, "POPUP") for entry in lazy)


def test_an_earlier_span_s_delay_moves_a_later_one_s_replacement() -> None:
    """P calls at S0 .. S3 ten minutes apart on 07-30. One entity skips S1
    with a ten-day delay, and puts POPUP in S3's place five days before
    S2: POPUP is timed from S2 as scheduled, then moved with every call
    after S1 -- five days on, days from any other call of the run. The
    board finds it there.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "".join(
            f"P,08:{10 * n:02}:00,08:{10 * n:02}:00,S{n},{n + 1}\n" for n in range(4)
        ),
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.append("20260730")
    skip = selection.modifications.add()
    skip.start_stop_selector.stop_sequence = 2
    skip.end_stop_selector.stop_sequence = 2
    skip.propagated_modification_delay = 10 * 86400
    detour = selection.modifications.add()
    detour.start_stop_selector.stop_sequence = 4
    detour.end_stop_selector.stop_sequence = 4
    replacement = detour.replacement_stops.add()
    replacement.stop_id = "POPUP"
    replacement.travel_time_to_stop = -5 * 86400
    popup = _MIDNIGHT + timedelta(days=5, hours=8, minutes=20)
    assert _popup_board(files, message, popup - timedelta(minutes=5)) == [
        ("P", _DAY, popup)
    ]


def _out_of_datetime_on_the_way(
    days: Sequence[str],
) -> tuple[dict[str, str], gtfs_realtime_pb2.FeedMessage]:
    """P calls at S0 09:00 and S2 09:20 on 0001-01-01 .. 10. One entity
    delays everything after S0 three days on ``days``, and puts POPUP
    before S2 three days before S0: before 0001-01-04, POPUP's time from
    S0 alone would be in year 0, but with the delay it is 09:00 that day.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,09:00:00,09:00:00,S0,1\nP,09:20:00,09:20:00,S2,2\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,00010110\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.extend(days)
    delay = selection.modifications.add()
    delay.start_stop_selector.stop_sequence = 1
    delay.propagated_modification_delay = 3 * 86400
    detour = selection.modifications.add()
    detour.start_stop_selector.stop_sequence = 2
    replacement = detour.replacement_stops.add()
    replacement.stop_id = "POPUP"
    replacement.travel_time_to_stop = -3 * 86400
    return files, message


def test_a_time_out_of_datetime_on_the_way_keeps_its_call_in_scope() -> None:
    """On 0001-01-02 POPUP's final time, the only one asked for an
    instant, is 09:00: the alert scope holds POPUP, as one built up
    front does (see :func:`_out_of_datetime_on_the_way`).
    """
    files, message = _out_of_datetime_on_the_way(["00010102", "00010105"])
    boards = [(("POPUP",), ("R",))]
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        scopes.append(await handle._board_scopes(boards, [message]))
        _up_front(handle)
        scopes.append(await handle._board_scopes(boards, [message]))

    _run(_build_index_from_files(files), body, message)
    [[lazy], [up_front]] = ([scope.entries for scope in found] for found in scopes)
    assert lazy == up_front
    assert any(entry[1:] == ("R", 3, None, "POPUP") for entry in lazy)


def test_a_time_out_of_datetime_on_the_way_is_shown_where_it_ends() -> None:
    """On 0001-01-03 POPUP is at 09:00, its time from S0 alone in year 0:
    the board shows it there (see :func:`_out_of_datetime_on_the_way`).
    """
    files, message = _out_of_datetime_on_the_way(["00010103"])
    popup = datetime(1, 1, 3, 9, tzinfo=UTC)
    assert _popup_board(files, message, popup - timedelta(minutes=5)) == [
        ("P", date(1, 1, 3), popup)
    ]


def test_a_replacement_with_no_instant_still_times_the_next() -> None:
    """Two modifications of P's S1 on 9990-07-30, in feed order: FAR,
    2**31 - 1 seconds after S0, then POPUP, 2**31 - 1 seconds less ten
    minutes after the call before it -- FAR, inserted first. Only final
    times are asked for instants: FAR's is past datetime, so FAR shows
    nowhere, but POPUP is ten minutes after S0, and the board finds it
    there, lazily as up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n"
        + "P,08:20:00,08:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,99900701,99900801\n",
    )
    most = 2**31 - 1
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for stop_id in ("POPUP", "FAR"):
        stop = message.entity.add(id=stop_id).stop
        stop.stop_id = stop_id
        stop.stop_lat = 1.0
        stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.append("99900730")
    for stop_id, travel in (("FAR", most), ("POPUP", 600 - most)):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        replacement = modification.replacement_stops.add()
        replacement.stop_id = stop_id
        replacement.travel_time_to_stop = travel
    popup = datetime(9990, 7, 30, 8, 10, tzinfo=UTC)
    assert _popup_board(files, message, popup - timedelta(minutes=5)) == [
        ("P", date(9990, 7, 30), popup)
    ]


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

    async def body(handle: TransitFeedHandle) -> None:
        minute = timedelta(minutes=1)
        [removed, popup, kept] = await handle.get_arrivals(
            [
                ArrivalsQuery(["S1"], limit=2),
                ArrivalsQuery(["POPUP"], limit=2),
                ArrivalsQuery(["S2"], limit=2),
            ],
            start=noon,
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
        [window] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=None)],
            start=noon,
            end=noon + 5 * minute,
            grace=timedelta(0),
        )
        assert [r.scheduled_departure for r in window] == [
            noon + n * minute for n in range(6)
        ]
        [to_popup, to_s1] = await handle.get_upcoming_trips(
            [TripQuery("S0", "POPUP", limit=2), TripQuery("S0", "S1", limit=2)],
            start=noon,
        )
        assert [(t.trip_id, t.scheduled_arrival) for t in to_popup] == [
            (_run_of(today, noon, 0), noon + 5 * minute),
            (_run_of(today, noon + minute, 0), noon + 6 * minute),
        ]
        assert [t.trip_id for t in to_s1] == [
            _run_of(yesterday, noon, 0),
            _run_of(yesterday, noon + minute, 0),
        ]
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1"], limit=2)], start=noon
        )
        assert sorted(r.trip_id for r in scheduled) == sorted(
            [_run_of(yesterday, noon, 10), _run_of(today, noon, 10)]
        )
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        assert any(entry[-1] == "POPUP" for entry in scope.entries)

    # About 600,000 steps; one per repetition, ten billion.
    steps_taken(lambda: _run(index, body, message), budget=2_000_000)


def test_a_stop_a_detour_hides_on_every_repetition_ends_its_scans_at_once(
    monkeypatch: Any,
) -> None:
    """S1 is served by F alone, and the detour takes it out of every run on
    every day: an open-ended board there never fills, nor does a journey
    to it, and both read on to their ceilings -- past year 9999. Each
    slice reads nothing of F's ten billion hidden runs (their schedule is
    left out by range) and rebuilds none, so every answer comes back at
    once, empty; boards filtered to nothing the detour shows end as fast.
    """
    index = _build_index_from_files(_ENDLESS)
    message = _endless_detour()
    dates = message.entity[1].trip_modifications.service_dates
    dates.extend(["20260729", "20260731"])
    noon = datetime(2026, 7, 30, 12, tzinfo=UTC)
    rebuilds: list[str] = []
    original = transit_module._modified_calls

    def counting(instance: Any, *args: Any, **kwargs: Any) -> Any:
        rebuilds.append(instance.trip_id)
        return original(instance, *args, **kwargs)

    async def body(handle: TransitFeedHandle) -> None:
        monkeypatch.setattr(transit_module, "_modified_calls", counting)
        boards = await handle.get_arrivals(
            [
                ArrivalsQuery(["S1"], limit=2),
                ArrivalsQuery(["S0"], headsigns=["Nowhere"], limit=2),
                ArrivalsQuery(["POPUP"], route_ids=["X"], limit=2),
            ],
            start=noon,
        )
        assert boards == [[], [], []]
        journeys = await handle.get_upcoming_trips(
            [TripQuery("S0", "S1", limit=2), TripQuery("S1", "S2", limit=2)],
            start=noon,
        )
        assert journeys == [[], []]
        # One run per piece of each day, read to find the pieces: none per
        # slice, none per hidden run.
        assert len(rebuilds) < 20, rebuilds
        # Filled at once beside a board that never fills.
        [removed, popup] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"], limit=2), ArrivalsQuery(["POPUP"], limit=2)],
            start=noon,
        )
        assert removed == []
        # Every day's runs reach noon on the 30th.
        assert [r.scheduled_departure for r in popup] == [noon, noon]
        # The schedule alone still runs F through S1.
        [scheduled] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1"], limit=2)], start=noon
        )
        assert len(scheduled) == 2

    # About 1,900,000 steps; one per repetition, ten billion.
    steps_taken(lambda: _run(index, body, message), budget=6_000_000)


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


# G repeats every minute at S0 for ten billion starts; H runs once a day,
# 114 years on, through S0 under another headsign and then S3.
_APART = _feed(
    stops=_STOPS,
    trips="route_id,service_id,trip_id,trip_headsign\nR,S,G,Loop\nR,S,H,Far\n",
    stop_times=_HEADER
    + "G,00:00:00,00:00:00,S0,1\nG,00:10:00,00:10:00,S1,2\n"
    + "H,1000000:00:00,1000000:00:00,S0,1\nH,1000000:10:00,1000000:10:00,S3,2\n",
    calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
    "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260729,20260731\n",
    frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
    "G,00:00:00,166666666:40:00,60,1\n",
)


def test_boards_filtered_apart_read_only_their_own_rows() -> None:
    """Two boards that fill only 114 years on, in one batch: S0 for H's
    headsign, and S3. Read together, with S0's headsign filter dropped for
    S3's sake, they would read every one of G's runs through S0 in those
    years; each read only its own rows, so both come back at once -- with
    realtime and without.
    """
    index = _build_index_from_files(_APART)
    noon = datetime(2026, 7, 30, 12, tzinfo=UTC)
    queries = [
        ArrivalsQuery(["S0"], headsigns=["Far"], limit=5),
        ArrivalsQuery(["S3"], limit=5),
    ]

    async def body(handle: TransitFeedHandle) -> None:
        for read in (handle.get_arrivals, handle.get_scheduled_departures):
            far, s3 = await read(queries, start=noon)
            assert [(r.trip_id, r.service_date) for r in far] == [
                ("H", date(2026, 7, day)) for day in (29, 30, 31)
            ]
            assert [r.stop_id for r in s3] == ["S3"] * 3

    # About 130,000 steps; one per repetition, ten billion.
    steps_taken(lambda: _run(index, body, _endless_detour()), budget=500_000)


def test_a_lazy_detour_rebuilds_only_the_runs_a_query_reaches(
    monkeypatch: Any,
) -> None:
    """Cost, not just correctness: a two-minute board at POPUP rebuilds the
    runs calling there in those minutes (and one run per piece of the
    day, to find the pieces), not one per repetition of the day.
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


def test_a_journey_rebuilds_no_run_it_cannot_board(monkeypatch: Any) -> None:
    """F repeats every minute, refusing pickups at S0, and a detour drops
    S2 from every run and moves S3 on a minute. A journey S0 -> S3 can
    ride none of them: it rebuilds none (but the one run per piece that
    finds the pieces) and reads no further for them. One S1 -> S3 rides
    each.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times="trip_id,arrival_time,departure_time,stop_id,stop_sequence,"
        "pickup_type\nF,00:00:00,00:00:00,S0,1,1\nF,00:10:00,00:10:00,S1,2,\n"
        "F,00:20:00,00:20:00,S2,3,\nF,00:30:00,00:30:00,S3,4,\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,24:00:00,60,1\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.append("20260730")
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 3
    modification.end_stop_selector.stop_sequence = 3
    modification.propagated_modification_delay = 60
    noon = _MIDNIGHT + timedelta(hours=12)
    rebuilds: list[str] = []
    original = transit_module._modified_calls

    def counting(instance: Any, *args: Any, **kwargs: Any) -> Any:
        rebuilds.append(instance.trip_id)
        return original(instance, *args, **kwargs)

    async def body(handle: TransitFeedHandle) -> None:
        monkeypatch.setattr(transit_module, "_modified_calls", counting)
        [refused] = await handle.get_upcoming_trips(
            [TripQuery("S0", "S3", limit=None)],
            start=noon,
            end=noon + timedelta(hours=1),
        )
        assert refused == []
        assert len(rebuilds) < 5, rebuilds
        [ridden] = await handle.get_upcoming_trips(
            [TripQuery("S1", "S3", limit=None)],
            start=noon,
            end=noon + timedelta(hours=1),
        )
        assert len(ridden) == 61  # 12:00 to 13:00, both ends in
        assert all(row.realtime for row in ridden)

    _run(index, body, message)


@pytest.mark.parametrize(
    ("routes", "headsigns"), [(["R2"], None), (None, ["Elsewhere"])]
)
def test_a_board_rebuilds_no_run_its_filters_refuse(
    monkeypatch: Any, routes: list[str] | None, headsigns: list[str] | None
) -> None:
    """F (route R, to Loop) repeats every minute, and a detour moves S2 on a
    minute. A board at S2 for another route, or another headsign, shows
    none of its runs: it rebuilds none (but the one run per piece that
    finds the pieces). Unfiltered, it shows each, rebuilt.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,24:00:00,60,1\n",
        routes="route_id,route_short_name,route_type\nR,R,3\nR2,R2,3\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.append("20260730")
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = 60
    noon = _MIDNIGHT + timedelta(hours=12)
    window = {"start": noon, "end": noon + timedelta(hours=1)}
    rebuilds: list[str] = []
    original = transit_module._modified_calls

    def counting(instance: Any, *args: Any, **kwargs: Any) -> Any:
        rebuilds.append(instance.trip_id)
        return original(instance, *args, **kwargs)

    async def body(handle: TransitFeedHandle) -> None:
        monkeypatch.setattr(transit_module, "_modified_calls", counting)
        [refused] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], route_ids=routes, headsigns=headsigns, limit=None)],
            **window,
        )
        assert refused == []
        assert len(rebuilds) < 5, rebuilds
        [shown] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)], **window
        )
        assert len(shown) == 61  # 12:00 to 13:00, both ends in
        assert all(row.realtime for row in shown)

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
    ("frequencies", "delay", "travel", "shown"),
    [
        # Runs of the last day whose calls, or whose detour, pass year 10000.
        ("F,20:00:00,30:00:00,1200,1\n", 3 * 3600, 600, False),
        ("F,20:00:00,30:00:00,1200,1\n", -3 * 3600, -1800, False),
        # A detour moving times by more than a day, across the end of datetime.
        ("F,00:00:00,30:00:00,3600,0\n", 30 * 3600, 0, False),
        ("F,22:00:00,23:50:00,300,1\n", 0, 3600, False),
        # ... or back from year 10000 to before 9999-12-01, onto the boards.
        ("F,20:00:00,30:00:00,1200,1\n", -30 * 86_400, 0, True),
    ],
)
def test_a_lazy_detour_at_the_end_of_datetime_answers_as_one_built_up_front(
    frequencies: str, delay: int, travel: int, shown: bool
) -> None:
    """Near 9999-12-31 a run's times, moved by the detour, may have no
    instant: runs differ by which, each group of them found from one run
    rebuilt, and boards, journeys and scopes still read as if every run
    were built up front. No row falls after 9999-12-01, so a board shows
    only a detour moving times back before it.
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
        assert any(lazy[0]) == shown
        assert any(lazy[2])  # non-vacuous
        _up_front(handle)
        assert await answers(handle) == lazy

    _run(index, body, message)


def test_a_lazy_detour_at_the_start_of_datetime_answers_as_one_built_up_front() -> None:
    """A detour taking two days off the runs of 0001-01-01 and 01-02 moves
    the early ones' times before the first instant there is: those calls
    have none, the later runs' keep theirs, and boards and journeys from
    the first instant a query may start read as if every run were built up
    front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,00010102\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,120:00:00,1800,1\n",
    )
    index = _build_index_from_files(files)
    message = _endless_detour()
    entity = message.entity[1].trip_modifications
    del entity.service_dates[:]
    entity.service_dates.extend(["00010101", "00010102"])
    entity.modifications[0].propagated_modification_delay = -2 * 86_400
    start = datetime(1, 1, 3, 1, tzinfo=UTC)  # its grace back to 01-03 00:00

    async def answers(handle: TransitFeedHandle) -> tuple[object, ...]:
        boards = await handle.get_arrivals(
            [ArrivalsQuery(stops, limit=None) for stops in (["S2"], ["POPUP"])],
            start=start,
            end=start + timedelta(days=3),
        )
        open_ended = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=500), ArrivalsQuery(["POPUP"], limit=500)],
            start=start,
        )
        journeys = await handle.get_upcoming_trips(
            [TripQuery("S0", "S2", limit=500), TripQuery("POPUP", "S2", limit=500)],
            start=start,
        )
        return (
            [[_arrival(row) for row in board] for board in (*boards, *open_ended)],
            [[_journey(row) for row in rows] for rows in journeys],
        )

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await answers(handle)
        # Detoured S2 calls of 01-01, two days early, and of 01-02.
        assert any(row[6] for row in lazy[0][0])
        _up_front(handle)
        assert await answers(handle) == lazy

    _run(index, body, message)


def test_where_detoured_runs_call_reads_every_piece() -> None:
    """A detour replacing a trip's first stop by one two hours earlier puts
    that stop before the first instant on the runs of 0001-01-01 starting
    before 02:00, and after it on the later ones: the pieces show different
    stops, and where the detoured runs call holds the stop the later ones
    show, as if every run were built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,00010101\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,04:00:00,1800,1\n",
    )
    index = _build_index_from_files(files)
    message = _endless_detour()
    entity = message.entity[1].trip_modifications
    del entity.service_dates[:]
    entity.service_dates.append("00010101")
    modification = entity.modifications[0]
    modification.start_stop_selector.stop_sequence = 1
    modification.end_stop_selector.stop_sequence = 1
    modification.propagated_modification_delay = 0
    # From the first stop itself, the one place a negative travel time is.
    modification.replacement_stops[0].travel_time_to_stop = -7200

    async def answers(handle: TransitFeedHandle) -> list[object]:
        scopes = await handle._board_scopes([(("POPUP",), None)], [message])
        return [scope.entries for scope in scopes]

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await answers(handle)
        assert lazy[0]  # POPUP: only the later runs call there
        _up_front(handle)
        assert await answers(handle) == lazy

    _run(index, body, message)


def test_a_time_moved_before_datetime_and_back_is_kept() -> None:
    """Two detours of 0001-01-01: one moves S2 on two days earlier, the
    other, applied after it, three days later. A run starting before
    47:40:00 has its S2 two days early before the first instant there is,
    but only its final time, a day late, is asked for one: every run's S2
    is a row in the window. F repeats every second across that start: the
    lazy runs are every one, as runs built up front are.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,00010101\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,47:39:50,47:40:10,1,1\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "mod"
    selection = entity.trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.append("00010101")
    for sequence, delay in ((1, 3 * 86_400), (2, -2 * 86_400)):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = sequence
        modification.propagated_modification_delay = delay
    start = datetime(1, 1, 3, 1, tzinfo=UTC)

    async def board(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)],
            start=start,
            end=start + timedelta(days=2),
        )
        return [_arrival(row) for row in rows]

    async def body(handle: TransitFeedHandle) -> None:
        lazy = await board(handle)
        assert [row[0] for row in lazy] == [
            f"F#{secs}" for secs in range(171590, 171610)
        ]
        _up_front(handle)
        assert await board(handle) == lazy

    _run(index, body, message)


@pytest.mark.parametrize("repeating", [False, True])
def test_a_detour_is_rebuilt_on_each_day_it_names(repeating: bool) -> None:
    """P (S0 00:00, S1 00:10, S2 12:00) runs 0001-01-01 .. 01-10; a detour
    of 01-01 and 01-05 moves S1 on a day and a half earlier. On 01-01 that
    puts S2 before the first instant there is, so it has none; on 01-05 S2
    is at 01-04 00:00, a realtime row -- each day's run is its own day's
    rebuild, whether P is a plain trip or one repetition named by start.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "P,00:00:00,00:00:00,S0,1\nP,00:10:00,00:10:00,S1,2\n"
        + "P,12:00:00,12:00:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,00010101,00010110\n",
        **(
            {
                "frequencies": "trip_id,start_time,end_time,headway_secs,"
                "exact_times\nP,00:00:00,00:00:01,60,1\n"
            }
            if repeating
            else {}
        ),
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.extend(["00010101", "00010105"])
    if repeating:
        selection.start_times.append("00:00:00")
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = -129_600
    start = datetime(1, 1, 3, 1, tzinfo=UTC)

    async def board(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)],
            start=start,
            end=start + timedelta(days=10),
        )
        return [_arrival(row) for row in rows]

    async def body(handle: TransitFeedHandle) -> None:
        rows = await board(handle)
        detoured = [row for row in rows if row[2] == date(1, 1, 5)]
        assert [(row[4], row[6]) for row in detoured] == [
            (datetime(1, 1, 4, tzinfo=UTC), True)
        ]
        _up_front(handle)
        assert await board(handle) == rows

    _run(index, body, message)


def test_every_row_ends_where_the_schedule_can_be_read() -> None:
    """P runs daily to 9999-12-31, but no scan reads past 9999-12-01: an
    ``end`` after that reads to it, as an open-ended query does, and so do
    a detoured run and a realtime-only trip there -- one end for every row,
    bounded or not.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "P,00:00:00,00:00:00,S0,1\nP,00:10:00,00:10:00,S1,2\n"
        + "P,00:20:00,00:20:00,S2,3\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,99991125,99991231\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.extend(["99991128", "99991205"])
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = 60
    added = message.entity.add(id="new").trip_update
    added.trip.trip_id = "N"
    added.trip.route_id = "R"
    added.trip.start_date = "99991205"
    added.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.NEW
    call = added.stop_time_update.add(stop_id="S2")
    call.departure.time = int(datetime(9999, 12, 5, 1, tzinfo=UTC).timestamp())
    start = datetime(9999, 11, 27, 23, tzinfo=UTC)

    async def board(
        handle: TransitFeedHandle, end: datetime | None
    ) -> list[tuple[object, ...]]:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=_NEVER_FILLS)], start=start, end=end
        )
        return [_arrival(row) for row in rows]

    async def body(handle: TransitFeedHandle) -> None:
        bounded = await board(handle, datetime(9999, 12, 31, 23, tzinfo=UTC))
        assert bounded == await board(handle, None)
        assert {row[2] for row in bounded} == {
            date(9999, 11, day) for day in range(28, 31)
        }

    _run(index, body, message)


@pytest.mark.parametrize(
    ("detour_start", "update_start", "run"),
    [
        # No update: the start names the repetition whose slot holds it.
        ("08:07:00", None, "F#28800"),
        ("08:00:00", None, "F#28800"),
        # An update moves that slot's run to its own start; a detour naming
        # any start in the slot selects it there.
        ("08:07:00", "08:07:00", "F#29220"),
        ("08:03:00", "08:07:00", "F#29220"),
        ("08:00:00", "08:07:00", "F#29220"),
    ],
)
def test_a_detour_selects_an_exact_times_0_run_by_its_slot(
    detour_start: str, update_start: str | None, run: str
) -> None:
    """F repeats every ten minutes from 08:00, exact_times=0, so a start
    there "may be arbitrary": a detour's start_times, like a TripUpdate's,
    a cancellation's or a vehicle's start, names the run in the headway
    slot holding it. The detour drops S1 from that run, and only that one.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,08:30:00,600,0\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.append("F")
    selection.service_dates.append("20260730")
    selection.start_times.append(detour_start)
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    if update_start is not None:
        update = message.entity.add(id="tu").trip_update
        update.trip.trip_id = "F"
        update.trip.start_date = "20260730"
        update.trip.start_time = update_start
        update.stop_time_update.add(stop_sequence=1).departure.delay = 0
    start = _MIDNIGHT + timedelta(hours=8)

    async def boards(handle: TransitFeedHandle) -> list[list[tuple[object, ...]]]:
        found = await handle.get_arrivals(
            [ArrivalsQuery(["S1"], limit=None), ArrivalsQuery(["S2"], limit=None)],
            start=start,
            end=start + timedelta(hours=1),
        )
        return [[_arrival(row) for row in rows] for rows in found]

    async def body(handle: TransitFeedHandle) -> None:
        at_s1, at_s2 = await boards(handle)
        assert [row[0] for row in at_s1] == ["F#29400", "F#30000"]
        assert [(row[0], row[6]) for row in at_s2] == [
            (run, True),
            ("F#29400", False),
            ("F#30000", False),
        ]
        _up_front(handle)
        assert await boards(handle) == [at_s1, at_s2]

    _run(index, body, message)


class _CountedItems(Sequence[Any]):
    """A sequence counting each item it hands out, however it is read.

    Not a tuple or list, so nothing reaches its items but ``__getitem__``:
    a probe (``items[n]``, as bisection reads) counts one, a slice each
    item it copies, and every walk the Sequence mixins build on it --
    iteration (``for``, ``list``, ``sorted``, ``any``), ``in``, ``index``,
    ``count``, ``reversed`` -- each item it reads. ``reads`` is per class.
    """

    reads = 0

    def __init__(self, items: Iterable[Any]) -> None:
        self._items = tuple(items)

    def __len__(self) -> int:
        return len(self._items)

    def __getitem__(self, n: Any) -> Any:
        found = self._items[n]
        type(self).reads += len(found) if isinstance(n, slice) else 1
        return found


class _CountedSet(Set[Any]):
    """A set counting each question asked of it and each member it hands out.

    Not a frozenset, whose C methods read its table directly: ``in`` asks
    one question, a walk reads every member it yields, and the Set mixins
    (``&``, ``isdisjoint``, comparisons) are built on those two, so no
    path reads a member uncounted. ``reads`` is per class.
    """

    reads = 0

    def __init__(self, items: Iterable[Any]) -> None:
        self._items = frozenset(items)

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, item: object) -> bool:
        type(self).reads += 1
        return item in self._items

    def __iter__(self) -> Iterator[Any]:
        for item in self._items:
            type(self).reads += 1
            yield item


class _CountedStarts(_CountedItems):
    """An entity's start_times, counting each start read."""

    reads = 0


def test_a_detour_naming_many_trips_and_starts_reads_each_start_by_search(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entity naming a thousand trips (two in the feed) and a thousand
    start_times: each run examined searches the starts, so a few dozen
    reads answer -- never a walk of every start for every trip.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\nR,S,P,Plain\n",
        stop_times=_HEADER
        + "".join(
            f"{trip},{_clock(at)},{_clock(at)},S{n},{n + 1}\n"
            for trip, first in (("F", 0), ("P", 340 * 86))
            for n, at in enumerate((first, first + 600, first + 1200))
        ),
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,08:00:00,08:30:00,600,0\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.extend(
        ["F", "P", *(f"X{n}" for n in range(998))]
    )
    selection.service_dates.append("20260730")
    # Every 86 seconds of the day: each of F's slots, and P's start
    # (08:07:20, the 341st), among them.
    selection.start_times.extend(_clock(n * 86) for n in range(1000))
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    parse = transit_module.trip_modifications_from_message

    def counted(found: Any) -> list[Any]:
        return [
            dataclasses.replace(
                entity,
                start_secs=None
                if entity.start_secs is None
                else _CountedStarts(entity.start_secs),
            )
            for entity in parse(found)
        ]

    monkeypatch.setattr(transit_module, "trip_modifications_from_message", counted)
    # A walk counts every start it reads, as a search counts each probe.
    _CountedStarts.reads = 0
    counted = _CountedStarts((1, 2, 3))
    assert sum(counted) == 6  # 3
    assert counted[1] == 2  # 1
    assert counted[1:] == (2, 3)  # 2
    assert 3 in counted  # 3
    assert counted.index(2) == 1  # 2
    assert counted.count(2) == 1  # 3
    assert list(reversed(counted)) == [3, 2, 1]  # 3
    assert bisect.bisect_left(counted, 2) == 1  # 2 probes
    assert _CountedStarts.reads == 19
    _CountedStarts.reads = 0
    start = _MIDNIGHT + timedelta(hours=8)

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S0", "S1", "S2"], limit=None)],
            start=start,
            end=start + timedelta(hours=1),
        )
        # S1 dropped from every run of F and from P's.
        assert "S1" not in {row.stop_id for row in rows}
        assert {row.trip_id for row in rows} == {"F#28800", "F#29400", "F#30000", "P"}
        assert _CountedStarts.reads < 200  # a walk per trip reads 2,001,000

    _run(index, body, message)


class _CountedStops(_CountedItems):
    """A modification's replacement stops, counting each stop read."""

    reads = 0


def test_a_detour_naming_many_trips_and_modifications_reads_each_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entity whose 2,000 SelectedTrips (none in the feed) each come
    with 2,000 modifications replacing a stop by S3, a board at S0: which
    trips can reach the board is found from each modification's
    replacement stops read once -- never once per trip.
    """
    k = 2000
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
        stop_times=_HEADER + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n",
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    for n in range(k):
        selection.selected_trips.add().trip_ids.append(f"X{n}")
    selection.service_dates.append("20260730")
    for _n in range(k):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 1
        replacement = modification.replacement_stops.add()
        replacement.stop_id = "S3"
        replacement.travel_time_to_stop = 10
    parse = transit_module.trip_modifications_from_message

    def counted(found: Any) -> list[Any]:
        return [
            dataclasses.replace(
                entity,
                modifications=[
                    dataclasses.replace(
                        modification,
                        replacements=_CountedStops(modification.replacements),
                    )
                    for modification in entity.modifications
                ],
            )
            for entity in parse(found)
        ]

    monkeypatch.setattr(transit_module, "trip_modifications_from_message", counted)
    _CountedStops.reads = 0

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=3)],
            start=_MIDNIGHT + timedelta(hours=7),
            end=_MIDNIGHT + timedelta(hours=9),
        )
        assert [row.trip_id for row in rows] == ["P"]
        assert _CountedStops.reads <= 2 * k  # once per trip: 4,000,000

    _run(_build_index_from_files(files), body, message)


class _CountedTrips(_CountedSet):
    """An entity's trips, counting each question asked and trip read."""

    reads = 0


def test_a_run_s_detour_is_found_among_many_entities_without_asking_each(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """2,000 entities detour other trips on the day F's runs are read, and
    one detours F, whose every run a TripUpdate names by a start inside its
    headway slot: each run finds its entity among those naming F, not by
    asking all 2,001 whether they name it.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,24:00:00,60,0\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for n in range(1440):
        update = message.entity.add(id=f"tu{n}").trip_update
        update.trip.trip_id = "F"
        update.trip.start_date = "20260730"
        update.trip.start_time = _clock(n * 60 + 30)
        update.stop_time_update.add(stop_sequence=3).departure.delay = 0
    for n in range(2001):
        selection = message.entity.add(id=f"mod{n}").trip_modifications
        selection.selected_trips.add().trip_ids.append("F" if n == 2000 else f"X{n}")
        selection.service_dates.append("20260730")
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        modification.end_stop_selector.stop_sequence = 2
    parse = transit_module.trip_modifications_from_message

    def counted(found: Any) -> list[Any]:
        return [
            dataclasses.replace(entity, trip_ids=_CountedTrips(entity.trip_ids))
            for entity in parse(found)
        ]

    monkeypatch.setattr(transit_module, "trip_modifications_from_message", counted)
    # A question counts one, and every member a walk reads one.
    _CountedTrips.reads = 0
    trips = _CountedTrips(("a", "b", "c"))
    assert len(trips) == 3  # 0
    assert "a" in trips  # 1
    assert sorted(trips) == ["a", "b", "c"]  # 3
    assert trips.isdisjoint({"d"})  # 1: is d in it?
    assert trips <= {"a", "b", "c", "d"}  # 3
    assert _CountedTrips.reads == 8
    _CountedTrips.reads = 0

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S0", "S1", "S2"], limit=None)],
            start=_MIDNIGHT + timedelta(hours=8),
            end=_MIDNIGHT + timedelta(hours=9),
        )
        assert "S1" not in {row.stop_id for row in rows}
        assert len({row.trip_id for row in rows}) > 60
        # Each entity's trips read once (2,001); never every entity per run.
        assert _CountedTrips.reads <= 2 * 2001  # each per run: 2,881,440

    _run(_build_index_from_files(files), body, message)


def test_runs_find_their_detours_among_many_entities_naming_their_trip() -> None:
    """720 entities each detour one run of F, naming its start: a board of
    every run asks which entity each one takes, among those naming F that
    day -- each by search, never by asking all 720 per run.
    """
    n = 720
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n",
        calendar=_CALENDAR,
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        f"F,00:00:00,{_clock(n * 60)},60,1\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for k in range(n):
        selection = message.entity.add(id=f"mod{k}").trip_modifications
        selection.selected_trips.add().trip_ids.append("F")
        selection.service_dates.append("20260730")
        selection.start_times.append(_clock(k * 60))
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        modification.propagated_modification_delay = 60 * (k % 2 + 1)

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)],
            start=_MIDNIGHT,
            end=_MIDNIGHT + timedelta(hours=13),
            grace=timedelta(0),
        )
        # Each run takes its own entity's delay: one minute, or two.
        assert sorted(
            (row.trip_id, row.scheduled_departure - _MIDNIGHT) for row in rows
        ) == sorted(
            (f"F#{k * 60}", timedelta(minutes=k + 20 + k % 2 + 1)) for k in range(n)
        )

    # About 2,530,000 steps; asking every entity per run, 7,190,000.
    steps_taken(lambda: _run(_build_index_from_files(files), body, message), 4_500_000)


def test_a_board_rebuilds_only_the_trips_its_window_can_reach() -> None:
    """One entity names 200 trips, one a minute from 01:00 through S0, with
    200 modifications delaying each from S1 a second: a minute's board at
    S0 rebuilds only the trips whose schedule, moved as far as the detour
    can (200 seconds), reaches that minute -- not every trip it names,
    each read through every modification.
    """
    n = 200
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,T{k},X\n" for k in range(n)),
        stop_times=_HEADER
        + "".join(
            f"T{k},{_clock(3600 + 60 * k)},{_clock(3600 + 60 * k)},S0,1\n"
            f"T{k},{_clock(4200 + 60 * k)},{_clock(4200 + 60 * k)},S1,2\n"
            for k in range(n)
        ),
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.extend(f"T{k}" for k in range(n))
    selection.service_dates.append("20260730")
    for _ in range(n):
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        modification.propagated_modification_delay = 1
    start = _MIDNIGHT + timedelta(hours=1)

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=1)],
            start=start,
            end=start + timedelta(minutes=1),
            grace=timedelta(0),
        )
        assert [(row.trip_id, row.scheduled_departure) for row in rows] == [
            ("T0", start)
        ]

    # About 201,000 steps; rebuilding every trip, 2,800,000.
    steps_taken(lambda: _run(_build_index_from_files(files), body, message), 400_000)


# -- work bounded by the window, not by the message's dates -------------------


def test_a_detour_of_many_trips_on_many_days_rebuilds_only_what_a_window_shows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entity naming forty plain trips and a repeating one on 400 days:
    a board over one hour rebuilds the runs that hour can show (and one
    run per trip to learn what the detour does to it), and asks the
    schedule about no other day -- never every trip on every day.
    """
    trips = [f"T{n}" for n in range(40)]
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n"
        + "".join(f"R,S,{trip},Plain\n" for trip in trips),
        stop_times=_HEADER
        + "F,00:00:00,00:00:00,S0,1\nF,00:10:00,00:10:00,S1,2\n"
        + "F,00:20:00,00:20:00,S2,3\n"
        + "".join(
            f"{trip},{_clock(at)},{_clock(at)},S{k},{k + 1}\n"
            for n, trip in enumerate(trips)
            for k, at in enumerate((n * 60, n * 60 + 600, n * 60 + 1200))
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260101,20271231\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,24:00:00,600,1\n",
    )
    index = _build_index_from_files(files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.extend(["F", *trips])
    first = date(2026, 3, 1)
    selection.service_dates.extend(
        (first + timedelta(days=n)).strftime("%Y%m%d") for n in range(400)
    )
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = 60
    rebuilds: list[str] = []
    asked: list[tuple[str, date]] = []
    original = transit_module._modified_calls
    calls_of = index.instance_trip_calls
    days_of = index.run_days

    def counting(instance: Any, *args: Any, **kwargs: Any) -> Any:
        rebuilds.append(instance.trip_id)
        return original(instance, *args, **kwargs)

    def instance_calls(instances: Any) -> Any:
        instances = list(instances)
        asked.extend(instances)
        return calls_of(instances)

    def run_days(instances: Any) -> Any:
        instances = list(instances)
        asked.extend(instances)
        return days_of(instances)

    monkeypatch.setattr(index, "instance_trip_calls", instance_calls)
    monkeypatch.setattr(index, "run_days", run_days)
    start = datetime(2026, 7, 30, 0, 30, tzinfo=UTC)

    async def body(handle: TransitFeedHandle) -> None:
        monkeypatch.setattr(transit_module, "_modified_calls", counting)
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S2"], limit=None)],
            start=start,
            end=start + timedelta(hours=1),
        )
        # S1 replaced on every run, S2 a minute late on each: F every ten
        # minutes, and each plain trip once.
        assert rows
        assert all(row.realtime for row in rows)
        # The window's days, and the one before and after where the feed's
        # day could start.
        days = {day for _trip, day in asked}
        assert days <= {date(2026, 7, 28) + timedelta(days=n) for n in range(4)}, (
            sorted(days)[:5],
            len(days),
        )
        assert len(rebuilds) < 200, len(rebuilds)

    _run(index, body, message)


# -- many days, many entities -------------------------------------------------

_DAILY = _feed(
    stops=_STOPS,
    trips="route_id,service_id,trip_id,trip_headsign\nR,S,P,Plain\n",
    stop_times=_HEADER + "P,08:00:00,08:00:00,S0,1\nP,08:10:00,08:10:00,S1,2\n",
    calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
    "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20000101,20991231\n",
)


def _popup_on(
    message: gtfs_realtime_pb2.FeedMessage, entity_id: str, days: Sequence[date]
) -> None:
    """Add an entity sending P by POPUP in S1's place on ``days``."""
    selection = message.entity.add(id=entity_id).trip_modifications
    selection.selected_trips.add().trip_ids.append("P")
    selection.service_dates.extend(day.strftime("%Y%m%d") for day in days)
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "POPUP"
    replacement.travel_time_to_stop = 300


def _popup_scope_steps(message: gtfs_realtime_pb2.FeedMessage, budget: int) -> None:
    """Build POPUP's alert scope within ``budget`` steps; it holds POPUP."""
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    index = _build_index_from_files(_DAILY)

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        assert any(entry[-1] == "POPUP" for entry in scope.entries)

    steps_taken(lambda: _run(index, body, message), budget=budget)


def test_an_alert_scope_reads_each_canceled_day_once() -> None:
    """One entity sends P by POPUP on 1,000 days, and trip updates cancel
    P on all but the last: the scope's search for a run left reads each
    day once, not the days again for each one canceled.
    """
    first = date(2001, 1, 1)
    days = [first + timedelta(days=n) for n in range(1000)]
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    _popup_on(message, "mod", days)
    for n, day in enumerate(days[:-1]):
        update = message.entity.add(id=f"canceled{n}").trip_update
        update.trip.trip_id = "P"
        update.trip.start_date = day.strftime("%Y%m%d")
        update.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.CANCELED
    # About 500,000 steps, doubling with the days; 2,500,000 when the days
    # were listed again for each one canceled, quadrupling.
    _popup_scope_steps(message, budget=1_000_000)


def test_an_alert_scope_reads_entities_of_different_days_by_day() -> None:
    """1,000 entities each send P by POPUP on a day of its own: the scope
    reads each entity's days, not every later entity for each.
    """
    first = date(2001, 1, 1)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for n in range(1000):
        _popup_on(message, f"mod{n}", [first + timedelta(days=n)])
    # About 1,800,000 steps, doubling with the entities; 4,300,000 when
    # each entity tested every later one, quadrupling.
    _popup_scope_steps(message, budget=2_500_000)


def _replaced_by_many(
    n: int,
) -> tuple[dict[str, str], gtfs_realtime_pb2.FeedMessage]:
    """n trips of two stops each, P0.. at 08:00 every day, and one entity
    sending each on 07-30 by n replacement stops, X0.., in S1's place."""
    files = _feed(
        stops="stop_id,stop_name,stop_lat,stop_lon\nS0,0,0,0\nS1,1,0,0\n",
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{k},Plain\n" for k in range(n)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(n)
        ),
        calendar=_CALENDAR,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for k in range(n):
        stop = message.entity.add(id=f"x{k}").stop
        stop.stop_id = f"X{k}"
        stop.stop_lat = 1.0
        stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.extend(f"P{k}" for k in range(n))
    selection.service_dates.append("20260730")
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    for k in range(n):
        replacement = modification.replacement_stops.add()
        replacement.stop_id = f"X{k}"
        replacement.travel_time_to_stop = 300
    return files, message


def test_families_share_an_entity_s_replacement_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entity sends 400 trips of two stops each by 400 replacement
    stops: each trip's family holds its own two stops, the replacements
    once, on the entity -- not 400 copies of them, 160,000 entries in all
    -- and the board at a replacement stop still finds the runs there.
    """
    n = 400
    files, message = _replaced_by_many(n)
    families: list[Any] = []
    original = transit_module._family

    def spy(*args: Any, **kwargs: Any) -> Any:
        family = original(*args, **kwargs)
        families.append(family)
        return family

    monkeypatch.setattr(transit_module, "_family", spy)

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["X7"], limit=None)],
            start=_MIDNIGHT + timedelta(hours=8),
            end=_MIDNIGHT + timedelta(hours=8, minutes=10),
        )
        assert len(rows) == n

    _run(_build_index_from_files(files), body, message)
    assert len(families) == n
    assert sum(len(family.stops) for family in families) == 2 * n
    assert len({id(family.claim.stops) for family in families}) == 1


def _board_before_the_runs(n: int) -> int:
    """Steps a board at X0 takes, from 07:00 to 07:30 on 07-30, of
    :func:`_replaced_by_many`: no run is there."""
    files, message = _replaced_by_many(n)

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["X0"], limit=None)],
            start=_MIDNIGHT + timedelta(hours=7),
            end=_MIDNIGHT + timedelta(hours=7, minutes=30),
        )
        assert rows == []

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    return taken


@given(
    groups=st.lists(
        st.tuples(
            st.integers(-3 * 86400, 3 * 86400),
            st.lists(st.integers(-3 * 86400, 3 * 86400), min_size=1, max_size=8),
        ),
        max_size=6,
    )
)
def test_clusters_of_clusters_are_those_of_their_offsets(
    groups: list[tuple[int, list[int]]],
) -> None:
    """A trip's bound joins each scheduled time's clusters of moves, moved
    by that time: the clusters of every offset, as if read one by one --
    runs of them no more than a day apart."""
    expected: list[tuple[int, int]] = []
    for offset in sorted({shift + move for shift, moves in groups for move in moves}):
        if expected and offset - expected[-1][1] <= 86400:
            expected[-1] = (expected[-1][0], offset)
        else:
            expected.append((offset, offset))
    for _shift, moves in groups:
        assert transit_module._clusters(moves) == transit_module._clusters(moves[::-1])
    clusters = [
        (shift + low, shift + high)
        for shift, moves in groups
        for low, high in transit_module._clusters(moves)
    ]
    assert transit_module._merged(clusters) == tuple(expected)


def test_where_a_trip_s_times_can_go_costs_its_times_not_its_replacements() -> None:
    """400 trips each moved to time 400 replacements: where each trip's
    times can go is read from where those of the entity can, clustered
    once -- not every replacement again for every trip.
    """
    # About 251,000 steps, linear in trips and replacements; 559,000 when
    # each trip clustered every replacement's time: trips times
    # replacements.
    assert _board_before_the_runs(400) < 350_000


def _services_detoured(n: int, *, saturdays: bool, every: int) -> int:
    """Steps POPUP's alert scope takes: one entity sends n trips, each of
    its own service, by POPUP on n days ``every`` days apart from Monday
    2026-01-05 -- services running every day, or Saturdays only (so on
    none of the days, where ``every`` is 7). Up to 50, the scope is also
    the one built up front.
    """
    week = "0,0,0,0,0,1,0" if saturdays else "1,1,1,1,1,1,1"
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{k},P{k},Plain\n" for k in range(n)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(n)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\n"
        + "".join(f"S{k},{week},20200101,20401231\n" for k in range(n)),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    _popup_on(
        message, "mod", [date(2026, 1, 5) + timedelta(days=every * d) for d in range(n)]
    )
    selection = message.entity[0].trip_modifications
    selection.selected_trips[0].trip_ids.extend(f"P{k}" for k in range(n))
    del selection.selected_trips[0].trip_ids[0]  # _popup_on's own P
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        scopes.append(scope.entries)

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    if n <= 50:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = scopes
        assert lazy == built
    return taken


def test_an_alert_scope_lists_an_entity_s_days_once_for_every_service() -> None:
    """One entity names 400 trips, each of its own service, on 400 days:
    the days its rivals leave it are listed and indexed once, not once per
    service.
    """
    _services_detoured(40, saturdays=False, every=1)
    # About 465,000 steps, doubling with n; 1,100,000 when each service
    # listed the days again, quadrupling.
    assert _services_detoured(400, saturdays=False, every=1) < 700_000


def test_an_alert_scope_finds_no_day_of_a_service_by_arithmetic() -> None:
    """400 trips of Saturday-only services, detoured on 400 Mondays: each
    service finds it runs on none of them by its calendar's weekdays and
    range, not by reading each day.
    """
    _services_detoured(40, saturdays=True, every=7)
    # About 270,000 steps, doubling with n; 3,900,000 when each service
    # read every day, quadrupling.
    assert _services_detoured(400, saturdays=True, every=7) < 400_000


def _shared_by_many_trips(n: int, m: int) -> int:
    """Steps POPUP's alert scope takes: A sends n trips by POPUP on m days;
    B names the same trips and days but no run (its start names none);
    and each trip has an entity of its own on another day -- so n lists of
    entities naming a trip, every one with A, B and its own. Up to 50, the
    scope is also the one built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{k},Plain\n" for k in range(n)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(n)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20200101,20401231\n",
    )
    first = date(2026, 1, 1)
    days = [first + timedelta(days=d) for d in range(m)]
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "a", days)
    _popup_on(message, "b", days)
    for name in ("a", "b"):
        selection = next(e for e in message.entity if e.id == name).trip_modifications
        del selection.selected_trips[0].trip_ids[:]
        selection.selected_trips[0].trip_ids.extend(f"P{k}" for k in range(n))
    b = next(e for e in message.entity if e.id == "b").trip_modifications
    b.start_times.append("08:00:01")
    for k in range(n):
        _popup_on(message, f"c{k}", [first + timedelta(days=m + 5)])
        own = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
        own[0] = f"P{k}"
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        scopes.append(scope.entries)

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    if n <= 50:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = scopes
        assert lazy == built
    return taken


def test_entities_sharing_every_trip_cost_their_trips_and_days() -> None:
    """A and B name the same 400 trips on the same 2,000 days, and each
    trip has an entity of its own besides: the scope reads each entity's
    trips and days, never their product -- nor, for each trip, the days
    another entity naming it shares.
    """
    _shared_by_many_trips(40, 40)
    # About 1,005,000 steps, linear in trips and days (1,120,000 when A's
    # rivals were read for each list of them); 4,290,000 when each trip's
    # list read A and B's shared days again: trips times days.
    assert _shared_by_many_trips(400, 2000) < 1_400_000


def _runs_named_by_many(
    n: int, *, dwell: bool, own: str | None, listed: bool = False
) -> int:
    """Steps POPUP's alert scope takes: F starts every minute, n+10 runs
    (the first ten, with ``dwell``, start in S0's dwell); A sends every run
    by POPUP on n days; B names n of the runs on the same days (from the
    eleventh with ``dwell``, else from the first) and delays them. With
    ``own``, each day also has an entity of its own naming that start;
    with ``listed``, A names its runs by their starts. Up to 50, the scope
    is also the one built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER
        + ("F,08:00:00,08:10:00,S0,1\n" if dwell else "F,08:10:00,08:10:00,S0,1\n")
        + "F,08:20:00,08:20:00,S1,2\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20200101,20401231\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        f"F,00:00:00,{_clock(600 + 60 * n)},60,1\n",
    )
    first = date(2026, 1, 1)
    days = [first + timedelta(days=d) for d in range(n)]
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "a", days)
    a = message.entity[-1].trip_modifications
    a.selected_trips[0].trip_ids[0] = "F"
    if listed:
        a.start_times.extend(_clock(60 * j) for j in range(n + 11))
    b = message.entity.add(id="b").trip_modifications
    b.selected_trips.add().trip_ids.append("F")
    b.service_dates.extend(f"{day:%Y%m%d}" for day in days)
    b.start_times.extend(_clock((600 if dwell else 0) + 60 * j) for j in range(n))
    delay = b.modifications.add()
    delay.start_stop_selector.stop_sequence = 2
    delay.propagated_modification_delay = 60
    if own is not None:
        for d, day in enumerate(days):
            mine = message.entity.add(id=f"c{d}").trip_modifications
            mine.selected_trips.add().trip_ids.append("F")
            mine.service_dates.append(f"{day:%Y%m%d}")
            mine.start_times.append(own)
            delay = mine.modifications.add()
            delay.start_stop_selector.stop_sequence = 2
            delay.propagated_modification_delay = 60
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        scopes.append(scope.entries)

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    assert any(entry[1:] == ("R", 3, None, "POPUP") for entry in scopes[0])
    if n <= 50:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = scopes
        assert lazy == built
    return taken


def test_an_entity_s_first_run_is_found_once_whatever_later_ones_name() -> None:
    """A sends every run of F by POPUP on 400 days; B names the 400 runs
    of the latest span on each: A's first run in that span is found once,
    whatever B names, not again on every day.
    """
    _runs_named_by_many(40, dwell=True, own=None)
    # About 51,000 steps, linear in days and runs (184,000 when A's runs
    # were searched for those B leaves it); 18,600,000 when each day
    # walked B's runs again: days times runs.
    assert _runs_named_by_many(400, dwell=True, own=None) < 150_000


@pytest.mark.parametrize(
    ("own", "listed"),
    [
        ("99:99:99", False),
        ("99:99:99", True),
        ("RUN", False),
        ("RUN", True),
    ],
    ids=[
        "naming none",
        "naming none, by start",
        "naming a run",
        "naming a run, by start",
    ],
)
def test_an_alert_scope_asks_no_entity_which_later_one_takes_a_run(
    own: str, listed: bool
) -> None:
    """As above, B naming the first 400 runs, and each of the 400 days
    with an entity of its own naming no run, or the run after B's -- so
    400 lists of later entities, each naming a run of A's. A counts on
    every run it names (see :meth:`_Detours.every_run`): the scope reads
    A's first run once, never which later entity takes each, so its cost
    is the message, not the lists times the runs they name -- whether A
    names every run or lists their starts.
    """
    _runs_named_by_many(
        40, dwell=False, own=_clock(60 * 41) if own == "RUN" else own, listed=listed
    )
    # About 375,000 steps naming none, 950,000 naming a run (400,000 and
    # 975,000 by start), linear in days and runs; 6,970,000 naming a run
    # (18,100,000 by start) when each list was asked which runs it left
    # A: lists times runs.
    assert (
        _runs_named_by_many(
            400,
            dwell=False,
            own=_clock(60 * 401) if own == "RUN" else own,
            listed=listed,
        )
        < 2_000_000
    )


def test_a_span_an_entity_names_no_run_of_reads_no_day() -> None:
    """F repeats every minute from 00:00 to 01:00, the runs before 00:10
    starting in S0's dwell: two timing spans. One entity sends the 00:00
    run alone by POPUP on 2,000 days. That it names no run of the later
    span is asked once, not of each of its days.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\nR,S,F,Loop\n",
        stop_times=_HEADER + "F,08:00:00,08:10:00,S0,1\nF,08:20:00,08:20:00,S1,2\n",
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20000101,20401231\n",
        frequencies="trip_id,start_time,end_time,headway_secs,exact_times\n"
        "F,00:00:00,01:00:00,60,1\n",
    )
    first = date(2001, 1, 1)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "a", [first + timedelta(days=d) for d in range(2000)])
    selection = message.entity[-1].trip_modifications
    selection.selected_trips[0].trip_ids[0] = "F"
    selection.start_times.append("00:00:00")

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        assert any(entry[-1] == "POPUP" for entry in scope.entries)

    index = _build_index_from_files(files)
    # About 62,000 steps; 389,000 when each day was searched for a run of
    # the later span.
    steps_taken(lambda: _run(index, body, message), budget=150_000)


def _entities_naming_trips_at_random(entities: int, trips: int) -> int:
    """Steps POPUP's alert scope takes: ``trips`` plain trips, and
    ``entities`` entities on one day each sending a random half of them by
    POPUP in S1's place -- so nearly every trip has a list of entities
    naming it of its own. Up to 50 entities, the scope is also the one
    built up front.
    """
    draw = random.Random(7)
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{k},Plain\n" for k in range(trips)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(trips)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20200101,20401231\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    for e in range(entities):
        _popup_on(message, f"e{e}", [date(2026, 1, 1)])
        named = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
        del named[:]
        named.extend(f"P{k}" for k in range(trips) if draw.random() < 0.5)
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        scopes.append(scope.entries)

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**9)
    assert any(entry[-1] == "POPUP" for entry in scopes[0])
    if entities <= 50:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = scopes
        assert lazy == built
    return taken


def test_an_alert_scope_reads_each_entity_s_trips_once() -> None:
    """800 entities on one day each send a random half of 10 trips by
    POPUP: each counts on every run it names, so the scope reads each
    entity's trips once -- never, for each, the later entities naming
    the same trip.
    """
    _entities_naming_trips_at_random(40, 10)
    # About 2,900,000 steps, doubling with the entities; 16,800,000 when
    # each entity asked the later ones naming each of its trips which
    # days they share, quadrupling.
    assert _entities_naming_trips_at_random(800, 10) < 6_000_000


def _services_ending_apart(n: int) -> int:
    """Steps POPUP's alert scope takes: one entity sends n trips by POPUP
    on n days, each trip's service ending on another of them. Up to 50,
    the scope is also the one built up front.
    """
    first = date(2026, 1, 5)
    days = [first + timedelta(days=d) for d in range(n)]
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{k},P{k},Plain\n" for k in range(n)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(n)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\n"
        + "".join(f"S{k},1,1,1,1,1,1,1,20200101,{days[k]:%Y%m%d}\n" for k in range(n)),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "a", days)
    trips = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
    del trips[:]
    trips.extend(f"P{k}" for k in range(n))
    scopes = []

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        scopes.append(scope.entries)

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    assert any(entry[-1] == "POPUP" for entry in scopes[0])
    if n <= 50:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = scopes
        assert lazy == built
    return taken


def test_an_entity_s_days_are_listed_once_whatever_its_trips_last_date() -> None:
    """One entity sends 400 trips on 400 days, each trip's service ending
    on another of them: the days the entity is left are listed once, and
    each trip's dates found among them by bisection -- not listed again
    for every last date.
    """
    _services_ending_apart(40)
    # About 478,000 steps, linear in trips and days; 1,950,000 when each
    # last date listed the days again: trips times days.
    assert _services_ending_apart(400) < 700_000


def _services_with_exceptions(services: int) -> int:
    """Steps POPUP's alert scope takes: one entity sends P0 by POPUP on
    365 days, and each of ``services`` services, P0's among them, runs on
    those days by exceptions alone."""
    first = date(2026, 1, 1)
    days = [first + timedelta(days=d) for d in range(365)]
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{k},P{k},Plain\n" for k in range(services)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(services)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\n",
        calendar_dates="service_id,date,exception_type\n"
        + "".join(f"S{k},{day:%Y%m%d},1\n" for k in range(services) for day in days),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "a", days)
    message.entity[-1].trip_modifications.selected_trips[0].trip_ids[0] = "P0"

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        assert any(entry[-1] == "POPUP" for entry in scope.entries)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    return taken


def test_an_entity_s_days_read_only_its_trips_services_exceptions() -> None:
    """One entity sends one trip on 365 days, and 400 services run on each
    of them by exceptions: the days read the exceptions of the trip's
    service alone, not every service's on every day.
    """
    # About 37,000 steps (22,000 with one service); 1,200,000 when the
    # days read every service's exceptions: services times days.
    assert _services_with_exceptions(400) < 100_000


def _two_days_apart(gap: int) -> int:
    """Steps POPUP's alert scope takes: 100 trips of one service, run by
    exceptions on every day of ten years; 100 entities, each sending a
    trip of its own by POPUP on two days ``gap`` days apart.
    """
    first = date(2026, 1, 1)
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{k},Plain\n" for k in range(100)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(100)
        ),
        calendar_dates="service_id,date,exception_type\n"
        + "".join(f"S,{first + timedelta(days=day):%Y%m%d},1\n" for day in range(3650)),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    for k in range(100):
        days = [first + timedelta(days=k), first + timedelta(days=k + gap)]
        _popup_on(message, f"e{k}", days)
        message.entity[-1].trip_modifications.selected_trips[0].trip_ids[0] = f"P{k}"
    entries = []

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        entries.append(scope.entries)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    assert any(entry[-1] == "POPUP" for entry in entries[0])
    return taken


def test_an_entity_s_days_read_its_service_s_exceptions_on_those_days_alone() -> None:
    """100 entities each send a trip by POPUP on two days 3000 days apart,
    its service run by exceptions every day: each reads the exceptions
    on its two days alone, not on every day between them.
    """
    # About 218,000 steps either way; 1,410,000 days apart when the days
    # read every exception between their first and last: entities times
    # the days between.
    assert _two_days_apart(3000) < 1.5 * _two_days_apart(1)


def _delayed_for_days(n: int) -> int:
    """Steps a board at S0 takes, 07:50 to 08:20 on the last of n days: one
    entity delays n trips from S2 on by n days, on each of the n days, and
    leaves S0 alone. Up to 50, the board is also the one built up front.
    """
    first = date(2026, 1, 5)
    days = [first + timedelta(days=d) for d in range(n)]
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{k},Plain\n" for k in range(n)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            f"P{k},08:20:00,08:20:00,S2,3\n"
            for k in range(n)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20200101,20401231\n",
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    selection = message.entity.add(id="a").trip_modifications
    selection.selected_trips.add().trip_ids.extend(f"P{k}" for k in range(n))
    selection.service_dates.extend(f"{day:%Y%m%d}" for day in days)
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.propagated_modification_delay = 86400 * n
    last = days[-1]
    start = datetime(last.year, last.month, last.day, 7, 50, tzinfo=UTC)
    boards = []

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S0"], limit=None)],
            start=start,
            end=start + timedelta(minutes=30),
        )
        boards.append([_arrival(row) for row in rows])

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    assert len(boards[0]) == n
    if n <= 50:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = boards
        assert lazy == built
    return taken


def test_a_board_reads_the_days_a_detour_places_its_stops_times_on() -> None:
    """One entity delays 400 trips by 400 days from S2 on, on each of 400
    days: a board at S0, which it leaves alone, reads the day each trip's
    run calls there -- not every day the delay could reach, for every
    trip.
    """
    _delayed_for_days(20)
    # About 600,000 steps, linear in trips and days; 12,100,000 when each
    # trip read every day its delay reaches: trips times days.
    assert _delayed_for_days(400) < 1_000_000


def _replacements_apart(
    trips: int, replacements: int, days: int, at: datetime
) -> tuple[int, list[tuple[object, ...]]]:
    """Steps a board at X0 takes, 30 minutes from ``at``, and its rows: one
    entity sends ``trips`` trips from 2026-01-01 on, ``days`` days, by
    ``replacements`` stops X0.. in S1's place, each two days after the
    one before. Up to 10 trips and days, the board is also the one built
    up front.
    """
    files = _feed(
        stops="stop_id,stop_name,stop_lat,stop_lon\nS0,0,0,0\nS1,1,0,0\n",
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{t},Plain\n" for t in range(trips)),
        stop_times=_HEADER
        + "".join(
            f"P{t},08:00:00,08:00:00,S0,1\nP{t},08:10:00,08:10:00,S1,2\n"
            for t in range(trips)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20000101,20991231\n",
    )
    first = date(2026, 1, 1)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for k in range(replacements):
        stop = message.entity.add(id=f"x{k}").stop
        stop.stop_id = f"X{k}"
        stop.stop_lat = 1.0
        stop.stop_lon = 1.0
    selection = message.entity.add(id="mod").trip_modifications
    selection.selected_trips.add().trip_ids.extend(f"P{t}" for t in range(trips))
    selection.service_dates.extend(
        f"{first + timedelta(days=d):%Y%m%d}" for d in range(days)
    )
    modification = selection.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    for k in range(replacements):
        replacement = modification.replacement_stops.add()
        replacement.stop_id = f"X{k}"
        replacement.travel_time_to_stop = 2 * 86400 * k
    boards = []

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["X0"], limit=None)],
            start=at,
            end=at + timedelta(minutes=30),
        )
        boards.append([_arrival(row) for row in rows])

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**8)
    if trips <= 10 and days <= 10:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = boards
        assert lazy == built
    return taken, boards[0]


def test_a_board_reads_where_a_detour_places_its_stops_times_alone() -> None:
    """One entity sends a trip on 400 days by 400 replacements, two days
    apart: a board at the first, on the last day, reads where the detour
    places its time -- not where each other replacement's is, on every
    day.
    """
    last = datetime(2026, 1, 10, 8, tzinfo=UTC)
    _replacements_apart(1, 10, 10, last)
    # About 124,000 steps, linear in days and replacements; 6,600,000 when
    # every replacement's times were read on every day: days times
    # replacements.
    taken, rows = _replacements_apart(1, 400, 400, last + timedelta(days=390))
    assert len(rows) == 1
    assert taken < 300_000


def test_a_board_between_where_a_detour_places_times_reads_no_run() -> None:
    """One entity sends 400 trips on one day by 400 replacements, two days
    apart: a board at the first, the day after, between where its time and
    the next one's are, reads no trip's run -- nor the other replacements'
    times for every trip.
    """
    between = datetime(2026, 1, 2, 20, tzinfo=UTC)
    assert _replacements_apart(10, 10, 1, between)[1] == []
    # About 306,000 steps, linear in trips and replacements; 3,800,000
    # when every trip read every replacement's times: trips times
    # replacements.
    taken, rows = _replacements_apart(400, 400, 1, between)
    assert rows == []
    assert taken < 600_000


def _named_again(
    trips: int,
    days: int,
    entities: Sequence[tuple[str, int | range, int | range]],
    *,
    board: str = "POPUP",
    start: Mapping[int, str | Sequence[str]] | None = None,
    apart: int = 0,
) -> tuple[int, int]:
    """Steps POPUP's board takes, and its rows: ``trips`` plain trips P0..,
    S0 at 08:00 then S1 at 08:10, every day of 2026; then ``entities``,
    each (its replacement stop for S1 -- or "" to delay S1 a minute
    instead -- the first trips it names or those of a range, its first
    days or those of a range), in feed order;
    those ``start`` holds name only the runs of those starts. Each trip
    runs ``apart`` seconds after the one before. The board
    reads every day any names. Up to 20 trips, its rows are
    also those built up front.
    """
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S,P{k},Plain\n" for k in range(trips)),
        stop_times=_HEADER
        + "".join(
            f"P{k},{_clock(28800 + k * apart)},{_clock(28800 + k * apart)},S0,1\n"
            f"P{k},{_clock(29400 + k * apart)},{_clock(29400 + k * apart)},S1,2\n"
            for k in range(trips)
        ),
        calendar="service_id,monday,tuesday,wednesday,thursday,friday,saturday,"
        "sunday,start_date,end_date\nS,1,1,1,1,1,1,1,20260101,20261231\n",
    )
    first = date(2026, 1, 1)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    for n, (replacement_stop, named, listed) in enumerate(entities):
        selection = message.entity.add(id=f"mod{n}").trip_modifications
        selection.selected_trips.add().trip_ids.extend(
            f"P{k}" for k in (range(named) if isinstance(named, int) else named)
        )
        selection.service_dates.extend(
            f"{first + timedelta(days=day):%Y%m%d}"
            for day in (range(listed) if isinstance(listed, int) else listed)
        )
        if start is not None and n in start:
            listed_starts = start[n]
            selection.start_times.extend(
                [listed_starts] if isinstance(listed_starts, str) else listed_starts
            )
        modification = selection.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        if replacement_stop:
            modification.end_stop_selector.stop_sequence = 2
            replacement = modification.replacement_stops.add()
            replacement.stop_id = replacement_stop
            replacement.travel_time_to_stop = 300 + n
        else:
            modification.propagated_modification_delay = 60
    start = datetime(2026, 1, 1, tzinfo=UTC)
    boards: list[list[tuple[object, ...]]] = []

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery([board], limit=None)],
            start=start,
            end=start + timedelta(days=days),
        )
        boards.append([_arrival(row) for row in rows])

    async def up_front(handle: TransitFeedHandle) -> None:
        _up_front(handle)
        await body(handle)

    index = _build_index_from_files(files)
    _, taken = steps_taken(lambda: _run(index, body, message), budget=10**10)
    if trips <= 20:
        _run(_build_index_from_files(files), up_front, message)
        lazy, built = boards
        assert lazy == built
    return taken, len(boards[0])


@pytest.mark.parametrize("by_start", [False, True], ids=["every run", "by start"])
def test_a_board_reads_no_day_a_later_entity_takes_every_run_on(
    by_start: bool,
) -> None:
    """One entity sends 200 trips by POPUP on 200 days; a later one names
    the same trips and days -- every run, or each trip's one run by its
    start -- and delays them instead, taking every run: POPUP's board is
    empty, found once for the trips the two share -- not by asking, for
    each trip and day, which entity takes its run.
    """
    start = {1: "08:00:00"} if by_start else None
    assert _named_again(10, 10, [("POPUP", 10, 10), ("", 10, 10)], start=start)[1] == 0
    # About 283,000 steps (286,000 by start), linear in trips and days;
    # 4,030,000 (5,230,000) when each trip's day asked which entity takes
    # it: trips times days.
    taken, rows = _named_again(
        200, 200, [("POPUP", 200, 200), ("", 200, 200)], start=start
    )
    assert rows == 0
    assert taken < 1_000_000


@pytest.mark.parametrize(
    ("named", "listed"), [(199, 200), (200, 199)], ids=["trips", "days"]
)
def test_a_board_reads_the_runs_a_later_entity_leaves_alone(
    named: int, listed: int
) -> None:
    """As above, but the later entity names all but the last trip, or
    lists all but the last day: POPUP's board shows the 200 runs left,
    reading those alone -- not every trip on every day.
    """
    small = _named_again(10, 10, [("POPUP", 10, 10), ("", named - 190, listed - 190)])
    assert small[1] == 10
    # About 591,000 steps (758,000 by days), linear in trips and days;
    # 4,290,000 (4,150,000) when each trip's day asked which entity takes
    # it: trips times days.
    taken, rows = _named_again(200, 200, [("POPUP", 200, 200), ("", named, listed)])
    assert rows == 200
    assert taken < 1_500_000


def test_a_board_reads_each_trip_s_day_once_however_many_entities_name_it() -> None:
    """40 entities each send the same 40 trips by POPUP, each by its own
    time, on the same 40 days: each run takes the last, and POPUP's board
    reads each trip's day once -- each earlier entity's days found taken
    once for all its trips, not once per trip and day.
    """
    _named_again(10, 10, [("POPUP", 10, 10)] * 10)
    # About 2,190,000 steps, linear in the message and rows; 6,990,000
    # when each entity asked of each trip's day which takes it: entities
    # times trips times days.
    taken, rows = _named_again(40, 40, [("POPUP", 40, 40)] * 40)
    assert rows == 1600
    assert taken < 3_500_000


def test_a_board_of_an_entity_published_again_and_again_costs_it_once() -> None:
    """One entity sends 20 trips by POPUP on 40 days, published 20 times
    over: POPUP's board reads its runs once, as if it were published once
    -- every copy but the last found taken once for all its trips.
    """
    once, rows = _named_again(20, 40, [("POPUP", 20, 40)])
    again, rows_again = _named_again(20, 40, [("POPUP", 20, 40)] * 20)
    assert rows == rows_again == 800
    # About 961,000 steps to 786,000 once; 2,130,000 when each copy asked
    # of each trip's day which takes it.
    assert again < 1.5 * once


def test_a_board_finds_an_entity_s_days_taken_by_the_next_copy_alone() -> None:
    """One entity sends a trip by POPUP on 100 days, published 200 times
    over: each copy's days are found taken once, from each day's last
    copy -- not from every later copy: copies times days, not their square.
    """
    _named_again(1, 10, [("POPUP", 1, 10)] * 10)
    # About 1,091,000 steps; 1,930,000 when each copy's day asked which
    # copy takes it, and 11,100,000 when every later copy's days were read
    # for each: copies squared times days.
    taken, rows = _named_again(1, 100, [("POPUP", 1, 100)] * 200)
    assert rows == 100
    assert taken < 1_500_000


@pytest.mark.parametrize("by_start", [False, True], ids=["every run", "by start"])
def test_a_board_of_entities_naming_a_trip_each_on_its_own_day_costs_each_once(
    by_start: bool,
) -> None:
    """800 entities each send a trip by POPUP on a day of their own -- every
    run, or its one run by start -- as the spec has it: one entity per run
    and date. POPUP's board reads each entity's day once -- not, for each,
    the days of every later one naming the trip.
    """
    start = dict.fromkeys(range(800), "08:00:00") if by_start else None
    entities = [("POPUP", 1, range(n, n + 1)) for n in range(800)]
    assert _named_again(1, 10, entities[:10], start=start)[1] == 10
    # About 328,000 steps (399,000 by start), linear in the entities;
    # 4,340,000 (4,400,000) when each entity's days were found from every
    # later one's: entities squared.
    taken, rows = _named_again(1, 1, entities, start=start)
    assert rows == 1
    assert taken < 800_000


@pytest.mark.parametrize("by_start", [False, True], ids=["every run", "by start"])
def test_a_board_of_an_entity_overridden_day_by_day_costs_its_days_once(
    by_start: bool,
) -> None:
    """One entity sends a trip by POPUP on 800 days; 800 later ones each
    send it by POPUP on one of those days instead -- every run, or its one
    run by start. POPUP's board reads each entity's days once -- not, for
    each, the days of every later one naming the trip.
    """
    start = dict.fromkeys(range(1, 801), "08:00:00") if by_start else None
    entities = [("POPUP", 1, 800)] + [("POPUP", 1, range(n, n + 1)) for n in range(800)]
    assert _named_again(1, 10, entities[:11], start=start)[1] == 10
    # About 347,000 steps (418,000 by start), linear in the days;
    # 4,380,000 (4,440,000) when each entity's days were found from every
    # later one's: entities squared.
    taken, rows = _named_again(1, 1, entities, start=start)
    assert rows == 1
    assert taken < 850_000


def test_an_entity_is_left_the_days_no_later_one_takes_its_run_on() -> None:
    """An entity sends every run of P on five days. A later one takes
    every run on the second and third; another, by start, P's 08:00 run
    on the first, second and fifth. The first is left the 08:00 run on
    the fourth day alone, and every other run on all but the second and
    third.
    """
    days = [date(2026, 1, d) for d in range(1, 6)]
    owners = transit_module._Owners(
        [
            TripModifications(frozenset({"P"}), frozenset(days), None, []),
            TripModifications(frozenset({"P"}), frozenset(days[1:3]), None, []),
            TripModifications(
                frozenset({"P"}), frozenset([days[0], days[1], days[4]]), (28800,), []
            ),
        ]
    )
    first = owners.claims[0]
    assert tuple(owners.left(first, "P", (28800, 28801))) == ((3, 4),)
    assert tuple(owners.left(first, "P", (30000, 30001))) == ((0, 1), (3, 5))
    assert tuple(owners.left(first, "P", None)) == ((0, 1), (3, 5))
    assert tuple(owners.left(owners.claims[2], "P", (28800, 28801))) == ((0, 3),)


def test_a_board_reads_an_entity_s_days_once_however_many_runs_it_names() -> None:
    """One entity sends 300 trips, each running a second after the one
    before, by POPUP on 300 days; a later one delays one start of them on
    one day. POPUP's board reads the first's days once, and for each
    trip's run the later one's days naming it -- not the first's days
    again for every run.
    """
    entities = [("POPUP", 300, 300), ("", 300, range(1))]
    assert _named_again(10, 10, entities, start={1: "08:00:00"}, apart=1)[1] == 99
    alone, rows_alone = _named_again(300, 1, entities[:1], apart=1)
    taken, rows = _named_again(300, 1, entities, start={1: "08:00:00"}, apart=1)
    assert (rows_alone, rows) == (300, 299)
    # About 590,000 steps to 563,000 alone; 949,000 when each run read
    # the first's days: runs times days.
    assert taken < 1.3 * alone


_STARTS = [_clock(28800 + k) for k in range(400)]  # trip k's run, a second apart


def test_a_board_of_an_entity_naming_runs_by_start_costs_as_naming_every_run() -> None:
    """One entity sends 400 trips, each running a second after the one
    before, by POPUP on 400 days -- naming each trip's run by its start,
    or every run. POPUP's board costs about the same either way: each run
    asks which entities name it, never the entity's days again.
    """
    small = _named_again(10, 10, [("POPUP", 10, 10)], start={0: _STARTS[:10]}, apart=1)
    assert small[1] == 100
    every, rows_every = _named_again(400, 1, [("POPUP", 400, 400)], apart=1)
    taken, rows = _named_again(
        400, 1, [("POPUP", 400, 400)], start={0: _STARTS}, apart=1
    )
    assert rows == rows_every == 400
    # About 799,000 steps to 754,000 naming every run; 1,917,000 when
    # each run indexed the entity's days: runs times days.
    assert taken < 1.3 * every


def test_a_board_of_an_entity_replaced_by_start_everywhere_reads_its_days_once() -> (
    None
):
    """One entity sends 400 trips by POPUP on 400 days; a later one sends
    every trip's run by S2 instead, naming each by its start, on the same
    days. POPUP's board is empty: the first's days are found taken once
    for all its trips, not once per run.
    """
    entities = [("POPUP", 400, 400), ("S2", 400, 400)]
    small = _named_again(
        10, 10, [("POPUP", 10, 10), ("S2", 10, 10)], start={1: _STARTS[:10]}, apart=1
    )
    assert small[1] == 0
    # About 314,000 steps, linear in the trips and days; 2,391,000 when
    # each run read the later entity's days: runs times days.
    taken, rows = _named_again(400, 1, entities, start={1: _STARTS}, apart=1)
    assert rows == 0
    assert taken < 650_000


def test_a_board_skips_the_days_taken_from_an_entity_without_copying_the_rest() -> None:
    """One entity sends 400 trips, each a second after the one before, by
    POPUP on 400 days; a later one sends them every other day, and a last
    one each trip's run by start on the first day. POPUP's board costs
    about as without the last: each run skips the days taken from the
    first as it reads, never copying those left for each run.
    """
    entities = [
        ("POPUP", 400, 400),
        ("POPUP", 400, range(1, 400, 2)),
        ("POPUP", 400, range(1)),
    ]
    small = [
        (stop, 10, days if isinstance(days, range) else 10)
        for stop, _, days in entities
    ]
    assert _named_again(10, 10, small, start={2: _STARTS[:10]}, apart=1)[1] == 100
    without, rows_without = _named_again(400, 1, entities[:2], apart=1)
    taken, rows = _named_again(400, 1, entities, start={2: _STARTS}, apart=1)
    assert rows == rows_without == 400
    # About 1,241,000 steps to 919,000 without the last (whose runs each
    # ask which entity takes them); 1,716,000 to 903,000 when each run
    # copied the days left it: runs times days.
    assert taken < 1.6 * without


def test_a_board_skips_the_days_two_kinds_of_entities_take_in_turn_at_once() -> None:
    """One entity sends 200 trips, each a second after the one before, by
    POPUP on 360 days; a later one sends them every other day, and a last
    one each trip's run by start on each day between but the last. Only
    the last day is left the first, as when one later entity sends them
    on every day but the last: each run skips what the two take together,
    not the one's days and the other's in turn.
    """
    days = 360
    alone, rows_alone = _named_again(
        200, days, [("POPUP", 200, days), ("S2", 200, days - 1)], apart=1
    )
    taken, rows = _named_again(
        200,
        days,
        [
            ("POPUP", 200, days),
            ("S2", 200, range(0, days, 2)),
            ("S3", 200, range(1, days - 1, 2)),
        ],
        start={2: _STARTS[:200]},
        apart=1,
    )
    assert rows == rows_alone == 200
    # About 921,000 steps to 825,000 with one later entity; 1,547,000
    # when each run read the two's days in turn: runs times days.
    assert taken < 1.3 * alone


def _sets_apart(trips: int) -> list[tuple[str, int | range, int | range]]:
    """One entity sending ``trips`` trips by POPUP on as many days; a later
    one sending each trip's run by S2, by start, on as many days after
    those; and one more per trip, sending its run by S3, by start, on a
    day after all those: no two entities on one run and date."""
    return [
        ("POPUP", trips, trips),
        ("S2", trips, range(trips, 2 * trips)),
        *(
            ("S3", range(k, k + 1), range(2 * trips, 2 * trips + 1))
            for k in range(trips)
        ),
    ]


def test_a_board_reads_an_entity_s_days_once_for_trips_no_two_name_alike() -> None:
    """As above, with 300 trips: no two trips are named by the same
    entities, so each run asks a set of entities of its own -- the second
    and its trip's own -- of the first's days. POPUP's board compares the
    first's days with the second's -- sharing none -- once, for every set
    the second is in, not once per set.
    """
    start = {1: _STARTS[:10], **{2 + k: [_STARTS[k]] for k in range(10)}}
    small = _named_again(10, 10, _sets_apart(10), start=start, apart=1)
    assert small[1] == 100
    start = {1: _STARTS[:300], **{2 + k: [_STARTS[k]] for k in range(300)}}
    alone, rows_alone = _named_again(300, 1, _sets_apart(300)[:1], apart=1)
    taken, rows = _named_again(300, 1, _sets_apart(300), start=start, apart=1)
    assert rows == rows_alone == 300
    # About 776,000 steps to 568,000 for the first alone (the rest of
    # the message read); 1,049,000 when each set indexed its entities'
    # days, and 2,373,000 when each run read them: trips times days.
    assert taken < 1.6 * alone


def test_a_board_reads_what_one_set_of_entities_takes_once_for_every_group() -> None:
    """One entity sends 400 trips, each a second after the one before, by
    POPUP on 720 days, and a later one every other day; then one more per
    trip, sending its run by start on a day after those: no two trips
    are named by the same entities, but each group's entities naming
    every run are the same two. What the second takes from the first is
    read once, as one set's, for every group: POPUP's board costs about
    as without the second.
    """
    days = 720
    entities: list[tuple[str, int | range, int | range]] = [
        ("POPUP", 400, days),
        ("S2", 400, range(1, days, 2)),
        *(("S3", range(k, k + 1), range(days + k, days + k + 1)) for k in range(400)),
    ]
    start = {2 + k: _STARTS[k] for k in range(400)}
    without, rows_without = _named_again(
        400,
        1,
        [entities[0], *entities[2:]],
        start={k - 1: v for k, v in start.items()},
        apart=1,
    )
    taken, rows = _named_again(400, 1, entities, start=start, apart=1)
    assert rows == rows_without == 400
    # About 1,025,000 steps to 935,000 without the second; 1,613,000
    # when each group made a set of its own, read again, and 2,755,000
    # when each run read what the set takes: groups times days.
    assert taken < 1.3 * without


def test_a_board_reads_what_one_set_takes_once_for_every_set_beside_it() -> None:
    """One entity sends 400 trips, each a second after the one before, by
    POPUP on 720 days, and a later one every other day; nine more each
    send by start, on the third day, the runs of the trips with a bit of
    their number set: each trip's run on the first day is asked of the two
    and a set of the nine of its own. What the second takes from the
    first is read once for every set beside it, and the two lists are
    joined only once walking them costs as much: POPUP's board, of the
    first day, costs about as without the second.
    """
    days = 720
    entities: list[tuple[str, int | range, int | range]] = [
        ("POPUP", 400, days),
        ("S2", 400, range(1, days, 2)),
        *(("S3", 400, range(2, 3)) for _ in range(9)),
    ]
    start = {
        2 + bit: [_STARTS[k] for k in range(400) if k >> bit & 1] for bit in range(9)
    }
    without, rows_without = _named_again(
        400,
        1,
        [entities[0], *entities[2:]],
        start={k - 1: v for k, v in start.items()},
        apart=1,
    )
    taken, rows = _named_again(400, 1, entities, start=start, apart=1)
    assert rows == rows_without == 400
    # About 1,421,000 steps to 1,326,000 without the second; 3,151,000
    # when each run read again what the second takes, and 1,991,000 when
    # each set beside it joined the two's lists: sets times days.
    assert taken < 1.25 * without


def _own_services(
    trips: int, days: int | Sequence[int], *, added: Sequence[int] | None = None
) -> tuple[int, int]:
    """Steps and SQLite ops POPUP's alert scope takes: ``trips`` trips,
    each of its own service running daily by calendar -- or with none,
    ADDED on the ``added`` days instead; one entity sending every one by
    POPUP on ``days`` days (the first so many, or those). The services'
    last dates, read once an index for every message (the feed's size),
    are read before."""
    first = date(2026, 1, 1)
    running = (
        {
            "calendar_dates": "service_id,date,exception_type\n"
            + "".join(
                f"S{k},{first + timedelta(days=day):%Y%m%d},1\n"
                for k in range(trips)
                for day in added
            )
        }
        if added is not None
        else {
            "calendar": "service_id,monday,tuesday,wednesday,thursday,friday,"
            "saturday,sunday,start_date,end_date\n"
            + "".join(f"S{k},1,1,1,1,1,1,1,20200101,20991231\n" for k in range(trips))
        }
    )
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{k},P{k},Plain\n" for k in range(trips)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(trips)
        ),
        **running,
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    listed = range(days) if isinstance(days, int) else days
    _popup_on(message, "a", [first + timedelta(days=day) for day in listed])
    named = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
    del named[:]
    named.extend(f"P{k}" for k in range(trips))

    async def body(handle: TransitFeedHandle) -> None:
        [scope] = await handle._board_scopes([(("POPUP",), ("R",))], [message])
        assert any(entry[-1] == "POPUP" for entry in scope.entries)

    index = _build_index_from_files(files)
    index._service_last_dates()
    (_, taken), ops = sql_ops_taken(
        index._conn,
        lambda: steps_taken(lambda: _run(index, body, message), budget=10**8),
        budget=10**9,
    )
    return taken, ops


def test_an_entity_s_days_seek_each_service_s_exceptions_once_where_none() -> None:
    """One entity sends 400 trips, each of its own service with no
    exceptions, on 400 days: each service's exceptions are sought once,
    finding none -- not looked up day by day: services times days inside
    SQLite, which the library's steps don't see.
    """
    taken, ops = _own_services(400, 400)
    # About 439,000 steps and 83,000 SQLite ops; 566,000 ops when every
    # day was looked up for every service.
    assert taken < 1_000_000
    assert ops < 170_000


def test_an_entity_s_days_find_where_each_listed_service_runs_from_its_first() -> None:
    """One entity sends 200 trips, each of its own service with no
    calendar but an ADDED exception on every day, on 400 days: each
    service's first day running is found from its first exception, never
    reading the others: not services times days, inside SQLite or out.
    """
    taken, ops = _own_services(200, 400, added=range(400))
    # About 208,000 steps and 41,000 SQLite ops; 1,407,000 and 598,000
    # when each service's exceptions on the days were read whole.
    assert taken < 420_000
    assert ops < 85_000


def test_an_entity_s_days_find_each_service_s_one_exception_by_seeking_it() -> None:
    """As above, each service ADDED on the last of the 400 days alone:
    each finds it by one seek of its exceptions from the first day, not
    a seek from each day on the way.
    """
    taken, ops = _own_services(200, 400, added=range(399, 400))
    # About 208,000 steps and 41,000 SQLite ops; 2,914,000 and 2,747,000
    # when each day on the way was sought from.
    assert taken < 420_000
    assert ops < 85_000


def test_an_entity_s_weekends_read_each_weekday_service_s_exceptions_once() -> None:
    """One entity sends 200 trips, each of its own service with no
    calendar but ADDED on every weekday, on each weekend day of two
    years: none runs on any, but each has exceptions between each two.
    Each service's are sought a few times, then read on the days at
    once: not a seek per day for every service.
    """
    weeks = range(0, 728, 7)  # 2026-01-01 is a Thursday: days 2 and 3 a weekend
    weekends = [week + day for week in weeks for day in (2, 3)]
    weekdays = [week + day for week in weeks for day in (0, 1, 4, 5, 6)]
    taken, ops = _own_services(200, weekends, added=weekdays)
    # About 155,000 steps and 760,000 SQLite ops, each service's days
    # looked up on it; 784,000 steps when each service sought its next
    # exception from each day.
    assert taken < 300_000
    assert ops < 1_500_000


def _dated_trips_board(
    count: int, stop_id: str, *, repeating: bool = False
) -> tuple[int, int, int]:
    """Steps, SQLite ops and rows of ``stop_id``'s board over ``count``
    dates: a feed with no calendar gives each date its own service, and
    each its own trip -- repeating every half hour from 08:00 to 09:00,
    where ``repeating``; one entity sends every trip by POPUP, in S1's
    place, on all the dates. The services' last dates, read once an index
    for every message (the feed's size), are read before."""
    first = date(2026, 1, 5)
    days = [first + timedelta(days=day) for day in range(count)]
    starts = ("00:00:00", "00:10:00") if repeating else ("08:00:00", "08:10:00")
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{day},P{day},Plain\n" for day in range(count)),
        stop_times=_HEADER
        + "".join(
            f"P{day},{starts[0]},{starts[0]},S0,1\nP{day},{starts[1]},{starts[1]},S1,2\n"
            for day in range(count)
        ),
        calendar_dates="service_id,date,exception_type\n"
        + "".join(f"S{day},{run:%Y%m%d},1\n" for day, run in enumerate(days)),
        **(
            {
                "frequencies": "trip_id,start_time,end_time,headway_secs,exact_times\n"
                + "".join(f"P{day},08:00:00,09:00:00,1800,1\n" for day in range(count))
            }
            if repeating
            else {}
        ),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "a", days)
    named = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
    del named[:]
    named.extend(f"P{day}" for day in range(count))
    start = datetime(2026, 1, 5, tzinfo=UTC)
    found: list[int] = []

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery([stop_id], limit=None)],
            start=start,
            end=start + timedelta(days=count),
        )
        found.append(len(rows))

    index = _build_index_from_files(files)
    index._service_last_dates()
    (_, taken), ops = sql_ops_taken(
        index._conn,
        lambda: steps_taken(lambda: _run(index, body, message), budget=10**8),
        budget=10**9,
    )
    return taken, ops, found[0]


def test_a_board_reads_each_named_trip_on_the_days_its_service_runs() -> None:
    """A feed with no calendar gives each of 640 dates its own service,
    and each its own trip; one entity sends every trip by POPUP on all
    the dates. POPUP's board over them reads each trip on the one day it
    runs: not every trip on every date the entity lists, dates squared.
    """
    taken, ops, rows = _dated_trips_board(640, "POPUP")
    assert rows == 640
    # About 2,790,000 steps and 367,000 SQLite ops; 5,050,000 steps when
    # every trip was read on every day in the board's slices.
    assert taken < 3_800_000
    assert ops < 700_000


def test_a_board_skips_each_repeating_trip_on_the_days_its_service_runs() -> None:
    """As above, each trip repeating twice a day: S1's board leaves out
    the runs the detour moves off S1 on the one day each trip runs, not
    every trip on every date the entity lists. (Its SQLite ops are the
    schedule's own read at S1, which grows as without the detour.)
    """
    taken, _ops, rows = _dated_trips_board(640, "S1", repeating=True)
    assert rows == 0
    # About 4,770,000 steps; 7,120,000 when every trip was skipped on
    # every day in the board's slices.
    assert taken < 5_800_000


def _weekend_entity_board(trips: int, weeks: int, calls: int) -> tuple[int, int]:
    """Steps and SQLite ops of POPUP's open-ended board of its next
    ``calls``: ``trips`` trips, each of its own service with no calendar but
    ADDED on every weekday of ``weeks`` weeks from a Monday, and W's trip
    ADDED on every weekend day; one entity sends every one by POPUP on
    each weekend day of those weeks. The
    services' last dates, read once an index for every message (the
    feed's size), are read before."""
    first = date(2026, 1, 5)  # a Monday
    weekdays = [week * 7 + day for week in range(weeks) for day in range(5)]
    weekends = [week * 7 + day for week in range(weeks) for day in (5, 6)]
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{k},P{k},Plain\n" for k in range(trips))
        + "R,W,PW,Plain\n",
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in [*range(trips), "W"]
        ),
        calendar_dates="service_id,date,exception_type\n"
        + "".join(
            f"S{k},{first + timedelta(days=day):%Y%m%d},1\n"
            for k in range(trips)
            for day in weekdays
        )
        + "".join(f"W,{first + timedelta(days=day):%Y%m%d},1\n" for day in weekends),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "weekends", [first + timedelta(days=day) for day in weekends])
    named = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
    del named[:]
    named.extend([*(f"P{k}" for k in range(trips)), "PW"])

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=calls)],
            start=datetime(2026, 1, 5, tzinfo=UTC),
        )
        assert len(rows) == calls

    index = _build_index_from_files(files)
    index._service_last_dates()
    (_, taken), ops = sql_ops_taken(
        index._conn,
        lambda: steps_taken(lambda: _run(index, body, message), budget=10**8),
        budget=10**9,
    )
    return taken, ops


def test_an_open_board_reads_a_weekend_entity_s_trips_on_the_days_it_reaches() -> None:
    """100 trips, each of its own weekday service with no calendar; one
    entity sends every one by POPUP on each weekend of two years, or of
    eight. POPUP's next 100 calls find where each service runs on the
    weekend days the board reaches, reading its exceptions on those --
    the same, however many more days the entity lists: never each one it
    lists, for every service.
    """
    near_taken, near_ops = _weekend_entity_board(100, 104, 100)
    taken, ops = _weekend_entity_board(100, 416, 100)
    # About 1,180,000 steps and 607,000 SQLite ops either way; 770,000
    # ops over two years and 1,830,000 over eight when a service's
    # exceptions were read on every day the entity lists.
    assert ops < near_ops * 1.1
    assert taken < near_taken * 1.1
    assert ops < 1_000_000


@pytest.mark.parametrize(("days", "indexed"), [(7, False), (60, True)])
def test_a_board_of_a_few_days_reads_its_trips_days_by_date(
    days: int, indexed: bool
) -> None:
    """Ten trips, each of its own weekday service with no calendar; one
    entity sends every one by POPUP on each of 120 days. POPUP's board
    of a week reads each trip's days by date, as every trip shares --
    never indexing the entity's dates to find where each service runs
    first, a read of its own; a board of two months does.
    """
    first = date(2026, 1, 5)  # a Monday
    every = [first + timedelta(days=day) for day in range(120)]
    files = _feed(
        stops=_STOPS,
        trips="route_id,service_id,trip_id,trip_headsign\n"
        + "".join(f"R,S{k},P{k},Plain\n" for k in range(10)),
        stop_times=_HEADER
        + "".join(
            f"P{k},08:00:00,08:00:00,S0,1\nP{k},08:10:00,08:10:00,S1,2\n"
            for k in range(10)
        ),
        calendar_dates="service_id,date,exception_type\n"
        + "".join(
            f"S{k},{day:%Y%m%d},1\n"
            for k in range(10)
            for day in every
            if day.weekday() < 5
        ),
    )
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    stop = message.entity.add(id="popup").stop
    stop.stop_id = "POPUP"
    stop.stop_lat = 1.0
    stop.stop_lon = 1.0
    _popup_on(message, "every", every)
    named = message.entity[-1].trip_modifications.selected_trips[0].trip_ids
    del named[:]
    named.extend(f"P{k}" for k in range(10))
    index = _build_index_from_files(files)
    built: list[int] = []
    run_day_index = index.run_day_index

    def counted(dates: Sequence[date]) -> Any:
        built.append(len(dates))
        return run_day_index(dates)

    index.run_day_index = counted  # type: ignore[method-assign]
    start = datetime(2026, 2, 2, tzinfo=UTC)  # a Monday

    async def body(handle: TransitFeedHandle) -> None:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["POPUP"], limit=None)],
            start=start,
            end=start + timedelta(days=days),
        )
        weekdays = sum(
            (start + timedelta(days=day)).weekday() < 5 for day in range(days)
        )
        assert len(rows) == 10 * weekdays

    _run(index, body, message)
    assert bool(built) is indexed


def test_the_runs_a_group_s_listing_entities_name_are_found_by_their_starts() -> None:
    """An entity sends every run of P on three days; later ones name P's
    run starting at 100 on the second day, and at 200 on the third. Each
    run is left the first entity but on the days one of those names it
    -- asked of each entity at first, then, once that has cost as much as
    indexing their starts, of the index: a headway slot holding both
    starts too.
    """
    days = [date(2026, 1, d) for d in range(1, 4)]
    owners = transit_module._Owners(
        [
            TripModifications(frozenset({"P"}), frozenset(days), None, []),
            TripModifications(frozenset({"P"}), frozenset(days[1:2]), (100,), []),
            TripModifications(frozenset({"P"}), frozenset(days[2:3]), (200,), []),
        ]
    )
    first = owners.claims[0]
    assert tuple(owners.left(first, "P", (100, 101))) == ((0, 1), (2, 3))
    assert owners._listers[0].starts is not None  # asking both cost their starts
    assert tuple(owners.left(first, "P", (200, 201))) == ((0, 2),)
    assert tuple(owners.left(first, "P", (300, 301))) == ((0, 3),)
    assert tuple(owners.left(first, "P", (100, 200))) == ((0, 1), (2, 3))
    assert tuple(owners.left(first, "P", (100, 250))) == ((0, 1),)


def test_days_taken_both_whole_and_by_start_are_skipped_once() -> None:
    """An entity sends every run of P on four days; a later one every run
    on the first three, and another P's run starting at 100 on the second.
    That run is left the first entity on the last day alone, the days the
    two take overlapping; the second, on its first and third.
    """
    days = [date(2026, 1, d) for d in range(1, 5)]
    owners = transit_module._Owners(
        [
            TripModifications(frozenset({"P"}), frozenset(days), None, []),
            TripModifications(frozenset({"P"}), frozenset(days[:3]), None, []),
            TripModifications(frozenset({"P"}), frozenset(days[1:2]), (100,), []),
        ]
    )
    left = owners.left(owners.claims[0], "P", (100, 101))
    assert tuple(left) == ((3, 4),)
    assert list(left.pieces(1, 3)) == []
    assert tuple(owners.left(owners.claims[1], "P", (100, 101))) == ((0, 1), (2, 3))


def test_a_board_reads_each_entity_s_own_day_against_a_long_later_one() -> None:
    """300 entities each send a trip of their own by POPUP on the first
    day; a later one sends all 300 by S2 every day after, for 1200 days.
    Each trip's entities are a set of their own, and POPUP's board reads
    each first entity's one day against the later one -- not the later
    one's 1200 days for each.
    """
    entities = [("POPUP", range(k, k + 1), 1) for k in range(300)]
    later = [("S2", 300, range(1, 1201))]
    small = _named_again(10, 1, [*entities[:10], ("S2", 10, range(1, 11))])
    assert small[1] == 10
    alone, rows_alone = _named_again(300, 1, entities)
    taken, rows = _named_again(300, 1, entities + later)
    assert rows == rows_alone == 300
    # About 854,000 steps to 770,000 without the later one; 1,212,000
    # when each read the later one's days, and 1,911,000 when each set
    # indexed them: entities times days.
    assert taken < 1.3 * alone


def test_the_entities_assigning_a_trip_on_a_day_are_found_once_per_group() -> None:
    """Two trips the same entities name share the entities assigning them
    on a day, found once for both -- not once per trip, which many trips
    named by many entities would make trips times days times entities.
    """
    message = _naming_many([("POPUP", date(2026, 6, 1), None)] * 3)
    owners = transit_module._Owners(trip_modifications_from_message(message))
    day = date(2026, 6, 2)
    assert owners.day("P0", day) is owners.day("P1", day)
    assert [claim.order for claim in owners.day("P0", day).later] == []
    assert owners.day("P0", day).whole is owners.claims[2]
