"""One rule for which calls a TripModifications detour removes, adds or keeps.

A detoured run is shown "as if the static GTFS would have been modified with
the TripModifications": every selector names a call of the trip's own
schedule (a bare stop_id only on a trip visiting that stop once, as a
StopTimeUpdate's), the rebuilt run stands in place of its schedule whatever
window a query reads, and it shows a call exactly where its schedule would
-- never an untimed one.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta

from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds.models import ArrivalsQuery, TripQuery
from aiomobilitydatabase.feeds.rt import Modification, ReplacementCall
from aiomobilitydatabase.feeds.static_index import TripCall, TripInstanceCalls
from aiomobilitydatabase.feeds.transit import (
    TransitFeedHandle,
    _modified_calls,
    _selector_index,
)

from tests.feeds.test_gtfs_rt_conformance import (
    _DETOURABLE,
    _EIGHT,
    _at,
    _calls,
    _descriptor_message,
    _detour,
    _feed,
    _run_feeds,
    _slot_update,
)

_STOPS = "stop_id,stop_name,stop_lat,stop_lon\n" + "".join(
    f"S{n},{n},0,0\n" for n in range(5)
)
_HEADER = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
# T calls at S0 08:00, S1 untimed, S2 08:20 and S3 08:30.
_UNTIMED = _feed(
    stops=_STOPS,
    stop_times=_HEADER + "T,08:00:00,08:00:00,S0,1\nT,,,S1,2\n"
    "T,08:20:00,08:20:00,S2,3\nT,08:30:00,08:30:00,S3,4\n",
)
# T is a loop: S0 08:00, S1 08:10, S0 again 08:20, S2 08:30.
_LOOP = _feed(
    stops=_STOPS,
    stop_times=_HEADER + "T,08:00:00,08:00:00,S0,1\nT,08:10:00,08:10:00,S1,2\n"
    "T,08:20:00,08:20:00,S0,3\nT,08:30:00,08:30:00,S2,4\n",
)
_ALL = ["S0", "S1", "S2", "S3", "S4"]


def _rows(
    files: dict[str, str],
    message: gtfs_realtime_pb2.FeedMessage,
    *,
    start_minutes: int = -30,
    end_minutes: int = 120,
) -> tuple[list[tuple[object, ...]], list[list[tuple[object, ...]]]]:
    """The board at every stop, and journeys S0->S2, as comparable tuples."""

    async def body(
        handle: TransitFeedHandle,
    ) -> tuple[list[tuple[object, ...]], list[list[tuple[object, ...]]]]:
        window = {
            "start": _at(start_minutes),
            "end": _at(end_minutes),
            "grace": timedelta(0),
        }
        [board] = await handle.get_arrivals([ArrivalsQuery(_ALL, limit=None)], **window)
        journeys = await handle.get_upcoming_trips(
            [TripQuery("S0", "S2", limit=None), TripQuery("S1", "S2", limit=None)],
            **window,
        )
        return (
            [
                (r.trip_id, r.stop_id, r.scheduled_departure, r.predicted_departure)
                for r in board
            ],
            [[(j.trip_id, j.scheduled_departure) for j in rows] for rows in journeys],
        )

    return _run_feeds(files, body, [message])


def _predicting_s1() -> gtfs_realtime_pb2.FeedMessage:
    """A TripUpdate for T giving the untimed S1 a time, 08:12."""
    return _descriptor_message(
        {
            "trip_id": "T",
            "start_date": "20260730",
            "stops": [{"stop": "S1", "departure": _at(12)}],
        }
    )


def test_a_detour_adds_no_row_at_an_untimed_stop() -> None:
    """The schedule's board never shows the untimed S1, even predicted.
    A detour elsewhere (S3 replaced by S4) rebuilds the run, and the
    rebuilt run shows S1 exactly as the schedule does: not at all."""
    plain, _ = _rows(_UNTIMED, _predicting_s1())
    detoured_message = _predicting_s1()
    _detour(detoured_message, start=4, end=4, replacements=[("S4", 300)])
    detoured, journeys = _rows(_UNTIMED, detoured_message)
    assert [row[1] for row in plain] == ["S0", "S2", "S3"]
    assert [row[1] for row in detoured] == ["S0", "S2", "S4"]
    assert journeys[1] == []  # no journey boards at the untimed S1 either


def test_a_frequency_based_run_shows_no_untimed_stop() -> None:
    """A headway-based run is its trip moved to its start: an update giving
    the untimed S1 a time shows no S1 row, as the exact_times=1 repetition
    it would otherwise be shows none."""
    frequencies = "trip_id,start_time,end_time,headway_secs,exact_times\n"
    message = _descriptor_message(
        _slot_update("08:00:00", stops=[{"stop": "S1", "departure": _at(12)}])
    )
    for exact in (0, 1):
        files = {
            **_UNTIMED,
            "frequencies.txt": frequencies + f"T,08:00:00,08:10:00,600,{exact}\n",
        }
        board, _ = _rows(files, message)
        assert [row[1] for row in board] == ["S0", "S2", "S3"], exact


def test_a_detour_outside_a_bounded_window_still_replaces_its_schedule() -> None:
    """The detour replaces S0 and S1 by S3 an hour later and delays S2 by
    an hour, so no call of the rebuilt run falls in 07:55-08:15. The
    calls it removed show there no more than they would on an open window,
    on boards and journeys alike."""
    message = _descriptor_message()
    _detour(message, start=1, end=2, replacements=[("S3", 3600)], delay=3600)
    board, journeys = _rows(_DETOURABLE, message, start_minutes=-5, end_minutes=15)
    assert board == []
    assert journeys == [[], []]
    wide, _ = _rows(_DETOURABLE, message, start_minutes=-5, end_minutes=120)
    assert [(row[1], row[2]) for row in wide] == [("S3", _at(60)), ("S2", _at(80))]


def _loop_detour(
    *,
    start: tuple[int | None, str | None],
    end: tuple[int | None, str | None] | None,
) -> gtfs_realtime_pb2.FeedMessage:
    """A detour of the loop T from ``start`` to ``end`` (each a selector's
    stop_sequence and stop_id), replacing that span by S4 five minutes
    after the stop before it."""
    message = _descriptor_message()
    entity = message.entity.add()
    entity.id = "detour"
    modification = entity.trip_modifications.modifications.add()
    for selector, (sequence, stop_id) in (
        (modification.start_stop_selector, start),
        *(((modification.end_stop_selector, end),) if end is not None else ()),
    ):
        if sequence is not None:
            selector.stop_sequence = sequence
        if stop_id is not None:
            selector.stop_id = stop_id
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "S4"
    replacement.travel_time_to_stop = 300
    entity.trip_modifications.selected_trips.add().trip_ids.append("T")
    entity.trip_modifications.service_dates.append("20260730")
    return message


def test_a_bare_stop_id_names_no_visit_of_a_loop() -> None:
    """ "stop_sequence is required for trips that visit the same stop_id
    more than once (e.g., a loop) to disambiguate": a selector naming the
    repeated S0 by stop_id alone names no call -- at the start (it used to
    be guessed onto the first visit) or at the end -- so that detour is
    dropped and the schedule stands. Its stop_sequence names its visit; a
    stop it visits once is named by stop_id alone."""
    schedule = ["S0", "S1", "S0", "S2"]
    for start, end in (
        ((None, "S0"), (None, "S0")),
        ((None, "S0"), (2, None)),
        ((2, None), (None, "S0")),
    ):
        board, _ = _rows(_LOOP, _loop_detour(start=start, end=end))
        assert [row[1] for row in board] == schedule, (start, end)
    for start, end, shown in (
        ((2, None), (3, "S0"), ["S0", "S4", "S2"]),
        ((None, "S1"), (None, "S1"), ["S0", "S4", "S0", "S2"]),
        ((3, "S0"), None, ["S0", "S1", "S4", "S0", "S2"]),
    ):
        board, _ = _rows(_LOOP, _loop_detour(start=start, end=end))
        assert [row[1] for row in board] == shown, (start, end)


def _instance(calls: list[TripCall]) -> TripInstanceCalls:
    return TripInstanceCalls(
        trip_id="T",
        source_trip_id="T",
        start_secs=None,
        service_date=date(2026, 7, 30),
        day_start_utc=_EIGHT,
        route_id="R",
        service_id="S",
        headsign=None,
        wheelchair_accessible=None,
        bikes_allowed=None,
        direction_id=None,
        trip_short_name=None,
        block_id=None,
        calls=calls,
    )


def _span(
    start: tuple[int | None, str | None], end: tuple[int | None, str | None]
) -> Modification:
    return Modification(
        start_stop_sequence=start[0],
        start_stop_id=start[1],
        end_stop_sequence=end[0],
        end_stop_id=end[1],
        propagated_delay_seconds=0,
        replacements=[ReplacementCall("X", 60)],
    )


def test_selectors_name_calls_of_the_schedule_before_any_detour() -> None:
    """Selectors resolve against "the static GTFS before any
    TripModifications applied": one modification replacing the loop's
    second A leaves A visited once in what remains, but a second one naming
    A by stop_id alone still names no call, as on the schedule."""
    calls = _calls(4, ["A", "B", "A", "C"])
    second_a = calls[2].stop_sequence
    rebuilt = _modified_calls(
        _instance(calls),
        [_span((second_a, None), (second_a, None)), _span((None, "A"), (None, "A"))],
        {},
        {"X": None},  # type: ignore[dict-item]
    )
    assert [call.stop_id for call in rebuilt] == ["A", "B", "X", "C"]


def test_selector_index_follows_the_stop_time_update_rule() -> None:
    """stop_sequence names its call (a stop_id sent with it must agree); a
    bare stop_id names a stop the trip visits once; a replacement call is
    never named; an empty selector names nothing."""
    calls = _calls(4, ["A", "B", "A", "C"])
    sequences = [call.stop_sequence for call in calls]
    assert _selector_index(calls, sequences[2], None) == 2
    assert _selector_index(calls, sequences[2], "A") == 2
    assert _selector_index(calls, sequences[2], "B") is None
    assert _selector_index(calls, 999, None) is None
    assert _selector_index(calls, None, "B") == 1
    assert _selector_index(calls, None, "A") is None
    assert _selector_index(calls, None, "Z") is None
    assert _selector_index(calls, None, None) is None
    inserted = [*calls[:1], replace(calls[1], replacement=True)]
    assert _selector_index(inserted, None, "B") is None
