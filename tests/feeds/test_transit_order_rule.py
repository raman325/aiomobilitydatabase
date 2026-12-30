"""One ordering and limit rule across boards and journeys.

get_scheduled_departures is the schedule-only twin of get_arrivals: with no
realtime, the two order and cut a board identically -- by effective
departure, trip, stop and scheduled times, with rows tied on all of those
in canonical order (run, then stop sequence). A stop-set TripQuery's limit
cuts the merged journeys, never fewer than exist: the merge keeps as many
journeys per boarding as any one pair has.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds.models import ArrivalsQuery, StopArrival, TripQuery
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.test_gtfs_rt_conformance import (
    _EIGHT,
    _descriptor_message,
    _feed,
    _run_feeds,
)
from tests.feeds.test_time_window_properties import (
    _RT_SETTINGS,
    _STARTS,
    _build,
    _feed_variant,
    _run,
    _stop_choices,
)

_STOPS = "stop_id,stop_name,stop_lat,stop_lon\n" + "".join(
    f"S{n},{n},0,0\n" for n in range(4)
)
_HEADER = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
_TRIPS = "route_id,service_id,trip_id,trip_headsign\nR,S,T,Downtown\nR,S,U,Up\n"


def _schedule(stop_times: str) -> dict[str, str]:
    return _feed(stops=_STOPS, trips=_TRIPS, stop_times=_HEADER + stop_times)


async def _both(
    handle: TransitFeedHandle,
    queries: list[ArrivalsQuery],
    start: datetime,
    end: datetime | None,
) -> tuple[list[list[StopArrival]], list[list[StopArrival]]]:
    """The realtime board (with no realtime, no grace) and its schedule twin."""
    arrivals = await handle.get_arrivals(
        queries, start=start, end=end, grace=timedelta(0)
    )
    scheduled = await handle.get_scheduled_departures(queries, start=start, end=end)
    return arrivals, scheduled


def test_same_minute_calls_of_one_trip_order_alike_on_both_boards() -> None:
    """T calls at S0 twice, both leaving at 08:00 -- the second call
    arriving at 07:59. Both boards put the calls in one order, and a limit
    of 1 keeps the same one."""
    files = _schedule(
        "T,08:00:00,08:00:00,S0,1\nT,07:59:00,08:00:00,S0,2\nT,08:10:00,08:10:00,S1,3\n"
    )

    async def body(handle: TransitFeedHandle) -> None:
        for limit in (1, 2, None):
            arrivals, scheduled = await _both(
                handle,
                [ArrivalsQuery(["S0"], limit=limit)],
                _EIGHT - timedelta(minutes=30),
                _EIGHT + timedelta(days=1),
            )
            assert arrivals == scheduled, limit

    _run_feeds(files, body, [_descriptor_message()])


@settings(_RT_SETTINGS, max_examples=60)
@given(
    zip_bytes=_feed_variant(),
    start=_STARTS,
    stop_picks=st.lists(st.integers(0, 10), min_size=1, max_size=3),
    limit=st.one_of(st.none(), st.integers(1, 5)),
    hours=st.integers(1, 72),
)
def test_with_no_realtime_both_boards_are_one_board(
    *,
    zip_bytes: bytes,
    start: datetime,
    stop_picks: list[int],
    limit: int | None,
    hours: int,
) -> None:
    """For any schedule, window and limit, get_arrivals with no realtime and
    no grace returns exactly get_scheduled_departures' rows, in its order."""
    index = _build(zip_bytes)
    stops = _stop_choices(index, stop_picks)

    async def body(handle: TransitFeedHandle) -> None:
        end = start + timedelta(hours=hours)
        for query_end in (end, None) if limit is not None else (end,):
            arrivals, scheduled = await _both(
                handle, [ArrivalsQuery(stops, limit=limit)], start, query_end
            )
            assert arrivals == scheduled

    _run(index, body)


def test_a_stop_set_limit_keeps_every_journey_a_repeated_origin_call_has() -> None:
    """T calls at S0 twice at 08:00 (two journeys to S2, as a one-pair
    query shows), then U at 08:12. A stop-set query merging S0 and S3 shows
    what the one pair does, and its limit of 2 cuts that -- it used to
    count T's two calls as one boarding, returning T once and losing U."""
    files = _schedule(
        "T,08:00:00,08:00:00,S0,1\nT,08:00:00,08:00:00,S0,2\n"
        "T,08:10:00,08:10:00,S1,3\nT,08:20:00,08:20:00,S2,4\n"
        "U,08:12:00,08:12:00,S0,1\nU,08:30:00,08:30:00,S2,2\n"
    )

    def stop_set(limit: int | None) -> TripQuery:
        return TripQuery(
            origin_stop_ids=["S0", "S3"], destination_stop_ids=["S2"], limit=limit
        )

    async def body(handle: TransitFeedHandle) -> list[list[tuple[object, ...]]]:
        found = await handle.get_upcoming_trips(
            [
                TripQuery("S0", "S2", limit=None),
                stop_set(None),
                *(stop_set(limit) for limit in (1, 2, 3)),
            ],
            start=_EIGHT - timedelta(minutes=30),
            end=_EIGHT + timedelta(hours=3),
        )
        return [[(j.trip_id, j.scheduled_departure) for j in rows] for rows in found]

    pair, merged, *limited = _run_feeds(files, body, [_descriptor_message()])
    assert pair == [("T", _EIGHT), ("T", _EIGHT), ("U", _EIGHT + timedelta(minutes=12))]
    assert merged == pair
    assert limited == [pair[:1], pair[:2], pair[:3]]


def test_one_boarding_reaching_two_destinations_is_still_one_journey() -> None:
    """The merge keeps as many journeys per boarding as one pair has: T's
    one S0 call reaching S1 and S2 is one row (its earliest arrival), while
    T's two same-time S0 calls are two rows, whichever destinations they
    reach."""
    files = _schedule(
        "T,08:00:00,08:00:00,S0,1\nT,08:00:00,08:00:00,S0,2\n"
        "T,08:10:00,08:10:00,S1,3\nT,08:20:00,08:20:00,S2,4\n"
        "U,08:05:00,08:05:00,S0,1\nU,08:15:00,08:15:00,S1,2\n"
        "U,08:25:00,08:25:00,S2,3\n"
    )

    async def body(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [rows] = await handle.get_upcoming_trips(
            [
                TripQuery(
                    origin_stop_ids=["S0"], destination_stop_ids=["S1", "S2"], limit=3
                )
            ],
            start=_EIGHT - timedelta(minutes=30),
            end=_EIGHT + timedelta(hours=3),
        )
        return [(j.trip_id, j.destination_stop_id) for j in rows]

    assert _run_feeds(files, body, [_descriptor_message()]) == [
        ("T", "S1"),
        ("T", "S1"),
        ("U", "S1"),
    ]
