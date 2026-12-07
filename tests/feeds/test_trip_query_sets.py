"""TripQuery stop sets: station-to-station journeys."""

from __future__ import annotations

import dataclasses
import io
import zipfile
from collections.abc import AsyncGenerator
from datetime import UTC, date, datetime, timedelta

import pytest
from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds import MobilityFeedsClient, TripQuery, UpcomingTrip
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _merged_pairs

from tests.feeds.fixtures import _FILES, _writestr, build_trip_query_gtfs_zip_bytes
from tests.feeds.test_gtfs_rt_conformance import (
    _DETOURABLE,
    _DIRECTED,
    _EIGHT,
    _at,
    _descriptor_message,
    _detour,
    _run_feeds,
)
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"
NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)  # Thursday 07:45 PDT
WINDOW = {"start": NOW, "end": NOW + timedelta(hours=1)}


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH,
        body=build_trip_query_gtfs_zip_bytes(),
        content_type="application/zip",
    )
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            yield opened
        finally:
            opened.close()


def test_each_end_takes_exactly_one_form() -> None:
    with pytest.raises(ValueError, match="origin_stop_id"):
        TripQuery(destination_stop_id="S3")
    with pytest.raises(ValueError, match="origin_stop_id"):
        TripQuery("S1", "S3", origin_stop_ids=["S2"])
    with pytest.raises(ValueError, match="destination_stop_id"):
        TripQuery(origin_stop_ids=["S1"])
    with pytest.raises(TypeError, match="destination_stop_ids"):
        TripQuery("S1", destination_stop_ids="S3")
    with pytest.raises(TypeError, match="origin_stop_ids"):
        TripQuery(origin_stop_ids="S1", destination_stop_id="S3")
    with pytest.raises(ValueError, match="limit"):
        TripQuery("S1", "S3", limit=-1)


def test_stop_sets_are_copied() -> None:
    origins = ["S1"]
    query = TripQuery(origin_stop_ids=origins, destination_stop_ids=("S3",))
    origins.append("S2")
    assert query.origin_stop_ids == ("S1",)
    assert query.destination_stop_ids == ("S3",)


async def test_one_pair_answers_as_the_single_id_query(
    handle: TransitFeedHandle,
) -> None:
    single, sets = await handle.get_upcoming_trips(
        [
            TripQuery("S1", "S3"),
            TripQuery(origin_stop_ids=["S1"], destination_stop_ids=["S3"]),
        ],
        **WINDOW,
    )
    assert sets == single
    assert [trip.trip_id for trip in single] == ["T1"]


async def test_a_run_reaching_either_destination_is_kept_once_at_its_earliest_arrival(
    handle: TransitFeedHandle,
) -> None:
    [trips] = await handle.get_upcoming_trips(
        [TripQuery("S1", destination_stop_ids=["S3", "S2"])], **WINDOW
    )
    assert [(trip.trip_id, trip.destination_stop_id) for trip in trips] == [
        ("T1", "S2")
    ]


async def test_a_run_boarding_at_two_origins_is_two_journeys(
    handle: TransitFeedHandle,
) -> None:
    """Two origin calls are two boardings, kept as two single-id queries
    would show them, earliest departure first."""
    [trips] = await handle.get_upcoming_trips(
        [TripQuery(origin_stop_ids=["S2", "S1"], destination_stop_id="S3")], **WINDOW
    )
    assert [(trip.trip_id, trip.origin_stop_id) for trip in trips] == [
        ("T1", "S1"),
        ("T1", "S2"),
    ]


async def test_an_empty_set_asks_for_nothing(handle: TransitFeedHandle) -> None:
    [trips] = await handle.get_upcoming_trips(
        [TripQuery("S1", destination_stop_ids=[])], **WINDOW
    )
    assert trips == []


async def test_merged_pairs_orders_dedupes_and_cuts(handle: TransitFeedHandle) -> None:
    [[t1]] = await handle.get_upcoming_trips([TripQuery("S1", "S3")], **WINDOW)
    minute = timedelta(minutes=1)

    def at(trip_id: str, depart: int, arrive: int, **changes: object) -> UpcomingTrip:
        return dataclasses.replace(
            t1,
            trip_id=trip_id,
            scheduled_departure=NOW + depart * minute,
            scheduled_arrival=NOW + arrive * minute,
            predicted_departure=None,
            predicted_arrival=None,
            origin_predicted_arrival=None,
            **changes,
        )

    early = at("A", 10, 30)
    # The same boarding (run and origin call) reached through another pair:
    # one row, the earliest arrival.
    same_boarding_later = at("A", 10, 40, destination_stop_id="S2")
    # Another boarding of the same run stays, as in a one-pair query.
    other_boarding = at("A", 20, 40, origin_stop_id="S2")
    same_trip_next_day = at("A", 15, 35, service_date=date(2026, 7, 31))
    faster = at("B", 10, 25)
    later = at("C", 50, 60)
    merged = _merged_pairs(
        [[early, other_boarding, later], [same_boarding_later, same_trip_next_day]],
        4,
        NOW,
    )
    assert merged == [early, same_trip_next_day, other_boarding, later]
    assert _merged_pairs([[same_boarding_later, faster], [early]], 2, NOW) == [
        faster,
        early,
    ]
    assert _merged_pairs([[early], [later]], None, NOW) == [early, later]
    assert _merged_pairs([[early], [later]], 0, NOW) == []
    # The origin call is its stop and scheduled departure: a boarding at
    # another stop at the same time, or at the same stop at another time,
    # is another boarding.
    twin_stop = at("A", 10, 30, origin_stop_id="S2")
    assert _merged_pairs([[early], [twin_stop]], None, NOW) == [early, twin_stop]
    again_later = at("A", 25, 45)
    assert _merged_pairs([[early, again_later], [same_boarding_later]], None, NOW) == [
        early,
        again_later,
    ]

    # Without a scheduled time (a realtime-only call), the call's own
    # predicted times name it: the same in every pair built from one fetch.
    def unscheduled(depart: int, arrive: int, **changes: object) -> UpcomingTrip:
        return dataclasses.replace(
            at("R", depart, arrive),
            scheduled_departure=None,
            scheduled_arrival=None,
            predicted_departure=NOW + depart * minute,
            predicted_arrival=NOW + arrive * minute,
            **changes,
        )

    boarding = unscheduled(12, 30)
    same_boarding_further = unscheduled(12, 40, destination_stop_id="S2")
    next_boarding = unscheduled(22, 40)
    other_stop = unscheduled(12, 30, origin_stop_id="S2")
    assert _merged_pairs([[boarding], [other_stop]], None, NOW) == [
        boarding,
        other_stop,
    ]
    assert _merged_pairs(
        [[boarding, next_boarding], [same_boarding_further]], None, NOW
    ) == [boarding, next_boarding]
    arrived_only = dataclasses.replace(
        unscheduled(12, 30), predicted_departure=None, origin_predicted_arrival=NOW
    )
    arrived_later = dataclasses.replace(
        arrived_only, origin_predicted_arrival=NOW + minute
    )
    assert _merged_pairs([[arrived_only], [arrived_later]], None, NOW) == [
        arrived_only,
        arrived_later,
    ]

    # A run realtime names no day for (a NEW trip without start_date) is
    # still one run across pairs, but never the same run as a dated row of
    # its trip_id: neither merges into nor hides the other.
    undated = at("N", 12, 32, service_date=None)
    undated_further = at("N", 12, 34, service_date=None, destination_stop_id="S2")
    dated = at("N", 12, 36)
    assert _merged_pairs([[undated, dated], [undated_further]], None, NOW) == [
        undated,
        dated,
    ]
    assert _merged_pairs([[dated], [undated_further]], None, NOW) == [
        undated_further,
        dated,
    ]
    # A trip without a trip_id has no identity: its rows never merge.
    anonymous = at("", 12, 32, service_date=None)
    same_call_anonymous = at("", 12, 34, service_date=None, destination_stop_id="S2")
    assert _merged_pairs([[anonymous], [same_call_anonymous]], None, NOW) == [
        anonymous,
        same_call_anonymous,
    ]

    # An unknown arrival sorts after a known one; ties left after the times
    # go by the stops' ids, whatever order the sets listed them in.
    untimed = dataclasses.replace(at("U", 10, 0), scheduled_arrival=None)
    assert _merged_pairs([[untimed], [early]], None, NOW) == [early, untimed]
    from_s2 = at("X", 10, 30, origin_stop_id="S2")
    from_s1 = at("Y", 10, 30, origin_stop_id="S1")
    assert _merged_pairs([[from_s2], [from_s1]], None, NOW) == [from_s1, from_s2]
    to_s3 = at("X", 10, 30, destination_stop_id="S3")
    to_s2 = at("Y", 10, 30, destination_stop_id="S2")
    assert _merged_pairs([[to_s3], [to_s2]], None, NOW) == [to_s2, to_s3]


def test_an_undated_new_trip_is_one_journey_across_pairs() -> None:
    """A NEW trip without start_date (service_date None) reaching both
    destinations is one run, kept at its earliest arrival; two trips
    without a trip_id are two runs, each kept."""
    descriptor = gtfs_realtime_pb2.TripDescriptor
    message = _descriptor_message(
        {
            "trip_id": "N",
            "relationship": descriptor.NEW,
            "calls": [
                ("S0", None, _at(30), False),
                ("S1", _at(40), _at(41), False),
                ("S2", _at(50), None, False),
            ],
        },
        *(
            {
                "route_id": "R",
                "relationship": descriptor.NEW,
                "calls": [
                    ("S0", None, _at(minutes), False),
                    ("S2", _at(minutes + 20), None, False),
                ],
            }
            for minutes in (31, 32)
        ),
    )

    async def body(handle: TransitFeedHandle) -> list[UpcomingTrip]:
        [trips] = await handle.get_upcoming_trips(
            [TripQuery("S0", destination_stop_ids=["S2", "S1"], limit=None)],
            start=_EIGHT,
            end=_EIGHT + timedelta(hours=1),
        )
        return trips

    trips = _run_feeds(_DIRECTED, body, [message])
    assert [
        (trip.trip_id, trip.service_date, trip.destination_stop_id)
        for trip in trips
        if trip.realtime
    ] == [("N", None, "S1"), ("", None, "S2"), ("", None, "S2")]


def test_a_set_naming_one_pair_keeps_a_loop_trips_journeys_as_the_single_id_query() -> (
    None
):
    """A loop trip boarding at the origin twice is two journeys, as in the
    single-id query, however many pairs the sets give; a stop listed twice
    in a set is one stop."""
    descriptor = gtfs_realtime_pb2.TripDescriptor
    message = _descriptor_message(
        {
            "trip_id": "L",
            "start_date": "20260730",
            "relationship": descriptor.NEW,
            "calls": [
                ("S0", None, _at(30), False),
                ("S1", _at(35), _at(36), False),
                ("S0", _at(40), _at(41), False),
                ("S1", _at(45), None, False),
            ],
        },
        {
            "route_id": "R",
            "relationship": descriptor.NEW,
            "calls": [
                ("S0", None, _at(32), False),
                ("S1", _at(42), None, False),
            ],
        },
    )

    async def body(handle: TransitFeedHandle) -> list[list[UpcomingTrip]]:
        return await handle.get_upcoming_trips(
            [
                TripQuery("S0", "S1", limit=None),
                TripQuery(
                    origin_stop_ids=["S0"], destination_stop_ids=["S1"], limit=None
                ),
                TripQuery(
                    origin_stop_ids=["S0", "S0"],
                    destination_stop_ids=["S1", "S1"],
                    limit=None,
                ),
                TripQuery("S0", destination_stop_ids=["S2", "S1"], limit=None),
            ],
            start=_EIGHT + timedelta(minutes=20),
            end=_EIGHT + timedelta(hours=1),
        )

    single, sets, repeated, pairs = _run_feeds(_DIRECTED, body, [message])
    assert [
        (trip.trip_id, trip.effective_departure) for trip in single if trip.realtime
    ] == [("L", _at(30)), ("", _at(32)), ("L", _at(41))]
    assert sets == single
    assert repeated == single
    # Two pairs: each boarding still once, both of them.
    assert [
        (trip.trip_id, trip.effective_departure) for trip in pairs if trip.realtime
    ] == [("L", _at(30)), ("", _at(32)), ("L", _at(41))]


def test_stop_sets_follow_a_detour_to_a_replacement_stop() -> None:
    """A detoured run reaching a set's stop only through its replacement
    stop is rebuilt for a query naming both ends by sets, as for one
    naming them by id."""
    message = _descriptor_message()
    _detour(message, start=2, end=2, replacements=[("S3", 300)])

    async def body(handle: TransitFeedHandle) -> list[list[UpcomingTrip]]:
        # Each query alone: a batch reads realtime for all its queries' stops.
        window = {
            "start": _EIGHT - timedelta(minutes=30),
            "end": _EIGHT + timedelta(hours=2),
        }
        [single] = await handle.get_upcoming_trips([TripQuery("S0", "S3")], **window)
        [sets] = await handle.get_upcoming_trips(
            [TripQuery(origin_stop_ids=["S0"], destination_stop_ids=["S3"])], **window
        )
        return [single, sets]

    single, sets = _run_feeds(_DETOURABLE, body, [message])
    assert [(trip.trip_id, trip.destination_stop_id) for trip in single] == [
        ("T", "S3")
    ]
    assert sets == single


def test_a_one_pair_set_keeps_the_single_id_querys_order() -> None:
    """Journeys leaving together keep the single-id query's order (by
    trip) when the sets give one pair, not the merge's (by arrival)."""
    descriptor = gtfs_realtime_pb2.TripDescriptor
    message = _descriptor_message(
        *(
            {
                "trip_id": trip_id,
                "start_date": "20260730",
                "relationship": descriptor.NEW,
                "calls": [
                    ("S0", None, _at(30), False),
                    ("S1", _at(arrive), None, False),
                ],
            }
            for trip_id, arrive in (("A", 50), ("B", 40))
        )
    )

    async def body(handle: TransitFeedHandle) -> list[list[UpcomingTrip]]:
        return await handle.get_upcoming_trips(
            [
                TripQuery("S0", "S1", limit=None),
                TripQuery(
                    origin_stop_ids=["S0"], destination_stop_ids=["S1"], limit=None
                ),
            ],
            start=_EIGHT + timedelta(minutes=20),
            end=_EIGHT + timedelta(hours=1),
        )

    single, sets = _run_feeds(_DIRECTED, body, [message])
    assert [trip.trip_id for trip in single if trip.realtime] == ["A", "B"]
    assert sets == single


def _tied_departures_zip() -> bytes:
    """A and B leave O together for D1 (B arrives first); C leaves later
    for D2 but arrives before either."""
    extra = {
        "stops.txt": (
            "O,Origin,34.0,-118.0,,\nD1,East,34.01,-118.0,,\nD2,West,34.0,-118.01,,\n"
        ),
        "trips.txt": "R1,WKDY,A,East\nR1,WKDY,B,East\nR1,WKDY,C,West\n",
        "stop_times.txt": (
            "A,08:00:00,08:00:00,O,1\nA,08:30:00,08:30:00,D1,2\n"
            "B,08:00:00,08:00:00,O,1\nB,08:20:00,08:20:00,D1,2\n"
            "C,08:05:00,08:05:00,O,1\nC,08:15:00,08:15:00,D2,2\n"
        ),
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in _FILES.items():
            _writestr(zf, name, content + extra.get(name, ""))
    return buf.getvalue()


@pytest.mark.parametrize(
    ("limit", "expected"),
    [(None, ["B", "A", "C"]), (1, ["B"]), (2, ["B", "A"]), (3, ["B", "A", "C"])],
)
async def test_a_limited_set_keeps_the_merge_order_through_tied_departures(
    mock_api: MockApi, limit: int | None, expected: list[str]
) -> None:
    """Each pair's cut keeps every row tied with its limit-th departure:
    the merge orders a tie by arrival, which the pair's own order doesn't."""
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=_tied_departures_zip(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            sets, single = await handle.get_upcoming_trips(
                [
                    TripQuery("O", destination_stop_ids=["D1", "D2"], limit=limit),
                    TripQuery("O", "D1", limit=limit),
                ],
                **WINDOW,
            )
        finally:
            handle.close()
    assert [trip.trip_id for trip in sets] == expected
    # A single pair keeps its own order and cut: departure, then trip_id.
    assert [trip.trip_id for trip in single] == ["A", "B"][:limit]
