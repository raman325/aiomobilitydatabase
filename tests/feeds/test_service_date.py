"""service_date: the GTFS service day of each board and journey row."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime, timedelta

from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds import ArrivalsQuery, MobilityFeedsClient, TripQuery
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import (
    ADDED_TRIPS_S1,
    TRIP_UPDATES_T1_DELAYED,
    build_trip_query_gtfs_zip_bytes,
)
from tests.feeds.test_gtfs_rt_conformance import (
    _DIRECTED,
    _EIGHT,
    _at,
    _descriptor_message,
    _run_feeds,
)
from tests.feeds.test_transit_arrivals import _mock_catalog
from tests.mock_server import MockApi

PB = "application/octet-stream"
NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)  # Thursday 07:45 PDT
NIGHT = datetime(2026, 7, 31, 8, 0, tzinfo=UTC)  # Friday 01:00 PDT
THURSDAY = date(2026, 7, 30)
HOUR = timedelta(hours=1)
_DESCRIPTOR = gtfs_realtime_pb2.TripDescriptor

_Dates = tuple[list[tuple[str | None, str, date | None]], list[tuple[str, date | None]]]


async def test_a_schedule_only_row_carries_its_service_date(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + HOUR
        )
        assert [(row.trip_id, row.service_date) for row in rows] == [
            ("T1", THURSDAY),
            ("T2", THURSDAY),
        ]
    finally:
        handle.close()


async def test_a_row_past_midnight_carries_the_previous_service_day(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NIGHT, end=NIGHT + HOUR
        )
        # T3 departs at 25:31 on Thursday's NIGHT service: Friday 01:31.
        assert [(row.trip_id, row.service_date) for row in rows] == [("T3", THURSDAY)]
    finally:
        handle.close()


async def test_a_scheduled_departure_carries_its_service_date(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        [day] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + HOUR
        )
        assert [(row.trip_id, row.service_date) for row in day] == [
            ("T1", THURSDAY),
            ("T2", THURSDAY),
        ]
        [night] = await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1"])], start=NIGHT, end=NIGHT + HOUR
        )
        assert [(row.trip_id, row.service_date) for row in night] == [("T3", THURSDAY)]
    finally:
        handle.close()


async def test_a_merged_row_carries_its_service_date(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + HOUR
        )
        t1 = next(row for row in rows if row.trip_id == "T1")
        assert t1.realtime
        assert t1.service_date == THURSDAY
    finally:
        handle.close()


async def test_a_realtime_only_trip_without_a_date_has_none(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    # The fixture's ADDED trips name no start_date.
    mock_api.get("/rt/all", body=ADDED_TRIPS_S1, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + HOUR
        )
        added = [row for row in rows if (row.trip_id or "").startswith("ADDED")]
        assert added
        assert all(row.service_date is None for row in added)
    finally:
        handle.close()


async def test_a_journey_carries_its_service_date(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False, zip_bytes=build_trip_query_gtfs_zip_bytes())
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        [day] = await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + HOUR
        )
        assert [(trip.trip_id, trip.service_date) for trip in day] == [("T1", THURSDAY)]
        [night] = await handle.get_upcoming_trips(
            [TripQuery("S1", "S2")], start=NIGHT, end=NIGHT + HOUR
        )
        assert [(trip.trip_id, trip.service_date) for trip in night] == [
            ("T3", THURSDAY)
        ]
    finally:
        handle.close()


def _dates(start: datetime) -> Callable[[TransitFeedHandle], Awaitable[_Dates]]:
    """Board rows at S0-S2 and S0->S1 journeys, as (trip, stop, day)."""

    async def body(handle: TransitFeedHandle) -> _Dates:
        end = start + timedelta(hours=3)
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S0", "S1", "S2"], limit=None)], start=start, end=end
        )
        [journeys] = await handle.get_upcoming_trips(
            [TripQuery("S0", "S1", limit=None)], start=start, end=end
        )
        return (
            [(row.trip_id, row.stop_id, row.service_date) for row in board],
            [(trip.trip_id, trip.service_date) for trip in journeys],
        )

    return body


def test_a_new_trip_carries_its_own_start_date() -> None:
    """A NEW trip is no scheduled run: its day is its TripDescriptor's
    start_date, even when that is not the clock day it runs on."""
    message = _descriptor_message(
        {
            "trip_id": "N",
            "route_id": "R",
            "start_date": "20260729",
            "relationship": _DESCRIPTOR.NEW,
            "calls": [("S0", None, _at(20), False), ("S1", _at(30), None, False)],
        }
    )
    board, journeys = _run_feeds(
        _DIRECTED, _dates(_EIGHT - timedelta(minutes=30)), [message]
    )
    wednesday = date(2026, 7, 29)
    assert [row for row in board if row[0] == "N"] == [
        ("N", "S0", wednesday),
        ("N", "S1", wednesday),
    ]
    assert ("N", wednesday) in journeys


def test_a_replacement_carries_the_day_of_the_run_it_replaces() -> None:
    """A REPLACEMENT naming no start_date replaces the run its trip_id
    names at the feed's time, and shows on that run's service day."""
    start = _EIGHT - timedelta(minutes=30)
    message = _descriptor_message(
        {
            "trip_id": "T",
            "relationship": _DESCRIPTOR.REPLACEMENT,
            "calls": [("S0", None, _at(5), False), ("S1", _at(15), None, False)],
        },
        timestamp=start,
    )
    board, journeys = _run_feeds(_DIRECTED, _dates(start), [message])
    assert [row for row in board if row[0] == "T"] == [
        ("T", "S0", THURSDAY),
        ("T", "S1", THURSDAY),
    ]
    assert ("T", THURSDAY) in journeys


def test_a_duplicate_carries_its_own_service_date() -> None:
    """A DUPLICATED copy runs on its TripProperties start_date, not on the
    day of the run it copies."""
    friday = date(2026, 7, 31)
    start = _EIGHT + timedelta(days=1, minutes=-30)
    message = _descriptor_message(
        {
            "trip_id": "T",
            "start_date": "20260730",
            "relationship": _DESCRIPTOR.DUPLICATED,
            "copy": ("T-2", "20260731", "07:50:00"),
        }
    )
    board, journeys = _run_feeds(_DIRECTED, _dates(start), [message])
    assert [row for row in board if row[0] == "T-2"] == [
        ("T-2", "S0", friday),
        ("T-2", "S1", friday),
    ]
    assert ("T-2", friday) in journeys
