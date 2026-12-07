"""Tests for TransitFeedHandle.get_upcoming_trips: schedule + RT overlay."""

import sqlite3
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from aiomobilitydatabase.feeds import TripQuery
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    BikesAllowed,
    PickupDropOffType,
    WheelchairAccess,
)

from tests.feeds.fixtures import (
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    TRIP_UPDATES_T1_BOTH_ENDS,
    TRIP_UPDATES_T1_CANCELED,
    TRIP_UPDATES_T1_DELAYED,
    TRIP_UPDATES_T1_DEST_ARRIVAL,
    TRIP_UPDATES_T1_NO_DATA_CUT,
    TRIP_UPDATES_T1_SKIP_S1,
    TRIP_UPDATES_T1_SKIP_S2,
    TRIP_UPDATES_T1_SKIP_S3,
    TRIP_UPDATES_T1_TRIP_DELAY,
    build_trip_query_gtfs_zip_bytes,
    with_base,
)
from tests.mock_server import MockApi

NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)  # Thursday 07:45 PDT
T1_DEPARTURE_EPOCH = int(datetime(2026, 7, 30, 15, 0, 30, tzinfo=UTC).timestamp())
T1_S3_ARRIVAL_EPOCH = int(datetime(2026, 7, 30, 15, 20, tzinfo=UTC).timestamp())
PB = "application/octet-stream"


def _mock_catalog(mock_api: MockApi, *, rt: bool) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    rt_feeds = [with_base(GTFS_RT_FEED, base)] if rt else []
    mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=rt_feeds)
    mock_api.get(
        "/hosted/mdb-100.zip",
        body=build_trip_query_gtfs_zip_bytes(),
        content_type="application/zip",
    )


async def test_schedule_only_trips(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is False
    assert trip.predicted_departure is None
    assert trip.predicted_arrival is None
    assert trip.delay_seconds is None
    assert trip.scheduled_departure == datetime(2026, 7, 30, 15, 0, 30, tzinfo=UTC)
    assert trip.scheduled_arrival == datetime(2026, 7, 30, 15, 20, tzinfo=UTC)
    assert trip.origin_stop_id == "S1"
    assert trip.destination_stop_id == "S3"
    # Both ends resolve to whole Stop records, not just the ids passed in.
    assert trip.origin_stop is not None
    assert trip.origin_stop.name == "Main St"
    assert trip.destination_stop is not None
    assert trip.destination_stop.id == "S3"
    assert trip.route is not None
    assert trip.route.display_name == "10 Main Line"
    assert trip.route.type == 3
    assert trip.headsign == "Downtown"
    # Descriptor pass-through from the index: the base fixture ships no
    # descriptive columns (GTFS's empty-cell values where the spec defines
    # one, else None), and T1 is Thursday's ONLY S1->S3 candidate, so it is
    # both the first and the last departure of its service day for the pair.
    assert trip.wheelchair_accessible is WheelchairAccess.UNKNOWN
    assert trip.bikes_allowed is BikesAllowed.UNKNOWN
    assert trip.direction_id is None
    assert trip.origin_pickup_type is PickupDropOffType.REGULAR
    assert trip.origin_drop_off_type is PickupDropOffType.REGULAR
    assert trip.origin_timepoint_exact is True
    assert trip.origin_stop_headsign is None
    assert trip.destination_pickup_type is PickupDropOffType.REGULAR
    assert trip.destination_drop_off_type is PickupDropOffType.REGULAR
    assert trip.destination_timepoint_exact is True
    assert trip.destination_stop_headsign is None
    assert trip.is_first is True
    assert trip.is_last is True


async def test_rt_origin_prediction_only(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100", api_key="secret123")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    # The RT feed also carries an ADDED trip (ADDED-9): added trips never
    # appear here because their full stop sequence is unknown.
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is True
    # The fixture's times are 330 s late (its delay field says 300): "time
    # will take precedence".
    assert trip.delay_seconds == 330
    assert trip.predicted_departure == datetime.fromtimestamp(
        T1_DEPARTURE_EPOCH + 330, tz=UTC
    )
    # The TU names S1 only, but its delay PROPAGATES to the destination end
    # (no explicit time there, so scheduled + delay).
    assert trip.predicted_arrival == datetime(2026, 7, 30, 15, 25, 30, tzinfo=UTC)
    assert trip.scheduled_arrival == datetime(2026, 7, 30, 15, 20, tzinfo=UTC)


async def test_rt_destination_prediction_only(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_DEST_ARRIVAL, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is True
    assert trip.predicted_arrival == datetime.fromtimestamp(
        T1_S3_ARRIVAL_EPOCH + 120, tz=UTC
    )
    assert trip.predicted_departure is None
    # delay_seconds reports the ORIGIN departure delay only, so a
    # destination-end prediction must not populate it.
    assert trip.delay_seconds is None


async def test_rt_predictions_at_both_ends(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_BOTH_ENDS, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is True
    assert trip.delay_seconds == 330  # the departure time, not its delay field
    assert trip.predicted_departure == datetime.fromtimestamp(
        T1_DEPARTURE_EPOCH + 330, tz=UTC
    )
    assert trip.predicted_arrival == datetime.fromtimestamp(
        T1_S3_ARRIVAL_EPOCH + 300, tz=UTC
    )


async def test_rt_cancellation_flags_trip(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_CANCELED, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    # T1 is the only scheduled S1→S3 candidate in the window; cancelling it
    # keeps the journey, shown as cancelled, as in get_arrivals: at its
    # scheduled times, with no prediction and no vehicle.
    [trip] = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert trip.trip_id == "T1"
    assert trip.canceled is True
    assert trip.realtime is True
    assert trip.predicted_departure is None
    assert trip.origin_predicted_arrival is None
    assert trip.predicted_arrival is None
    assert trip.delay_seconds is None
    assert trip.vehicle is None
    assert trip.effective_departure == trip.scheduled_departure


async def test_skipped_origin_kills_only_that_boarding(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """SKIPPED S1: the vehicle will not serve S1, so the S1→S3 journey is
    impossible -- but boarding the same trip at S2 still works.
    """
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_SKIP_S1, content_type=PB)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_SKIP_S1, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0] == []
    later_boarding = (
        await handle.get_upcoming_trips(
            [TripQuery("S2", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in later_boarding] == ["T1"]


async def test_skipped_destination_kills_only_that_alighting(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """SKIPPED S3: alighting at S3 is impossible, alighting at S2 is not."""
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_SKIP_S3, content_type=PB)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_SKIP_S3, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0] == []
    earlier_alighting = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S2")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in earlier_alighting] == ["T1"]


async def test_skipped_intermediate_changes_nothing_for_the_ends(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """SKIPPED S2 (plus a 300s delay at S1): the S1→S3 journey survives with
    the propagated delay flowing PAST the skipped stop, while S2 itself
    vanishes from arrivals and any journey alighting there dies.
    """
    _mock_catalog(mock_api, rt=True)
    for _ in range(3):  # one queued RT response per merging call below
        mock_api.get("/rt/all", body=TRIP_UPDATES_T1_SKIP_S2, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is True
    assert trip.delay_seconds == 300
    # No explicit times in the fixture: scheduled + propagated delay.
    assert trip.predicted_departure == datetime(2026, 7, 30, 15, 5, 30, tzinfo=UTC)
    assert trip.predicted_arrival == datetime(2026, 7, 30, 15, 25, tzinfo=UTC)
    assert (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S2")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0] == []
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1", "S2"])], start=NOW, end=NOW + timedelta(hours=1)
    )
    t1_rows = [(a.stop_id, a.realtime) for a in arrivals if a.trip_id == "T1"]
    assert t1_rows == [("S1", True)]  # the S2 call is suppressed entirely


async def test_no_data_cuts_propagation_at_and_after_its_stop(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Delay 300 at S1, NO_DATA at S2: S1 is predicted, S2 and S3 are
    schedule-only (propagation cut), so the destination end of S1→S3 has
    no prediction while the origin end keeps its delay.
    """
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_NO_DATA_CUT, content_type=PB)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_NO_DATA_CUT, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is True
    assert trip.delay_seconds == 300
    assert trip.predicted_departure == datetime(2026, 7, 30, 15, 5, 30, tzinfo=UTC)
    assert trip.predicted_arrival is None
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1", "S2"])], start=NOW, end=NOW + timedelta(hours=1)
    )
    by_key = {(a.trip_id, a.stop_id): a for a in arrivals}
    assert by_key[("T1", "S1")].realtime is True
    s2_row = by_key[("T1", "S2")]
    assert s2_row.realtime is False
    assert s2_row.predicted_departure is None
    assert s2_row.delay_seconds is None


async def test_trip_level_delay_fallback_covers_every_stop(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A TripUpdate carrying ONLY a trip-level delay (no STUs) predicts
    scheduled+delay at every stop of the trip -- the spec's fallback for
    producers that don't emit per-stop updates.
    """
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_TRIP_DELAY, content_type=PB)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_TRIP_DELAY, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    trip = trips[0]
    assert trip.realtime is True
    assert trip.delay_seconds == 180
    assert trip.predicted_departure == datetime(2026, 7, 30, 15, 3, 30, tzinfo=UTC)
    assert trip.predicted_arrival == datetime(2026, 7, 30, 15, 23, tzinfo=UTC)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1", "S2"])], start=NOW, end=NOW + timedelta(hours=1)
    )
    t1_rows = {a.stop_id: a for a in arrivals if a.trip_id == "T1"}
    assert t1_rows["S1"].delay_seconds == 180
    assert t1_rows["S2"].delay_seconds == 180
    assert t1_rows["S2"].predicted_departure == datetime(
        2026, 7, 30, 15, 13, 30, tzinfo=UTC
    )


NOW_LATE = datetime(2026, 7, 30, 15, 1, 30, tzinfo=UTC)  # one minute after T1 at S1


async def test_delayed_trip_survives_its_scheduled_origin_time(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW_LATE, end=NOW_LATE + timedelta(hours=1)
        )
    )[0]
    assert [trip.trip_id for trip in trips] == ["T1"]
    assert trips[0].predicted_departure == datetime(2026, 7, 30, 15, 6, 0, tzinfo=UTC)


async def test_zero_grace_drops_delayed_trip_at_origin_time(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")],
            start=NOW_LATE,
            end=NOW_LATE + timedelta(hours=1),
            grace=timedelta(0),
        )
    )[0]
    assert trips == []


async def test_past_schedule_only_trip_is_dropped(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    trips = (
        await handle.get_upcoming_trips(
            [TripQuery("S1", "S3")], start=NOW_LATE, end=NOW_LATE + timedelta(hours=1)
        )
    )[0]
    assert trips == []


async def test_services_on_answers_future_dates(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """service_id on a row plus get_services_on(date) answers "does it run then".

    Neither half is useful alone: the id is opaque without a calendar
    query, and the calendar query returns opaque ids without rows naming
    them.
    """
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], start=NOW, end=NOW + timedelta(hours=2)
    )
    weekday_service = arrivals[0].service_id
    assert weekday_service == "WKDY"

    thursday = date(2026, 7, 30)
    saturday = date(2026, 8, 1)
    assert weekday_service in await handle.get_services_on(thursday)
    assert weekday_service not in await handle.get_services_on(saturday)
    # The NIGHT calendar in the fixture runs on its own days.
    assert await handle.get_services_on(thursday) != await handle.get_services_on(
        saturday
    )


async def test_scheduled_departures_covers_a_multi_day_window(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A calendar wants every departure in a range, not the next few.

    get_arrivals with a long lookahead is the wrong tool: it applies a
    per-query limit and a grace window, and overlays realtime that no
    producer publishes days ahead.
    """
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    start = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)
    rows = (
        await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1", "S2"], limit=None)],
            start=start,
            end=start + timedelta(days=7),
        )
    )[0]
    assert rows, "a week of a weekday service should not be empty"
    # Every row is schedule-only: no realtime was fetched at all.
    assert all(not row.realtime for row in rows)
    assert all(row.predicted_departure is None for row in rows)
    assert all(row.vehicle is None for row in rows)
    # The window is respected at BOTH ends: no grace pulling in earlier
    # departures, and nothing past the requested end.
    assert all(
        start <= row.scheduled_departure < start + timedelta(days=7)
        for row in rows
        if row.scheduled_departure
    )
    # Several service days, not just today's.
    days = {row.scheduled_departure.date() for row in rows if row.scheduled_departure}
    assert len(days) > 1
    # Sorted by departure, and the static records come along.
    departures = [row.scheduled_departure for row in rows]
    assert departures == sorted(departures)
    assert rows[0].stop is not None
    assert rows[0].route is not None


async def test_scheduled_departures_filters_and_degenerate_windows(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api, rt=False)
    handle = await feeds_client.get_transit_feed("mdb-100")
    start = datetime(2026, 7, 30, 0, 0, tzinfo=UTC)
    end = start + timedelta(days=2)
    everything = (
        await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1", "S2"], limit=None)], start=start, end=end
        )
    )[0]
    downtown = (
        await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1", "S2"], headsigns=["Downtown"], limit=None)],
            start=start,
            end=end,
        )
    )[0]
    assert downtown, "the fixture has Downtown service"
    assert len(downtown) < len(everything)
    assert {row.headsign for row in downtown} == {"Downtown"}

    # A window that ends before it starts, and an empty stop list, are
    # questions with no answer rather than errors.
    assert (
        await handle.get_scheduled_departures(
            [ArrivalsQuery(["S1"], limit=None)], start=end, end=start
        )
    )[0] == []
    assert (
        await handle.get_scheduled_departures(
            [ArrivalsQuery([], limit=None)], start=start, end=end
        )
    )[0] == []


# --- the filter rule: a query that can match nothing reads nothing ---

_NOTHING_QUERIES = [
    TripQuery(origin_stop_ids=[], destination_stop_id="S2"),
    TripQuery("S1", destination_stop_ids=[]),
    TripQuery("S1", "S2", limit=0),
]


async def test_a_batch_of_trip_queries_matching_nothing_reads_nothing(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty stop set has no origin-destination pair and ``limit=0``
    asks for no row: each is ``[]``, and a batch of only such queries
    fetches no realtime (a failing source raises nothing) and reads no
    index, as such a board does in get_arrivals."""
    _mock_catalog(mock_api, rt=True)
    mock_api.get("/rt/all", status=500, body=b"boom")
    handle = await feeds_client.get_transit_feed("mdb-100")

    async def unread(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("the index was read")

    monkeypatch.setattr(handle, "_index_read", unread)
    requests = len(mock_api.requests)
    for flags in ({}, {"with_vehicles": True, "with_alerts": True}):
        assert await handle.get_upcoming_trips(
            _NOTHING_QUERIES, start=NOW, **flags
        ) == [[], [], []]
    assert len(mock_api.requests) == requests


async def test_a_trip_query_matching_nothing_leaves_its_batch_alone(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Such a query is ``[]`` beside a real one, whose answer is unchanged,
    and adds none of its stops to the realtime overlay's."""
    _mock_catalog(mock_api, rt=True)
    for _ in range(2):
        mock_api.get("/rt/all", body=TRIP_UPDATES_T1_BOTH_ENDS, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    real = TripQuery("S1", "S3")
    [alone] = await handle.get_upcoming_trips([real], start=NOW)
    assert alone  # non-vacuous
    wanted: list[set[str]] = []
    overlay = handle._realtime_overlay

    async def recording(*args: object, **kwargs: Any) -> Any:
        wanted.append(set(kwargs["wanted_stops"]))
        return await overlay(*args, **kwargs)

    monkeypatch.setattr(handle, "_realtime_overlay", recording)
    nothing = [
        TripQuery(origin_stop_ids=[], destination_stop_id="S2"),
        TripQuery("S2", "S4", limit=0),
    ]
    assert await handle.get_upcoming_trips(
        [nothing[0], real, nothing[1]], start=NOW
    ) == [
        [],
        alone,
        [],
    ]
    assert wanted == [{"S1", "S3"}]


async def test_a_closed_handle_refuses_trip_queries_matching_nothing(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """The closed-handle check comes first, even for a batch answered empty."""
    _mock_catalog(mock_api, rt=True)
    handle = await feeds_client.get_transit_feed("mdb-100")
    handle.close()
    with pytest.raises(sqlite3.ProgrammingError):
        await handle.get_upcoming_trips(_NOTHING_QUERIES, start=NOW)
