"""GTFS Realtime conformance: VehiclePositions, the stops realtime defines,
and the VehicleDescriptor's accessibility on boards and journeys."""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest
from google.transit import gtfs_realtime_pb2
from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds import Circle
from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    OccupancyStatus,
    StopLocationType,
    TripQuery,
    VehicleStopStatus,
    WheelchairAccess,
)
from aiomobilitydatabase.feeds.rt import (
    stops_from_message,
    vehicle_run_claims,
    vehicles_from_message,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.test_gtfs_rt_conformance import (
    _DIRECTED,
    _EIGHT,
    _at,
    _board,
    _descriptor_message,
    _run_feeds,
)
from tests.feeds.test_gtfs_schedule_conformance import _feed

_VEHICLE = gtfs_realtime_pb2.VehiclePosition
_DESCRIPTOR = gtfs_realtime_pb2.VehicleDescriptor


def _vehicle_message(
    *, header_timestamp: int | None = None
) -> tuple[gtfs_realtime_pb2.FeedMessage, gtfs_realtime_pb2.VehiclePosition]:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    if header_timestamp is not None:
        message.header.timestamp = header_timestamp
    entity = message.entity.add()
    entity.id = "v"
    entity.vehicle.SetInParent()
    return message, entity.vehicle


# --- D17: a vehicle without a position ---------------------------------------


def test_a_vehicle_without_a_position_is_kept_and_in_no_zone() -> None:
    """``position`` is Optional: a vehicle saying only which trip it runs
    and where along it is still a vehicle. It has no coordinates (as a
    docked GBFS vehicle has none), so no zone includes it."""
    message, vehicle = _vehicle_message()
    vehicle.trip.trip_id = "T"
    vehicle.trip.start_date = "20260730"
    vehicle.current_stop_sequence = 2
    vehicle.current_status = _VEHICLE.STOPPED_AT
    positioned = message.entity.add()
    positioned.id = "p"
    positioned.vehicle.position.latitude = 0.0
    positioned.vehicle.position.longitude = 0.0

    [bare, placed] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert (bare.latitude, bare.longitude, bare.bearing) == (None, None, None)
    assert bare.trip_id == "T"
    assert bare.current_status is VehicleStopStatus.STOPPED_AT

    async def body(handle: TransitFeedHandle) -> tuple[int, int]:
        everywhere = await handle.get_vehicles()
        near = await handle.get_vehicles(Circle(0.0, 0.0, 1000.0))
        return len(everywhere), len(near)

    assert _run_feeds(_feed(), body, [], [message]) == (2, 1)
    assert (placed.latitude, placed.longitude) == (0.0, 0.0)


def test_a_position_that_is_no_place_is_no_position() -> None:
    """A float field can carry NaN or infinity, and a latitude can be past
    a pole: a coordinate like that is no place, so the vehicle has no
    position (as GBFS drops such a coordinate) -- listed, in no zone, and
    no zone query raises. Its
    bearing, speed and odometer are its own, kept; a reading like that is
    unknown alone. Each is named in ``unreadable_fields``: stated, so its
    None is unknown, not absent."""
    message, vehicle = _vehicle_message()
    vehicle.position.latitude = 0.0
    vehicle.position.longitude = 0.0
    vehicle.position.bearing = math.nan
    vehicle.position.speed = math.inf
    vehicle.position.odometer = -math.inf
    for index, (latitude, longitude) in enumerate(
        [
            (math.inf, 0.0),
            (0.0, -math.inf),
            (math.nan, 0.0),
            (0.0, math.nan),
            (91.0, 0.0),
            (-1e30, 0.0),
        ]
    ):
        garbage = message.entity.add()
        garbage.id = f"g{index}"
        garbage.vehicle.position.latitude = latitude
        garbage.vehicle.position.longitude = longitude
        garbage.vehicle.position.bearing = 90.0
        garbage.vehicle.position.speed = 5.0
        garbage.vehicle.position.odometer = 1234.5

    [placed, *unplaced] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert (placed.latitude, placed.longitude) == (0.0, 0.0)
    assert (placed.bearing, placed.speed, placed.odometer) == (None, None, None)
    assert placed.unreadable_fields == (
        "position.bearing",
        "position.speed",
        "position.odometer",
    )
    assert len(unplaced) == 6
    for item in unplaced:
        assert (item.latitude, item.longitude) == (None, None)
        assert (item.bearing, item.speed, item.odometer) == (90.0, 5.0, 1234.5)
        assert item.unreadable_fields == ("position.latitude", "position.longitude")

    async def body(handle: TransitFeedHandle) -> tuple[int, int]:
        everywhere = await handle.get_vehicles()
        near = await handle.get_vehicles(Circle(0.0, 0.0, 1000.0))
        return len(everywhere), len(near)

    assert _run_feeds(_feed(), body, [], [message]) == (7, 1)


# --- D16: the message timestamp stands in ------------------------------------


@pytest.mark.parametrize(
    ("own", "header", "expected"),
    [
        (1_785_500_000, 1_785_500_100, 1_785_500_000),
        (None, 1_785_500_100, 1_785_500_100),
        (None, None, None),
        # 0 is the field's unset value: no time either.
        (0, 1_785_500_100, 1_785_500_100),
        # One no datetime holds is the vehicle's own, unreadable: never
        # the message's time credited to the vehicle.
        (2**63, 1_785_500_100, None),
        (2**63, None, None),
    ],
)
def test_a_vehicle_without_a_timestamp_takes_the_messages(
    own: int | None, header: int | None, expected: int | None
) -> None:
    """``vehicle.timestamp``: "Otherwise, consumers must use the message
    timestamp". One no datetime holds is stated but unreadable: None, and
    named in ``unreadable_fields``; 0 is the field's unset value, so not."""
    message, vehicle = _vehicle_message(header_timestamp=header)
    if own is not None:
        vehicle.timestamp = own
    [parsed] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert parsed.unreadable_fields == (("timestamp",) if own == 2**63 else ())
    assert parsed.timestamp == (
        None if expected is None else datetime.fromtimestamp(expected, tz=UTC)
    )


# --- D15 / D27: carriages ----------------------------------------------------


@settings(max_examples=200, deadline=None)
@given(
    sequences=st.lists(st.none() | st.integers(0, 6), max_size=5),
)
def test_carriages_are_kept_only_when_numbered_one_to_n(
    sequences: list[int | None],
) -> None:
    """ "The first carriage in the direction of travel must have a value of
    1 ... If the second carriage in the direction of travel has a value of
    3, consumers will discard data for all carriages", and "The first
    occurrence represents the first carriage": the i-th must be numbered
    i. Kept carriages stay in feed order, and an unset occupancy_status is
    its declared default, NO_DATA_AVAILABLE."""
    message, vehicle = _vehicle_message()
    for index, sequence in enumerate(sequences):
        carriage = vehicle.multi_carriage_details.add()
        carriage.label = f"c{index}"
        if sequence is not None:
            carriage.carriage_sequence = sequence
    [parsed] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    numbered = sequences == list(range(1, len(sequences) + 1))
    if not numbered:
        assert parsed.carriages == ()
        return
    assert [c.carriage_sequence for c in parsed.carriages] == list(
        range(1, len(sequences) + 1)
    )
    assert [c.label for c in parsed.carriages] == [
        f"c{index}" for index in range(len(sequences))
    ]
    assert all(
        c.occupancy_status is OccupancyStatus.NO_DATA_AVAILABLE
        for c in parsed.carriages
    )


def test_a_carriages_stated_occupancy_is_kept() -> None:
    message, vehicle = _vehicle_message()
    carriage = vehicle.multi_carriage_details.add()
    carriage.carriage_sequence = 1
    carriage.occupancy_status = _VEHICLE.FULL
    [parsed] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert [c.occupancy_status for c in parsed.carriages] == [OccupancyStatus.FULL]


# --- D18: a stop realtime defines ---------------------------------------------


def test_a_realtime_stops_translated_fields_are_text() -> None:
    """Stop: "All fields are as described in the (CSV) GTFS
    specification"; ``stop_code`` and ``platform_code`` are
    TranslatedStrings, read as text like the name, and None when unset.
    "The location type of the new stop is 0"."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    coded = message.entity.add()
    coded.id = "s1"
    coded.stop.stop_id = "N1"
    coded.stop.stop_name.translation.add(text="Temporary stop", language="en")
    coded.stop.stop_code.translation.add(text="4021")
    coded.stop.platform_code.translation.add(text="B")
    coded.stop.stop_desc.translation.add(text="Outside the library")
    coded.stop.stop_url.translation.add(text="https://example.com/n1")
    bare = message.entity.add()
    bare.id = "s2"
    bare.stop.stop_id = "N2"

    stops = stops_from_message(message)
    assert (
        stops["N1"].name,
        stops["N1"].stop_code,
        stops["N1"].platform_code,
        stops["N1"].description,
        stops["N1"].url,
    ) == (
        "Temporary stop",
        "4021",
        "B",
        "Outside the library",
        "https://example.com/n1",
    )
    assert (stops["N2"].name, stops["N2"].stop_code, stops["N2"].platform_code) == (
        None,
        None,
        None,
    )
    assert {stop.location_type for stop in stops.values()} == {StopLocationType.STOP}


# --- D19: the VehicleDescriptor's accessibility --------------------------------

_ACCESSIBLE_TRIP = _feed(
    trips=(
        "route_id,service_id,trip_id,trip_headsign,wheelchair_accessible\n"
        "R,S,T,Downtown,1\n"
    )
)


def _with_descriptor(
    message: gtfs_realtime_pb2.FeedMessage, wheelchair: int | None
) -> gtfs_realtime_pb2.FeedMessage:
    for entity in message.entity:
        entity.trip_update.vehicle.id = "V1"
        if wheelchair is not None:
            entity.trip_update.vehicle.wheelchair_accessible = wheelchair
    return message


def _vehicle_running_t(wheelchair: int | None) -> gtfs_realtime_pb2.FeedMessage:
    message, vehicle = _vehicle_message()
    vehicle.vehicle.id = "V1"
    vehicle.trip.trip_id = "T"
    vehicle.trip.start_date = "20260730"
    vehicle.position.latitude = 0.0
    vehicle.position.longitude = 0.0
    if wheelchair is not None:
        vehicle.vehicle.wheelchair_accessible = wheelchair  # type: ignore[assignment]
    return message


def _accessibility(
    *, with_vehicles: bool = True
) -> Callable[[TransitFeedHandle], Awaitable[tuple[set[object], set[object]]]]:
    async def body(handle: TransitFeedHandle) -> tuple[set[object], set[object]]:
        start = _EIGHT - timedelta(minutes=30)
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S0", "S1"], limit=None)],
            start=start,
            end=start + timedelta(hours=2),
            with_vehicles=with_vehicles,
        )
        [journeys] = await handle.get_upcoming_trips(
            [TripQuery("S0", "S1", limit=None)],
            start=start,
            end=start + timedelta(hours=2),
            with_vehicles=with_vehicles,
        )
        return (
            {(row.trip_id, row.wheelchair_accessible) for row in board},
            {(row.trip_id, row.wheelchair_accessible) for row in journeys},
        )

    return body


_STATED: dict[int | None, WheelchairAccess | None] = {
    None: None,
    _DESCRIPTOR.NO_VALUE: None,
    _DESCRIPTOR.UNKNOWN: WheelchairAccess.UNKNOWN,
    _DESCRIPTOR.WHEELCHAIR_ACCESSIBLE: WheelchairAccess.POSSIBLE,
    _DESCRIPTOR.WHEELCHAIR_INACCESSIBLE: WheelchairAccess.NOT_POSSIBLE,
}


@pytest.mark.parametrize("from_vehicle", list(_STATED))
@pytest.mark.parametrize("from_update", list(_STATED))
def test_realtime_accessibility_overwrites_the_static_value(
    from_update: int | None, from_vehicle: int | None
) -> None:
    """WheelchairAccessible: "When available, this value should overwrite
    the wheelchair_accessible value from the static GTFS" -- UNKNOWN,
    ACCESSIBLE and INACCESSIBLE each "will overwrite the value from the
    GTFS", and NO_VALUE "won't". The TripUpdate's descriptor states it for
    the row, which reads the same whether or not the query fetched
    VehiclePositions; T is accessible in trips.txt."""
    update = _with_descriptor(
        _descriptor_message({"trip_id": "T", "start_date": "20260730", "delay": 60}),
        from_update,
    )
    vehicles = [_vehicle_running_t(from_vehicle)]
    stated = _STATED[from_update]
    expected = WheelchairAccess.POSSIBLE if stated is None else stated
    for with_vehicles in (True, False):
        board, journeys = _run_feeds(
            _ACCESSIBLE_TRIP,
            _accessibility(with_vehicles=with_vehicles),
            [update],
            vehicles,
        )
        assert board == {("T", expected)}
        assert journeys == {("T", expected)}

    async def attached(handle: TransitFeedHandle) -> set[object]:
        start = _EIGHT - timedelta(minutes=30)
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S0", "S1"], limit=None)],
            start=start,
            end=start + timedelta(hours=2),
            with_vehicles=True,
        )
        return {
            row.vehicle.wheelchair_accessible if row.vehicle else "no vehicle"
            for row in board
        }

    # The vehicle is attached and keeps its own descriptor's value.
    assert _run_feeds(_ACCESSIBLE_TRIP, attached, [update], vehicles) == {
        _STATED[from_vehicle]
    }


def test_a_new_trip_shows_the_accessibility_its_update_states() -> None:
    """A NEW trip has no static value to overwrite: its rows show what its
    descriptor states."""
    update = _with_descriptor(
        _descriptor_message(
            {
                "trip_id": "N",
                "start_date": "20260730",
                "route_id": "R",
                "relationship": gtfs_realtime_pb2.TripDescriptor.NEW,
                "calls": [
                    ("S0", _EIGHT + timedelta(minutes=5), None, False),
                    ("S1", _EIGHT + timedelta(minutes=15), None, False),
                ],
            }
        ),
        _DESCRIPTOR.WHEELCHAIR_INACCESSIBLE,
    )
    board, journeys = _run_feeds(_ACCESSIBLE_TRIP, _accessibility(), [update])
    assert ("N", WheelchairAccess.NOT_POSSIBLE) in board
    assert ("N", WheelchairAccess.NOT_POSSIBLE) in journeys


def test_a_copy_shows_the_accessibility_its_update_states() -> None:
    """A DUPLICATED copy takes its original's descriptors, which its own
    update's descriptor overwrites like any static value."""
    update = _with_descriptor(
        _descriptor_message(
            {
                "trip_id": "T",
                "start_date": "20260730",
                "relationship": gtfs_realtime_pb2.TripDescriptor.DUPLICATED,
                "copy": ("T-copy", "20260730", "08:30:00"),
            }
        ),
        _DESCRIPTOR.WHEELCHAIR_INACCESSIBLE,
    )
    board, journeys = _run_feeds(_ACCESSIBLE_TRIP, _accessibility(), [update])
    assert ("T-copy", WheelchairAccess.NOT_POSSIBLE) in board
    assert ("T-copy", WheelchairAccess.NOT_POSSIBLE) in journeys
    assert ("T", WheelchairAccess.POSSIBLE) in board


_ACCESSIBLE = (
    "route_id,service_id,trip_id,trip_headsign,wheelchair_accessible\n"
    "R,S,T,Downtown,1\n"
)


@pytest.mark.parametrize(
    ("stated", "expected"),
    [
        (None, WheelchairAccess.POSSIBLE),
        (_DESCRIPTOR.WHEELCHAIR_INACCESSIBLE, WheelchairAccess.NOT_POSSIBLE),
    ],
)
def test_a_replacement_keeps_its_trips_accessibility_unless_stated(
    stated: int | None, expected: WheelchairAccess
) -> None:
    """A REPLACEMENT is its trip on a new schedule: NO_VALUE leaves the
    trip's static value ("it won't be overwritten"); a stated value
    overwrites it."""
    update = _with_descriptor(
        _descriptor_message(
            {
                "trip_id": "T",
                "start_date": "20260730",
                "relationship": gtfs_realtime_pb2.TripDescriptor.REPLACEMENT,
                "calls": [
                    ("S0", _EIGHT + timedelta(minutes=5), None, False),
                    ("S1", _EIGHT + timedelta(minutes=15), None, False),
                ],
            }
        ),
        stated,
    )
    board, journeys = _run_feeds(_ACCESSIBLE_TRIP, _accessibility(), [update])
    assert board == {("T", expected)}
    assert journeys == {("T", expected)}


def test_a_headway_based_run_shows_the_accessibility_its_update_states() -> None:
    """An exact_times=0 run is its trip at its own start, so its update's
    descriptor overwrites the trip's value there too."""
    files = {
        **_feed(trips=_ACCESSIBLE),
        "frequencies.txt": (
            "trip_id,start_time,end_time,headway_secs,exact_times\n"
            "T,08:00:00,08:30:00,600,0\n"
        ),
    }
    update = _with_descriptor(
        _descriptor_message(
            {
                "trip_id": "T",
                "start_date": "20260730",
                "start_time": "08:03:00",
                "relationship": gtfs_realtime_pb2.TripDescriptor.UNSCHEDULED,
            }
        ),
        _DESCRIPTOR.WHEELCHAIR_INACCESSIBLE,
    )
    board, journeys = _run_feeds(files, _accessibility(), [update])
    assert ("T#28980", WheelchairAccess.NOT_POSSIBLE) in board
    assert ("T#28980", WheelchairAccess.NOT_POSSIBLE) in journeys
    # The other repetitions keep the static value.
    assert ("T#29400", WheelchairAccess.POSSIBLE) in board


def test_a_detoured_run_shows_the_accessibility_its_update_states() -> None:
    """A detoured run is still its trip, with its trip's updates: their
    descriptor overwrites the static value on the rebuilt run."""
    files = _feed(
        trips=_ACCESSIBLE,
        stops="stop_id,stop_name,stop_lat,stop_lon\nS0,A,0,0\nS1,B,0,0\nS3,D,0,0\n",
        stop_times=(
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T,08:00:00,08:00:00,S0,1\nT,08:10:00,08:10:00,S1,2\n"
            "T,08:20:00,08:20:00,S0,3\n"
        ),
    )
    update = _with_descriptor(
        _descriptor_message({"trip_id": "T", "start_date": "20260730"}),
        _DESCRIPTOR.WHEELCHAIR_INACCESSIBLE,
    )
    detour = update.entity.add()
    detour.id = "detour"
    modification = detour.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 3
    modification.end_stop_selector.stop_sequence = 3
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "S3"
    replacement.travel_time_to_stop = 600
    detour.trip_modifications.selected_trips.add().trip_ids.append("T")
    detour.trip_modifications.service_dates.append("20260730")
    board, journeys = _run_feeds(files, _accessibility(), [update])
    assert board == {("T", WheelchairAccess.NOT_POSSIBLE)}
    assert journeys == {("T", WheelchairAccess.NOT_POSSIBLE)}

    async def replacement_stop(handle: TransitFeedHandle) -> set[object]:
        start = _EIGHT - timedelta(minutes=30)
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["S3"])], start=start, end=start + timedelta(hours=2)
        )
        return {(row.trip_id, row.wheelchair_accessible) for row in board}

    # The rows are the rebuilt run's: it calls at the replacement stop.
    assert _run_feeds(files, replacement_stop, [update]) == {
        ("T", WheelchairAccess.NOT_POSSIBLE)
    }


# --- Blank is absent; a start past what a time holds is unusable ---------------


def test_blank_vehicle_ids_are_absent() -> None:
    """A blank trip, route, stop or vehicle id names none, as an empty one:
    a blank route_id gives way to the trip's route, as an empty one does."""
    message, vehicle = _vehicle_message()
    vehicle.trip.trip_id = "T"
    vehicle.trip.route_id = "  "
    vehicle.stop_id = "\t"
    vehicle.vehicle.id = " "
    vehicle.vehicle.label = " "
    vehicle.vehicle.license_plate = " "
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={"T": "R"}
    )
    assert (read.trip_id, read.route_id, read.stop_id) == ("T", "R", None)
    assert (read.vehicle_id, read.label, read.license_plate) == (None, None, None)
    message, vehicle = _vehicle_message()
    vehicle.trip.trip_id = "  "
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={"  ": "R"}
    )
    assert (read.trip_id, read.route_id) == (None, None)


@pytest.mark.parametrize(
    ("start_time", "expected", "unreadable"),
    [
        ("  ", None, ()),
        ("23999999999:59:59", timedelta(seconds=86_399_999_999_999), ()),
        ("24000000000:00:00", None, ("trip.start_time",)),
        ("99999999999999:00:00", None, ("trip.start_time",)),
    ],
)
def test_a_vehicle_start_time_a_time_cannot_hold_is_none(
    start_time: str, expected: timedelta | None, unreadable: tuple[str, ...]
) -> None:
    """An hour past what a timedelta holds raised OverflowError out of the
    whole message; it is unreadable, as any start_time that doesn't parse
    (named in ``unreadable_fields``), where a blank one is absent."""
    message, vehicle = _vehicle_message()
    vehicle.trip.trip_id = "T"
    vehicle.trip.start_time = start_time
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert read.trip_start_time == expected
    assert read.unreadable_fields == unreadable


@pytest.mark.parametrize(
    ("latitude", "longitude"),
    [
        (95.0, 0.0),  # past a pole
        (-90.5, 10.0),
        (-1e30, 10.0),
        (10.0, math.nan),  # not finite
        (math.inf, 10.0),
        (10.0, None),  # half a position
        (None, 10.0),
    ],
)
def test_a_realtime_stop_that_is_no_place_has_no_position(
    latitude: float | None, longitude: float | None
) -> None:
    """A realtime Stop's coordinates are read as every point is: a pair
    that is no place (a latitude past a pole, a coordinate that isn't
    finite) or half a pair is no position, both None -- as a GBFS station
    or a GTFS-RT vehicle has -- so a board can't hold it at a place that
    doesn't exist. A pair that is a place is kept as published."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    odd = message.entity.add(id="odd")
    odd.stop.stop_id = "S0"
    if latitude is not None:
        odd.stop.stop_lat = latitude
    if longitude is not None:
        odd.stop.stop_lon = longitude
    good = message.entity.add(id="good")
    good.stop.stop_id = "S1"
    good.stop.stop_lat = 90.0
    good.stop.stop_lon = 190.0
    stops = stops_from_message(message)
    assert (stops["S0"].latitude, stops["S0"].longitude) == (None, None)
    assert (stops["S1"].latitude, stops["S1"].longitude) == (90.0, 190.0)


def test_a_blank_rt_stop_id_or_parent_station_is_none() -> None:
    """A realtime Stop with a blank stop_id is no stop; a blank
    parent_station, zone_id or stop_timezone is none, as in stops.txt."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    blank = message.entity.add(id="b")
    blank.stop.stop_id = "  "
    kept = message.entity.add(id="k")
    kept.stop.stop_id = "N1"
    kept.stop.parent_station = "  "
    kept.stop.zone_id = " "
    kept.stop.stop_timezone = "\t"
    stops = stops_from_message(message)
    assert list(stops) == ["N1"]
    assert stops["N1"].parent_station is None
    assert (stops["N1"].zone_id, stops["N1"].timezone) == (None, None)


# --- An unreadable start names no run ------------------------------------------

_THURSDAY = datetime(2026, 7, 30, 7, 45, tzinfo=UTC)


def _positions(trip_id: str, **starts: str) -> gtfs_realtime_pb2.FeedMessage:
    """One positioned vehicle BUS naming ``trip_id`` and the given starts,
    in a feed stamped Thursday 07:45."""
    message, vehicle = _vehicle_message(header_timestamp=int(_THURSDAY.timestamp()))
    vehicle.vehicle.id = "BUS"
    vehicle.trip.trip_id = trip_id
    for field, value in starts.items():
        setattr(vehicle.trip, field, value)
    vehicle.position.latitude = 0.0
    vehicle.position.longitude = 0.0
    return message


_STARTS = [
    ({}, "BUS"),
    ({"start_date": "20260730"}, "BUS"),
    ({"start_date": "  "}, "BUS"),
    ({"start_time": "\t"}, "BUS"),
    ({"start_date": "20261332"}, None),
    ({"start_date": "2026073"}, None),
    ({"start_time": "8:00"}, None),
    ({"start_time": "24000000000:00:00"}, None),
]


@pytest.mark.parametrize(("starts", "expected"), _STARTS)
def test_a_vehicle_whose_start_is_unreadable_rides_no_run(
    starts: dict[str, str], expected: str | None
) -> None:
    """A TripDescriptor that resolves to no trip instance "is considered an
    error and the entity ... may be discarded": a vehicle whose start_date
    or start_time is stated but can't be read rides no run -- never the
    run an absent start would have named. A blank start is an absent one.
    The vehicle is still a vehicle: it is on the map."""

    async def body(handle: TransitFeedHandle) -> tuple[str | None, int]:
        [row] = [
            row
            for row in await _board(_THURSDAY, with_vehicles=True)(handle)
            if row.trip_id == "T"
        ]
        vehicles = await handle.get_vehicles()
        return (row.vehicle.vehicle_id if row.vehicle else None), len(vehicles)

    assert _run_feeds(
        _DIRECTED,
        body,
        [_descriptor_message(timestamp=_THURSDAY)],
        [_positions("T", **starts)],
    ) == (expected, 1)


@pytest.mark.parametrize(("starts", "expected"), _STARTS)
def test_a_new_trips_vehicle_with_an_unreadable_start_is_not_its_vehicle(
    starts: dict[str, str], expected: str | None
) -> None:
    """The same for a trip the schedule doesn't know: a NEW trip's vehicle
    is the one naming its trip_id, unless that vehicle names no run."""
    trip_updates = _descriptor_message(
        {
            "trip_id": "N",
            "start_date": "20260730",
            "relationship": gtfs_realtime_pb2.TripDescriptor.NEW,
            "calls": [("S0", None, _at(30), False)],
        },
        timestamp=_THURSDAY,
    )
    board = _run_feeds(
        _DIRECTED,
        _board(_THURSDAY, with_vehicles=True),
        [trip_updates],
        [_positions("N", **starts)],
    )
    [row] = [r for r in board if r.trip_id == "N"]
    assert (row.vehicle.vehicle_id if row.vehicle else None) == expected


def test_vehicle_run_claims_follow_the_vehicle_entities() -> None:
    """One answer per vehicle entity, in order: a vehicle claims a run when
    it names a trip_id and every start it states can be read."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.entity.add(id="alert").alert.SetInParent()
    for n, (trip_id, starts) in enumerate(
        [
            ("T", {}),
            ("T", {"start_date": " ", "start_time": " "}),
            ("T", {"start_date": "20260730", "start_time": "08:00:00"}),
            ("T", {"start_date": "20261332"}),
            ("T", {"start_time": "8:00"}),
            ("", {}),
            ("  ", {"start_date": "20260730"}),
        ]
    ):
        trip = message.entity.add(id=f"v{n}").vehicle.trip
        trip.trip_id = trip_id
        for field, value in starts.items():
            setattr(trip, field, value)
    assert vehicle_run_claims(message) == [
        True,
        True,
        True,
        False,
        False,
        False,
        False,
    ]


# --- unreadable_fields: stated but unreadable is not absent ---------------------


@pytest.mark.parametrize(
    ("starts", "unreadable"),
    [
        ({}, ()),
        ({"start_date": " ", "start_time": "\t"}, ()),
        ({"start_date": "20260730", "start_time": "08:00:00"}, ()),
        ({"start_date": "20261332"}, ("trip.start_date",)),
        ({"start_date": "2026-07-30"}, ("trip.start_date",)),
        ({"start_time": "8:00"}, ("trip.start_time",)),
        (
            {"start_date": "garbage!", "start_time": "not-a-time"},
            ("trip.start_date", "trip.start_time"),
        ),
    ],
)
def test_a_vehicles_unreadable_start_is_named(
    starts: dict[str, str], unreadable: tuple[str, ...]
) -> None:
    """A start stated but unreadable reads as None, as an absent one does;
    ``unreadable_fields`` tells the two apart. A blank start is absent."""
    message, vehicle = _vehicle_message()
    vehicle.trip.trip_id = "T"
    for field, value in starts.items():
        setattr(vehicle.trip, field, value)
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert read.unreadable_fields == unreadable
    for name in unreadable:  # trip.start_date -> trip_start_date
        assert getattr(read, name.replace(".", "_")) is None


def test_unreadable_fields_follow_the_records_order() -> None:
    """Every unreadable field at once, named in the order VehiclePosition
    holds what each becomes."""
    message, vehicle = _vehicle_message(header_timestamp=1_785_500_100)
    vehicle.position.latitude = math.nan
    vehicle.position.longitude = 0.0
    vehicle.position.bearing = math.inf
    vehicle.position.speed = math.nan
    vehicle.position.odometer = -math.inf
    vehicle.trip.trip_id = "T"
    vehicle.trip.start_date = "20261332"
    vehicle.trip.start_time = "8:00"
    vehicle.timestamp = 2**63
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert read.unreadable_fields == (
        "position.latitude",
        "position.longitude",
        "position.bearing",
        "position.speed",
        "trip.start_date",
        "trip.start_time",
        "position.odometer",
        "timestamp",
    )
    assert read.timestamp is None


def test_a_vehicle_on_the_map_keeps_its_unreadable_fields() -> None:
    """``get_vehicles()`` hands back the vehicle as read, listing what it
    states unreadably."""

    async def body(handle: TransitFeedHandle) -> list[tuple[str, ...]]:
        return [vehicle.unreadable_fields for vehicle in await handle.get_vehicles()]

    message, vehicle = _vehicle_message()
    vehicle.trip.trip_id = "T"
    vehicle.trip.start_date = "20261332"
    assert _run_feeds(_feed(), body, [], [message]) == [("trip.start_date",)]
