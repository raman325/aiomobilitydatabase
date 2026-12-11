"""GTFS Realtime: a blank string field is an absent one, wherever it is read.

Blank is empty or whitespace only (feeds/_text.py), the rule GTFS stops
and GBFS text already follow.
"""

from __future__ import annotations

import pytest
from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds.rt import (
    alerts_from_message,
    trip_modifications_from_message,
    trip_update_records,
    vehicles_from_message,
)


def _message() -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    return message


def test_blank_trip_update_fields_are_absent() -> None:
    """A blank trip_id is the empty one a trip-id-less descriptor has; a
    blank route, stop, headsign or vehicle id is none."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "  "
    update.trip.route_id = " "
    update.trip_properties.trip_headsign = " "
    update.trip_properties.trip_id = "\t"
    update.trip_properties.trip_short_name = " "
    update.vehicle.id = " "
    stu = update.stop_time_update.add(stop_id=" ")
    stu.stop_time_properties.assigned_stop_id = "  "
    [record] = trip_update_records(message)
    assert (record.trip_id, record.route_id) == ("", None)
    assert (record.trip_headsign, record.copy_trip_id, record.trip_short_name) == (
        None,
        None,
        None,
    )
    assert record.entry.vehicle_id is None
    [read] = record.entry.stop_updates
    assert (read.stop_id, read.assigned_stop_id) == (None, None)


@pytest.mark.parametrize(
    ("start_time", "secs"),
    [
        ("  ", None),
        ("08:00:00", 8 * 3600),
        ("24000000000:00:00", None),
        ("99999999999999:00:00", None),
    ],
)
def test_a_trip_update_start_a_time_cannot_hold_is_unusable(
    start_time: str, secs: int | None
) -> None:
    """A start_time past what a timedelta holds is read as any other that
    doesn't parse, for the descriptor and a duplicate's TripProperties."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "T"
    update.trip.start_time = start_time
    update.trip_properties.start_time = start_time
    [record] = trip_update_records(message)
    assert (record.start_secs, record.copy_start_secs) == (secs, secs)


def test_blank_modification_ids_are_absent() -> None:
    """A blank selector stop_id, replacement stop or selected trip id names
    nothing; a start_time past what a time holds restricts to no run, as
    any other that doesn't parse."""
    message = _message()
    modifications = message.entity.add(id="m").trip_modifications
    modifications.service_dates.append("20260730")
    modifications.start_times.append("24000000000:00:00")
    modifications.selected_trips.add(trip_ids=["  ", "T1"])
    modifications.selected_trips.add(trip_ids=[" "])
    kept = modifications.modifications.add()
    kept.start_stop_selector.stop_id = "  "
    kept.end_stop_selector.stop_sequence = 3
    kept.replacement_stops.add(stop_id=" ")
    kept.replacement_stops.add(stop_id="R1")
    blank_end = modifications.modifications.add()
    blank_end.end_stop_selector.stop_id = "  "  # an empty end: no span
    [found] = trip_modifications_from_message(message)
    assert found.trip_ids == ["T1"]
    assert found.start_secs == frozenset()
    [modification] = found.modifications
    assert modification.start_stop_id is None
    assert modification.end_stop_id is None
    assert [r.stop_id for r in modification.replacements] == ["R1"]


def test_blank_carriage_and_image_fields_are_absent() -> None:
    message = _message()
    image = message.entity.add(id="a").alert.image
    image.localized_image.add(url="  ", media_type="image/png")
    image.localized_image.add(url="https://e.com/i.png", media_type=" ", language=" ")
    [alert] = alerts_from_message(message)
    [shown] = alert.images
    assert (shown.url, shown.media_type, shown.language) == (
        "https://e.com/i.png",
        None,
        None,
    )
    message = _message()
    vehicle = message.entity.add(id="v").vehicle
    vehicle.trip.trip_id = "T"
    vehicle.multi_carriage_details.add(id=" ", label="\t", carriage_sequence=1)
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    [carriage] = read.carriages
    assert (carriage.id, carriage.label) == (None, None)
