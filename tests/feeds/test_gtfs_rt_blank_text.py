"""GTFS Realtime: a blank string field is an absent one, wherever it is read.

Blank is empty or whitespace only (feeds/_text.py), the rule GTFS stops
and GBFS text already follow.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest
from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds.rt import (
    alerts_from_message,
    stops_from_message,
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
    ],
)
def test_a_trip_update_start_is_read_or_absent(
    start_time: str, secs: int | None
) -> None:
    """A blank start_time is an absent one, for the descriptor and a
    duplicate's TripProperties."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "T"
    update.trip.start_time = start_time
    update.trip_properties.start_time = start_time
    [record] = trip_update_records(message)
    assert (record.start_secs, record.copy_start_secs) == (secs, secs)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("start_time", "24000000000:00:00"),  # past what a time holds
        ("start_time", "99999999999999:00:00"),
        ("start_time", "8:00"),
        ("start_date", "2026-07-30"),
        ("start_date", "20261332"),
    ],
)
def test_a_trip_update_whose_start_is_unreadable_names_no_run(
    field: str, value: str
) -> None:
    """A start that is stated but can't be read names no run: the update
    is left out, never applied to every run or the scheduled one."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "T"
    setattr(update.trip, field, value)
    assert trip_update_records(message) == []


_PADS = [" ", "\t", "\x00", "\x01", "\n "]


@pytest.mark.parametrize("pad", _PADS)
def test_a_start_reads_the_same_with_whitespace_around_it(pad: str) -> None:
    """Characters at or below U+0020 around a start_date or start_time are
    trimmed, the ones plain_text calls blank, so both read as without them
    -- in a TripUpdate, a vehicle, an alert selector and a trip
    modification's service_dates and start_times."""
    date_cell, time_cell = f"{pad}20260730{pad}", f"{pad}06:00:00{pad}"
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "T"
    update.trip.start_date = date_cell
    update.trip.start_time = time_cell
    vehicle = message.entity.add(id="v").vehicle
    vehicle.trip.trip_id = "T"
    vehicle.trip.start_date = date_cell
    vehicle.trip.start_time = time_cell
    alert = message.entity.add(id="a").alert
    selected = alert.informed_entity.add().trip
    selected.trip_id = "T"
    selected.start_date = date_cell
    selected.start_time = time_cell
    modifications = message.entity.add(id="m").trip_modifications
    modifications.service_dates.append(date_cell)
    modifications.start_times.append(time_cell)
    modifications.selected_trips.add(trip_ids=["T"])
    modifications.modifications.add().start_stop_selector.stop_id = "S1"

    [record] = trip_update_records(message)
    assert (record.start_date, record.start_secs) == (date(2026, 7, 30), 21_600)
    [read] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={}
    )
    assert (read.trip_start_date, read.trip_start_time) == (
        date(2026, 7, 30),
        timedelta(hours=6),
    )
    assert read.unreadable_fields == ()
    [found_alert] = alerts_from_message(message)
    [selector] = found_alert.informed_entities
    assert selector.trip is not None
    assert (selector.trip.start_date, selector.trip.start_time) == (
        date(2026, 7, 30),
        timedelta(hours=6),
    )
    [found] = trip_modifications_from_message(message)
    assert (found.service_dates, found.start_secs) == (
        frozenset({date(2026, 7, 30)}),
        (21_600,),
    )


@pytest.mark.parametrize("pad", ["\u00a0", "\u3000"])
@pytest.mark.parametrize("field", ["start_date", "start_time"])
def test_other_unicode_whitespace_around_a_start_is_the_starts(
    pad: str, field: str
) -> None:
    """Only characters at or below U+0020 are trimmed, as in a static
    cell: other whitespace is part of the value, which then doesn't read
    as a date or a time, and the update names no run."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "T"
    value = {"start_date": "20260730", "start_time": "06:00:00"}[field]
    setattr(update.trip, field, f"{value}{pad}")
    assert trip_update_records(message) == []


def test_an_id_of_other_unicode_whitespace_is_an_id() -> None:
    """U+3000 alone is a stop or trip id in stops.txt, so it is one here
    too: the realtime reading can name it."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = "\u3000"
    update.stop_time_update.add(stop_id="\u3000")
    [record] = trip_update_records(message)
    assert record.trip_id == "\u3000"
    [read] = record.entry.stop_updates
    assert read.stop_id == "\u3000"


@pytest.mark.parametrize("pad", _PADS)
def test_an_id_reads_the_same_with_spaces_around_it(pad: str) -> None:
    """A realtime id is read trimmed, as a static cell is, so " T1" names
    the static trip "T1": in a TripUpdate, a vehicle, an alert's informed
    entity (and the alert's own entity id) and a realtime stop."""
    message = _message()
    update = message.entity.add(id="u").trip_update
    update.trip.trip_id = f"{pad}T1{pad}"
    update.trip.route_id = f"{pad}R1"
    update.vehicle.id = f"V1{pad}"
    stu = update.stop_time_update.add(stop_id=f"{pad}S1{pad}")
    stu.stop_time_properties.assigned_stop_id = f"{pad}S2"
    vehicle = message.entity.add(id="v").vehicle
    vehicle.trip.trip_id = f"{pad}T1{pad}"
    vehicle.stop_id = f"{pad}S1"
    vehicle.vehicle.id = f"{pad}V1"
    vehicle.vehicle.license_plate = f"{pad}AB 12{pad}"
    informed = message.entity.add(id=f"{pad}A1").alert.informed_entity.add()
    informed.route_id = f"{pad}R1{pad}"
    informed.stop_id = f"S1{pad}"
    message.entity.add(id="s").stop.stop_id = f"{pad}S9{pad}"

    [record] = trip_update_records(message)
    assert (record.trip_id, record.route_id, record.entry.vehicle_id) == (
        "T1",
        "R1",
        "V1",
    )
    [read] = record.entry.stop_updates
    assert (read.stop_id, read.assigned_stop_id) == ("S1", "S2")
    [found] = vehicles_from_message(
        message, routes_by_id={}, stops_by_id={}, trip_routes={"T1": "R1"}
    )
    assert (found.trip_id, found.route_id, found.stop_id) == ("T1", "R1", "S1")
    assert (found.vehicle_id, found.license_plate) == ("V1", "AB 12")
    [alert] = alerts_from_message(message)
    assert alert.id == "A1"
    [selector] = alert.informed_entities
    assert (selector.route_id, selector.stop_id) == ("R1", "S1")
    [(stop_id, stop)] = stops_from_message(message).items()
    assert stop_id == stop.id == "S9"


def test_realtime_text_loses_only_the_spaces_around_it() -> None:
    """Free text keeps the spacing inside it and loses the spaces around
    it, as a static cell does; an image's URL and media type are one token
    each."""
    message = _message()
    alert = message.entity.add(id="a").alert
    alert.header_text.translation.add(text=" Detour  ahead\n", language="en")
    alert.image.localized_image.add(
        url=" https://e.com/i.png\t", media_type="\x01image/png ", language="en"
    )
    [read] = alerts_from_message(message)
    assert read.header == "Detour  ahead"
    [image] = read.images
    assert (image.url, image.media_type) == ("https://e.com/i.png", "image/png")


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
    assert found.trip_ids == {"T1"}
    assert found.start_secs == ()
    [modification] = found.modifications
    assert modification.start_stop_id is None
    assert modification.end_stop_id is None
    assert [r.stop_id for r in modification.replacements] == ["R1"]


@pytest.mark.parametrize(
    ("start_times", "expected"),
    [
        ([], None),
        (["  "], None),
        (["  ", "08:00:00"], (28_800,)),
        (["  ", "8:00"], ()),
        (["08:00:00", "8:00"], (28_800,)),
    ],
)
def test_a_modifications_blank_start_is_none_and_an_unreadable_one_no_run(
    start_times: list[str], expected: tuple[int, ...] | None
) -> None:
    """A blank start_times entry is no entry, so a list of only blanks
    restricts to no start (every run). An entry that can't be read names no
    run: it adds nothing, and is never widened to every run."""
    message = _message()
    modifications = message.entity.add(id="m").trip_modifications
    modifications.service_dates.append("20260730")
    modifications.start_times.extend(start_times)
    modifications.selected_trips.add(trip_ids=["T1"])
    modifications.modifications.add().start_stop_selector.stop_id = "S1"
    [found] = trip_modifications_from_message(message)
    assert found.start_secs == expected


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


def test_a_translation_language_is_read_trimmed() -> None:
    """A language tag is one token, read trimmed as every tag is: " en" is
    the English translation, picked over French, and an image's
    language is given trimmed. A blank tag is an unspecified one."""
    message = _message()
    alert = message.entity.add(id="a").alert
    alert.header_text.translation.add(text="Déviation", language="fr")
    alert.header_text.translation.add(text="Detour", language=" en\t")
    alert.description_text.translation.add(text="Déviation", language="fr")
    alert.description_text.translation.add(text="Unspecified", language="  ")
    alert.image.localized_image.add(
        url="https://e.com/i.png", media_type="image/png", language=" en "
    )
    [read] = alerts_from_message(message)
    assert read.header == "Detour"
    assert read.description == "Unspecified"
    [image] = read.images
    assert image.language == "en"
