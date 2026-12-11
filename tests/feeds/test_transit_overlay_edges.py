"""Realtime overlay edges: who claims a run.

One vehicle reported twice is one claimant, by its id or -- reporting none
-- by its report.
"""

from __future__ import annotations

from datetime import UTC, datetime

from google.transit import gtfs_realtime_pb2

from tests.feeds.test_gtfs_rt_conformance import (
    _DIRECTED,
    _board,
    _descriptor_message,
    _run_feeds,
)

_STAMP = datetime(2026, 7, 30, 7, 45, tzinfo=UTC)


def _vehicles(*reports: tuple[str | None, float]) -> gtfs_realtime_pb2.FeedMessage:
    """One VehiclePositions message: a vehicle on T's run per (id, latitude)."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = int(_STAMP.timestamp())
    for n, (vehicle_id, latitude) in enumerate(reports):
        entity = message.entity.add()
        entity.id = f"v{n}"
        if vehicle_id is not None:
            entity.vehicle.vehicle.id = vehicle_id
        entity.vehicle.trip.trip_id = "T"
        entity.vehicle.trip.start_date = "20260730"
        entity.vehicle.position.latitude = latitude
        entity.vehicle.position.longitude = 0
    return message


def _t_vehicle(*feeds: gtfs_realtime_pb2.FeedMessage) -> tuple[float | None, ...]:
    board = _run_feeds(
        _DIRECTED,
        _board(_STAMP, with_vehicles=True),
        [_descriptor_message(timestamp=_STAMP)],
        list(feeds),
    )
    [t_row] = [row for row in board if row.trip_id == "T"]
    return (t_row.vehicle.latitude,) if t_row.vehicle is not None else ()


def test_one_id_less_vehicle_in_two_feeds_is_one_claimant() -> None:
    """A vehicle reporting no id, reported identically by two feeds (or one
    url listed twice), still rides its run -- as one with an id does."""
    report = _vehicles((None, 1.0))
    assert _t_vehicle(report, report) == (1.0,)


def test_two_different_id_less_vehicles_on_one_run_are_ambiguous() -> None:
    """Two id-less reports that differ are two vehicles claiming one run:
    no vehicle is guessed, whether one feed or two carries them -- and an
    id-less report never merges with one that has an id."""
    assert _t_vehicle(_vehicles((None, 1.0), (None, 2.0))) == ()
    assert _t_vehicle(_vehicles((None, 1.0)), _vehicles((None, 2.0))) == ()
    assert _t_vehicle(_vehicles((None, 1.0)), _vehicles(("BUS", 1.0))) == ()
