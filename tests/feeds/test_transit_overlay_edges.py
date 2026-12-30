"""Realtime overlay edges: who claims a run, and realtime stops' inheritance.

One vehicle reported twice is one claimant, by its id or -- reporting none
-- by its report. A realtime stop inherits from its parent chain however
long the chain or a cycle in it is: the same answer the recursive
definition gives, in linear time and without recursion.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

from google.transit import gtfs_realtime_pb2
from hypothesis import given
from hypothesis import strategies as st

from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    Stop,
    StopLocationType,
    WheelchairAccess,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _inherited_rt_stops

from tests.feeds._steps import steps_taken
from tests.feeds.test_gtfs_rt_conformance import (
    _DIRECTED,
    _EIGHT,
    _board,
    _descriptor_message,
    _detour,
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


def _reference(
    rt_stops: dict[str, Stop], static_stops: dict[str, Stop], agency_zone: str
) -> dict[str, Stop]:
    """The recursive definition (the implementation before it went linear)."""

    def resolve(stop_id: str, seen: frozenset[str]) -> Stop:
        stop = rt_stops[stop_id]
        parent_id = stop.parent_station or ""
        parent: Stop | None
        if parent_id in rt_stops and parent_id not in seen:
            parent = resolve(parent_id, seen | {parent_id})
        elif parent_id in rt_stops:
            parent = None
        else:
            parent = static_stops.get(parent_id)
        boarding = stop.wheelchair_boarding
        if (
            parent is not None
            and boarding is WheelchairAccess.UNKNOWN
            and parent.wheelchair_boarding
            in (WheelchairAccess.POSSIBLE, WheelchairAccess.NOT_POSSIBLE)
        ):
            boarding = parent.wheelchair_boarding
        zone = parent.timezone if parent is not None else stop.timezone
        return replace(stop, wheelchair_boarding=boarding, timezone=zone or agency_zone)

    return {stop_id: resolve(stop_id, frozenset({stop_id})) for stop_id in rt_stops}


def _stop(
    stop_id: str,
    parent: str | None,
    boarding: WheelchairAccess | None,
    zone: str | None,
) -> Stop:
    return Stop(
        id=stop_id,
        name=None,
        latitude=None,
        longitude=None,
        parent_station=parent,
        location_type=StopLocationType.STOP,
        stop_code=None,
        platform_code=None,
        wheelchair_boarding=boarding,
        description=None,
        url=None,
        zone_id=None,
        timezone=zone,
    )


_BOARDINGS = st.sampled_from([*WheelchairAccess, None])
_ZONES = st.sampled_from([None, "", "Europe/Paris", "Asia/Tokyo"])


@st.composite
def _stop_graphs(draw: st.DrawFn) -> tuple[dict[str, Stop], dict[str, Stop]]:
    """Realtime stops R0.. with parents among themselves (cycles, self-loops
    and chains included), static stops, or nothing at all."""
    n = draw(st.integers(1, 8))
    static = {
        f"S{i}": _stop(f"S{i}", None, draw(_BOARDINGS), draw(_ZONES)) for i in range(2)
    }
    parents = st.sampled_from(
        [None, "", "MISSING", *static, *(f"R{i}" for i in range(n))]
    )
    rt = {
        f"R{i}": _stop(f"R{i}", draw(parents), draw(_BOARDINGS), draw(_ZONES))
        for i in range(n)
    }
    return rt, static


@given(_stop_graphs(), st.sampled_from(["UTC", ""]))
def test_inheritance_matches_the_recursive_definition(
    graph: tuple[dict[str, Stop], dict[str, Stop]], agency_zone: str
) -> None:
    rt, static = graph
    assert _inherited_rt_stops(rt, static, agency_zone) == _reference(
        rt, static, agency_zone
    )


def test_a_long_chain_or_cycle_resolves_in_linear_time() -> None:
    """20,000 realtime stops in one parent chain (topped by a static
    station) and in one cycle: no RecursionError, and each stop reads the
    right ancestor -- the chain's top for every stop, the cycle predecessor
    of each cycle stop -- in a few dozen steps a stop."""
    n = 20_000
    static = {
        "STATION": _stop("STATION", None, WheelchairAccess.POSSIBLE, "Asia/Tokyo")
    }
    chain = {
        f"C{i}": _stop(
            f"C{i}",
            f"C{i + 1}" if i + 1 < n else "STATION",
            WheelchairAccess.UNKNOWN,
            None,
        )
        for i in range(n)
    }
    cycle = {
        f"Y{i}": _stop(
            f"Y{i}",
            f"Y{(i + 1) % n}",
            WheelchairAccess.NOT_POSSIBLE if i == 0 else WheelchairAccess.UNKNOWN,
            f"zone-{i}",
        )
        for i in range(n)
    }
    resolved, _steps = steps_taken(
        lambda: _inherited_rt_stops({**chain, **cycle}, static, "UTC"),
        budget=100 * 2 * n,
    )
    assert {
        stop.wheelchair_boarding for stop in resolved.values() if stop.id[0] == "C"
    } == {WheelchairAccess.POSSIBLE}
    assert {stop.timezone for stop in resolved.values() if stop.id[0] == "C"} == {
        "Asia/Tokyo"
    }
    # Each cycle stop's chain ends at its predecessor; Y0's own boarding is
    # known, and every other reaches Y0 before its chain ends -- but Y1,
    # whose chain ends at Y0, reads it only as its last stop.
    assert resolved["Y5"].timezone == "zone-4"
    assert resolved["Y0"].timezone == f"zone-{n - 1}"
    assert resolved["Y5"].wheelchair_boarding is WheelchairAccess.NOT_POSSIBLE
    assert resolved["Y1"].wheelchair_boarding is WheelchairAccess.NOT_POSSIBLE


def test_a_long_parent_chain_in_a_trip_updates_feed_reads_a_board() -> None:
    """A TripUpdates feed defining a detour's stop under 5,000 realtime
    parents: the board resolves it, with no RecursionError."""
    message = _descriptor_message()
    _detour(message, start=2, end=2, replacements=[("POP", 300)])
    depth = 5_000
    for level in range(depth):
        entity = message.entity.add()
        entity.id = f"stop-{level}"
        entity.stop.stop_id = "POP" if level == 0 else f"P{level}"
        if level + 1 < depth:
            entity.stop.parent_station = f"P{level + 1}"
        entity.stop.stop_timezone = "Europe/Paris"

    async def body(handle: TransitFeedHandle) -> list[tuple[object, ...]]:
        [board] = await handle.get_arrivals(
            [ArrivalsQuery(["POP"], limit=None)],
            start=_EIGHT - timedelta(minutes=30),
            end=_EIGHT + timedelta(hours=2),
        )
        return [(row.stop_id, row.stop.timezone if row.stop else None) for row in board]

    assert _run_feeds(_DIRECTED, body, [message]) == [("POP", "Europe/Paris")]
