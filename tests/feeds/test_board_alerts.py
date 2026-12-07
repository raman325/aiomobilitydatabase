"""get_alerts(stop_ids=, route_ids=): the alerts a board shows."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import timedelta

import pytest
from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase import EntityType
from aiomobilitydatabase.feeds import (
    ArrivalsQuery,
    MobilityFeedsClient,
    SourceConnectionError,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import build_gtfs_zip_bytes
from tests.feeds.test_gtfs_rt_conformance import _EIGHT, _descriptor_message
from tests.feeds.test_gtfs_rt_with_alerts import _alerts, _run_with
from tests.feeds.test_gtfs_schedule_conformance import _feed
from tests.feeds.test_properties import _build_index_from_files
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"
SA_PATH = "/direct/rt/alerts"
PB = "application/octet-stream"

# The fixture: agency A1 alone; routes R1, R2 (type 3, no agency_id, no
# direction_id on any trip); S1 served by R1 and R2, S2 by R1, S3 (under
# station ST1) by none.
ALERTS = _alerts(
    ("stop-S1", [{"stop_id": "S1"}]),
    ("stop-S2", [{"stop_id": "S2"}]),
    ("route-R2", [{"route_id": "R2"}]),
    ("R1-at-S2", [{"route_id": "R1", "stop_id": "S2"}]),
    ("station-ST1", [{"stop_id": "ST1"}]),
    ("trip-T1", [{"trip": {"trip_id": "T1"}}]),
    ("agency-A1", [{"agency_id": "A1"}]),
    ("type-3", [{"route_type": 3}]),
    ("agency-B9", [{"agency_id": "B9"}]),
    ("R1-direction-1", [{"route_id": "R1", "direction_id": 1}]),
)
ALL_IDS = [entity.id for entity in ALERTS.entity]


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH), service_alerts_urls=[mock_api.url(SA_PATH)]
        )
        try:
            yield opened
        finally:
            opened.close()


async def _ids(
    mock_api: MockApi,
    handle: TransitFeedHandle,
    *,
    stop_ids: list[str] | None = None,
    route_ids: list[str] | None = None,
) -> list[str]:
    mock_api.get(SA_PATH, body=ALERTS.SerializeToString(), content_type=PB)
    alerts = await handle.get_alerts(stop_ids=stop_ids, route_ids=route_ids)
    return [alert.id for alert in alerts]


@pytest.mark.parametrize(
    ("stop_ids", "route_ids", "expected"),
    [
        pytest.param(
            ["S1"], None, ["stop-S1", "route-R2", "agency-A1", "type-3"], id="stop-S1"
        ),
        pytest.param(
            ["S2"], None, ["stop-S2", "R1-at-S2", "agency-A1", "type-3"], id="stop-S2"
        ),
        pytest.param(
            ["S3"], None, ["station-ST1", "agency-A1"], id="stop-under-station"
        ),
        pytest.param(None, ["R2"], ["route-R2", "agency-A1", "type-3"], id="route-R2"),
        pytest.param(
            ["S2"],
            ["R1"],
            ["stop-S2", "R1-at-S2", "agency-A1", "type-3"],
            id="route-at-stop",
        ),
        pytest.param(
            ["S2"],
            ["R2"],
            ["stop-S2", "route-R2", "agency-A1", "type-3"],
            id="route-not-serving-the-stop",
        ),
        pytest.param(None, ["NOPE"], ["agency-A1"], id="unknown-route"),
        # No place shown: "R1-at-S2" (route and stop) can't match.
        pytest.param(None, ["R1"], ["agency-A1", "type-3"], id="route-only-board"),
        pytest.param(None, None, ALL_IDS, id="everything"),
        # An empty stop list asks for nothing, as ArrivalsQuery(stop_ids=())
        # is an empty board: whatever the routes.
        pytest.param([], ["R2"], [], id="no-stops"),
        pytest.param([], None, [], id="empty-stop-list"),
        # An empty route list asks for nothing too, as in ArrivalsQuery.
        pytest.param(["S1"], [], [], id="empty-route-list-at-a-stop"),
        pytest.param(None, [], [], id="empty-route-list"),
        pytest.param([], [], [], id="empty-lists"),
    ],
)
async def test_a_board_gets_the_alerts_for_what_it_shows(
    mock_api: MockApi,
    handle: TransitFeedHandle,
    stop_ids: list[str] | None,
    route_ids: list[str] | None,
    expected: list[str],
) -> None:
    assert (
        await _ids(mock_api, handle, stop_ids=stop_ids, route_ids=route_ids) == expected
    )


async def test_a_trip_alert_never_reaches_a_board(
    mock_api: MockApi, handle: TransitFeedHandle
) -> None:
    for stop_ids, route_ids in ((["S1"], None), (None, ["R1"]), (["S1"], ["R1"])):
        ids = await _ids(mock_api, handle, stop_ids=stop_ids, route_ids=route_ids)
        assert "trip-T1" not in ids


@pytest.mark.parametrize(
    ("stop_ids", "route_ids"),
    [
        pytest.param([], None, id="no-stops"),
        pytest.param([], ["R1"], id="no-stops-with-routes"),
        pytest.param(None, [], id="no-routes"),
        pytest.param(["S1"], [], id="no-routes-at-a-stop"),
        pytest.param([], [], id="neither"),
    ],
)
async def test_an_empty_list_asks_for_nothing_without_a_request(
    mock_api: MockApi,
    handle: TransitFeedHandle,
    stop_ids: list[str] | None,
    route_ids: list[str] | None,
) -> None:
    requests = len(mock_api.requests)
    assert await handle.get_alerts(stop_ids=stop_ids, route_ids=route_ids) == []
    assert len(mock_api.requests) == requests


@pytest.mark.parametrize("name", ["stop_ids", "route_ids"])
async def test_a_single_string_is_refused_before_any_request(
    mock_api: MockApi, handle: TransitFeedHandle, name: str
) -> None:
    requests = len(mock_api.requests)
    with pytest.raises(TypeError, match=name):
        await handle.get_alerts(**{name: "S1"})  # type: ignore[arg-type]
    assert len(mock_api.requests) == requests


async def test_without_an_alerts_layer_no_board_is_read(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:

            def unread(*_args: object, **_kwargs: object) -> object:
                raise AssertionError("the board's calls were read")

            monkeypatch.setattr(handle._index, "route_calls", unread)
            assert await handle.get_alerts(stop_ids=["S1"], route_ids=["R1"]) == []
            with pytest.raises(TypeError, match="stop_ids"):
                await handle.get_alerts(stop_ids="S1")  # type: ignore[arg-type]
        finally:
            handle.close()


@pytest.mark.parametrize("with_trip_updates", [False, True])
def test_with_no_alert_held_no_board_is_read(with_trip_updates: bool) -> None:
    """No alert to filter: the board's scope (its realtime overlay and index
    read) isn't built."""

    async def body(handle: TransitFeedHandle) -> list[list[str]]:
        async def unbuilt(*_args: object, **_kwargs: object) -> object:
            raise AssertionError("the board's scope was built")

        handle._board_scope = unbuilt  # type: ignore[method-assign]
        return [
            [a.id for a in await handle.get_alerts(stop_ids=stops, route_ids=routes)]
            for stops, routes in ((["S1"], None), (None, ["R1"]), (["S1"], ["R1"]))
        ]

    updates = [_new_trip_on_r2()] if with_trip_updates else []
    assert _run_with(_feed(), body, alerts=[_alerts()], trip_updates=updates) == [
        [],
        [],
        [],
    ]


# Two agencies (no sole agency): R is A's bus, with direction 0 at S0 and
# both directions at S1; Q is B's tram, with direction 0 and a trip without
# direction_id at S1 only.
_DIRECTIONS_FEED = _feed(
    agency=(
        "agency_id,agency_name,agency_url,agency_timezone\n"
        "A,A,https://e.com,UTC\nB,B,https://e.com,UTC\n"
    ),
    routes="route_id,agency_id,route_short_name,route_type\nR,A,R,3\nQ,B,Q,0\n",
    trips=(
        "route_id,service_id,trip_id,direction_id\n"
        "R,S,T0,0\nR,S,T1,1\nQ,S,U0,0\nQ,S,U,\n"
    ),
    stop_times=(
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        "T0,08:00:00,08:00:00,S0,1\nT0,08:10:00,08:10:00,S1,2\n"
        "T1,09:00:00,09:00:00,S1,1\n"
        "U0,08:00:00,08:00:00,S1,1\nU,09:00:00,09:00:00,S1,1\n"
    ),
)
_DIRECTION_ALERTS = _alerts(
    ("R-direction-0", [{"route_id": "R", "direction_id": 0}]),
    ("R-direction-1", [{"route_id": "R", "direction_id": 1}]),
    ("Q-direction-0", [{"route_id": "Q", "direction_id": 0}]),
    ("agency-A", [{"agency_id": "A"}]),
    ("agency-B", [{"agency_id": "B"}]),
    ("tram", [{"route_type": 0}]),
    ("stop-S0", [{"stop_id": "S0"}]),
)


@pytest.mark.parametrize(
    ("stop_ids", "route_ids", "expected"),
    [
        pytest.param(["S0"], None, ["R-direction-0", "agency-A", "stop-S0"], id="S0"),
        pytest.param(
            ["S1"],
            None,
            [
                "R-direction-0",
                "R-direction-1",
                "Q-direction-0",
                "agency-A",
                "agency-B",
                "tram",
            ],
            id="S1",
        ),
        pytest.param(
            None, ["Q"], ["Q-direction-0", "agency-B", "tram"], id="Q-anywhere"
        ),
        pytest.param(
            ["S0"], ["R"], ["R-direction-0", "agency-A", "stop-S0"], id="R-at-S0"
        ),
        # Q calls only at S1: at S0 it is described with no direction.
        pytest.param(["S0"], ["Q"], ["agency-B", "tram", "stop-S0"], id="Q-at-S0"),
    ],
)
def test_a_route_is_described_by_its_agency_type_and_directions_at_the_stops(
    stop_ids: list[str] | None, route_ids: list[str] | None, expected: list[str]
) -> None:
    async def body(handle: TransitFeedHandle) -> list[str]:
        alerts = await handle.get_alerts(stop_ids=stop_ids, route_ids=route_ids)
        return [alert.id for alert in alerts]

    assert _run_with(_DIRECTIONS_FEED, body, alerts=[_DIRECTION_ALERTS]) == expected


def test_route_calls_reads_the_calls_at_the_stops_asked_for() -> None:
    index = _build_index_from_files(_DIRECTIONS_FEED)
    try:
        assert index.route_calls(stop_ids=["S0"], route_ids=None) == {("S0", "R", 0)}
        assert index.route_calls(stop_ids=["S0", "S1"], route_ids=None) == {
            ("S0", "R", 0),
            ("S1", "R", 0),
            ("S1", "R", 1),
            ("S1", "Q", 0),
            ("S1", "Q", None),
        }
        assert index.route_calls(stop_ids=["S1"], route_ids=["Q"]) == {
            ("S1", "Q", 0),
            ("S1", "Q", None),
        }
        # Without stops, the routes run anywhere: no stop.
        assert index.route_calls(stop_ids=None, route_ids=["R"]) == {
            (None, "R", 0),
            (None, "R", 1),
        }
        assert index.route_calls(stop_ids=["S0"], route_ids=["Q"]) == set()
    finally:
        index.close()


# One agency X. A's direction-0 trip calls at S1, its direction-1 trip only
# at S2 (under station ST2); B calls only at S2, C only at S1.
_CALLS_FEED = _feed(
    agency="agency_id,agency_name,agency_url,agency_timezone\nX,X,https://e.com,UTC\n",
    stops=(
        "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
        "S1,One,0,0,0,\nS2,Two,0,0,0,ST2\nST2,Station,0,0,1,\n"
    ),
    routes="route_id,route_short_name,route_type\nA,A,3\nB,B,3\nC,C,3\n",
    trips=(
        "route_id,service_id,trip_id,direction_id\n"
        "A,S,A0,0\nA,S,A1,1\nB,S,B0,\nC,S,C0,\n"
    ),
    stop_times=(
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        "A0,08:00:00,08:00:00,S1,1\nA1,08:00:00,08:00:00,S2,1\n"
        "B0,08:00:00,08:00:00,S2,1\nC0,08:00:00,08:00:00,S1,1\n"
    ),
)
_CALL_ALERTS = _alerts(
    ("A-direction-1-at-S1", [{"route_id": "A", "direction_id": 1, "stop_id": "S1"}]),
    ("A-direction-1-at-S2", [{"route_id": "A", "direction_id": 1, "stop_id": "S2"}]),
    ("A-at-S2", [{"route_id": "A", "stop_id": "S2"}]),
    ("C-at-S2", [{"route_id": "C", "stop_id": "S2"}]),
    ("A", [{"route_id": "A"}]),
    ("S2", [{"stop_id": "S2"}]),
    ("B-at-ST2", [{"route_id": "B", "stop_id": "ST2"}]),
    ("C-at-ST2", [{"route_id": "C", "stop_id": "ST2"}]),
    ("B", [{"route_id": "B"}]),
    ("B-at-S1", [{"route_id": "B", "stop_id": "S1"}]),
)


@pytest.mark.parametrize(
    ("stop_ids", "route_ids", "expected"),
    [
        # A selector's route, direction and stop must meet in one call.
        pytest.param(
            ["S1", "S2"],
            None,
            ["A-direction-1-at-S2", "A-at-S2", "A", "S2", "B-at-ST2", "B"],
            id="each-call-on-its-own",
        ),
        # B has no call at S1: its route-wide alerts apply, not one at S1.
        pytest.param(["S1"], ["B"], ["B"], id="given-route-without-a-call"),
        # The board shows S2 though C never calls there.
        pytest.param(["S2"], ["C"], ["S2"], id="given-route-elsewhere"),
    ],
)
def test_an_alert_applies_only_to_a_call_the_board_shows(
    stop_ids: list[str], route_ids: list[str] | None, expected: list[str]
) -> None:
    async def body(handle: TransitFeedHandle) -> list[str]:
        alerts = await handle.get_alerts(stop_ids=stop_ids, route_ids=route_ids)
        return [alert.id for alert in alerts]

    assert _run_with(_CALLS_FEED, body, alerts=[_CALL_ALERTS]) == expected


def test_an_empty_stop_list_reads_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    async def body(handle: TransitFeedHandle) -> list[list[str]]:
        def unread(*_args: object, **_kwargs: object) -> object:
            raise AssertionError("the board's calls were read")

        monkeypatch.setattr(handle._index, "route_calls", unread)
        return [
            [a.id for a in await handle.get_alerts(stop_ids=stops, route_ids=routes)]
            for stops, routes in (([], None), ((), ["R1"]), ([], []))
        ]

    assert _run_with(_feed(), body, alerts=[ALERTS]) == [[], [], []]


# Realtime calls join the board as they join its rows. R2 is in the
# schedule but serves nothing; ST is a station; POP is defined only in
# realtime, under ST.
_RT_FEED = _feed(
    stops=(
        "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
        "ST,Station,0,0,1,\nS0,A,0,0,0,ST\nS1,B,0,0,0,\n"
    ),
    routes="route_id,route_short_name,route_type\nR,R,3\nR2,R2,0\n",
    trips="route_id,service_id,trip_id,trip_headsign,direction_id\nR,S,T,Down,0\n",
)
_RT_ALERTS = _alerts(
    ("R2-at-S1", [{"route_id": "R2", "stop_id": "S1"}]),
    ("R2-at-S0", [{"route_id": "R2", "stop_id": "S0"}]),
    ("R-at-POP", [{"route_id": "R", "stop_id": "POP"}]),
    ("station", [{"stop_id": "ST"}]),
    ("tram", [{"route_type": 0}]),
    ("R2-direction-1", [{"route_id": "R2", "direction_id": 1}]),
)


def _new_trip_on_r2() -> gtfs_realtime_pb2.FeedMessage:
    """An extra trip on R2, which the schedule never runs, calling at S1."""
    return _descriptor_message(
        {
            "trip_id": "N",
            "start_date": "20260730",
            "route_id": "R2",
            "direction_id": 1,
            "relationship": gtfs_realtime_pb2.TripDescriptor.NEW,
            "calls": [("S1", _EIGHT + timedelta(minutes=20), None, False)],
        }
    )


def _detour_through_pop() -> gtfs_realtime_pb2.FeedMessage:
    """T's call at S1 replaced by POP, a stop only realtime defines."""
    updates = _descriptor_message({"trip_id": "T", "start_date": "20260730"})
    stop = updates.entity.add()
    stop.id = "pop"
    stop.stop.stop_id = "POP"
    stop.stop.parent_station = "ST"
    detour = updates.entity.add()
    detour.id = "detour"
    modification = detour.trip_modifications.modifications.add()
    modification.start_stop_selector.stop_sequence = 2
    modification.end_stop_selector.stop_sequence = 2
    replacement = modification.replacement_stops.add()
    replacement.stop_id = "POP"
    replacement.travel_time_to_stop = 600
    detour.trip_modifications.selected_trips.add().trip_ids.append("T")
    detour.trip_modifications.service_dates.append("20260730")
    return updates


def _board_and_rows(
    stop_ids: list[str], route_ids: list[str] | None = None
) -> Callable[[TransitFeedHandle], Awaitable[tuple[set[str], set[str]]]]:
    """The board's alert ids, and every alert id its rows carry."""

    async def body(handle: TransitFeedHandle) -> tuple[set[str], set[str]]:
        board = await handle.get_alerts(stop_ids=stop_ids, route_ids=route_ids)
        start = _EIGHT - timedelta(minutes=30)
        [rows] = await handle.get_arrivals(
            [ArrivalsQuery(stop_ids, route_ids=route_ids, limit=None)],
            start=start,
            end=start + timedelta(hours=2),
            with_alerts=True,
        )
        assert rows
        return {a.id for a in board}, {a.id for row in rows for a in row.alerts}

    return body


@pytest.mark.parametrize("route_ids", [None, ["R2"]])
def test_an_extra_trip_s_route_at_its_stop_reaches_the_board(
    route_ids: list[str] | None,
) -> None:
    board, rows = _run_with(
        _RT_FEED,
        _board_and_rows(["S1"], route_ids),
        alerts=[_RT_ALERTS],
        trip_updates=[_new_trip_on_r2()],
    )
    assert {"R2-at-S1", "tram", "R2-direction-1"} <= rows
    assert rows <= board
    assert "R2-at-S0" not in board  # N never calls at S0


def test_an_extra_trip_on_a_route_the_board_leaves_out_stays_off_it() -> None:
    async def body(handle: TransitFeedHandle) -> set[str]:
        alerts = await handle.get_alerts(stop_ids=["S1"], route_ids=["R"])
        return {a.id for a in alerts}

    board = _run_with(
        _RT_FEED, body, alerts=[_RT_ALERTS], trip_updates=[_new_trip_on_r2()]
    )
    assert not board & {"R2-at-S1", "tram", "R2-direction-1"}


def test_a_detour_s_realtime_stop_brings_its_route_and_station_to_the_board() -> None:
    board, rows = _run_with(
        _RT_FEED,
        _board_and_rows(["POP"]),
        alerts=[_RT_ALERTS],
        trip_updates=[_detour_through_pop()],
    )
    assert rows == {"R-at-POP", "station"}
    assert rows <= board


def test_a_route_only_board_takes_an_extra_trip_s_route() -> None:
    async def body(handle: TransitFeedHandle) -> list[str]:
        return [a.id for a in await handle.get_alerts(route_ids=["R2"])]

    # No place shown: R2's route-wide alerts, and now its extra trip's
    # direction.
    assert _run_with(
        _RT_FEED, body, alerts=[_RT_ALERTS], trip_updates=[_new_trip_on_r2()]
    ) == ["tram", "R2-direction-1"]
    assert _run_with(_RT_FEED, body, alerts=[_RT_ALERTS]) == ["tram"]


def test_without_trip_updates_the_board_is_the_schedule_s() -> None:
    async def body(handle: TransitFeedHandle) -> list[str]:
        return [a.id for a in await handle.get_alerts(stop_ids=["S1", "POP"])]

    assert _run_with(_RT_FEED, body, alerts=[_RT_ALERTS]) == []


@pytest.mark.parametrize("skip", [True, False])
async def test_a_failing_trip_updates_source_is_handled_as_a_query_handles_it(
    mock_api: MockApi, skip: bool
) -> None:
    tu_path = "/direct/rt/trip_updates"
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[mock_api.url(tu_path)],
            service_alerts_urls=[mock_api.url(SA_PATH)],
            skip_failed_realtime=skip,
        )
        try:
            mock_api.get(tu_path, status=500)
            mock_api.get(SA_PATH, body=ALERTS.SerializeToString(), content_type=PB)
            if not skip:
                with pytest.raises(SourceConnectionError):
                    await handle.get_alerts(stop_ids=["S1"])
            else:
                alerts = await handle.get_alerts(stop_ids=["S1"])
                # The schedule's board alone.
                assert [alert.id for alert in alerts] == [
                    "stop-S1",
                    "route-R2",
                    "agency-A1",
                    "type-3",
                ]
            error = handle.realtime_errors[EntityType.TRIP_UPDATES]
            assert isinstance(error, SourceConnectionError)
        finally:
            handle.close()
