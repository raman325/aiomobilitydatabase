"""get_alerts(stop_ids=, route_ids=): the alerts a board shows."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import timedelta

import pytest
from google.transit import gtfs_realtime_pb2
from hypothesis import given, settings
from hypothesis import strategies as st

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

        handle._board_scopes = unbuilt  # type: ignore[method-assign]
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


@pytest.mark.parametrize("skip", [True, False])
async def test_with_no_alert_held_trip_updates_are_not_fetched(
    mock_api: MockApi, skip: bool
) -> None:
    """Alerts come first: with none held the board is ``[]`` whatever
    TripUpdates hold, so a failing TripUpdates source costs no request and
    raises nothing -- its layer stays as it was, a layer changing only on
    calls that use it."""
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
            mock_api.get(SA_PATH, body=_alerts().SerializeToString(), content_type=PB)
            assert await handle.get_alerts(stop_ids=["S1"]) == []
            assert not any(request.path == tu_path for request in mock_api.requests)
            assert handle.realtime_errors[EntityType.TRIP_UPDATES] is None
            assert handle.realtime_errors[EntityType.SERVICE_ALERTS] is None
        finally:
            handle.close()


async def test_a_bundled_feed_is_fetched_once_alerts_first(mock_api: MockApi) -> None:
    """One URL serving both layers: one request for the board, alerts and
    TripUpdates read from it."""
    bundled = "/direct/rt/all"
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[mock_api.url(bundled)],
            service_alerts_urls=[mock_api.url(bundled)],
        )
        try:
            mock_api.get(bundled, body=ALERTS.SerializeToString(), content_type=PB)
            alerts = await handle.get_alerts(stop_ids=["S1"])
            assert [alert.id for alert in alerts] == [
                "stop-S1",
                "route-R2",
                "agency-A1",
                "type-3",
            ]
            assert sum(request.path == bundled for request in mock_api.requests) == 1
        finally:
            handle.close()


# --- The board-alerts guarantee, randomized ----------------------------------
#
# get_alerts(stop_ids=q.stop_ids, route_ids=q.route_ids) holds every alert a
# row of get_arrivals([q], with_alerts=True) carries for its route,
# direction and stop -- for the same handle state, with realtime adding,
# replacing, duplicating, detouring and cancelling trips. The alerts name no
# trip (a trip selector never reaches a board), so every alert a row
# carries is one of those. One agency, A, so agency alerts apply through it.
_GUARANTEE_FEED = _feed(
    stops=(
        "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
        "ST,Station,0,0,1,\nS0,A,0,0,0,ST\nS1,B,0,0,0,\nS2,C,0,0,0,\n"
        "S3,D,0,0,0,\n"
    ),
    routes="route_id,route_short_name,route_type\nR,R,3\nR2,R2,0\nQ,Q,3\n",
    trips=(
        "route_id,service_id,trip_id,trip_headsign,direction_id\n"
        "R,S,T,Out,0\nR,S,U,Back,1\nR,S,X,Out,0\nQ,S,V,Up,0\n"
    ),
    stop_times=(
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
        "T,08:00:00,08:00:00,S0,1\nT,08:10:00,08:10:00,S1,2\n"
        "T,08:20:00,08:20:00,S2,3\n"
        "U,08:05:00,08:05:00,S2,1\nU,08:15:00,08:15:00,S1,2\n"
        "X,09:00:00,09:00:00,S0,1\nX,09:10:00,09:10:00,S1,2\n"
        "X,09:20:00,09:20:00,S2,3\n"
        "V,08:30:00,08:30:00,S1,1\nV,08:40:00,08:40:00,S3,2\n"
    ),
)
_DESCRIPTOR = gtfs_realtime_pb2.TripDescriptor
# Each a TripUpdate _descriptor_message builds, but "detour": X's call at S1
# rebuilt through POP, a stop only realtime defines, under ST.
_GUARANTEE_UPDATES: dict[str, dict[str, object]] = {
    "new": {
        "trip_id": "N",
        "route_id": "R2",
        "direction_id": 1,
        "start_date": "20260730",
        "relationship": _DESCRIPTOR.NEW,
        "calls": [
            ("S1", None, _EIGHT + timedelta(minutes=20), False),
            ("S3", _EIGHT + timedelta(minutes=30), None, False),
        ],
    },
    "added": {
        "trip_id": "AD",
        "route_id": "Q",
        "direction_id": 1,
        "start_date": "20260730",
        "relationship": _DESCRIPTOR.ADDED,
        "calls": [("S2", None, _EIGHT + timedelta(minutes=45), False)],
    },
    "replacement": {
        "trip_id": "U",
        "start_date": "20260730",
        "relationship": _DESCRIPTOR.REPLACEMENT,
        "calls": [
            ("S2", None, _EIGHT + timedelta(minutes=5), False),
            ("S0", _EIGHT + timedelta(minutes=25), None, False),
        ],
    },
    "duplicated": {
        "trip_id": "T",
        "relationship": _DESCRIPTOR.DUPLICATED,
        "copy": ("T-2", "20260730", "09:30:00"),
    },
    "canceled": {
        "trip_id": "V",
        "start_date": "20260730",
        "relationship": _DESCRIPTOR.CANCELED,
    },
}
_GUARANTEE_REALTIME = [*_GUARANTEE_UPDATES, "detour"]
_GUARANTEE_STOPS = ["S0", "S1", "S2", "S3", "ST", "POP"]
_GUARANTEE_ROUTES = ["R", "R2", "Q"]
_GUARANTEE_START = _EIGHT - timedelta(minutes=30)


def _guarantee_updates(included: set[str]) -> list[gtfs_realtime_pb2.FeedMessage]:
    """One TripUpdates message with the realtime pieces ``included``, dated
    by its header (the board and its alerts resolve references alike)."""
    if not included:
        return []
    message = _descriptor_message(
        *(fields for name, fields in _GUARANTEE_UPDATES.items() if name in included),
        timestamp=_EIGHT - timedelta(minutes=15),
    )
    if "detour" in included:
        stop = message.entity.add()
        stop.id = "pop"
        stop.stop.stop_id = "POP"
        stop.stop.parent_station = "ST"
        detour = message.entity.add()
        detour.id = "detour"
        modification = detour.trip_modifications.modifications.add()
        modification.start_stop_selector.stop_sequence = 2
        modification.end_stop_selector.stop_sequence = 2
        replacement = modification.replacement_stops.add()
        replacement.stop_id = "POP"
        replacement.travel_time_to_stop = 600
        detour.trip_modifications.selected_trips.add().trip_ids.append("X")
        detour.trip_modifications.service_dates.append("20260730")
    return [message]


@st.composite
def _place_selector(draw: st.DrawFn) -> dict[str, object]:
    """An informed entity naming no trip: any of stop, route (with or without
    a direction), agency and route type."""
    selector: dict[str, object] = {}
    if draw(st.booleans()):
        selector["stop_id"] = draw(st.sampled_from([*_GUARANTEE_STOPS, "NOPE"]))
    if draw(st.booleans()):
        selector["route_id"] = draw(st.sampled_from([*_GUARANTEE_ROUTES, "NOPE"]))
        if draw(st.booleans()):
            selector["direction_id"] = draw(st.sampled_from([0, 1]))
    if draw(st.booleans()):
        selector["agency_id"] = draw(st.sampled_from(["A", "B9"]))
    if draw(st.booleans()):
        selector["route_type"] = draw(st.sampled_from([0, 3]))
    if not selector:
        selector["agency_id"] = "A"  # an alert names something
    return selector


def _board_against_rows(
    query: ArrivalsQuery,
) -> Callable[
    [TransitFeedHandle], Awaitable[tuple[set[str], list[set[str]], set[str]]]
]:
    """The board's alert ids, each row's alert ids, and the rows' trip ids."""

    async def body(
        handle: TransitFeedHandle,
    ) -> tuple[set[str], list[set[str]], set[str]]:
        board = await handle.get_alerts(
            stop_ids=query.stop_ids, route_ids=query.route_ids
        )
        [rows] = await handle.get_arrivals(
            [query],
            start=_GUARANTEE_START,
            end=_GUARANTEE_START + timedelta(hours=3),
            with_alerts=True,
        )
        return (
            {alert.id for alert in board},
            [{alert.id for alert in row.alerts} for row in rows],
            {row.trip_id for row in rows if row.trip_id},
        )

    return body


# Selectors that only a realtime stop's parent, or a call's station, brings
# to a board: drawn as often as any other, rather than left to chance.
_FOCUSED_SELECTOR = st.sampled_from(
    [{"stop_id": "ST"}, {"route_id": "R", "stop_id": "ST"}, {"stop_id": "POP"}]
)
# Every realtime piece (and every stop) as often as a drawn subset of them,
# and many alerts: an alert only one realtime call brings to the board is
# then often drawn.
_GUARANTEE_DRAWS: dict[str, st.SearchStrategy[object]] = {
    "included": st.just(set(_GUARANTEE_REALTIME))
    | st.sets(st.sampled_from(_GUARANTEE_REALTIME)),
    "selectors": st.lists(
        st.lists(_place_selector() | _FOCUSED_SELECTOR, min_size=1, max_size=2),
        min_size=1,
        max_size=12,
    ),
    # Every stop, a few focused boards (the detour's realtime stop alone, a
    # station's stop, two plain stops), or any few.
    "stop_ids": st.just(list(_GUARANTEE_STOPS))
    | st.sampled_from([["POP"], ["S0"], ["S1", "S3"]])
    | st.lists(st.sampled_from([*_GUARANTEE_STOPS, "NOPE"]), max_size=3, unique=True),
    "route_ids": st.none()
    | st.lists(st.sampled_from([*_GUARANTEE_ROUTES, "NOPE"]), max_size=2, unique=True),
}


@settings(max_examples=100, deadline=None)
@given(**_GUARANTEE_DRAWS)
def test_board_alerts_hold_every_alert_its_rows_carry(
    included: set[str],
    selectors: list[list[dict[str, object]]],
    stop_ids: list[str],
    route_ids: list[str] | None,
) -> None:
    query = ArrivalsQuery(stop_ids, route_ids=route_ids, limit=None)
    alerts = _alerts(*((f"a{n}", chosen) for n, chosen in enumerate(selectors)))
    board, rows, _trips = _run_with(
        _GUARANTEE_FEED,
        _board_against_rows(query),
        alerts=[alerts],
        trip_updates=_guarantee_updates(included),
    )
    for carried in rows:
        assert carried <= board


_GUARANTEE_SELECTORS: list[list[dict[str, object]]] = [
    [{"stop_id": "POP"}],  # a0
    [{"stop_id": "ST"}],  # a1
    [{"route_id": "R2", "direction_id": 1}],  # a2
    [{"route_id": "Q", "stop_id": "S2"}],  # a3
    [{"route_id": "R", "direction_id": 1, "stop_id": "S0"}],  # a4
    [{"agency_id": "A"}],  # a5
    [{"route_type": 0}],  # a6
    # A route and a station together: at a call of the route at one of the
    # station's stops -- POP's through the parent realtime gives it.
    [{"route_id": "R", "stop_id": "ST"}],  # a7
]


@pytest.mark.parametrize(
    ("stop_ids", "route_ids", "carried"),
    [
        pytest.param(_GUARANTEE_STOPS, None, set(range(8)), id="every-stop"),
        # The detour's realtime stop, and its station through it.
        pytest.param(["POP"], None, {0, 1, 5, 7}, id="detour-stop"),
        pytest.param(["POP"], ["R"], {0, 1, 5, 7}, id="detour-stop-on-its-route"),
        pytest.param(["S1"], ["R2"], {2, 5, 6}, id="new-trip"),
        pytest.param(["S2"], ["Q"], {3, 5}, id="added-trip"),
        pytest.param(["S0"], ["R"], {1, 4, 5, 7}, id="replacement"),
    ],
)
def test_the_randomized_guarantee_s_fixtures_reach_the_board(
    stop_ids: list[str], route_ids: list[str] | None, carried: set[int]
) -> None:
    """Non-vacuity for the property above: with every realtime piece, its
    rows carry alerts only a realtime call brings, and the board holds
    them."""
    alerts = _alerts(
        *((f"a{n}", chosen) for n, chosen in enumerate(_GUARANTEE_SELECTORS))
    )
    board, rows, trips = _run_with(
        _GUARANTEE_FEED,
        _board_against_rows(ArrivalsQuery(stop_ids, route_ids=route_ids, limit=None)),
        alerts=[alerts],
        trip_updates=_guarantee_updates(set(_GUARANTEE_REALTIME)),
    )
    if route_ids is None and stop_ids == _GUARANTEE_STOPS:
        # NEW, ADDED, the replacement, the copy, the detoured run, the
        # cancelled one.
        assert {"N", "AD", "U", "T-2", "X", "V"} <= trips
    assert set().union(*rows) == {f"a{n}" for n in carried}
    for row in rows:
        assert row <= board
