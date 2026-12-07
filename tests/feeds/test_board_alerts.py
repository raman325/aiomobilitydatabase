"""get_alerts(stop_ids=, route_ids=): the alerts a board shows."""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest

from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import build_gtfs_zip_bytes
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
        # An empty stop list is a board with no stop: it shows no place
        # (it never hides its routes' alerts) and no route calls there.
        pytest.param([], ["R2"], ["route-R2", "agency-A1", "type-3"], id="no-stops"),
        pytest.param([], None, ["agency-A1"], id="empty-stop-list"),
        # An empty route list narrows nothing, as in ArrivalsQuery.
        pytest.param(
            ["S1"],
            [],
            ["stop-S1", "route-R2", "agency-A1", "type-3"],
            id="empty-route-list-at-a-stop",
        ),
        pytest.param(None, [], ALL_IDS, id="empty-route-list"),
        pytest.param([], [], ["agency-A1"], id="empty-lists"),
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
