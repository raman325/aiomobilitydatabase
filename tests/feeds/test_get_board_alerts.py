"""get_board_alerts([AlertsQuery...]): every board's alerts from one fetch."""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest

from aiomobilitydatabase.feeds import (
    AlertsQuery,
    MobilityFeedsClient,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import TRIP_UPDATES_T1_DELAYED, build_gtfs_zip_bytes
from tests.feeds.test_board_alerts import ALERTS, ALL_IDS, PB, SA_PATH, STATIC_PATH
from tests.feeds.test_gtfs_rt_with_alerts import _alerts
from tests.mock_server import MockApi

TU_PATH = "/direct/rt/trip-updates"

# Boards over the shared fixture (see test_board_alerts), with the alerts
# get_alerts gives each.
BOARDS: list[tuple[AlertsQuery, list[str]]] = [
    (AlertsQuery(["S1"]), ["stop-S1", "route-R2", "agency-A1", "type-3"]),
    (AlertsQuery(["S2"], ["R1"]), ["stop-S2", "R1-at-S2", "agency-A1", "type-3"]),
    (AlertsQuery(["S3"]), ["station-ST1", "agency-A1"]),
    (AlertsQuery(route_ids=["R2"]), ["route-R2", "agency-A1", "type-3"]),
    (AlertsQuery(route_ids=["NOPE"]), ["agency-A1"]),
    (AlertsQuery(), ALL_IDS),
    (AlertsQuery([]), []),
    (AlertsQuery(["S1"], []), []),
    (AlertsQuery(route_ids=[]), []),
]


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[mock_api.url(TU_PATH)],
            service_alerts_urls=[mock_api.url(SA_PATH)],
        )
        try:
            yield opened
        finally:
            opened.close()


def _serve(mock_api: MockApi) -> None:
    mock_api.get(SA_PATH, body=ALERTS.SerializeToString(), content_type=PB)
    mock_api.get(TU_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)


def _fetches(mock_api: MockApi, path: str, since: int) -> int:
    return sum(1 for request in mock_api.requests[since:] if request.path == path)


def test_a_query_copies_its_filters_and_refuses_a_bare_string() -> None:
    stops, routes = ["S1"], ["R1"]
    query = AlertsQuery(stops, routes)
    stops.append("S2")
    routes.append("R2")
    assert (query.stop_ids, query.route_ids) == (("S1",), ("R1",))
    assert (AlertsQuery().stop_ids, AlertsQuery().route_ids) == (None, None)
    with pytest.raises(
        TypeError, match=r"^stop_ids must be a sequence of ids, not a str$"
    ):
        AlertsQuery("S1")  # type: ignore[arg-type]
    with pytest.raises(
        TypeError, match=r"^route_ids must be a sequence of ids, not a str$"
    ):
        AlertsQuery(route_ids="R1")  # type: ignore[arg-type]
    with pytest.raises(AttributeError):
        query.stop_ids = ()  # type: ignore[misc]


async def test_each_board_s_alerts_in_order_from_one_fetch(
    mock_api: MockApi, handle: TransitFeedHandle
) -> None:
    _serve(mock_api)
    sent = len(mock_api.requests)
    answers = await handle.get_board_alerts([query for query, _ in BOARDS])
    assert [[alert.id for alert in alerts] for alerts in answers] == [
        expected for _, expected in BOARDS
    ]
    assert _fetches(mock_api, SA_PATH, sent) == 1
    assert _fetches(mock_api, TU_PATH, sent) == 1


async def test_each_board_is_what_get_alerts_gives(
    mock_api: MockApi, handle: TransitFeedHandle
) -> None:
    _serve(mock_api)
    answers = await handle.get_board_alerts([query for query, _ in BOARDS])
    for (query, _), alerts in zip(BOARDS, answers, strict=True):
        _serve(mock_api)
        assert alerts == await handle.get_alerts(
            stop_ids=query.stop_ids, route_ids=query.route_ids
        )


async def test_repeated_boards_each_get_their_own_list(
    mock_api: MockApi, handle: TransitFeedHandle
) -> None:
    _serve(mock_api)
    first, second = await handle.get_board_alerts(
        [AlertsQuery(["S1"]), AlertsQuery(["S1", "S1"])]
    )
    assert first == second
    assert first is not second


async def test_feed_wide_boards_fetch_no_trip_updates(
    mock_api: MockApi, handle: TransitFeedHandle
) -> None:
    _serve(mock_api)
    sent = len(mock_api.requests)
    answers = await handle.get_board_alerts([AlertsQuery(), AlertsQuery()])
    assert [[alert.id for alert in alerts] for alerts in answers] == [
        ALL_IDS,
        ALL_IDS,
    ]
    assert _fetches(mock_api, SA_PATH, sent) == 1
    assert _fetches(mock_api, TU_PATH, sent) == 0


@pytest.mark.parametrize(
    "queries",
    [
        pytest.param([], id="no-board"),
        pytest.param(
            [AlertsQuery([]), AlertsQuery(route_ids=[]), AlertsQuery([], [])],
            id="empty-boards",
        ),
    ],
)
async def test_nothing_asked_for_sends_nothing(
    mock_api: MockApi, handle: TransitFeedHandle, queries: list[AlertsQuery]
) -> None:
    sent = len(mock_api.requests)
    assert await handle.get_board_alerts(queries) == [[] for _ in queries]
    assert len(mock_api.requests) == sent


async def test_without_an_alerts_layer_nothing_is_read(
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
            assert await handle.get_board_alerts(
                [AlertsQuery(["S1"]), AlertsQuery()]
            ) == [[], []]
        finally:
            handle.close()


async def test_a_board_held_no_alert_builds_no_scope(
    mock_api: MockApi, handle: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unbuilt(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("the board's scope was built")

    monkeypatch.setattr(handle, "_board_scopes", unbuilt)
    mock_api.get(SA_PATH, body=_alerts().SerializeToString(), content_type=PB)
    sent = len(mock_api.requests)
    assert await handle.get_board_alerts([AlertsQuery(["S1"])]) == [[]]
    assert _fetches(mock_api, TU_PATH, sent) == 0


async def test_every_board_is_read_under_one_guard_with_one_overlay(
    mock_api: MockApi, handle: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One dataset for the batch: a single reader guard and realtime overlay,
    the overlay reading every board's stops (a stop-less board: every stop)."""
    readers: list[object] = []
    overlays: list[object] = []
    reader, overlay = handle._guard.reader, handle._realtime_overlay

    def counted_reader() -> object:
        readers.append(None)
        return reader()

    async def counted_overlay(*args: object, **kwargs: object) -> object:
        overlays.append(kwargs["wanted_stops"])
        return await overlay(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(handle._guard, "reader", counted_reader)
    monkeypatch.setattr(handle, "_realtime_overlay", counted_overlay)
    _serve(mock_api)
    await handle.get_board_alerts([AlertsQuery(["S1"]), AlertsQuery(["S2", "S3"])])
    assert (len(readers), overlays) == (1, [{"S1", "S2", "S3"}])
    _serve(mock_api)
    readers.clear()
    overlays.clear()
    await handle.get_board_alerts([AlertsQuery(["S1"]), AlertsQuery(route_ids=["R1"])])
    assert (len(readers), overlays) == (1, [None])
