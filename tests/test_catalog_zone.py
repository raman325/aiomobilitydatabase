"""get_gtfs_feeds_in / get_gbfs_feeds_in on the catalog API client."""

from __future__ import annotations

import copy
import math
from collections.abc import Callable
from typing import Any

import pytest
from aiohttp import web

from aiomobilitydatabase import client as client_module
from aiomobilitydatabase.client import MobilityDatabaseClient
from aiomobilitydatabase.exceptions import (
    MobilityDatabaseApiError,
    MobilityDatabaseAuthenticationError,
    MobilityDatabaseConnectionError,
    MobilityDatabaseRateLimitError,
)
from aiomobilitydatabase.feeds import Circle
from aiomobilitydatabase.feeds._bounds import Box, matches
from aiomobilitydatabase.models import BoundingBox, BoundingFilterMethod

from tests.fixtures import GBFS_FEED, GTFS_FEED, TOKEN_RESPONSE
from tests.mock_server import MockApi

GTFS_PATH = "/v1/gtfs_feeds"
GBFS_PATH = "/v1/gbfs_feeds"
PARTIALLY = BoundingFilterMethod.PARTIALLY_ENCLOSED
COMPLETELY = BoundingFilterMethod.COMPLETELY_ENCLOSED


def _box(south: float, north: float, west: float, east: float) -> dict[str, float]:
    return {
        "minimum_latitude": south,
        "maximum_latitude": north,
        "minimum_longitude": west,
        "maximum_longitude": east,
    }


def gtfs(feed_id: str | None, box: dict[str, float] | None) -> dict[str, Any]:
    feed = copy.deepcopy(GTFS_FEED)
    feed["id"] = feed_id
    feed["bounding_box"] = box
    return feed


def gbfs(feed_id: str, box: dict[str, float] | None) -> dict[str, Any]:
    feed = copy.deepcopy(GBFS_FEED)
    feed["id"] = feed_id
    feed["bounding_box"] = box
    return feed


def _as_box(box: dict[str, float]) -> Box:
    return Box(
        box["minimum_latitude"],
        box["maximum_latitude"],
        box["minimum_longitude"],
        box["maximum_longitude"],
    )


def serve_gtfs(
    api: MockApi,
    feeds: list[dict[str, Any]],
    *,
    always: list[dict[str, Any]] | None = None,
    answers: int = 40,
) -> None:
    """Answer the GTFS list as the API filters: PostGIS on the feeds' boxes.

    ``always`` are returned by every query (a feed matched by a past
    dataset's box, as the API's filter does), then the page is sliced.
    """

    async def respond(request: web.Request) -> web.Response:
        query = request.query
        south, north = map(float, query["dataset_latitudes"].split(","))
        west, east = map(float, query["dataset_longitudes"].split(","))
        method = BoundingFilterMethod(query["bounding_filter_method"])
        asked = Box(south, north, west, east)
        found = [
            feed
            for feed in feeds
            if feed["bounding_box"] is not None
            and matches(method, _as_box(feed["bounding_box"]), asked)
        ]
        found = [*(always or []), *found]
        offset, limit = int(query["offset"]), int(query["limit"])
        return web.json_response(found[offset : offset + limit])

    for _ in range(answers):
        api.get(GTFS_PATH, respond=respond)


def serve_gbfs(api: MockApi, pages: list[list[dict[str, Any]]]) -> None:
    """Answer the GBFS list page by page, in order, then with an empty page."""

    def answer(page: list[dict[str, Any]]) -> Any:
        async def respond(request: web.Request) -> web.Response:
            return web.json_response(page)

        return respond

    for page in [*pages, []]:
        api.get(GBFS_PATH, respond=answer(page))


def _token(api: MockApi) -> None:
    api.post("/v1/tokens", payload=TOKEN_RESPONSE)


def _sent(api: MockApi, path: str) -> list[dict[str, str]]:
    return [request.query for request in api.requests if request.path == path]


def _query(
    box: BoundingBox, method: BoundingFilterMethod, *, offset: int, limit: int = 2500
) -> dict[str, str]:
    return {
        "limit": str(limit),
        "offset": str(offset),
        "dataset_latitudes": f"{box.minimum_latitude!r},{box.maximum_latitude!r}",
        "dataset_longitudes": f"{box.minimum_longitude!r},{box.maximum_longitude!r}",
        "bounding_filter_method": method.value,
    }


def _outward(low: float, high: float) -> tuple[float, float]:
    return math.nextafter(low, -math.inf), math.nextafter(high, math.inf)


def _ranges_query(
    latitudes: tuple[float, float],
    longitudes: tuple[float, float],
    method: BoundingFilterMethod,
    *,
    offset: int,
    limit: int = 2500,
) -> dict[str, str]:
    return {
        "limit": str(limit),
        "offset": str(offset),
        "dataset_latitudes": f"{latitudes[0]!r},{latitudes[1]!r}",
        "dataset_longitudes": f"{longitudes[0]!r},{longitudes[1]!r}",
        "bounding_filter_method": method.value,
    }


def _plan(box: BoundingBox, *, offset: int = 0, limit: int = 2500) -> list[dict]:
    """The three queries asked for a box, in order: ``partially_enclosed``
    for it, then ``completely_enclosed`` for its latitudes around the globe
    and for its longitudes pole to pole, each band a float step wider."""
    latitudes = (box.minimum_latitude or 0.0, box.maximum_latitude or 0.0)
    longitudes = (box.minimum_longitude or 0.0, box.maximum_longitude or 0.0)
    return [
        _query(box, PARTIALLY, offset=offset, limit=limit),
        _ranges_query(
            _outward(*latitudes),
            _outward(-180.0, 180.0),
            COMPLETELY,
            offset=offset,
            limit=limit,
        ),
        _ranges_query(
            _outward(-90.0, 90.0),
            _outward(*longitudes),
            COMPLETELY,
            offset=offset,
            limit=limit,
        ),
    ]


def _ids(feeds: list[Any]) -> list[str | None]:
    return [feed.id for feed in feeds]


# -- GTFS --------------------------------------------------------------------------


async def test_the_three_queries_are_asked_for_the_circles_box(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    zone = Circle(0.0, 0.0, 10_000.0)
    (box,) = zone.bounding_boxes()
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs("mdb-1", _box(-1, 1, -1, 1)),  # holds the circle: partially only
            gtfs("mdb-2", _box(-0.01, 0.01, -0.01, 0.01)),  # inside: completely only
            gtfs("mdb-3", _box(-1, 1, 0.08, 1)),  # crosses the box's edge
            gtfs("mdb-4", _box(0.07, 0.2, 0.07, 0.2)),  # meets the box, not the circle
            gtfs("mdb-5", _box(2, 3, 2, 3)),  # far away
        ],
    )
    feeds = await client.get_gtfs_feeds_in(zone)
    assert _ids(feeds) == ["mdb-1", "mdb-2", "mdb-3"]
    assert _sent(mock_api, GTFS_PATH) == _plan(box)


async def test_a_box_of_zero_height_or_width_meeting_the_zone_is_found(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    """A box of zero height through the centre, reaching past the zone's
    box, passes neither ``partially_enclosed`` for that box (a segment has
    another dimension) nor ``completely_enclosed`` (it reaches past): the
    latitude band finds it. One of zero width, the longitude band; a point
    inside, either."""
    zone = Circle(0.0, 0.0, 10_000.0)
    (box,) = zone.bounding_boxes()
    asked = Box(
        box.minimum_latitude or 0.0,
        box.maximum_latitude or 0.0,
        box.minimum_longitude or 0.0,
        box.maximum_longitude or 0.0,
    )
    flat = _box(0, 0, -1, 1)
    assert not matches(PARTIALLY, _as_box(flat), asked)
    assert not matches(COMPLETELY, _as_box(flat), asked)
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs("flat", flat),
            gtfs("upright", _box(-1, 1, 0.05, 0.05)),  # 5.6 km
            gtfs("point", _box(0.01, 0.01, 0.01, 0.01)),  # 1.6 km
            gtfs("far", _box(1, 1, -1, 1)),  # flat, 111 km north
        ],
    )
    feeds = await client.get_gtfs_feeds_in(zone)
    assert _ids(feeds) == ["flat", "point", "upright"]


async def test_each_method_alone_misses_a_feed(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    """The holding box only passes partially_enclosed, the inner box only
    completely_enclosed: both are asked, or one is missed."""
    zone = Circle(0.0, 0.0, 10_000.0)
    (box,) = zone.bounding_boxes()
    holding = _as_box(_box(-1, 1, -1, 1))
    inner = _as_box(_box(-0.01, 0.01, -0.01, 0.01))
    asked = Box(
        box.minimum_latitude or 0.0,
        box.maximum_latitude or 0.0,
        box.minimum_longitude or 0.0,
        box.maximum_longitude or 0.0,
    )
    assert matches(PARTIALLY, holding, asked) and not matches(
        COMPLETELY, holding, asked
    )
    assert matches(COMPLETELY, inner, asked) and not matches(PARTIALLY, inner, asked)
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs("mdb-1", _box(-1, 1, -1, 1)),
            gtfs("mdb-2", _box(-0.01, 0.01, -0.01, 0.01)),
        ],
    )
    assert _ids(await client.get_gtfs_feeds_in(zone)) == ["mdb-1", "mdb-2"]


async def test_a_circle_across_the_antimeridian_asks_both_boxes(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    zone = Circle(0.0, 179.95, 20_000.0)
    west, east = zone.bounding_boxes()
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs("mdb-1", _box(-0.1, 0.1, 179.5, 179.9)),  # 5.6 km, west box
            gtfs("mdb-2", _box(-0.1, 0.1, -179.9, -179.8)),  # 16.7 km, east box
            gtfs("mdb-3", _box(-0.1, 0.1, -179.87, -179.6)),  # meets east box only
            # Stored the long way round: passes partially for both boxes.
            gtfs("mdb-4", _box(-1, 1, -179.99, 179.99)),
        ],
    )
    feeds = await client.get_gtfs_feeds_in(zone)
    assert _ids(feeds) == ["mdb-4", "mdb-1", "mdb-2"]
    # The two boxes share their latitudes, so their latitude band: asked once.
    west_partially, latitude_band, west_band = _plan(west)
    east_partially, same_band, east_band = _plan(east)
    assert same_band == latitude_band
    assert _sent(mock_api, GTFS_PATH) == [
        west_partially,
        latitude_band,
        west_band,
        east_partially,
        east_band,
    ]


async def test_a_circle_holding_a_pole_asks_every_longitude(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    zone = Circle(89.9, 0.0, 50_000.0)
    (box,) = zone.bounding_boxes()
    assert (box.minimum_longitude, box.maximum_longitude) == (-180.0, 180.0)
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs("mdb-1", _box(89.6, 89.7, 100, 110)),  # across the pole, 36.9 km
            gtfs("mdb-2", _box(89.5, 89.52, 170, 175)),  # in the box, 64 km
        ],
    )
    assert _ids(await client.get_gtfs_feeds_in(zone)) == ["mdb-1"]
    assert _sent(mock_api, GTFS_PATH) == _plan(box)


async def test_a_feed_found_twice_is_one_feed(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    """A box equal to the query's passes two of its queries."""
    zone = Circle(0.0, 0.0, 10_000.0)
    (box,) = zone.bounding_boxes()
    same = _box(
        box.minimum_latitude or 0.0,
        box.maximum_latitude or 0.0,
        box.minimum_longitude or 0.0,
        box.maximum_longitude or 0.0,
    )
    _token(mock_api)
    serve_gtfs(mock_api, [gtfs("mdb-1", same)])
    assert _ids(await client.get_gtfs_feeds_in(zone)) == ["mdb-1"]
    assert len(_sent(mock_api, GTFS_PATH)) == 3


async def test_a_feed_without_an_id_found_twice_is_one_feed(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    """Keyed by its value: the same feed is one, two different ones stay two."""
    zone = Circle(0.0, 179.95, 20_000.0)
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs(None, _box(-1, 1, -179.99, 179.99)),  # passes for both boxes
            gtfs(None, _box(-0.1, 0.1, 179.5, 179.9)),
        ],
    )
    feeds = await client.get_gtfs_feeds_in(zone)
    assert [feed.id for feed in feeds] == [None, None]
    assert [
        feed.bounding_box.minimum_longitude for feed in feeds if feed.bounding_box
    ] == [
        -179.99,
        179.5,
    ]


async def test_feeds_the_api_matched_otherwise_are_tested_exactly(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    """The API matches a feed on any of its datasets' boxes, past ones too:
    a feed with no box, or one far away, can come back. Neither is in."""
    zone = Circle(0.0, 0.0, 10_000.0)
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [gtfs("mdb-1", _box(-1, 1, -1, 1))],
        always=[
            gtfs("mdb-2", None),
            gtfs("mdb-3", {"minimum_latitude": -1, "maximum_latitude": 1}),
            gtfs("mdb-4", _box(5, 6, 5, 6)),
        ],
    )
    assert _ids(await client.get_gtfs_feeds_in(zone)) == ["mdb-1"]


async def test_every_page_is_read(
    mock_api: MockApi, client: MobilityDatabaseClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(client_module, "_GTFS_FEEDS_MAX_LIMIT", 2)
    zone = Circle(0.0, 0.0, 10_000.0)
    (box,) = zone.bounding_boxes()
    _token(mock_api)
    holding = [gtfs(f"mdb-{i}", _box(-1, 1, -1, 1)) for i in range(5)]
    inner = [gtfs(f"mdb-{i}", _box(-0.01, 0.01, -0.01, 0.01)) for i in range(5, 9)]
    serve_gtfs(mock_api, [*holding, *inner])
    feeds = await client.get_gtfs_feeds_in(zone)
    assert sorted(_ids(feeds)) == [f"mdb-{i}" for i in range(9)]
    # Up to a short page: the five holding feeds in 2 + 2 + 1; the four inner
    # ones, in each band, 2 + 2 + 0.
    pages = [_plan(box, offset=offset, limit=2) for offset in (0, 2, 4)]
    assert _sent(mock_api, GTFS_PATH) == [
        page[query] for query in range(3) for page in pages
    ]


async def test_the_gtfs_page_is_the_apis_largest(
    client: MobilityDatabaseClient,
) -> None:
    assert client_module._GTFS_FEEDS_MAX_LIMIT == 2500
    assert client_module._GBFS_FEEDS_MAX_LIMIT == 500


async def test_feeds_are_nearest_first_then_by_id(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    zone = Circle(0.0, 0.0, 100_000.0)
    _token(mock_api)
    serve_gtfs(
        mock_api,
        [
            gtfs("mdb-1", _box(-1, 1, 0.5, 1)),
            gtfs("mdb-9", _box(-1, 1, -1, -0.2)),
            gtfs("mdb-3", _box(-1, 1, 0.2, 1)),
            gtfs("mdb-2", _box(-1, 1, -1, 1)),
            gtfs("mdb-10", _box(-0.1, 0.1, -0.1, 0.1)),
        ],
    )
    feeds = await client.get_gtfs_feeds_in(zone)
    assert _ids(feeds) == ["mdb-10", "mdb-2", "mdb-3", "mdb-9", "mdb-1"]


@pytest.mark.parametrize("method", ["get_gtfs_feeds_in", "get_gbfs_feeds_in"])
async def test_a_circle_holding_no_point_asks_nothing(
    mock_api: MockApi, client: MobilityDatabaseClient, method: str
) -> None:
    assert await getattr(client, method)(Circle(0.0, 0.0, -1.0)) == []
    assert mock_api.requests == []


@pytest.mark.parametrize("method", ["get_gtfs_feeds_in", "get_gbfs_feeds_in"])
@pytest.mark.parametrize(
    "zone",
    [
        pytest.param((0.0, 0.0, 1000.0), id="tuple"),
        pytest.param(None, id="none"),
        pytest.param(BoundingBox(0, 1, 0, 1), id="bounding-box"),
    ],
)
async def test_a_zone_that_is_no_circle_is_refused(
    mock_api: MockApi, client: MobilityDatabaseClient, method: str, zone: Any
) -> None:
    with pytest.raises(TypeError, match=r"^zone must be Circle, not "):
        await getattr(client, method)(zone)
    assert mock_api.requests == []


# -- GBFS: the API has no bounding filter, so every system is read -----------------


def _gbfs_query(offset: int, limit: int = 500) -> dict[str, str]:
    return {"limit": str(limit), "offset": str(offset)}


async def test_gbfs_reads_every_system_and_tests_each_box(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    zone = Circle(0.0, 0.0, 10_000.0)
    _token(mock_api)
    serve_gbfs(
        mock_api,
        [
            [
                gbfs("gbfs-b", _box(-1, 1, 0.08, 1)),  # 8.9 km
                gbfs("gbfs-a", _box(-1, 1, -1, 1)),  # holds the circle
                gbfs("gbfs-c", _box(0.07, 0.2, 0.07, 0.2)),  # meets the box only
                gbfs("gbfs-d", None),
                gbfs("gbfs-e", _box(2, 3, 2, 3)),
            ]
        ],
    )
    assert _ids(await client.get_gbfs_feeds_in(zone)) == ["gbfs-a", "gbfs-b"]
    assert _sent(mock_api, GBFS_PATH) == [_gbfs_query(0), _gbfs_query(500)]


async def test_a_short_gbfs_page_is_not_the_last(
    mock_api: MockApi, client: MobilityDatabaseClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Upstream counts feeds per page as of mobility-feed-api v1.16.16; an
    older deployment applied ``limit`` to rows joined with each system's
    versions, so a page could hold fewer systems than asked with more to
    come. As a hedge, only an empty page ends the list, and a system split
    across two pages is one system."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 3)
    zone = Circle(0.0, 0.0, 10_000.0)
    _token(mock_api)
    serve_gbfs(
        mock_api,
        [
            [gbfs("gbfs-a", _box(-1, 1, -1, 1))],
            [gbfs("gbfs-a", _box(-1, 1, -1, 1)), gbfs("gbfs-b", _box(-1, 1, -1, 1))],
        ],
    )
    assert _ids(await client.get_gbfs_feeds_in(zone)) == ["gbfs-a", "gbfs-b"]
    assert _sent(mock_api, GBFS_PATH) == [
        _gbfs_query(0, 3),
        _gbfs_query(3, 3),
        _gbfs_query(6, 3),
    ]


async def test_gbfs_across_the_antimeridian_and_around_a_pole(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    _token(mock_api)
    systems = [
        gbfs("gbfs-1", _box(-0.1, 0.1, -179.9, -179.8)),
        gbfs("gbfs-2", _box(-0.1, 0.1, 179.5, 179.9)),
        gbfs("gbfs-3", _box(89.6, 89.7, 100, 110)),
        gbfs("gbfs-4", _box(89.5, 89.52, 170, 175)),
    ]
    serve_gbfs(mock_api, [systems])
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 179.95, 20_000.0))
    assert _ids(feeds) == ["gbfs-2", "gbfs-1"]
    serve_gbfs(mock_api, [systems])
    assert _ids(await client.get_gbfs_feeds_in(Circle(89.9, 0.0, 50_000.0))) == [
        "gbfs-3"
    ]


# -- Paging that goes wrong ----------------------------------------------------------


_PAGED: dict[str, tuple[str, str, Callable[..., dict[str, Any]]]] = {
    "GTFS": ("get_gtfs_feeds_in", GTFS_PATH, gtfs),
    "GBFS": ("get_gbfs_feeds_in", GBFS_PATH, gbfs),
}

# The offset of the one-feed request asking a server whether it honours
# ``offset`` (client._PROBE_OFFSET), sent at each page adding no row.
PROBE = "1000000000"

# The offsets read before a repeat raises: the first page, the repeat (adding
# no row), and the probe, which a server ignoring ``offset`` answers with feeds.
_REPEAT_OFFSETS = ["0", "2", PROBE]


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_a_server_ignoring_the_offset_is_an_error_not_a_loop(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """Each page the same full one: the page adding nothing asks the server
    one feed far past any catalog's end, and its feeds there show it
    ignores ``offset`` -- reading on would only repeat it, so the paging
    stops with an error."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    page = [make("feed-1", _box(-1, 1, -1, 1)), make("feed-2", _box(-1, 1, -1, 1))]
    for _ in range(5):
        mock_api.get(path, payload=page)
    with pytest.raises(
        MobilityDatabaseConnectionError,
        match=rf"^API repeated a page of {kind} feeds$",
    ):
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, path)] == _REPEAT_OFFSETS


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_a_repeated_page_without_ids_is_an_error_too(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """Feeds without an id show no progress: the server is asked at once,
    and its repeat is caught."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    page = [make("feed-1", _box(-1, 1, -1, 1)), make("feed-2", _box(-1, 1, -1, 1))]
    for feed in page:
        feed.pop("id")
    for _ in range(5):
        mock_api.get(path, payload=page)
    with pytest.raises(
        MobilityDatabaseConnectionError,
        match=rf"^API repeated a page of {kind} feeds$",
    ):
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, path)] == _IDLESS_OFFSETS


# The offsets read before a page of feeds without ids raises: nothing in it
# shows progress, so the first page already asks the server.
_IDLESS_OFFSETS = ["0", PROBE]


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_a_repeat_without_ids_whose_values_change_is_an_error_too(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """Feeds without an id can't be told apart from new ones once a field
    changes (a ``created_at``, a dataset's ``downloaded_at``), or their
    lists come in another order: a server ignoring ``offset`` that repeats
    them so is an error, not a loop."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    for turn in range(5):
        page = [make("feed-1", _box(-1, 1, -1, 1)), make("feed-2", _box(-1, 1, -1, 1))]
        for feed in page:
            feed.pop("id")
            feed["created_at"] = f"2026-01-0{turn + 1}T00:00:00Z"
            feed["locations"] = [
                *feed["locations"],
                {"country_code": "CA", "country": "Canada"},
            ][:: 1 if turn % 2 == 0 else -1]
            if kind == "GTFS":
                stamp = f"2026-02-0{turn + 1}T00:00:00Z"
                feed["latest_dataset"]["downloaded_at"] = stamp
        mock_api.get(path, payload=page)
    with pytest.raises(
        MobilityDatabaseConnectionError,
        match=rf"^API repeated a page of {kind} feeds$",
    ):
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, path)] == _IDLESS_OFFSETS


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_a_page_adding_a_feed_with_an_id_is_progress_beside_id_less_ones(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """Only a feed with an id shows a page is new; feeds without one ride
    along and are kept."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    loose = make("loose", box)
    loose.pop("id")
    loose["provider"] = "No id"
    mock_api.get(path, payload=[make("feed-1", box), loose])
    mock_api.get(path, payload=[make("feed-2", box), loose])
    mock_api.get(path, payload=[] if kind == "GBFS" else [make("feed-3", box)])
    if kind == "GTFS":
        for _ in range(3):  # the completely-enclosed pass reads nothing
            mock_api.get(path, payload=[])
    feeds = await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert {feed.id for feed in feeds} >= {"feed-1", "feed-2", None}
    assert PROBE not in [q["offset"] for q in _sent(mock_api, path)]


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_feeds_without_ids_from_a_server_honouring_offset_are_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """A full page of feeds without ids shows no progress, so the server is
    asked one feed far past the end, at each such page: answering none, it
    honours ``offset``, and every page is read."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    loose = []
    for name in ("one", "two", "three", "four", "five"):
        feed = make("x", box)
        feed.pop("id")
        feed["provider"] = name
        loose.append(feed)
    pages = [loose[:2], [], loose[2:4], [], loose[4:]]  # each []: a probe
    if kind == "GBFS":
        pages += [[], []]  # the probe after the last page, then the end
    for page in pages:
        mock_api.get(path, payload=page)
    if kind == "GTFS":
        for _ in range(2):  # the two completely-enclosed bands
            mock_api.get(path, payload=[])
    feeds = await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert sorted(feed.provider or "" for feed in feeds) == sorted(
        ["one", "two", "three", "four", "five"]
    )
    sent = _sent(mock_api, path)
    expected = ["0", PROBE, "2", PROBE, "4"] + (
        [PROBE, "6"] if kind == "GBFS" else ["0", "0"]
    )
    assert [q["offset"] for q in sent] == expected
    assert sent[1]["limit"] == "1"
    if kind == "GTFS":
        # The probe asks the run's own query, one feed far past its end.
        assert {k: v for k, v in sent[1].items() if k not in ("limit", "offset")} == {
            k: v for k, v in sent[0].items() if k not in ("limit", "offset")
        }


async def test_a_page_shifted_back_by_a_new_feed_is_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Feeds added to the catalog between two requests shift the next GTFS
    page back over feeds already read: a full page adding none asks the
    server, which honours ``offset``, so the paging reads on to the end."""
    monkeypatch.setattr(client_module, "_GTFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    a, b, c = (gtfs(f"gtfs-{name}", box) for name in "abc")
    for page in ([a, b], [a, b], [], [c], [], []):  # the third: the probe
        mock_api.get(GTFS_PATH, payload=page)
    feeds = await client.get_gtfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert sorted(_ids(feeds)) == ["gtfs-a", "gtfs-b", "gtfs-c"]
    assert [q["offset"] for q in _sent(mock_api, GTFS_PATH)] == [
        "0",
        "2",
        PROBE,
        "4",
        "0",
        "0",
    ]


async def test_a_split_tail_then_systems_without_ids_are_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A split system's tail page, then a page of systems without ids: the
    server is asked at each, and the rest is read."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    a, b, c = (gbfs(f"gbfs-{name}", box) for name in "abc")
    loose = []
    for name in ("one", "two"):
        feed = gbfs("x", box)
        feed.pop("id")
        feed["provider"] = name
        loose.append(feed)
    for page in ([a, b], [b], [], loose, [], [c], []):  # each []: a probe
        mock_api.get(GBFS_PATH, payload=page)
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert sorted(feed.id or feed.provider or "" for feed in feeds) == [
        "gbfs-a",
        "gbfs-b",
        "gbfs-c",
        "one",
        "two",
    ]
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == [
        "0",
        "2",
        PROBE,
        "4",
        PROBE,
        "6",
        "8",
    ]


def _versioned(feed: dict[str, Any], *versions: str) -> dict[str, Any]:
    """``feed`` with one copy of its first version per name in ``versions``."""
    template = feed["versions"][0]
    feed["versions"] = [{**copy.deepcopy(template), "version": v} for v in versions]
    return feed


async def test_a_split_systems_tail_on_its_own_page_is_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older deployment applying ``limit`` to systems joined with their
    versions can end on a page holding only the tail of a system the page
    before began, its later versions: progress, not a repeat. The system
    comes back once, with the versions of both pages."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    first = _versioned(gbfs("gbfs-1", box), "2.3")
    mock_api.get(GBFS_PATH, payload=[first, _versioned(gbfs("gbfs-2", box), "2.3")])
    mock_api.get(GBFS_PATH, payload=[_versioned(gbfs("gbfs-2", box), "3.0")])
    mock_api.get(GBFS_PATH, payload=[])
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    by_id = {feed.id: feed for feed in feeds}
    assert sorted(by_id) == ["gbfs-1", "gbfs-2"]
    assert [v.version for v in by_id["gbfs-2"].versions or ()] == ["2.3", "3.0"]
    assert [v.version for v in by_id["gbfs-1"].versions or ()] == ["2.3"]
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == ["0", "2", "4"]


async def test_a_split_systems_tail_repeating_its_versions_is_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older deployment applies ``limit`` to systems joined with their
    versions but loads each system's versions in full: a system split
    across the boundary comes with all its versions on both pages, so the
    tail page adds no row. The server, asked one feed far past the end,
    answers none: it honours ``offset``, and the empty page after the tail
    ends the list."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    split = _versioned(gbfs("gbfs-2", box), "2.3", "3.0")
    mock_api.get(GBFS_PATH, payload=[_versioned(gbfs("gbfs-1", box), "2.3"), split])
    mock_api.get(GBFS_PATH, payload=[split])
    mock_api.get(GBFS_PATH, payload=[])  # the probe
    mock_api.get(GBFS_PATH, payload=[])
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    by_id = {feed.id: feed for feed in feeds}
    assert sorted(by_id) == ["gbfs-1", "gbfs-2"]
    assert [v.version for v in by_id["gbfs-2"].versions or ()] == ["2.3", "3.0"]
    sent = _sent(mock_api, GBFS_PATH)
    assert [q["offset"] for q in sent] == ["0", "2", PROBE, "4"]
    assert sent[2]["limit"] == "1"


async def test_a_page_adding_nothing_then_new_systems_is_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page adding no row, then one adding systems: progress resumes, and
    a later split tail asks the server again."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    a, b, c, d = (gbfs(f"gbfs-{name}", box) for name in "abcd")
    for page in ([a, b], [b], [], [c, d], [d], [], []):  # [] after a tail: probes
        mock_api.get(GBFS_PATH, payload=page)
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert sorted(_ids(feeds)) == ["gbfs-a", "gbfs-b", "gbfs-c", "gbfs-d"]
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == [
        "0",
        "2",
        PROBE,
        "4",
        "6",
        PROBE,
        "8",
    ]


async def test_the_three_page_split_tail_from_the_report_is_read_on(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``[a, b]``, ``[b]``, ``[c]``, ``[]``: every system."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    a, b, c = (gbfs(f"gbfs-{name}", box) for name in "abc")
    for page in ([a, b], [b], [], [c], []):  # the third: the probe
        mock_api.get(GBFS_PATH, payload=page)
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert sorted(_ids(feeds)) == ["gbfs-a", "gbfs-b", "gbfs-c"]
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == [
        "0",
        "2",
        PROBE,
        "4",
        "6",
    ]


def _stamped(feed: dict[str, Any], version: str, stamp: str) -> dict[str, Any]:
    """``feed``'s first version, renamed, its timestamps all ``stamp``."""
    template = copy.deepcopy(feed["versions"][0])
    template.update(version=version, last_updated_at=stamp)
    template["latest_validation_report"]["validated_at"] = stamp
    return template


async def test_a_version_changed_between_pages_is_one_version(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A version is its name and source (upstream's id: feed, version,
    source): one updated between two pages is still one, now as the later
    page has it, in its place."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    early, late = "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"
    split = gbfs("gbfs-1", box)
    before = {**split, "versions": [_stamped(split, "2.3", early)]}
    after = {
        **split,
        "versions": [_stamped(split, "2.3", late), _stamped(split, "3.0", late)],
    }
    mock_api.get(GBFS_PATH, payload=[before, gbfs("gbfs-2", box)])
    mock_api.get(GBFS_PATH, payload=[after])
    mock_api.get(GBFS_PATH, payload=[])
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    (merged,) = (feed for feed in feeds if feed.id == "gbfs-1")
    versions = merged.versions or ()
    assert [v.version for v in versions] == ["2.3", "3.0"]
    assert {v.last_updated_at.isoformat() for v in versions if v.last_updated_at} == {
        "2026-01-02T00:00:00+00:00"
    }
    report = versions[0].latest_validation_report
    assert report is not None and report.validated_at is not None
    assert report.validated_at.day == 2


async def test_a_repeat_whose_versions_change_timestamps_is_an_error_too(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A server ignoring ``offset`` while the catalog updates its versions:
    the same systems on every response, each version's ``last_updated_at``
    (and validation time) changing each time, adds no version -- an error,
    not a loop."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    for turn in range(5):
        stamp = f"2026-01-0{turn + 1}T00:00:00Z"
        page = [gbfs("gbfs-1", box), gbfs("gbfs-2", box)]
        for feed in page:
            feed["versions"] = [_stamped(feed, "2.3", stamp)]
        mock_api.get(GBFS_PATH, payload=page)
    with pytest.raises(
        MobilityDatabaseConnectionError, match=r"^API repeated a page of GBFS feeds$"
    ):
        await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == _REPEAT_OFFSETS


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_a_reordered_repeat_is_an_error_too(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """A server ignoring ``offset`` that shuffles its page each time still
    adds nothing: the paging stops with an error, as for a plain repeat."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    page = [make("feed-1", _box(-1, 1, -1, 1)), make("feed-2", _box(-1, 1, -1, 1))]
    for turn in range(5):
        mock_api.get(path, payload=page if turn % 2 == 0 else page[::-1])
    with pytest.raises(
        MobilityDatabaseConnectionError,
        match=rf"^API repeated a page of {kind} feeds$",
    ):
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, path)] == _REPEAT_OFFSETS


async def test_a_repeat_with_versions_reordered_is_an_error_too(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rows joined in another order can list a system's versions in
    another order: the same rows, so still a repeat."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    for turn in range(5):
        versions = ("2.3", "3.0") if turn % 2 == 0 else ("3.0", "2.3")
        mock_api.get(
            GBFS_PATH,
            payload=[
                _versioned(gbfs("gbfs-1", box), *versions),
                _versioned(gbfs("gbfs-2", box), "2.3"),
            ],
        )
    with pytest.raises(MobilityDatabaseConnectionError):
        await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == _REPEAT_OFFSETS


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_an_error_partway_is_raised_as_the_list_raises_it(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """A 401 on page 2, after the token is refreshed: what get_gtfs_feeds
    or get_gbfs_feeds raises for it, and no feed from page 1."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    page = [make("feed-1", _box(-1, 1, -1, 1)), make("feed-2", _box(-1, 1, -1, 1))]
    mock_api.get(path, payload=page)
    mock_api.get(path, status=401, body="no")
    _token(mock_api)
    mock_api.get(path, status=401, body="no")
    with pytest.raises(MobilityDatabaseAuthenticationError) as raised:
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert type(raised.value) is MobilityDatabaseAuthenticationError
    assert raised.value.status == 401
    assert [q["offset"] for q in _sent(mock_api, path)] == ["0", "2", "2"]


async def test_gbfs_systems_without_boxes_are_in_no_zone(
    mock_api: MockApi, client: MobilityDatabaseClient
) -> None:
    _token(mock_api)
    serve_gbfs(mock_api, [[gbfs("gbfs-a", None), gbfs("gbfs-b", None)]])
    assert await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0)) == []
    assert _sent(mock_api, GBFS_PATH) == [_gbfs_query(0), _gbfs_query(500)]


def _without_ids(make: Callable[..., dict[str, Any]], *names: str) -> list[dict]:
    """Feeds without an id, told apart by their ``provider``."""
    feeds = []
    for name in names:
        feed = make("x", _box(-1, 1, -1, 1))
        feed.pop("id")
        feed["provider"] = name
        feeds.append(feed)
    return feeds


async def test_each_gtfs_query_asks_the_server_with_its_own_filter(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each of a box's three queries asks the server with its own filter:
    its bounding filter method and ranges."""
    monkeypatch.setattr(client_module, "_GTFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    zone = Circle(0.0, 0.0, 10_000.0)
    (box,) = zone.bounding_boxes()
    full = _without_ids(gtfs, "a", "b")
    for _ in range(3):  # [] after a full page: a probe, then the end
        for page in (full, [], []):
            mock_api.get(GTFS_PATH, payload=page)
    await client.get_gtfs_feeds_in(zone)
    sent = _sent(mock_api, GTFS_PATH)
    assert [q["offset"] for q in sent] == ["0", PROBE, "2"] * 3
    filters = [
        {k: v for k, v in query.items() if k not in ("limit", "offset")}
        for query in _plan(box)
    ]
    assert [
        {k: v for k, v in q.items() if k not in ("limit", "offset")} for q in sent
    ] == [query for query in filters for _ in range(3)]


_PROBE_ERRORS: dict[int, type[Exception]] = {
    401: MobilityDatabaseAuthenticationError,
    429: MobilityDatabaseRateLimitError,
    500: MobilityDatabaseApiError,
}


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
@pytest.mark.parametrize("status", sorted(_PROBE_ERRORS))
async def test_an_error_asking_the_server_is_raised_as_a_page_s(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    status: int,
) -> None:
    """The request asking the server about ``offset`` goes through the list
    call: a 401 refreshes the token once, and an error is raised as the
    list call raises it."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    mock_api.get(path, payload=_without_ids(make, "a", "b"))
    mock_api.get(path, status=status, body="no")
    if status == 401:
        _token(mock_api)
        mock_api.get(path, status=401, body="no")
    error = _PROBE_ERRORS[status]
    with pytest.raises(error) as raised:
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert type(raised.value) is error
    probes = [PROBE, PROBE] if status == 401 else [PROBE]
    assert [q["offset"] for q in _sent(mock_api, path)] == ["0", *probes]


async def test_a_refreshed_token_lets_the_server_be_asked_again(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A 401 to the request asking the server refreshes the token and asks
    again; its answer of none reads on."""
    monkeypatch.setattr(client_module, "_GBFS_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    mock_api.get(GBFS_PATH, payload=_without_ids(gbfs, "a", "b"))
    mock_api.get(GBFS_PATH, status=401, body="expired")
    _token(mock_api)
    mock_api.get(GBFS_PATH, payload=[])  # the probe, asked again
    mock_api.get(GBFS_PATH, payload=[])
    feeds = await client.get_gbfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert sorted(feed.provider or "" for feed in feeds) == ["a", "b"]
    assert [q["offset"] for q in _sent(mock_api, GBFS_PATH)] == [
        "0",
        PROBE,
        PROBE,
        "2",
    ]


@pytest.mark.parametrize("kind", ["GTFS", "GBFS"])
async def test_a_server_that_stops_honouring_offset_is_caught_at_the_next_repeat(
    mock_api: MockApi,
    client: MobilityDatabaseClient,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """Honouring ``offset`` when first asked does not end the asking: a
    server that then ignores it (another backend, a redeploy) is caught at
    its next page adding nothing."""
    method, path, make = _PAGED[kind]
    monkeypatch.setattr(client_module, f"_{kind}_FEEDS_MAX_LIMIT", 2)
    _token(mock_api)
    box = _box(-1, 1, -1, 1)
    a, b, c, d = (make(f"feed-{name}", box) for name in "abcd")
    # [a, b]; a repeat honoured ([] to the probe); [c, d]; then [c, d] for good.
    for page in ([a, b], [a, b], [], [c, d], [c, d], [c, d]):
        mock_api.get(path, payload=page)
    with pytest.raises(
        MobilityDatabaseConnectionError,
        match=rf"^API repeated a page of {kind} feeds$",
    ):
        await getattr(client, method)(Circle(0.0, 0.0, 10_000.0))
    assert [q["offset"] for q in _sent(mock_api, path)] == [
        "0",
        "2",
        PROBE,
        "4",
        "6",
        PROBE,
    ]
