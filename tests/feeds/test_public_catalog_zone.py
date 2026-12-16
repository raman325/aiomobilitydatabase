"""get_gtfs_feeds_in / get_gbfs_feeds_in on the public catalog export."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest

from aiomobilitydatabase import BoundingBox
from aiomobilitydatabase.client import MobilityDatabaseClient
from aiomobilitydatabase.feeds import (
    Circle,
    MobilityFeedsClient,
    PublicCatalog,
    PublicCatalogParseError,
)

from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, box, export
from tests.fixtures import TOKEN_RESPONSE
from tests.mock_server import MockApi
from tests.test_catalog_zone import gbfs, gtfs, serve_gbfs, serve_gtfs

PATH = "/feeds_v2.csv"

type _Bounds = tuple[float, float, float, float] | None

# (id, box): one set of feeds, as the API returns them and as the export has them.
GTFS: list[tuple[str, _Bounds]] = [
    ("mdb-1", (-1, 1, 0.5, 1)),
    ("mdb-9", (-1, 1, -1, -0.2)),
    ("mdb-3", (-1, 1, 0.2, 1)),  # ties mdb-9
    ("mdb-2", (-1, 1, -1, 1)),
    ("mdb-10", (-0.1, 0.1, -0.1, 0.1)),
    ("mdb-11", (0.07, 0.2, 0.07, 0.2)),  # meets (0, 0, 10 km)'s box, not it
    ("mdb-12", None),
    ("mdb-20", (-0.1, 0.1, 179.5, 179.9)),
    ("mdb-21", (-0.1, 0.1, -179.9, -179.8)),
    ("mdb-22", (-0.1, 0.1, -179.87, -179.6)),
    ("mdb-23", (-1, 1, -179.99, 179.99)),  # stored the long way round
    ("mdb-30", (89.6, 89.7, 100, 110)),
    ("mdb-31", (89.5, 89.52, 170, 175)),
    ("mdb-40", (-0.5, 0.5, 187, 188)),  # past 180: the API's filter can't match
    ("mdb-41", (-0.5, 0.5, -173, -172)),
]
# Boxes of zero height or width, the segment or point each covers, for the
# zones that reach them.
FLAT: list[tuple[str, _Bounds]] = [
    ("mdb-50", (0, 0, -1, 1)),  # along the equator, through (0, 0) and past
    ("mdb-51", (-1, 1, 0.05, 0.05)),  # along a meridian, 5.6 km from (0, 0)
    ("mdb-52", (0.01, 0.01, 0.01, 0.01)),  # a point, 1.6 km from (0, 0)
    ("mdb-53", (0, 0, 179.9, 180)),  # along the equator to the antimeridian
    ("mdb-54", (-0.1, 0.1, 180, 180)),  # on the antimeridian
    ("mdb-55", (89.95, 89.95, 180, 180)),  # a point past the pole from (89.9, 0)
]
GBFS = [(feed_id.replace("mdb-", "gbfs-"), bounds) for feed_id, bounds in GTFS]

ZONES = [
    pytest.param(Circle(0.0, 0.0, 10_000.0), id="small"),
    pytest.param(Circle(0.0, 0.0, 100_000.0), id="ties"),
    pytest.param(Circle(0.0, 179.95, 20_000.0), id="antimeridian"),
    pytest.param(Circle(89.9, 0.0, 50_000.0), id="pole"),
    pytest.param(Circle(0.0, -172.5, 50_000.0), id="past-180"),
    pytest.param(Circle(0.0, 0.0, -1.0), id="no-point"),
]


def _api_box(bounds: _Bounds) -> dict[str, float] | None:
    if bounds is None:
        return None
    south, north, west, east = bounds
    return {
        "minimum_latitude": south,
        "maximum_latitude": north,
        "minimum_longitude": west,
        "maximum_longitude": east,
    }


def _cells(bounds: _Bounds) -> dict[str, str]:
    if bounds is None:
        return box("", "", "", "")
    return box(*(repr(float(bound)) for bound in bounds))


def _row(template: dict[str, str], feed_id: str, bounds: _Bounds) -> dict[str, str]:
    return {**template, "id": feed_id, **_cells(bounds)}


def serve(api: MockApi, *rows: dict[str, str]) -> None:
    api.get(PATH, body=export(*rows), content_type="text/csv")


def _requests_to_export(api: MockApi) -> int:
    return sum(1 for request in api.requests if request.path == PATH)


@pytest.fixture
async def public(mock_api: MockApi) -> AsyncGenerator[PublicCatalog, None]:
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(PATH)) as feeds:
        yield feeds.public_catalog


@pytest.fixture
async def catalog(mock_api: MockApi) -> AsyncGenerator[MobilityDatabaseClient, None]:
    async with MobilityDatabaseClient("t", base_url=mock_api.url()) as client:
        yield client


def _ids(feeds: list[Any]) -> list[str | None]:
    return [feed.id for feed in feeds]


async def test_gtfs_feeds_in_a_zone_nearest_first(
    mock_api: MockApi, public: PublicCatalog
) -> None:
    serve(mock_api, *(_row(GTFS_ROW, i, b) for i, b in GTFS), GBFS_ROW)
    feeds = await public.get_gtfs_feeds_in(Circle(0.0, 0.0, 100_000.0))
    # mdb-23, stored the long way round, holds every longitude but its gap.
    assert _ids(feeds) == [
        "mdb-10",
        "mdb-2",
        "mdb-23",
        "mdb-11",
        "mdb-3",
        "mdb-9",
        "mdb-1",
    ]


async def test_gtfs_feeds_in_a_small_zone_are_tested_exactly(
    mock_api: MockApi, public: PublicCatalog
) -> None:
    serve(mock_api, *(_row(GTFS_ROW, i, b) for i, b in GTFS), GBFS_ROW)
    feeds = await public.get_gtfs_feeds_in(Circle(0.0, 0.0, 10_000.0))
    assert _ids(feeds) == ["mdb-10", "mdb-2", "mdb-23"]


async def test_gbfs_feeds_in_a_zone(mock_api: MockApi, public: PublicCatalog) -> None:
    serve(mock_api, GTFS_ROW, *(_row(GBFS_ROW, i, b) for i, b in GBFS))
    feeds = await public.get_gbfs_feeds_in(Circle(0.0, 179.95, 20_000.0))
    assert _ids(feeds) == ["gbfs-23", "gbfs-20", "gbfs-21"]


async def test_gbfs_feeds_in_need_the_exports_gbfs_section(
    mock_api: MockApi, public: PublicCatalog
) -> None:
    """As get_gbfs_feeds: an export without GBFS can't say none is there."""
    serve(mock_api, GTFS_ROW)
    with pytest.raises(PublicCatalogParseError, match="carries no GBFS feeds"):
        await public.get_gbfs_feeds_in(Circle(40.7, -74.0, 10_000.0))


@pytest.mark.parametrize("method", ["get_gtfs_feeds_in", "get_gbfs_feeds_in"])
async def test_a_zone_holding_no_point_reads_nothing(
    mock_api: MockApi, public: PublicCatalog, method: str
) -> None:
    assert await getattr(public, method)(Circle(0.0, 0.0, -1.0)) == []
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
    mock_api: MockApi, public: PublicCatalog, method: str, zone: Any
) -> None:
    with pytest.raises(TypeError, match=r"^zone must be Circle, not "):
        await getattr(public, method)(zone)
    assert mock_api.requests == []


@pytest.mark.parametrize("zone", ZONES)
async def test_both_clients_agree_on_gtfs(
    mock_api: MockApi,
    public: PublicCatalog,
    catalog: MobilityDatabaseClient,
    zone: Circle,
) -> None:
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    feeds = [*GTFS, *FLAT]
    serve_gtfs(mock_api, [gtfs(i, _api_box(b)) for i, b in feeds])
    serve(mock_api, *(_row(GTFS_ROW, i, b) for i, b in feeds), GBFS_ROW)
    from_api = _ids(await catalog.get_gtfs_feeds_in(zone))
    from_export = _ids(await public.get_gtfs_feeds_in(zone))
    assert from_api == from_export
    assert from_export or not zone.bounding_boxes()


@pytest.mark.parametrize("zone", ZONES)
async def test_both_clients_agree_on_gbfs(
    mock_api: MockApi,
    public: PublicCatalog,
    catalog: MobilityDatabaseClient,
    zone: Circle,
) -> None:
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    feeds = [*GBFS, *((i.replace("mdb-", "gbfs-"), b) for i, b in FLAT)]
    serve_gbfs(mock_api, [[gbfs(i, _api_box(b)) for i, b in feeds]])
    serve(mock_api, GTFS_ROW, *(_row(GBFS_ROW, i, b) for i, b in feeds))
    from_api = _ids(await catalog.get_gbfs_feeds_in(zone))
    from_export = _ids(await public.get_gbfs_feeds_in(zone))
    assert from_api == from_export
    assert from_export or not zone.bounding_boxes()


@pytest.mark.parametrize(
    ("method", "template", "other"),
    [
        ("get_gtfs_feeds_in", GTFS_ROW, GBFS_ROW),
        ("get_gbfs_feeds_in", GBFS_ROW, GTFS_ROW),
    ],
)
async def test_a_box_of_zero_width_or_height_is_what_it_covers(
    mock_api: MockApi,
    public: PublicCatalog,
    method: str,
    template: dict[str, str],
    other: dict[str, str],
) -> None:
    """A degenerate box is the segment or point it covers, as the API
    client finds it (see test_both_clients_agree_on_gtfs)."""
    serve(
        mock_api,
        other,
        _row(template, "line", (-0.05, 0.05, 0.0, 0.0)),  # through the centre
        _row(template, "point", (0.01, 0.01, 0.01, 0.01)),  # 1.6 km
        _row(template, "far-line", (1.0, 2.0, 3.0, 3.0)),
    )
    zone = Circle(0.0, 0.0, 10_000.0)
    assert _ids(await getattr(public, method)(zone)) == ["line", "point"]
