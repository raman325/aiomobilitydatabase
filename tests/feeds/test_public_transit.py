"""Transit handles from the public catalog export: no account."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from aiomobilitydatabase import EntityType
from aiomobilitydatabase.exceptions import MobilityDatabaseNotFoundError
from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds._catalog_csv import read_catalog
from aiomobilitydatabase.feeds.exceptions import (
    FeedParseError,
    SourceAuthenticationError,
    SourceConnectionError,
    StaticDataUnavailableError,
)
from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    PublicGtfsRtFeed,
    StaticBuildProgress,
)
from aiomobilitydatabase.feeds.transit import _public_rt_feed

from tests.feeds.fixtures import (
    TRIP_UPDATES_T1_DELAYED,
    build_gtfs_zip_bytes,
    build_sample_feed_zip_bytes,
)
from tests.feeds.handles import closing_handles
from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, GTFS_RT_ROW, export
from tests.mock_server import MockApi

PB = "application/octet-stream"
CSV_PATH = "/feeds_v2.csv"
LATEST_PATH = "/mdb-10/latest.zip"
RT_PATH = "/rt"
NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)
WINDOW = {"start": NOW, "end": NOW + timedelta(hours=1)}


def _serve(mock_api: MockApi, *, rt: dict[str, str] | None = None, **gtfs: str) -> None:
    """Serve an export whose feeds point at the mock server."""
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH), **gtfs}
    realtime = {
        **GTFS_RT_ROW,
        "static_reference": "mdb-10",
        "urls.direct_download": mock_api.url(RT_PATH),
        **(rt or {}),
    }
    mock_api.get(
        CSV_PATH,
        body=export(static, realtime, GBFS_ROW),
        content_type="text/csv",
        headers={"Cache-Control": "max-age=3600"},
    )


def _serve_zip(mock_api: MockApi) -> None:
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )


@pytest.fixture
async def client(mock_api: MockApi) -> AsyncGenerator[MobilityFeedsClient, None]:
    async with (
        MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as feeds,
        closing_handles(feeds, feeds.public_catalog),
    ):
        yield feeds


@pytest.fixture
async def cached_client(
    mock_api: MockApi, tmp_path: Path
) -> AsyncGenerator[MobilityFeedsClient, None]:
    async with (
        MobilityFeedsClient(
            public_catalog_url=mock_api.url(CSV_PATH), cache_dir=str(tmp_path)
        ) as feeds,
        closing_handles(feeds, feeds.public_catalog),
    ):
        yield feeds


def _gets(mock_api: MockApi, path: str) -> int:
    return sum(1 for r in mock_api.requests if r.method == "GET" and r.path == path)


async def test_a_gtfs_id_builds_a_handle_without_any_token(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    handle = await client.public_catalog.get_transit_feed("mdb-10", api_key="k")
    assert {stop.id for stop in handle.stops} == {"S1", "S2", "S3", "ST1"}
    assert handle.static_feed_id == "mdb-10"
    assert handle.static_dataset is None
    assert [feed.id for feed in handle.rt_feeds] == ["mdb-20"]
    assert handle.rt_feeds[0].entity_types == (
        EntityType.SERVICE_ALERTS,
        EntityType.TRIP_UPDATES,
        EntityType.VEHICLE_POSITIONS,
    )
    assert all("Authorization" not in r.headers for r in mock_api.requests)


async def test_a_realtime_id_resolves_its_static_feed(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    handle = await client.public_catalog.get_transit_feed("mdb-20", api_key="k")
    assert handle.static_feed_id == "mdb-10"
    assert [feed.id for feed in handle.rt_feeds] == ["mdb-20"]


async def test_the_key_goes_where_the_feed_says(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    # GTFS_RT_ROW: authentication_type 2 (header), parameter "x-api-key".
    _serve(mock_api)
    _serve_zip(mock_api)
    mock_api.get(RT_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    handle = await client.public_catalog.get_transit_feed("mdb-10", api_key="k1")
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert any(arrival.realtime for arrival in arrivals)
    (rt_request,) = [r for r in mock_api.requests if r.path == RT_PATH]
    assert rt_request.headers.get("x-api-key") == "k1"


async def test_a_rejected_key_raises_even_when_skipping(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    mock_api.get(RT_PATH, status=401)
    handle = await client.public_catalog.get_transit_feed(
        "mdb-10", api_key="bad", skip_failed_realtime=True
    )
    with pytest.raises(SourceAuthenticationError):
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)


async def test_a_feed_without_a_hosted_dataset_has_no_static_data(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api, **{"urls.latest": ""})
    with pytest.raises(StaticDataUnavailableError):
        await client.public_catalog.get_transit_feed("mdb-10")


async def test_a_hosted_url_that_is_not_http_is_refused_before_any_request(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api, **{"urls.latest": "ftp://example.com/latest.zip"})
    (feed,) = await client.public_catalog.get_gtfs_feeds()
    assert feed.latest_url == "ftp://example.com/latest.zip"
    with pytest.raises(SourceConnectionError, match="hosted GTFS dataset URL"):
        await client.public_catalog.get_transit_feed("mdb-10")


async def test_a_realtime_feed_without_a_static_reference_has_no_static_data(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api, rt={"static_reference": ""})
    with pytest.raises(StaticDataUnavailableError):
        await client.public_catalog.get_transit_feed("mdb-20")


async def test_an_unknown_id_is_not_found(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    with pytest.raises(MobilityDatabaseNotFoundError):
        await client.public_catalog.get_transit_feed("mdb-404")


async def test_a_gbfs_id_is_refused(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    with pytest.raises(ValueError, match="get_gbfs_feed_from_url"):
        await client.public_catalog.get_transit_feed("gbfs-citibike")


async def test_an_unsendable_key_is_refused_before_any_request(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    with pytest.raises(ValueError):
        await client.public_catalog.get_transit_feed("mdb-10", api_key="bad\nkey")
    assert mock_api.requests == []


async def test_a_cached_index_is_reused_and_purged_by_feed_id(
    mock_api: MockApi, cached_client: MobilityFeedsClient, tmp_path: Path
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    first = await cached_client.public_catalog.get_transit_feed("mdb-10")
    first.close()
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    second = await cached_client.public_catalog.get_transit_feed("mdb-10")
    assert {stop.id for stop in second.stops} == {"S1", "S2", "S3", "ST1"}
    assert _gets(mock_api, LATEST_PATH) == 1  # the HEAD's ETag found the cache
    second.close()
    assert (tmp_path / "mdb-10").is_dir()
    await cached_client.purge_cache("mdb-10")
    assert not (tmp_path / "mdb-10").exists()


async def test_refresh_with_an_unchanged_etag_does_not_download(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    handle = await client.public_catalog.get_transit_feed("mdb-10")
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    assert await handle.refresh_static() is False
    assert _gets(mock_api, LATEST_PATH) == 1


def _rt(feed_id: str, *references: str, **cells: str) -> dict[str, str]:
    return {
        **GTFS_RT_ROW,
        "id": feed_id,
        "static_reference": "|".join(references),
        "urls.direct_download": f"https://rt.example.com/{feed_id}",
        **cells,
    }


def _serve_rows(mock_api: MockApi, *rows: dict[str, str]) -> None:
    mock_api.get(CSV_PATH, body=export(*rows), content_type="text/csv")


async def test_a_negative_rt_min_interval_is_refused_before_any_request(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    with pytest.raises(ValueError, match="rt_min_interval"):
        await client.public_catalog.get_transit_feed(
            "mdb-10", rt_min_interval=timedelta(seconds=-1)
        )
    assert mock_api.requests == []


async def test_siblings_keep_export_order_and_follow_their_references(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    _serve_rows(
        mock_api,
        static,
        _rt("mdb-20", "mdb-13", "mdb-10"),  # lists the static feed second
        _rt("mdb-100", "mdb-10"),
        _rt("mdb-30", "mdb-13"),  # another static feed's
    )
    _serve_zip(mock_api)
    handle = await client.public_catalog.get_transit_feed("mdb-10")
    assert [feed.id for feed in handle.rt_feeds] == ["mdb-20", "mdb-100"]


async def test_a_dangling_reference_names_the_missing_static_feed(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve_rows(mock_api, GTFS_ROW, _rt("mdb-20", "mdb-X", "mdb-10"))
    with pytest.raises(MobilityDatabaseNotFoundError, match=r"mdb-X.*mdb-20"):
        await client.public_catalog.get_transit_feed("mdb-20")


@pytest.mark.parametrize(
    ("referenced", "kind"), [("mdb-21", "GTFS-RT"), ("gbfs-citibike", "GBFS")]
)
async def test_a_reference_to_a_feed_that_is_not_gtfs_names_its_kind(
    mock_api: MockApi, client: MobilityFeedsClient, referenced: str, kind: str
) -> None:
    """The referenced feed exists, so "not found" would mislead."""
    _serve_rows(
        mock_api,
        GTFS_ROW,
        _rt("mdb-20", referenced, "mdb-10"),
        _rt("mdb-21", "mdb-10"),
        GBFS_ROW,
    )
    with pytest.raises(
        StaticDataUnavailableError,
        match=rf"^Feed mdb-20 references {referenced}, which is a {kind} feed, "
        "not GTFS$",
    ):
        await client.public_catalog.get_transit_feed("mdb-20")


async def test_refresh_with_a_changed_etag_rebuilds(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    handle = await client.public_catalog.get_transit_feed("mdb-10")
    old_stops = {stop.id for stop in handle.stops}
    new_zip = build_sample_feed_zip_bytes()
    mock_api.head(LATEST_PATH, headers={"ETag": '"d2"'})
    mock_api.get(
        LATEST_PATH,
        body=new_zip,
        content_type="application/zip",
        headers={"ETag": '"d2"'},
    )
    assert await handle.refresh_static() is True
    new_stops = {stop.id for stop in handle.stops}
    assert new_stops and new_stops != old_stops


async def test_on_progress_receives_build_progress(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _serve(mock_api)
    _serve_zip(mock_api)
    events: list[StaticBuildProgress] = []
    await client.public_catalog.get_transit_feed("mdb-10", on_progress=events.append)
    assert {event.phase for event in events} == {"download", "index"}


def test_the_public_rt_conversion_carries_the_record_over() -> None:
    row = _rt(
        "mdb-20",
        "mdb-10",
        **{"redirect.id": "mdb-21", "redirect.comment": "moved", "status": "inactive"},
    )
    public = read_catalog(export(GTFS_ROW, row)).by_id["mdb-20"]
    assert isinstance(public, PublicGtfsRtFeed)
    converted = _public_rt_feed(public)
    assert converted.source_info == public.source_info
    assert converted.feed_references == public.feed_references == ("mdb-10",)
    assert converted.status == public.status is not None
    assert converted.redirects == public.redirects != ()
    assert converted.entity_types == public.entity_types
    assert converted.seasonal is False


async def test_an_export_id_escaping_the_cache_dir_is_refused(
    mock_api: MockApi, cached_client: MobilityFeedsClient
) -> None:
    _serve_rows(
        mock_api, {**GTFS_ROW, "id": "../x", "urls.latest": mock_api.url(LATEST_PATH)}
    )
    _serve_zip(mock_api)
    with pytest.raises(FeedParseError):
        await cached_client.public_catalog.get_transit_feed("../x")
