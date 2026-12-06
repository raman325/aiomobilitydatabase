"""Which realtime siblings a handle fetches: live ones only."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest

from aiomobilitydatabase import GtfsRtFeed, MobilityDatabaseNotFoundError
from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds._catalog_csv import read_catalog
from aiomobilitydatabase.feeds._realtime_sources import fetched, is_live
from aiomobilitydatabase.feeds.models import PublicGtfsFeed, PublicGtfsRtFeed
from aiomobilitydatabase.feeds.public_catalog import _transit_sources
from aiomobilitydatabase.feeds.static_index import StaticIndex
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _DirectUrls

from tests.feeds.fixtures import (
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.public_catalog_data import GTFS_ROW, GTFS_RT_ROW, export
from tests.mock_server import MockApi

ZIP_PATH = "/hosted/mdb-100.zip"
CSV_PATH = "/feeds_v2.csv"
LATEST_PATH = "/mdb-10/latest.zip"


def _api(**changes: Any) -> GtfsRtFeed:
    payload = copy.deepcopy(GTFS_RT_FEED)
    payload.update(changes)
    return GtfsRtFeed.from_dict(payload)


@pytest.mark.parametrize(
    ("changes", "live"),
    [
        pytest.param({}, True, id="active"),
        pytest.param({"status": None}, True, id="no-status"),
        pytest.param({"status": "deprecated"}, False, id="deprecated"),
        pytest.param({"status": "inactive"}, False, id="inactive"),
        pytest.param({"status": "development"}, False, id="development"),
        pytest.param({"status": "future"}, False, id="future"),
        pytest.param({"redirects": [{"target_id": "mdb-201"}]}, False, id="redirected"),
        pytest.param(
            {"redirects": [{"target_id": None, "comment": "moved"}]},
            True,
            id="redirect-without-target",
        ),
        pytest.param(
            {"redirects": [{"target_id": ""}]}, True, id="redirect-with-empty-target"
        ),
    ],
)
def test_live_is_active_or_unset_and_not_redirected(
    changes: dict[str, Any], live: bool
) -> None:
    assert is_live(_api(**changes)) is live


@pytest.mark.parametrize(
    ("cells", "live"),
    [
        pytest.param({}, True, id="active"),
        pytest.param({"status": ""}, True, id="no-status"),
        pytest.param({"status": "deprecated"}, False, id="deprecated"),
        # A word this library doesn't know reads as None: no evidence the
        # catalog stopped maintaining the feed.
        pytest.param({"status": "retired"}, True, id="unknown-status"),
        pytest.param({"redirect.id": "mdb-22"}, False, id="redirected"),
    ],
)
def test_the_export_s_feeds_follow_the_same_rule(
    cells: dict[str, str], live: bool
) -> None:
    (feed,) = read_catalog(export({**GTFS_RT_ROW, **cells})).by_id.values()
    assert is_live(feed) is live  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("changes", "fetches"),
    [
        pytest.param({}, True, id="live"),
        pytest.param({"status": "inactive"}, False, id="not-live"),
        pytest.param({"redirects": [{"target_id": "mdb-201"}]}, False, id="redirected"),
        pytest.param({"source_info": None}, False, id="no-source-info"),
        pytest.param({"source_info": {"producer_url": None}}, False, id="no-url"),
        pytest.param({"entity_types": []}, False, id="no-entity-types"),
        pytest.param({"entity_types": None}, False, id="entity-types-unset"),
    ],
)
def test_a_handle_fetches_a_live_sibling_with_a_url_and_entity_types(
    changes: dict[str, Any], fetches: bool
) -> None:
    assert fetched(_api(**changes)) is fetches


def _mock_catalog(mock_api: MockApi, *rt_feeds: dict[str, Any]) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
        payload=[with_base(feed, base) for feed in rt_feeds],
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")


def _sibling(feed_id: str, path: str, **changes: Any) -> dict[str, Any]:
    payload = copy.deepcopy(GTFS_RT_FEED)
    payload["id"] = feed_id
    payload["source_info"] = {
        **payload["source_info"],
        "producer_url": f"__MOCK__{path}",
    }
    payload.update(changes)
    return payload


async def test_a_catalog_handle_drops_siblings_that_are_not_live(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(
        mock_api,
        GTFS_RT_FEED,
        _sibling("mdb-201", "/rt/old", status="deprecated"),
        _sibling("mdb-202", "/rt/moved", redirects=[{"target_id": "mdb-200"}]),
        _sibling("mdb-203", "/rt/soon", status="development"),
    )
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        assert [feed.id for feed in handle.rt_feeds] == ["mdb-200"]
    finally:
        handle.close()


async def test_a_realtime_id_that_is_not_live_still_resolves_its_schedule(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    retired = with_base(_sibling("mdb-201", "/rt/old", status="deprecated"), base)
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-201", payload=retired)
    mock_api.get("/v1/gtfs_rt_feeds/mdb-201", payload=retired)
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[with_base(GTFS_RT_FEED, base)]
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")
    handle = await feeds_client.get_transit_feed("mdb-201")
    try:
        assert handle.static_feed_id == "mdb-100"
        assert [feed.id for feed in handle.rt_feeds] == ["mdb-200"]
    finally:
        handle.close()


async def test_a_public_handle_drops_siblings_that_are_not_live(
    mock_api: MockApi,
) -> None:
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    live = {**GTFS_RT_ROW, "id": "mdb-20", "static_reference": "mdb-10"}
    retired = {**live, "id": "mdb-21", "status": "deprecated"}
    moved = {**live, "id": "mdb-22", "redirect.id": "mdb-20"}
    mock_api.get(
        CSV_PATH, body=export(static, live, retired, moved), content_type="text/csv"
    )
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        handle = await client.public_catalog.get_transit_feed("mdb-10")
        try:
            assert [feed.id for feed in handle.rt_feeds] == ["mdb-20"]
        finally:
            handle.close()


async def test_the_handle_itself_never_fetches_a_sibling_that_is_not_live(
    mock_api: MockApi,
) -> None:
    # Handed one directly, past PublicCatalog's filter: the handle's own
    # factory leaves it out too, and no query requests it.
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    retired = {
        **GTFS_RT_ROW,
        "static_reference": "mdb-10",
        "status": "deprecated",
        "urls.direct_download": mock_api.url("/rt/old"),
    }
    rows = read_catalog(export(static, retired)).by_id
    static_feed, rt_feed = rows["mdb-10"], rows["mdb-20"]
    assert isinstance(static_feed, PublicGtfsFeed)
    assert isinstance(rt_feed, PublicGtfsRtFeed)
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )
    async with MobilityFeedsClient() as client:
        handle = await TransitFeedHandle.create_from_public_catalog(
            client,
            static_feed,
            mock_api.url(LATEST_PATH),
            rt_feeds=[rt_feed],
            api_key="secret",
        )
        try:
            assert handle.rt_feeds == ()
            assert dict(handle.realtime_errors) == {}
            assert await handle.get_alerts() == []
            assert await handle.get_vehicles() == []
            assert not [r for r in mock_api.requests if r.path == "/rt/old"]
        finally:
            handle.close()


async def test_the_handle_never_fetches_a_source_it_cannot_fetch(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    # Live, so kept in rt_feeds, but one has no producer_url and the other
    # declares no entity types: neither is a layer, and no query requests it.
    no_url = copy.deepcopy(GTFS_RT_FEED)
    no_url["id"] = "mdb-201"
    no_url["source_info"] = {**no_url["source_info"], "producer_url": None}
    _mock_catalog(mock_api, no_url, _sibling("mdb-202", "/rt/untyped", entity_types=[]))
    handle = await feeds_client.get_transit_feed("mdb-100", api_key="secret")
    try:
        assert [feed.id for feed in handle.rt_feeds] == ["mdb-201", "mdb-202"]
        assert dict(handle.realtime_errors) == {}
        assert await handle.get_alerts() == []
        assert await handle.get_vehicles() == []
        assert not [r for r in mock_api.requests if r.path.startswith("/rt/")]
    finally:
        handle.close()


async def test_a_public_realtime_id_that_is_not_live_still_resolves_its_schedule(
    mock_api: MockApi,
) -> None:
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    retired = {
        **GTFS_RT_ROW,
        "id": "mdb-21",
        "static_reference": "mdb-10",
        "status": "deprecated",
    }
    mock_api.get(CSV_PATH, body=export(static, retired), content_type="text/csv")
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        handle = await client.public_catalog.get_transit_feed("mdb-21")
        try:
            assert handle.static_feed_id == "mdb-10"
            assert handle.rt_feeds == ()
        finally:
            handle.close()


async def test_a_public_realtime_id_that_is_not_live_names_its_missing_schedule(
    mock_api: MockApi,
) -> None:
    retired = {
        **GTFS_RT_ROW,
        "id": "mdb-21",
        "static_reference": "mdb-10",
        "status": "deprecated",
    }
    mock_api.get(CSV_PATH, body=export(retired), content_type="text/csv")
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        with pytest.raises(
            MobilityDatabaseNotFoundError,
            match=r"^Feed mdb-10 \(referenced by mdb-21\) not found$",
        ):
            await client.public_catalog.get_transit_feed("mdb-21")


def test_the_export_lookup_hands_on_only_live_siblings() -> None:
    live = {**GTFS_RT_ROW, "id": "mdb-20", "static_reference": "mdb-10"}
    retired = {**live, "id": "mdb-21", "status": "deprecated"}
    moved = {**live, "id": "mdb-22", "redirect.id": "mdb-20"}
    found = _transit_sources(
        read_catalog(export(GTFS_ROW, live, retired, moved)), "mdb-10"
    )
    assert not isinstance(found, Exception)
    _static, _latest, rt_feeds = found
    assert [feed.id for feed in rt_feeds] == ["mdb-20"]


async def test_a_handle_given_a_sibling_that_is_not_live_has_no_layer_for_it(
    mock_api: MockApi, tmp_path: Path
) -> None:
    # Constructed directly, past every factory's filter: the handle's own
    # rule still leaves the sibling's layers out and never requests it.
    zip_path = tmp_path / "feed.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    retired = with_base(
        _sibling("mdb-201", "/rt/old", status="deprecated"), mock_api.url()
    )
    async with MobilityFeedsClient() as client:
        handle = TransitFeedHandle(
            client,
            None,
            [GtfsRtFeed.from_dict(retired)],
            StaticIndex.build(zip_path, ":memory:", "ds", None),
            "secret",
            direct=_DirectUrls(static_url="https://e.com/g.zip", headers=None),
        )
        try:
            assert dict(handle.realtime_errors) == {}
            assert await handle.get_alerts() == []
            assert not [r for r in mock_api.requests if r.path == "/rt/old"]
        finally:
            handle.close()
