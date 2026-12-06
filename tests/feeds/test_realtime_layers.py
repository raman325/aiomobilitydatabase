"""What a handle can fetch: layers, key layers, per-source errors, refresh_realtime."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from aiomobilitydatabase import EntityType
from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import (
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.test_realtime_errors import _handle
from tests.mock_server import MockApi

ZIP_PATH = "/hosted/mdb-100.zip"
ALL = frozenset(
    {EntityType.TRIP_UPDATES, EntityType.VEHICLE_POSITIONS, EntityType.SERVICE_ALERTS}
)


def _sibling(feed_id: str, types: list[str], auth: int) -> dict[str, Any]:
    payload = copy.deepcopy(GTFS_RT_FEED)
    payload.update(id=feed_id, entity_types=types)
    payload["source_info"] = {
        **payload["source_info"],
        "producer_url": f"__MOCK__/rt/{feed_id}",
        "authentication_type": auth,
    }
    return payload


async def _catalog_handle(
    mock_api: MockApi,
    client: MobilityFeedsClient,
    *siblings: dict[str, Any],
    api_key: str | None = None,
) -> TransitFeedHandle:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
        payload=[with_base(feed, base) for feed in siblings],
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")
    return await client.get_transit_feed("mdb-100", api_key=api_key)


@pytest.mark.parametrize("api_key", [None, "secret"])
async def test_a_keyed_sibling_s_layers_take_the_key_whether_or_not_one_is_set(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, api_key: str | None
) -> None:
    handle = await _catalog_handle(
        mock_api, feeds_client, GTFS_RT_FEED, api_key=api_key
    )
    try:
        assert handle.realtime_layers == ALL
        assert handle.api_key_layers == ALL
    finally:
        handle.close()


async def test_only_keyed_siblings_layers_take_the_key(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _catalog_handle(
        mock_api,
        feeds_client,
        _sibling("mdb-201", ["sa"], auth=0),
        _sibling("mdb-202", ["tu"], auth=2),
    )
    try:
        assert handle.realtime_layers == {
            EntityType.SERVICE_ALERTS,
            EntityType.TRIP_UPDATES,
        }
        assert handle.api_key_layers == {EntityType.TRIP_UPDATES}
    finally:
        handle.close()


async def test_a_layer_takes_the_key_when_any_of_its_siblings_does(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _catalog_handle(
        mock_api,
        feeds_client,
        _sibling("mdb-201", ["tu", "sa"], auth=0),
        _sibling("mdb-202", ["vp", "tu"], auth=1),
    )
    try:
        assert handle.realtime_layers == ALL
        assert handle.api_key_layers == {
            EntityType.TRIP_UPDATES,
            EntityType.VEHICLE_POSITIONS,
        }
    finally:
        handle.close()


async def test_a_handle_without_realtime_has_no_layers(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _catalog_handle(mock_api, feeds_client)
    try:
        assert handle.realtime_layers == frozenset()
        assert handle.api_key_layers == frozenset()
    finally:
        handle.close()


async def test_direct_urls_have_their_declared_layers_and_take_no_key(
    mock_api: MockApi,
) -> None:
    async with MobilityFeedsClient() as client:
        handle = await _handle(mock_api, client, skip=True, vehicles=True)
        try:
            assert handle.realtime_layers == {
                EntityType.TRIP_UPDATES,
                EntityType.VEHICLE_POSITIONS,
            }
            assert handle.api_key_layers == frozenset()
        finally:
            handle.close()
