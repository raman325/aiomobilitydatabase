"""A handle's refreshes against close(): what each one changes, and returns.

One rule for both refreshes: a refresh changes only what it fetched. Its
result is fixed by what it published -- a close before the publish
publishes nothing (False), one after it leaves the new index standing
(True) -- and a refresh that never fetched a layer, or a dataset, leaves
it as it stood.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Mapping

import pytest

from aiomobilitydatabase import EntityType
from aiomobilitydatabase.feeds import MobilityFeedsClient, SourceConnectionError
from aiomobilitydatabase.feeds.exceptions import StaticDataUnavailableError
from aiomobilitydatabase.feeds.static_index import StaticIndex

from tests.feeds.fixtures import (
    GTFS_FEED,
    VEHICLE_POSITIONS,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.test_cancel_safety import Closes, _serve
from tests.feeds.test_realtime_errors import PB, STATIC_PATH
from tests.feeds.test_transit_vehicles_alerts import (
    NEW_DATASET,
    ZIP_PATH,
    _mock_catalog,
)
from tests.mock_server import MockApi

BUNDLED_PATH = "/direct/rt/bundled"


def _layers(
    errors: Mapping[EntityType, Exception | None],
) -> dict[EntityType, tuple[type[Exception], tuple[object, ...]] | None]:
    """Each layer's error as comparable data: its type and args, or None."""
    return {
        layer: None if error is None else (type(error), error.args)
        for layer, error in errors.items()
    }


async def test_a_close_after_the_publish_leaves_the_refresh_true(
    mock_api: MockApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ "A close landing after the publish leaves the result standing: the
    refresh returns True, and the new index is the one the close
    released" -- here while the old index is still closing."""
    _serve(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        old_index = handle._index
        entered, release = threading.Event(), threading.Event()
        closes = Closes(monkeypatch)
        recorded = StaticIndex.close

        def held_close(index: StaticIndex) -> None:
            if index is old_index:
                entered.set()
                assert release.wait(10)
            recorded(index)

        monkeypatch.setattr(StaticIndex, "close", held_close)
        _serve(mock_api, etag='"v2"')
        refresh = asyncio.create_task(handle.refresh_static())
        # Published: the old index's close is under way.
        assert await asyncio.to_thread(entered.wait, 10)
        new_index = handle._index
        assert new_index is not old_index
        handle.close()
        release.set()
        assert await refresh is True
        async with asyncio.timeout(10):
            while new_index not in closes.closed:  # noqa: ASYNC110
                await asyncio.sleep(0.01)  # the close releases the new index
        assert old_index in closes.closed


async def test_a_new_dataset_without_a_hosted_copy_is_no_change_by_default(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Without check_listing, a record without a hosted dataset is "no
    change" -- even when it names a dataset id the index doesn't serve:
    False, nothing downloaded, the served index kept. With the flag it
    raises, as opening the feed would."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        served = handle._index
        unhosted = with_base(GTFS_FEED, mock_api.url())
        unhosted["latest_dataset"] = {
            **unhosted["latest_dataset"],
            "id": NEW_DATASET,
            "hosted_url": None,
        }
        mock_api.get("/v1/gtfs_feeds/mdb-100", payload=unhosted)
        downloads = sum(r.path == ZIP_PATH for r in mock_api.requests)
        assert await handle.refresh_static() is False
        assert sum(r.path == ZIP_PATH for r in mock_api.requests) == downloads
        assert handle._index is served
        mock_api.get("/v1/gtfs_feeds/mdb-100", payload=unhosted)
        with pytest.raises(StaticDataUnavailableError):
            await handle.refresh_static(check_listing=True)
    finally:
        handle.close()


async def test_refresh_realtime_on_a_closed_handle_changes_no_layer(
    mock_api: MockApi,
) -> None:
    """One bundled source serves trip updates and vehicles. Its trip
    updates failed, then its vehicles were fetched fine: the trip-update
    layer still holds the failure its last fetch recorded. A refresh of
    the closed handle fetches nothing, so it changes no layer."""
    async with MobilityFeedsClient() as client:
        mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
        mock_api.get(
            STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
        )
        bundled = mock_api.url(BUNDLED_PATH)
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[bundled],
            vehicle_positions_urls=[bundled],
            skip_failed_realtime=True,
        )
        mock_api.get(BUNDLED_PATH, status=500)
        await handle._fetch_entity_messages(EntityType.TRIP_UPDATES)
        mock_api.get(BUNDLED_PATH, body=VEHICLE_POSITIONS, content_type=PB)
        assert await handle.get_vehicles() != []
        before = _layers(handle.realtime_errors)
        assert before[EntityType.TRIP_UPDATES][0] is SourceConnectionError
        assert before[EntityType.VEHICLE_POSITIONS] is None
        handle.close()
        requests = len(mock_api.requests)
        errors = await handle.refresh_realtime()
        assert len(mock_api.requests) == requests
        assert _layers(errors) == before
        assert _layers(handle.realtime_errors) == before
