"""401 and 403 are SourceAuthenticationError on GBFS, export and static paths.

``credentials_sent`` is decided as for GTFS-RT: the caller's headers still
sent on the final hop, or credentials in a URL the caller passed (never in a
URL taken from catalog or producer data, and never ones a redirect left
behind).
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from aiomobilitydatabase.feeds import (
    MobilityFeedsClient,
    SourceAuthenticationError,
    SourceConnectionError,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _StaticSource

from tests.feeds.fixtures import build_gtfs_zip_bytes
from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, export
from tests.feeds.test_cancel_safety import _held_answer
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"
DISCOVERY_PATH = "/gbfs/gbfs.json"
INFO_PATH = "/gbfs/system_information.json"
CSV_PATH = "/feeds_v2.csv"
LATEST_PATH = "/mdb-10/latest.zip"


def _with_userinfo(url: str) -> str:
    return url.replace("http://", "http://user:secret@", 1)


def _discovery(info_url: str) -> dict[str, Any]:
    feeds = [{"name": "system_information", "url": info_url}]
    return {
        "last_updated": 0,
        "ttl": 0,
        "version": "2.3",
        "data": {"en": {"feeds": feeds}},
    }


def _serve_zip(mock_api: MockApi, path: str = STATIC_PATH) -> None:
    """One open's GET of a dataset (its HEAD names nothing: unscripted)."""
    mock_api.get(path, body=build_gtfs_zip_bytes(), content_type="application/zip")


@pytest.fixture
async def elsewhere() -> AsyncGenerator[MockApi, None]:
    """A second server: another origin than ``mock_api``'s."""
    api = MockApi()
    await api.start()
    try:
        yield api
    finally:
        await api.stop()


def test_it_is_no_source_connection_error() -> None:
    # The break: code catching SourceConnectionError for these misses them.
    assert not issubclass(SourceAuthenticationError, SourceConnectionError)


# -- Static downloads ----------------------------------------------------------------


@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_static_download(mock_api: MockApi, status: int) -> None:
    mock_api.get(STATIC_PATH, status=status)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.get_transit_feed_from_urls(
                mock_api.url(STATIC_PATH), headers={"X-Key": "k"}
            )
    assert caught.value.status == status
    assert caught.value.url == mock_api.url(STATIC_PATH)
    assert caught.value.credentials_sent is True
    assert str(caught.value) == f"Dataset URL rejected credentials ({status})"


async def test_a_static_download_refused_without_credentials(
    mock_api: MockApi,
) -> None:
    mock_api.get(STATIC_PATH, status=401)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
    assert caught.value.credentials_sent is False


async def test_credentials_in_a_callers_static_url_count(mock_api: MockApi) -> None:
    mock_api.get(STATIC_PATH, status=401)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.get_transit_feed_from_urls(
                _with_userinfo(mock_api.url(STATIC_PATH))
            )
    assert caught.value.credentials_sent is True
    assert caught.value.url == mock_api.url(STATIC_PATH)


async def test_credentials_in_a_catalog_dataset_url_are_not_the_callers(
    mock_api: MockApi,
) -> None:
    mock_api.get(STATIC_PATH, status=403)
    source = _StaticSource(
        url=_with_userinfo(mock_api.url(STATIC_PATH)),
        cache_key="mdb-1",
        dataset_id="mdb-1-202607300000",
        timezone_name=None,
        headers=None,
    )
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await TransitFeedHandle._ensure_index_from_source(client, source)
    assert caught.value.credentials_sent is False


@pytest.mark.parametrize(
    ("userinfo", "headers"),
    [(False, {"Authorization": "Bearer t"}), (True, None)],
    ids=["authorization", "url-credentials"],
)
async def test_credentials_a_redirect_left_behind_dont_count(
    mock_api: MockApi,
    elsewhere: MockApi,
    userinfo: bool,
    headers: dict[str, str] | None,
) -> None:
    # The hop to another origin sheds them: the refusal is of their lack.
    url = mock_api.url(STATIC_PATH)
    mock_api.get(STATIC_PATH, status=302, headers={"Location": elsewhere.url("/z")})
    elsewhere.get("/z", status=401)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.get_transit_feed_from_urls(
                _with_userinfo(url) if userinfo else url, headers=headers
            )
    assert caught.value.credentials_sent is False
    assert "authorization" not in {
        name.lower() for name in elsewhere.requests[-1].headers
    }


async def test_a_direct_refresh_counts_the_callers_url_credentials(
    mock_api: MockApi,
) -> None:
    url = _with_userinfo(mock_api.url(STATIC_PATH))
    _serve_zip(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(url)
        mock_api.get(STATIC_PATH, status=401)
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.refresh_static()
        handle.close()
    assert caught.value.credentials_sent is True


async def test_a_public_catalog_refresh_doesnt_count_the_exports_url_credentials(
    mock_api: MockApi,
) -> None:
    # urls.latest is the export's data, credentials included.
    static = {**GTFS_ROW, "urls.latest": _with_userinfo(mock_api.url(LATEST_PATH))}
    mock_api.get(CSV_PATH, body=export(static, GBFS_ROW), content_type="text/csv")
    _serve_zip(mock_api, LATEST_PATH)
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        handle = await client.public_catalog.get_transit_feed("mdb-10")
        mock_api.get(LATEST_PATH, status=401)
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.refresh_static()
        handle.close()
    assert caught.value.credentials_sent is False
    assert caught.value.url == mock_api.url(LATEST_PATH)


async def test_a_close_while_the_dataset_get_waits_returns_false_on_a_401(
    mock_api: MockApi,
) -> None:
    # As for any other library error after the close (see test_cancel_safety).
    _serve_zip(mock_api)
    async with MobilityFeedsClient() as client:
        handle = await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH), headers={"X-Key": "k"}
        )
        arrived, answer, respond = _held_answer(401)
        mock_api.get(STATIC_PATH, respond=respond)
        refresh = asyncio.create_task(handle.refresh_static())
        await arrived.wait()
        handle.close()
        answer.set()
        assert await refresh is False


# -- GBFS documents ------------------------------------------------------------------


@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_gbfs_discovery(mock_api: MockApi, status: int) -> None:
    mock_api.get(DISCOVERY_PATH, status=status)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.get_gbfs_feed_from_url(
                mock_api.url(DISCOVERY_PATH), headers={"Authorization": "Bearer t"}
            )
    assert caught.value.status == status
    assert caught.value.url == mock_api.url(DISCOVERY_PATH)
    assert caught.value.credentials_sent is True
    assert str(caught.value) == f"GBFS endpoint rejected credentials ({status})"


async def test_a_gbfs_discovery_refused_without_credentials(
    mock_api: MockApi,
) -> None:
    mock_api.get(DISCOVERY_PATH, status=401)
    async with MobilityFeedsClient() as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.get_gbfs_feed_from_url(mock_api.url(DISCOVERY_PATH))
    assert caught.value.credentials_sent is False


async def test_credentials_count_only_in_the_callers_discovery_url(
    mock_api: MockApi,
) -> None:
    # The endpoint URL carries credentials too, but as the producer's data.
    discovery = _discovery(_with_userinfo(mock_api.url(INFO_PATH)))
    mock_api.get(DISCOVERY_PATH, payload=discovery)
    mock_api.get(DISCOVERY_PATH, payload=discovery)
    mock_api.get(INFO_PATH, status=401)
    mock_api.get(DISCOVERY_PATH, status=401)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(mock_api.url(DISCOVERY_PATH))
        with pytest.raises(SourceAuthenticationError) as endpoint:
            await handle.get_system_info()
        with pytest.raises(SourceAuthenticationError) as discovery_refused:
            await client.get_gbfs_feed_from_url(
                _with_userinfo(mock_api.url(DISCOVERY_PATH))
            )
    assert endpoint.value.credentials_sent is False
    assert endpoint.value.url == mock_api.url(INFO_PATH)
    assert discovery_refused.value.credentials_sent is True


async def test_a_refused_discovery_re_read_keeps_the_last_table(
    mock_api: MockApi,
) -> None:
    mock_api.get(DISCOVERY_PATH, payload=_discovery(mock_api.url(INFO_PATH)))
    mock_api.get(DISCOVERY_PATH, status=401)
    info = {
        "last_updated": 0,
        "ttl": 0,
        "version": "2.3",
        "data": {"system_id": "sys-1", "name": "Bikes", "timezone": "UTC"},
    }
    mock_api.get(INFO_PATH, payload=info)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(mock_api.url(DISCOVERY_PATH))
        assert (await handle.get_system_info()).system_id == "sys-1"
    paths = [request.path for request in mock_api.requests]
    assert paths.count(DISCOVERY_PATH) == 2  # the re-read was asked, and refused


# -- The public catalog export -------------------------------------------------------


async def test_credentials_in_the_public_catalog_url_count(mock_api: MockApi) -> None:
    # public_catalog_url is the caller's setting.
    mock_api.get(CSV_PATH, status=401)
    url = _with_userinfo(mock_api.url(CSV_PATH))
    async with MobilityFeedsClient(public_catalog_url=url) as client:
        with pytest.raises(SourceAuthenticationError) as caught:
            await client.public_catalog.get_gtfs_feed("mdb-10")
    assert caught.value.credentials_sent is True
    assert caught.value.url == mock_api.url(CSV_PATH)
    assert str(caught.value) == "Public catalog rejected credentials (401)"
