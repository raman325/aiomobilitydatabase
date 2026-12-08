"""WrongFeedTypeError and StaticDataInterruptedError: what and where from."""

from __future__ import annotations

import sqlite3

import pytest

from aiomobilitydatabase.feeds import (
    FeedClosedError,
    FeedParseError,
    MobilityFeedsClient,
    MobilityFeedsError,
    PublicCatalogParseError,
    StaticDataInterruptedError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
)

from tests.feeds.fixtures import GBFS_FEED, TOKEN_RESPONSE, with_base
from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, export
from tests.mock_server import MockApi

CSV_PATH = "/feeds_v2.csv"


def test_wrong_feed_type_is_a_feeds_error_and_still_a_value_error() -> None:
    assert issubclass(WrongFeedTypeError, MobilityFeedsError)
    assert issubclass(WrongFeedTypeError, ValueError)


def test_interrupted_is_a_passing_kind_of_unavailable() -> None:
    assert issubclass(StaticDataInterruptedError, StaticDataUnavailableError)


def test_a_closed_handle_is_a_feeds_error_and_still_sqlite3s() -> None:
    assert issubclass(FeedClosedError, MobilityFeedsError)
    assert issubclass(FeedClosedError, sqlite3.ProgrammingError)


def test_an_unreadable_export_is_still_a_feed_parse_error() -> None:
    assert issubclass(PublicCatalogParseError, FeedParseError)
    err = PublicCatalogParseError("unreadable", url="https://example.com/x.csv")
    assert err.url == "https://example.com/x.csv"


async def test_a_gbfs_id_from_the_api_is_the_wrong_feed_type(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get(
        "/v1/feeds/gbfs-1",
        payload=with_base({**GBFS_FEED, "id": "gbfs-1"}, mock_api.url()),
    )
    with pytest.raises(WrongFeedTypeError, match="get_gbfs_feed"):
        await feeds_client.get_transit_feed("gbfs-1")


async def test_a_gbfs_id_from_the_export_is_the_wrong_feed_type(
    mock_api: MockApi,
) -> None:
    mock_api.get(CSV_PATH, body=export(GTFS_ROW, GBFS_ROW), content_type="text/csv")
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        with pytest.raises(WrongFeedTypeError, match="get_gbfs_feed_from_url"):
            await client.public_catalog.get_transit_feed("gbfs-citibike")
