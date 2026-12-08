"""refresh_static(check_listing=True): the listing's lasting answers raise."""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest

from aiomobilitydatabase.exceptions import MobilityDatabaseNotFoundError
from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import (
    PublicCatalogParseError,
    SourceAuthenticationError,
    SourceConnectionError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
)
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import (
    GTFS_FEED,
    build_gtfs_zip_bytes,
    build_sample_feed_zip_bytes,
    with_base,
)
from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, GTFS_RT_ROW, export
from tests.feeds.test_transit_vehicles_alerts import _mock_catalog
from tests.mock_server import MockApi

CSV_PATH = "/feeds_v2.csv"
LATEST_PATH = "/mdb-10/latest.zip"
MOVED_PATH = "/mdb-10/moved.zip"
DIRECT_PATH = "/direct/gtfs.zip"


def _listing(mock_api: MockApi, *rows: dict[str, str]) -> None:
    """Serve an export no cache may reuse unrevalidated: each read asks."""
    mock_api.get(
        CSV_PATH,
        body=export(*rows),
        content_type="text/csv",
        headers={"Cache-Control": "no-cache"},
    )


def _static(mock_api: MockApi, path: str = LATEST_PATH, **cells: str) -> dict[str, str]:
    return {**GTFS_ROW, "urls.latest": mock_api.url(path), **cells}


def _zip(mock_api: MockApi, path: str, etag: str, body: bytes | None = None) -> None:
    mock_api.head(path, headers={"ETag": etag})
    mock_api.get(
        path,
        body=body if body is not None else build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": etag},
    )


def _gets(mock_api: MockApi, path: str, since: int = 0) -> int:
    return sum(
        1
        for request in mock_api.requests[since:]
        if request.method in {"GET", "HEAD"} and request.path == path
    )


@pytest.fixture
async def public(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        _listing(mock_api, _static(mock_api), GTFS_RT_ROW, GBFS_ROW)
        _zip(mock_api, LATEST_PATH, '"d1"')
        handle = await client.public_catalog.get_transit_feed("mdb-10")
        try:
            yield handle
        finally:
            handle.close()


async def test_by_default_the_listing_is_not_read(
    mock_api: MockApi, public: TransitFeedHandle
) -> None:
    """0.10.0's refresh: the hosted copy alone, even for a feed gone from
    the listing."""
    _listing(mock_api, GBFS_ROW)
    for _refresh in range(2):
        mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    sent = len(mock_api.requests)
    assert await public.refresh_static() is False
    assert await public.refresh_static(check_listing=False) is False
    assert _gets(mock_api, CSV_PATH, sent) == 0


async def test_a_feed_still_listed_is_revalidated(
    mock_api: MockApi, public: TransitFeedHandle
) -> None:
    _listing(mock_api, _static(mock_api), GTFS_RT_ROW)
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    sent = len(mock_api.requests)
    assert await public.refresh_static(check_listing=True) is False
    assert _gets(mock_api, CSV_PATH, sent) == 1
    assert _gets(mock_api, LATEST_PATH, sent) == 1  # the HEAD


@pytest.mark.parametrize(
    ("rows", "error", "message"),
    [
        pytest.param(
            [GTFS_RT_ROW, GBFS_ROW],
            MobilityDatabaseNotFoundError,
            "mdb-10 is no longer listed",
            id="not-listed",
        ),
        pytest.param(
            [{**GBFS_ROW, "id": "mdb-10"}],
            WrongFeedTypeError,
            "mdb-10 is listed as GBFS, not GTFS",
            id="listed-as-gbfs",
        ),
        pytest.param(
            [{**GTFS_RT_ROW, "id": "mdb-10"}],
            WrongFeedTypeError,
            "mdb-10 is listed as GTFS Realtime, not GTFS",
            id="listed-as-gtfs-realtime",
        ),
        pytest.param(
            [{**GTFS_ROW, "urls.latest": ""}],
            StaticDataUnavailableError,
            "no hosted static dataset",
            id="no-hosted-copy",
        ),
    ],
)
async def test_a_lasting_answer_raises_before_the_hosted_copy_is_asked(
    mock_api: MockApi,
    public: TransitFeedHandle,
    rows: list[dict[str, str]],
    error: type[Exception],
    message: str,
) -> None:
    _listing(mock_api, *rows)
    sent = len(mock_api.requests)
    with pytest.raises(error, match=message):
        await public.refresh_static(check_listing=True)
    assert _gets(mock_api, LATEST_PATH, sent) == 0
    assert {stop.id for stop in public.stops} == {"S1", "S2", "S3", "ST1"}


@pytest.mark.parametrize(
    ("status", "body", "error"),
    [
        pytest.param(500, "boom", SourceConnectionError, id="export-500"),
        pytest.param(404, "gone", SourceConnectionError, id="export-404"),
        pytest.param(403, "no", SourceAuthenticationError, id="export-403"),
        pytest.param(
            200, "<html>nope</html>", PublicCatalogParseError, id="unreadable-export"
        ),
    ],
)
async def test_a_listing_that_can_t_be_read_raises_its_passing_error(
    mock_api: MockApi,
    public: TransitFeedHandle,
    status: int,
    body: str,
    error: type[Exception],
) -> None:
    """The export failing says nothing about the feed: its own (passing)
    error, never a lasting one, and the hosted copy isn't asked."""
    mock_api.get(CSV_PATH, status=status, body=body, content_type="text/csv")
    sent = len(mock_api.requests)
    with pytest.raises(error) as raised:
        await public.refresh_static(check_listing=True)
    assert not isinstance(
        raised.value,
        (MobilityDatabaseNotFoundError, StaticDataUnavailableError, WrongFeedTypeError),
    )
    assert _gets(mock_api, LATEST_PATH, sent) == 0
    if isinstance(raised.value, SourceAuthenticationError):
        assert raised.value.credentials_sent is False


async def test_a_malformed_hosted_url_is_refused(
    mock_api: MockApi, public: TransitFeedHandle
) -> None:
    _listing(mock_api, {**GTFS_ROW, "urls.latest": "file:///etc/passwd"})
    with pytest.raises(SourceConnectionError, match="hosted GTFS dataset URL"):
        await public.refresh_static(check_listing=True)


async def test_a_moved_hosted_copy_is_followed(
    mock_api: MockApi, public: TransitFeedHandle
) -> None:
    """The listing's urls.latest is the copy revalidated, from then on."""
    old_stops = {stop.id for stop in public.stops}
    _listing(mock_api, _static(mock_api, MOVED_PATH))
    _zip(mock_api, MOVED_PATH, '"d2"', build_sample_feed_zip_bytes())
    sent = len(mock_api.requests)
    assert await public.refresh_static(check_listing=True) is True
    assert _gets(mock_api, LATEST_PATH, sent) == 0
    assert {stop.id for stop in public.stops} != old_stops
    mock_api.head(MOVED_PATH, headers={"ETag": '"d2"'})
    sent = len(mock_api.requests)
    assert await public.refresh_static() is False
    assert _gets(mock_api, MOVED_PATH, sent) == 1


async def test_a_closed_handle_reads_no_listing(
    mock_api: MockApi, public: TransitFeedHandle
) -> None:
    public.close()
    sent = len(mock_api.requests)
    assert await public.refresh_static(check_listing=True) is False
    assert len(mock_api.requests) == sent


@pytest.mark.parametrize("listed", [True, False], ids=["listed", "not-listed"])
async def test_a_close_during_the_listing_read_stops_the_refresh(
    mock_api: MockApi,
    public: TransitFeedHandle,
    monkeypatch: pytest.MonkeyPatch,
    listed: bool,
) -> None:
    """Closed while the listing is read: no request for the hosted copy,
    and no error the listing's answer would raise -- False."""
    catalog = public._client.public_catalog
    read = catalog._latest_url

    async def closing(feed_id: str) -> str:
        public.close()
        return await read(feed_id)

    monkeypatch.setattr(catalog, "_latest_url", closing)
    _listing(mock_api, _static(mock_api) if listed else GBFS_ROW)
    sent = len(mock_api.requests)
    assert await public.refresh_static(check_listing=True) is False
    assert _gets(mock_api, LATEST_PATH, sent) == 0


async def test_a_direct_handle_has_no_listing_to_check(mock_api: MockApi) -> None:
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        _zip(mock_api, DIRECT_PATH, '"v1"')
        handle = await client.get_transit_feed_from_urls(mock_api.url(DIRECT_PATH))
        try:
            mock_api.head(DIRECT_PATH, headers={"ETag": '"v1"'})
            sent = len(mock_api.requests)
            assert await handle.refresh_static(check_listing=True) is False
            assert _gets(mock_api, CSV_PATH, sent) == 0
        finally:
            handle.close()


async def test_a_catalog_handle_without_a_hosted_dataset_raises(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """The catalog API's record is re-read on every refresh; with
    check_listing, one with no hosted dataset raises as opening would."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    unhosted = with_base(GTFS_FEED, mock_api.url())
    unhosted["latest_dataset"] = {**unhosted["latest_dataset"], "hosted_url": None}
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=unhosted)
    assert await handle.refresh_static() is False
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=unhosted)
    with pytest.raises(StaticDataUnavailableError, match="no hosted static dataset"):
        await handle.refresh_static(check_listing=True)
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, mock_api.url()))
    assert await handle.refresh_static(check_listing=True) is False
