"""Realtime outages: skip_failed_realtime and TransitFeedHandle.realtime_errors."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from aiomobilitydatabase import DataType, EntityType, GtfsRtFeed, SourceInfo
from aiomobilitydatabase.feeds import TripQuery
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import (
    FeedParseError,
    MobilityFeedsError,
    SourceAuthenticationError,
    SourceConnectionError,
)
from aiomobilitydatabase.feeds.models import ArrivalsQuery
from aiomobilitydatabase.feeds.static_index import StaticIndex
from aiomobilitydatabase.feeds.transit import (
    TransitFeedHandle,
    _detached,
    _DirectUrls,
)

from tests.feeds.fixtures import (
    TRIP_UPDATES_T1_DELAYED,
    VEHICLE_POSITIONS,
    build_gtfs_zip_bytes,
    build_trip_query_gtfs_zip_bytes,
)
from tests.feeds.handles import closing_handles
from tests.mock_server import MockApi

PB = "application/octet-stream"
STATIC_PATH = "/direct/gtfs.zip"
TU_PATH = "/direct/rt/trip_updates"
VP_PATH = "/direct/rt/vehicle_positions"
SA_PATH = "/direct/rt/alerts"
NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)  # Thursday 07:45 PDT
WINDOW = {"start": NOW, "end": NOW + timedelta(hours=1)}


@pytest.fixture
async def client() -> AsyncGenerator[MobilityFeedsClient, None]:
    async with MobilityFeedsClient() as feeds, closing_handles(feeds):
        yield feeds


async def _handle(
    mock_api: MockApi,
    client: MobilityFeedsClient,
    *,
    skip: bool,
    headers: dict[str, str] | None = None,
    vehicles: bool = False,
    alerts: bool = False,
) -> TransitFeedHandle:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
    )
    return await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=[mock_api.url(TU_PATH)],
        vehicle_positions_urls=[mock_api.url(VP_PATH)] if vehicles else None,
        service_alerts_urls=[mock_api.url(SA_PATH)] if alerts else None,
        headers=headers,
        skip_failed_realtime=skip,
    )


def _assert_recorded_as(handle: TransitFeedHandle, raised: BaseException) -> None:
    """The layer holds the raised error, copied without its traceback; the
    caller's exception keeps its own."""
    recorded = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert recorded is not None
    assert recorded is not raised
    assert type(recorded) is type(raised)
    assert recorded.args == raised.args
    assert vars(recorded) == vars(raised)
    assert recorded.__traceback__ is None
    assert raised.__traceback__ is not None


async def test_realtime_errors_start_empty_for_each_declared_layer(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True, vehicles=True)
    assert dict(handle.realtime_errors) == {
        EntityType.TRIP_UPDATES: None,
        EntityType.VEHICLE_POSITIONS: None,
    }


async def test_realtime_errors_is_read_only(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True)
    with pytest.raises(TypeError):
        handle.realtime_errors[EntityType.TRIP_UPDATES] = None  # type: ignore[index]


async def test_without_the_option_a_failed_layer_raises_and_is_recorded(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=False)
    mock_api.get(TU_PATH, status=500)
    with pytest.raises(SourceConnectionError) as raised:
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    _assert_recorded_as(handle, raised.value)


async def test_a_failed_layer_is_skipped_and_the_board_is_the_schedule(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True)
    mock_api.get(TU_PATH, status=500)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    assert not any(arrival.realtime for arrival in arrivals)
    error = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert isinstance(error, SourceConnectionError)
    assert error.status == 500


async def test_a_layer_that_recovers_clears_its_error(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True)
    mock_api.get(TU_PATH, status=500)
    await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    mock_api.get(TU_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert any(arrival.realtime for arrival in arrivals)
    assert handle.realtime_errors[EntityType.TRIP_UPDATES] is None


async def test_an_undecodable_feed_is_skipped(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True)
    mock_api.get(TU_PATH, body=b"\xff\xff not protobuf", content_type=PB)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    assert isinstance(handle.realtime_errors[EntityType.TRIP_UPDATES], FeedParseError)


async def test_one_failed_layer_leaves_the_others_up(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True, vehicles=True)
    mock_api.get(TU_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    mock_api.get(VP_PATH, status=503)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW
    )
    assert any(arrival.realtime for arrival in arrivals)
    assert all(arrival.vehicle is None for arrival in arrivals)
    assert handle.realtime_errors[EntityType.TRIP_UPDATES] is None
    assert isinstance(
        handle.realtime_errors[EntityType.VEHICLE_POSITIONS], SourceConnectionError
    )


async def test_skipped_vehicles_and_alerts_are_empty(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True, vehicles=True, alerts=True)
    mock_api.get(VP_PATH, status=500)
    mock_api.get(SA_PATH, status=500)
    assert await handle.get_vehicles() == []
    assert await handle.get_alerts() == []
    assert handle.realtime_errors[EntityType.VEHICLE_POSITIONS] is not None
    assert handle.realtime_errors[EntityType.SERVICE_ALERTS] is not None


async def test_a_rejection_without_credentials_is_skipped(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True)
    mock_api.get(TU_PATH, status=401)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceAuthenticationError
    )


async def test_a_rejection_with_headers_raises(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(
        mock_api, client, skip=True, headers={"X-Custom-Token": "abc123"}
    )
    mock_api.get(TU_PATH, status=403)
    with pytest.raises(SourceAuthenticationError) as raised:
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    _assert_recorded_as(handle, raised.value)


async def test_vehicles_with_a_working_layer_record_no_error(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True, vehicles=True)
    mock_api.get(VP_PATH, body=VEHICLE_POSITIONS, content_type=PB)
    assert {vehicle.vehicle_id for vehicle in await handle.get_vehicles()} == {
        "V1",
        "V2",
    }
    assert handle.realtime_errors[EntityType.VEHICLE_POSITIONS] is None


def _mock_static(mock_api: MockApi, zip_bytes: bytes | None = None) -> None:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(
        STATIC_PATH,
        body=zip_bytes or build_gtfs_zip_bytes(),
        content_type="application/zip",
    )


def _requests_to(mock_api: MockApi, path: str) -> int:
    return sum(1 for request in mock_api.requests if request.path == path)


def _rt_feed(
    url: str | None,
    auth_type: int = 0,
    key_name: str | None = None,
    entity_type: EntityType = EntityType.TRIP_UPDATES,
) -> GtfsRtFeed:
    return GtfsRtFeed(
        id=f"rt-{entity_type.name}-{auth_type}",
        data_type=DataType.GTFS_RT,
        entity_types=(entity_type,),
        source_info=SourceInfo(
            producer_url=url,
            authentication_type=auth_type,
            api_key_parameter_name=key_name,
        ),
    )


KeyedHandleFactory = Callable[..., TransitFeedHandle]


@pytest.fixture
def keyed_handle(
    client: MobilityFeedsClient, tmp_path: Path
) -> Iterator[KeyedHandleFactory]:
    """Build a skipping handle holding an api_key over the given sources."""
    handles: list[TransitFeedHandle] = []

    def build(*feeds: GtfsRtFeed) -> TransitFeedHandle:
        path = tmp_path / "feed.zip"
        path.write_bytes(build_gtfs_zip_bytes())
        index = StaticIndex.build(path, ":memory:", "ds", None)
        handle = TransitFeedHandle(
            client,
            None,
            list(feeds),
            index,
            "secret",
            direct=_DirectUrls(static_url="https://e.com/g.zip", headers=None),
            skip_failed_realtime=True,
        )
        handles.append(handle)
        return handle

    yield build
    for handle in handles:
        handle.close()


async def test_a_rejection_of_a_key_that_was_sent_raises(
    mock_api: MockApi,
    keyed_handle: KeyedHandleFactory,
) -> None:
    handle = keyed_handle(_rt_feed(mock_api.url(TU_PATH), 2, "X-Key"))
    mock_api.get(TU_PATH, status=401)
    with pytest.raises(SourceAuthenticationError) as raised:
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    [request] = [r for r in mock_api.requests if r.path == TU_PATH]
    assert request.headers["X-Key"] == "secret"
    _assert_recorded_as(handle, raised.value)


async def test_a_rejection_of_a_source_that_got_no_key_is_skipped(
    mock_api: MockApi,
    keyed_handle: KeyedHandleFactory,
) -> None:
    handle = keyed_handle(_rt_feed(mock_api.url(TU_PATH), 0, None))
    mock_api.get(TU_PATH, status=403)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    error = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert isinstance(error, SourceAuthenticationError)
    assert error.__traceback__ is None


async def test_a_layer_with_one_failed_source_uses_the_other(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _mock_static(mock_api)
    handle = await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=[mock_api.url(TU_PATH), mock_api.url("/direct/rt/tu2")],
        skip_failed_realtime=True,
    )
    mock_api.get(TU_PATH, body=TRIP_UPDATES_T1_DELAYED, content_type=PB)
    mock_api.get("/direct/rt/tu2", status=500)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert any(arrival.realtime for arrival in arrivals)
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceConnectionError
    )


async def test_layers_failed_by_one_request_hold_errors_of_their_own(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    """One failed bundled source fails both layers, replayed from the memo
    for the second; each still holds a new exception, so a note added to
    one doesn't show on the other."""
    _mock_static(mock_api)
    url = mock_api.url(TU_PATH)
    handle = await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=[url],
        vehicle_positions_urls=[url],
        skip_failed_realtime=True,
    )
    mock_api.get(TU_PATH, status=503)
    await handle.get_arrivals([ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW)
    assert _requests_to(mock_api, TU_PATH) == 1
    trips = handle.realtime_errors[EntityType.TRIP_UPDATES]
    vehicles = handle.realtime_errors[EntityType.VEHICLE_POSITIONS]
    assert isinstance(trips, SourceConnectionError)
    assert isinstance(vehicles, SourceConnectionError)
    assert trips is not vehicles
    assert type(trips) is type(vehicles)
    assert trips.args == vehicles.args
    assert vars(trips) == vars(vehicles)
    assert trips.__traceback__ is None
    assert vehicles.__traceback__ is None
    trips.add_note("seen")
    assert not hasattr(vehicles, "__notes__")


async def test_a_failed_bundled_url_is_fetched_once_per_call(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _mock_static(mock_api)
    url = mock_api.url(TU_PATH)
    handle = await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=[url],
        vehicle_positions_urls=[url],
        skip_failed_realtime=True,
    )
    mock_api.get(TU_PATH, status=500)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW
    )
    assert arrivals
    assert _requests_to(mock_api, TU_PATH) == 1
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceConnectionError
    )
    assert isinstance(
        handle.realtime_errors[EntityType.VEHICLE_POSITIONS], SourceConnectionError
    )


async def test_a_refused_connection_is_skipped_and_recorded(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _mock_static(mock_api)
    handle = await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=["http://127.0.0.1:1/rt"],
        skip_failed_realtime=True,
    )
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceConnectionError
    )


async def test_upcoming_trips_fall_back_to_the_schedule(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    _mock_static(mock_api, build_trip_query_gtfs_zip_bytes())
    handle = await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=[mock_api.url(TU_PATH)],
        skip_failed_realtime=True,
    )
    mock_api.get(TU_PATH, status=500)
    [trips] = await handle.get_upcoming_trips(
        [TripQuery("S1", "S3")], start=NOW, end=NOW + timedelta(hours=1)
    )
    assert [trip.trip_id for trip in trips] == ["T1"]
    assert not trips[0].realtime
    assert handle.realtime_errors[EntityType.TRIP_UPDATES] is not None


async def test_a_vehicles_layer_that_recovers_clears_its_error(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _handle(mock_api, client, skip=True, vehicles=True)
    mock_api.get(VP_PATH, status=500)
    await handle.get_vehicles()
    assert handle.realtime_errors[EntityType.VEHICLE_POSITIONS] is not None
    mock_api.get(VP_PATH, body=VEHICLE_POSITIONS, content_type=PB)
    assert await handle.get_vehicles()
    assert handle.realtime_errors[EntityType.VEHICLE_POSITIONS] is None


async def test_a_failure_is_remembered_only_for_the_same_request(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory
) -> None:
    url = mock_api.url(TU_PATH)
    handle = keyed_handle(
        _rt_feed(url, 0, None, EntityType.TRIP_UPDATES),
        _rt_feed(url, 2, "X-Key", EntityType.VEHICLE_POSITIONS),
    )
    mock_api.get(TU_PATH, status=401)
    mock_api.get(TU_PATH, body=VEHICLE_POSITIONS, content_type=PB)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW
    )
    assert arrivals
    requests = [r for r in mock_api.requests if r.path == TU_PATH]
    assert len(requests) == 2
    assert "X-Key" not in requests[0].headers
    assert requests[1].headers["X-Key"] == "secret"
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceAuthenticationError
    )
    assert handle.realtime_errors[EntityType.VEHICLE_POSITIONS] is None


async def test_a_feed_without_a_producer_url_is_not_a_layer(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory
) -> None:
    handle = keyed_handle(
        _rt_feed(mock_api.url(TU_PATH)),
        _rt_feed(None, entity_type=EntityType.VEHICLE_POSITIONS),
    )
    assert dict(handle.realtime_errors) == {EntityType.TRIP_UPDATES: None}


async def test_a_failure_does_not_speak_for_a_differently_sent_request(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory
) -> None:
    url = mock_api.url(TU_PATH)
    handle = keyed_handle(
        # "Host" can't carry a key, so building this request fails locally.
        _rt_feed(url, 2, "Host", EntityType.TRIP_UPDATES),
        _rt_feed(url, 2, "X-Key", EntityType.VEHICLE_POSITIONS),
    )
    mock_api.get(TU_PATH, body=VEHICLE_POSITIONS, content_type=PB)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW
    )
    assert arrivals
    [request] = [r for r in mock_api.requests if r.path == TU_PATH]
    assert request.headers["X-Key"] == "secret"
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceConnectionError
    )
    assert handle.realtime_errors[EntityType.VEHICLE_POSITIONS] is None


def _with_userinfo(url: str, userinfo: str = "user:secret") -> str:
    return url.replace("http://", f"http://{userinfo}@", 1)


async def _url_handle(
    mock_api: MockApi,
    client: MobilityFeedsClient,
    url: str,
    *,
    vehicles: bool = False,
) -> TransitFeedHandle:
    _mock_static(mock_api)
    return await client.get_transit_feed_from_urls(
        mock_api.url(STATIC_PATH),
        trip_updates_urls=[url],
        vehicle_positions_urls=[url] if vehicles else None,
        skip_failed_realtime=True,
    )


@pytest.mark.parametrize("userinfo", ["user:secret", "user", ":secret"])
async def test_a_rejection_of_credentials_in_a_callers_url_raises(
    mock_api: MockApi, client: MobilityFeedsClient, userinfo: str
) -> None:
    """Only the caller can fix credentials it wrote into its own URL."""
    handle = await _url_handle(
        mock_api, client, _with_userinfo(mock_api.url(TU_PATH), userinfo)
    )
    mock_api.get(TU_PATH, status=401)
    with pytest.raises(SourceAuthenticationError):
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    [request] = [r for r in mock_api.requests if r.path == TU_PATH]
    assert request.headers["Authorization"].startswith("Basic ")
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceAuthenticationError
    )


async def test_a_rejection_of_a_callers_url_without_credentials_is_skipped(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _url_handle(mock_api, client, mock_api.url(TU_PATH))
    mock_api.get(TU_PATH, status=401)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceAuthenticationError
    )


async def test_an_outage_of_a_callers_url_with_credentials_is_skipped(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _url_handle(mock_api, client, _with_userinfo(mock_api.url(TU_PATH)))
    mock_api.get(TU_PATH, status=503)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    error = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert isinstance(error, SourceConnectionError)
    assert error.status == 503


async def test_credentials_in_a_catalog_producer_url_are_data(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory
) -> None:
    """A producer_url from catalog or export data is not the caller's
    credential, whatever it holds: its rejection is skipped."""
    handle = keyed_handle(_rt_feed(_with_userinfo(mock_api.url(TU_PATH))))
    mock_api.get(TU_PATH, status=401)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    [request] = [r for r in mock_api.requests if r.path == TU_PATH]
    assert request.headers["Authorization"].startswith("Basic ")
    assert isinstance(
        handle.realtime_errors[EntityType.TRIP_UPDATES], SourceAuthenticationError
    )


async def test_a_rejected_bundled_url_with_credentials_raises_on_one_request(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    handle = await _url_handle(
        mock_api, client, _with_userinfo(mock_api.url(TU_PATH)), vehicles=True
    )
    mock_api.get(TU_PATH, status=401)
    with pytest.raises(SourceAuthenticationError):
        await handle.get_arrivals([ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW)
    assert _requests_to(mock_api, TU_PATH) == 1


@pytest.mark.parametrize(
    ("status", "error_type"),
    [(401, SourceAuthenticationError), (503, SourceConnectionError)],
)
async def test_a_remembered_failure_is_skipped_as_the_first_was(
    mock_api: MockApi,
    client: MobilityFeedsClient,
    status: int,
    error_type: type[Exception],
) -> None:
    """A failure replayed for the next layer gets the first one's decision:
    a rejection of a URL without credentials, or an outage of one with
    them, is skipped for both layers, on one request."""
    url = mock_api.url(TU_PATH)
    handle = await _url_handle(
        mock_api,
        client,
        url if status == 401 else _with_userinfo(url),
        vehicles=True,
    )
    mock_api.get(TU_PATH, status=status)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW
    )
    assert arrivals
    assert _requests_to(mock_api, TU_PATH) == 1
    assert isinstance(handle.realtime_errors[EntityType.TRIP_UPDATES], error_type)
    assert isinstance(handle.realtime_errors[EntityType.VEHICLE_POSITIONS], error_type)


def _feeds_error_types() -> list[type[MobilityFeedsError]]:
    found: list[type[MobilityFeedsError]] = []
    pending: list[type[MobilityFeedsError]] = [MobilityFeedsError]
    while pending:
        cls = pending.pop()
        found.append(cls)
        pending.extend(cls.__subclasses__())
    return found


@pytest.mark.parametrize("error_type", _feeds_error_types())
def test_every_feeds_error_is_kept_faithfully(
    error_type: type[MobilityFeedsError],
) -> None:
    """realtime_errors keeps a raised error as a copy: every feeds error
    type must copy to the same type, message, fields, cause and context."""
    cause = ValueError("cause")
    original: MobilityFeedsError | None = None
    try:
        try:
            raise KeyError("context")
        except KeyError:
            raise error_type("failed") from cause
    except MobilityFeedsError as caught:
        original = caught
    assert original is not None
    original.add_note("a note")
    if hasattr(original, "status"):
        original.status = 401
    if hasattr(original, "url"):
        original.url = "http://example.com/rt"
    if hasattr(original, "credentials_sent"):
        original.credentials_sent = True
    detached = _detached(original)
    assert type(detached) is error_type
    assert detached is not original
    assert detached.args == original.args
    assert vars(detached) == vars(original)
    assert detached.__cause__ is cause
    assert isinstance(detached.__context__, KeyError)
    assert detached.__suppress_context__ is True
    assert detached.__traceback__ is None
    assert original.__traceback__ is not None
    # A note the caller adds afterwards stays off the stored copy.
    original.add_note("a later note")
    assert detached.__notes__ == ["a note"]


CDN_PATH = "/cdn/rt/trip_updates"


def _elsewhere(url: str) -> str:
    """The same mock server under another origin (another host name)."""
    assert "127.0.0.1" in url
    return url.replace("127.0.0.1", "localhost")


def _redirect_to_a_rejection(mock_api: MockApi, *, cross_origin: bool) -> None:
    target = mock_api.url(CDN_PATH)
    location = _elsewhere(target) if cross_origin else CDN_PATH
    mock_api.get(TU_PATH, status=302, headers={"Location": location})
    mock_api.get(CDN_PATH, status=403)


async def _keyed_rejection_handle(
    mock_api: MockApi,
    keyed_handle: KeyedHandleFactory,
    client: MobilityFeedsClient,
    credential: str,
) -> TransitFeedHandle:
    """A skipping handle whose one realtime source sends ``credential``."""
    url = mock_api.url(TU_PATH)
    if credential == "header key":
        return keyed_handle(_rt_feed(url, 2, "X-Key"))
    if credential == "query key":
        return keyed_handle(_rt_feed(url, 1, "key"))
    if credential == "headers":
        _mock_static(mock_api)
        return await client.get_transit_feed_from_urls(
            mock_api.url(STATIC_PATH),
            trip_updates_urls=[url],
            headers={"Authorization": "Bearer abc123"},
            skip_failed_realtime=True,
        )
    assert credential == "url credentials"
    return await _url_handle(mock_api, client, _with_userinfo(url))


def _rejected_request(mock_api: MockApi) -> dict[str, str]:
    [request] = [r for r in mock_api.requests if r.path == CDN_PATH]
    return {name.lower(): value for name, value in request.headers.items()}


CREDENTIALS = ["header key", "query key", "headers", "url credentials"]


@pytest.mark.parametrize("credential", CREDENTIALS)
async def test_a_rejection_from_another_origin_the_credentials_never_reached_is_skipped(
    mock_api: MockApi,
    keyed_handle: KeyedHandleFactory,
    client: MobilityFeedsClient,
    credential: str,
) -> None:
    """A hop to another origin sheds the caller's credentials, so its 403
    is no rejection of them: the caller can't fix it by changing them."""
    handle = await _keyed_rejection_handle(mock_api, keyed_handle, client, credential)
    _redirect_to_a_rejection(mock_api, cross_origin=True)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    rejected = _rejected_request(mock_api)
    assert not {"x-key", "authorization"} & rejected.keys()
    assert [r.query for r in mock_api.requests if r.path == CDN_PATH] == [{}]
    error = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert isinstance(error, SourceAuthenticationError)
    assert error.status == 403
    assert error.credentials_sent is False


@pytest.mark.parametrize("credential", ["header key", "headers", "url credentials"])
async def test_a_same_origin_rejection_of_credentials_carried_there_raises(
    mock_api: MockApi,
    keyed_handle: KeyedHandleFactory,
    client: MobilityFeedsClient,
    credential: str,
) -> None:
    """Within their origin a redirect keeps header credentials and a URL's,
    so a 403 there rejects them."""
    handle = await _keyed_rejection_handle(mock_api, keyed_handle, client, credential)
    _redirect_to_a_rejection(mock_api, cross_origin=False)
    with pytest.raises(SourceAuthenticationError) as raised:
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert raised.value.credentials_sent is True
    assert {"x-key", "authorization"} & _rejected_request(mock_api).keys()


async def test_a_query_key_is_left_behind_by_a_redirect_not_repeating_it(
    mock_api: MockApi,
    keyed_handle: KeyedHandleFactory,
    client: MobilityFeedsClient,
) -> None:
    """A Location replaces the URL, query and key with it: a 403 from the
    same origin rejects a request that carried no key, and is skipped."""
    handle = await _keyed_rejection_handle(mock_api, keyed_handle, client, "query key")
    _redirect_to_a_rejection(mock_api, cross_origin=False)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    [first] = [r for r in mock_api.requests if r.path == TU_PATH]
    assert first.query == {"key": "secret"}
    assert [r.query for r in mock_api.requests if r.path == CDN_PATH] == [{}]
    error = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert isinstance(error, SourceAuthenticationError)
    assert error.credentials_sent is False


async def test_a_query_key_sent_and_rejected_raises(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory
) -> None:
    handle = keyed_handle(_rt_feed(mock_api.url(TU_PATH), 1, "key"))
    mock_api.get(TU_PATH, status=401)
    with pytest.raises(SourceAuthenticationError) as raised:
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert raised.value.credentials_sent is True
    [request] = [r for r in mock_api.requests if r.path == TU_PATH]
    assert request.query == {"key": "secret"}


async def test_a_remembered_rejection_keeps_whether_credentials_went(
    mock_api: MockApi, client: MobilityFeedsClient
) -> None:
    """A failure replayed for the next layer carries the flag the request
    recorded: a cross-origin 403 left both layers skipped, on one fetch."""
    url = _with_userinfo(mock_api.url(TU_PATH))
    handle = await _url_handle(mock_api, client, url, vehicles=True)
    _redirect_to_a_rejection(mock_api, cross_origin=True)
    [arrivals] = await handle.get_arrivals(
        [ArrivalsQuery(["S1"])], with_vehicles=True, **WINDOW
    )
    assert arrivals
    assert _requests_to(mock_api, TU_PATH) == 1
    for layer in (EntityType.TRIP_UPDATES, EntityType.VEHICLE_POSITIONS):
        error = handle.realtime_errors[layer]
        assert isinstance(error, SourceAuthenticationError)
        assert error.credentials_sent is False


@pytest.mark.parametrize("cross_origin", [False, True])
async def test_a_query_key_a_location_repeats_arrives_and_its_rejection_raises(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory, cross_origin: bool
) -> None:
    """A Location echoing the key's name and exact value sends the caller's
    key on, to any origin: a 403 there rejects it."""
    handle = keyed_handle(_rt_feed(mock_api.url(TU_PATH), 1, "key"))
    target = f"{mock_api.url(CDN_PATH)}?key=secret"
    location = _elsewhere(target) if cross_origin else f"{CDN_PATH}?key=secret"
    mock_api.get(TU_PATH, status=302, headers={"Location": location})
    mock_api.get(CDN_PATH, status=403)
    with pytest.raises(SourceAuthenticationError) as raised:
        await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert raised.value.credentials_sent is True
    assert [r.query for r in mock_api.requests if r.path == CDN_PATH] == [
        {"key": "secret"}
    ]


@pytest.mark.parametrize("query", ["key=other", "apikey=secret", "Key=secret"])
async def test_a_location_naming_another_key_sends_none_of_the_callers(
    mock_api: MockApi, keyed_handle: KeyedHandleFactory, query: str
) -> None:
    """Only the key's exact name and value count: another value, or the
    value under another name, is the producer's, and its 403 is skipped."""
    handle = keyed_handle(_rt_feed(mock_api.url(TU_PATH), 1, "key"))
    location = f"{CDN_PATH}?{query}"
    mock_api.get(TU_PATH, status=302, headers={"Location": location})
    mock_api.get(CDN_PATH, status=403)
    [arrivals] = await handle.get_arrivals([ArrivalsQuery(["S1"])], **WINDOW)
    assert arrivals
    error = handle.realtime_errors[EntityType.TRIP_UPDATES]
    assert isinstance(error, SourceAuthenticationError)
    assert error.credentials_sent is False
