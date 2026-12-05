"""Realtime outages: skip_failed_realtime and TransitFeedHandle.realtime_errors."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import pytest

from aiomobilitydatabase import EntityType
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import (
    FeedParseError,
    SourceAuthenticationError,
    SourceConnectionError,
)
from aiomobilitydatabase.feeds.models import ArrivalsQuery
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import (
    TRIP_UPDATES_T1_DELAYED,
    VEHICLE_POSITIONS,
    build_gtfs_zip_bytes,
)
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
    async with MobilityFeedsClient() as feeds:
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
    assert handle.realtime_errors[EntityType.TRIP_UPDATES] is raised.value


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
    assert handle.realtime_errors[EntityType.TRIP_UPDATES] is raised.value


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
