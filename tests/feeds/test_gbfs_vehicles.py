"""Tests for GBFS free-floating vehicles and circular-zone filtering."""

import copy
from datetime import UTC, datetime, timedelta, timezone

import pytest

from aiomobilitydatabase.feeds import GbfsVehicle
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.gbfs import _record_id
from aiomobilitydatabase.feeds.geo import Circle

from tests.feeds.fixtures import (
    FREE_BIKE_STATUS_23,
    GBFS_FEED,
    TOKEN_RESPONSE,
    VEHICLE_STATUS_30,
    with_base,
)
from tests.mock_server import MockApi


async def test_vehicles_23_and_zone_filter(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    # Two reads: the fixture's last_updated is long past, so its ttl has
    # already run out and the zoned call fetches again.
    for _ in range(2):
        mock_api.get("/gbfs/free_bike_status.json", payload=FREE_BIKE_STATUS_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    all_vehicles = await handle.get_vehicles()
    assert {v.id for v in all_vehicles} == {"b1", "b2"}
    by_id = {v.id: v for v in all_vehicles}
    # 2.x free_bike_status rental_uris pass through; absent stays None.
    assert by_id["b1"].rental_uris == {
        "android": "https://example.com/app?bike=b1&platform=android",
        "ios": "https://example.com/app?bike=b1&platform=ios",
    }
    assert by_id["b2"].rental_uris is None
    zoned = await handle.get_vehicles(
        zone=Circle(latitude=34.05, longitude=-118.25, radius_m=500)
    )
    assert [v.id for v in zoned] == ["b1"]  # b2 is ~17 km away


async def test_vehicles_30_uses_vehicle_status(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    feed_30 = with_base(GBFS_FEED, base)
    feed_30["versions"] = [
        {
            "version": "3.0",
            "source": "gbfs_versions",
            "endpoints": [
                {"name": "vehicle_status", "url": f"{base}/gbfs3/vehicle_status.json"},
            ],
        }
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed_30)
    mock_api.get("/gbfs3/vehicle_status.json", payload=VEHICLE_STATUS_30)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    vehicles = await handle.get_vehicles()
    assert vehicles[0].id == "v1"
    assert vehicles[0].vehicle_type_id == "scooter"
    assert vehicles[0].current_range_m == 12_000.0
    # 3.x vehicle_status rental_uris pass through identically to 2.x.
    assert vehicles[0].rental_uris == {
        "android": "https://example.com/app?vehicle=v1&platform=android",
        "ios": "https://example.com/app?vehicle=v1&platform=ios",
        "web": "https://example.com/vehicles/v1",
    }


async def test_vehicles_absent_endpoint_returns_empty(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    stations_only = with_base(GBFS_FEED, base)
    stations_only["versions"][0]["endpoints"] = [
        {"name": "station_information", "url": f"{base}/gbfs/station_information.json"},
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=stations_only)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert await handle.get_vehicles() == []


async def test_vehicle_flags_coerce_like_station_flags(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A vehicle's is_reserved/is_disabled go through the same coercion as
    the station flags: bool("false") is True in Python, so a string flag is
    UNKNOWN (None) rather than a truthy string on a bool-typed field.
    """
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    mock_api.get(
        "/gbfs/free_bike_status.json",
        payload={
            "ttl": 60,
            "data": {
                "bikes": [
                    {
                        "bike_id": "stringy",
                        "lat": 34.05,
                        "lon": -118.25,
                        "is_reserved": "false",
                        "is_disabled": "true",
                    },
                    {
                        "bike_id": "numeric",
                        "lat": 34.05,
                        "lon": -118.25,
                        "is_reserved": 1,
                        "is_disabled": 0,
                    },
                ]
            },
        },
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {v.id: v for v in await handle.get_vehicles()}
    assert by_id["stringy"].is_reserved is None
    assert by_id["stringy"].is_disabled is None
    assert by_id["numeric"].is_reserved is True
    assert by_id["numeric"].is_disabled is False


async def test_vehicles_without_an_id_are_skipped(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """str(row.get("bike_id")) synthesized the literal id "None" for an
    id-less row, and those synthetic ids COLLIDE: two id-less rows became
    two vehicles with the same id. Such rows are dropped instead.
    """
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    mock_api.get(
        "/gbfs/free_bike_status.json",
        payload={
            "ttl": 60,
            "data": {
                "bikes": [
                    {"lat": 34.05, "lon": -118.25},
                    {"bike_id": None, "lat": 34.05, "lon": -118.25},
                    {"bike_id": "", "lat": 34.05, "lon": -118.25},
                    {"bike_id": "real", "lat": 34.05, "lon": -118.25},
                ]
            },
        },
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert [v.id for v in await handle.get_vehicles()] == ["real"]


async def test_vehicle_full_surface(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """The docking and freshness fields a free-floating row can carry.

    last_reported in particular: without it a consumer cannot tell a
    vehicle that moved a second ago from one whose position is hours old.
    """
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    mock_api.get("/gbfs/free_bike_status.json", payload=FREE_BIKE_STATUS_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {vehicle.id: vehicle for vehicle in await handle.get_vehicles()}
    full = by_id["b1"]
    assert full.current_fuel_percent == 0.62
    assert full.last_reported == datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC)
    assert full.station_id == "st1"
    assert full.home_station_id == "st2"
    assert full.pricing_plan_id == "plan-a"
    # A row that carries none of them stays None rather than guessing.
    sparse = by_id["b2"]
    assert sparse.last_reported is None
    assert sparse.station_id is None


async def test_numeric_vehicle_type_id_joins_against_vehicle_types(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A numeric vehicle_type_id must normalize the same on both sides.

    get_vehicle_types() and GbfsStation.vehicle_types_available both key on
    _record_id, so a raw passthrough here yields int 7 against "7" and the
    join this release added GbfsVehicleType for never matches.
    """
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    mock_api.get(
        "/gbfs/free_bike_status.json",
        payload={
            "last_updated": 1785500000,
            "ttl": 30,
            "data": {
                "bikes": [
                    {
                        "bike_id": "b9",
                        "lat": 34.05,
                        "lon": -118.25,
                        "vehicle_type_id": 7,
                        "current_range_meters": 10**400,
                        "current_fuel_percent": "nonsense",
                    }
                ]
            },
        },
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    (vehicle,) = await handle.get_vehicles()
    assert vehicle.vehicle_type_id == "7"
    # An integer too wide for a float degrades like any other malformed
    # scalar at this boundary rather than raising OverflowError.
    assert vehicle.current_range_m is None
    assert vehicle.current_fuel_percent is None


def test_only_strings_and_numbers_are_ids() -> None:
    """GBFS ids are strings, and a number reads as one; a JSON boolean,
    object or array is no id -- ``false`` must not become ``"False"``, a
    vehicle parked at a station of that name."""
    assert [_record_id(value) for value in ("v1", 7, 7.5)] == ["v1", "7", "7.5"]
    assert [_record_id(value) for value in (False, True, {}, [], None, "")] == [
        None
    ] * 6


_AT = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


def _vehicle(
    *,
    is_reserved: bool | None = False,
    is_disabled: bool | None = False,
    available_until: datetime | None = None,
    unreadable_fields: tuple[str, ...] = (),
) -> GbfsVehicle:
    return GbfsVehicle(
        id="v1",
        latitude=40.7,
        longitude=-74.0,
        is_reserved=is_reserved,
        is_disabled=is_disabled,
        vehicle_type_id=None,
        current_range_m=None,
        current_fuel_percent=None,
        last_reported=None,
        station_id=None,
        home_station_id=None,
        pricing_plan_id=None,
        rental_uris=None,
        available_until=available_until,
        unreadable_fields=unreadable_fields,
    )


@pytest.mark.parametrize(
    ("is_reserved", "is_disabled", "available"),
    [
        (False, False, True),
        (True, False, False),
        (False, True, False),
        (True, True, False),
        (None, True, False),
        (True, None, False),
        (None, False, None),
        (False, None, None),
        (None, None, None),
    ],
)
def test_is_available_reads_both_flags(
    is_reserved: bool | None, is_disabled: bool | None, available: bool | None
) -> None:
    vehicle = _vehicle(is_reserved=is_reserved, is_disabled=is_disabled)
    assert vehicle.is_available(_AT) is available


_HOUR = timedelta(hours=1)


@pytest.mark.parametrize(
    ("is_reserved", "is_disabled", "until", "available"),
    [
        # A rental must be over by available_until: none can start at or
        # after it.
        (False, False, _AT - _HOUR, False),
        (False, False, _AT, False),
        (False, False, _AT + _HOUR, True),
        # Unknown flags stay unknown while the vehicle is still bookable...
        (None, False, _AT + _HOUR, None),
        (False, None, _AT + _HOUR, None),
        # ...and a passed deadline settles them.
        (None, None, _AT - _HOUR, False),
        # A True flag wins whatever the deadline says.
        (True, False, _AT + _HOUR, False),
        (False, True, _AT + _HOUR, False),
        (True, None, _AT - _HOUR, False),
    ],
)
def test_is_available_weighs_available_until(
    is_reserved: bool | None,
    is_disabled: bool | None,
    until: datetime,
    available: bool | None,
) -> None:
    vehicle = _vehicle(
        is_reserved=is_reserved, is_disabled=is_disabled, available_until=until
    )
    assert vehicle.is_available(_AT) is available


def test_is_available_compares_instants_not_wall_clocks() -> None:
    """An offset-bearing deadline is the same instant in UTC."""
    plus_two = timezone(timedelta(hours=2))
    vehicle = _vehicle(available_until=datetime(2026, 7, 31, 14, 0, tzinfo=plus_two))
    assert vehicle.is_available(_AT) is False
    assert vehicle.is_available(_AT - timedelta(seconds=1)) is True


@pytest.mark.parametrize(
    ("is_reserved", "is_disabled", "available"),
    [(False, False, None), (True, False, False), (False, True, False)],
)
def test_an_unreadable_deadline_is_unknown(
    is_reserved: bool | None, is_disabled: bool | None, available: bool | None
) -> None:
    """A deadline the document states but this library can't read may have
    passed: unknown, unlike an absent one ("available indefinitely")."""
    vehicle = _vehicle(
        is_reserved=is_reserved,
        is_disabled=is_disabled,
        unreadable_fields=("available_until",),
    )
    assert vehicle.is_available(_AT) is available


def test_vehicle_defaults_keep_positional_construction() -> None:
    vehicle = GbfsVehicle(
        "v1", 40.7, -74.0, False, False, None, None, None, None, None, None, None, None
    )
    assert vehicle.available_until is None
    assert vehicle.unreadable_fields == ()
    assert vehicle.is_available(_AT) is True


async def test_available_until_23(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """GBFS 2.3 added available_until, a Datetime: ISO 8601 with its zone.

    A value with no offset names no instant, and a number is no Datetime
    (2.x Timestamps are POSIX seconds, but this field never was one): both
    read as None and are named in ``unreadable_fields``, so None alone
    still means "available indefinitely", as an absent, null, empty or
    blank value does.
    """
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    row = {"lat": 34.05, "lon": -118.25, "is_reserved": False, "is_disabled": False}
    mock_api.get(
        "/gbfs/free_bike_status.json",
        payload={
            "last_updated": 1785500000,
            "ttl": 60,
            "version": "2.3",
            "data": {
                "bikes": [
                    {
                        **row,
                        "bike_id": "zulu",
                        "available_until": "2026-07-31T15:00:00Z",
                    },
                    {
                        **row,
                        "bike_id": "offset",
                        "available_until": "2026-07-31T17:00:00+02:00",
                    },
                    {**row, "bike_id": "absent"},
                    {**row, "bike_id": "null", "available_until": None},
                    {**row, "bike_id": "empty", "available_until": ""},
                    {**row, "bike_id": "blank", "available_until": " \t"},
                    {
                        **row,
                        "bike_id": "local",
                        "available_until": "2026-07-31T15:00:00",
                    },
                    {**row, "bike_id": "posix", "available_until": 1785510000},
                    {**row, "bike_id": "nonsense", "available_until": "soon"},
                ]
            },
        },
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {v.id: v for v in await handle.get_vehicles()}
    three_pm = datetime(2026, 7, 31, 15, 0, tzinfo=UTC)
    for vehicle_id in ("zulu", "offset"):
        until = by_id[vehicle_id].available_until
        assert until == three_pm
        assert until is not None
        assert until.tzinfo is UTC
        assert by_id[vehicle_id].unreadable_fields == ()
    # GBFS: "If this field is empty, it indicates that the vehicle is
    # available indefinitely."
    for vehicle_id in ("absent", "null", "empty", "blank"):
        assert by_id[vehicle_id].available_until is None
        assert by_id[vehicle_id].unreadable_fields == ()
        assert by_id[vehicle_id].is_available(_AT) is True
    for vehicle_id in ("local", "posix", "nonsense"):
        assert by_id[vehicle_id].available_until is None
        assert by_id[vehicle_id].unreadable_fields == ("available_until",)
        assert by_id[vehicle_id].is_available(_AT) is None


async def test_available_until_30(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    feed_30 = with_base(GBFS_FEED, base)
    feed_30["versions"] = [
        {
            "version": "3.0",
            "source": "gbfs_versions",
            "endpoints": [
                {"name": "vehicle_status", "url": f"{base}/gbfs3/vehicle_status.json"},
            ],
        }
    ]
    document = copy.deepcopy(VEHICLE_STATUS_30)
    (vehicle_row,) = document["data"]["vehicles"]
    vehicle_row["available_until"] = "2026-07-31T11:59:59-00:00"
    document["data"]["vehicles"].append(
        {**vehicle_row, "vehicle_id": "v2", "available_until": "2026-07-31"}
    )
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed_30)
    mock_api.get("/gbfs3/vehicle_status.json", payload=document)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    v1, v2 = await handle.get_vehicles()
    assert v1.available_until == datetime(2026, 7, 31, 11, 59, 59, tzinfo=UTC)
    assert v1.unreadable_fields == ()
    assert v1.is_available(_AT) is False
    # A bare date names no instant.
    assert v2.available_until is None
    assert v2.unreadable_fields == ("available_until",)


async def test_pre_23_vehicles_have_no_deadline(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """GBFS 1.x-2.2 rows carry no available_until: None, nothing unreadable."""
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    mock_api.get(
        "/gbfs/free_bike_status.json",
        payload={
            "last_updated": 1785500000,
            "ttl": 60,
            "version": "1.1",
            "data": {
                "bikes": [
                    {
                        "bike_id": "b1",
                        "lat": 34.05,
                        "lon": -118.25,
                        "is_reserved": 0,
                        "is_disabled": 0,
                    }
                ]
            },
        },
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    (vehicle,) = await handle.get_vehicles()
    assert vehicle.available_until is None
    assert vehicle.unreadable_fields == ()
    assert vehicle.is_available(_AT) is True


@pytest.mark.parametrize("is_reserved", [False, True, None])
def test_is_available_refuses_a_naive_instant(is_reserved: bool | None) -> None:
    # No deadline, and a flag that decides alone: only the refusal raises.
    vehicle = _vehicle(is_reserved=is_reserved)
    with pytest.raises(ValueError, match="at must be timezone-aware"):
        vehicle.is_available(datetime(2026, 7, 1))
