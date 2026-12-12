"""Tests for GBFS endpoint resolution, ttl caching, system info, stations."""

import copy
import dataclasses
import decimal
import json
import pickle
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from aiomobilitydatabase._json import loads as json_loads
from aiomobilitydatabase.feeds._text import plain_text
from aiomobilitydatabase.feeds._vocab import vocab_or_none
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import FeedParseError, SourceConnectionError
from aiomobilitydatabase.feeds.gbfs import (
    _alert_times,
    _as_bool,
    _count,
    _endpoints_from_discovery,
    _id_list,
    _iso_date,
    _json_number,
    _languages,
    _position,
    _record_id,
    _reported_at,
    _unreadable,
)
from aiomobilitydatabase.feeds.geo import Circle
from aiomobilitydatabase.feeds.models import (
    GbfsAlert,
    GbfsAlertType,
    GbfsFormFactor,
    GbfsPropulsionType,
)

from tests.feeds.fixtures import (
    FREE_BIKE_STATUS_23,
    GBFS_FEED,
    GTFS_FEED,
    PRICING_PLANS,
    STATION_INFO_23,
    STATION_STATUS_23,
    SYSTEM_ALERTS,
    SYSTEM_INFO_23,
    SYSTEM_INFO_30,
    SYSTEM_REGIONS,
    TOKEN_RESPONSE,
    VEHICLE_TYPES,
    with_base,
)
from tests.mock_server import MockApi


def _mock_catalog(mock_api: MockApi) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))


async def test_system_info(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/system_information.json", payload=SYSTEM_INFO_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    info = await handle.get_system_info()
    assert info.system_id == "test-bikes"
    assert info.name == "Test Bikes"


async def test_stations_merged(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    mock_api.get("/gbfs/station_status.json", payload=STATION_STATUS_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    stations = {s.id: s for s in await handle.get_stations()}
    st1 = stations["st1"]
    assert st1.name == "Dock A"
    assert st1.capacity == 20
    assert st1.bikes_available == 5
    assert st1.docks_available == 15
    assert st1.is_renting is True
    assert st1.vehicle_types_available == {"bike": 4, "ebike": 1}
    # 2.x station_information rental_uris pass through as provided.
    assert st1.rental_uris == {
        "android": "https://example.com/app?station=st1&platform=android",
        "ios": "https://example.com/app?station=st1&platform=ios",
        "web": "https://example.com/stations/st1",
    }
    st2 = stations["st2"]
    assert st2.is_renting is False
    assert st2.vehicle_types_available is None
    assert st2.rental_uris is None  # absent in the document


async def test_stations_zone_filter(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    mock_api.get("/gbfs/station_status.json", payload=STATION_STATUS_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    # st1 at (34.05,-118.25); st2 at (34.10,-118.20) ~7 km away.
    zoned = await handle.get_stations(
        zone=Circle(latitude=34.05, longitude=-118.25, radius_m=1000)
    )
    assert [station.id for station in zoned] == ["st1"]


def _just_updated(document: dict[str, object]) -> dict[str, object]:
    """The document as if its producer had just updated it.

    A GBFS ttl counts from ``last_updated``; the fixtures' fixed timestamps
    are long past, so those documents are already stale by design.
    """
    return {**document, "last_updated": int(datetime.now(UTC).timestamp())}


async def test_ttl_micro_cache(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/station_information.json", payload=_just_updated(STATION_INFO_23)
    )
    mock_api.get("/gbfs/station_status.json", payload=_just_updated(STATION_STATUS_23))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    await handle.get_stations()
    await handle.get_stations()  # within ttl: NO second fetch of either doc
    info_hits = [
        r for r in mock_api.requests if r.path == "/gbfs/station_information.json"
    ]
    status_hits = [
        r for r in mock_api.requests if r.path == "/gbfs/station_status.json"
    ]
    assert len(info_hits) == 1
    assert len(status_hits) == 1


async def test_gbfs_feed_id_resolving_to_gtfs_shaped_payload(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Task 15R-b item 5: get_gbfs_feed() on an id whose catalog record is
    actually GTFS-shaped (data_type mismatch -- caller/config error, not
    caught at resolution time since GbfsFeed.from_dict tolerates unknown/
    missing fields). ``versions`` is absent from a GTFS payload, so endpoint
    resolution yields an empty dict; verified (not guessed) actual behavior
    per-method, since it isn't uniform:

    - get_system_info() needs one specific endpoint -> raises
      SourceConnectionError("... not published").
    - get_stations() ALSO needs an endpoint up front (station_information)
      -> ALSO raises SourceConnectionError, not an empty list.
    - get_vehicles() degrades gracefully by design (docstring: "Returns []
      for docked-only systems") since it checks endpoint presence itself
      before ever calling _document -> returns [].
    """
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    handle = await feeds_client.get_gbfs_feed("mdb-100")
    with pytest.raises(SourceConnectionError, match="not published"):
        await handle.get_system_info()
    with pytest.raises(SourceConnectionError, match="not published"):
        await handle.get_stations()
    assert await handle.get_vehicles() == []


async def test_document_endpoint_not_published_raises(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    feed = with_base(GBFS_FEED, base)
    feed["versions"][0]["endpoints"] = [
        e for e in feed["versions"][0]["endpoints"] if e["name"] != "system_information"
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(SourceConnectionError, match="not published"):
        await handle.get_system_info()


async def test_document_fetch_unreachable_raises_source_connection_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    feed = with_base(GBFS_FEED, base)
    feed["versions"][0]["endpoints"] = [
        {
            "name": "system_information",
            "url": "http://127.0.0.1:1/gbfs/system_information.json",
        },
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(SourceConnectionError, match="Request failed"):
        await handle.get_system_info()


async def test_document_rejects_non_http_scheme(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Task 15R-b item 8: a GBFS endpoint URL is catalog/GBFS-document
    DATA; a non-http(s) scheme is rejected explicitly, before any network
    attempt, naming the scheme.
    """
    base = mock_api.url()
    feed = with_base(GBFS_FEED, base)
    feed["versions"][0]["endpoints"] = [
        {"name": "system_information", "url": "file:///etc/passwd"},
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(SourceConnectionError, match="scheme"):
        await handle.get_system_info()


async def test_gbfs_30_localized_name(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    feed_30 = with_base(GBFS_FEED, base)
    feed_30["versions"] = [
        {
            "version": "3.0",
            "source": "gbfs_versions",
            "endpoints": [
                {
                    "name": "system_information",
                    "url": f"{base}/gbfs3/system_information.json",
                },
                {"name": "vehicle_status", "url": f"{base}/gbfs3/vehicle_status.json"},
            ],
        },
        *feed_30["versions"],  # 2.3 also present: 3.0 must win
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed_30)
    mock_api.get("/gbfs3/system_information.json", payload=SYSTEM_INFO_30)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    info = await handle.get_system_info()
    assert info.system_id == "test-bikes-3"
    assert info.name == "Test Bikes 3"


async def test_stations_empty_without_station_endpoints(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    feed_30 = with_base(GBFS_FEED, base)
    feed_30["versions"] = [
        {
            "version": "3.0",
            "source": "gbfs_versions",
            "endpoints": [
                {
                    "name": "system_information",
                    "url": f"{base}/gbfs3/system_information.json",
                },
                {"name": "vehicle_status", "url": f"{base}/gbfs3/vehicle_status.json"},
            ],
        }
    ]
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=feed_30)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert await handle.get_stations() == []
    assert not [r for r in mock_api.requests if r.path.startswith("/gbfs3/")]


@pytest.mark.parametrize(
    "document",
    [
        pytest.param({}, id="no-data-key"),
        pytest.param({"data": None}, id="data-null"),
        pytest.param({"data": []}, id="data-list"),
        pytest.param({"data": "nope"}, id="data-string"),
        pytest.param({"data": {"feeds": "nope"}}, id="feeds-truthy-non-list"),
        pytest.param({"data": {"feeds": {}}}, id="feeds-empty-dict"),
        pytest.param(None, id="document-not-a-mapping"),
    ],
)
def test_endpoints_from_discovery_malformed_raises_feed_parse_error(
    document: object,
) -> None:
    """A discovery document the spec can't be read out of raises the
    documented FeedParseError -- never KeyError/TypeError/AttributeError.
    """
    with pytest.raises(FeedParseError):
        _endpoints_from_discovery(document)


def test_endpoints_from_discovery_bad_feeds_still_tries_language_blocks() -> None:
    """A junk ``data.feeds`` must not short-circuit the 2.x language-keyed
    fallback: the usable ``data.en.feeds`` block still resolves.
    """
    document = {
        "data": {
            "feeds": "nope",
            "en": {"feeds": [{"name": "system_information", "url": "https://e.com/s"}]},
        }
    }
    assert _endpoints_from_discovery(document) == {
        "system_information": "https://e.com/s"
    }


@pytest.mark.parametrize(
    "en",
    [
        pytest.param({"feeds": []}, id="empty"),
        pytest.param(
            {"feeds": [{"name": "x"}, {"url": "https://e.com/y"}]}, id="unusable"
        ),
        pytest.param({"feeds": [{"name": "", "url": ""}, "junk"]}, id="blank"),
    ],
)
def test_a_preferred_language_listing_nothing_usable_falls_to_the_next(
    en: dict[str, object],
) -> None:
    """2.x discovery: an "en" block that yields no usable name/url pair
    names nothing to prefer -- the first block that does is the table."""
    usable = [{"name": "system_information", "url": "https://e.com/fr"}]
    document = {"data": {"en": en, "de": {"feeds": []}, "fr": {"feeds": usable}}}
    assert _endpoints_from_discovery(document) == {
        "system_information": "https://e.com/fr"
    }


@pytest.mark.parametrize(
    "ttl",
    [
        pytest.param("60s", id="unit-suffixed-string"),
        pytest.param({"seconds": 60}, id="object"),
        pytest.param([60], id="list"),
        pytest.param("nan", id="nan-string"),
        pytest.param(-5, id="negative"),
    ],
)
@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="no-http-freshness"),
        pytest.param({"Cache-Control": "max-age=300"}, id="http-max-age"),
    ],
)
async def test_malformed_ttl_degrades_to_no_caching(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    ttl: object,
    headers: dict[str, str],
) -> None:
    """A ttl that isn't a usable number must not escape as ValueError or
    TypeError: the document still parses and simply isn't cached -- not
    even under a longer HTTP lifetime, since the document did declare one
    and we can't tell how short it meant.
    """
    _mock_catalog(mock_api)
    payload = {**_just_updated(SYSTEM_INFO_23), "ttl": ttl}
    for _ in range(2):
        mock_api.get("/gbfs/system_information.json", payload=payload, headers=headers)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert (await handle.get_system_info()).system_id == "test-bikes"
    await handle.get_system_info()
    hits = [r for r in mock_api.requests if r.path == "/gbfs/system_information.json"]
    assert len(hits) == 2  # no usable ttl -> no micro-cache


async def test_numeric_string_ttl_still_caches(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Producers do ship ttl as a string; a parseable one keeps caching."""
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/system_information.json",
        payload={**_just_updated(SYSTEM_INFO_23), "ttl": "60"},
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    await handle.get_system_info()
    await handle.get_system_info()
    hits = [r for r in mock_api.requests if r.path == "/gbfs/system_information.json"]
    assert len(hits) == 1


async def test_stations_without_an_id_are_skipped(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """An id-less station row would synthesize the colliding literal id
    "None" (and an empty id collides identically), so it is dropped.
    """
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/station_information.json",
        payload={
            "ttl": 60,
            "data": {
                "stations": [
                    {"lat": 34.05, "lon": -118.25},
                    {"station_id": None, "lat": 34.05, "lon": -118.25},
                    {"station_id": "", "lat": 34.05, "lon": -118.25},
                    {"station_id": "real", "lat": 34.05, "lon": -118.25},
                ]
            },
        },
    )
    mock_api.get("/gbfs/station_status.json", payload={"ttl": 60, "data": {}})
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert [s.id for s in await handle.get_stations()] == ["real"]


async def test_system_info_without_system_id_raises(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """system_id is the identity consumers key a device/config entry on;
    a document that omits it is unusable, not a system named "None".
    """
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/system_information.json",
        payload={"ttl": 60, "data": {"name": "Nameless"}},
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(FeedParseError, match="system_id"):
        await handle.get_system_info()


_STATION_ROW = {"station_id": "real", "lat": 34.05, "lon": -118.25}


@pytest.mark.parametrize(
    ("info_data", "status_data", "expected_ids"),
    [
        pytest.param([], {}, [], id="info-data-is-a-list"),
        pytest.param({"stations": "nope"}, {}, [], id="stations-not-a-list"),
        pytest.param(
            {"stations": [1, "x", None, _STATION_ROW]},
            {},
            ["real"],
            id="non-dict-info-entries",
        ),
        pytest.param(
            {"stations": [_STATION_ROW]},
            [],
            ["real"],
            id="status-data-is-a-list",
        ),
        pytest.param(
            {"stations": [_STATION_ROW]},
            {"stations": [3, None, {"station_id": "orphan"}]},
            ["real"],
            id="non-dict-status-entries-and-orphans",
        ),
    ],
)
async def test_get_stations_total_over_malformed_envelopes(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    info_data: object,
    status_data: object,
    expected_ids: list[str],
) -> None:
    """get_stations() is total over arbitrary JSON-shaped documents: a
    wrongly typed data envelope, station list, or station entry yields the
    usable rows rather than AttributeError/TypeError.
    """
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload={"data": info_data})
    mock_api.get("/gbfs/station_status.json", payload={"data": status_data})
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert [s.id for s in await handle.get_stations()] == expected_ids


@pytest.mark.parametrize(
    ("available", "expected"),
    [
        pytest.param([{"vehicle_type_id": "bike", "count": 4}], {"bike": 4}, id="ok"),
        # count is a REQUIRED non-negative integer: never invented or coerced.
        pytest.param([{"vehicle_type_id": "bike"}], None, id="absent-count"),
        pytest.param([{"vehicle_type_id": "bike", "count": "4"}], None, id="str"),
        pytest.param([{"vehicle_type_id": "bike", "count": -3}], None, id="negative"),
        pytest.param([{"vehicle_type_id": "bike", "count": 2.9}], None, id="fraction"),
        # JSON has one number type: 2.0 is the integer 2.
        pytest.param(
            [{"vehicle_type_id": "bike", "count": 2.0}],
            {"bike": 2},
            id="integral-float",
        ),
        pytest.param([{"vehicle_type_id": "bike", "count": True}], None, id="bool"),
        pytest.param([{"vehicle_type_id": "bike", "count": None}], None, id="null"),
        pytest.param([{"count": 4}], None, id="no-type-id"),
        pytest.param({"bike": 4}, None, id="object-not-a-list"),
        pytest.param("bike", None, id="string"),
        pytest.param([], {}, id="empty-breakdown"),
        pytest.param([{"count": 4}, "x", None], None, id="all-entries-unusable"),
        pytest.param(
            [{"vehicle_type_id": "bike", "count": 2}, "not-a-dict", None, 7],
            {"bike": 2},
            id="list-with-non-mapping-entries",
        ),
    ],
)
async def test_vehicle_types_available_shapes(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    available: object,
    expected: dict[str, int] | None,
) -> None:
    """vehicle_types_available: int(entry.get("count", 0)) raised on a null
    count and iterating an object yielded its keys. Unusable entries drop.
    An explicitly empty list is {} (zero of every type); a non-list, or a
    non-empty list with no usable entry, is None ("not published").
    """
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/station_information.json", payload={"data": {"stations": [_STATION_ROW]}}
    )
    mock_api.get(
        "/gbfs/station_status.json",
        payload={
            "data": {
                "stations": [
                    {"station_id": "real", "vehicle_types_available": available}
                ]
            }
        },
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    (station,) = await handle.get_stations()
    assert station.vehicle_types_available == expected


async def test_vehicle_types_available_absent_is_none(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A status row without the field is "not published", not zero counts."""
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/station_information.json", payload={"data": {"stations": [_STATION_ROW]}}
    )
    mock_api.get(
        "/gbfs/station_status.json",
        payload={"data": {"stations": [{"station_id": "real"}]}},
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    (station,) = await handle.get_stations()
    assert station.vehicle_types_available is None


async def test_station_coordinates_normalized_and_zone_filter_stays_total(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Coordinates are normalized before in_circle() ever sees them: a
    numeric string is a usable coordinate, anything else is unknown (and
    an unknown coordinate is excluded when filtering, never a TypeError).
    """
    _mock_catalog(mock_api)
    rows = [
        {"station_id": "stringy", "lat": "34.05", "lon": "-118.25"},
        {"station_id": "junk", "lat": "near the pier", "lon": -118.25},
        {"station_id": "boolean", "lat": True, "lon": -118.25},
    ]
    now = int(datetime.now(UTC).timestamp())
    mock_api.get(
        "/gbfs/station_information.json",
        payload={"ttl": 60, "last_updated": now, "data": {"stations": rows}},
    )
    mock_api.get(
        "/gbfs/station_status.json",
        payload={"ttl": 60, "last_updated": now, "data": {"stations": []}},
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {s.id: s for s in await handle.get_stations()}
    assert by_id["stringy"].latitude == 34.05
    assert by_id["junk"].latitude is None
    assert by_id["boolean"].latitude is None
    # Stated but unusable: both halves of the position are listed.
    assert by_id["stringy"].unreadable_fields == ()
    assert by_id["junk"].unreadable_fields == ("lat", "lon")
    assert by_id["boolean"].unreadable_fields == ("lat", "lon")
    zoned = await handle.get_stations(
        zone=Circle(latitude=34.05, longitude=-118.25, radius_m=1000)
    )
    assert [s.id for s in zoned] == ["stringy"]


async def test_station_full_status_and_information_surface(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Every GBFS station field the documents carry reaches the model.

    is_installed in particular: a station can be renting and returning
    while not being installed at all, so exposing only the first two of
    the triple makes a removed station read as operational.
    """
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    mock_api.get("/gbfs/station_status.json", payload=STATION_STATUS_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {station.id: station for station in await handle.get_stations()}

    full = by_id["st1"]
    assert full.short_name == "A"
    assert full.bikes_disabled == 2
    assert full.docks_disabled == 1
    assert full.is_installed is True
    assert full.is_virtual_station is False
    assert full.last_reported == datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC)
    assert full.address == "1 Main St"
    assert full.cross_street == "2nd Ave"
    assert full.post_code == "90001"
    assert full.region_id == "r1"

    # st2 is renting/returning per its status but has been uninstalled.
    removed = by_id["st2"]
    assert removed.is_installed is False
    assert removed.is_returning is True
    assert removed.bikes_disabled is None  # absent, not zero
    assert removed.address is None


async def test_station_flags_read_only_true_false_or_0_1(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A GBFS Boolean is true/false (1/0 as some producers send): 0.5, -1
    or a 1e999 the JSON parser overflows to infinity is unknown, not True."""
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    status = copy.deepcopy(STATION_STATUS_23)
    st1, st2 = status["data"]["stations"][:2]
    st1.update(is_renting="@inf", is_returning=0.5, is_installed=1)
    st2.update(is_renting="@-inf", is_returning=0, is_installed=-1)
    body = json.dumps(status).replace('"@inf"', "1e999").replace('"@-inf"', "-1e999")
    mock_api.get(
        "/gbfs/station_status.json", body=body.encode(), content_type="application/json"
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {station.id: station for station in await handle.get_stations()}
    flags = [
        (s.is_renting, s.is_returning, s.is_installed)
        for s in (by_id[st1["station_id"]], by_id[st2["station_id"]])
    ]
    assert flags == [(None, None, True), (None, False, None)]


async def test_system_info_full_surface(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/system_information.json", payload=SYSTEM_INFO_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    info = await handle.get_system_info()
    assert info.short_name == "TB"
    assert info.languages == ("en",)  # 2.x singular "language"
    assert info.url == "https://example.com"
    assert info.purchase_url == "https://example.com/buy"
    assert info.start_date == date(2026, 1, 15)
    assert info.phone_number == "555-0100"
    assert info.email == "hello@example.com"
    assert info.feed_contact_email == "feeds@example.com"
    assert info.license_url == "https://example.com/license"
    assert info.terms_url == "https://example.com/terms"
    assert info.privacy_url == "https://example.com/privacy"
    assert info.opening_hours == "Mo-Su 00:00-24:00"


async def _lookup_handle(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> object:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, base))
    mock_api.get("/gbfs/vehicle_types.json", payload=VEHICLE_TYPES)
    mock_api.get("/gbfs/system_pricing_plans.json", payload=PRICING_PLANS)
    mock_api.get("/gbfs/system_regions.json", payload=SYSTEM_REGIONS)
    mock_api.get("/gbfs/system_alerts.json", payload=SYSTEM_ALERTS)
    return await feeds_client.get_gbfs_feed("gbfs-300")


async def test_lookup_documents_resolve_the_ids_rows_reference(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """vehicle_type_id / pricing_plan_id / region_id stop being opaque."""
    handle = await _lookup_handle(mock_api, feeds_client)

    types = {t.id: t for t in await handle.get_vehicle_types()}
    assert set(types) == {"ebike", "scooter"}  # the id-less row is skipped
    assert types["ebike"].form_factor is GbfsFormFactor.BICYCLE
    assert types["ebike"].propulsion_type is GbfsPropulsionType.ELECTRIC_ASSIST
    assert types["ebike"].max_range_m == 60000.0
    assert types["ebike"].rider_capacity == 1
    assert types["scooter"].name is None

    [plan] = await handle.get_pricing_plans()
    assert (plan.id, plan.currency, plan.price) == ("plan-a", "USD", 3.5)
    assert plan.is_taxable is False

    regions = {r.id: r.name for r in await handle.get_regions()}
    assert regions == {"r1": "Downtown", "r2": None}


async def test_system_alerts_scope_to_stations_and_regions(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    handle = await _lookup_handle(mock_api, feeds_client)
    [alert] = await handle.get_alerts()
    assert alert.id == "a1"
    assert alert.type is GbfsAlertType.SYSTEM_CLOSURE  # v1.0-v2.0 spelling
    assert alert.summary == "Closed for a storm"
    # A numeric id is a legitimate GBFS id and is coerced, matching
    # _record_id elsewhere; only a null entry is dropped.
    assert alert.station_ids == ("st1", "7")
    assert alert.region_ids == ("r1",)
    assert alert.last_updated == datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC)
    assert alert.active_periods == (
        (
            datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC),
            datetime(2026, 7, 31, 13, 13, 20, tzinfo=UTC),
        ),
    )


async def test_unpublished_lookup_documents_are_empty_not_an_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Every one of these endpoints is optional in GBFS.

    Discovery lists only what a system serves, so "not published" means
    "no such records" -- it must not raise the way a missing required
    document does.
    """
    _mock_catalog(mock_api)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    handle._endpoints = {}  # a system publishing none of them
    assert await handle.get_vehicle_types() == []
    assert await handle.get_pricing_plans() == []
    assert await handle.get_regions() == []
    assert await handle.get_alerts() == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(
            1785500000, datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC), id="2x-epoch"
        ),
        pytest.param(
            "2026-07-31T12:13:20+00:00",
            datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC),
            id="3x-rfc3339",
        ),
        pytest.param(
            "2026-07-31T14:13:20+02:00",
            datetime(2026, 7, 31, 12, 13, 20, tzinfo=UTC),
            id="3x-offset",
        ),
        pytest.param(
            "2026-07-31t12:13:20.5z",
            datetime(2026, 7, 31, 12, 13, 20, 500000, tzinfo=UTC),
            id="3x-lowercase-fraction",
        ),
        pytest.param(
            "2016-12-31T23:59:60Z",
            datetime(2016, 12, 31, 23, 59, 59, tzinfo=UTC),
            id="leap-second",
        ),
        # RFC 3339 requires the offset: without one, no instant (GBFS
        # defines no default zone), nor in other ISO 8601 forms.
        pytest.param("2026-07-31T12:13:20", None, id="3x-naive"),
        pytest.param("2026-07-31", None, id="date-only"),
        pytest.param("20260731T121320Z", None, id="basic-format"),
        pytest.param("2026-W31-5T12:13:20+02:00", None, id="week-date"),
        # The right shape, but no such instant.
        pytest.param("2026-13-01T00:00:00Z", None, id="month-13"),
        # RFC 3339's own ranges, whatever a Python's fromisoformat accepts
        # (3.14 reads 24:00 as the next midnight).
        pytest.param("2026-07-31T24:00:00Z", None, id="hour-24"),
        pytest.param("2026-07-31T12:60:00Z", None, id="minute-60"),
        pytest.param("2026-07-31T12:00:61Z", None, id="second-61"),
        pytest.param("2026-07-31T12:00:00+24:00", None, id="offset-24"),
        pytest.param("2026-07-31T12:00:00+05:99", None, id="offset-minute-99"),
        pytest.param(True, None, id="bool-is-not-an-epoch"),
        pytest.param(10**20, None, id="epoch-out-of-range"),
        pytest.param("yesterday", None, id="unparseable-string"),
        pytest.param({"at": 1}, None, id="wrong-shape"),
        pytest.param(None, None, id="absent"),
    ],
)
def test_reported_at_degrades(value: object, expected: datetime | None) -> None:
    """last_reported changed type across GBFS versions; both parse, junk doesn't."""
    assert _reported_at(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("2026-01-15", date(2026, 1, 15), id="iso"),
        pytest.param("15/01/2026", None, id="wrong-format"),
        pytest.param("2026-13-45", None, id="impossible-date"),
        pytest.param(20260115, None, id="not-a-string"),
    ],
)
def test_iso_date_degrades(value: object, expected: date | None) -> None:
    assert _iso_date(value) == expected


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        pytest.param({"languages": ["en", "fr"]}, ["en", "fr"], id="3x-array"),
        pytest.param({"language": "en"}, ["en"], id="2x-singular"),
        pytest.param({"languages": ["en", 7, "", None]}, ["en"], id="array-with-junk"),
        # A tag is one token, read trimmed; a blank one is no tag.
        pytest.param({"languages": [" en", "fr\t", " "]}, ["en", "fr"], id="trimmed"),
        pytest.param({"language": " en "}, ["en"], id="2x-trimmed"),
        # The 3.0 key is specified as an array; a bare string there is
        # malformed, and the 2.x fallback key is absent, so neither
        # applies. Guessing would invent a language the feed never named.
        pytest.param({"languages": "en"}, [], id="3x-key-with-2x-shape"),
        pytest.param({}, [], id="neither"),
    ],
)
def test_languages_reads_either_version(data: dict, expected: list[str]) -> None:
    assert _languages(data) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(["a", "b"], ["a", "b"], id="ids"),
        pytest.param(["a", 7], ["a", "7"], id="numeric-ids-coerce"),
        pytest.param(["a", None], ["a"], id="null-dropped"),
        pytest.param("a,b", [], id="not-a-list"),
        pytest.param(None, [], id="absent"),
    ],
)
def test_id_list_degrades(value: object, expected: list[str]) -> None:
    assert _id_list(value) == expected


@pytest.mark.parametrize(
    ("value", "expected_count"),
    [
        pytest.param([{"start": 1785500000, "end": 1785503600}], 1, id="pair"),
        pytest.param([{"start": 1785500000}], 1, id="open-ended"),
        pytest.param([{}, 7, None], 0, id="junk-entries-skipped"),
        # start is REQUIRED: a period without one is never active forever.
        pytest.param([{"end": 1785503600}, {"start": "soon"}], 0, id="no-start"),
        pytest.param("soon", 0, id="not-a-list"),
    ],
)
def test_alert_times_degrades(value: object, expected_count: int) -> None:
    assert len(_alert_times(value)) == expected_count


async def test_mapping_fields_are_frozen_and_serializable(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Station/vehicle mapping fields can't be mutated, yet still serialize.

    Consumers diagnose with dataclasses.asdict (which deep-copies any
    non-dict mapping), copy models, and pickle them; all three must keep
    working on a model whose mapping fields are populated.
    """
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    mock_api.get("/gbfs/station_status.json", payload=STATION_STATUS_23)
    mock_api.get("/gbfs/free_bike_status.json", payload=FREE_BIKE_STATUS_23)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    station = {s.id: s for s in await handle.get_stations()}["st1"]
    vehicle = {v.id: v for v in await handle.get_vehicles()}["b1"]
    mappings = [
        station.vehicle_types_available,
        station.rental_uris,
        vehicle.rental_uris,
    ]
    for mapping in mappings:
        assert mapping
        with pytest.raises(TypeError):
            mapping["extra"] = 1  # type: ignore[index]
    for model in (station, vehicle):
        assert pickle.loads(pickle.dumps(model)) == model
        assert copy.deepcopy(model) == model
        assert dataclasses.asdict(model)["rental_uris"] == model.rental_uris
        # default=str only covers the datetimes: a mapping the encoder could
        # not handle natively would come back as a string, not an object.
        encoded = json.loads(json.dumps(dataclasses.asdict(model), default=str))
        assert encoded["rental_uris"] == dict(model.rental_uris)
        assert hash(model) == hash(copy.deepcopy(model))


_GBFS_VOCABULARIES = (GbfsFormFactor, GbfsPropulsionType, GbfsAlertType)


@given(
    vocabulary=st.sampled_from(_GBFS_VOCABULARIES),
    value=st.one_of(
        st.sampled_from(
            [m.value for v in _GBFS_VOCABULARIES for m in v]
            + [m.value.upper() for v in _GBFS_VOCABULARIES for m in v]
            + ["Bicycle", "scooted_seated", "", "hoverboard"]
        ),
        st.text(max_size=20),
        st.integers(),
        st.none(),
    ),
)
def test_a_gbfs_enumeration_takes_its_spec_values_and_nothing_else(
    vocabulary: type[GbfsFormFactor | GbfsPropulsionType | GbfsAlertType],
    value: object,
) -> None:
    """Each value the spec lists is its member; anything else -- a value a
    newer GBFS adds, another case, no string at all -- is None, as with the
    GTFS-RT enumerations. Alert types alone also take v1.0-v2.0's upper
    case spelling of a value."""
    members = {member.value: member for member in vocabulary}
    if vocabulary is GbfsAlertType:
        members |= {member.name: member for member in vocabulary}
    expected = members.get(value) if isinstance(value, str) else None
    assert vocab_or_none(vocabulary, value) is expected


_ABSENT = object()  # the field left out of the row
# What a row can state: a member, a value a newer GBFS might add, another
# case or no string at all, blank text, JSON null, or nothing.
_STATED = (
    "bicycle",
    "electric",
    "station_closure",
    "SYSTEM_CLOSURE",
    "future_value",
    "Bicycle",
    "",
    "  ",
    "\u3000",
    7,
    True,
    ["bicycle"],
    {"x": 1},
    None,
    _ABSENT,
)


def _row(**fields: object) -> dict[str, object]:
    return {name: value for name, value in fields.items() if value is not _ABSENT}


def _states(value: object) -> bool:
    """Whether a row states this value: not JSON null, not blank text."""
    return value is not None and not (isinstance(value, str) and not plain_text(value))


@given(
    values=st.dictionaries(
        st.sampled_from(["form_factor", "propulsion_type", "type"]),
        st.one_of(st.sampled_from(_STATED), st.text(max_size=12), st.integers()),
    ),
    vocabulary=st.sampled_from(_GBFS_VOCABULARIES),
)
def test_a_field_is_unreadable_exactly_when_stated_but_read_as_none(
    values: dict[str, object],
    vocabulary: type[GbfsFormFactor | GbfsPropulsionType | GbfsAlertType],
) -> None:
    """Left out, JSON null or blank text is absent; any other value read as
    None is a value this library can't read, and only that is named."""
    row = _row(**values)
    read = {name: vocab_or_none(vocabulary, value) for name, value in row.items()}
    read["max_range_meters"] = None  # read, but not in the row: absent
    assert _unreadable(row, read) == tuple(
        name
        for name in read
        if name in row and _states(row[name]) and read[name] is None
    )


async def test_a_vehicle_type_or_alert_names_the_values_it_could_not_read(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Every stated value through the handle: a member is read and never
    named; a value read as None is named exactly when the row states it,
    so None alone says the field was left out."""
    _mock_catalog(mock_api)
    types = copy.deepcopy(VEHICLE_TYPES)
    types["data"]["vehicle_types"] = [
        _row(vehicle_type_id=f"t{i}-{j}", form_factor=form, propulsion_type=power)
        for i, form in enumerate(_STATED)
        for j, power in enumerate(_STATED)
    ]
    alerts = copy.deepcopy(SYSTEM_ALERTS)
    template = alerts["data"]["alerts"][0]
    alerts["data"]["alerts"] = [
        {**_row(**{**template, "type": kind}), "alert_id": f"a{i}"}
        for i, kind in enumerate(_STATED)
    ]
    mock_api.get("/gbfs/vehicle_types.json", payload=types)
    mock_api.get("/gbfs/system_alerts.json", payload=alerts)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")

    def expected(stated: object, read: object, name: str) -> tuple[str, ...]:
        return (
            (name,)
            if read is None and stated is not _ABSENT and _states(stated)
            else ()
        )

    vehicle_types = await handle.get_vehicle_types()
    assert len(vehicle_types) == len(_STATED) ** 2
    for found in vehicle_types:
        i, j = (int(part) for part in found.id[1:].split("-"))
        form, power = _STATED[i], _STATED[j]
        assert found.form_factor == vocab_or_none(GbfsFormFactor, form), found.id
        assert found.propulsion_type == vocab_or_none(GbfsPropulsionType, power)
        assert found.unreadable_fields == expected(
            form, found.form_factor, "form_factor"
        ) + expected(power, found.propulsion_type, "propulsion_type"), found.id
    found_alerts = await handle.get_alerts()
    assert len(found_alerts) == len(_STATED)
    for alert in found_alerts:
        kind = _STATED[int(alert.id[1:])]
        assert alert.type == vocab_or_none(GbfsAlertType, kind), alert.id
        assert alert.unreadable_fields == expected(kind, alert.type, "type"), alert.id


def _gbfs_alert(
    station_ids: tuple[str, ...] = (),
    region_ids: tuple[str, ...] = (),
    active_periods: tuple[tuple[datetime, datetime | None], ...] = (),
) -> GbfsAlert:
    return GbfsAlert(
        id="a",
        type=None,
        summary=None,
        description=None,
        url=None,
        station_ids=station_ids,
        region_ids=region_ids,
        last_updated=None,
        active_periods=active_periods,
    )


def test_a_gbfs_alert_applies_system_wide_or_to_what_it_lists() -> None:
    system = _gbfs_alert()
    assert system.applies_to()
    assert system.applies_to(station_id="s9", region_id="r9")
    station = _gbfs_alert(station_ids=("s1",))
    assert station.applies_to(station_id="s1")
    assert not station.applies_to(station_id="s2", region_id="r1")
    assert not station.applies_to()
    region = _gbfs_alert(region_ids=("r1",))
    assert region.applies_to(station_id="s2", region_id="r1")
    assert not region.applies_to(station_id="s2")  # describe the station in full


_IDS = st.lists(st.sampled_from(["a", "b", "c"]), max_size=3).map(tuple)


@given(
    station_ids=_IDS,
    region_ids=_IDS,
    station_id=st.none() | st.sampled_from(["a", "b", "c"]),
    region_id=st.none() | st.sampled_from(["a", "b", "c"]),
)
def test_gbfs_alert_scope_matches_the_spec(
    station_ids: tuple[str, ...],
    region_ids: tuple[str, ...],
    station_id: str | None,
    region_id: str | None,
) -> None:
    """ "If both station_ids and region_ids are omitted, this alert affects
    the entire system"; otherwise the stations and regions it lists."""
    alert = _gbfs_alert(station_ids, region_ids)
    expected = (not station_ids and not region_ids) or (
        station_id in station_ids or region_id in region_ids
    )
    assert alert.applies_to(station_id=station_id, region_id=region_id) is expected


_T0 = datetime(2026, 7, 31, 12, tzinfo=UTC)


def test_a_gbfs_alert_is_active_from_each_start_until_its_end() -> None:
    assert _gbfs_alert().is_active(_T0)  # no times: in effect while listed
    period = _gbfs_alert(active_periods=((_T0, _T0 + timedelta(hours=1)),))
    assert not period.is_active(_T0 - timedelta(seconds=1))
    assert period.is_active(_T0)
    assert not period.is_active(_T0 + timedelta(hours=1))  # end excluded
    open_ended = _gbfs_alert(active_periods=((_T0, None),))
    assert open_ended.is_active(_T0 + timedelta(days=400))
    assert not open_ended.is_active(_T0 - timedelta(seconds=1))


@given(
    periods=st.lists(
        st.tuples(
            st.integers(-5, 5),
            st.none() | st.integers(0, 5),
        ),
        max_size=3,
    ),
    at=st.integers(-6, 11),
)
def test_gbfs_alert_activity_matches_its_periods(
    periods: list[tuple[int, int | None]], at: int
) -> None:
    """In effect at t when t is in some period, start included, end not;
    with no periods, always."""
    hour = timedelta(hours=1)
    active_periods = tuple(
        (_T0 + start * hour, None if length is None else _T0 + (start + length) * hour)
        for start, length in periods
    )
    expected = not periods or any(
        start <= at and (length is None or at < start + length)
        for start, length in periods
    )
    assert _gbfs_alert(active_periods=active_periods).is_active(_T0 + at * hour) is (
        expected
    )


_LITERALS = st.one_of(
    st.integers(-(2**64), 2**64).map(str),
    st.integers(-(2**64), 2**64).map(lambda n: f"{n}.0"),
    st.integers(0, 2**64).map(lambda n: f"{n}.0000000000000001"),
    st.integers(0, 2**64).map(lambda n: f"{n}.5"),
    st.integers(0, 10**6).map(lambda n: f"{n}e3"),
    st.integers(1, 10**6).map(lambda n: f"{n}e-1"),
    st.decimals(allow_nan=False, allow_infinity=False, places=3).map(str),
)


@given(literal=_LITERALS)
def test_a_count_id_or_flag_is_read_from_the_number_as_written(literal: str) -> None:
    """JSON has one number type, read as written: ``1.0000000000000001``
    is no count though its double is 1.0, and ``9007199254740993.0`` is
    that count and that id, though its double is 9007199254740992."""
    try:
        exact: Decimal | None = Decimal(literal)
    except ArithmeticError:
        exact = None
    whole = exact is not None and exact == exact.to_integral_value()
    value = json_loads(f"[{literal}]".encode(), parse_float=_json_number)[0]
    number = int(exact) if whole and exact is not None else None
    assert _count(value) == (number if number is not None and number >= 0 else None)
    assert _as_bool(value) == ({0: False, 1: True}.get(number) if whole else None)
    if whole:
        assert _record_id(value) == str(number)
    elif exact is not None and float(literal).is_integer():
        assert _record_id(value) is None  # its digits aren't the double's


@pytest.mark.parametrize(
    ("literal", "whole"),
    [
        ("0e99999999999999999999", True),
        ("-0.0e99999999999999999999", True),
        ("0.000e-99999999999999999999", True),
        ("1e-99999999999999999999", False),
        ("-25e-99999999999999999999", False),
    ],
)
@pytest.mark.parametrize("trapped", [True, False])
def test_a_number_with_an_exponent_decimal_cannot_hold_is_read(
    literal: str, whole: bool, trapped: bool
) -> None:
    """An exponent past what Decimal holds raised InvalidOperation out of
    the JSON reader. Zero digits are 0 at any exponent, a count and an id;
    other digits that far below zero are a fraction too small for any
    double: its 0.0 is no count. The same whatever the thread's decimal
    context traps: the reading is the library's, not the caller's."""
    with decimal.localcontext() as context:
        context.traps[decimal.InvalidOperation] = trapped
        value = json_loads(f"[{literal}]".encode(), parse_float=_json_number)[0]
    assert value == 0
    assert _count(value) == (0 if whole else None)
    assert _record_id(value) == ("0" if whole else None)


@pytest.mark.parametrize(
    ("latitude", "position"),
    [
        # Past a pole as written, though the double is the pole.
        ("90.0000000000000001", None),
        ('"90.0000000000000001"', None),
        ("-90.0000000000000001", None),
        ('" -90.00000000000000010e0"', None),
        ("900000000000000000001e-19", None),
        # Short of the pole as written: rounded onto it, still a place.
        ("89.99999999999999999", (90.0, 10.0)),
        ('"-89.99999999999999999"', (-90.0, 10.0)),
        ("90", (90.0, 10.0)),
        ("90.0", (90.0, 10.0)),
        ('"90.000"', (90.0, 10.0)),
        ("90.5", None),
        # Trimmed as every GBFS text is (_trim): controls and all.
        ('"\\u0001 90.0000000000000001\\n"', None),
        ('"\\n89.99999999999999999\\r"', (90.0, 10.0)),
    ],
)
def test_a_latitude_on_a_pole_is_judged_as_written(
    latitude: str, position: tuple[float, float] | None
) -> None:
    """A latitude whose double is a pole is past it, or not, as written:
    ``90.0000000000000001`` is no place, as the same cell in stops.txt is
    refused, though its double is 90.0; ``89.99999999999999999`` is the
    pole it rounds to. A JSON number and a numeric string alike."""
    row = json_loads(
        f'{{"lat": {latitude}, "lon": 10}}'.encode(), parse_float=_json_number
    )
    assert _position(row) == position


def test_a_number_whole_only_by_rounding_copies_as_written() -> None:
    """Its exact value survives copy and pickle (a model may hold a raw
    value, and FrozenDict pickles), not just its double."""
    number = _json_number("90.0000000000000001")
    for copied in (copy.copy(number), copy.deepcopy(number)):
        assert copied.exact == Decimal("90.0000000000000001")
    unpickled = pickle.loads(pickle.dumps(number))
    assert (unpickled, unpickled.exact) == (90.0, number.exact)


async def test_a_huge_exponent_reads_through_the_handle(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    status = copy.deepcopy(STATION_STATUS_23)
    first = status["data"]["stations"][0]
    body = json.dumps(status).replace(
        f'"num_bikes_available": {first["num_bikes_available"]}',
        '"num_bikes_available": 0e99999999999999999999',
        1,
    )
    assert "0e99999999999999999999" in body
    mock_api.get(
        "/gbfs/station_status.json", body=body.encode(), content_type="application/json"
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    stations = await handle.get_stations()
    assert stations[0].bikes_available == 0


@pytest.mark.parametrize(
    ("literal", "count"),
    [
        ("1.0000000000000001", None),
        ("9007199254740993.0", 9007199254740993),
        ("2.0", 2),
        ("2e0", 2),
    ],
)
async def test_a_count_literal_reads_as_written_through_the_handle(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    literal: str,
    count: int | None,
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/gbfs/station_information.json", payload=STATION_INFO_23)
    status = copy.deepcopy(STATION_STATUS_23)
    station = status["data"]["stations"][0]
    station["num_bikes_available"] = "@count"
    body = json.dumps(status).replace('"@count"', literal)
    mock_api.get(
        "/gbfs/station_status.json", body=body.encode(), content_type="application/json"
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {found.id: found for found in await handle.get_stations()}
    assert by_id[station["station_id"]].bikes_available == count


@pytest.mark.parametrize(
    ("literal", "type_id"),
    [
        ("9007199254740993.0", "9007199254740993"),
        ("7.0", "7"),
        ("7.00000000000000001", None),
    ],
)
async def test_a_numeric_vehicle_type_id_reads_as_written(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    literal: str,
    type_id: str | None,
) -> None:
    _mock_catalog(mock_api)
    types = copy.deepcopy(VEHICLE_TYPES)
    first = types["data"]["vehicle_types"][0]
    first["vehicle_type_id"] = "@id"
    body = json.dumps(types).replace('"@id"', literal)
    mock_api.get(
        "/gbfs/vehicle_types.json", body=body.encode(), content_type="application/json"
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    ids = [found.id for found in await handle.get_vehicle_types()]
    # The fixture's others keep their ids (one has none and is skipped).
    assert ids == [*([type_id] if type_id is not None else []), "scooter"]


def test_a_gbfs_alert_refuses_a_naive_instant() -> None:
    # No periods: nothing to compare with, so only the refusal can raise.
    alert = _gbfs_alert()
    assert alert.is_active(datetime(2026, 7, 1, tzinfo=UTC))
    with pytest.raises(ValueError, match="at must be timezone-aware"):
        alert.is_active(datetime(2026, 7, 1))
