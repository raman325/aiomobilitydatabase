"""GBFS conformance: the spec's MUST/SHOULD clauses the handle honours."""

import json
import math
from datetime import UTC, date, datetime, timedelta, timezone

import pytest
from hypothesis import given
from hypothesis import strategies as st

from aiomobilitydatabase.feeds._vocab import vocab_or_none
from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.exceptions import FeedParseError, SourceConnectionError
from aiomobilitydatabase.feeds.gbfs import (
    GbfsFeedHandle,
    _datetime,
    _document_lifetime,
    _endpoints_from_discovery,
    _iso_date,
    _localized,
    _one_language,
    _plain_text,
    _record_id,
    _rental_uris,
    _reported_at,
    _ttl_seconds,
    _version_key,
)
from aiomobilitydatabase.feeds.geo import Circle
from aiomobilitydatabase.feeds.models import GbfsFormFactor

from tests.feeds.fixtures import GBFS_FEED, TOKEN_RESPONSE, with_base
from tests.mock_server import MockApi

NOW = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


def _mock_catalog(mock_api: MockApi) -> None:
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get(
        "/v1/gbfs_feeds/gbfs-300", payload=with_base(GBFS_FEED, mock_api.url())
    )


def _doc(data: dict[str, object], *, ttl: int = 60) -> dict[str, object]:
    """A GBFS document updated just now."""
    return {
        "ttl": ttl,
        "last_updated": int(datetime.now(UTC).timestamp()),
        "data": data,
    }


# -- D1, D2, U13: 3.0 localized fields ------------------------------------------


async def test_30_localized_urls_and_names_are_read(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """3.0 made terms_url, privacy_url, short_name, operator and alert urls
    localized lists; each is read in the preferred language."""
    _mock_catalog(mock_api)
    fr, en = "fr", "en"
    mock_api.get(
        "/gbfs/system_information.json",
        payload=_doc(
            {
                "system_id": "s",
                "short_name": [{"text": "TB", "language": en}],
                "operator": [{"text": "Op", "language": en}],
                "terms_url": [
                    {"text": "https://x/conditions", "language": fr},
                    {"text": "https://x/terms", "language": en},
                ],
                "privacy_url": [{"text": "https://x/privacy", "language": en}],
            }
        ),
    )
    alert = {
        "alert_id": "a",
        "type": "other",
        "summary": [{"text": "Closed", "language": en}],
        "url": [{"text": "https://x/alert", "language": en}],
        "times": [{"start": "2026-07-31T12:00:00Z"}],
    }
    mock_api.get("/gbfs/system_alerts.json", payload=_doc({"alerts": [alert]}))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    info = await handle.get_system_info()
    assert (info.short_name, info.operator) == ("TB", "Op")
    assert (info.terms_url, info.privacy_url) == (
        "https://x/terms",
        "https://x/privacy",
    )
    [read] = await handle.get_alerts()
    assert read.url == "https://x/alert"
    assert read.active_periods == ((datetime(2026, 7, 31, 12, tzinfo=UTC), None),)


@given(url=st.from_regex(r"https://[a-z]{1,8}\.example/[a-z]{0,8}", fullmatch=True))
def test_a_2x_url_and_its_30_localized_form_read_alike(url: str) -> None:
    localized = [
        {"text": "https://other/", "language": "de"},
        {"text": url, "language": "en"},
    ]
    assert _localized(url) == _localized(localized) == url


# -- D4: an OPTIONAL file that answers 404 -----------------------------------------


@pytest.mark.parametrize(
    ("path", "getter"),
    [
        ("/gbfs/vehicle_types.json", "get_vehicle_types"),
        ("/gbfs/system_pricing_plans.json", "get_pricing_plans"),
        ("/gbfs/system_regions.json", "get_regions"),
        ("/gbfs/system_alerts.json", "get_alerts"),
    ],
)
async def test_an_optional_file_answering_404_is_no_records(
    mock_api: MockApi, feeds_client: MobilityFeedsClient, path: str, getter: str
) -> None:
    """ "OPTIONAL files MAY 404. A 404 of an OPTIONAL file SHOULD NOT be
    considered an error." Any other error still is."""
    _mock_catalog(mock_api)
    mock_api.get(path, status=404, body=b"", content_type="text/plain")
    mock_api.get(path, status=500, body=b"", content_type="text/plain")
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert await getattr(handle, getter)() == []
    with pytest.raises(SourceConnectionError) as excinfo:
        await getattr(handle, getter)()
    assert excinfo.value.status == 500


@pytest.mark.parametrize("vehicle_file", ["vehicle_status", "free_bike_status"])
@pytest.mark.parametrize("docked", [True, False])
async def test_a_vehicle_file_answering_404_is_no_records_only_where_optional(
    mock_api: MockApi,
    direct_client: MobilityFeedsClient,
    vehicle_file: str,
    docked: bool,
) -> None:
    """vehicle_status (free_bike_status before 3.0) is "REQUIRED for free
    floating (dockless) vehicles. OPTIONAL for station based (docked)
    vehicles": its 404 is no vehicles for a system publishing stations, and
    still an error for one that doesn't. Any other error is one for both."""
    names = [vehicle_file, *(["station_information"] if docked else [])]
    feeds = [
        {"name": name, "url": mock_api.url(f"/gbfs/{name}.json")} for name in names
    ]
    mock_api.get(
        "/gbfs/gbfs.json", payload={**_doc({"feeds": feeds}), "version": "3.0"}
    )
    path = f"/gbfs/{vehicle_file}.json"
    mock_api.get(path, status=404, body=b"", content_type="text/plain")
    mock_api.get(path, status=500, body=b"", content_type="text/plain")
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    if docked:
        assert await handle.get_vehicles() == []
    else:
        with pytest.raises(SourceConnectionError) as missing:
            await handle.get_vehicles()
        assert missing.value.status == 404
    with pytest.raises(SourceConnectionError) as failed:
        await handle.get_vehicles()
    assert failed.value.status == 500


# -- D5: the discovery document's ttl --------------------------------------------


async def test_a_moved_endpoint_is_followed_once_discovery_lapses(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """gbfs.json has a ttl like every file: once it lapses, discovery is
    asked again and an endpoint the system moved is followed."""

    def discovery(path: str) -> dict[str, object]:
        feeds = [{"name": "system_information", "url": mock_api.url(path)}]
        return {**_doc({"feeds": feeds}, ttl=60), "version": "3.0"}

    info = _doc({"system_id": "s", "name": "Old"}, ttl=0)
    mock_api.get("/gbfs/gbfs.json", payload=discovery("/gbfs/si-v1.json"))
    mock_api.get("/gbfs/si-v1.json", payload=info)
    mock_api.get("/gbfs/si-v1.json", payload=info)
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert (await handle.get_system_info()).name == "Old"
    assert (await handle.get_system_info()).name == "Old"  # discovery still fresh
    # Discovery's ttl lapses: asked again, and the endpoint has moved.
    stale = handle._docs._entries[mock_api.url("/gbfs/gbfs.json")]
    stale.stored_at -= 61
    mock_api.get("/gbfs/gbfs.json", payload=discovery("/gbfs/si-v2.json"))
    mock_api.get("/gbfs/si-v2.json", payload=_doc({"system_id": "s", "name": "New"}))
    assert (await handle.get_system_info()).name == "New"
    hits = [r.path for r in mock_api.requests if r.path == "/gbfs/gbfs.json"]
    assert len(hits) == 2


@pytest.fixture
async def direct_client():  # type: ignore[no-untyped-def]
    async with MobilityFeedsClient() as client:
        yield client


# -- D9: a docked vehicle without coordinates ------------------------------------


async def test_a_docked_vehicle_without_coordinates_is_kept(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """lat/lon are REQUIRED only without a station_id: a docked vehicle is
    kept with None coordinates, and a zone places it at its station; a row
    with neither is invalid."""
    _mock_catalog(mock_api)
    bikes = [
        {"bike_id": "docked", "station_id": "here", "is_reserved": False},
        {"bike_id": "elsewhere", "station_id": "far", "is_reserved": False},
        {"bike_id": "loose", "lat": 34.05, "lon": -118.25},
        {"bike_id": "lost", "is_reserved": False},
    ]
    stations = [
        {"station_id": "here", "lat": 34.05, "lon": -118.25},
        {"station_id": "far", "lat": 40.7, "lon": -74.0},
    ]
    for _ in range(2):
        mock_api.get("/gbfs/free_bike_status.json", payload=_doc({"bikes": bikes}))
    mock_api.get("/gbfs/station_information.json", payload=_doc({"stations": stations}))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {v.id: v for v in await handle.get_vehicles()}
    assert set(by_id) == {"docked", "elsewhere", "loose"}
    assert (by_id["docked"].latitude, by_id["docked"].station_id) == (None, "here")
    assert by_id["docked"].unreadable_fields == ()  # it states none
    zone = Circle(latitude=34.05, longitude=-118.25, radius_m=1000)
    zoned = await handle.get_vehicles(zone)
    assert sorted(v.id for v in zoned) == ["docked", "loose"]
    assert next(v for v in zoned if v.id == "docked").latitude is None  # as published


async def test_a_latitude_past_a_pole_is_no_position(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """WGS 84 latitude is within [-90, 90]: a station or vehicle published
    past a pole has no position. The station is listed with None
    coordinates and is in no zone; a docked vehicle is placed at its
    station; a free-floating one past a pole is invalid, as with no
    coordinates at all. Each lists the coordinates it states in
    ``unreadable_fields``: its None is unknown, not left out."""
    _mock_catalog(mock_api)
    bikes = [
        {"bike_id": "docked", "station_id": "here", "lat": 95.0, "lon": 0.0},
        {"bike_id": "loose", "lat": 34.05, "lon": -118.25},
        {"bike_id": "lost", "lat": -91.0, "lon": -118.25},
    ]
    stations = [
        {"station_id": "here", "lat": 34.05, "lon": -118.25},
        {"station_id": "north", "lat": 95.0, "lon": -118.25},
        {"station_id": "south", "lat": "-1e300", "lon": -118.25},
    ]
    for _ in range(2):
        mock_api.get("/gbfs/free_bike_status.json", payload=_doc({"bikes": bikes}))
    for _ in range(2):
        mock_api.get(
            "/gbfs/station_information.json", payload=_doc({"stations": stations})
        )
    mock_api.get("/gbfs/station_status.json", payload=_doc({"stations": []}))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    by_id = {v.id: v for v in await handle.get_vehicles()}
    assert set(by_id) == {"docked", "loose"}
    assert (by_id["docked"].latitude, by_id["docked"].longitude) == (None, None)
    assert by_id["docked"].unreadable_fields == ("lat", "lon")
    assert by_id["loose"].unreadable_fields == ()
    zone = Circle(latitude=34.05, longitude=-118.25, radius_m=1000)
    zoned = {v.id: v for v in await handle.get_vehicles(zone)}
    assert sorted(zoned) == ["docked", "loose"]
    # Placed at its station for the zone; the record stays as published.
    assert (zoned["docked"].latitude, zoned["docked"].unreadable_fields) == (
        None,
        ("lat", "lon"),
    )
    stations_by_id = {s.id: s for s in await handle.get_stations()}
    assert stations_by_id["here"].unreadable_fields == ()
    for station_id in ("north", "south"):
        found = stations_by_id[station_id]
        assert (found.latitude, found.longitude) == (None, None)
        assert found.unreadable_fields == ("lat", "lon")
    pole = Circle(latitude=90.0, longitude=0.0, radius_m=math.inf)
    assert [s.id for s in await handle.get_stations(pole)] == ["here"]


async def test_a_coordinate_stated_but_not_shown_is_unreadable(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Half a position is no position, so the half stated is listed; a
    blank or null coordinate is absent, not listed. ``lat`` and ``lon``
    come first, in the record's order, before ``available_until``."""
    _mock_catalog(mock_api)
    bikes = [
        {
            "bike_id": "half",
            "station_id": "here",
            "lat": 34.05,
            "available_until": "tomorrow",
        },
        {"bike_id": "blank", "station_id": "here", "lat": "  ", "lon": ""},
        {"bike_id": "null", "station_id": "here", "lat": None, "lon": None},
        {"bike_id": "junk", "station_id": "here", "lat": "x", "lon": -118.25},
    ]
    stations = [
        {"station_id": "here", "lat": 34.05, "lon": -118.25},
        {"station_id": "half", "lon": -118.25},
        {"station_id": "blank", "lat": " ", "lon": " "},
    ]
    mock_api.get("/gbfs/free_bike_status.json", payload=_doc({"bikes": bikes}))
    mock_api.get("/gbfs/station_information.json", payload=_doc({"stations": stations}))
    mock_api.get("/gbfs/station_status.json", payload=_doc({"stations": []}))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    vehicles = {v.id: v.unreadable_fields for v in await handle.get_vehicles()}
    assert vehicles == {
        "half": ("lat", "available_until"),
        "blank": (),
        "null": (),
        "junk": ("lat", "lon"),
    }
    found = {s.id: s for s in await handle.get_stations()}
    assert {s.id: s.unreadable_fields for s in found.values()} == {
        "here": (),
        "half": ("lon",),
        "blank": (),
    }
    assert (found["half"].latitude, found["half"].longitude) == (None, None)


async def test_a_failed_discovery_re_read_keeps_the_last_table(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """The table only says where the documents are -- each still fetched
    fresh -- so a re-read that fails keeps the one that worked."""
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/si.json")}]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}, ttl=0))
    mock_api.get("/gbfs/gbfs.json", status=503, body=b"", content_type="text/plain")
    mock_api.get("/gbfs/gbfs.json", payload={"data": {}})  # parses to no feeds
    for name in ("One", "Two"):
        mock_api.get(
            "/gbfs/si.json", payload=_doc({"system_id": "s", "name": name}, ttl=0)
        )
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert (await handle.get_system_info()).name == "One"
    assert (await handle.get_system_info()).name == "Two"


# -- D10: BCP 47 tags are case-insensitive ---------------------------------------


def test_language_tags_match_in_any_case() -> None:
    names = [{"text": "Vélos", "language": "fr"}, {"text": "Bikes", "language": "EN"}]
    assert _localized(names) == "Bikes"


async def test_a_2x_discovery_language_key_matches_in_any_case(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/en.json")}]
    other = [{"name": "system_information", "url": mock_api.url("/gbfs/fr.json")}]
    discovery = _doc({"fr": {"feeds": other}, "EN": {"feeds": feeds}})
    mock_api.get("/gbfs/gbfs.json", payload=discovery)
    mock_api.get("/gbfs/en.json", payload=_doc({"system_id": "s", "name": "Bikes"}))
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert (await handle.get_system_info()).name == "Bikes"


# -- D3: timestamps and dates ------------------------------------------------------


@given(
    when=st.datetimes(min_value=datetime(1971, 1, 1), max_value=datetime(9998, 1, 1)),
    offset=st.integers(-14 * 60, 14 * 60),
)
def test_an_rfc3339_timestamp_round_trips_and_needs_its_offset(
    when: datetime, offset: int
) -> None:
    aware = when.replace(tzinfo=timezone(timedelta(minutes=offset)))
    assert _reported_at(aware.isoformat()) == aware
    assert _reported_at(when.isoformat()) is None  # no offset: no instant


@given(day=st.dates())
def test_a_gbfs_date_is_only_yyyy_mm_dd(day: date) -> None:
    if day.year >= 1000:
        assert _iso_date(day.isoformat()) == day
    assert _iso_date(f"{day.year:04d}{day.month:02d}{day.day:02d}") is None
    assert _iso_date(day.strftime("%G-W%V-%u")) is None


# -- D11, U1, U2: the document ttl -------------------------------------------------


@pytest.mark.parametrize("last_updated", [None, "yesterday", "2026-07-31T12:00:00"])
def test_a_ttl_that_cant_be_placed_in_time_declares_nothing_fresh(
    last_updated: object,
) -> None:
    """last_updated is REQUIRED and anchors the ttl: without a usable one,
    the ttl can't be placed, so the document is stale now."""
    document: dict[str, object] = {"ttl": 3600, "data": {}}
    if last_updated is not None:
        document["last_updated"] = last_updated
    assert _document_lifetime(document, None, NOW) == 0.0


@given(
    ttl=st.integers(0, 10**6),
    age=st.integers(-3600, 2 * 10**6),
    offset=st.integers(-14 * 60, 14 * 60),
    header=st.none() | st.floats(0, 10**7),
)
def test_the_ttl_counts_from_last_updated_in_either_format(
    ttl: int, age: int, offset: int, header: float | None
) -> None:
    """A 2.x POSIX and a 3.0 RFC 3339 last_updated anchor the ttl alike; the
    result is what's left of it (never more than ttl, a future
    last_updated being clock skew), the shorter of it and the headers'."""
    updated = NOW - timedelta(seconds=age)
    local = updated.astimezone(timezone(timedelta(minutes=offset)))
    posix = {"ttl": ttl, "last_updated": int(updated.timestamp())}
    rfc3339 = {"ttl": ttl, "last_updated": local.isoformat()}
    left = float(min(ttl, max(0, ttl - age)))
    expected = left if header is None else min(left, header)
    assert _document_lifetime(posix, header, NOW) == expected
    assert _document_lifetime(rfc3339, header, NOW) == expected
    assert _document_lifetime({"data": {}}, header, NOW) == header


# -- U3: 3.0 num_vehicles_disabled -------------------------------------------------


async def test_the_30_disabled_count_is_read(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    station = {"station_id": "st", "lat": 34.05, "lon": -118.25}
    status = {
        "station_id": "st",
        "num_vehicles_available": 3,
        "num_vehicles_disabled": 2,
    }
    mock_api.get(
        "/gbfs/station_information.json", payload=_doc({"stations": [station]})
    )
    mock_api.get("/gbfs/station_status.json", payload=_doc({"stations": [status]}))
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    [read] = await handle.get_stations()
    assert (read.bikes_available, read.bikes_disabled) == (3, 2)


async def test_a_document_that_isnt_json_is_a_parse_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get(
        "/gbfs/system_information.json",
        body=b"<html>oops</html>",
        content_type="text/html",
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    with pytest.raises(FeedParseError, match="Malformed GBFS JSON"):
        await handle.get_system_info()


@given(
    when=st.datetimes(min_value=datetime(1, 1, 2), max_value=datetime(9999, 12, 30)),
    offset=st.integers(-(23 * 60 + 59), 23 * 60 + 59),
)
def test_an_rfc3339_timestamp_reads_as_utc(when: datetime, offset: int) -> None:
    """Every feeds-layer timestamp is tz-aware UTC (docs/behavior.md): a 3.0
    last_reported keeps its instant but not its offset."""
    aware = when.replace(tzinfo=timezone(timedelta(minutes=offset)))
    reported = _reported_at(aware.isoformat())
    assert reported is not None
    assert reported.tzinfo is UTC
    assert reported == aware


@pytest.mark.parametrize(
    "value",
    ["0001-01-01T00:30:00+01:00", "9999-12-31T23:30:00-01:00"],
)
def test_an_rfc3339_timestamp_utc_cannot_hold_is_none(value: str) -> None:
    """Year 1 ahead of UTC and 9999 behind it name instants before year 1
    or after 9999 in UTC: no datetime holds them."""
    assert _reported_at(value) is None


# -- Robustness: deep nesting and unparseable endpoint URLs ----------------------

_DEEP = b"[" * 100_000 + b"]" * 100_000


async def test_a_deeply_nested_discovery_document_is_a_parse_error(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """Before 3.14, json raises RecursionError for nesting past the
    interpreter's stack ("Malformed GBFS JSON"); 3.14 parses it, and the
    array is no envelope. Either way a FeedParseError, never a bare
    RecursionError."""
    mock_api.get("/gbfs/gbfs.json", body=_DEEP, content_type="application/json")
    with pytest.raises(FeedParseError):
        await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))


async def test_a_deeply_nested_endpoint_document_is_a_parse_error(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/si.json")}]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}))
    mock_api.get("/gbfs/si.json", body=_DEEP, content_type="application/json")
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    with pytest.raises(FeedParseError):
        await handle.get_system_info()


_UNPARSEABLE_URLS = [
    "http://127.0.0.1:99999/station_information.json",  # port past 65535
    "http://[::1/station_information.json",  # unclosed IPv6 bracket
    "http://[::1]:70000/station_information.json",
    "http://[::1]:@/station_information.json",  # yarl raises IndexError
    "http://a..b/station_information.json",  # an empty label: no IDNA name
    f"http://{'a' * 64}.com/station_information.json",  # a label past 63
]


@pytest.mark.parametrize("url", _UNPARSEABLE_URLS)
async def test_an_endpoint_url_aiohttp_cannot_parse_is_a_connection_error(
    mock_api: MockApi, direct_client: MobilityFeedsClient, url: str
) -> None:
    """A discovery document is producer data: an endpoint URL in it that no
    request can be made to is a source problem, like an unsupported scheme."""
    feeds = [
        {"name": "station_information", "url": url},
        {"name": "station_status", "url": mock_api.url("/gbfs/ss.json")},
    ]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}))
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    with pytest.raises(SourceConnectionError):
        await handle.get_stations()


@pytest.mark.parametrize("url", _UNPARSEABLE_URLS)
async def test_a_discovery_url_aiohttp_cannot_parse_is_a_connection_error(
    direct_client: MobilityFeedsClient, url: str
) -> None:
    with pytest.raises(SourceConnectionError):
        await direct_client.get_gbfs_feed_from_url(url)


@pytest.mark.parametrize(
    "version",
    [
        chr(0xFF13) + ".0",
        "٣.0",
        "3_0.1",
        "\u00a03.0",  # only spaces at or below U+0020 are trimmed
        "3.0\u3000",
        "3..0",
        "",
        "v3",
        "3.1-",
        "3.1-RC-2",
        "3.1-" + chr(0xFF32) + "C",  # a fullwidth letter
        "3.1-RC" + chr(0xFF12),  # a fullwidth digit
        "3.1RC",
    ],
)
def test_a_version_that_isnt_ascii_dotted_digits_sorts_lowest(version: str) -> None:
    """int() also reads other scripts' digits, spaces and _ grouping: a
    corrupt catalog version must not sort as the version it resembles."""
    assert _version_key(version) == _version_key(None) < _version_key("0")


def test_dotted_versions_sort_numerically() -> None:
    assert _version_key("2.3") < _version_key("3.0") < _version_key("3.10")


def test_a_pre_release_ranks_just_below_its_release() -> None:
    """The catalog lists 3.1-RC: newer than 3.0 and 2.3, older than 3.1."""
    order = ["1.1", "2.3", "3.0", "3.1-RC", "3.1-RC2", "3.1", "3.1.1-RC", "3.2-RC"]
    keys = [_version_key(version) for version in order]
    assert keys == sorted(keys)
    assert len(set(keys)) == len(keys)


def test_trailing_zero_components_name_the_same_version() -> None:
    assert _version_key("3") == _version_key("3.0") == _version_key("3.0.0")
    assert _version_key("3.0-RC") < _version_key("3") < _version_key("3.0.1")
    assert _version_key("3.0-RC") == _version_key("3-RC")


async def test_create_resolves_a_pre_release_newer_than_its_predecessors() -> None:
    """GbfsFeedHandle.create takes the newest version with endpoints: a
    3.1-RC beside 2.3 is the newer, not junk sorting below it."""

    class _Endpoint:
        def __init__(self, url: str) -> None:
            self.name, self.url, self.language = "system_information", url, None

    class _Version:
        def __init__(self, version: str, url: str) -> None:
            self.version, self.endpoints = version, [_Endpoint(url)]

    class _Feed:
        def __init__(self) -> None:
            self.versions = [
                _Version("3.1-RC", "https://e.com/31rc"),
                _Version("2.3", "https://e.com/23"),
            ]

    class _Catalog:
        async def get_gbfs_feed(self, feed_id: str) -> object:
            return _Feed()

    class _Client:
        catalog = _Catalog()

    handle = await GbfsFeedHandle.create(_Client(), "f")  # type: ignore[arg-type]
    assert handle._endpoints == {"system_information": "https://e.com/31rc"}


@pytest.mark.parametrize("charset", ["iso-8859-1", "base64", "rot13", "utf-16"])
async def test_a_gbfs_document_is_utf_8_whatever_its_charset_says(
    mock_api: MockApi, direct_client: MobilityFeedsClient, charset: str
) -> None:
    """RFC 8259 sections 8.1 and 11: JSON between systems is UTF-8, and a
    charset parameter has no effect on a compliant recipient -- read by it,
    "Caf\u00e9" became mojibake, and base64 raised a bare LookupError."""
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/si.json")}]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}))
    body = json.dumps(_doc({"system_id": "s", "name": "Caf\u00e9"}), ensure_ascii=False)
    mock_api.get(
        "/gbfs/si.json",
        body=body.encode("utf-8"),
        headers={"Content-Type": f"application/json; charset={charset}"},
    )
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert (await handle.get_system_info()).name == "Caf\u00e9"


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
async def test_a_gbfs_document_with_a_non_json_number_is_a_parse_error(
    mock_api: MockApi, direct_client: MobilityFeedsClient, constant: str
) -> None:
    """Python's json reads NaN and Infinity; JSON has neither."""
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/si.json")}]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}))
    body = (
        '{"ttl": 0, "last_updated": 0, "data": {"system_id": "s", "x": '
        + constant
        + "}}"
    )
    mock_api.get("/gbfs/si.json", body=body.encode(), content_type="application/json")
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    with pytest.raises(FeedParseError, match="Malformed GBFS JSON"):
        await handle.get_system_info()


@pytest.mark.parametrize("ttl", ["\u0663\u0660", "1_0", "inf", "nan", "60s", "0x3c"])
def test_a_string_ttl_that_isnt_an_ascii_number_is_unusable(ttl: str) -> None:
    """float() also reads other scripts' digits and 1_0: a corrupt ttl must
    not become a lifetime."""
    assert _ttl_seconds(ttl) is None


@pytest.mark.parametrize(
    ("ttl", "seconds"),
    [
        ("60", 60.0),
        (" 60\t", 60.0),
        ("\x0160\n\r", 60.0),  # trimmed as every GBFS text is (_trim)
        ("1.5", 1.5),
        ("1e2", 100.0),
    ],
)
def test_a_string_ttl_in_ascii_reads(ttl: str, seconds: float) -> None:
    assert _ttl_seconds(ttl) == seconds


@pytest.mark.parametrize(
    "body",
    [
        b'{"ttl": 0, "last_updated": 0, "data": {"system_id": "a\xed\xa0\x80b"}}',
        b'{"data": {"x": "\xff"}}',
    ],
)
async def test_a_gbfs_body_that_isnt_utf_8_is_a_parse_error(
    mock_api: MockApi, direct_client: MobilityFeedsClient, body: bytes
) -> None:
    """json.loads on bytes decoded encoded surrogates (surrogatepass)."""
    mock_api.get("/gbfs/gbfs.json", body=body, content_type="application/json")
    with pytest.raises(FeedParseError, match="Malformed GBFS JSON"):
        await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))


# -- Published files ---------------------------------------------------------------


async def test_file_names_are_the_files_discovery_lists(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """Whether a file is published is the discovery table's answer: an empty
    getter can't tell it (a dockless system with every vehicle rented)."""
    feeds = [
        {"name": "system_information", "url": mock_api.url("/gbfs/si.json")},
        {"name": "vehicle_status", "url": mock_api.url("/gbfs/vs.json")},
    ]
    mock_api.get(
        "/gbfs/gbfs.json", payload={**_doc({"feeds": feeds}), "version": "3.0"}
    )
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert await handle.get_file_names() == frozenset(
        {"system_information", "vehicle_status"}
    )


async def test_a_failed_discovery_re_read_keeps_the_last_file_names(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """The names come from the table a failed re-read keeps, so asking for
    them doesn't raise once the handle exists."""
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/si.json")}]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}, ttl=0))
    mock_api.get("/gbfs/gbfs.json", status=503, body=b"", content_type="text/plain")
    mock_api.get("/gbfs/gbfs.json", payload={"data": {}})  # parses to no feeds
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert await handle.get_file_names() == frozenset({"system_information"})
    assert await handle.get_file_names() == frozenset({"system_information"})
    hits = [r.path for r in mock_api.requests if r.path == "/gbfs/gbfs.json"]
    assert len(hits) == 3  # created, then both failed re-reads


async def test_file_names_of_a_catalog_handle_are_the_catalogs_endpoints(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    (version,) = GBFS_FEED["versions"]
    assert await handle.get_file_names() == frozenset(
        endpoint["name"] for endpoint in version["endpoints"]
    )


async def test_file_names_of_a_catalog_handle_without_endpoints_are_none(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get(
        "/v1/gbfs_feeds/gbfs-300",
        payload=with_base({**GBFS_FEED, "versions": []}, mock_api.url()),
    )
    handle = await feeds_client.get_gbfs_feed("gbfs-300")
    assert await handle.get_file_names() == frozenset()


# -- Blank text is no text --------------------------------------------------------


@pytest.mark.parametrize("blank", ["", " ", "   ", "\t\n", "\x01", "\x1f "])
def test_blank_text_is_none(blank: str) -> None:
    """Empty or whitespace-only text -- a 2.x string or a 3.0 localized
    entry -- is no text, as a blank GTFS stop name is no name."""
    assert _plain_text(blank) is None
    assert _localized(blank) is None
    assert _localized([{"text": blank, "language": "en"}]) is None


@pytest.mark.parametrize("text", ["\u00a0", "\u3000", " \u2028 "])
def test_other_unicode_whitespace_is_text(text: str) -> None:
    """Blank is the static reader's: characters at or below U+0020 only.
    Other Unicode whitespace is a value, as it is in stops.txt."""
    read = text.strip(" ")  # the spaces at or below U+0020 around it go
    assert _plain_text(text) == read
    assert _localized([{"text": text, "language": "en"}]) == read
    assert _record_id(text) == read


def test_text_loses_only_the_spaces_around_it() -> None:
    """A value is read trimmed, as a static cell is: free text keeps the
    spacing inside it and loses the spaces around it."""
    assert _plain_text(" Dock  A\t") == "Dock  A"
    assert _localized([{"text": " Vélos", "language": "fr"}]) == "Vélos"
    assert _rental_uris({"web": " https://e.com/r\n"}) == {"web": "https://e.com/r"}


@pytest.mark.parametrize("pad", [" ", "\t\n", "\x01"])
def test_a_token_reads_the_same_with_spaces_around_it(pad: str) -> None:
    """Dates, datetimes, versions, vocabulary values, numbers and ids are
    one token each, read trimmed like every value: the spaces around one
    are not part of it, as around a static cell."""
    instant = datetime(2024, 1, 1, tzinfo=UTC)
    assert _iso_date(f"{pad}2024-01-01{pad}") == date(2024, 1, 1)
    assert _datetime(f"{pad}2024-01-01T00:00:00Z{pad}") == instant
    assert _reported_at(f"{pad}2024-01-01T00:00:00Z{pad}") == instant
    assert _version_key(f"{pad}2.3{pad}") == _version_key("2.3")
    assert _ttl_seconds(f"{pad}60{pad}") == 60
    assert vocab_or_none(GbfsFormFactor, f"{pad}bicycle{pad}") is GbfsFormFactor.BICYCLE
    assert _record_id(f"{pad}S1{pad}") == "S1"
    feeds = [{"name": f"{pad}system_information{pad}", "url": f"{pad}https://e/s"}]
    assert _endpoints_from_discovery({"data": {"feeds": feeds}}) == {
        "system_information": "https://e/s"
    }


@pytest.mark.parametrize("pad", ["\u00a0", "\u3000"])
def test_other_unicode_whitespace_around_a_token_is_the_tokens(pad: str) -> None:
    """Only characters at or below U+0020 are trimmed: U+00A0 after a date
    is the value's, which then is no date."""
    assert _iso_date(f"2024-01-01{pad}") is None
    assert _version_key(f"2.3{pad}") == _version_key(None)
    assert vocab_or_none(GbfsFormFactor, f"bicycle{pad}") is None
    assert _record_id(f"{pad}S1") == f"{pad}S1"


def test_a_padded_preferred_tag_is_the_preferred_language() -> None:
    """A tag is read trimmed: " en" is English's text."""
    names = [{"text": "Vélos", "language": "fr"}, {"text": "Bikes", "language": " en"}]
    assert _localized(names) == "Bikes"


def test_a_blank_preferred_entry_gives_way_to_a_usable_one() -> None:
    """A blank text in the preferred language is skipped like a missing
    one, so another language's usable text is shown instead of nothing."""
    names = [{"text": "Vélos", "language": "fr"}, {"text": " ", "language": "en"}]
    assert _localized(names) == "Vélos"


def test_a_blank_rental_uri_is_dropped() -> None:
    """A blank URI links nowhere: it is dropped like a non-string one."""
    assert _rental_uris({"web": " ", "ios": ""}) is None
    assert _rental_uris({"web": " ", "android": "app://x"}) == {"android": "app://x"}


async def test_blank_station_text_reads_as_none(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """End to end: a station's blank name and address read as None."""
    feeds = [
        {"name": "station_information", "url": mock_api.url("/gbfs/si.json")},
        {"name": "station_status", "url": mock_api.url("/gbfs/ss.json")},
    ]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"en": {"feeds": feeds}}))
    station = {
        "station_id": "s1",
        "name": " ",
        "short_name": "",
        "address": "  ",
        "cross_street": "\t",
        "post_code": " ",
        "lat": 38.9,
        "lon": -77.0,
    }
    mock_api.get("/gbfs/si.json", payload=_doc({"stations": [station]}))
    mock_api.get("/gbfs/ss.json", payload=_doc({"stations": []}))
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    [read] = await handle.get_stations()
    assert read.name is None
    assert read.short_name is None
    assert read.address is None
    assert read.cross_street is None
    assert read.post_code is None


# -- Blank ids and endpoint URLs are none ---------------------------------------


@pytest.mark.parametrize("blank", ["", " ", "\t", "\x00"])
def test_a_blank_id_is_no_id(blank: str) -> None:
    """A blank id collides across records as an empty one does: neither
    is an id."""
    assert _record_id(blank) is None
    assert _record_id(f"s{blank}1") == f"s{blank}1"  # its inner spacing is kept


@pytest.mark.parametrize("blank", ["", "  "])
async def test_a_blank_system_id_is_a_parse_error(
    mock_api: MockApi, direct_client: MobilityFeedsClient, blank: str
) -> None:
    """system_id is REQUIRED: a blank one is as missing as an empty one."""
    feeds = [{"name": "system_information", "url": mock_api.url("/gbfs/si.json")}]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"feeds": feeds}))
    mock_api.get("/gbfs/si.json", payload=_doc({"system_id": blank, "name": "S"}))
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    with pytest.raises(FeedParseError, match="no system_id"):
        await handle.get_system_info()


async def test_a_station_with_a_blank_id_is_skipped(
    mock_api: MockApi, direct_client: MobilityFeedsClient
) -> None:
    """A station row whose station_id is blank is skipped like one without."""
    feeds = [
        {"name": "station_information", "url": mock_api.url("/gbfs/si.json")},
        {"name": "station_status", "url": mock_api.url("/gbfs/ss.json")},
    ]
    mock_api.get("/gbfs/gbfs.json", payload=_doc({"en": {"feeds": feeds}}))
    rows = [
        {"station_id": "  ", "name": "Blank", "lat": 38.9, "lon": -77.0},
        {"station_id": "", "name": "Empty", "lat": 38.9, "lon": -77.0},
        {"station_id": "s1", "name": "Kept", "lat": 38.9, "lon": -77.0},
    ]
    mock_api.get("/gbfs/si.json", payload=_doc({"stations": rows}))
    mock_api.get("/gbfs/ss.json", payload=_doc({"stations": []}))
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert [station.id for station in await handle.get_stations()] == ["s1"]


class _Endpoint:
    def __init__(self, name: str, url: str, language: str | None = None) -> None:
        self.name, self.url, self.language = name, url, language


class _Version:
    def __init__(self, version: str, endpoints: list[_Endpoint]) -> None:
        self.version, self.endpoints = version, endpoints


async def _created(*versions: _Version) -> GbfsFeedHandle:
    """GbfsFeedHandle.create over a catalog record listing ``versions``."""

    class _Feed:
        def __init__(self) -> None:
            self.versions = list(versions)

    class _Catalog:
        async def get_gbfs_feed(self, feed_id: str) -> object:
            return _Feed()

    class _Client:
        catalog = _Catalog()

    return await GbfsFeedHandle.create(_Client(), "f")  # type: ignore[arg-type]


@pytest.mark.parametrize("blank", ["", "  ", "\t"])
async def test_a_version_whose_endpoint_urls_are_blank_is_not_picked(
    blank: str,
) -> None:
    """A blank endpoint URL locates nothing, as an empty one doesn't: a
    newer version listing only blank URLs has no endpoints, and the older
    usable one is read instead of failing on the blank."""
    handle = await _created(
        _Version("3.0", [_Endpoint("system_information", blank)]),
        _Version("2.3", [_Endpoint("system_information", "https://e.com/23")]),
    )
    assert handle._endpoints == {"system_information": "https://e.com/23"}


async def test_a_blank_endpoint_name_is_no_endpoint() -> None:
    handle = await _created(
        _Version("3.0", [_Endpoint(" ", "https://e.com/30")]),
        _Version("2.3", [_Endpoint("system_information", "https://e.com/23")]),
    )
    assert handle._endpoints == {"system_information": "https://e.com/23"}


# -- A bilingual 2.x catalog record reads one language ---------------------------


@pytest.mark.parametrize("english_first", [True, False])
async def test_a_bilingual_catalog_record_reads_the_preferred_language(
    english_first: bool,
) -> None:
    """A 2.x system publishing two languages lists each endpoint once per
    language. The preferred language's set is read whatever the listing
    order, as from the system's own gbfs.json -- not whichever language
    happened to be listed last."""
    english = [
        _Endpoint("system_information", "https://e.com/en/si", "en"),
        _Endpoint("station_information", "https://e.com/en/st", "en"),
    ]
    french = [
        _Endpoint("system_information", "https://e.com/fr/si", "fr"),
        _Endpoint("station_information", "https://e.com/fr/st", "fr"),
    ]
    listed = english + french if english_first else french + english
    handle = await _created(_Version("2.3", listed))
    assert handle._endpoints == {
        "system_information": "https://e.com/en/si",
        "station_information": "https://e.com/en/st",
    }


@pytest.mark.parametrize("reverse", [False, True])
async def test_without_the_preferred_language_the_fullest_is_read(
    reverse: bool,
) -> None:
    """Neither language preferred: the language listing the most endpoints
    is read -- its whole set, never a mix of the two -- whatever the
    listing order."""
    listed = [
        _Endpoint("system_information", "https://e.com/fr/si", "fr"),
        _Endpoint("system_information", "https://e.com/de/si", "de"),
        _Endpoint("station_information", "https://e.com/de/st", "de"),
    ]
    handle = await _created(_Version("2.3", listed[::-1] if reverse else listed))
    assert handle._endpoints == {
        "system_information": "https://e.com/de/si",
        "station_information": "https://e.com/de/st",
    }


@pytest.mark.parametrize("reverse", [False, True])
async def test_languages_listing_as_many_are_told_apart_by_their_tag(
    reverse: bool,
) -> None:
    """Two languages listing as many endpoints, neither preferred (or both:
    "en" and "en-US"): the tag first in sorted order is read, so the
    listing order never picks the winner."""
    for first, second in (("fr", "de"), ("en-US", "en")):
        listed = [
            _Endpoint("system_information", f"https://e.com/{first}/si", first),
            _Endpoint("system_information", f"https://e.com/{second}/si", second),
        ]
        handle = await _created(_Version("2.3", listed[::-1] if reverse else listed))
        winner = min(first, second)
        assert handle._endpoints == {"system_information": f"https://e.com/{winner}/si"}


def test_a_padded_tag_ties_by_the_tag_it_reads_as() -> None:
    """A tie between " fr" and "de" goes to "de": the tag as read, not as
    listed, decides it (" fr" sorts first as written)."""
    tables = {
        " fr": {"system_information": "https://e.com/fr/si"},
        "de": {"system_information": "https://e.com/de/si"},
    }
    assert _one_language(tables) == {"system_information": "https://e.com/de/si"}


@pytest.mark.parametrize("untagged", [None, "", "  "])
@pytest.mark.parametrize("untagged_first", [True, False])
async def test_an_endpoint_without_a_language_joins_every_language(
    untagged: str | None, untagged_first: bool
) -> None:
    """MobilityData's catalog adds ``gbfs`` with no language to a 2.x
    version whose gbfs.json doesn't list itself (and drops a tag it can't
    read to none). That isn't a language of its own: it joins the one
    read, whose own entries win, so it never stands in for the language's
    files."""
    shared = [
        _Endpoint("gbfs", "https://e.com/gbfs.json", untagged),
        _Endpoint("system_information", "https://e.com/si", untagged),
    ]
    french = [
        _Endpoint("system_information", "https://e.com/fr/si", "fr"),
        _Endpoint("station_information", "https://e.com/fr/st", "fr"),
    ]
    handle = await _created(
        _Version("2.3", shared + french if untagged_first else french + shared)
    )
    assert handle._endpoints == {
        "gbfs": "https://e.com/gbfs.json",
        "system_information": "https://e.com/fr/si",
        "station_information": "https://e.com/fr/st",
    }


async def test_endpoints_without_a_language_are_read_alone_when_all_there_is() -> None:
    """A version listing no language at all (every 3.x record) is read as
    listed; so is one whose languages list nothing usable."""
    handle = await _created(
        _Version(
            "2.3",
            [
                _Endpoint("gbfs", "https://e.com/gbfs.json"),
                _Endpoint("system_information", " ", "fr"),
            ],
        )
    )
    assert handle._endpoints == {"gbfs": "https://e.com/gbfs.json"}


async def test_a_catalog_language_tag_is_read_trimmed() -> None:
    """ " en" and "en" are one language, English, read as one table: its
    two endpoints, not the three French ones, and not half of English."""
    handle = await _created(
        _Version(
            "2.3",
            [
                _Endpoint("system_information", "https://e.com/en/si", " en"),
                _Endpoint("station_information", "https://e.com/en/st", "en\t"),
                _Endpoint("system_information", "https://e.com/fr/si", "fr"),
                _Endpoint("station_information", "https://e.com/fr/st", "fr"),
                _Endpoint("station_status", "https://e.com/fr/ss", "fr"),
            ],
        )
    )
    assert handle._endpoints == {
        "system_information": "https://e.com/en/si",
        "station_information": "https://e.com/en/st",
    }


async def test_a_preferred_language_with_nothing_usable_gives_way() -> None:
    """An English block listing only blank URLs names no endpoints to
    prefer: the next language with usable ones is read."""
    handle = await _created(
        _Version(
            "2.3",
            [
                _Endpoint("system_information", " ", "en"),
                _Endpoint("system_information", "https://e.com/fr/si", "fr"),
            ],
        )
    )
    assert handle._endpoints == {"system_information": "https://e.com/fr/si"}


@pytest.mark.parametrize("english_key", ["en", " en"])
async def test_a_bilingual_discovery_document_reads_the_preferred_language(
    mock_api: MockApi, direct_client: MobilityFeedsClient, english_key: str
) -> None:
    """The discovery path picks the same way (French listed first), its
    language keys read trimmed as every tag is. French lists more, so only
    the preference picks English."""
    french = [
        {"name": "system_information", "url": mock_api.url("/fr/si.json")},
        {"name": "station_information", "url": mock_api.url("/fr/st.json")},
    ]
    english = [{"name": "system_information", "url": mock_api.url("/en/si.json")}]
    mock_api.get(
        "/gbfs/gbfs.json",
        payload=_doc({"fr": {"feeds": french}, english_key: {"feeds": english}}),
    )
    handle = await direct_client.get_gbfs_feed_from_url(mock_api.url("/gbfs/gbfs.json"))
    assert handle._endpoints == {"system_information": mock_api.url("/en/si.json")}
