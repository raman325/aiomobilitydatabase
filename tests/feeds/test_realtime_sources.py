"""Which realtime siblings a handle fetches: live ones only."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
from yarl import URL

from aiomobilitydatabase import EntityType, GtfsRtFeed, MobilityDatabaseNotFoundError
from aiomobilitydatabase.feeds import MobilityFeedsClient, takes_api_key
from aiomobilitydatabase.feeds._catalog_csv import read_catalog
from aiomobilitydatabase.feeds._realtime_sources import fetched, is_live
from aiomobilitydatabase.feeds.models import PublicGtfsFeed, PublicGtfsRtFeed
from aiomobilitydatabase.feeds.public_catalog import _transit_sources
from aiomobilitydatabase.feeds.static_index import StaticIndex
from aiomobilitydatabase.feeds.transit import TransitFeedHandle, _DirectUrls

from tests.feeds.fixtures import (
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.feeds.public_catalog_data import GTFS_ROW, GTFS_RT_ROW, export
from tests.mock_server import MockApi

ZIP_PATH = "/hosted/mdb-100.zip"
CSV_PATH = "/feeds_v2.csv"
LATEST_PATH = "/mdb-10/latest.zip"


def _api(**changes: Any) -> GtfsRtFeed:
    payload = copy.deepcopy(GTFS_RT_FEED)
    payload.update(changes)
    return GtfsRtFeed.from_dict(payload)


@pytest.mark.parametrize(
    ("changes", "live"),
    [
        pytest.param({}, True, id="active"),
        pytest.param({"status": None}, True, id="no-status"),
        pytest.param({"status": "deprecated"}, False, id="deprecated"),
        pytest.param({"status": "inactive"}, False, id="inactive"),
        pytest.param({"status": "development"}, False, id="development"),
        pytest.param({"status": "future"}, False, id="future"),
        pytest.param({"redirects": [{"target_id": "mdb-201"}]}, False, id="redirected"),
        pytest.param(
            {"redirects": [{"target_id": None, "comment": "moved"}]},
            True,
            id="redirect-without-target",
        ),
        pytest.param(
            {"redirects": [{"target_id": ""}]}, True, id="redirect-with-empty-target"
        ),
    ],
)
def test_live_is_active_or_unset_and_not_redirected(
    changes: dict[str, Any], live: bool
) -> None:
    assert is_live(_api(**changes)) is live


@pytest.mark.parametrize(
    ("cells", "live"),
    [
        pytest.param({}, True, id="active"),
        pytest.param({"status": ""}, True, id="no-status"),
        pytest.param({"status": "deprecated"}, False, id="deprecated"),
        # A word this library doesn't know reads as None: no evidence the
        # catalog stopped maintaining the feed.
        pytest.param({"status": "retired"}, True, id="unknown-status"),
        pytest.param({"redirect.id": "mdb-22"}, False, id="redirected"),
    ],
)
def test_the_export_s_feeds_follow_the_same_rule(
    cells: dict[str, str], live: bool
) -> None:
    (feed,) = read_catalog(export({**GTFS_RT_ROW, **cells})).by_id.values()
    assert is_live(feed) is live  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("changes", "fetches"),
    [
        pytest.param({}, True, id="live"),
        pytest.param({"status": "inactive"}, False, id="not-live"),
        pytest.param({"redirects": [{"target_id": "mdb-201"}]}, False, id="redirected"),
        pytest.param({"source_info": None}, False, id="no-source-info"),
        pytest.param({"source_info": {"producer_url": None}}, False, id="no-url"),
        pytest.param({"entity_types": []}, False, id="no-entity-types"),
        pytest.param({"entity_types": None}, False, id="entity-types-unset"),
    ],
)
def test_a_handle_fetches_a_live_sibling_with_a_url_and_entity_types(
    changes: dict[str, Any], fetches: bool
) -> None:
    assert fetched(_api(**changes)) is fetches


def _mock_catalog(mock_api: MockApi, *rt_feeds: dict[str, Any]) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds",
        payload=[with_base(feed, base) for feed in rt_feeds],
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")


def _sibling(feed_id: str, path: str, **changes: Any) -> dict[str, Any]:
    payload = copy.deepcopy(GTFS_RT_FEED)
    payload["id"] = feed_id
    payload["source_info"] = {
        **payload["source_info"],
        "producer_url": f"__MOCK__{path}",
    }
    payload.update(changes)
    return payload


async def test_a_catalog_handle_drops_siblings_that_are_not_live(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(
        mock_api,
        GTFS_RT_FEED,
        _sibling("mdb-201", "/rt/old", status="deprecated"),
        _sibling("mdb-202", "/rt/moved", redirects=[{"target_id": "mdb-200"}]),
        _sibling("mdb-203", "/rt/soon", status="development"),
    )
    handle = await feeds_client.get_transit_feed("mdb-100")
    try:
        assert [feed.id for feed in handle.rt_feeds] == ["mdb-200"]
    finally:
        handle.close()


async def test_a_realtime_id_that_is_not_live_still_resolves_its_schedule(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    retired = with_base(_sibling("mdb-201", "/rt/old", status="deprecated"), base)
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-201", payload=retired)
    mock_api.get("/v1/gtfs_rt_feeds/mdb-201", payload=retired)
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[with_base(GTFS_RT_FEED, base)]
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")
    handle = await feeds_client.get_transit_feed("mdb-201")
    try:
        assert handle.static_feed_id == "mdb-100"
        assert [feed.id for feed in handle.rt_feeds] == ["mdb-200"]
    finally:
        handle.close()


async def test_a_public_handle_drops_siblings_that_are_not_live(
    mock_api: MockApi,
) -> None:
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    live = {**GTFS_RT_ROW, "id": "mdb-20", "static_reference": "mdb-10"}
    retired = {**live, "id": "mdb-21", "status": "deprecated"}
    moved = {**live, "id": "mdb-22", "redirect.id": "mdb-20"}
    mock_api.get(
        CSV_PATH, body=export(static, live, retired, moved), content_type="text/csv"
    )
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        handle = await client.public_catalog.get_transit_feed("mdb-10")
        try:
            assert [feed.id for feed in handle.rt_feeds] == ["mdb-20"]
        finally:
            handle.close()


async def test_the_handle_itself_never_fetches_a_sibling_that_is_not_live(
    mock_api: MockApi,
) -> None:
    # Handed one directly, past PublicCatalog's filter: the handle's own
    # factory leaves it out too, and no query requests it.
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    retired = {
        **GTFS_RT_ROW,
        "static_reference": "mdb-10",
        "status": "deprecated",
        "urls.direct_download": mock_api.url("/rt/old"),
    }
    rows = read_catalog(export(static, retired)).by_id
    static_feed, rt_feed = rows["mdb-10"], rows["mdb-20"]
    assert isinstance(static_feed, PublicGtfsFeed)
    assert isinstance(rt_feed, PublicGtfsRtFeed)
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )
    async with MobilityFeedsClient() as client:
        handle = await TransitFeedHandle.create_from_public_catalog(
            client,
            static_feed,
            mock_api.url(LATEST_PATH),
            rt_feeds=[rt_feed],
            api_key="secret",
        )
        try:
            assert handle.rt_feeds == ()
            assert dict(handle.realtime_errors) == {}
            assert await handle.get_alerts() == []
            assert await handle.get_vehicles() == []
            assert not [r for r in mock_api.requests if r.path == "/rt/old"]
        finally:
            handle.close()


async def test_the_handle_never_fetches_a_source_it_cannot_fetch(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    # Live, so kept in rt_feeds, but one has no producer_url and the other
    # declares no entity types: neither is a layer, and no query requests it.
    no_url = copy.deepcopy(GTFS_RT_FEED)
    no_url["id"] = "mdb-201"
    no_url["source_info"] = {**no_url["source_info"], "producer_url": None}
    _mock_catalog(mock_api, no_url, _sibling("mdb-202", "/rt/untyped", entity_types=[]))
    handle = await feeds_client.get_transit_feed("mdb-100", api_key="secret")
    try:
        assert [feed.id for feed in handle.rt_feeds] == ["mdb-201", "mdb-202"]
        assert dict(handle.realtime_errors) == {}
        assert await handle.get_alerts() == []
        assert await handle.get_vehicles() == []
        assert not [r for r in mock_api.requests if r.path.startswith("/rt/")]
    finally:
        handle.close()


async def test_a_public_realtime_id_that_is_not_live_still_resolves_its_schedule(
    mock_api: MockApi,
) -> None:
    static = {**GTFS_ROW, "urls.latest": mock_api.url(LATEST_PATH)}
    retired = {
        **GTFS_RT_ROW,
        "id": "mdb-21",
        "static_reference": "mdb-10",
        "status": "deprecated",
    }
    mock_api.get(CSV_PATH, body=export(static, retired), content_type="text/csv")
    mock_api.head(LATEST_PATH, headers={"ETag": '"d1"'})
    mock_api.get(
        LATEST_PATH,
        body=build_gtfs_zip_bytes(),
        content_type="application/zip",
        headers={"ETag": '"d1"'},
    )
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        handle = await client.public_catalog.get_transit_feed("mdb-21")
        try:
            assert handle.static_feed_id == "mdb-10"
            assert handle.rt_feeds == ()
        finally:
            handle.close()


async def test_a_public_realtime_id_that_is_not_live_names_its_missing_schedule(
    mock_api: MockApi,
) -> None:
    retired = {
        **GTFS_RT_ROW,
        "id": "mdb-21",
        "static_reference": "mdb-10",
        "status": "deprecated",
    }
    mock_api.get(CSV_PATH, body=export(retired), content_type="text/csv")
    async with MobilityFeedsClient(public_catalog_url=mock_api.url(CSV_PATH)) as client:
        with pytest.raises(
            MobilityDatabaseNotFoundError,
            match=r"^Feed mdb-10 \(referenced by mdb-21\) not found$",
        ):
            await client.public_catalog.get_transit_feed("mdb-21")


def test_the_export_lookup_hands_on_only_live_siblings() -> None:
    live = {**GTFS_RT_ROW, "id": "mdb-20", "static_reference": "mdb-10"}
    retired = {**live, "id": "mdb-21", "status": "deprecated"}
    moved = {**live, "id": "mdb-22", "redirect.id": "mdb-20"}
    found = _transit_sources(
        read_catalog(export(GTFS_ROW, live, retired, moved)), "mdb-10"
    )
    assert not isinstance(found, Exception)
    _static, _latest, rt_feeds = found
    assert [feed.id for feed in rt_feeds] == ["mdb-20"]


async def test_a_handle_given_a_sibling_that_is_not_live_has_no_layer_for_it(
    mock_api: MockApi, tmp_path: Path
) -> None:
    # Constructed directly, past every factory's filter: the handle's own
    # rule still leaves the sibling's layers out and never requests it.
    zip_path = tmp_path / "feed.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    retired = with_base(
        _sibling("mdb-201", "/rt/old", status="deprecated"), mock_api.url()
    )
    async with MobilityFeedsClient() as client:
        handle = TransitFeedHandle(
            client,
            None,
            [GtfsRtFeed.from_dict(retired)],
            StaticIndex.build(zip_path, ":memory:", "ds", None),
            "secret",
            direct=_DirectUrls(static_url="https://e.com/g.zip", headers=None),
        )
        try:
            assert dict(handle.realtime_errors) == {}
            assert await handle.get_alerts() == []
            assert not [r for r in mock_api.requests if r.path == "/rt/old"]
        finally:
            handle.close()


CREDENTIALED = "https://u:p@e.com/rt"
UNFETCHABLE = "ftp://e.com/rt"


def _source(**changes: Any) -> dict[str, Any]:
    return {"source_info": {**GTFS_RT_FEED["source_info"], **changes}}


TAKES_API_KEY_CASES = [
    pytest.param({}, True, id="header"),
    pytest.param(_source(authentication_type=1), True, id="query"),
    pytest.param(_source(authentication_type=0), False, id="no-auth"),
    pytest.param(_source(authentication_type=None), False, id="auth-unset"),
    pytest.param(_source(api_key_parameter_name=None), False, id="no-name"),
    # A blank name names no parameter, as an absent one (plain_text).
    pytest.param(
        _source(authentication_type=1, api_key_parameter_name="  "),
        False,
        id="query-blank-name",
    ),
    pytest.param(
        _source(api_key_parameter_name="\x01 "), False, id="header-blank-name"
    ),
    # U+3000 isn't blank (characters at or below U+0020 are), but it is no
    # header field name, so a header source still takes no key.
    pytest.param(
        _source(api_key_parameter_name="\u3000"), False, id="header-name-not-a-token"
    ),
    pytest.param(_source(producer_url=None), False, id="no-url"),
    pytest.param({"entity_types": []}, False, id="no-entity-types"),
    pytest.param({"status": "deprecated"}, False, id="not-live"),
    pytest.param({"redirects": [{"target_id": "mdb-201"}]}, False, id="redirected"),
    pytest.param(_source(api_key_parameter_name="Host"), False, id="reserved-header"),
    pytest.param(_source(api_key_parameter_name="x key"), False, id="no-header-name"),
    pytest.param(
        _source(authentication_type=1, api_key_parameter_name="k\ud800"),
        False,
        id="query-name-not-text",
    ),
    # A key in Authorization beside the URL's own credentials: the handle
    # refuses the request, so the key never goes out.
    pytest.param(
        _source(api_key_parameter_name="Authorization", producer_url=CREDENTIALED),
        False,
        id="authorization-beside-url-credentials",
    ),
    pytest.param(
        _source(api_key_parameter_name="authorization", producer_url=CREDENTIALED),
        False,
        id="authorization-lowercase-beside-url-credentials",
    ),
    pytest.param(
        _source(api_key_parameter_name="Authorization"), True, id="authorization"
    ),
    pytest.param(_source(producer_url=CREDENTIALED), True, id="header-url-credentials"),
    pytest.param(
        _source(authentication_type=1, producer_url=CREDENTIALED),
        True,
        id="query-url-credentials",
    ),
    # A URL no request can be made to is refused before anything is sent.
    pytest.param(_source(producer_url=UNFETCHABLE), False, id="unfetchable-url"),
    pytest.param(
        _source(authentication_type=1, producer_url=UNFETCHABLE),
        False,
        id="query-unfetchable-url",
    ),
]


def _point_at(changes: dict[str, Any], url: str) -> dict[str, Any]:
    """Point the feed's producer_url at ``url``, its credentials kept."""
    changes = copy.deepcopy(changes)
    source = changes.setdefault("source_info", dict(GTFS_RT_FEED["source_info"]))
    given = source.get("producer_url", "")
    if given is not None and given != UNFETCHABLE:
        target = URL(url)
        if given == CREDENTIALED:
            target = target.with_user("u").with_password("p")
        source["producer_url"] = str(target)
    return changes


@pytest.mark.parametrize("feed", ["mdb-1", None, 1])
def test_takes_api_key_refuses_anything_but_a_realtime_feed(feed: object) -> None:
    with pytest.raises(TypeError, match="GtfsRtFeed or PublicGtfsRtFeed"):
        takes_api_key(feed)  # type: ignore[arg-type]


def test_takes_api_key_refuses_a_static_feed() -> None:
    static = PublicGtfsFeed.__new__(PublicGtfsFeed)
    with pytest.raises(TypeError, match="not PublicGtfsFeed"):
        takes_api_key(static)  # type: ignore[arg-type]


@pytest.mark.parametrize(("changes", "takes"), TAKES_API_KEY_CASES)
def test_takes_api_key_follows_the_handle_s_rule(
    changes: dict[str, Any], takes: bool
) -> None:
    assert takes_api_key(_api(**_point_at(changes, "https://e.com/rt"))) is takes


@pytest.mark.parametrize(("changes", "takes"), TAKES_API_KEY_CASES)
async def test_takes_api_key_agrees_with_what_a_handle_sends(
    changes: dict[str, Any],
    takes: bool,
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    tmp_path: Path,
) -> None:
    # The fetch path is the oracle: a key goes out exactly when the answer
    # is True, for the same feed (producer_url pointed at the mock).
    changes = _point_at(changes, mock_api.url("/rt/all"))
    feed = _api(**changes)
    assert takes_api_key(feed) is takes
    zip_path = tmp_path / "feed.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    handle = TransitFeedHandle(
        feeds_client,
        None,
        [feed],
        StaticIndex.build(zip_path, ":memory:", "ds", None),
        "secret",
        direct=_DirectUrls(static_url="https://e.com/g.zip", headers=None),
        skip_failed_realtime=True,
    )
    try:
        mock_api.get("/rt/all", body=b"", content_type="application/x-protobuf")
        await handle.get_vehicles()
    finally:
        handle.close()
    sent = [
        request
        for request in mock_api.requests
        if request.path == "/rt/all"
        and "secret" in (*request.headers.values(), *request.query.values())
    ]
    assert bool(sent) is takes


@pytest.mark.parametrize(("changes", "takes"), TAKES_API_KEY_CASES)
async def test_a_handle_s_layers_follow_fetched_and_takes_api_key(
    changes: dict[str, Any],
    takes: bool,
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    tmp_path: Path,
) -> None:
    # realtime_layers holds a sibling's layers exactly when fetched(),
    # api_key_layers exactly when takes_api_key(); and the handle fetches
    # the source, and sends its key, exactly as the two sets say. (A key
    # name the handle refuses fails the source before any request.)
    changes = _point_at(changes, mock_api.url("/rt/all"))
    feed = _api(**changes)
    layers = frozenset(feed.entity_types or ())
    zip_path = tmp_path / "feed.zip"
    zip_path.write_bytes(build_gtfs_zip_bytes())
    handle = TransitFeedHandle(
        feeds_client,
        None,
        [feed],
        StaticIndex.build(zip_path, ":memory:", "ds", None),
        "secret",
        direct=_DirectUrls(static_url="https://e.com/g.zip", headers=None),
        skip_failed_realtime=True,
    )
    try:
        assert handle.realtime_layers == (layers if fetched(feed) else frozenset())
        assert handle.api_key_layers == (layers if takes else frozenset())
        mock_api.get("/rt/all", body=b"", content_type="application/x-protobuf")
        await handle.get_vehicles()
    finally:
        handle.close()
    requested = [request for request in mock_api.requests if request.path == "/rt/all"]
    keyed = [
        request
        for request in requested
        if "secret" in (*request.headers.values(), *request.query.values())
    ]
    fetched_vp = (
        bool(requested)
        or handle.realtime_errors.get(EntityType.VEHICLE_POSITIONS) is not None
    )
    assert fetched_vp is (EntityType.VEHICLE_POSITIONS in handle.realtime_layers)
    assert bool(keyed) is (EntityType.VEHICLE_POSITIONS in handle.api_key_layers)


def test_takes_api_key_reads_export_feeds_too() -> None:
    (feed,) = read_catalog(export(GTFS_RT_ROW)).by_id.values()
    assert takes_api_key(feed) is True  # type: ignore[arg-type]
    (keyless,) = read_catalog(
        export({**GTFS_RT_ROW, "urls.authentication_type": "0"})
    ).by_id.values()
    assert takes_api_key(keyless) is False  # type: ignore[arg-type]


def test_an_unknown_export_status_counts_as_live() -> None:
    row = {**GTFS_RT_ROW, "status": "a status from a later export"}
    (feed,) = read_catalog(export(row)).by_id.values()
    assert feed.status is None
    assert takes_api_key(feed) is True  # type: ignore[arg-type]
