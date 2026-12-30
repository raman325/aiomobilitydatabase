"""Tests for get_vehicles, get_alerts, and refresh_static."""

import asyncio
import io
import sqlite3
import threading
import zipfile
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from google.transit import gtfs_realtime_pb2

from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.const import STATIC_DB_FILENAME
from aiomobilitydatabase.feeds.exceptions import (
    FeedClosedError,
    SourceConnectionError,
    StaticDataInterruptedError,
)
from aiomobilitydatabase.feeds.geo import Circle
from aiomobilitydatabase.feeds.models import (
    ArrivalsQuery,
    Route,
    ServiceAlert,
    StationGroup,
    TripQuery,
)
from aiomobilitydatabase.feeds.rt import alerts_from_message
from aiomobilitydatabase.feeds.static_index import StaticIndex
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds import fixtures
from tests.feeds.fixtures import (
    _FILES,
    ALERTS,
    ALERTS_TRIP_SCOPED,
    GTFS_FEED,
    GTFS_RT_FEED,
    TOKEN_RESPONSE,
    VEHICLE_POSITIONS,
    build_gtfs_zip_bytes,
    with_base,
)
from tests.mock_server import MockApi

PB = "application/octet-stream"
ZIP_PATH = "/hosted/mdb-100.zip"
NOW = datetime(2026, 7, 30, 14, 45, tzinfo=UTC)  # Thursday 07:45 PDT
NEW_DATASET = "mdb-100-202608010000"


async def _wait_until_swap_is_waiting(handle: TransitFeedHandle) -> None:
    """Block until a refresh has reached the swap and is parked on readers."""
    async with asyncio.timeout(5):
        # Polling, not an Event wait: asyncio.Event can be awaited until set,
        # never until cleared, and a cleared gate is what marks the swap.
        while handle._guard._open.is_set():  # noqa: ASYNC110
            await asyncio.sleep(0.01)


def _empty_trip_updates() -> bytes:
    """A valid TripUpdates payload with no entities, so the merged board
    is the pure schedule."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    return message.SerializeToString()


def _mock_newer_dataset(mock_api: MockApi) -> None:
    """Script one catalog response announcing a new dataset plus its zip."""
    base = mock_api.url()
    newer = with_base(GTFS_FEED, base)
    newer["latest_dataset"] = {**newer["latest_dataset"], "id": NEW_DATASET}
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=newer)
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")


def _mock_catalog(mock_api: MockApi) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[with_base(GTFS_RT_FEED, base)]
    )
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")


async def test_get_vehicles_resolves_route_names(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=VEHICLE_POSITIONS, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    vehicles = await handle.get_vehicles()
    assert len(vehicles) == 2
    v2 = next(v for v in vehicles if v.vehicle_id == "V2")
    assert v2.route_id == "R2"  # via trip T3 -> R2 static lookup
    assert v2.route is not None
    assert v2.route.display_name == "20 Night Owl"


@pytest.mark.parametrize("static", ["T3", " T3"])
async def test_a_padded_realtime_trip_id_resolves_its_route(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
    static: str,
) -> None:
    """A vehicle naming only its trip, padded (\" T3\"), gets the trip's route
    as the static reader reads the trip, padded or not: the trips looked up
    are read as the parser reads them."""
    files = dict(fixtures._FILES)
    files["trips.txt"] = files["trips.txt"].replace(",T3,", f",{static},")
    files["stop_times.txt"] = files["stop_times.txt"].replace("\nT3,", f"\n{static},")
    monkeypatch.setattr(fixtures, "_FILES", files)
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "1"
    entity.vehicle.vehicle.id = "V9"
    entity.vehicle.trip.trip_id = " T3"
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=message.SerializeToString(), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    [vehicle] = await handle.get_vehicles()
    assert vehicle.trip_id == "T3"
    assert vehicle.route_id == "R2"
    assert vehicle.route is not None


async def test_get_vehicles_skips_rt_feed_without_producer_url(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    rt_feed = with_base(GTFS_RT_FEED, base)
    rt_feed["source_info"] = {**rt_feed["source_info"], "producer_url": None}
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[rt_feed])
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")
    handle = await feeds_client.get_transit_feed("mdb-100")
    # No producer_url to fetch from: the VP-capable sibling is silently
    # skipped rather than attempted, so no RT request is even made.
    assert await handle.get_vehicles() == []
    assert not any(r.path == "/rt/all" for r in mock_api.requests)


async def test_get_alerts(mock_api: MockApi, feeds_client: MobilityFeedsClient) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=ALERTS, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    alerts = await handle.get_alerts()
    assert alerts[0].header == "Detour on Main"
    assert alerts[0].route_ids == ("R1",)
    assert alerts[0].trip_ids == ()


async def test_get_alerts_trip_scoped_is_not_agency_wide(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """Alert-scoping contract through the handle: a trip-only alert carries
    its trip_ids, so it no longer satisfies the "unscoped = everywhere"
    condition (route_ids, stop_ids, AND trip_ids all empty)."""
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=ALERTS_TRIP_SCOPED, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    (alert,) = await handle.get_alerts()
    assert alert.route_ids == ()
    assert alert.stop_ids == ()
    assert alert.trip_ids == ("T1", "T3")
    # The documented unscoped predicate must be False for this alert.
    assert bool(alert.route_ids or alert.stop_ids or alert.trip_ids)


async def test_refresh_static_noop_when_dataset_unchanged(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    base = mock_api.url()
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    assert await handle.refresh_static() is False
    assert len([r for r in mock_api.requests if r.path == ZIP_PATH]) == 1


async def test_refresh_static_rebuilds_on_new_dataset(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    base = mock_api.url()
    newer = with_base(GTFS_FEED, base)
    newer["latest_dataset"] = {**newer["latest_dataset"], "id": "mdb-100-202608010000"}
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=newer)
    mock_api.get(ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip")
    assert await handle.refresh_static() is True
    assert len([r for r in mock_api.requests if r.path == ZIP_PATH]) == 2
    assert {s.id for s in handle.stops} == {"S1", "S2", "S3", "ST1"}


@pytest.mark.parametrize("races", [1, 2])
async def test_refresh_static_overtaken_by_another_build(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
    races: int,
) -> None:
    """A refresh whose build is replaced on disk by a concurrent build of
    another dataset gets an index truthfully labelled with that dataset --
    not the one the catalog record describes. It is closed, never paired
    with the record; the race passes, so the build is tried once more. Lost
    twice, the refresh raises and the handle keeps serving what it served,
    record and all."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    served = handle.static_dataset
    base = mock_api.url()
    newer = with_base(GTFS_FEED, base)
    newer["latest_dataset"] = {**newer["latest_dataset"], "id": "mdb-100-202608010000"}
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=newer)
    for _ in range(races + 1):
        mock_api.get(
            ZIP_PATH, body=build_gtfs_zip_bytes(), content_type="application/zip"
        )
    real = TransitFeedHandle._ensure_index_from_source.__func__  # type: ignore[attr-defined]
    overtaken: list[StaticIndex] = []
    closed: list[StaticIndex] = []

    async def racing(cls: type, *args: object, **kwargs: object) -> object:
        loaded = await real(cls, *args, **kwargs)
        index: StaticIndex = loaded.index
        if len(overtaken) < races:
            index.dataset_id = "mdb-100-OTHER"  # what the file now holds
            overtaken.append(index)
            close = index.close

            def recorded_close(index: StaticIndex = index) -> None:
                closed.append(index)
                close()

            index.close = recorded_close  # type: ignore[method-assign]
        return loaded

    monkeypatch.setattr(
        TransitFeedHandle, "_ensure_index_from_source", classmethod(racing)
    )
    if races == 1:
        assert await handle.refresh_static() is True
        assert handle.static_dataset is not None
        assert handle.static_dataset.id == "mdb-100-202608010000"
    else:
        with pytest.raises(StaticDataInterruptedError, match="concurrent builds"):
            await handle.refresh_static()
        assert handle.static_dataset == served
    assert closed == overtaken  # every overtaken index closed
    handle.close()


async def test_stops_in_zone(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    # S1 is at (34.05, -118.25); S2 ~1.4 km away; S3 ~2.9 km away.
    nearby = handle.stops_in(Circle(latitude=34.05, longitude=-118.25, radius_m=200.0))
    assert [stop.id for stop in nearby] == ["S1"]
    wider = handle.stops_in(Circle(latitude=34.05, longitude=-118.25, radius_m=2000.0))
    assert {stop.id for stop in wider} == {"S1", "S2"}


async def test_stations_in_groups_hierarchy(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """stations_in collapses the fixture's hierarchy: S3 groups under its
    parent station ST1 (named Depot Station), which itself is not offered
    as a boarding stop; parentless stops are stations of their own.
    """
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    groups = handle.stations_in(
        Circle(latitude=34.05, longitude=-118.25, radius_m=5000.0)
    )
    assert groups == [
        StationGroup(id="ST1", name="Depot Station", stop_ids=("S3",)),
        StationGroup(id="S1", name="Main St", stop_ids=("S1",)),
        StationGroup(id="S2", name="Second Ave", stop_ids=("S2",)),
    ]


def _zip_bytes_with_coordless_entrance() -> bytes:
    """The fixture GTFS zip plus an S4 station-entrance row under ST1 with
    blank lat/lon -- GTFS entrances (location_type=2) legitimately omit
    coordinates, and stops_in must silently exclude them rather than treat
    a missing coordinate as "anywhere".
    """
    files = dict(_FILES)
    files["stops.txt"] = files["stops.txt"] + "S4,Depot Entrance,,,ST1,2\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


async def test_stops_in_excludes_coordless_stop(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    base = mock_api.url()
    mock_api.post("/v1/tokens", payload=TOKEN_RESPONSE)
    mock_api.get("/v1/feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=with_base(GTFS_FEED, base))
    mock_api.get(
        "/v1/gtfs_feeds/mdb-100/gtfs_rt_feeds", payload=[with_base(GTFS_RT_FEED, base)]
    )
    mock_api.get(
        ZIP_PATH,
        body=_zip_bytes_with_coordless_entrance(),
        content_type="application/zip",
    )
    handle = await feeds_client.get_transit_feed("mdb-100")
    assert {stop.id for stop in handle.stops} == {"S1", "S2", "S3", "ST1", "S4"}
    # A wide zone centered on ST1 would admit S4 on distance alone; it must
    # still be excluded because it carries no coordinates.
    nearby = handle.stops_in(
        Circle(latitude=34.0705, longitude=-118.2295, radius_m=50_000.0)
    )
    assert "S4" not in {stop.id for stop in nearby}


async def test_routes_serving_stop(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    routes = await handle.get_routes_serving("S1")
    # T1/T2/T4 (R1) and T3 (R2) stop at S1
    assert {route.id for route in routes} == {"R1", "R2"}
    routes_s2 = await handle.get_routes_serving("S2")
    assert {route.id for route in routes_s2} == {"R1"}  # only T1 continues to S2


async def test_headsigns_serving_stop(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    # S1 sees R1 trips (headsigns Downtown, Holiday) and R2's T3 (Owl Loop).
    assert await handle.get_headsigns_serving("S1") == [
        "Downtown",
        "Holiday",
        "Owl Loop",
    ]
    # Narrowed to R1: only its two headsigns.
    assert await handle.get_headsigns_serving("S1", route_id="R1") == [
        "Downtown",
        "Holiday",
    ]
    assert await handle.get_headsigns_serving("S2") == ["Downtown"]


async def test_routes_and_headsigns_serving_parent_station(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    # ST1 is a parent station (location_type=1); only its child S3 carries
    # stop_times rows, per GTFS station-grouping semantics ST1 itself never
    # appears in stop_times. Both queries key strictly off stop_times.stop_id,
    # so a parent station always resolves to [], never its children's routes.
    assert await handle.get_routes_serving("ST1") == []
    assert await handle.get_headsigns_serving("ST1") == []


async def test_close_releases_the_static_index_connection(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    handle.close()
    with pytest.raises(FeedClosedError):
        await handle.get_routes_serving("S1")


async def test_a_close_landing_before_a_reads_turn_is_feed_closed_error(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A query past its entry check whose read finds the connection closed
    (the close took its turn first) raises FeedClosedError, not the
    connection's bare sqlite3 error."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    index = handle._index
    real = index.routes_serving

    def closed_first(stop_id: str) -> list[Route]:
        # As close() does, then its turn on the read lock: before this read.
        handle._closing.set()
        handle._closed = True
        index._conn.close()
        return real(stop_id)

    monkeypatch.setattr(index, "routes_serving", closed_first)
    with pytest.raises(FeedClosedError, match="closed database") as closed:
        await handle.get_routes_serving("S1")
    assert closed.value.__context__ is None
    assert closed.value.__cause__ is None


async def test_another_programming_error_on_an_open_handle_passes_unchanged(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")

    def misuse(stop_id: str) -> list[Route]:
        raise sqlite3.ProgrammingError("Incorrect number of bindings supplied.")

    monkeypatch.setattr(handle._index, "routes_serving", misuse)
    with pytest.raises(sqlite3.ProgrammingError, match="bindings") as raised:
        await handle.get_routes_serving("S1")
    assert not isinstance(raised.value, FeedClosedError)
    handle.close()


async def test_close_waits_for_a_cancelled_reads_thread(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling a query can't stop its worker thread; closing then must not
    free the connection under it (that crashed the interpreter). The close
    takes its turn after the read, and reads asked for once close() has
    been called raise ProgrammingError at once."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    index = handle._index
    entered, release = threading.Event(), threading.Event()
    answered: list[list[Route]] = []
    real = index.routes_serving

    def slow(stop_id: str) -> list[Route]:
        entered.set()
        release.wait(10)
        answered.append(real(stop_id))  # on a connection closed under it: raises
        return answered[-1]

    monkeypatch.setattr(index, "routes_serving", slow)
    closes: list[asyncio.Future[None] | None] = []
    close_on_read_lock = handle._close_on_read_lock

    def recorded(index: StaticIndex) -> asyncio.Future[None] | None:
        closes.append(close_on_read_lock(index))
        return closes[-1]

    monkeypatch.setattr(handle, "_close_on_read_lock", recorded)
    task = asyncio.create_task(handle.get_routes_serving("S1"))
    assert await asyncio.to_thread(entered.wait, 10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    handle.close()
    with pytest.raises(FeedClosedError):
        await handle.get_headsigns_serving("S1")  # before the close's turn
    index._conn.execute("SELECT 1")  # still open: the read holds its turn
    # The close waits for its turn on the loop's default executor, which
    # loop shutdown waits for: no thread of the library's own.
    assert not [
        thread
        for thread in threading.enumerate()
        if thread.name.startswith("aiomobilitydatabase-")
    ]
    release.set()
    (closing,) = closes
    assert closing is not None
    await closing
    assert [[route.id for route in routes] for routes in answered] == [["R1", "R2"]]
    with pytest.raises(sqlite3.ProgrammingError):
        index._conn.execute("SELECT 1")


async def test_a_close_off_the_loop_waits_for_its_turn_on_a_thread(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """close() called from a thread with no running loop, while a read holds
    the lock: the close still takes its turn, on a thread of its own."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    index = handle._index
    assert handle._read_lock.acquire(blocking=False)  # a read holds its turn
    try:
        await asyncio.to_thread(handle.close)
        index._conn.execute("SELECT 1")  # still open
        (closing,) = [
            thread
            for thread in threading.enumerate()
            if thread.name == "aiomobilitydatabase-index-close"
        ]
    finally:
        handle._read_lock.release()
    await asyncio.to_thread(closing.join, 10)
    with pytest.raises(sqlite3.ProgrammingError):
        index._conn.execute("SELECT 1")


async def test_a_cached_index_whose_stop_names_no_longer_decode_is_rebuilt(
    mock_api: MockApi, feeds_client_cached: MobilityFeedsClient, tmp_path: Path
) -> None:
    """A stop name damaged in a well-formed page passes quick_check; the
    open reads stops at once, so the entry is a cache miss and is rebuilt
    -- not FeedParseError on every open."""
    _mock_catalog(mock_api)
    _mock_catalog(mock_api)
    first = await feeds_client_cached.get_transit_feed("mdb-100")
    names = [stop.name for stop in first.stops]
    first.close()
    db_path = tmp_path / "mdb-100" / STATIC_DB_FILENAME
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("UPDATE stops SET name = CAST(X'FF41' AS TEXT)")
        conn.commit()
        assert conn.execute("PRAGMA quick_check").fetchall() == [("ok",)]
    finally:
        conn.close()
    second = await feeds_client_cached.get_transit_feed("mdb-100")
    try:
        assert [stop.name for stop in second.stops] == names
        assert [
            request.method for request in mock_api.requests if request.path == ZIP_PATH
        ] == [
            "GET",
            "GET",
        ]
    finally:
        second.close()


def test_service_alert_is_active() -> None:
    def alert_with(
        periods: list[tuple[datetime | None, datetime | None]],
    ) -> ServiceAlert:
        return ServiceAlert(
            id="a",
            header=None,
            description=None,
            cause=None,
            tts_header=None,
            tts_description=None,
            cause_detail=None,
            effect=None,
            effect_detail=None,
            severity=None,
            images=(),
            image_alternative_text=None,
            informed_entities=(),
            active_periods=periods,
            url=None,
        )

    now = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)
    assert alert_with([]).is_active(now)  # no periods: always active
    assert alert_with([(None, None)]).is_active(now)
    assert alert_with([(datetime(2026, 7, 1, tzinfo=UTC), None)]).is_active(now)
    assert not alert_with([(datetime(2026, 8, 1, tzinfo=UTC), None)]).is_active(now)
    assert not alert_with([(None, datetime(2026, 7, 1, tzinfo=UTC))]).is_active(now)
    assert alert_with(
        [
            (None, datetime(2026, 7, 1, tzinfo=UTC)),
            (datetime(2026, 7, 30, tzinfo=UTC), None),
        ]
    ).is_active(now)  # second period matches
    # "active at time t if t is greater than or equal to the start time and
    # less than the end time".
    assert alert_with([(now, None)]).is_active(now)  # start == at
    assert not alert_with([(None, now)]).is_active(now)  # at == end


async def test_in_flight_query_blocks_index_swap(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refresh that finds a new dataset must not swap and close the old
    index while a query is still reading it."""
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=_empty_trip_updates(), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    old_dataset = handle._index.dataset_id
    entered = threading.Event()
    release = threading.Event()
    original = StaticIndex.upcoming_departures

    def parked(*args: object, **kwargs: object) -> object:
        entered.set()
        assert release.wait(timeout=5)
        return original(handle._index, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(handle._index, "upcoming_departures", parked)
    query = asyncio.create_task(
        handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + timedelta(hours=2)
        )
    )
    await asyncio.to_thread(entered.wait, 5)
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    await _wait_until_swap_is_waiting(handle)
    assert not refresh.done()
    assert handle._index.dataset_id == old_dataset
    release.set()
    [arrivals] = await query
    assert [a.trip_id for a in arrivals] == ["T1", "T2"]
    assert await refresh is True
    assert handle._index.dataset_id == NEW_DATASET


@pytest.mark.parametrize(
    ("index_method", "call"),
    [
        pytest.param(
            "upcoming_trips",
            lambda handle: handle.get_upcoming_trips(
                [TripQuery("S1", "S2")], start=NOW, end=NOW + timedelta(hours=2)
            ),
            id="get_upcoming_trips",
        ),
        pytest.param(
            "routes_for_trips",
            lambda handle: handle.get_vehicles(),
            id="get_vehicles",
        ),
        pytest.param(
            "routes_serving",
            lambda handle: handle.get_routes_serving("S1"),
            id="get_routes_serving",
        ),
        pytest.param(
            "headsigns_serving",
            lambda handle: handle.get_headsigns_serving("S1"),
            id="get_headsigns_serving",
        ),
        pytest.param(
            "headsigns_serving_stops",
            lambda handle: handle.get_headsigns_serving_stops(["S1"]),
            id="get_headsigns_serving_stops",
        ),
    ],
)
async def test_every_query_method_holds_the_guard(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
    index_method: str,
    call: Callable[[TransitFeedHandle], Awaitable[object]],
) -> None:
    """Every guarded query method, not just get_arrivals, keeps a swap out."""
    _mock_catalog(mock_api)
    # Only get_vehicles consumes this; a TripUpdates fetch over the same body
    # simply finds no trip updates, and the picker methods fetch nothing.
    mock_api.get("/rt/all", body=VEHICLE_POSITIONS, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    old_dataset = handle._index.dataset_id
    entered = threading.Event()
    release = threading.Event()
    original = getattr(StaticIndex, index_method)

    def parked(*args: object, **kwargs: object) -> object:
        entered.set()
        assert release.wait(timeout=5)
        return original(handle._index, *args, **kwargs)

    monkeypatch.setattr(handle._index, index_method, parked)
    query = asyncio.create_task(call(handle))  # type: ignore[arg-type]
    await asyncio.to_thread(entered.wait, 5)
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    await _wait_until_swap_is_waiting(handle)
    assert not refresh.done()
    assert handle._index.dataset_id == old_dataset
    release.set()
    await query
    assert await refresh is True
    assert handle._index.dataset_id == NEW_DATASET


async def test_index_swap_blocks_new_query_until_old_index_closed(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=_empty_trip_updates(), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    closing = threading.Event()
    release = threading.Event()
    original_close = StaticIndex.close
    # Bound to the index being closed: _swap_index has already published the
    # new one by the time the old one's close runs.
    old_index = handle._index

    def parked_close() -> None:
        closing.set()
        assert release.wait(timeout=5)
        original_close(old_index)

    monkeypatch.setattr(handle._index, "close", parked_close)
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    await asyncio.to_thread(closing.wait, 5)
    query = asyncio.create_task(
        handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + timedelta(hours=2)
        )
    )
    await asyncio.sleep(0.2)
    assert not query.done()
    release.set()
    assert await refresh is True
    [arrivals] = await query
    assert [a.trip_id for a in arrivals] == ["T1", "T2"]


async def test_concurrent_refresh_calls_serialize(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    _mock_newer_dataset(mock_api)
    # The second refresh re-reads the catalog after the first finishes and
    # sees the dataset it already holds.
    base = mock_api.url()
    same = with_base(GTFS_FEED, base)
    same["latest_dataset"] = {**same["latest_dataset"], "id": NEW_DATASET}
    mock_api.get("/v1/gtfs_feeds/mdb-100", payload=same)
    results = await asyncio.gather(handle.refresh_static(), handle.refresh_static())
    assert list(results) == [True, False]
    # Two downloads: the initial build and the first refresh. The second
    # refresh adds none.
    assert len([r for r in mock_api.requests if r.path == ZIP_PATH]) == 2


async def test_cancelled_swap_wait_releases_the_guard(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling a refresh while it waits for a query to drain must not
    leave the index locked against every later query."""
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=_empty_trip_updates(), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    entered = threading.Event()
    release = threading.Event()
    original = StaticIndex.upcoming_departures

    def parked(*args: object, **kwargs: object) -> object:
        entered.set()
        assert release.wait(timeout=5)
        return original(handle._index, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(handle._index, "upcoming_departures", parked)
    query = asyncio.create_task(
        handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + timedelta(hours=2)
        )
    )
    await asyncio.to_thread(entered.wait, 5)
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    await _wait_until_swap_is_waiting(handle)
    assert not refresh.done()
    refresh.cancel()
    with pytest.raises(asyncio.CancelledError):
        await refresh
    release.set()
    [arrivals] = await query
    assert [a.trip_id for a in arrivals] == ["T1", "T2"]
    monkeypatch.undo()
    mock_api.get("/rt/all", body=_empty_trip_updates(), content_type=PB)
    [later] = await asyncio.wait_for(
        handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + timedelta(hours=2)
        ),
        timeout=2,
    )
    assert [a.trip_id for a in later] == ["T1", "T2"]


async def test_cancelled_query_holds_the_guard_until_its_thread_finishes(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling a query abandons its await but cannot stop the worker
    thread, so the swap must still wait for that thread to leave the index."""
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", body=_empty_trip_updates(), content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    old_index = handle._index
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    original = StaticIndex.upcoming_departures

    def parked(*args: object, **kwargs: object) -> object:
        entered.set()
        assert release.wait(timeout=5)
        rows = original(old_index, *args, **kwargs)  # type: ignore[arg-type]
        finished.set()
        return rows

    monkeypatch.setattr(old_index, "upcoming_departures", parked)
    query = asyncio.create_task(
        handle.get_arrivals(
            [ArrivalsQuery(["S1"])], start=NOW, end=NOW + timedelta(hours=2)
        )
    )
    await asyncio.to_thread(entered.wait, 5)
    query.cancel()
    with pytest.raises(asyncio.CancelledError):
        await query
    # The reader coroutine is gone, yet its thread is still inside the index.
    assert handle._guard._readers == 0
    _mock_newer_dataset(mock_api)
    refresh = asyncio.create_task(handle.refresh_static())
    await asyncio.sleep(0.3)  # ample for the catalog fetch and index rebuild
    assert not refresh.done()
    assert handle._index is old_index
    assert handle._guard._workers  # the abandoned thread is what holds the gate
    release.set()
    assert await asyncio.to_thread(finished.wait, 5)
    assert await refresh is True
    assert handle._index.dataset_id == NEW_DATASET


async def test_static_dataset_tracks_the_published_index(
    mock_api: MockApi,
    feeds_client: MobilityFeedsClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure after the swap publishes must not leave static_dataset
    describing a dataset the handle no longer serves."""
    _mock_catalog(mock_api)
    handle = await feeds_client.get_transit_feed("mdb-100")
    old_index = handle._index
    old_dataset = old_index.dataset_id
    original_close = old_index.close

    def failing_close() -> None:
        original_close()
        raise sqlite3.OperationalError("close failed")

    monkeypatch.setattr(old_index, "close", failing_close)
    _mock_newer_dataset(mock_api)
    with pytest.raises(sqlite3.OperationalError):
        await handle.refresh_static()
    assert handle._index.dataset_id == NEW_DATASET != old_dataset
    assert handle.static_dataset is not None
    assert handle.static_dataset.id == NEW_DATASET


async def test_rt_revalidates_with_etag_and_reuses_the_parse_on_304(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A 304 is the producer stating the bytes are unchanged, so the prior
    parse is reused: correct by definition, unlike a TTL cache which can
    serve data the producer has already superseded.
    """
    _mock_catalog(mock_api)
    mock_api.get(
        "/rt/all", body=VEHICLE_POSITIONS, content_type=PB, headers={"ETag": '"v1"'}
    )
    mock_api.get("/rt/all", status=304, headers={"ETag": '"v1"'})
    handle = await feeds_client.get_transit_feed("mdb-100")

    first = await handle.get_vehicles()
    second = await handle.get_vehicles()

    assert [v.vehicle_id for v in second] == [v.vehicle_id for v in first]
    rt_requests = [r for r in mock_api.requests if r.path == "/rt/all"]
    assert len(rt_requests) == 2
    # The first visit cannot revalidate; the second must.
    assert "If-None-Match" not in rt_requests[0].headers
    assert rt_requests[1].headers["If-None-Match"] == '"v1"'


async def test_rt_revalidates_with_last_modified_when_no_etag(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    _mock_catalog(mock_api)
    stamp = "Wed, 21 Oct 2026 07:28:00 GMT"
    mock_api.get(
        "/rt/all",
        body=VEHICLE_POSITIONS,
        content_type=PB,
        headers={"Last-Modified": stamp},
    )
    mock_api.get("/rt/all", status=304, headers={"Last-Modified": stamp})
    handle = await feeds_client.get_transit_feed("mdb-100")
    await handle.get_vehicles()
    assert await handle.get_vehicles()
    rt_requests = [r for r in mock_api.requests if r.path == "/rt/all"]
    assert rt_requests[1].headers["If-Modified-Since"] == stamp


async def test_rt_without_validators_never_revalidates(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A producer offering no validators leaves nothing to revalidate against.

    The stored entry is also dropped when a producer STOPS offering them,
    so a later request cannot be conditioned on a validator the producer
    has forgotten -- which would answer 304 against content we no longer
    hold a matching parse for.
    """
    _mock_catalog(mock_api)
    mock_api.get(
        "/rt/all", body=VEHICLE_POSITIONS, content_type=PB, headers={"ETag": '"v1"'}
    )
    mock_api.get("/rt/all", body=VEHICLE_POSITIONS, content_type=PB)
    mock_api.get("/rt/all", body=VEHICLE_POSITIONS, content_type=PB)
    handle = await feeds_client.get_transit_feed("mdb-100")
    await handle.get_vehicles()
    await handle.get_vehicles()  # answered 200 with no validators
    await handle.get_vehicles()
    rt_requests = [r for r in mock_api.requests if r.path == "/rt/all"]
    assert rt_requests[1].headers["If-None-Match"] == '"v1"'
    assert "If-None-Match" not in rt_requests[2].headers


def _scoped_alert(**selectors: object) -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    entity = message.entity.add()
    entity.id = "a1"
    informed = entity.alert.informed_entity.add()
    for field, value in selectors.items():
        setattr(informed, field, value)
    entity.alert.header_text.translation.add().text = "Scoped alert"
    return message


@pytest.mark.parametrize(
    ("selector", "attribute", "expected"),
    [
        pytest.param(
            {"agency_id": "AGENCY-A"}, "agency_ids", ["AGENCY-A"], id="agency"
        ),
        pytest.param({"route_type": 1}, "route_types", [1], id="route_type"),
        # route_type 0 is tram -- meaningful AND falsy.
        pytest.param({"route_type": 0}, "route_types", [0], id="route_type_tram"),
        # A direction needs its route ("route_id must also be provided").
        pytest.param(
            {"route_id": "R1", "direction_id": 0},
            "direction_ids",
            [0],
            id="direction",
        ),
    ],
)
def test_alert_scoped_by_any_selector_is_not_feed_wide(
    selector: dict[str, object], attribute: str, expected: list[object]
) -> None:
    """An alert naming ONLY an agency, a mode or a route's direction
    applies to that and nothing else. route_type 0 and direction_id 0 are
    falsy, so presence must be HasField rather than truthiness.
    """
    [alert] = alerts_from_message(_scoped_alert(**selector))
    assert getattr(alert, attribute) == tuple(expected)
    assert alert.applies_to(**selector)  # type: ignore[arg-type]
    assert not alert.applies_to()


async def test_unsolicited_304_raises_a_typed_error(
    mock_api: MockApi, feeds_client: MobilityFeedsClient
) -> None:
    """A 304 with nothing to revalidate against is a producer fault.

    There is no previous parse to reuse, so this must raise the library's
    own error rather than AssertionError -- which `python -O` strips,
    turning the failure into a TypeError instead.
    """
    _mock_catalog(mock_api)
    mock_api.get("/rt/all", status=304)  # first request, no validators sent
    handle = await feeds_client.get_transit_feed("mdb-100")
    with pytest.raises(SourceConnectionError) as caught:
        await handle.get_vehicles()
    assert caught.value.status == 304
