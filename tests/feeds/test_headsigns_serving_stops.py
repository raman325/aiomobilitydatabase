"""get_headsigns_serving_stops: a board's headsign picker in one read."""

from __future__ import annotations

import io
import sqlite3
import zipfile
from collections.abc import AsyncGenerator

import pytest

from aiomobilitydatabase.feeds import MobilityFeedsClient
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

from tests.feeds.fixtures import _FILES, _writestr
from tests.mock_server import MockApi

STATIC_PATH = "/direct/gtfs.zip"

# The shared fixture's calls, with a stop_headsign column: T2 shows
# "Express" at S1 (overriding its trip's "Downtown"), T1 sets none at S2 (its
# trip's "Downtown" shows), and T5 -- a trip without a headsign, calling at
# S2 without a stop_headsign -- shows nothing.
_STOP_TIMES = (
    "trip_id,arrival_time,departure_time,stop_id,stop_sequence,stop_headsign\n"
    "T1,08:00:00,08:00:30,S1,1,\n"
    "T1,08:10:00,08:10:30,S2,2,\n"
    "T2,08:30:00,08:30:30,S1,1,Express\n"
    "T3,25:30:00,25:31:00,S1,1,\n"
    "T4,09:00:00,09:00:30,S1,1,\n"
    "T5,10:00:00,10:00:30,S2,1,\n"
)


def _zip() -> bytes:
    files = {
        **_FILES,
        "stop_times.txt": _STOP_TIMES,
        "trips.txt": _FILES["trips.txt"] + "R2,NIGHT,T5,\n",
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            _writestr(zf, name, content)
    return buf.getvalue()


@pytest.fixture
async def handle(mock_api: MockApi) -> AsyncGenerator[TransitFeedHandle, None]:
    mock_api.head(STATIC_PATH, headers={"ETag": '"v1"'})
    mock_api.get(STATIC_PATH, body=_zip(), content_type="application/zip")
    async with MobilityFeedsClient() as client:
        opened = await client.get_transit_feed_from_urls(mock_api.url(STATIC_PATH))
        try:
            yield opened
        finally:
            opened.close()


async def test_the_headsigns_shown_at_any_of_the_stops_each_once(
    handle: TransitFeedHandle,
) -> None:
    assert await handle.get_headsigns_serving_stops(["S2", "S1", "S2"]) == [
        "Downtown",
        "Express",
        "Holiday",
        "Owl Loop",
    ]


async def test_a_stop_headsign_overrides_the_trip_s(
    handle: TransitFeedHandle,
) -> None:
    """T2 shows "Express" at S1; T1 and T2 both run as "Downtown", but only
    T1 shows it there -- the same value get_headsigns_serving answers."""
    for stop_id in ("S1", "S2"):
        assert await handle.get_headsigns_serving_stops([stop_id]) == (
            await handle.get_headsigns_serving(stop_id)
        )
    assert await handle.get_headsigns_serving_stops(["S2"]) == ["Downtown"]


async def test_narrowed_to_routes(handle: TransitFeedHandle) -> None:
    assert await handle.get_headsigns_serving_stops(["S1"], route_ids=["R1"]) == [
        "Downtown",
        "Express",
        "Holiday",
    ]
    assert await handle.get_headsigns_serving_stops(["S1", "S2"], route_ids=["R2"]) == [
        "Owl Loop"
    ]
    assert await handle.get_headsigns_serving_stops(
        ["S1"], route_ids=["R2", "R1", "R2"]
    ) == await handle.get_headsigns_serving_stops(["S1"])
    assert await handle.get_headsigns_serving_stops(["S2"], route_ids=["NOPE"]) == []


async def test_nothing_shown(handle: TransitFeedHandle) -> None:
    # ST1 is a parent station: its child S3 has the calls, and none here.
    assert await handle.get_headsigns_serving_stops(["S3", "ST1", "NOPE"]) == []


async def test_an_empty_filter_reads_nothing(
    handle: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An empty stop or route list matches nothing (the filter rule): ``[]``
    with no read, not even the reader guard's."""

    def unread(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("the index was read")

    monkeypatch.setattr(handle, "_index_read", unread)
    monkeypatch.setattr(handle._guard, "reader", unread)
    assert await handle.get_headsigns_serving_stops([]) == []
    assert await handle.get_headsigns_serving_stops(()) == []
    assert await handle.get_headsigns_serving_stops(["S1"], route_ids=[]) == []
    assert await handle.get_headsigns_serving_stops([], route_ids=["R1"]) == []


async def test_one_read(
    handle: TransitFeedHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads: list[object] = []
    original = handle._index_read

    async def counted(call: object, *args: object) -> object:
        reads.append(call)
        return await original(call, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(handle, "_index_read", counted)
    await handle.get_headsigns_serving_stops(["S1", "S2"], route_ids=["R1", "R2"])
    assert len(reads) == 1


@pytest.mark.parametrize(
    ("stop_ids", "route_ids", "message"),
    [
        ("S1", None, r"^stop_ids must be a sequence of ids, not a str$"),
        (None, None, r"^stop_ids must be a sequence of ids, not None$"),
        (["S1"], "R1", r"^route_ids must be a sequence of ids, not a str$"),
    ],
)
async def test_a_bare_string_or_no_stop_ids_is_refused(
    handle: TransitFeedHandle,
    stop_ids: object,
    route_ids: object,
    message: str,
) -> None:
    with pytest.raises(TypeError, match=message):
        await handle.get_headsigns_serving_stops(
            stop_ids,  # type: ignore[arg-type]
            route_ids=route_ids,  # type: ignore[arg-type]
        )


async def test_over_several_slices(handle: TransitFeedHandle) -> None:
    # One id per statement: "Downtown" shows at both S1 and S2, and both
    # routes' slices run, so several statements name the same headsign.
    handle._index._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 2)
    assert await handle.get_headsigns_serving_stops(
        ["S1", "S2"], route_ids=["R1", "R2"]
    ) == ["Downtown", "Express", "Holiday", "Owl Loop"]
