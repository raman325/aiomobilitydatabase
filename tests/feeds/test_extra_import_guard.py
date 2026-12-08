"""Tests for the ``feeds`` extra: GBFS works without it, transit explains it."""

import builtins
import importlib
import sys
from collections.abc import Iterator
from types import ModuleType
from typing import Any

import pytest

import aiomobilitydatabase.feeds

EXTRA_HINT = r"pip install aiomobilitydatabase\[feeds\]"


@pytest.fixture
def feeds_without_extra(monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """Re-import ``aiomobilitydatabase.feeds`` as if protobuf were missing.

    Every ``aiomobilitydatabase.feeds*`` module is dropped from
    ``sys.modules`` so the import re-executes; monkeypatch restores the
    original modules, the parent package attribute and ``__import__``.
    """
    real_import = builtins.__import__

    def fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name.split(".")[:2] in (["google", "transit"], ["google", "protobuf"]):
            raise ModuleNotFoundError(
                "simulated: gtfs-realtime-bindings not installed", name=name
            )
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(aiomobilitydatabase, "feeds", aiomobilitydatabase.feeds)
    for module in [m for m in sys.modules if m.startswith("aiomobilitydatabase.feeds")]:
        monkeypatch.delitem(sys.modules, module)
    monkeypatch.setattr(builtins, "__import__", fake_import)
    yield importlib.import_module("aiomobilitydatabase.feeds")


def test_gbfs_imports_without_extra(feeds_without_extra: ModuleType) -> None:
    assert feeds_without_extra.GbfsFeedHandle.__name__ == "GbfsFeedHandle"
    assert feeds_without_extra.MobilityFeedsClient.__name__ == "MobilityFeedsClient"


def test_transit_handle_without_extra_raises(feeds_without_extra: ModuleType) -> None:
    with pytest.raises(ImportError, match=EXTRA_HINT):
        feeds_without_extra.TransitFeedHandle  # noqa: B018


def test_unrelated_import_error_propagates_unchanged(
    feeds_without_extra: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture_import = builtins.__import__

    def failing_import(name: str, *args: Any, **kwargs: Any) -> Any:
        # hashlib: an import transit makes before protobuf's (any unrelated
        # failure there must propagate unchanged, not as the extra's hint).
        if name == "hashlib":
            raise ImportError("unrelated breakage", name="somethingelse")
        return fixture_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", failing_import)
    with pytest.raises(ImportError, match="unrelated breakage") as excinfo:
        feeds_without_extra.TransitFeedHandle  # noqa: B018
    assert excinfo.value.name == "somethingelse"
    assert "feeds" not in str(excinfo.value)


@pytest.mark.parametrize(
    ("method", "args"),
    [
        pytest.param("get_transit_feed", ("mdb-1",), id="catalog"),
        pytest.param(
            "get_transit_feed_from_urls", ("https://example.com/gtfs.zip",), id="urls"
        ),
    ],
)
async def test_transit_methods_without_extra_raise(
    feeds_without_extra: ModuleType, method: str, args: tuple[str, ...]
) -> None:
    client = feeds_without_extra.MobilityFeedsClient()
    try:
        with pytest.raises(ImportError, match=EXTRA_HINT):
            await getattr(client, method)(*args)
    finally:
        await client.close()


def test_unknown_attribute_raises_attribute_error() -> None:
    with pytest.raises(AttributeError, match="NoSuchThing"):
        aiomobilitydatabase.feeds.NoSuchThing  # noqa: B018


def test_transit_handle_resolves_to_transit_module_with_extra() -> None:
    assert (
        aiomobilitydatabase.feeds.TransitFeedHandle
        is aiomobilitydatabase.feeds.transit.TransitFeedHandle
    )


def test_feed_url_problem_works_without_extra(feeds_without_extra: ModuleType) -> None:
    assert feeds_without_extra.feed_url_problem("https://example.com/gbfs.json") is None


@pytest.mark.usefixtures("feeds_without_extra")
def test_realtime_sources_import_without_extra() -> None:
    # The fixture's __import__ refuses protobuf, so importing is the check.
    from aiomobilitydatabase import GtfsRtFeed  # noqa: PLC0415

    sources = importlib.import_module("aiomobilitydatabase.feeds._realtime_sources")
    feed = GtfsRtFeed.from_dict({"id": "x", "data_type": "gtfs_rt"})
    assert sources.is_live(feed) is True
    assert sources.fetched(feed) is False


def test_takes_api_key_works_without_extra(feeds_without_extra: ModuleType) -> None:
    from aiomobilitydatabase import GtfsRtFeed  # noqa: PLC0415

    feed = GtfsRtFeed.from_dict({"id": "x", "data_type": "gtfs_rt"})
    assert feeds_without_extra.takes_api_key(feed) is False


def test_distance_helpers_work_without_extra(feeds_without_extra: ModuleType) -> None:
    zone = feeds_without_extra.Circle(34.05, -118.25, 10.0)
    assert feeds_without_extra.in_circle(zone, 34.05, -118.25)
    assert feeds_without_extra.great_circle_m(0.0, 0.0, 0.0, 0.0) == 0.0


def test_group_stations_works_without_extra(feeds_without_extra: ModuleType) -> None:
    stop = feeds_without_extra.Stop(
        id="P1",
        name="Platform 1",
        latitude=None,
        longitude=None,
        parent_station=None,
        location_type=feeds_without_extra.StopLocationType.STOP,
        stop_code=None,
        platform_code=None,
        wheelchair_boarding=None,
        description=None,
        url=None,
        zone_id=None,
        timezone=None,
    )
    assert feeds_without_extra.group_stations([stop]) == [
        feeds_without_extra.StationGroup(id="P1", name="Platform 1", stop_ids=("P1",))
    ]


def test_is_live_works_without_extra(feeds_without_extra: ModuleType) -> None:
    from aiomobilitydatabase import GbfsFeed  # noqa: PLC0415

    assert feeds_without_extra.is_live(GbfsFeed.from_dict({"id": "x"})) is True
