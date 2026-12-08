"""is_live: whether the catalog still maintains a feed, for every feed record."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from aiomobilitydatabase import (
    BasicFeed,
    Feed,
    GbfsFeed,
    GtfsFeed,
    GtfsRtFeed,
    SearchFeedItemResult,
)
from aiomobilitydatabase.feeds import is_live
from aiomobilitydatabase.feeds._catalog_csv import read_catalog

from tests.feeds.fixtures import GBFS_FEED, GTFS_FEED, GTFS_RT_FEED
from tests.feeds.public_catalog_data import GBFS_ROW, GTFS_ROW, GTFS_RT_ROW, export

# The fixture's GTFS row redirects to mdb-11 and mdb-12; this one doesn't.
_GTFS = {**GTFS_ROW, "redirect.id": "", "redirect.comment": ""}

_STATUSES = [
    pytest.param("active", True, id="active"),
    pytest.param(None, True, id="no-status"),
    pytest.param("deprecated", False, id="deprecated"),
    pytest.param("inactive", False, id="inactive"),
    pytest.param("development", False, id="development"),
    pytest.param("future", False, id="future"),
]

_REDIRECTS = [
    pytest.param(None, True, id="no-redirects"),
    pytest.param([{"target_id": "mdb-201"}], False, id="redirected"),
    pytest.param([{"target_id": None, "comment": "moved"}], True, id="no-target"),
    pytest.param([{"target_id": ""}], True, id="empty-target"),
]


def _api(model: type, payload: dict[str, Any], **changes: Any) -> Any:
    merged = copy.deepcopy(payload)
    merged.update(changes)
    return model.from_dict(merged)


@pytest.mark.parametrize(
    ("model", "payload"),
    [(GtfsFeed, GTFS_FEED), (GtfsRtFeed, GTFS_RT_FEED)],
    ids=["gtfs", "gtfs-rt"],
)
@pytest.mark.parametrize(("status", "live"), _STATUSES)
def test_an_api_transit_feed_is_live_when_active_or_unset(
    model: type, payload: dict[str, Any], status: str | None, live: bool
) -> None:
    assert is_live(_api(model, payload, status=status)) is live


@pytest.mark.parametrize(
    ("model", "payload"),
    [(GtfsFeed, GTFS_FEED), (GtfsRtFeed, GTFS_RT_FEED), (GbfsFeed, GBFS_FEED)],
    ids=["gtfs", "gtfs-rt", "gbfs"],
)
@pytest.mark.parametrize(("redirects", "live"), _REDIRECTS)
def test_an_api_feed_redirected_to_a_replacement_is_not_live(
    model: type, payload: dict[str, Any], redirects: Any, live: bool
) -> None:
    assert is_live(_api(model, payload, redirects=redirects)) is live


@pytest.mark.parametrize(("status", "live"), _STATUSES)
@pytest.mark.parametrize(("redirects", "redirect_live"), _REDIRECTS)
def test_a_search_result_follows_the_same_rule(
    status: str | None, live: bool, redirects: Any, redirect_live: bool
) -> None:
    result = SearchFeedItemResult.from_dict(
        {
            "id": "mdb-1",
            "data_type": "gtfs",
            "status": status or "active",
            "redirects": redirects,
        }
    )
    assert is_live(result) is (live and redirect_live)


@pytest.mark.parametrize(
    ("row", "cells", "live"),
    [
        pytest.param(_GTFS, {}, True, id="gtfs-active"),
        pytest.param(_GTFS, {"status": ""}, True, id="gtfs-no-status"),
        pytest.param(_GTFS, {"status": "deprecated"}, False, id="gtfs-deprecated"),
        pytest.param(_GTFS, {"status": "retired"}, True, id="gtfs-unknown-status"),
        pytest.param(GTFS_ROW, {}, False, id="gtfs-redirected"),
        pytest.param(GTFS_RT_ROW, {}, True, id="rt-active"),
        pytest.param(GTFS_RT_ROW, {"status": "inactive"}, False, id="rt-inactive"),
        pytest.param(GTFS_RT_ROW, {"redirect.id": "mdb-22"}, False, id="rt-redirected"),
        pytest.param(GBFS_ROW, {}, True, id="gbfs"),
        pytest.param(GBFS_ROW, {"redirect.id": "gbfs-x"}, False, id="gbfs-redirected"),
    ],
)
def test_the_export_s_records_follow_the_same_rule(
    row: dict[str, str], cells: dict[str, str], live: bool
) -> None:
    rows = read_catalog(export({**row, **cells}))
    (feed,) = rows.by_id.values()
    assert is_live(feed) is live


@pytest.mark.parametrize(("status", "live"), _STATUSES)
@pytest.mark.parametrize(("redirects", "unredirected"), _REDIRECTS)
def test_a_get_feeds_record_follows_the_same_rule(
    status: str | None, live: bool, redirects: object, unredirected: bool
) -> None:
    """``get_feeds()``/``get_feed()`` answer with ``Feed``, or ``BasicFeed``
    for a GBFS feed (no status: only a redirect counts)."""
    record = {"id": "mdb-1", "data_type": "gtfs", "redirects": redirects}
    feed = Feed.from_dict({**record, "status": status})
    assert is_live(feed) is (live and unredirected)
    basic = BasicFeed.from_dict({**record, "data_type": "gbfs"})
    assert is_live(basic) is unredirected


@pytest.mark.parametrize("value", [None, "mdb-1", {"status": "active"}])
def test_anything_but_a_feed_record_is_a_type_error(value: object) -> None:
    with pytest.raises(TypeError, match="feed record"):
        is_live(value)  # type: ignore[arg-type]


def test_is_the_rule_a_handle_fetches_realtime_siblings_by() -> None:
    from aiomobilitydatabase.feeds import _realtime_sources  # noqa: PLC0415

    assert _realtime_sources.is_live is is_live
