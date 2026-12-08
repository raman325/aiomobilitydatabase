"""The pickup/drop_off filters of get_on_demand_services and _windows.

True keeps a call allowing it (any pickup_type/drop_off_type but NONE; an
unknown value counts as allowing), False a call forbidding it, None
filters nothing. Applied before ``limit``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from functools import partial
from pathlib import Path

import pytest

from aiomobilitydatabase.feeds.geo import Circle
from aiomobilitydatabase.feeds.models import PickupDropOffType

from tests.feeds.test_gtfs_flex_windows import _windows, _zone_feed
from tests.feeds.test_gtfs_schedule_conformance import _build
from tests.feeds.test_time_window_properties import _run

_AT_Z = Circle(0.0, 0.0, 10.0)
_JULY_30 = datetime(2026, 7, 30, tzinfo=UTC)
_EVENING = _JULY_30.replace(hour=23)

# One call per trip in zone Z (trip: pickup_type, drop_off_type):
#   A: phone the agency, no drop-off -- opens first, at 06:00
#   B: no pickup, coordinate with the driver
#   C: blank, blank (REGULAR, as stated)
#   D: unreadable pickup (unknown), no drop-off
#   E: no pickup, no drop-off
#   F: no pickup, unreadable drop-off (unknown)
_CALLS = (
    "A,,Z,06:00:00,09:00:00,1,2,1,,\n"
    "B,,Z,08:00:00,09:00:00,1,1,3,,\n"
    "C,,Z,08:00:00,09:00:00,1,,,,\n"
    "D,,Z,08:00:00,09:00:00,1,x,1,,\n"
    "E,,Z,08:00:00,09:00:00,1,1,1,,\n"
    "F,,Z,08:00:00,09:00:00,1,1,z,,\n"
)
_TRIPS = "route_id,service_id,trip_id\n" + "".join(f"R,S,{trip}\n" for trip in "ABCDEF")


@pytest.fixture
def index(tmp_path: Path) -> partial[object]:
    return partial(_build, tmp_path, _zone_feed(_CALLS, trips=_TRIPS))


def _services(index: partial[object], **kwargs: object) -> list[str]:
    async def body(handle: object) -> list[str]:
        services = await handle.get_on_demand_services(_AT_Z, **kwargs)  # type: ignore[attr-defined]
        return [service.trip_id for service in services]

    return _run(index(), body)  # type: ignore[arg-type]


def test_the_feed_states_each_type(index: partial[object]) -> None:
    async def body(handle: object) -> dict[str, tuple[object, object]]:
        services = await handle.get_on_demand_services(_AT_Z)  # type: ignore[attr-defined]
        return {
            service.trip_id: (service.pickup_type, service.drop_off_type)
            for service in services
        }

    none, phone = PickupDropOffType.NONE, PickupDropOffType.PHONE_AGENCY
    assert _run(index(), body) == {  # type: ignore[arg-type]
        "A": (phone, none),
        "B": (none, PickupDropOffType.COORDINATE_WITH_DRIVER),
        "C": (PickupDropOffType.REGULAR, PickupDropOffType.REGULAR),
        "D": (None, none),
        "E": (none, none),
        "F": (none, None),
    }


@pytest.mark.parametrize(
    ("filters", "trips"),
    [
        ({}, "ABCDEF"),
        ({"pickup": None, "drop_off": None}, "ABCDEF"),
        ({"pickup": True}, "ACD"),
        ({"pickup": False}, "BEF"),
        ({"drop_off": True}, "BCF"),
        ({"drop_off": False}, "ADE"),
        ({"pickup": True, "drop_off": True}, "C"),
        ({"pickup": True, "drop_off": False}, "AD"),
        ({"pickup": False, "drop_off": True}, "BF"),
        ({"pickup": False, "drop_off": False}, "E"),
    ],
)
def test_the_services_filtered(
    index: partial[object], filters: dict[str, object], trips: str
) -> None:
    assert _services(index, **filters) == list(trips)


@pytest.mark.parametrize(
    ("filters", "trips"),
    [
        ({}, "ABCDEF"),
        ({"pickup": True}, "ACD"),
        ({"pickup": False}, "BEF"),
        ({"drop_off": True}, "BCF"),
        ({"drop_off": False}, "ADE"),
        ({"pickup": True, "drop_off": True}, "C"),
    ],
)
def test_the_windows_filtered(
    index: partial[object], filters: dict[str, object], trips: str
) -> None:
    windows = _windows(index, _AT_Z, start=_JULY_30, end=_EVENING, **filters)  # type: ignore[arg-type]
    assert sorted(window.service.trip_id for window in windows) == list(trips)


def test_the_filter_comes_before_the_limit(index: partial[object]) -> None:
    """A opens first: a limit cut before the filter would keep only A, and
    a filter refusing A would then leave nothing."""
    first = _windows(index, _AT_Z, start=_JULY_30, limit=1)  # type: ignore[arg-type]
    assert [window.service.trip_id for window in first] == ["A"]
    for filters, trip in (({"pickup": False}, "B"), ({"drop_off": True}, "B")):
        windows = _windows(index, _AT_Z, start=_JULY_30, limit=1, **filters)  # type: ignore[arg-type]
        assert [window.service.trip_id for window in windows] == [trip]


@pytest.mark.parametrize("value", [1, 0, "yes", "", 1.0], ids=repr)
@pytest.mark.parametrize("name", ["pickup", "drop_off"])
@pytest.mark.parametrize("method", ["get_on_demand_services", "get_on_demand_windows"])
def test_a_filter_neither_bool_nor_none_is_refused(
    index: partial[object], method: str, name: str, value: object
) -> None:
    """Not read as true or false: 1 is no True, and 0 no False."""

    window = {"start": _JULY_30, "limit": 1} if method.endswith("windows") else {}

    async def body(handle: object) -> object:
        with pytest.raises(
            TypeError,
            match=rf"^{name} must be a bool or None, not {type(value).__name__}$",
        ):
            await getattr(handle, method)(_AT_Z, **window, **{name: value})
        return None

    _run(index(), body)  # type: ignore[arg-type]
