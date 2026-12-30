"""Grouping boarding stops into logical stations for presentation."""

from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st

from aiomobilitydatabase import feeds
from aiomobilitydatabase.feeds import group_stations
from aiomobilitydatabase.feeds.models import StationGroup, Stop, StopLocationType

from tests.feeds._blank import is_blank


def _stop(
    stop_id: str,
    name: str | None = None,
    parent: str | None = None,
    location_type: int | None = 0,
) -> Stop:
    """A stop; ``location_type`` None is an unparseable cell (unknown type)."""
    return Stop(
        id=stop_id,
        name=name,
        latitude=0.0,
        longitude=0.0,
        parent_station=parent,
        location_type=(
            None if location_type is None else StopLocationType(location_type)
        ),
        stop_code=None,
        platform_code=None,
        wheelchair_boarding=None,
        description=None,
        url=None,
        zone_id=None,
        timezone=None,
    )


def test_platforms_group_under_parent_station() -> None:
    """Platforms share their station's group; the station row itself and
    entrances are never boarding stops."""
    groups = group_stations(
        [
            _stop("ST1", "Metro Center", location_type=1),
            _stop("P1", "Metro Center Platform 1", parent="ST1", location_type=0),
            _stop("P2", "Metro Center Platform 2", parent="ST1", location_type=0),
            _stop("E1", "Metro Center Entrance", parent="ST1", location_type=2),
            _stop("N1", "Node", parent="ST1", location_type=3),
        ]
    )
    assert groups == [
        StationGroup(id="ST1", name="Metro Center", stop_ids=("P1", "P2"))
    ]


def test_parent_station_outside_input_falls_back_to_child_name() -> None:
    """A platform whose station row wasn't included (for example just
    outside the search circle) still groups under the parent id but is
    labeled with its own name."""
    groups = group_stations(
        [_stop("P1", "Metro Center Platform 1", parent="ST1", location_type=0)]
    )
    assert groups == [
        StationGroup(id="ST1", name="Metro Center Platform 1", stop_ids=("P1",))
    ]


def test_parents_name_a_station_outside_input() -> None:
    """With ``parents`` (the dataset's stops), a platform's station is named
    after the station wherever it is; a parent that is no station, or
    names no stop, still gives the platform's name."""
    parents = {
        stop.id: stop
        for stop in (
            _stop("ST1", "Metro Center", location_type=1),
            _stop("X1", "Not a station", location_type=0),
        )
    }
    groups = group_stations(
        [
            _stop("P1", "Platform 1", parent="ST1"),
            _stop("P2", "Platform 2", parent="X1"),
            _stop("P3", "Platform 3", parent="GHOST"),
        ],
        parents,
    )
    assert groups == [
        StationGroup(id="ST1", name="Metro Center", stop_ids=("P1",)),
        StationGroup(id="X1", name="Platform 2", stop_ids=("P2",)),
        StationGroup(id="GHOST", name="Platform 3", stop_ids=("P3",)),
    ]


def test_nameless_platform_with_absent_parent_uses_parent_id() -> None:
    groups = group_stations([_stop("P1", None, parent="ST1", location_type=0)])
    assert groups == [StationGroup(id="ST1", name="ST1", stop_ids=("P1",))]


def test_a_nameless_platform_first_doesn_t_hide_a_named_one() -> None:
    """The dataset's stops come sorted by name, a missing or empty one
    first: the station takes the first platform with a name, and its id
    only when none has one -- for a parent that names no stop, one that
    is no station, and a station without a name alike."""
    parents = {
        stop.id: stop
        for stop in (
            _stop("X", "Not a station", location_type=0),
            _stop("ST", "", location_type=1),
        )
    }
    groups = group_stations(
        [
            _stop("G1", None, parent="GHOST"),
            _stop("X1", "", parent="X"),
            _stop("S1", None, parent="ST"),
            _stop("G2", "Main St", parent="GHOST"),
            _stop("X2", "Oak Ave", parent="X"),
            _stop("S2", "Pine Rd", parent="ST"),
            _stop("N1", None, parent="NAMELESS"),
            _stop("N2", "", parent="NAMELESS"),
        ],
        parents,
    )
    assert groups == [
        StationGroup(id="GHOST", name="Main St", stop_ids=("G1", "G2")),
        StationGroup(id="NAMELESS", name="NAMELESS", stop_ids=("N1", "N2")),
        StationGroup(id="X", name="Oak Ave", stop_ids=("X1", "X2")),
        StationGroup(id="ST", name="Pine Rd", stop_ids=("S1", "S2")),
    ]


def test_a_blank_name_is_no_name() -> None:
    """A blank name (kept as the feed gives it) sorts before every printable
    one, and hides none: neither a platform's nor a station's."""
    parents = {"ST": _stop("ST", " ", location_type=1)}
    groups = group_stations(
        [
            _stop("G1", " ", parent="GHOST"),
            _stop("S1", "\t", parent="ST"),
            _stop("B1", " "),
            _stop("G2", "Main St", parent="GHOST"),
            _stop("S2", "Pine Rd", parent="ST"),
        ],
        parents,
    )
    assert groups == [
        StationGroup(id="B1", name="B1", stop_ids=("B1",)),
        StationGroup(id="GHOST", name="Main St", stop_ids=("G1", "G2")),
        StationGroup(id="ST", name="Pine Rd", stop_ids=("S1", "S2")),
    ]


def test_a_blank_parent_station_is_no_parent() -> None:
    """A whitespace-only parent_station names no station, as an empty one
    doesn't: each such platform is a station of its own, never merged with
    unrelated platforms under the id "  "."""
    groups = group_stations(
        [
            _stop("P1", "Oak Ave", parent="  "),
            _stop("P2", "Elm St", parent="\t"),
            _stop("P3", "Ash Rd", parent=""),
        ]
    )
    assert groups == [
        StationGroup(id="P3", name="Ash Rd", stop_ids=("P3",)),
        StationGroup(id="P2", name="Elm St", stop_ids=("P2",)),
        StationGroup(id="P1", name="Oak Ave", stop_ids=("P1",)),
    ]


def test_same_named_parentless_stops_stay_apart() -> None:
    """GTFS relates stops only through parent_station: two parentless stops
    sharing a name (one feed's "Main St" in two towns) are two stations."""
    groups = group_stations(
        [
            _stop("S1", "Main St"),
            _stop("S2", "Main St"),
            _stop("S3", "main st"),
        ]
    )
    assert groups == [
        StationGroup(id="S1", name="Main St", stop_ids=("S1",)),
        StationGroup(id="S2", name="Main St", stop_ids=("S2",)),
        StationGroup(id="S3", name="main st", stop_ids=("S3",)),
    ]


def test_nameless_parentless_stop_uses_its_id() -> None:
    groups = group_stations([_stop("S9")])
    assert groups == [StationGroup(id="S9", name="S9", stop_ids=("S9",))]


def test_stop_of_unknown_type_is_not_a_boarding_stop() -> None:
    assert group_stations([_stop("S1", "Odd", location_type=None)]) == []


def test_groups_sorted_by_name() -> None:
    groups = group_stations([_stop("S1", "Zebra"), _stop("S2", "Alpha")])
    assert [group.name for group in groups] == ["Alpha", "Zebra"]


def test_empty_input() -> None:
    assert group_stations([]) == []


_stops_strategy = st.builds(
    lambda seeds: [
        _stop(
            f"S{index}",
            name,
            parent=parent,
            location_type=location_type,
        )
        for index, (name, parent, location_type) in enumerate(seeds)
    ],
    st.lists(
        st.tuples(
            st.sampled_from([None, "Alpha", "alpha", "Beta", "S3"]),
            st.sampled_from([None, "", " ", "ST1", "ST2", "S0"]),
            st.sampled_from([None, 0, 1, 2, 3, 4]),
        ),
        max_size=12,
    ),
)


@given(_stops_strategy)
def test_groups_partition_boarding_stops(stops: list[Stop]) -> None:
    """Every boarding stop lands in exactly one group exactly once, and
    non-boarding stops (stations, entrances, nodes) never appear."""
    groups = group_stations(stops)
    grouped_ids = [stop_id for group in groups for stop_id in group.stop_ids]
    boarding_ids = [stop.id for stop in stops if stop.location_type == 0]
    assert sorted(grouped_ids) == sorted(boarding_ids)
    assert len(grouped_ids) == len(set(grouped_ids))


@given(_stops_strategy)
def test_group_ids_unique_and_sorted(stops: list[Stop]) -> None:
    groups = group_stations(stops)
    assert len({group.id for group in groups}) == len(groups)
    keys = [(group.name, group.id) for group in groups]
    assert keys == sorted(keys)


@given(_stops_strategy)
def test_groups_follow_parent_station_alone(stops: list[Stop]) -> None:
    """A boarding stop's group is its parent station, or itself without one
    (a blank parent_station is none): names never enter into it."""
    by_id = {stop.id: stop for stop in stops}
    for group in group_stations(stops):
        for stop_id in group.stop_ids:
            parent = by_id[stop_id].parent_station
            assert (
                (parent if parent and not is_blank(parent) else None) or stop_id
            ) == (group.id)


def test_group_stations_is_exported_and_keeps_its_old_path() -> None:
    """Exported from the package; the 0.10.0 import path still works."""
    from aiomobilitydatabase.feeds import transit  # noqa: PLC0415

    assert "group_stations" in feeds.__all__
    assert transit.group_stations is group_stations
