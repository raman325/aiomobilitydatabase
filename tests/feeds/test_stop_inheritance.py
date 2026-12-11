"""stops(): parent_station inheritance, resolved once per stop."""

import io
import time
import zipfile
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from aiomobilitydatabase.feeds.static_index import StaticIndex

from tests.feeds.fixtures import _FILES

_HEADER = (
    "stop_id,stop_name,stop_lat,stop_lon,parent_station,"
    "wheelchair_boarding,stop_timezone\n"
)
_AGENCY_ZONE = "America/Los_Angeles"


def _index(directory: Path, rows: list[tuple[str, str, str, str]]) -> StaticIndex:
    stops = _HEADER + "".join(
        f"{stop_id},n,1,1,{parent},{boarding},{zone}\n"
        for stop_id, parent, boarding, zone in rows
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for member, content in {**_FILES, "stops.txt": stops}.items():
            zf.writestr(member, content)
    path = directory / "feed.zip"
    path.write_bytes(buf.getvalue())
    return StaticIndex.build(path, ":memory:", "ds", _AGENCY_ZONE)


def _walked(
    parents: dict[str, str], stop_id: str, climb: dict[str, bool] | None
) -> str:
    """The stop a walk up from ``stop_id`` ends at: it climbs while ``climb``
    holds (always, without one) and a known parent exists, and stops before
    revisiting a stop -- the definition, followed stop by stop."""
    seen = {stop_id}
    while (climb is None or climb[stop_id]) and parents.get(stop_id) in parents:
        parent = parents[stop_id]
        if parent in seen:
            break
        seen.add(parent)
        stop_id = parent
    return stop_id


_IDS = [f"P{i}" for i in range(6)]


@settings(max_examples=150, deadline=None)
@given(
    stops=st.dictionaries(
        st.sampled_from(_IDS),
        st.tuples(
            # A parent: another stop, itself, one naming no stop, or none.
            st.sampled_from([*_IDS, "GHOST", ""]),
            st.sampled_from(["", "0", "1", "2", "7"]),
            st.sampled_from(["", "Europe/Paris", "Asia/Tokyo"]),
        ),
        min_size=1,
    )
)
def test_inheritance_follows_each_stops_own_chain(
    tmp_path_factory: pytest.TempPathFactory,
    stops: dict[str, tuple[str, str, str]],
) -> None:
    """For any parent_station graph -- chains, cycles, self-parents,
    dangling parents -- each stop's timezone is its chain's top's, else the
    agency's, and a 0 or empty wheelchair_boarding takes the nearest
    ancestor's 1 or 2 (else 0): exactly what walking up from that stop
    gives, a cycle ending the walk before it revisits a stop."""
    rows = [(stop_id, *cells) for stop_id, cells in sorted(stops.items())]
    index = _index(tmp_path_factory.mktemp("stops"), rows)
    try:
        got = {
            stop.id: (stop.timezone, stop.wheelchair_boarding)
            for stop in index.stops()
            if stop.id in stops
        }
    finally:
        index.close()
    parents = {stop_id: parent for stop_id, (parent, _b, _z) in stops.items()}
    boarding = {stop_id: int(b or 0) for stop_id, (_p, b, _z) in stops.items()}
    zero = {stop_id: value == 0 for stop_id, value in boarding.items()}
    expected = {}
    for stop_id, (_parent, _b, _zone) in stops.items():
        top = _walked(parents, stop_id, None)
        zone = stops[top][2] or _AGENCY_ZONE
        value = boarding[stop_id]
        if value == 0:
            source = boarding[_walked(parents, stop_id, zero)]
            value = source if source in (1, 2) else 0
        expected[stop_id] = (zone, value if value in (0, 1, 2) else None)
    assert {
        key: (zone, None if b is None else b.value) for key, (zone, b) in got.items()
    } == expected


def test_a_long_parent_chain_resolves_in_linear_time(tmp_path: Path) -> None:
    """Each stop's chain is resolved once, top-down, its answer kept for the
    stops below: a chain of 20000 stops is not walked once per stop (four
    times slower per doubling; 8000 stops took 8.6 s)."""
    length = 20_000
    rows = [
        (f"C{i}", f"C{i + 1}" if i + 1 < length else "", "0", "") for i in range(length)
    ]
    rows[-1] = (rows[-1][0], "", "1", "Europe/Paris")
    index = _index(tmp_path, rows)
    try:
        started = time.perf_counter()
        stops = index.stops()
        elapsed = time.perf_counter() - started
    finally:
        index.close()
    chain = [stop for stop in stops if stop.id.startswith("C")]
    assert len(chain) == length
    assert {stop.timezone for stop in chain} == {"Europe/Paris"}
    assert {
        stop.wheelchair_boarding.value for stop in chain if stop.wheelchair_boarding
    } == {1}
    assert elapsed < 10
