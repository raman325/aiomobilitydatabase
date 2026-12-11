"""How the static build reads a dataset file's CSV: one rule for every file."""

import io
import zipfile
from collections.abc import Mapping
from pathlib import Path

import pytest

from aiomobilitydatabase.feeds.exceptions import FeedParseError
from aiomobilitydatabase.feeds.static_index import StaticIndex

from tests.feeds.fixtures import _FILES

DATASET = "ds"
TZ = "America/Los_Angeles"


def _build(
    tmp_path: Path, files: Mapping[str, str | bytes], timezone: str | None = TZ
) -> StaticIndex:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for member, content in files.items():
            zf.writestr(member, content)
    zip_path = tmp_path / "feed.zip"
    zip_path.write_bytes(buf.getvalue())
    return StaticIndex.build(zip_path, ":memory:", DATASET, timezone)


def _dump(index: StaticIndex) -> dict[str, list[tuple[object, ...]]]:
    """Every stored row of every table: what any query can read."""
    try:
        tables = [
            name
            for (name,) in index._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        ]
        return {
            table: sorted(
                index._conn.execute(f"SELECT * FROM {table}").fetchall(), key=repr
            )
            for table in tables
        }
    finally:
        index.close()


@pytest.mark.parametrize("line_end", ["\n", "\r\n"])
def test_a_quoted_cell_keeps_its_line_breaks(tmp_path: Path, line_end: str) -> None:
    """RFC 4180: a quoted field may hold CR and LF, and they are the field's
    own -- read back as written, never translated to LF, whichever line
    ending the file itself uses."""
    name = "One\r\nTwo\rThree\nFour"
    stops = _FILES["stops.txt"].replace("\n", line_end) + (
        f'S9,"{name}",34.0,-118.0,,{line_end}'
    )
    index = _build(tmp_path, {**_FILES, "stops.txt": stops})
    try:
        names = {stop.id: stop.name for stop in index.stops()}
    finally:
        index.close()
    assert names["S9"] == name
    assert names["S1"] == "Main St"


def _padded(content: str, pad: str) -> str:
    """Every field name and value of a plain (unquoted) file, padded."""
    return "".join(
        ",".join(f"{pad}{cell}{pad}" for cell in line.split(",")) + "\n"
        for line in content.splitlines()
    )


@pytest.mark.parametrize("pad", [" ", "\t", " \t  "])
def test_whitespace_around_a_name_or_value_is_not_part_of_it(
    tmp_path: Path, pad: str
) -> None:
    """GTFS: "Extra spaces between fields or field names should be removed.
    Many parsers consider the spaces to be part of the value" -- this one
    doesn't. A dataset with every field name and value padded builds the
    very index the unpadded one does: a padded ``stop_id`` header still
    names the column, a whitespace-only cell is an empty one."""
    plain = _dump(_build(tmp_path, _FILES))
    padded = {member: _padded(content, pad) for member, content in _FILES.items()}
    assert _dump(_build(tmp_path, padded)) == plain


def test_a_whitespace_only_weekday_is_an_empty_one(tmp_path: Path) -> None:
    """calendar.txt: a weekday cell holding only spaces builds exactly as
    an empty one does, never fails the build where the empty one doesn't."""
    header, *rows = _FILES["calendar.txt"].splitlines()

    def calendar(cell: str) -> str:
        return "\n".join([header, *rows, f"WS,1,{cell},1,1,1,0,0,20260101,20271231"])

    empty = _dump(_build(tmp_path, {**_FILES, "calendar.txt": calendar("")}))
    blank = _dump(_build(tmp_path, {**_FILES, "calendar.txt": calendar("   ")}))
    assert blank == empty


def test_stop_times_naming_no_place_column_fails_the_build(tmp_path: Path) -> None:
    """Field names are case-sensitive: a stop_times.txt whose header has no
    ``stop_id``, ``location_id`` or ``location_group_id`` column states no
    place for any call -- refused, not built as an empty schedule."""
    stop_times = _FILES["stop_times.txt"].replace("stop_id", "Stop_ID", 1)
    with pytest.raises(FeedParseError) as caught:
        _build(tmp_path, {**_FILES, "stop_times.txt": stop_times}).close()
    assert str(caught.value) == (
        "Malformed stop_times.txt: no stop_id, location_id or location_group_id "
        "column names a call's place"
    )


@pytest.mark.parametrize("catalog", [None, "Asia/Tokyo"])
def test_a_later_agency_row_names_the_valid_zone(
    tmp_path: Path, catalog: str | None
) -> None:
    """Stop times are in agency.txt's zone, and the catalog's is used only
    when agency.txt names no valid one: a first row naming an unknown zone
    doesn't hide a valid one a later row names."""
    agency = (
        "agency_id,agency_name,agency_url,agency_timezone\n"
        "A0,Zero,https://zero.example,Mars/Olympus\n"
        "A1,One,https://one.example,\n"
        "A2,Two,https://two.example,Europe/Paris\n"
    )
    index = _build(tmp_path, {**_FILES, "agency.txt": agency}, catalog)
    try:
        assert index.timezone_name == "Europe/Paris"
    finally:
        index.close()
