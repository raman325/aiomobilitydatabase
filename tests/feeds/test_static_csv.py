"""How the static build reads a dataset file's CSV: one rule for every file."""

import io
import time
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


@pytest.mark.parametrize("pad", ["\x00", "\x1f", "\x0b\x0c"])
def test_every_character_up_to_a_space_is_trimmed(tmp_path: Path, pad: str) -> None:
    """MobilityData's validator trims every character at or below U+0020,
    control characters too: the padded dataset builds as the plain one."""
    plain = _dump(_build(tmp_path, _FILES))
    padded = {member: _padded(content, pad) for member, content in _FILES.items()}
    assert _dump(_build(tmp_path, padded)) == plain


def test_other_unicode_whitespace_is_part_of_a_value(tmp_path: Path) -> None:
    """Beyond U+0020 whitespace is the value's: a name of an ideographic
    space alone is that name, not a missing one."""
    stops = _FILES["stops.txt"] + "S9,\u3000,34.0,-118.0,,\n"
    index = _build(tmp_path, {**_FILES, "stops.txt": stops})
    try:
        names = {stop.id: stop.name for stop in index.stops()}
    finally:
        index.close()
    assert names["S9"] == "\u3000"


@pytest.mark.parametrize("pad", ["\u00a0", "\u3000", "\u2003"])
def test_a_coordinate_beside_other_whitespace_is_no_number(
    tmp_path: Path, pad: str
) -> None:
    """``U+00A0 1`` is no decimal: the build refuses it, as any other cell
    that spells no coordinate."""
    stops = _FILES["stops.txt"] + f"S9,Nine,{pad}1,-118.0,,\n"
    with pytest.raises(FeedParseError, match="stop_lat is not a finite decimal"):
        _build(tmp_path, {**_FILES, "stops.txt": stops}).close()


def _with_column(content: str, name: str, value: str) -> str:
    """``content`` with one more column, ``name``, of ``value`` in every row."""
    header, *rows = content.splitlines()
    return "".join(
        f"{line},{cell}\n"
        for line, cell in [(header, name)] + [(row, value) for row in rows]
    )


@pytest.mark.parametrize("name", ["stop_name", " stop_name"])
def test_a_read_column_named_twice_fails_the_build(tmp_path: Path, name: str) -> None:
    """Which cell is the stop's name? Neither: a header naming a column the
    library reads more than once -- once trimmed -- is refused, naming the
    file and the column (MobilityData: duplicated_column)."""
    stops = _with_column(_FILES["stops.txt"], name, "Other")
    with pytest.raises(FeedParseError) as caught:
        _build(tmp_path, {**_FILES, "stops.txt": stops}).close()
    assert str(caught.value) == (
        "Malformed stops.txt: the header names 'stop_name' more than once"
    )


def test_an_unread_column_named_twice_changes_nothing(tmp_path: Path) -> None:
    """tts_stop_name, which the library never reads, named twice: the
    dataset builds as it does without it."""
    plain = _dump(_build(tmp_path, _FILES))
    stops = _with_column(
        _with_column(_FILES["stops.txt"], "tts_stop_name", "a"), "tts_stop_name", "b"
    )
    assert _dump(_build(tmp_path, {**_FILES, "stops.txt": stops})) == plain


def test_a_wide_header_is_read_at_once(tmp_path: Path) -> None:
    """60,000 columns, two of them a repeated unread one: finding the
    repeated names counts each name once, never each against every other."""
    header, *rows = _FILES["stops.txt"].splitlines()
    extra = [f"x{n}" for n in range(60_000)] + ["x0"]
    wide = "".join(
        f"{line},{','.join(cells)}\n"
        for line, cells in [(header, extra)]
        + [(row, [""] * len(extra)) for row in rows]
    )
    # Timed, not counted in steps (tests/feeds/_steps.py): comparing each name
    # with every other happens inside list.count, in C, so it takes no more
    # library steps than counting once -- 23 s that way, 0.07 s this way.
    started = time.perf_counter()
    _build(tmp_path, {**_FILES, "stops.txt": wide}).close()
    assert time.perf_counter() - started < 5


@pytest.mark.parametrize(
    ("lat", "lon"), [("34.0", ""), ("", "-118.0"), ("", ""), ("34.0", "-118.0")]
)
def test_half_a_coordinate_pair_is_no_position(
    tmp_path: Path, lat: str, lon: str
) -> None:
    """A stop with only stop_lat (or only stop_lon) has no position, as one
    with neither: both are None, and it builds as that one does."""
    stops = _FILES["stops.txt"] + f"S9,Nine,{lat},{lon},,\n"
    index = _build(tmp_path, {**_FILES, "stops.txt": stops})
    try:
        stop = {stop.id: stop for stop in index.stops()}["S9"]
    finally:
        index.close()
    whole = bool(lat) and bool(lon)
    assert (stop.latitude, stop.longitude) == (
        (34.0, -118.0) if whole else (None, None)
    )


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
