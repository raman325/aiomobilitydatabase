"""StaticIndex.build's cancelled check: a cancelled build leaves nothing behind."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from aiomobilitydatabase.feeds import static_index
from aiomobilitydatabase.feeds.static_index import BuildCancelledError, StaticIndex

from tests.feeds.fixtures import build_gtfs_zip_bytes


@pytest.fixture
def zip_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("zip") / "dataset.zip"
    path.write_bytes(build_gtfs_zip_bytes())
    return path


def _checks_in_a_full_file_build(zip_path: Path, directory: Path) -> int:
    calls = 0

    def count() -> bool:
        nonlocal calls
        calls += 1
        return False

    StaticIndex.build(
        zip_path, str(directory / "static.db"), "ds", None, cancelled=count
    ).close()
    return calls


def test_a_build_never_cancelled_completes_and_still_reports_progress(
    zip_path: Path, tmp_path: Path
) -> None:
    progress: list[int] = []
    index = StaticIndex.build(
        zip_path,
        str(tmp_path / "static.db"),
        "ds",
        None,
        lambda done, _total: progress.append(done),
        cancelled=lambda: False,
    )
    try:
        assert index.dataset_id == "ds"
    finally:
        index.close()
    assert progress
    assert sorted(path.name for path in tmp_path.iterdir()) == ["static.db"]


def test_a_build_cancelled_before_it_starts_writes_nothing(
    zip_path: Path, tmp_path: Path
) -> None:
    with pytest.raises(BuildCancelledError):
        StaticIndex.build(
            zip_path, str(tmp_path / "static.db"), "ds", None, cancelled=lambda: True
        )
    assert list(tmp_path.iterdir()) == []


def test_an_in_memory_build_can_be_cancelled(zip_path: Path) -> None:
    with pytest.raises(BuildCancelledError):
        StaticIndex.build(zip_path, ":memory:", "ds", None, cancelled=lambda: True)


@pytest.mark.parametrize("when", ["first file", "before commit", "before rename"])
def test_a_build_cancelled_midway_writes_nothing(
    zip_path: Path,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
    when: str,
) -> None:
    total = _checks_in_a_full_file_build(zip_path, tmp_path_factory.mktemp("probe"))
    # Check 1 is before the zip opens, 2 after the first file, the last two
    # before the commit and before the rename.
    stop_at = {"first file": 2, "before commit": total - 1, "before rename": total}[
        when
    ]
    calls = 0

    def cancelled() -> bool:
        nonlocal calls
        calls += 1
        return calls >= stop_at

    with pytest.raises(BuildCancelledError):
        StaticIndex.build(
            zip_path, str(tmp_path / "static.db"), "ds", None, cancelled=cancelled
        )
    assert list(tmp_path.iterdir()) == []


def test_each_checkpoint_runs_where_the_build_says(
    zip_path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # What is true at each cancelled() call of one build never cancelled:
    # whether the zip was opened yet, and the files beside the target.
    opened: list[bool] = []
    open_zip = static_index._open_zip

    def recorded_open_zip(path: Path) -> Any:
        opened.append(True)
        return open_zip(path)

    monkeypatch.setattr(static_index, "_open_zip", recorded_open_zip)
    checks: list[tuple[bool, list[str]]] = []
    reports: list[int] = []

    def cancelled() -> bool:
        checks.append((bool(opened), sorted(p.name for p in tmp_path.iterdir())))
        return False

    StaticIndex.build(
        zip_path,
        str(tmp_path / "static.db"),
        "ds",
        None,
        lambda done, _total: reports.append(done),
        cancelled=cancelled,
    ).close()
    assert reports
    # Before the zip opens; before each progress report; before the commit;
    # before the rename.
    assert checks[0] == (False, [])
    assert len(checks) == len(reports) + 3
    before_commit, before_rename = checks[-2][1], checks[-1][1]
    assert len(before_commit) == 2
    building, journal = before_commit
    assert re.fullmatch(r"static\.db\..+\.building", building)
    assert journal == f"{building}-journal"
    assert before_rename == [building]
