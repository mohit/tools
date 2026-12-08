"""Private modes for curated Apple Music play-activity Parquet.

The processor must publish the listening-history directory and files so that
another local account cannot read them, including when the process umask would
otherwise leave new files world-readable. These tests fail until that happens.
"""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

import apple_music_processor as processor
import duckdb
import pytest

PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600
_TEMP_PREFIX = ".tmp_play_activity_"

_CSV_HEADER = "Track Description,Artist Name,Container Description,Event Start Timestamp,Play Count\n"
_FRESH_ROWS = (
    "Synthetic Track,Example Artist,Example Album,2020-01-01T00:00:00Z,1\n"
    "Other Track,Example Artist,Example Album,2020-02-02T00:00:00Z,1\n"
)
_EXTRA_ROW = "Later Track,Example Artist,Example Album,2020-03-03T00:00:00Z,1\n"


def _world_traversable_base() -> Path:
    """Directory another local account can walk into, directly under a public temp dir."""
    base = Path(tempfile.mkdtemp(prefix="play-activity-perms-"))
    os.chmod(base, 0o755)
    current = base
    while True:
        mode = current.stat().st_mode
        if stat.S_ISDIR(mode) and not (mode & stat.S_IXOTH):
            raise AssertionError(
                f"{current} is not searchable by other accounts ({oct(mode & 0o777)}); "
                "the other-account read check would not reach the curated files"
            )
        if current.parent == current:
            break
        current = current.parent
    return base


def _capture_publish_modes(recorded: list[int]):
    """Record the temp output directory mode at the moment it is published."""
    current_rename = os.rename
    current_replace = os.replace

    def _record(src: os.PathLike[str] | str) -> None:
        source = Path(src)
        if source.name.startswith(_TEMP_PREFIX):
            recorded.append(source.stat().st_mode & 0o777)

    def spy_rename(src, dst, *args, **kwargs):
        _record(src)
        return current_rename(src, dst, *args, **kwargs)

    def spy_replace(src, dst, *args, **kwargs):
        _record(src)
        return current_replace(src, dst, *args, **kwargs)

    return spy_rename, spy_replace


def _process(csv_path: Path, curated_root: Path, umask: int) -> list[int]:
    recorded: list[int] = []
    spy_rename, spy_replace = _capture_publish_modes(recorded)
    previous = os.umask(umask)
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(os, "rename", spy_rename)
            patch.setattr(os, "replace", spy_replace)
            processor.process_csv(csv_path=csv_path, curated_root=curated_root)
    finally:
        os.umask(previous)
    return recorded


def _parquet_files(curated_root: Path) -> list[Path]:
    files = sorted(path for path in curated_root.rglob("*.parquet") if path.is_file())
    assert files, f"no curated parquet written under {curated_root}"
    return files


def _tracks(curated_root: Path) -> set[str]:
    dataset = str(curated_root / "year=*" / "month=*" / "*.parquet")
    con = duckdb.connect()
    try:
        rows = con.sql(
            "SELECT track FROM read_parquet(?, hive_partitioning=TRUE)",
            params=[dataset],
        ).fetchall()
    finally:
        con.close()
    return {row[0] for row in rows}


def _other_account_can_read(path: Path) -> bool:
    """True when a different local uid can read the file's bytes."""
    script = (
        "import sys\n"
        "try:\n"
        "    with open(sys.argv[1], 'rb') as handle:\n"
        "        handle.read(1)\n"
        "except PermissionError:\n"
        "    raise SystemExit(1)\n"
        "raise SystemExit(0)\n"
    )
    completed = subprocess.run(
        ["sudo", "-n", "-u", "nobody", sys.executable, "-c", script, str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode == 0:
        return True
    if completed.returncode == 1:
        return False
    raise AssertionError(
        "could not check whether another account can read "
        f"{path}: rc={completed.returncode} stderr={completed.stderr!r}"
    )


def _assert_private(curated_root: Path, published_modes: list[int]) -> None:
    assert published_modes, "play-activity output was not published by rename or replace"
    assert published_modes == [PRIVATE_DIR_MODE] * len(published_modes), (
        "temporary play-activity directory must be mode 0700 before it is published; "
        f"saw {[oct(mode) for mode in published_modes]}"
    )

    directory_mode = curated_root.stat().st_mode & 0o777
    assert directory_mode == PRIVATE_DIR_MODE, (
        f"curated play-activity directory mode is {oct(directory_mode)}, expected 0o700"
    )

    for path in _parquet_files(curated_root):
        file_mode = path.stat().st_mode & 0o777
        assert file_mode == PRIVATE_FILE_MODE, f"{path.name} mode is {oct(file_mode)}, expected 0o600"
        assert not _other_account_can_read(path), f"another local account can read curated listening history at {path}"


def test_fresh_play_activity_output_is_private_under_default_umask() -> None:
    base = _world_traversable_base()
    csv_path = base / "Apple Music Play Activity.csv"
    csv_path.write_text(_CSV_HEADER + _FRESH_ROWS, encoding="utf-8")
    curated_root = base / "curated" / "apple-music" / "play-activity"

    published = _process(csv_path, curated_root, umask=0o022)

    assert _tracks(curated_root) == {"Synthetic Track", "Other Track"}
    _assert_private(curated_root, published)


def test_fresh_play_activity_output_is_private_under_permissive_umask() -> None:
    base = _world_traversable_base()
    csv_path = base / "Apple Music Play Activity.csv"
    csv_path.write_text(_CSV_HEADER + _FRESH_ROWS, encoding="utf-8")
    curated_root = base / "curated" / "apple-music" / "play-activity"

    published = _process(csv_path, curated_root, umask=0o000)

    _assert_private(curated_root, published)


def test_republish_of_existing_play_activity_is_private() -> None:
    base = _world_traversable_base()
    csv_path = base / "Apple Music Play Activity.csv"
    csv_path.write_text(_CSV_HEADER + _FRESH_ROWS, encoding="utf-8")
    curated_root = base / "curated" / "apple-music" / "play-activity"
    _process(csv_path, curated_root, umask=0o022)

    csv_path.write_text(_CSV_HEADER + _FRESH_ROWS + _EXTRA_ROW, encoding="utf-8")
    published = _process(csv_path, curated_root, umask=0o022)

    assert _tracks(curated_root) == {"Synthetic Track", "Other Track", "Later Track"}
    _assert_private(curated_root, published)
