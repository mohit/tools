"""The Music.app export must leave play history unreadable by other local accounts.

The documented command writes apple_music_history.jsonl in the current directory.
With the usual umask of 022, a new file is mode 0644, so any other account that
can traverse that directory can read track names, artists, play counts, and
last-played times. These tests fail while that remains true. They pass once the
file is owner-only after a fresh export and after a re-export of an existing
world-readable file.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
from pathlib import Path

import export_apple_music
import pytest

# Captured before tests replace subprocess.run. The export stub and this helper
# share the subprocess module, so the other-account read must keep the real function.
_REAL_RUN = subprocess.run

LIBRARY_RECORD = {
    "name": "Example Track",
    "artist": "Alex Example",
    "album": "Example Album",
    "played_at": "2020-01-01T00:00:00.000Z",
    "play_count": 4,
    "source": "apple_music_library",
}


@pytest.fixture
def exported_library(monkeypatch: pytest.MonkeyPatch):
    """Run the real export writer with synthetic Music.app output and umask 022."""
    payload = json.dumps([LIBRARY_RECORD])

    def fake_osascript(argv, **kwargs):
        assert argv[:3] == ["osascript", "-l", "JavaScript"]
        return subprocess.CompletedProcess(argv, 0, stdout=payload, stderr="")

    monkeypatch.setattr(export_apple_music.subprocess, "run", fake_osascript)
    previous_umask = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(previous_umask)


def _shared_directory() -> tempfile.TemporaryDirectory[str]:
    """A cwd other local accounts can traverse, as a home or project directory is."""
    directory = tempfile.TemporaryDirectory(prefix="music-export-")
    os.chmod(directory.name, 0o755)
    return directory


def _history_rows(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def _assert_owner_only(path: Path) -> None:
    mode = stat.S_IMODE(path.stat().st_mode)
    assert mode & stat.S_IRUSR, oct(mode)
    assert mode & (stat.S_IRWXG | stat.S_IRWXO) == 0, oct(mode)


def _run_as_other_account(argv: list[str]) -> subprocess.CompletedProcess[str]:
    return _REAL_RUN(
        ["sudo", "-n", "-u", "nobody", *argv],
        capture_output=True,
        text=True,
        check=False,
    )


def _assert_other_account_cannot_read(directory: Path, history: Path) -> None:
    traverse = _run_as_other_account(["test", "-x", str(directory)])
    assert traverse.returncode == 0, (traverse.returncode, traverse.stderr)
    read = _run_as_other_account(["cat", str(history)])
    assert read.returncode != 0
    assert "Permission denied" in read.stderr
    assert LIBRARY_RECORD["artist"] not in read.stdout
    assert LIBRARY_RECORD["name"] not in read.stdout


def test_new_export_is_unreadable_by_another_local_account(exported_library, monkeypatch) -> None:
    with _shared_directory() as raw:
        directory = Path(raw)
        monkeypatch.chdir(directory)

        export_apple_music.main()

        history = directory / "apple_music_history.jsonl"
        row = _history_rows(history)[0]
        assert row["name"] == LIBRARY_RECORD["name"]
        assert row["artist"] == LIBRARY_RECORD["artist"]
        assert row["album"] == LIBRARY_RECORD["album"]
        assert row["played_at"] == LIBRARY_RECORD["played_at"]
        assert row["play_count"] == LIBRARY_RECORD["play_count"]
        _assert_other_account_cannot_read(directory, history)
        _assert_owner_only(history)


def test_reexport_removes_access_from_an_existing_world_readable_file(exported_library, monkeypatch) -> None:
    with _shared_directory() as raw:
        directory = Path(raw)
        history = directory / "apple_music_history.jsonl"
        history.write_text('{"name":"Stale Track","artist":"Alex Example"}\n', encoding="utf-8")
        history.chmod(0o644)
        monkeypatch.chdir(directory)

        export_apple_music.main()

        row = _history_rows(history)[0]
        assert row["name"] == LIBRARY_RECORD["name"]
        assert row["artist"] == LIBRARY_RECORD["artist"]
        assert row["play_count"] == LIBRARY_RECORD["play_count"]
        assert row["played_at"] == LIBRARY_RECORD["played_at"]
        _assert_other_account_cannot_read(directory, history)
        _assert_owner_only(history)
