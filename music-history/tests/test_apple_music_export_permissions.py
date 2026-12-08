"""Play Activity extract must not leave listening history readable by other accounts.

The documented ``--extract`` command writes the CSV from an Apple privacy-export
zip. These tests fail while that write follows the process umask (0644/0755
under the usual 022 mask) and pass once the dated directory is 0700 and the
CSV is 0600 regardless of umask.
"""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import apple_music_export_helper as helper
import pytest

CSV_NAME = "Apple Music Play Activity.csv"
CSV_TEXT = "Event Start Timestamp,Track Name,Artist Name\n2020-01-01T00:00:00Z,Example Track,Alex Example\n"
STAMP = "20200101"


class _FrozenDateTime:
    @staticmethod
    def now(tz: object = None) -> datetime:
        return datetime(2020, 1, 1, tzinfo=UTC)


def _write_privacy_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(f"Apple Music Activity/{CSV_NAME}", CSV_TEXT)


def _grant_other_traverse(path: Path) -> None:
    """Let another account walk directories that already exist.

    Only ancestors are changed. Directories the helper creates later keep
    whatever mode the helper set.
    """
    current = path.resolve()
    while current != current.parent:
        if current.is_dir():
            mode = stat.S_IMODE(current.stat().st_mode)
            if mode & 0o001 == 0:
                os.chmod(current, mode | 0o001)
        current = current.parent


def _perm(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode) & 0o777


def _run_extract(monkeypatch: pytest.MonkeyPatch, zip_path: Path, raw_root: Path, umask: int) -> Path:
    monkeypatch.setattr(helper, "datetime", _FrozenDateTime)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "apple_music_export_helper.py",
            "--extract",
            "--zip-file",
            str(zip_path),
            "--raw-root",
            str(raw_root),
        ],
    )
    previous = os.umask(umask)
    try:
        helper.main()
    finally:
        os.umask(previous)
    return raw_root / STAMP / CSV_NAME


def _other_account_reads(path: Path) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["sudo", "-n", "-u", "nobody", "cat", "--", os.fspath(path)],
        capture_output=True,
        check=False,
    )


def _assert_private_play_activity(extracted: Path) -> None:
    assert extracted.read_text(encoding="utf-8") == CSV_TEXT
    dated = extracted.parent
    other = _other_account_reads(extracted)
    assert other.returncode != 0, other.stdout
    assert b"Permission denied" in other.stderr
    assert _perm(dated) == 0o700
    assert _perm(extracted) == 0o600


def test_documented_extract_keeps_play_activity_private(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Usual macOS umask is 022. Another account must not be able to read the CSV."""
    _grant_other_traverse(tmp_path)
    shared = tmp_path / "shared-volume"
    shared.mkdir()
    os.chmod(shared, 0o755)
    raw_root = shared / "raw" / "apple-music"
    zip_path = tmp_path / "privacy-export.zip"
    _write_privacy_zip(zip_path)

    extracted = _run_extract(monkeypatch, zip_path, raw_root, umask=0o022)

    _assert_private_play_activity(extracted)


def test_extract_keeps_play_activity_private_when_umask_grants_every_bit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clear umask must not leave the finished CSV or its directory world-accessible."""
    _grant_other_traverse(tmp_path)
    shared = tmp_path / "shared-volume"
    shared.mkdir()
    os.chmod(shared, 0o755)
    raw_root = shared / "raw" / "apple-music"
    zip_path = tmp_path / "privacy-export.zip"
    _write_privacy_zip(zip_path)

    extracted = _run_extract(monkeypatch, zip_path, raw_root, umask=0)

    _assert_private_play_activity(extracted)


def test_reextract_clears_existing_world_access(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Rewriting today's CSV must end at 0600 even when the existing file is 0644."""
    _grant_other_traverse(tmp_path)
    shared = tmp_path / "shared-volume"
    shared.mkdir()
    os.chmod(shared, 0o755)
    raw_root = shared / "raw" / "apple-music"
    dated = raw_root / STAMP
    dated.mkdir(parents=True)
    os.chmod(raw_root.parent, 0o755)
    os.chmod(raw_root, 0o755)
    os.chmod(dated, 0o755)
    existing = dated / CSV_NAME
    existing.write_text("previous world-readable export\n", encoding="utf-8")
    os.chmod(existing, 0o644)
    zip_path = tmp_path / "privacy-export.zip"
    _write_privacy_zip(zip_path)

    extracted = _run_extract(monkeypatch, zip_path, raw_root, umask=0o022)

    assert extracted == existing
    _assert_private_play_activity(extracted)
