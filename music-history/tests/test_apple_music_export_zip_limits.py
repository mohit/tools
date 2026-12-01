"""Spec for the Apple Music privacy-export zip extract path.

These tests exercise ``apple_music_export_helper.main`` and
``_extract_play_activity`` with real zip members. They fail while extraction
still buffers a Play Activity member in one ``ZipExtFile.read`` and while
``--extract`` without ``--zip-file`` still opens the newest ``*.zip`` in the
downloads directory.

Required behavior:

* ``apple_music_export_helper.MAX_DECOMPRESSED_BYTES`` is ``1024 ** 3`` (1 GiB).
  Extraction reads that attribute when it runs. A Play Activity member whose
  decompressed size exceeds it raises ``OSError`` from ``_extract_play_activity``
  and from ``main``. The ``__main__`` handler already turns ``OSError`` into
  ``SystemExit(1)`` when the script is the process entry point.
* The member is pulled through bounded ``ZipExtFile.read`` calls. Each call
  passes a non-negative size and returns at most 1 MiB. The total number of
  decompressed bytes returned for that member is at most the ceiling plus one
  1 MiB block. At most the ceiling is written, nothing under the raw root is
  left behind, and a pre-existing file there is not removed.
* ``--extract`` without ``--zip-file`` opens a zip only when its file name is
  Apple's privacy-export name: ``Apple Media Services information`` with an
  optional `` Part <N> of <M>`` and an optional `` (<duplicate>)``, then
  ``.zip``. The match is case-insensitive. The newest matching name wins, even
  when a newer zip has some other name. An explicit ``--zip-file`` may use any
  name and is still subject to the decompressed-size ceiling.

Not covered here: ``apple-health-export`` ``extract_export`` (``extractall`` of
the newest ``export*.zip``), ``google-takeout-focused`` ``archive.read``,
``generate_lastfm_vibe_playlists`` ``archive.read``, and
``data-storage`` ``check_format``. Those are separate entry points.
"""

from __future__ import annotations

import builtins
import io
import os
import sys
import zipfile
from pathlib import Path

import pytest

import apple_music_export_helper as helper

# Production ceiling the helper module must define and enforce.
DEFAULT_DECOMPRESSED_CEILING = 1024**3
# Lowered in the behavioral tests so the fixture stays a few megabytes.
TEST_CEILING = 1024 * 1024
# Largest decompressed buffer one ZipExtFile.read call may return.
MAX_READ_CHUNK = 1024 * 1024
OVER_LIMIT_BYTES = TEST_CEILING + MAX_READ_CHUNK + 1

GOOD_ROW = b"Example Artist,Example Track\n"
EVIL_ROW = b"Evil Example,Evil Track\n"
APPLE_MEMBER = "Apple Music Activity/Apple Music Play Activity.csv"
BOMB_MEMBER = "Play Activity.csv"
APPLE_ZIP_NAME = "Apple Media Services information.zip"
APPLE_PART_ZIP_NAME = "Apple Media Services information Part 1 of 2.zip"
APPLE_DUPLICATE_ZIP_NAME = "Apple Media Services information (1).zip"


def _write_csv_zip(path: Path, member_name: str, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member_name, payload)


def _write_zero_bomb(path: Path, member_name: str, size: int) -> None:
    """Write one highly compressible deflated member of ``size`` zero bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    chunk = b"\0" * (256 * 1024)
    with zipfile.ZipFile(path, "w") as archive:
        info = zipfile.ZipInfo(filename=member_name)
        info.compress_type = zipfile.ZIP_DEFLATED
        info.date_time = (2020, 1, 1, 0, 0, 0)
        with archive.open(info, "w") as handle:
            remaining = size
            while remaining:
                piece = chunk if remaining >= len(chunk) else chunk[:remaining]
                handle.write(piece)
                remaining -= len(piece)
    compressed = path.stat().st_size
    assert compressed < size // 20, (compressed, size)


def _stamp(path: Path, mtime: int) -> None:
    os.utime(path, (mtime, mtime))


def _lower_ceiling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        helper, "MAX_DECOMPRESSED_BYTES", TEST_CEILING, raising=False
    )


def _spy_reads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int | None, int]]:
    original = zipfile.ZipExtFile.read
    calls: list[tuple[int | None, int]] = []

    def wrapped(self, n=-1):
        data = original(self, n)
        calls.append((n, len(data)))
        return data

    monkeypatch.setattr(zipfile.ZipExtFile, "read", wrapped)
    return calls


def _count_writes(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    tally = {"bytes": 0}
    real_open = builtins.open

    def wrapped(file, mode="r", *args, **kwargs):
        handle = real_open(file, mode, *args, **kwargs)
        mode_text = mode if isinstance(mode, str) else ""
        if any(flag in mode_text for flag in "wax+"):
            original_write = handle.write

            def counting_write(data):
                tally["bytes"] += len(data.encode()) if isinstance(data, str) else len(data)
                return original_write(data)

            handle.write = counting_write
        return handle

    monkeypatch.setattr(builtins, "open", wrapped)
    monkeypatch.setattr(io, "open", wrapped)
    return tally


def _prepare_raw(raw_root: Path) -> Path:
    raw_root.mkdir(parents=True, exist_ok=True)
    sentinel = raw_root / "sentinel.txt"
    sentinel.write_text("keep\n", encoding="utf-8")
    return sentinel


def _run_extract(zip_path: Path, raw_root: Path) -> BaseException | None:
    try:
        helper._extract_play_activity(zip_path, raw_root)
    except BaseException as exc:
        return exc
    return None


def _run_main(
    monkeypatch: pytest.MonkeyPatch,
    downloads: Path,
    raw_root: Path,
    zip_file: Path | None = None,
) -> BaseException | None:
    argv = [
        "apple_music_export_helper.py",
        "--extract",
        "--downloads-dir",
        str(downloads),
        "--raw-root",
        str(raw_root),
    ]
    if zip_file is not None:
        argv.extend(["--zip-file", str(zip_file)])
    monkeypatch.setattr(sys, "argv", argv)
    try:
        helper.main()
    except BaseException as exc:
        return exc
    return None


def _leftover_files(raw_root: Path, sentinel: Path) -> list[Path]:
    return [path for path in raw_root.rglob("*") if path.is_file() and path != sentinel]


def _assert_bounded_read(reads: list[tuple[int | None, int]], ceiling: int) -> list[str]:
    problems: list[str] = []
    total = sum(size for _, size in reads)
    if any(n is None or n < 0 for n, _ in reads):
        problems.append(f"unbounded ZipExtFile.read call: {reads!r}")
    if any(size > MAX_READ_CHUNK for _, size in reads):
        problems.append(
            f"ZipExtFile.read returned more than {MAX_READ_CHUNK} bytes: {reads!r}"
        )
    if total > ceiling + MAX_READ_CHUNK:
        problems.append(
            f"read {total} decompressed bytes; ceiling {ceiling} allows one extra {MAX_READ_CHUNK}-byte block"
        )
    return problems


def _assert_refused(
    exc: BaseException | None,
    *,
    raw_root: Path,
    sentinel: Path,
    reads: list[tuple[int | None, int]],
    written: int,
    ceiling: int,
) -> None:
    problems: list[str] = []
    if not isinstance(exc, OSError):
        problems.append(f"raised {exc!r}; expected OSError")
    if not sentinel.is_file() or sentinel.read_text(encoding="utf-8") != "keep\n":
        problems.append("pre-existing file under the raw root was removed or changed")
    leftover = _leftover_files(raw_root, sentinel)
    if leftover:
        details = [(str(path), path.stat().st_size) for path in leftover]
        problems.append(f"left files behind: {details}")
    if written > ceiling:
        problems.append(f"wrote {written} bytes before refusing; ceiling is {ceiling}")
    problems.extend(_assert_bounded_read(reads, ceiling))
    if problems:
        raise AssertionError("; ".join(problems))


def test_default_decompressed_ceiling_is_one_gibibyte() -> None:
    assert helper.MAX_DECOMPRESSED_BYTES == DEFAULT_DECOMPRESSED_CEILING


def test_extract_without_zip_file_skips_newer_non_apple_zip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    downloads = tmp_path / "Downloads"
    raw_root = tmp_path / "raw"
    apple_zip = downloads / APPLE_ZIP_NAME
    other_zip = downloads / "not-an-apple-export.zip"
    _write_csv_zip(apple_zip, APPLE_MEMBER, GOOD_ROW)
    _write_csv_zip(other_zip, BOMB_MEMBER, EVIL_ROW)
    _stamp(apple_zip, 1_700_000_000)
    _stamp(other_zip, 1_800_000_000)
    _lower_ceiling(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root)
    assert exc is None
    extracted = [path for path in raw_root.rglob("*.csv")]
    assert len(extracted) == 1
    assert extracted[0].name == "Apple Music Play Activity.csv"
    assert extracted[0].read_bytes() == GOOD_ROW
    assert EVIL_ROW not in extracted[0].read_bytes()


def test_extract_without_zip_file_refuses_when_no_zip_matches_apple_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads = tmp_path / "Downloads"
    raw_root = tmp_path / "raw"
    sentinel = _prepare_raw(raw_root)
    other_zip = downloads / "not-an-apple-export.zip"
    _write_csv_zip(other_zip, BOMB_MEMBER, EVIL_ROW)
    _stamp(other_zip, 1_800_000_000)
    _lower_ceiling(monkeypatch)
    reads = _spy_reads(monkeypatch)
    written = _count_writes(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root)

    _assert_refused(
        exc,
        raw_root=raw_root,
        sentinel=sentinel,
        reads=reads,
        written=written["bytes"],
        ceiling=TEST_CEILING,
    )
    assert all(EVIL_ROW not in path.read_bytes() for path in raw_root.rglob("*") if path.is_file())


def test_newest_matching_apple_part_name_is_extracted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads = tmp_path / "Downloads"
    raw_root = tmp_path / "raw"
    older = downloads / APPLE_ZIP_NAME
    newer = downloads / APPLE_PART_ZIP_NAME
    decoy = downloads / "AppleMediaServices.zip"
    _write_csv_zip(older, APPLE_MEMBER, b"old-row\n")
    _write_csv_zip(newer, APPLE_MEMBER, GOOD_ROW)
    _write_csv_zip(decoy, BOMB_MEMBER, EVIL_ROW)
    _stamp(older, 1_700_000_000)
    _stamp(newer, 1_700_000_100)
    _stamp(decoy, 1_900_000_000)
    _lower_ceiling(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root)
    assert exc is None
    extracted = [path for path in raw_root.rglob("*.csv")]
    assert len(extracted) == 1
    assert extracted[0].read_bytes() == GOOD_ROW


def test_browser_duplicate_apple_name_is_extracted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads = tmp_path / "Downloads"
    raw_root = tmp_path / "raw"
    _write_csv_zip(downloads / APPLE_DUPLICATE_ZIP_NAME, APPLE_MEMBER, GOOD_ROW)
    _lower_ceiling(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root)
    assert exc is None
    extracted = [path for path in raw_root.rglob("*.csv")]
    assert len(extracted) == 1
    assert extracted[0].read_bytes() == GOOD_ROW


def test_explicit_zip_file_allows_a_non_apple_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads = tmp_path / "Downloads"
    downloads.mkdir()
    raw_root = tmp_path / "raw"
    chosen = tmp_path / "privacy-export.zip"
    _write_csv_zip(chosen, APPLE_MEMBER, GOOD_ROW)
    _lower_ceiling(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root, zip_file=chosen)
    assert exc is None
    extracted = [path for path in raw_root.rglob("*.csv")]
    assert len(extracted) == 1
    assert extracted[0].name == "Apple Music Play Activity.csv"
    assert extracted[0].read_bytes() == GOOD_ROW


def test_over_limit_member_is_not_buffered_or_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_root = tmp_path / "raw"
    sentinel = _prepare_raw(raw_root)
    bomb = tmp_path / APPLE_ZIP_NAME
    _write_zero_bomb(bomb, BOMB_MEMBER, OVER_LIMIT_BYTES)
    _lower_ceiling(monkeypatch)
    reads = _spy_reads(monkeypatch)
    written = _count_writes(monkeypatch)

    exc = _run_extract(bomb, raw_root)

    _assert_refused(
        exc,
        raw_root=raw_root,
        sentinel=sentinel,
        reads=reads,
        written=written["bytes"],
        ceiling=TEST_CEILING,
    )


def test_main_refuses_over_limit_member_in_newest_apple_zip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads = tmp_path / "Downloads"
    raw_root = tmp_path / "raw"
    sentinel = _prepare_raw(raw_root)
    bomb = downloads / APPLE_ZIP_NAME
    _write_zero_bomb(bomb, BOMB_MEMBER, OVER_LIMIT_BYTES)
    _stamp(bomb, 1_800_000_000)
    _lower_ceiling(monkeypatch)
    reads = _spy_reads(monkeypatch)
    written = _count_writes(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root)

    _assert_refused(
        exc,
        raw_root=raw_root,
        sentinel=sentinel,
        reads=reads,
        written=written["bytes"],
        ceiling=TEST_CEILING,
    )


def test_main_refuses_over_limit_member_from_explicit_zip_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads = tmp_path / "Downloads"
    downloads.mkdir()
    raw_root = tmp_path / "raw"
    sentinel = _prepare_raw(raw_root)
    bomb = tmp_path / "privacy-export.zip"
    _write_zero_bomb(bomb, BOMB_MEMBER, OVER_LIMIT_BYTES)
    _lower_ceiling(monkeypatch)
    reads = _spy_reads(monkeypatch)
    written = _count_writes(monkeypatch)

    exc = _run_main(monkeypatch, downloads, raw_root, zip_file=bomb)

    _assert_refused(
        exc,
        raw_root=raw_root,
        sentinel=sentinel,
        reads=reads,
        written=written["bytes"],
        ceiling=TEST_CEILING,
    )


def test_member_under_lowered_ceiling_still_extracts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_root = tmp_path / "raw"
    archive = tmp_path / APPLE_ZIP_NAME
    payload = b"\0" * (TEST_CEILING // 2)
    _write_zero_bomb(archive, BOMB_MEMBER, len(payload))
    _lower_ceiling(monkeypatch)
    reads = _spy_reads(monkeypatch)

    extracted = helper._extract_play_activity(archive, raw_root)

    assert extracted.read_bytes() == payload
    assert _assert_bounded_read(reads, TEST_CEILING) == []
