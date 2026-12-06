"""Owner-only modes for MusicKit recent-play output.

The usual macOS user umask is 0o022, which leaves new directories traversable
and new files readable by every local account. These tests run the real
publish functions under that mask. They fail while the curated tree and the
raw snapshot keep those default modes, and they pass once the published
curated directory is mode 0o700 and each data file is mode 0o600.
"""

from __future__ import annotations

import os
import stat
import tempfile
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import apple_music_musickit_sync as musickit
import apple_music_processor as processor

# 2020-01-01T00:00:00Z. Fixed and synthetic; not taken from a real library.
FETCHED_AT = 1577836800


@contextmanager
def _umask(mask: int) -> Iterator[None]:
    previous = os.umask(mask)
    try:
        yield
    finally:
        os.umask(previous)


def _recent_payload() -> dict:
    return {
        "fetched_at_utc": FETCHED_AT,
        "data": [
            {
                "id": "111-0000001",
                "attributes": {
                    "name": "Example Track",
                    "artistName": "Alex Example",
                    "albumName": "Example Album",
                    "url": "https://example.com/tracks/111-0000001",
                    "playParams": {"id": "111-0000001"},
                },
            }
        ],
    }


def _play_activity_csv(directory: Path) -> Path:
    csv_path = directory / "Apple Music Play Activity.csv"
    csv_path.write_text(
        "Track Description,Artist Name,Container Description,Event Start Timestamp,Play Count\n"
        "Example Track,Alex Example,Example Album,2020-01-01T00:00:00Z,1\n",
        encoding="utf-8",
    )
    return csv_path


def _assert_private_publish(root: Path) -> None:
    directory_mode = stat.S_IMODE(root.stat().st_mode)
    if directory_mode != 0o700:
        raise AssertionError(f"{root} is mode {directory_mode:04o}; other local accounts can traverse it")
    parquet_files = sorted(root.rglob("*.parquet"))
    if not parquet_files:
        raise AssertionError(f"{root} has no Parquet files")
    for path in parquet_files:
        file_mode = stat.S_IMODE(path.stat().st_mode)
        if file_mode != 0o600:
            raise AssertionError(f"{path} is mode {file_mode:04o}; other local accounts can read it")


class MusicKitFilePermissionTests(unittest.TestCase):
    def test_recent_play_publish_and_rewrite_are_owner_only(self) -> None:
        payload = _recent_payload()
        with tempfile.TemporaryDirectory() as tmp_dir, _umask(0o022):
            curated_root = Path(tmp_dir) / "curated" / "apple-music" / "recent-played"
            first_count = musickit.upsert_curated(payload=payload, curated_root=curated_root)
            self.assertEqual(first_count, 1)
            _assert_private_publish(curated_root)

            # The merge branch deletes the curated directory and renames a new tree into place.
            second_count = musickit.upsert_curated(payload=payload, curated_root=curated_root)
            self.assertEqual(second_count, 1)
            _assert_private_publish(curated_root)

    def test_raw_recent_play_snapshot_is_owner_readable_only(self) -> None:
        payload = _recent_payload()
        with tempfile.TemporaryDirectory() as tmp_dir, _umask(0o022):
            raw_root = Path(tmp_dir) / "raw" / "apple-music" / "musickit"
            out_path = musickit.write_raw_snapshot(raw_root=raw_root, payload=payload)
            file_mode = stat.S_IMODE(out_path.stat().st_mode)
            self.assertEqual(
                file_mode,
                0o600,
                f"{out_path} is mode {file_mode:04o}; other local accounts can read the snapshot",
            )

    def test_play_activity_publish_and_rewrite_are_owner_only(self) -> None:
        """Same temp-directory, DuckDB COPY, and rename sequence as recent-play sync."""
        with tempfile.TemporaryDirectory() as tmp_dir, _umask(0o022):
            root = Path(tmp_dir)
            csv_path = _play_activity_csv(root)
            curated_root = root / "curated" / "apple-music" / "play-activity"
            first = processor.process_csv(csv_path=csv_path, curated_root=curated_root)
            self.assertEqual(first["total_rows"], 1)
            _assert_private_publish(curated_root)

            second = processor.process_csv(csv_path=csv_path, curated_root=curated_root)
            self.assertEqual(second["total_rows"], 1)
            _assert_private_publish(curated_root)


if __name__ == "__main__":
    unittest.main()
