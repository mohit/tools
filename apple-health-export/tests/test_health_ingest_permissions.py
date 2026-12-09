"""Private modes for Health Auto Export raw JSON and curated Parquet.

These tests exercise the documented ingest-file and HTTP write paths. They
fail while those writes inherit the process umask (files 0644 and directories
0755 when the mask is 022, or wider when the mask is 0). They pass once every
created health file is mode 0600, every directory created for those files is
mode 0700, and the temporary Parquet inode is already private when it is
renamed over the live file.

The pre-existing datalake anchor is left at 0755, matching a separate volume
the tool does not create. `.parquet_merge.lock` is not a health payload and is
not asserted. XML/CSV export in health_parser.py and health_export.py is a
different CLI and is not covered here.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import stat
import subprocess
import unittest
import uuid
from collections.abc import Iterator
from pathlib import Path
from unittest import mock

import health_auto_export

PRIVATE_FILE_MODE = 0o600
PRIVATE_DIR_MODE = 0o700
OTHER_TRAVERSABLE_DIR_MODE = 0o755
_OTHER_ACCOUNT = "nobody"
_MARKER = "Alex Example"
_HEART_RATE = "111"


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _sample_payload() -> dict:
    return {
        "records": [
            {
                "type": "HKQuantityTypeIdentifierHeartRate",
                "sourceName": _MARKER,
                "unit": "count/min",
                "value": _HEART_RATE,
                "startDate": "2020-01-01T00:00:00Z",
                "endDate": "2020-01-01T00:00:00Z",
            }
        ],
        "workouts": [
            {
                "workoutActivityType": "HKWorkoutActivityTypeRunning",
                "sourceName": _MARKER,
                "duration": "30",
                "totalDistance": "5",
                "totalEnergyBurned": "300",
                "startDate": "2020-01-01T01:00:00Z",
                "endDate": "2020-01-01T01:30:00Z",
            }
        ],
    }


@contextlib.contextmanager
def _umask(mask: int) -> Iterator[None]:
    previous = os.umask(mask)
    try:
        yield
    finally:
        os.umask(previous)


@contextlib.contextmanager
def _world_traversable_datalake() -> Iterator[tuple[Path, Path, Path]]:
    """Create a 0755 anchor other local accounts can traverse, like /Volumes."""
    base = Path("/tmp") / f"health-ingest-perms-{uuid.uuid4().hex}"
    anchor = base / "datalake.me"
    base.mkdir(mode=OTHER_TRAVERSABLE_DIR_MODE)
    os.chmod(base, OTHER_TRAVERSABLE_DIR_MODE)
    anchor.mkdir(mode=OTHER_TRAVERSABLE_DIR_MODE)
    os.chmod(anchor, OTHER_TRAVERSABLE_DIR_MODE)
    raw_dir = anchor / "raw" / "apple-health" / "auto-export"
    curated_dir = anchor / "curated" / "apple-health"
    try:
        yield anchor, raw_dir, curated_dir
    finally:
        shutil.rmtree(base)


@contextlib.contextmanager
def _record_promoted_modes() -> Iterator[list[int]]:
    """Capture the source mode of each temporary Parquet rename."""
    promoted: list[int] = []
    original_replace = os.replace

    def wrapped(src, dst, *args, **kwargs):
        source = Path(src)
        destination = Path(dst)
        if source.name.endswith(".tmp") and destination.name in {
            "health_records.parquet",
            "health_workouts.parquet",
        }:
            promoted.append(_mode(source))
        return original_replace(src, dst, *args, **kwargs)

    with mock.patch("os.replace", wrapped):
        yield promoted


def _created_directories(anchor: Path) -> list[Path]:
    created: list[Path] = []
    for dirpath, _dirnames, _filenames in os.walk(anchor):
        current = Path(dirpath)
        if current != anchor:
            created.append(current)
    return created


def _assert_private_tree(test: unittest.TestCase, anchor: Path, raw_dir: Path, curated_dir: Path) -> None:
    test.assertEqual(_mode(anchor), OTHER_TRAVERSABLE_DIR_MODE)
    directories = _created_directories(anchor)
    test.assertTrue(directories, "ingest did not create any health directories")
    directory_modes = {str(path.relative_to(anchor)): oct(_mode(path)) for path in directories}
    test.assertTrue(
        all(_mode(path) == PRIVATE_DIR_MODE for path in directories),
        f"created directories must be mode 0700, got {directory_modes}",
    )

    raw_files = sorted(raw_dir.rglob("*.json"))
    test.assertTrue(raw_files, "ingest did not write a raw JSON payload")
    for raw_file in raw_files:
        test.assertEqual(_mode(raw_file), PRIVATE_FILE_MODE, f"{raw_file} mode is {oct(_mode(raw_file))}")
        text = raw_file.read_text(encoding="utf-8")
        test.assertIn(_MARKER, text)
        test.assertIn(_HEART_RATE, text)
        test.assertIn("HKQuantityTypeIdentifierHeartRate", text)

    for name in ("health_records.parquet", "health_workouts.parquet"):
        parquet = curated_dir / name
        test.assertTrue(parquet.is_file(), f"missing {parquet}")
        test.assertEqual(_mode(parquet), PRIVATE_FILE_MODE, f"{parquet} mode is {oct(_mode(parquet))}")
        test.assertGreater(parquet.stat().st_size, 0)


def _other_account_read(path: Path) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["sudo", "-n", "-u", _OTHER_ACCOUNT, "cat", "--", str(path)],
        capture_output=True,
        check=False,
    )


class TestHealthIngestFilePermissions(unittest.TestCase):
    def test_ingest_payload_keeps_health_files_and_directories_private(self):
        for mask in (0o022, 0o000):
            with self.subTest(umask=oct(mask)):
                with _umask(mask), _world_traversable_datalake() as (anchor, raw_dir, curated_dir):
                    ingestor = health_auto_export.HealthAutoExportIngestor(
                        raw_dir=raw_dir,
                        curated_dir=curated_dir,
                    )
                    with _record_promoted_modes() as promoted:
                        ingestor.ingest_payload(_sample_payload(), request_metadata={"source": "ingest-file"})
                        ingestor.ingest_payload(_sample_payload(), request_metadata={"source": "ingest-file"})
                    self.assertEqual(promoted, [PRIVATE_FILE_MODE] * 4, f"temp parquet modes were {[oct(m) for m in promoted]}")
                    _assert_private_tree(self, anchor, raw_dir, curated_dir)
                    self.assertEqual(len(list(raw_dir.rglob("*.json"))), 2)

    @unittest.skipUnless(health_auto_export.HAS_FLASK, "flask not installed")
    def test_http_post_keeps_health_files_and_directories_private(self):
        for mask in (0o022, 0o000):
            with self.subTest(umask=oct(mask)):
                with _umask(mask), _world_traversable_datalake() as (anchor, raw_dir, curated_dir):
                    ingestor = health_auto_export.HealthAutoExportIngestor(
                        raw_dir=raw_dir,
                        curated_dir=curated_dir,
                    )
                    app = health_auto_export.create_app(ingestor, token="example-token")
                    with _record_promoted_modes() as promoted:
                        response = app.test_client().post(
                            "/v1/health/auto-export",
                            data=json.dumps(_sample_payload()),
                            content_type="application/json",
                            headers={"Authorization": "Bearer example-token"},
                        )
                    self.assertEqual(response.status_code, 201)
                    self.assertEqual(
                        promoted,
                        [PRIVATE_FILE_MODE, PRIVATE_FILE_MODE],
                        f"temp parquet modes were {[oct(m) for m in promoted]}",
                    )
                    _assert_private_tree(self, anchor, raw_dir, curated_dir)

    def test_other_local_account_cannot_read_stored_health_samples(self):
        sudo = shutil.which("sudo")
        if sudo is None:
            self.skipTest("sudo is required to read as another local account")
        probe = subprocess.run([sudo, "-n", "-u", _OTHER_ACCOUNT, "true"], capture_output=True, check=False)
        if probe.returncode != 0:
            self.skipTest(f"cannot run as {_OTHER_ACCOUNT}: {probe.stderr.decode(errors='replace').strip()}")

        with _umask(0o022), _world_traversable_datalake() as (anchor, raw_dir, curated_dir):
            ingestor = health_auto_export.HealthAutoExportIngestor(
                raw_dir=raw_dir,
                curated_dir=curated_dir,
            )
            result = ingestor.ingest_payload(_sample_payload(), request_metadata={"source": "ingest-file"})
            raw_path = Path(result["raw_path"])
            records = curated_dir / "health_records.parquet"
            workouts = curated_dir / "health_workouts.parquet"
            self.assertEqual(_mode(anchor), OTHER_TRAVERSABLE_DIR_MODE)
            self.assertIn(_MARKER, raw_path.read_text(encoding="utf-8"))

            for path in (raw_path, records, workouts):
                read = _other_account_read(path)
                self.assertNotEqual(
                    read.returncode,
                    0,
                    f"{_OTHER_ACCOUNT} read {path} (mode {oct(_mode(path))}): {read.stdout[:120]!r}",
                )
                self.assertNotIn(_MARKER.encode(), read.stdout)
                self.assertNotIn(_HEART_RATE.encode(), read.stdout)


if __name__ == "__main__":
    unittest.main()
