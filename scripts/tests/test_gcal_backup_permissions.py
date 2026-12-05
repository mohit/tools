"""Calendar snapshots written by gcal_backup stay unreadable by other accounts.

Fails while write_snapshot goes through atomic_write_text and the shared writer
replaces its private temporary file with a umask-following create.
"""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import gcal_backup


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _nobody_can_run() -> bool:
    probe = subprocess.run(
        [
            "sudo",
            "-n",
            "-u",
            "nobody",
            "--",
            "/usr/bin/python3",
            "-c",
            "import os; raise SystemExit(0 if os.geteuid() == 65534 else 1)",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    return probe.returncode == 0


def _read_as_nobody(path: Path) -> subprocess.CompletedProcess[str]:
    code = "import pathlib, sys\nsys.stdout.write(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))\n"
    return subprocess.run(
        ["sudo", "-n", "-u", "nobody", "--", "/usr/bin/python3", "-c", code, str(path)],
        check=False,
        capture_output=True,
        text=True,
    )


class CalendarSnapshotPermissionsTest(unittest.TestCase):
    def setUp(self) -> None:
        self._previous_umask = os.umask(0o022)
        self.base = Path("/tmp") / f"gcal-snapshot-perms-{os.getpid()}"
        self.base.mkdir(parents=True, exist_ok=True)
        os.chmod(self.base, 0o755)

    def tearDown(self) -> None:
        os.umask(self._previous_umask)
        shutil.rmtree(self.base, ignore_errors=True)

    def _write(self) -> Path:
        return gcal_backup.write_snapshot(
            output_root=self.base,
            snapshot_date="2020-01-01",
            account="alex@example.com",
            calendar_name="Personal",
            calendar_folder="Personal",
            calendar_id="primary",
            events=[
                {
                    "id": "evt-example-1",
                    "summary": "Synthetic appointment",
                    "start": "2020-01-01T15:00:00Z",
                }
            ],
        )

    def test_snapshot_file_and_new_directories_are_owner_only(self) -> None:
        path = self._write()
        self.assertEqual(_mode(path), 0o600, oct(_mode(path)))
        current = path.parent
        while current != self.base:
            self.assertEqual(_mode(current), 0o700, f"{current} is {oct(_mode(current))}")
            current = current.parent

    def test_other_local_account_cannot_read_snapshot(self) -> None:
        if not _nobody_can_run():
            self.skipTest("passwordless sudo to nobody is not available")
        path = self._write()
        owned = path.read_text(encoding="utf-8")
        self.assertIn("Synthetic appointment", owned)
        self.assertIn("alex@example.com", owned)
        other = _read_as_nobody(path)
        self.assertNotEqual(other.returncode, 0, other.stdout)
        self.assertNotIn("Synthetic appointment", other.stdout)
        self.assertNotIn("alex@example.com", other.stdout)


if __name__ == "__main__":
    unittest.main()
