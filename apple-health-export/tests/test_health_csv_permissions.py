"""Owner-only permissions for health CSV exports.

health_parser creates record and workout CSVs with the process umask.
With umask 022 that mode is 0644, so another local account can read the
dated health rows. These tests fail until both exports leave the finished
file private (no group or other permission bits) before they return.

Run:
    cd apple-health-export && python3 -m pytest tests/test_health_csv_permissions.py -v
"""

import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import health_parser

FIXTURE_XML = Path(__file__).parent / "fixtures" / "sample_export.xml"
PARSER_DIR = Path(__file__).resolve().parent.parent


def _mode(path):
    return stat.S_IMODE(path.stat().st_mode)


class TestHealthCsvPermissions(unittest.TestCase):
    """The CSV the documented export writes must not be readable by other accounts."""

    def setUp(self):
        # mkdtemp is 0700. A checkout under a normal home directory is not,
        # and setup_interactive creates data/ with Path.mkdir (0777 masked by umask).
        self.temp_dir = tempfile.mkdtemp(prefix="health-csv-mode-")
        self.temp_path = Path(self.temp_dir)
        os.chmod(self.temp_path, 0o755)
        self._saved_umask = os.umask(0o022)
        self.data_dir = self.temp_path / "personal-data-reflection" / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        os.umask(self._saved_umask)
        import shutil
        shutil.rmtree(self.temp_path, ignore_errors=True)

    def assert_unreadable_by_other_accounts(self, path):
        """Fail if group/other can access the file or another account can read it."""
        mode = _mode(path)
        reader = subprocess.run(
            ["sudo", "-n", "-u", "nobody", "cat", "--", str(path)],
            capture_output=True,
        )
        problems = []
        if mode & 0o077:
            problems.append(
                f"{path.name} mode {oct(mode)} grants group or other access"
            )
        if not (mode & stat.S_IRUSR):
            problems.append(f"{path.name} mode {oct(mode)} is not readable by its owner")
        if reader.returncode == 0 and reader.stdout:
            problems.append(
                f"local account nobody read {path.name} ({len(reader.stdout)} bytes)"
            )
        self.assertEqual(problems, [], "; ".join(problems))

    def _parse(self):
        parser = health_parser.HealthDataParser(FIXTURE_XML)
        self.assertTrue(parser.parse(), "synthetic export.xml did not parse")
        return parser

    def test_record_csv_is_owner_only_when_umask_is_022(self):
        """export_records_to_csv is the write setup_interactive runs."""
        output = self.data_dir / "health_records.csv"
        parser = self._parse()
        self.assertTrue(parser.export_records_to_csv(output))
        text = output.read_text(encoding="utf-8")
        self.assertIn("HKQuantityTypeIdentifierHeartRate", text)
        self.assertIn("HKQuantityTypeIdentifierStepCount", text)
        self.assertEqual(_mode(self.data_dir) & 0o001, 0o001)
        self.assert_unreadable_by_other_accounts(output)

    def test_workout_csv_is_owner_only_when_umask_is_022(self):
        """export_workouts_to_csv uses the same create and must be private too."""
        output = self.data_dir / "workouts.csv"
        parser = self._parse()
        self.assertTrue(parser.export_workouts_to_csv(output))
        text = output.read_text(encoding="utf-8")
        self.assertIn("HKWorkoutActivityTypeRunning", text)
        self.assert_unreadable_by_other_accounts(output)

    def test_record_csv_stays_owner_only_when_umask_is_000(self):
        """A private mode must be set on the file. Inheriting umask is not enough."""
        os.umask(0o000)
        output = self.data_dir / "health_records.csv"
        parser = self._parse()
        self.assertTrue(parser.export_records_to_csv(output))
        self.assertIn("HKQuantityTypeIdentifierHeartRate", output.read_text(encoding="utf-8"))
        self.assert_unreadable_by_other_accounts(output)

    def test_workout_csv_stays_owner_only_when_umask_is_000(self):
        os.umask(0o000)
        output = self.data_dir / "workouts.csv"
        parser = self._parse()
        self.assertTrue(parser.export_workouts_to_csv(output))
        self.assertIn("HKWorkoutActivityTypeRunning", output.read_text(encoding="utf-8"))
        self.assert_unreadable_by_other_accounts(output)

    def test_cli_export_records_matches_setup_and_is_owner_only(self):
        """Same argv setup_interactive passes to health_parser.py."""
        output = self.data_dir / "health_records.csv"
        completed = subprocess.run(
            [
                sys.executable,
                "health_parser.py",
                str(FIXTURE_XML),
                "export-records",
                "--output",
                str(output),
            ],
            cwd=PARSER_DIR,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertTrue(output.exists())
        self.assertIn("HKQuantityTypeIdentifierHeartRate", output.read_text(encoding="utf-8"))
        self.assert_unreadable_by_other_accounts(output)

    def test_cli_export_workouts_is_owner_only(self):
        """Documented export-workouts command must leave workouts.csv private."""
        output = self.data_dir / "workouts.csv"
        completed = subprocess.run(
            [
                sys.executable,
                "health_parser.py",
                str(FIXTURE_XML),
                "export-workouts",
                "--output",
                str(output),
            ],
            cwd=PARSER_DIR,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertTrue(output.exists())
        self.assertIn("HKWorkoutActivityTypeRunning", output.read_text(encoding="utf-8"))
        self.assert_unreadable_by_other_accounts(output)
