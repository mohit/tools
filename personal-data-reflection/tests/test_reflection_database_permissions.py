"""Reflection database files must stay private to the creating account.

Importing health or Strava data, and every later open of that database, creates
the DuckDB file and its parent directory with the process umask. Under the
usual umask of 022 that leaves the file readable by every local account.
These tests fail until each open sets the database file to 0600 and its parent
directory to 0700, including when both already exist and are world-accessible.
"""

import csv
import json
import os
import stat
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path

from reflect import analyze_data, generate_report, import_health_data, import_strava_data
from reflector.dashboard.app import create_app
from reflector.database import ReflectionDB

# Usual user umask on macOS and Linux. Creation modes are masked by this:
# directories requested as 0777 become 0755, files requested as 0666 become 0644.
USUAL_UMASK = 0o022
PRIVATE_FILE_MODE = 0o600
PRIVATE_DIR_MODE = 0o700


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _assert_private_database(test: unittest.TestCase, db_path: Path) -> None:
    """The database file and the directory that contains it must be owner-only."""
    test.assertTrue(db_path.is_file(), f"database was not created at {db_path}")
    test.assertFalse(db_path.is_symlink())
    test.assertEqual(
        _mode(db_path),
        PRIVATE_FILE_MODE,
        "reflection database is readable by other local accounts",
    )
    test.assertEqual(
        _mode(db_path.parent),
        PRIVATE_DIR_MODE,
        "reflection database directory is accessible to other local accounts",
    )


def _loosen(db_path: Path) -> None:
    """Put an existing database back to the umask-022 modes the product creates."""
    os.chmod(db_path.parent, 0o755)
    for child in db_path.parent.iterdir():
        if child.is_file() and not child.is_symlink():
            os.chmod(child, 0o644)


class ReflectionDatabasePermissionTests(unittest.TestCase):
    """The health and fitness database must not be left world-readable."""

    def setUp(self):
        self._saved_umask = os.umask(USUAL_UMASK)
        self._tmp = tempfile.TemporaryDirectory(prefix="reflection-perms-")
        self.addCleanup(self._tmp.cleanup)
        # The temp root itself must be traversable, or a 0755 database
        # directory would not be reachable and the assertion would be hollow.
        os.chmod(self._tmp.name, 0o755)
        self.base = Path(self._tmp.name)

    def tearDown(self):
        os.umask(self._saved_umask)

    def _database_path(self, name: str) -> Path:
        """Same layout as databases/<tool>/reflection.duckdb. Parent does not exist yet."""
        return self.base / name / "databases" / "personal-data-reflection" / "reflection.duckdb"

    def _write_health_export(self) -> Path:
        path = self.base / "health-export.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=[
                    "type",
                    "startDate",
                    "endDate",
                    "value",
                    "unit",
                    "workoutActivityType",
                    "totalDistance",
                    "totalDistanceUnit",
                    "totalEnergyBurned",
                ],
            )
            writer.writeheader()
            writer.writerow(
                {
                    "type": "HKQuantityTypeIdentifierStepCount",
                    "startDate": "2020-01-01T08:00:00",
                    "endDate": "2020-01-01T09:00:00",
                    "value": "11111",
                    "unit": "count",
                }
            )
            writer.writerow(
                {
                    "type": "HKQuantityTypeIdentifierRestingHeartRate",
                    "startDate": "2020-01-01T08:00:00",
                    "endDate": "2020-01-01T08:00:00",
                    "value": "55",
                    "unit": "count/min",
                }
            )
            writer.writerow(
                {
                    "type": "HKQuantityTypeIdentifierHeartRateVariabilitySDNN",
                    "startDate": "2020-01-01T08:00:00",
                    "endDate": "2020-01-01T08:00:00",
                    "value": "42",
                    "unit": "ms",
                }
            )
            writer.writerow(
                {
                    "type": "HKCategoryTypeIdentifierSleepAnalysis",
                    "startDate": "2020-01-01T00:00:00",
                    "endDate": "2020-01-01T08:00:00",
                    "value": "HKCategoryValueSleepAnalysisAsleep",
                    "unit": "",
                }
            )
            writer.writerow(
                {
                    "type": "HKWorkoutTypeIdentifier",
                    "startDate": "2020-01-01T09:00:00",
                    "endDate": "2020-01-01T10:00:00",
                    "value": "",
                    "unit": "",
                    "workoutActivityType": "Running",
                    "totalDistance": "1000",
                    "totalDistanceUnit": "m",
                    "totalEnergyBurned": "200",
                }
            )
        return path

    def _write_strava_export(self) -> Path:
        directory = self.base / "strava-export"
        directory.mkdir()
        activity = {
            "id": 1110000001,
            "name": "Example Ride",
            "type": "Ride",
            "sport_type": "Ride",
            "start_date": "2020-01-02T12:00:00",
            "start_date_local": "2020-01-02T12:00:00",
            "distance": 5000,
            "moving_time": 1200,
            "elapsed_time": 1300,
            "total_elevation_gain": 20,
            "average_speed": 4,
            "max_speed": 8,
            "average_heartrate": 130,
            "max_heartrate": 150,
            "average_watts": 100,
            "kilojoules": 80,
            "average_cadence": 70,
            "suffer_score": 10,
            "achievement_count": 0,
            "kudos_count": 0,
            "pr_count": 0,
        }
        (directory / "activities.json").write_text(json.dumps([activity]), encoding="utf-8")
        return directory

    def _import_health(self, db_path: Path) -> None:
        code = import_health_data(Namespace(database=str(db_path), path=str(self._write_health_export())))
        self.assertEqual(code, 0)

    def _owner_health_row(self, db_path: Path):
        with ReflectionDB(str(db_path)) as db:
            return db.con.execute(
                """
                SELECT steps, resting_heart_rate, hrv_sdnn, sleep_hours
                FROM health_metrics
                WHERE date = DATE '2020-01-01'
                """
            ).fetchone()

    def test_import_health_creates_owner_only_database(self):
        db_path = self._database_path("health")
        self.assertFalse(db_path.parent.exists())

        self._import_health(db_path)

        _assert_private_database(self, db_path)
        self.assertEqual(self._owner_health_row(db_path), (11111, 55.0, 42.0, 8.0))
        with ReflectionDB(str(db_path)) as db:
            workout = db.con.execute(
                "SELECT source, workout_type FROM workouts WHERE id = 'apple_health_2020-01-01T09:00:00'"
            ).fetchone()
        self.assertEqual(workout, ("apple_health", "Running"))

    def test_import_strava_creates_owner_only_database(self):
        db_path = self._database_path("strava")
        self.assertFalse(db_path.parent.exists())

        code = import_strava_data(
            Namespace(database=str(db_path), path=str(self._write_strava_export()))
        )

        self.assertEqual(code, 0)
        _assert_private_database(self, db_path)
        with ReflectionDB(str(db_path)) as db:
            row = db.con.execute(
                """
                SELECT average_heartrate, max_heartrate
                FROM strava_activities
                WHERE id = 1110000001
                """
            ).fetchone()
        self.assertEqual(row, (130.0, 150.0))

    def test_open_tightens_preexisting_world_accessible_directory(self):
        db_path = self._database_path("preexisting")
        db_path.parent.mkdir(parents=True, exist_ok=True)
        os.chmod(db_path.parent, 0o755)
        self.assertEqual(_mode(db_path.parent), 0o755)

        self._import_health(db_path)

        _assert_private_database(self, db_path)
        self.assertEqual(self._owner_health_row(db_path), (11111, 55.0, 42.0, 8.0))

    def test_reopen_tightens_existing_world_readable_database(self):
        db_path = self._database_path("reopen")
        self._import_health(db_path)
        _loosen(db_path)
        self.assertEqual(_mode(db_path), 0o644)
        self.assertEqual(_mode(db_path.parent), 0o755)

        with ReflectionDB(str(db_path)) as db:
            # Tightening has to be done before this open returns the connection.
            # A mode change only in close() would still leave the file readable
            # for the whole session, including the write-ahead log beside it.
            _assert_private_database(self, db_path)
            row = db.con.execute(
                "SELECT steps, resting_heart_rate, hrv_sdnn, sleep_hours FROM health_metrics"
            ).fetchone()

        self.assertEqual(row, (11111, 55.0, 42.0, 8.0))
        _assert_private_database(self, db_path)

    def test_analyze_tightens_existing_world_readable_database(self):
        db_path = self._database_path("analyze")
        self._import_health(db_path)
        _loosen(db_path)

        code = analyze_data(Namespace(database=str(db_path)))

        self.assertIn(code, (0, 1))
        _assert_private_database(self, db_path)
        self.assertEqual(self._owner_health_row(db_path), (11111, 55.0, 42.0, 8.0))

    def test_report_tightens_existing_world_readable_database(self):
        db_path = self._database_path("report")
        self._import_health(db_path)
        _loosen(db_path)

        code = generate_report(Namespace(database=str(db_path), month="2020-01", output=None))

        self.assertEqual(code, 0)
        _assert_private_database(self, db_path)
        self.assertEqual(self._owner_health_row(db_path), (11111, 55.0, 42.0, 8.0))

    def test_dashboard_open_tightens_existing_world_readable_database(self):
        db_path = self._database_path("dashboard")
        self._import_health(db_path)
        _loosen(db_path)

        client = create_app(str(db_path)).test_client()
        response = client.get("/api/goals")

        self.assertEqual(response.status_code, 200)
        _assert_private_database(self, db_path)
        self.assertEqual(self._owner_health_row(db_path), (11111, 55.0, 42.0, 8.0))


if __name__ == "__main__":
    unittest.main()
