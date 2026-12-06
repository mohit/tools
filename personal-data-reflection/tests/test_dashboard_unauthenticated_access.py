"""Failing spec: the health dashboard must not serve or mutate data without a local secret.

These tests fail while the listener accepts unauthenticated requests. They pass
once every route requires the secret bound to that server process.

Contract:
- The secret is the process environment variable ``REFLECT_DASHBOARD_SECRET``.
- ``create_app`` reads it when the app is created, so both ``serve_dashboard``
  and ``run_server`` enforce it. An empty or unset value must not disable
  authentication; the process still listens and refuses every request.
- A caller presents the secret as the header ``Authorization: Bearer <secret>``.
  The token must match that process's secret in full. A different scheme, a
  different token, or a token minted for another process is refused.
- A refused request returns HTTP 401, does not include stored health values,
  and does not write goals, insights, or correlations. The check happens
  before those writes.
- The same secret does not authorize a different server's database.

``setup_interactive.py`` starts ``reflect.py serve --debug``. That path is
covered by the debug serve case. OPTIONS and POST ``/api/goals`` are not
covered: Flask answers OPTIONS before the view, and POST is not a registered
goal operation. Other files under ``static/`` share the one static endpoint
exercised here.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import duckdb

from reflector.database import ReflectionDB

ROOT = Path(__file__).resolve().parents[1]
SECRET = "example-dashboard-secret"
OTHER_SECRET = "example-other-dashboard-secret"
WRONG_SECRET = "example-wrong-secret"
ENV_NAME = "REFLECT_DASHBOARD_SECRET"

SENTINEL_STEPS = 111000
SENTINEL_SLEEP = 11.25
SENTINEL_WORKOUT = "example-workout-0001"
INITIAL_GOAL = 10000.0
UPDATED_GOAL = 22222.0
OTHER_UPDATED_GOAL = 33333.0

# Routes that share the unauthenticated read. Summary branches are separate
# queries inside one view, so each query string is listed.
READ_ROUTES = (
    ("GET", "/"),
    ("GET", "/static/js/dashboard-math.js"),
    ("GET", "/static/css/main.css"),
    ("GET", "/api/overview"),
    ("GET", "/api/monthly/2020/1"),
    ("GET", "/api/daily/2020-01-01/2020-01-02"),
    ("GET", "/api/correlations/2020-01-01/2020-01-02"),
    ("GET", "/api/patterns/2020-01-01/2020-01-02"),
    ("GET", "/api/summary"),
    ("GET", "/api/summary?period=week&date=2020-01-15"),
    ("GET", "/api/summary?period=month&date=2020-01-15"),
    ("GET", "/api/summary?period=quarter&date=2020-01-15"),
    ("GET", "/api/summary?period=year&date=2020-01-15"),
    ("GET", "/api/summary?period=nope&date=2020-01-15"),
    ("GET", "/api/insights/2020/1"),
    ("GET", "/api/goals"),
    ("HEAD", "/"),
    ("HEAD", "/static/js/dashboard-math.js"),
    ("HEAD", "/api/overview"),
    ("HEAD", "/api/monthly/2020/1"),
    ("HEAD", "/api/daily/2020-01-01/2020-01-02"),
    ("HEAD", "/api/correlations/2020-01-01/2020-01-02"),
    ("HEAD", "/api/patterns/2020-01-01/2020-01-02"),
    ("HEAD", "/api/summary?period=month&date=2020-01-15"),
    ("HEAD", "/api/insights/2020/1"),
    ("HEAD", "/api/goals"),
)

LAUNCHER = textwrap.dedent(
    """
    import sys
    from reflect import serve_dashboard
    from reflector.dashboard.app import run_server

    mode = sys.argv[1]
    port = int(sys.argv[2])
    database = sys.argv[3]
    debug = sys.argv[4] == "1"
    if mode == "serve":
        class Args:
            pass
        args = Args()
        args.host = "127.0.0.1"
        args.port = port
        args.debug = debug
        args.database = database
        code = serve_dashboard(args)
        raise SystemExit(0 if code is None else code)
    if mode == "run":
        run_server(database, port=port, debug=debug, host="127.0.0.1")
        raise SystemExit(0)
    raise SystemExit(2)
    """
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _seed(path: Path) -> None:
    """Synthetic rows. Values are placeholders, not a person's measurements."""
    database = ReflectionDB(str(path))
    try:
        database.con.execute(
            """
            INSERT INTO health_metrics (
                date, steps, distance_km, active_energy_kcal, resting_energy_kcal,
                exercise_minutes, flights_climbed, resting_heart_rate,
                walking_heart_rate, hrv_sdnn, sleep_hours, sleep_quality,
                body_mass_kg
            ) VALUES
            (DATE '2020-01-01', ?, 11.0, 1110, 1110, 111, 11, 111, 111, 111, ?, 'good', 111.0),
            (DATE '2020-01-02', 111100, 11.1, 1111, 1111, 111, 11, 112, 112, 112, 11.5, 'good', 111.0)
            """,
            [SENTINEL_STEPS, SENTINEL_SLEEP],
        )
        database.con.execute(
            """
            INSERT INTO workouts (
                id, source, workout_type, start_time, end_time, duration_minutes,
                distance_km, elevation_gain_m, calories, avg_heart_rate, max_heart_rate
            ) VALUES (
                ?, 'example', 'ExampleWalk',
                TIMESTAMP '2020-01-01 12:00:00', TIMESTAMP '2020-01-01 13:00:00',
                60, 11, 11, 111, 111, 151
            )
            """,
            [SENTINEL_WORKOUT],
        )
        database.update_goal("steps", INITIAL_GOAL, "daily")
    finally:
        database.close()


def _snapshot(path: Path) -> tuple:
    last_error: Exception | None = None
    for _ in range(20):
        try:
            connection = duckdb.connect(str(path))
        except Exception as exc:  # database may still be closing
            last_error = exc
            time.sleep(0.05)
            continue
        try:
            goals = connection.execute(
                "SELECT metric, target_value, period FROM goals ORDER BY metric"
            ).fetchall()
            insights = connection.execute("SELECT COUNT(*) FROM insights").fetchone()[0]
            correlations = connection.execute(
                "SELECT COUNT(*) FROM correlations"
            ).fetchone()[0]
            return (goals, insights, correlations)
        finally:
            connection.close()
    raise AssertionError(f"could not read {path}: {last_error}")


def _steps_target(path: Path) -> float:
    connection = duckdb.connect(str(path))
    try:
        row = connection.execute(
            "SELECT target_value FROM goals WHERE metric = 'steps'"
        ).fetchone()
    finally:
        connection.close()
    if row is None:
        raise AssertionError("steps goal row is missing")
    return float(row[0])


class DashboardServer:
    """A dashboard process bound the same way the serve command binds it."""

    def __init__(self, database: Path, secret: str | None, mode: str, debug: bool):
        self.database = database
        self.secret = secret
        self.mode = mode
        self.debug = debug
        self.port = _free_port()
        self._log = tempfile.TemporaryFile()
        env = os.environ.copy()
        env.pop("FLASK_DEBUG", None)
        env["FLASK_SKIP_DOTENV"] = "1"
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        if secret is None:
            env.pop(ENV_NAME, None)
        else:
            env[ENV_NAME] = secret
        self._proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                LAUNCHER,
                mode,
                str(self.port),
                str(database),
                "1" if debug else "0",
            ],
            cwd=ROOT,
            env=env,
            stdout=self._log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            self._wait_until_listening()
        except Exception:
            self.stop()
            raise

    def _wait_until_listening(self) -> None:
        deadline = time.time() + 20
        last_error: Exception | None = None
        while time.time() < deadline:
            if self._proc.poll() is not None:
                raise RuntimeError(
                    f"dashboard exited {self._proc.returncode}: {self.log_tail()}"
                )
            try:
                self.request("GET", "/api/goals")
                self._assert_loopback()
                return
            except (urllib.error.URLError, ConnectionError, TimeoutError) as exc:
                last_error = exc
                time.sleep(0.05)
        raise RuntimeError(f"dashboard did not listen: {last_error}; {self.log_tail()}")

    def _assert_loopback(self) -> None:
        with open("/proc/net/tcp", encoding="ascii") as handle:
            for line in handle:
                fields = line.split()
                if len(fields) < 4 or fields[3] != "0A":
                    continue
                address, port_hex = fields[1].split(":")
                if int(port_hex, 16) != self.port:
                    continue
                if address != "0100007F":
                    raise AssertionError(
                        f"port {self.port} is listening on {address}, not 127.0.0.1"
                    )
                return
        raise AssertionError(f"port {self.port} is not listening")

    def log_tail(self) -> str:
        self._log.flush()
        self._log.seek(0)
        return self._log.read().decode(errors="replace")[-1500:]

    def request(
        self,
        method: str,
        path: str,
        payload: dict | None = None,
        secret: str | None = None,
        scheme: str = "Bearer",
    ) -> tuple[int, bytes]:
        headers: dict[str, str] = {}
        data = None
        if payload is not None:
            data = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        if secret is not None:
            headers["Authorization"] = f"{scheme} {secret}"
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(request, timeout=15) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def stop(self) -> None:
        if self._proc.poll() is None:
            try:
                os.killpg(self._proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(self._proc.pid, signal.SIGKILL)
                self._proc.wait(timeout=5)
        self._log.close()


def _body_has_health_data(body: bytes) -> bool:
    text = body.decode(errors="replace")
    return (
        str(SENTINEL_STEPS) in text
        or str(SENTINEL_SLEEP) in text
        or SENTINEL_WORKOUT in text
    )


def _goal_payload(target: float) -> dict:
    return {"metric": "steps", "target": target, "period": "daily"}


class DashboardAuthenticationTest(unittest.TestCase):
    """Unauthenticated callers must not read health data or change goals."""

    def _exercise(self, mode: str, debug: bool) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "reflection.duckdb"
            _seed(database)
            server = DashboardServer(database, SECRET, mode, debug)
            try:
                before = _snapshot(database)
                anonymous = {}
                leaked = []
                for method, path in READ_ROUTES:
                    status, body = server.request(method, path)
                    anonymous[f"{method} {path}"] = status
                    if _body_has_health_data(body):
                        leaked.append(f"{method} {path}")
                put_status, put_body = server.request(
                    "PUT", "/api/goals", _goal_payload(UPDATED_GOAL)
                )
                anonymous["PUT /api/goals"] = put_status
                if _body_has_health_data(put_body):
                    leaked.append("PUT /api/goals")

                rejected = {}
                for label, kwargs in (
                    ("wrong-bearer", {"secret": WRONG_SECRET}),
                    ("prefix-bearer", {"secret": SECRET[:-1]}),
                    ("suffix-bearer", {"secret": SECRET + "-extra"}),
                    ("basic-scheme", {"secret": SECRET, "scheme": "Basic"}),
                ):
                    status, body = server.request("GET", "/api/daily/2020-01-01/2020-01-02", **kwargs)
                    rejected[f"{label} daily"] = status
                    if _body_has_health_data(body):
                        leaked.append(label)
                    status, _body = server.request(
                        "PUT", "/api/goals", _goal_payload(OTHER_UPDATED_GOAL), **kwargs
                    )
                    rejected[f"{label} goals"] = status
                    status, body = server.request("GET", "/api/insights/2020/1", **kwargs)
                    rejected[f"{label} insights"] = status
                    if _body_has_health_data(body):
                        leaked.append(f"{label} insights")

                self.assertEqual(
                    anonymous,
                    {key: 401 for key in anonymous},
                    server.log_tail(),
                )
                self.assertEqual(rejected, {key: 401 for key in rejected})
                self.assertEqual(leaked, [])
                self.assertEqual(_snapshot(database), before)

                status, body = server.request(
                    "GET",
                    "/api/daily/2020-01-01/2020-01-02",
                    secret=SECRET,
                )
                self.assertEqual(status, 200)
                payload = json.loads(body)
                self.assertEqual(payload["metrics"][0]["steps"], SENTINEL_STEPS)
                self.assertEqual(payload["metrics"][0]["sleep_hours"], SENTINEL_SLEEP)
                self.assertEqual(payload["workouts"][0]["id"], SENTINEL_WORKOUT)

                status, body = server.request(
                    "PUT", "/api/goals", _goal_payload(UPDATED_GOAL), secret=SECRET
                )
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(body)["steps"]["target"], UPDATED_GOAL)
                self.assertEqual(_steps_target(database), UPDATED_GOAL)
                goals, _insights, _correlations = _snapshot(database)
                self.assertIn(("steps", UPDATED_GOAL, "daily"), goals)
            finally:
                server.stop()

    def test_serve_dashboard_requires_its_own_secret(self) -> None:
        self._exercise("serve", debug=False)

    def test_run_server_requires_its_own_secret(self) -> None:
        self._exercise("run", debug=False)

    def test_debug_serve_requires_its_own_secret(self) -> None:
        # setup_interactive.py launches reflect.py serve with --debug.
        self._exercise("serve", debug=True)

    def _assert_closed(self, secret: str | None) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "reflection.duckdb"
            _seed(database)
            server = DashboardServer(database, secret, "serve", debug=False)
            try:
                before = _snapshot(database)
                status, body = server.request("GET", "/api/daily/2020-01-01/2020-01-02")
                self.assertEqual(status, 401, body[:200])
                self.assertFalse(_body_has_health_data(body))
                status, body = server.request(
                    "GET",
                    "/api/daily/2020-01-01/2020-01-02",
                    secret="",
                )
                self.assertEqual(status, 401)
                self.assertFalse(_body_has_health_data(body))
                status, _body = server.request(
                    "PUT", "/api/goals", _goal_payload(UPDATED_GOAL)
                )
                self.assertEqual(status, 401)
                self.assertEqual(_snapshot(database), before)
                self.assertEqual(_steps_target(database), INITIAL_GOAL)
            finally:
                server.stop()

    def test_unset_secret_still_refuses_requests(self) -> None:
        self._assert_closed(None)

    def test_empty_secret_still_refuses_requests(self) -> None:
        self._assert_closed("")

    def test_secret_authorizes_only_its_own_database(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database_a = root / "a.duckdb"
            database_b = root / "b.duckdb"
            _seed(database_a)
            _seed(database_b)
            server_a = DashboardServer(database_a, SECRET, "serve", debug=False)
            server_b = DashboardServer(database_b, OTHER_SECRET, "serve", debug=False)
            try:
                status, body = server_b.request(
                    "GET", "/api/daily/2020-01-01/2020-01-02", secret=SECRET
                )
                self.assertEqual(status, 401)
                self.assertFalse(_body_has_health_data(body))
                status, _body = server_b.request(
                    "PUT",
                    "/api/goals",
                    _goal_payload(OTHER_UPDATED_GOAL),
                    secret=SECRET,
                )
                self.assertEqual(status, 401)
                self.assertEqual(_steps_target(database_a), INITIAL_GOAL)
                self.assertEqual(_steps_target(database_b), INITIAL_GOAL)

                status, body = server_b.request(
                    "PUT",
                    "/api/goals",
                    _goal_payload(OTHER_UPDATED_GOAL),
                    secret=OTHER_SECRET,
                )
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(body)["steps"]["target"], OTHER_UPDATED_GOAL)
                self.assertEqual(_steps_target(database_b), OTHER_UPDATED_GOAL)
                self.assertEqual(_steps_target(database_a), INITIAL_GOAL)

                status, body = server_a.request(
                    "GET", "/api/goals", secret=OTHER_SECRET
                )
                self.assertEqual(status, 401)
                self.assertNotIn(str(int(OTHER_UPDATED_GOAL)), body.decode(errors="replace"))
                self.assertEqual(_steps_target(database_a), INITIAL_GOAL)
            finally:
                server_a.stop()
                server_b.stop()


if __name__ == "__main__":
    unittest.main()
