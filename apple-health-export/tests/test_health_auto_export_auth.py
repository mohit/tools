"""Spec for Health Auto Export serve authentication.

These tests describe the behavior the server must have when the bearer token
is missing or empty. They fail while an unauthenticated client can persist
records or workouts, while ``serve`` still binds in that configuration, or
while a successful response reveals on-disk paths.

``ingest-file`` is not covered. It is a local operator command that reads a
file the operator already has, and it has no network listener.
"""

import contextlib
import json
import os
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

import duckdb
import health_auto_export
from werkzeug.serving import make_server

# Obvious placeholder. Not a credential.
PLACEHOLDER_TOKEN = "placeholder-token"

RECORD_TYPE = "HKQuantityTypeIdentifierStepCount"
WORKOUT_TYPE = "HKWorkoutActivityTypeWalking"


def _shell_expansion_of_unset_token() -> str:
    """Return the value bash passes for the documented ``--token`` argument."""
    env = os.environ.copy()
    env.pop("HEALTH_AUTO_EXPORT_TOKEN", None)
    value = subprocess.check_output(
        ["bash", "-c", 'printf %s "$HEALTH_AUTO_EXPORT_TOKEN"'],
        env=env,
    )
    if value != b"":
        raise AssertionError("unset HEALTH_AUTO_EXPORT_TOKEN did not expand to an empty string")
    return value.decode()


def _record(value: int, note: str, source_version: str = "1") -> dict:
    return {
        "type": RECORD_TYPE,
        "sourceName": "Example Phone",
        "sourceVersion": source_version,
        "unit": "count",
        "value": value,
        "startDate": "2020-01-01T00:00:00Z",
        "endDate": "2020-01-01T00:15:00Z",
        "metadata": {"note": note},
    }


def _workout(note: str, duration_unit: str = "min") -> dict:
    return {
        "workoutActivityType": WORKOUT_TYPE,
        "sourceName": "Example Watch",
        "duration": 30,
        "durationUnit": duration_unit,
        "totalDistance": 1,
        "totalDistanceUnit": "km",
        "totalEnergyBurned": 100,
        "totalEnergyBurnedUnit": "kcal",
        "startDate": "2020-01-01T01:00:00Z",
        "endDate": "2020-01-01T01:30:00Z",
        "metadata": {"note": note},
    }


def _snapshot(root: Path) -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    if not root.exists():
        return files
    for path in root.rglob("*"):
        if path.is_file():
            files[str(path.relative_to(root))] = path.read_bytes()
    return files


def _iter_strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from _iter_strings(key)
            yield from _iter_strings(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _iter_strings(item)


@contextlib.contextmanager
def _catch_store_mutations(root: Path):
    """Record store creates, replacements, and deletes, then perform them.

    A refusal that first writes or deletes a file still leaves an event.
    """
    events: list[tuple] = []
    root_resolved = root.resolve()

    def in_store(path_obj) -> bool:
        try:
            resolved = Path(path_obj).resolve()
        except OSError:
            return False
        return resolved == root_resolved or root_resolved in resolved.parents

    original_write_text = Path.write_text
    original_write_bytes = Path.write_bytes
    original_mkdir = Path.mkdir
    original_replace = Path.replace
    original_unlink = Path.unlink
    original_open = Path.open
    original_connect = health_auto_export.duckdb.connect

    def write_text(self, *args, **kwargs):
        if in_store(self):
            events.append(("write_text", str(self)))
        return original_write_text(self, *args, **kwargs)

    def write_bytes(self, *args, **kwargs):
        if in_store(self):
            events.append(("write_bytes", str(self)))
        return original_write_bytes(self, *args, **kwargs)

    def mkdir(self, *args, **kwargs):
        if in_store(self):
            events.append(("mkdir", str(self)))
        return original_mkdir(self, *args, **kwargs)

    def replace(self, target, *args, **kwargs):
        if in_store(self) or in_store(target):
            events.append(("replace", str(self), str(target)))
        return original_replace(self, target, *args, **kwargs)

    def unlink(self, *args, **kwargs):
        if in_store(self):
            events.append(("unlink", str(self)))
        return original_unlink(self, *args, **kwargs)

    def open_path(self, mode="r", *args, **kwargs):
        mode_text = mode if isinstance(mode, str) else "r"
        if any(flag in mode_text for flag in ("w", "a", "x", "+")) and in_store(self):
            events.append(("open", str(self), mode_text))
        return original_open(self, mode, *args, **kwargs)

    def connect(*args, **kwargs):
        events.append(("duckdb.connect",))
        return original_connect(*args, **kwargs)

    with (
        mock.patch.object(Path, "write_text", write_text),
        mock.patch.object(Path, "write_bytes", write_bytes),
        mock.patch.object(Path, "mkdir", mkdir),
        mock.patch.object(Path, "replace", replace),
        mock.patch.object(Path, "unlink", unlink),
        mock.patch.object(Path, "open", open_path),
        mock.patch.object(health_auto_export.duckdb, "connect", connect),
    ):
        yield events


class _BoundServer:
    """Serve the Flask app the same way ``Flask.run`` does: Werkzeug on all interfaces."""

    def __init__(self, app):
        self.server = make_server("0.0.0.0", 0, app, threaded=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def port(self) -> int:
        return self.server.port

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def post(self, payload, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
        request_headers = {"Content-Type": "application/json"}
        if headers:
            request_headers.update(headers)
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/v1/health/auto-export",
            data=json.dumps(payload).encode(),
            headers=request_headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()


def _assert_no_store_paths(test: unittest.TestCase, body: bytes, store: Path) -> None:
    parsed = json.loads(body)
    forbidden_keys = {"raw_path", "records_parquet", "workouts_parquet"}
    if isinstance(parsed, dict):
        test.assertTrue(forbidden_keys.isdisjoint(parsed), parsed)
    store_text = str(store.resolve())
    for text in _iter_strings(parsed):
        test.assertNotIn(store_text, text)
        test.assertNotIn("health_records.parquet", text)
        test.assertNotIn("health_workouts.parquet", text)
        test.assertNotIn("health_auto_export_", text)


@unittest.skipUnless(health_auto_export.HAS_FLASK, "flask not installed")
class TestHealthAutoExportAuth(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.raw_dir = self.root / "raw"
        self.curated_dir = self.root / "curated"

    def tearDown(self):
        self.temp_dir.cleanup()

    def _ingestor(self) -> health_auto_export.HealthAutoExportIngestor:
        return health_auto_export.HealthAutoExportIngestor(
            raw_dir=self.raw_dir,
            curated_dir=self.curated_dir,
        )

    def _allow_within_root(self, path, root=None):
        return Path(path).expanduser().resolve()

    def _run_serve(self, extra_args: list[str], token_env: str | None, started: list) -> None:
        def capture_run(app_self, host=None, port=None, **kwargs):
            started.append((host, port, app_self))

        env = os.environ.copy()
        env.pop("HEALTH_AUTO_EXPORT_TOKEN", None)
        if token_env is not None:
            env["HEALTH_AUTO_EXPORT_TOKEN"] = token_env
        argv = [
            "health_auto_export.py",
            "serve",
            *extra_args,
            "--raw-dir",
            str(self.raw_dir),
            "--curated-dir",
            str(self.curated_dir),
        ]
        with (
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(health_auto_export.dp, "within_root", self._allow_within_root),
            mock.patch.object(health_auto_export.Flask, "run", capture_run),
            mock.patch.object(health_auto_export.sys, "argv", argv),
        ):
            health_auto_export.main()

    def test_shell_passes_empty_token_into_documented_serve_command(self):
        empty = _shell_expansion_of_unset_token()
        self.assertEqual(empty, "")

    def test_serve_refuses_to_start_when_token_is_missing_or_empty(self):
        empty = _shell_expansion_of_unset_token()
        cases = {
            "documented-all-interfaces": ["--host", "0.0.0.0", "--port", "8787", "--token", empty],
            "omitted-flag-all-interfaces": ["--host", "0.0.0.0", "--port", "8787"],
            "empty-env-default-loopback": ["--port", "8787"],
            "ipv6-all-interfaces": ["--host", "::", "--port", "8787", "--token", empty],
        }
        for name, args in cases.items():
            with self.subTest(name=name):
                # A fresh store for each case so an earlier refusal cannot hide a write.
                case_root = self.root / name
                self.raw_dir = case_root / "raw"
                self.curated_dir = case_root / "curated"
                before = _snapshot(case_root)
                started: list = []
                token_env = "" if name == "empty-env-default-loopback" else None
                try:
                    self._run_serve(args, token_env=token_env, started=started)
                except SystemExit as exc:
                    self.assertNotIn(exc.code, (0, None), exc)
                    message = str(exc)
                    self.assertNotIn("Datalake storage", message)
                    self.assertNotIn("MoErMedia", message)
                else:
                    self.fail(f"serve started without a token and reached Flask.run: {started}")
                self.assertEqual(started, [], "serve must exit before Flask.run")
                self.assertEqual(_snapshot(case_root), before)

    def test_serve_with_placeholder_token_starts_and_hides_store_paths(self):
        before = _snapshot(self.root)
        started: list = []
        self._run_serve(
            ["--host", "0.0.0.0", "--port", "8787", "--token", PLACEHOLDER_TOKEN],
            token_env=None,
            started=started,
        )
        self.assertEqual(len(started), 1)
        self.assertEqual(started[0][0], "0.0.0.0")
        app = started[0][2]
        server = _BoundServer(app)
        try:
            with _catch_store_mutations(self.root) as events:
                status, body = server.post({"records": [_record(111, "original")], "workouts": [_workout("original")]})
            self.assertEqual(events, [], body)
            self.assertEqual(_snapshot(self.root), before)
            self.assertEqual(status, 401, body)

            status, body = server.post(
                {"records": [_record(111, "original")], "workouts": [_workout("original")]},
                headers={"Authorization": f"Bearer {PLACEHOLDER_TOKEN}"},
            )
        finally:
            server.close()

        self.assertEqual(status, 201, body)
        _assert_no_store_paths(self, body, self.root)
        self.assertTrue((self.curated_dir / "health_records.parquet").exists())
        self.assertTrue((self.curated_dir / "health_workouts.parquet").exists())

    def test_empty_or_missing_token_rejects_every_ingest_shape_without_writing(self):
        empty = _shell_expansion_of_unset_token()
        shapes = {
            "records-and-workouts": {
                "records": [_record(111, "inserted")],
                "workouts": [_workout("inserted")],
            },
            "list-of-records": [_record(222, "inserted")],
            "nested-data": {
                "data": {
                    "records": [_record(333, "inserted")],
                    "workouts": [_workout("inserted")],
                }
            },
            "samples": {
                "samples": [_record(444, "inserted")],
                "workouts": [_workout("inserted")],
            },
            "workouts-only": {"workouts": [_workout("inserted")]},
        }
        header_cases = {
            "no-header": None,
            "wrong-bearer": {"Authorization": f"Bearer {PLACEHOLDER_TOKEN}"},
            "empty-bearer": {"Authorization": "Bearer "},
        }
        for token_name, token in (("empty-string", empty), ("omitted", None)):
            ingestor = health_auto_export.HealthAutoExportIngestor(
                raw_dir=self.root / token_name / "raw",
                curated_dir=self.root / token_name / "curated",
            )
            app = health_auto_export.create_app(ingestor, token=token)
            server = _BoundServer(app)
            try:
                for shape_name, payload in shapes.items():
                    for header_name, headers in header_cases.items():
                        with self.subTest(token=token_name, shape=shape_name, auth=header_name):
                            store = self.root / token_name
                            before = _snapshot(store)
                            with _catch_store_mutations(store) as events:
                                status, body = server.post(payload, headers=headers)
                            self.assertEqual(
                                events,
                                [],
                                f"status={status} body={body[:500]!r} mutations={events}",
                            )
                            self.assertEqual(_snapshot(store), before)
                            self.assertEqual(status, 401, body)
                            _assert_no_store_paths(self, body, store)
            finally:
                server.close()

    def test_later_unauthenticated_post_does_not_overwrite_deduped_rows(self):
        empty = _shell_expansion_of_unset_token()
        ingestor = self._ingestor()
        ingestor.ingest_payload(
            {"records": [_record(111, "original", "1")], "workouts": [_workout("original", "min")]}
        )
        before = _snapshot(self.root)
        app = health_auto_export.create_app(ingestor, token=empty)
        server = _BoundServer(app)
        try:
            with _catch_store_mutations(self.root) as events:
                status, body = server.post(
                    {
                        "records": [_record(111, "replaced", "2")],
                        "workouts": [_workout("replaced", "hours")],
                    }
                )
        finally:
            server.close()

        self.assertEqual(events, [], f"status={status} body={body[:500]!r} mutations={events}")
        self.assertEqual(_snapshot(self.root), before)
        self.assertEqual(status, 401, body)

        con = duckdb.connect(":memory:")
        record = con.execute(
            """
            SELECT sourceVersion, metadata_json
            FROM read_parquet(?)
            WHERE type = ?
            """,
            [str(self.curated_dir / "health_records.parquet"), RECORD_TYPE],
        ).fetchone()
        workout = con.execute(
            """
            SELECT durationUnit, metadata_json
            FROM read_parquet(?)
            WHERE workoutActivityType = ?
            """,
            [str(self.curated_dir / "health_workouts.parquet"), WORKOUT_TYPE],
        ).fetchone()
        con.close()
        self.assertEqual(record, ("1", '{"note": "original"}'))
        self.assertEqual(workout, ("min", '{"note": "original"}'))


if __name__ == "__main__":
    unittest.main()
