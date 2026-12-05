"""Security spec for the Health Auto Export serve credential.

These tests fail while `serve` accepts the bearer token on its command line
and the setup guide publishes that invocation. They pass once the token is
taken only from the environment, the documented server stays on loopback, and
a process listing is not enough to merge records or workouts.
"""

from __future__ import annotations

import json
import os
import plistlib
import re
import socket
import stat
import subprocess
import tempfile
import textwrap
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import duckdb

TOOL_DIR = Path(__file__).resolve().parents[1]
import sys

sys.path.insert(0, str(TOOL_DIR))
sys.path.insert(0, str(TOOL_DIR.parent / "datalake-paths"))

import health_auto_export  # noqa: E402

# Obvious placeholder. Not a credential from any real deployment.
PLACEHOLDER_BEARER = "placeholder-token"
VOLUME_UUID = "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"
ORIGINAL_RECORD_METADATA = {"label": "original-record"}
REPLACED_RECORD_METADATA = {"label": "replaced-record"}
INJECTED_RECORD_TYPE = "HKQuantityTypeIdentifierBodyMass"
ORIGINAL_WORKOUT_METADATA = {"label": "original-workout"}
REPLACED_WORKOUT_METADATA = {"label": "replaced-workout"}
INJECTED_WORKOUT_TYPE = "HKWorkoutActivityTypeRunning"
RECORD_TYPE = "HKQuantityTypeIdentifierStepCount"
WORKOUT_TYPE = "HKWorkoutActivityTypeWalking"


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _documented_serve_command() -> str:
    readme = (TOOL_DIR / "README.md").read_text(encoding="utf-8")
    for block in re.findall(r"```bash\n(.*?)```", readme, re.DOTALL):
        if "health_auto_export.py serve" in block:
            return block.strip()
    raise AssertionError("README has no Health Auto Export serve command")


def _metadata_json(metadata: dict[str, str]) -> str:
    return json.dumps(metadata, ensure_ascii=True, sort_keys=True)


class _VerifiedDatalake:
    """A tmpfs volume that satisfies datalake_paths.require_root.

    ``diskutil`` is not available on Linux. The stand-in implements only the
    call in datalake_paths.volume_uuid: ``diskutil info -plist <mount>`` must
    print a plist whose VolumeUUID matches the identity file. It does not
    parse or store health payloads.
    """

    def __init__(self) -> None:
        self._scratch = tempfile.TemporaryDirectory(prefix="health-datalake-")
        scratch = Path(self._scratch.name)
        # Other local accounts must be able to traverse this path to post.
        scratch.chmod(0o755)
        self.mount = scratch / "volume"
        self.mount.mkdir()
        subprocess.run(
            ["sudo", "-n", "mount", "-t", "tmpfs", "tmpfs", str(self.mount)],
            check=True,
        )
        subprocess.run(
            ["sudo", "-n", "chown", f"{os.getuid()}:{os.getgid()}", str(self.mount)],
            check=True,
        )
        self.root = self.mount
        (self.root / ".volume-identity.json").write_text(
            json.dumps(
                {"canonical_root": str(self.root), "volume_uuid": VOLUME_UUID},
            ),
            encoding="utf-8",
        )
        self.raw_dir = self.root / "raw" / "apple-health" / "auto-export"
        self.curated_dir = self.root / "curated" / "apple-health"
        self.raw_dir.mkdir(parents=True)
        self.curated_dir.mkdir(parents=True)
        self.bin_dir = scratch / "bin"
        self.bin_dir.mkdir()
        diskutil = self.bin_dir / "diskutil"
        diskutil.write_text(
            textwrap.dedent(
                f"""\
                #!/usr/bin/env python3
                import plistlib
                import sys

                plistlib.dump({{"VolumeUUID": "{VOLUME_UUID}"}}, sys.stdout.buffer)
                """
            ),
            encoding="utf-8",
        )
        diskutil.chmod(0o755)
        probe = subprocess.run(
            [str(diskutil), "info", "-plist", str(self.mount)],
            check=True,
            capture_output=True,
        )
        reported = plistlib.loads(probe.stdout).get("VolumeUUID")
        if reported != VOLUME_UUID:
            raise RuntimeError("diskutil stand-in did not report the volume UUID")

    def close(self) -> None:
        subprocess.run(
            ["sudo", "-n", "umount", str(self.mount)],
            check=False,
        )
        self._scratch.cleanup()


class _Server:
    def __init__(self, proc: subprocess.Popen[bytes], port: int, log_path: Path) -> None:
        self.proc = proc
        self.port = port
        self.log_path = log_path

    def log_text(self) -> str:
        return self.log_path.read_text(encoding="utf-8", errors="replace")

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


def _base_env(lake: _VerifiedDatalake) -> dict[str, str]:
    env = os.environ.copy()
    env.pop("HEALTH_AUTO_EXPORT_TOKEN", None)
    env["DATALAKE_ROOT"] = str(lake.root)
    env["PATH"] = str(lake.bin_dir) + os.pathsep + env.get("PATH", "")
    env["PYTHONPATH"] = os.pathsep.join(
        [
            str(TOOL_DIR),
            str(TOOL_DIR.parent / "datalake-paths"),
            env.get("PYTHONPATH", ""),
        ]
    )
    env.pop("FLASK_RUN_FROM_CLI", None)
    env.pop("FLASK_DEBUG", None)
    return env


def _start_server(
    lake: _VerifiedDatalake,
    argv: list[str],
    env: dict[str, str],
) -> _Server:
    log_handle = tempfile.NamedTemporaryFile(prefix="health-serve-", suffix=".log", delete=False)
    log_path = Path(log_handle.name)
    proc = subprocess.Popen(
        argv,
        cwd=TOOL_DIR,
        env=env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    log_handle.close()
    return _Server(proc, _port_from_argv(argv), log_path)


def _port_from_argv(argv: list[str]) -> int:
    if "--port" in argv:
        return int(argv[argv.index("--port") + 1])
    return 8787


def _wait_until_listening(server: _Server, timeout: float = 15) -> bool:
    deadline = time.time() + timeout
    url = f"http://127.0.0.1:{server.port}/health"
    while time.time() < deadline:
        if server.proc.poll() is not None:
            return False
        try:
            with urllib.request.urlopen(url, timeout=0.5) as response:
                if response.status == 200:
                    return True
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            time.sleep(0.05)
    return False


def _listening_ips(pid: int) -> set[str]:
    tcp = Path(f"/proc/{pid}/net/tcp")
    if not tcp.exists():
        return set()
    addresses: set[str] = set()
    for line in tcp.read_text(encoding="utf-8").splitlines()[1:]:
        columns = line.split()
        local, state = columns[1], columns[3]
        if state != "0A":  # TCP_LISTEN
            continue
        ip_hex, _port_hex = local.split(":")
        addresses.add(ip_hex)
    return addresses


def _seed(lake: _VerifiedDatalake) -> None:
    ingestor = health_auto_export.HealthAutoExportIngestor(
        raw_dir=lake.raw_dir,
        curated_dir=lake.curated_dir,
    )
    ingestor.ingest_payload(
        {
            "records": [
                {
                    "type": RECORD_TYPE,
                    "sourceName": "Example Phone",
                    "unit": "count",
                    "value": 100,
                    "startDate": "2020-01-01T00:00:00Z",
                    "endDate": "2020-01-01T00:15:00Z",
                    "metadata": ORIGINAL_RECORD_METADATA,
                }
            ],
            "workouts": [
                {
                    "workoutActivityType": WORKOUT_TYPE,
                    "sourceName": "Example Watch",
                    "duration": 30,
                    "durationUnit": "min",
                    "totalDistance": 2,
                    "totalDistanceUnit": "km",
                    "totalEnergyBurned": 100,
                    "totalEnergyBurnedUnit": "kcal",
                    "startDate": "2020-01-01T01:00:00Z",
                    "endDate": "2020-01-01T01:30:00Z",
                    "metadata": ORIGINAL_WORKOUT_METADATA,
                }
            ],
        }
    )


def _raw_json_count(lake: _VerifiedDatalake) -> int:
    return len(list(lake.raw_dir.rglob("*.json")))


def _stored_metadata(lake: _VerifiedDatalake) -> tuple[str | None, int, str | None, int]:
    records = lake.curated_dir / "health_records.parquet"
    workouts = lake.curated_dir / "health_workouts.parquet"
    with duckdb.connect(":memory:") as con:
        record_meta = con.execute(
            "SELECT metadata_json FROM read_parquet(?) WHERE type = ?",
            [str(records), RECORD_TYPE],
        ).fetchone()
        injected_records = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE type = ?",
            [str(records), INJECTED_RECORD_TYPE],
        ).fetchone()
        workout_meta = con.execute(
            "SELECT metadata_json FROM read_parquet(?) WHERE workoutActivityType = ?",
            [str(workouts), WORKOUT_TYPE],
        ).fetchone()
        injected_workouts = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE workoutActivityType = ?",
            [str(workouts), INJECTED_WORKOUT_TYPE],
        ).fetchone()
    return (
        None if record_meta is None else record_meta[0],
        0 if injected_records is None else injected_records[0],
        None if workout_meta is None else workout_meta[0],
        0 if injected_workouts is None else injected_workouts[0],
    )


def _attack_body() -> bytes:
    return json.dumps(
        {
            "records": [
                {
                    "type": RECORD_TYPE,
                    "sourceName": "Example Phone",
                    "unit": "count",
                    "value": 100,
                    "startDate": "2020-01-01T00:00:00Z",
                    "endDate": "2020-01-01T00:15:00Z",
                    "metadata": REPLACED_RECORD_METADATA,
                },
                {
                    "type": INJECTED_RECORD_TYPE,
                    "sourceName": "Example Scale",
                    "unit": "kg",
                    "value": 50,
                    "startDate": "2020-01-02T00:00:00Z",
                    "endDate": "2020-01-02T00:00:00Z",
                    "metadata": {"label": "injected-record"},
                },
            ],
            "workouts": [
                {
                    "workoutActivityType": WORKOUT_TYPE,
                    "sourceName": "Example Watch",
                    "duration": 30,
                    "durationUnit": "min",
                    "totalDistance": 2,
                    "totalDistanceUnit": "km",
                    "totalEnergyBurned": 100,
                    "totalEnergyBurnedUnit": "kcal",
                    "startDate": "2020-01-01T01:00:00Z",
                    "endDate": "2020-01-01T01:30:00Z",
                    "metadata": REPLACED_WORKOUT_METADATA,
                },
                {
                    "workoutActivityType": INJECTED_WORKOUT_TYPE,
                    "sourceName": "Example Watch",
                    "duration": 10,
                    "durationUnit": "min",
                    "totalDistance": 1,
                    "totalDistanceUnit": "km",
                    "totalEnergyBurned": 40,
                    "totalEnergyBurnedUnit": "kcal",
                    "startDate": "2020-01-03T00:00:00Z",
                    "endDate": "2020-01-03T00:10:00Z",
                    "metadata": {"label": "injected-workout"},
                },
            ],
        }
    ).encode("utf-8")


def _other_account_posts_from_process_list(pid: int, port: int, body_path: Path) -> tuple[int, bool]:
    """Run as nobody: read the server command line and post what it reveals.

    The script prints only the HTTP status and whether a --token argument was
    present. It does not print the argument value.
    """
    script = textwrap.dedent(
        """\
        import pathlib
        import sys
        import urllib.error
        import urllib.request

        pid, url, body_path = sys.argv[1:]
        parts = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\\0")
        token = None
        for index, part in enumerate(parts):
            if part == b"--token" and index + 1 < len(parts) and parts[index + 1]:
                token = parts[index + 1].decode()
                break
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        request = urllib.request.Request(
            url,
            data=pathlib.Path(body_path).read_bytes(),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                status = response.status
                response.read()
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.read()
        sys.stdout.write(f"{status} {int(token is not None)}\\n")
        """
    )
    script_path = body_path.with_name("post_from_process_list.py")
    script_path.write_text(script, encoding="utf-8")
    script_path.chmod(script_path.stat().st_mode | stat.S_IROTH | stat.S_IXOTH)
    body_path.chmod(body_path.stat().st_mode | stat.S_IROTH)
    completed = subprocess.run(
        [
            "sudo",
            "-n",
            "-u",
            "nobody",
            sys.executable,
            str(script_path),
            str(pid),
            f"http://127.0.0.1:{port}/v1/health/auto-export",
            str(body_path),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise AssertionError(
            "other local account could not read the process list and post\n"
            f"stdout={completed.stdout}\nstderr={completed.stderr}"
        )
    status_text, found_text = completed.stdout.strip().split()
    return int(status_text), found_text == "1"


def _outcome(lake: _VerifiedDatalake) -> tuple[str | None, int, str | None, int, int]:
    record_meta, injected_records, workout_meta, injected_workouts = _stored_metadata(lake)
    return (
        record_meta,
        injected_records,
        workout_meta,
        injected_workouts,
        _raw_json_count(lake),
    )


class CliBearerDisclosureTests(unittest.TestCase):
    lake: _VerifiedDatalake

    @classmethod
    def setUpClass(cls) -> None:
        cls.lake = _VerifiedDatalake()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.lake.close()

    def setUp(self) -> None:
        for path in (self.lake.raw_dir, self.lake.curated_dir):
            for child in path.rglob("*"):
                if child.is_file():
                    child.unlink()
        _seed(self.lake)
        self.baseline_raw_count = _raw_json_count(self.lake)
        self.server: _Server | None = None

    def tearDown(self) -> None:
        if self.server is not None:
            self.server.stop()

    def _unchanged_outcome(self) -> tuple[str, int, str, int, int]:
        return (
            _metadata_json(ORIGINAL_RECORD_METADATA),
            0,
            _metadata_json(ORIGINAL_WORKOUT_METADATA),
            0,
            self.baseline_raw_count,
        )

    def test_documented_setup_does_not_let_another_account_merge_health_data(self) -> None:
        command = _documented_serve_command()
        port = _free_port()
        command = re.sub(r"--port\s+\d+", f"--port {port}", command, count=1)
        if not command.startswith("python3 "):
            self.fail(f"documented serve command does not start with python3: {command}")
        env = _base_env(self.lake)
        env["HEALTH_AUTO_EXPORT_TOKEN"] = PLACEHOLDER_BEARER
        script = "\n".join(
            [
                "set -e",
                f"cd {TOOL_DIR}",
                "exec " + command,
            ]
        )
        log_handle = tempfile.NamedTemporaryFile(prefix="health-serve-", suffix=".log", delete=False)
        log_path = Path(log_handle.name)
        proc = subprocess.Popen(
            ["bash", "-c", script],
            cwd=TOOL_DIR,
            env=env,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        log_handle.close()
        self.server = _Server(proc, port, log_path)
        listening = _wait_until_listening(self.server)
        self.assertTrue(
            listening,
            "documented serve command exited before listening:\n" + self.server.log_text(),
        )
        cmdline_mode = stat.S_IMODE(os.stat(f"/proc/{proc.pid}/cmdline").st_mode)
        self.assertTrue(
            cmdline_mode & stat.S_IROTH,
            "server command line is not readable by other accounts",
        )
        body_path = self.lake.root / "attack.json"
        body_path.write_bytes(_attack_body())
        status, token_was_visible = _other_account_posts_from_process_list(
            proc.pid, port, body_path
        )
        self.assertEqual(
            (token_was_visible, status, _outcome(self.lake), "00000000" in _listening_ips(proc.pid)),
            (False, 401, self._unchanged_outcome(), False),
        )
        self.assertNotIn("--token", command)
        self.assertNotIn("0.0.0.0", command)
        self.assertIn("HEALTH_AUTO_EXPORT_TOKEN", command)

    def test_token_flag_cannot_authorize_record_or_workout_merges(self) -> None:
        port = _free_port()
        env = _base_env(self.lake)
        argv = [
            sys.executable,
            str(TOOL_DIR / "health_auto_export.py"),
            "serve",
            "--host",
            "0.0.0.0",
            "--port",
            str(port),
            "--token",
            PLACEHOLDER_BEARER,
            "--raw-dir",
            str(self.lake.raw_dir),
            "--curated-dir",
            str(self.lake.curated_dir),
        ]
        self.server = _start_server(self.lake, argv, env)
        if not _wait_until_listening(self.server):
            log = self.server.log_text()
            self.assertIn("unrecognized arguments", log)
            self.assertIn("--token", log)
            self.assertNotIn("Datalake storage", log)
            self.assertEqual(_outcome(self.lake), self._unchanged_outcome())
            return

        body_path = self.lake.root / "attack.json"
        body_path.write_bytes(_attack_body())
        status, token_was_visible = _other_account_posts_from_process_list(
            self.server.proc.pid, port, body_path
        )
        self.assertEqual(
            (
                token_was_visible,
                status,
                _outcome(self.lake),
                "00000000" in _listening_ips(self.server.proc.pid),
            ),
            (False, 401, self._unchanged_outcome(), False),
        )

    def test_missing_bearer_does_not_merge(self) -> None:
        port = _free_port()
        env = _base_env(self.lake)
        argv = [
            sys.executable,
            str(TOOL_DIR / "health_auto_export.py"),
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--raw-dir",
            str(self.lake.raw_dir),
            "--curated-dir",
            str(self.lake.curated_dir),
        ]
        self.server = _start_server(self.lake, argv, env)
        if not _wait_until_listening(self.server):
            self.assertNotIn("Datalake storage", self.server.log_text())
            self.assertEqual(_outcome(self.lake), self._unchanged_outcome())
        else:
            body_path = self.lake.root / "attack.json"
            body_path.write_bytes(_attack_body())
            status, token_was_visible = _other_account_posts_from_process_list(
                self.server.proc.pid, port, body_path
            )
            self.assertEqual(
                (token_was_visible, status, _outcome(self.lake)),
                (False, 401, self._unchanged_outcome()),
            )

    def test_environment_bearer_authorizes_owner_and_is_hidden_from_other_accounts(self) -> None:
        port = _free_port()
        env = _base_env(self.lake)
        env["HEALTH_AUTO_EXPORT_TOKEN"] = PLACEHOLDER_BEARER
        argv = [
            sys.executable,
            str(TOOL_DIR / "health_auto_export.py"),
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--raw-dir",
            str(self.lake.raw_dir),
            "--curated-dir",
            str(self.lake.curated_dir),
        ]
        self.server = _start_server(self.lake, argv, env)
        self.assertTrue(
            _wait_until_listening(self.server),
            "serve with an environment bearer exited:\n" + self.server.log_text(),
        )
        cmdline = Path(f"/proc/{self.server.proc.pid}/cmdline").read_bytes()
        self.assertNotIn(PLACEHOLDER_BEARER.encode(), cmdline)
        environ_read = subprocess.run(
            ["sudo", "-n", "-u", "nobody", "cat", f"/proc/{self.server.proc.pid}/environ"],
            check=False,
            capture_output=True,
        )
        self.assertNotEqual(environ_read.returncode, 0)
        self.assertNotIn(PLACEHOLDER_BEARER.encode(), environ_read.stdout)

        denied = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/health/auto-export",
            data=_attack_body(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(denied, timeout=10).close()
        self.assertEqual(caught.exception.code, 401)
        caught.exception.close()
        self.assertEqual(_outcome(self.lake), self._unchanged_outcome())

        allowed = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/health/auto-export",
            data=_attack_body(),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {PLACEHOLDER_BEARER}",
            },
            method="POST",
        )
        with urllib.request.urlopen(allowed, timeout=10) as response:
            self.assertEqual(response.status, 201)
        record_meta, injected_records, workout_meta, injected_workouts, raw_count = _outcome(
            self.lake
        )
        self.assertEqual(record_meta, _metadata_json(REPLACED_RECORD_METADATA))
        self.assertEqual(injected_records, 1)
        self.assertEqual(workout_meta, _metadata_json(REPLACED_WORKOUT_METADATA))
        self.assertEqual(injected_workouts, 1)
        self.assertGreater(raw_count, self.baseline_raw_count)


if __name__ == "__main__":
    unittest.main()
