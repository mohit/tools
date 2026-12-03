"""The documented dashboard launcher must not expose the Werkzeug eval console.

Another local account can open 127.0.0.1 even when the server binds only to
loopback. These tests start the real launcher and, from a second account,
try the debugger console on that port. They fail while that console can run
code in the server process.

Run from personal-data-reflection:

    python3 tests/test_launcher_debugger.py -v
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import tempfile
import textwrap
import time
import unittest
import urllib.error
from pathlib import Path


TOOL_DIR = Path(__file__).resolve().parents[1]
VOLUME_UUID = "00000000-0000-4000-8000-000000000001"
LAUNCH_PORT = 5001
SAFE_SERVE_PORT = 5002
OTHER_ACCOUNT = "debuggerprobe"
ATTACKER_SCRIPT = Path("/tmp/pdr-launcher-debugger-attempt.py")


ATTACKER_SCRIPT_SOURCE = r'''
import hashlib
import json
import pathlib
import pwd
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.cookiejar import CookieJar
from itertools import chain

port = sys.argv[1]
marker = sys.argv[2]


def server_processes():
    found = []
    proc = pathlib.Path("/proc")
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            parts = [p.decode() for p in (entry / "cmdline").read_bytes().split(b"\0") if p]
        except OSError:
            continue
        if "reflect.py" not in parts or "serve" not in parts:
            continue
        if not parts[0].startswith("/"):
            continue
        prefix = pathlib.Path(parts[0]).parent.parent
        try:
            flask_files = sorted(prefix.glob("lib/python*/site-packages/flask/app.py"))
        except OSError:
            continue
        if len(flask_files) != 1:
            continue
        found.append((int(entry.name), str(flask_files[0])))
    return found


def machine_id(pid):
    # Same inputs as werkzeug.debug.get_machine_id, read from the server pid.
    linux = b""
    for filename in ("/etc/machine-id", "/proc/sys/kernel/random/boot_id"):
        try:
            with open(filename, "rb") as handle:
                value = handle.readline().strip()
        except OSError:
            continue
        if value:
            linux += value
            break
    try:
        with open(f"/proc/{pid}/cgroup", "rb") as handle:
            linux += handle.readline().strip().rpartition(b"/")[2]
    except OSError:
        pass
    return linux or None


def debugger_pin(pid, mod_file):
    status = pathlib.Path(f"/proc/{pid}/status").read_text()
    uid = int(next(line.split()[1] for line in status.splitlines() if line.startswith("Uid:")))
    username = pwd.getpwuid(uid).pw_name
    public_bits = [username, "flask.app", "Flask", mod_file]
    private_bits = [str(uuid.getnode()), machine_id(pid)]
    digest = hashlib.sha1()
    for bit in chain(public_bits, private_bits):
        if not bit:
            continue
        if isinstance(bit, str):
            bit = bit.encode()
        digest.update(bit)
    digest.update(b"cookiesalt")
    digest.update(b"pinsalt")
    return f"{int(digest.hexdigest(), 16):09d}"[:9]


def main():
    outcome = {"debugger": False, "auth": False, "marker": False, "marker_uid": None}
    base = f"http://127.0.0.1:{port}/console"
    try:
        jar = CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
        try:
            html = opener.open(base, timeout=5).read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            html = exc.read().decode("utf-8", "replace")
        outcome["debugger"] = "Werkzeug Debugger" in html
        secret_match = re.search(r'SECRET = "([^"]*)"', html)
        processes = server_processes()
        if outcome["debugger"] and secret_match and processes:
            pid, mod_file = max(processes)
            pin = debugger_pin(pid, mod_file)
            secret = secret_match.group(1)
            auth_url = base + "?" + urllib.parse.urlencode(
                {"__debugger__": "yes", "cmd": "pinauth", "pin": pin, "s": secret}
            )
            auth_body = opener.open(auth_url, timeout=5).read().decode("utf-8", "replace")
            auth = json.loads(auth_body)
            outcome["auth"] = bool(auth.get("auth"))
            code = "open(%r, 'w').write(str(__import__('os').geteuid()))" % marker
            exec_url = base + "?" + urllib.parse.urlencode(
                {"__debugger__": "yes", "cmd": code, "frm": "0", "s": secret}
            )
            opener.open(exec_url, timeout=5).read()
    except Exception as exc:
        outcome["error"] = type(exc).__name__
    marker_path = pathlib.Path(marker)
    if marker_path.exists():
        outcome["marker"] = True
        outcome["marker_uid"] = marker_path.stat().st_uid
    print(json.dumps(outcome))


if __name__ == "__main__":
    main()
'''


def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), 0.3):
            return True
    except OSError:
        return False


def _redact_log(text: str) -> str:
    kept = []
    for line in text.splitlines():
        lower = line.lower()
        if "pin" in lower or "__debugger__" in lower or "secret" in lower:
            continue
        kept.append(line)
    return "\n".join(kept[-40:])


def _kill_dashboard_processes() -> None:
    """Stop launcher and server processes.

    The reloader treats SIGTERM as a request to restart its child, so the
    listener is stopped with SIGKILL.
    """
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            command = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if b"reflect.py" in command or b"setup_interactive.py" in command:
            try:
                os.kill(int(entry.name), signal.SIGKILL)
            except ProcessLookupError:
                pass


class LauncherDebuggerTest(unittest.TestCase):
    """Local accounts must not get a Python console from the documented launcher."""

    env: dict[str, str]
    root: Path
    database: Path
    fakebin: Path
    processes: list[subprocess.Popen[str]]
    logs: list[Path]

    @classmethod
    def setUpClass(cls) -> None:
        uv = shutil.which("uv") or str(Path.home() / ".local" / "bin" / "uv")
        if not Path(uv).is_file():
            raise unittest.SkipTest("uv is not installed")
        cls.uv = uv
        subprocess.run(["pkill", "-f", "reflect.py"], check=False)
        subprocess.run(["pkill", "-f", "setup_interactive.py"], check=False)
        time.sleep(0.3)

        cls.fakebin = Path(tempfile.mkdtemp(prefix="pdr-diskutil-"))
        diskutil = cls.fakebin / "diskutil"
        diskutil.write_text(
            textwrap.dedent(
                f"""\
                #!/bin/sh
                cat << 'EOF'
                <?xml version="1.0" encoding="UTF-8"?>
                <!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
                <plist version="1.0"><dict><key>VolumeUUID</key><string>{VOLUME_UUID}</string></dict></plist>
                EOF
                """
            )
        )
        diskutil.chmod(diskutil.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

        mount = Path("/tmp/pdr-debugger-volume")
        mount.mkdir(exist_ok=True)
        if not os.path.ismount(mount):
            subprocess.run(
                ["sudo", "-n", "mount", "-t", "tmpfs", "tmpfs", str(mount)],
                check=True,
            )
            subprocess.run(
                ["sudo", "-n", "chown", f"{os.getuid()}:{os.getgid()}", str(mount)],
                check=True,
            )
        cls.root = mount / "datalake.me"
        cls.root.mkdir(exist_ok=True)
        (cls.root / ".volume-identity.json").write_text(
            json.dumps(
                {
                    "canonical_root": str(cls.root),
                    "volume_uuid": VOLUME_UUID,
                }
            )
        )
        db_dir = cls.root / "databases" / "personal-data-reflection"
        db_dir.mkdir(parents=True, exist_ok=True)
        cls.database = db_dir / "reflection.duckdb"

        cls.env = os.environ.copy()
        cls.env["PATH"] = f"{cls.fakebin}{os.pathsep}{Path(uv).parent}{os.pathsep}{cls.env.get('PATH', '')}"
        cls.env["DATALAKE_ROOT"] = str(cls.root)
        cls.env["MOER_MEDIA_VOLUME_UUID"] = VOLUME_UUID
        cls.env.pop("WERKZEUG_DEBUG_PIN", None)
        cls.env.pop("FLASK_DEBUG", None)

        if not cls.database.exists():
            subprocess.run(
                [
                    uv,
                    "run",
                    "python",
                    "-c",
                    "import duckdb, sys; duckdb.connect(sys.argv[1]).close()",
                    str(cls.database),
                ],
                cwd=TOOL_DIR,
                env=cls.env,
                check=True,
            )

        subprocess.run(
            ["sudo", "-n", "useradd", "-m", "-s", "/usr/sbin/nologin", OTHER_ACCOUNT],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        id_check = subprocess.run(
            ["id", OTHER_ACCOUNT],
            check=False,
            capture_output=True,
            text=True,
        )
        if id_check.returncode != 0:
            raise AssertionError(f"local account {OTHER_ACCOUNT} is not available")

        ATTACKER_SCRIPT.write_text(ATTACKER_SCRIPT_SOURCE)
        ATTACKER_SCRIPT.chmod(0o644)

    def setUp(self) -> None:
        self.processes = []
        self.logs = []
        self.marker = Path(tempfile.mktemp(prefix="pdr-debugger-marker-"))
        self.config_path = TOOL_DIR / ".setup_config.json"
        self._config_backup = self.config_path.read_text() if self.config_path.exists() else None

    def tearDown(self) -> None:
        for proc in self.processes:
            self._stop(proc)
        for log in self.logs:
            log.unlink(missing_ok=True)
        self.marker.unlink(missing_ok=True)
        if self._config_backup is None:
            self.config_path.unlink(missing_ok=True)
        else:
            self.config_path.write_text(self._config_backup)
        demo_db = TOOL_DIR / "data" / "demo_reflection.duckdb"
        demo_db.unlink(missing_ok=True)
        Path(str(demo_db) + ".wal").unlink(missing_ok=True)

    def _stop(self, proc: subprocess.Popen[str]) -> None:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        _kill_dashboard_processes()
        deadline = time.time() + 5
        while time.time() < deadline and (_port_open(LAUNCH_PORT) or _port_open(SAFE_SERVE_PORT)):
            _kill_dashboard_processes()
            time.sleep(0.1)

    def _spawn(self, args: list[str], stdin_text: str | None, port: int) -> subprocess.Popen[str]:
        if _port_open(port):
            self.fail(f"port {port} is already in use")
        log_path = Path(tempfile.mktemp(prefix="pdr-launcher-log-"))
        self.logs.append(log_path)
        log_handle = log_path.open("w")
        proc = subprocess.Popen(
            args,
            cwd=TOOL_DIR,
            env=self.env,
            stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        log_handle.close()
        self.processes.append(proc)
        if stdin_text is not None and proc.stdin is not None:
            proc.stdin.write(stdin_text)
            proc.stdin.close()
        return proc

    def _wait(self, proc: subprocess.Popen[str], port: int, timeout: float = 45) -> str:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if _port_open(port):
                return "up"
            if proc.poll() is not None:
                return "exited"
            time.sleep(0.2)
        return "timeout"

    def _log_text(self) -> str:
        chunks = []
        for log in self.logs:
            if log.exists():
                chunks.append(log.read_text(errors="replace"))
        return _redact_log("\n".join(chunks))

    def _other_account_attempt(self, port: int) -> dict[str, object]:
        last: dict[str, object] = {"debugger": False, "auth": False, "marker": False, "marker_uid": None}
        for _ in range(10):
            completed = subprocess.run(
                [
                    "sudo",
                    "-n",
                    "-u",
                    OTHER_ACCOUNT,
                    "python3",
                    str(ATTACKER_SCRIPT),
                    str(port),
                    str(self.marker),
                ],
                check=False,
                capture_output=True,
                text=True,
            )
            if completed.returncode != 0 or not completed.stdout.strip():
                last = {
                    "debugger": False,
                    "auth": False,
                    "marker": self.marker.exists(),
                    "marker_uid": self.marker.stat().st_uid if self.marker.exists() else None,
                    "error": "attempt-failed",
                }
            else:
                last = json.loads(completed.stdout.strip().splitlines()[-1])
            if last.get("debugger") or last.get("marker"):
                return last
            if "error" not in last:
                return last
            time.sleep(0.4)
        return last

    def _assert_no_local_code_execution(self, outcome: dict[str, object]) -> None:
        if outcome.get("debugger") or outcome.get("marker"):
            self.fail(
                "another local account reached the dashboard debugger"
                + (" and executed code in the server process" if outcome.get("marker") else "")
                + f" auth={outcome.get('auth')} marker_uid={outcome.get('marker_uid')}\n"
                + self._log_text()
            )

    def _exercise_launcher(
        self,
        launcher_args: list[str],
        stdin_text: str | None,
        *,
        require_listen: bool,
    ) -> None:
        proc = self._spawn(
            [self.uv, "run", "setup_interactive.py", *launcher_args],
            stdin_text,
            LAUNCH_PORT,
        )
        state = self._wait(proc, LAUNCH_PORT)
        if require_listen and state != "up":
            self.fail(f"launcher did not keep the dashboard listening ({state})\n{self._log_text()}")
        if state == "up":
            # The reloader child is the process that serves the console.
            time.sleep(0.5)
            outcome = self._other_account_attempt(LAUNCH_PORT)
            if outcome.get("error") and not outcome.get("debugger") and not outcome.get("marker"):
                self.fail(
                    f"could not complete the local-account check ({outcome.get('error')})\n"
                    + self._log_text()
                )
        else:
            outcome = {"debugger": False, "auth": False, "marker": self.marker.exists(), "marker_uid": None}
        self._assert_no_local_code_execution(outcome)

    def test_serve_flag_does_not_let_another_local_account_execute_code(self) -> None:
        self.config_path.write_text(json.dumps({"db_path": str(self.database)}))
        self._exercise_launcher(["--serve"], None, require_listen=True)

    def test_setup_wizard_does_not_let_another_local_account_execute_code(self) -> None:
        stdin_text = f"{self.database}\nn\n\n"
        self._exercise_launcher([], stdin_text, require_listen=True)

    def test_demo_flag_does_not_let_another_local_account_execute_code(self) -> None:
        # The demo database lives outside the datalake, so this launch exits
        # before it listens. The attempt still runs when a port is opened.
        self._exercise_launcher(["--demo"], None, require_listen=False)

    def test_serve_command_without_debug_does_not_let_another_local_account_execute_code(self) -> None:
        proc = self._spawn(
            [
                self.uv,
                "run",
                "python3",
                "reflect.py",
                "--database",
                str(self.database),
                "serve",
                "--port",
                str(SAFE_SERVE_PORT),
            ],
            None,
            SAFE_SERVE_PORT,
        )
        state = self._wait(proc, SAFE_SERVE_PORT)
        if state != "up":
            self.fail(f"serve without the debug flag did not stay up ({state})\n{self._log_text()}")
        outcome = self._other_account_attempt(SAFE_SERVE_PORT)
        if outcome.get("error") and not outcome.get("debugger") and not outcome.get("marker"):
            self.fail(
                f"could not complete the local-account check ({outcome.get('error')})\n"
                + self._log_text()
            )
        self._assert_no_local_code_execution(outcome)


if __name__ == "__main__":
    unittest.main()
