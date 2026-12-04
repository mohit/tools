"""Credential file written by interactive Strava setup must be owner-only.

These tests drive setup_interactive.main through the prompt path that stores
the Strava client id, client secret, and refresh token. They fail while that
file is created with the process umask (world-readable when the umask is
0o022 or 0o000) or left group/world-readable when it already exists. They
pass once the file mode is 0o600 after every such write, including when the
file already existed.
"""

import importlib.util
import os
import stat
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

TOOL_DIR = Path(__file__).resolve().parents[1]

CLIENT_ID = "placeholder-client-id"
CLIENT_SECRET = "placeholder-client-secret"
REFRESH_TOKEN = "placeholder-refresh-token"
EXCHANGED_REFRESH = "placeholder-refresh-from-exchange"
AUTH_CODE = "placeholder-auth-code"
TOKEN_URL = "https://www.strava.com/oauth/token"


def load_setup():
    module_path = TOOL_DIR / "setup_interactive.py"
    spec = importlib.util.spec_from_file_location("setup_interactive_under_test", module_path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


setup = load_setup()


def make_other_traversable(directory: Path, stop_at: Path) -> None:
    """Let other accounts traverse `directory` down from `stop_at`.

    `stop_at` is the temp root. Ancestors above it are left alone; the caller
    checks that those ancestors are already traversable.
    """
    limit = stop_at.resolve()
    current = directory.resolve()
    while True:
        mode = stat.S_IMODE(current.stat().st_mode)
        if not mode & stat.S_IXOTH:
            current.chmod(mode | 0o755)
        if current == limit or current == current.parent:
            break
        current = current.parent


def other_account_read(path: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["sudo", "-n", "-u", "nobody", "cat", "--", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )


class _ExchangeResponse:
    status_code = 200
    text = ""

    def json(self):
        return {"refresh_token": EXCHANGED_REFRESH}


class StravaSetupEnvModeTests(unittest.TestCase):
    def setUp(self):
        self._saved_umask = os.umask(0o022)
        self._saved_file = setup.__file__
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name) / "tools"
        self.reflection = self.root / "personal-data-reflection"
        self.strava = self.root / "strava-data-puller"
        self.reflection.mkdir(parents=True)
        self.strava.mkdir()
        self.env_file = self.strava / ".env"
        temp_root = Path(self._tmp.name)
        parent_mode = stat.S_IMODE(temp_root.resolve().parent.stat().st_mode)
        if not parent_mode & stat.S_IXOTH:
            self.fail("temp directory parent is not traversable by other local accounts")
        make_other_traversable(self.strava, temp_root)
        setup.__file__ = str(self.reflection / "setup_interactive.py")

    def tearDown(self):
        setup.__file__ = self._saved_file
        os.umask(self._saved_umask)
        self._tmp.cleanup()

    def test_new_env_file_is_owner_only_under_permissive_umask(self):
        self._run(self._manual_answers(), umask=0o022)
        self._assert_owner_only(REFRESH_TOKEN)

    def test_new_env_file_is_owner_only_when_umask_allows_everyone(self):
        self._run(self._manual_answers(), umask=0o000)
        self._assert_owner_only(REFRESH_TOKEN)

    def test_existing_loose_env_file_is_tightened(self):
        self.env_file.write_text(
            "STRAVA_CLIENT_ID=old-id\nSTRAVA_CLIENT_SECRET=old-secret\nSTRAVA_REFRESH_TOKEN=old-token\n",
            encoding="utf-8",
        )
        self.env_file.chmod(0o644)
        # A private umask must not leave an existing loose credential file readable.
        self._run(self._manual_answers(), umask=0o077)
        self._assert_owner_only(REFRESH_TOKEN)
        self.assertNotIn("old-token", self.env_file.read_text(encoding="utf-8"))

    def test_existing_private_env_file_stays_owner_only(self):
        self.env_file.write_text("STRAVA_CLIENT_ID=old-id\n", encoding="utf-8")
        self.env_file.chmod(0o600)
        self._run(self._manual_answers(), umask=0o000)
        self._assert_owner_only(REFRESH_TOKEN)

    def test_authorization_code_exchange_stores_refresh_token_owner_only(self):
        posted = {}

        def post(url, data=None, **kwargs):
            posted["url"] = url
            posted["data"] = dict(data or {})
            return _ExchangeResponse()

        self._run(self._exchange_answers(), umask=0o022, requests_post=post)
        self.assertEqual(posted["url"], TOKEN_URL)
        self.assertEqual(posted["data"]["grant_type"], "authorization_code")
        self.assertEqual(posted["data"]["code"], AUTH_CODE)
        self.assertEqual(posted["data"]["client_id"], CLIENT_ID)
        self.assertEqual(posted["data"]["client_secret"], CLIENT_SECRET)
        self._assert_owner_only(EXCHANGED_REFRESH)

    def _manual_answers(self):
        return [
            str(self.root / "reflection.duckdb"),
            "y",
            CLIENT_ID,
            CLIENT_SECRET,
            "",
            REFRESH_TOKEN,
            "",
        ]

    def _exchange_answers(self):
        return [
            str(self.root / "reflection.duckdb"),
            "y",
            CLIENT_ID,
            CLIENT_SECRET,
            AUTH_CODE,
            "",
        ]

    def _run(self, answers, *, umask, requests_post=None):
        previous_umask = os.umask(umask)
        saved_modules: dict[str, types.ModuleType | None] = {}
        try:
            duck_error = type("Error", (Exception,), {})

            class Conn:
                def __enter__(self):
                    return self

                def __exit__(self, exc_type, exc, tb):
                    return False

                def execute(self, *args, **kwargs):
                    raise duck_error("missing table")

            self._install(
                saved_modules,
                "duckdb",
                types.SimpleNamespace(connect=lambda *args, **kwargs: Conn(), Error=duck_error),
            )
            self._install(
                saved_modules,
                "datalake_paths",
                types.SimpleNamespace(raw=lambda name: self.root / "raw" / name),
            )
            if requests_post is not None:
                self._install(saved_modules, "requests", types.SimpleNamespace(post=requests_post))

            prompts = iter(answers)

            def fake_input(prompt=""):
                try:
                    return next(prompts)
                except StopIteration as exc:
                    raise AssertionError(f"setup asked for more input: {prompt}") from exc

            with (
                mock.patch.object(sys, "argv", ["setup_interactive.py"]),
                mock.patch("builtins.input", fake_input),
                mock.patch.object(setup, "clear_screen", lambda: None),
                mock.patch.object(setup, "run_cmd", return_value=True),
            ):
                setup.main()
        finally:
            for name, module in saved_modules.items():
                if module is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = module
            os.umask(previous_umask)

    def _install(self, saved, name, module):
        saved[name] = sys.modules.get(name)
        sys.modules[name] = module

    def _assert_owner_only(self, refresh_token):
        text = self.env_file.read_text(encoding="utf-8")
        self.assertIn(f"STRAVA_CLIENT_ID={CLIENT_ID}\n", text)
        self.assertIn(f"STRAVA_CLIENT_SECRET={CLIENT_SECRET}\n", text)
        self.assertIn(f"STRAVA_REFRESH_TOKEN={refresh_token}\n", text)

        mode = stat.S_IMODE(self.env_file.stat().st_mode)
        make_other_traversable(self.env_file.parent, Path(self._tmp.name))
        preflight = subprocess.run(
            ["sudo", "-n", "-u", "nobody", "test", "-x", str(self.env_file.parent)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(
            preflight.returncode,
            0,
            "other local account cannot traverse the directory that holds the credential file",
        )
        read = other_account_read(self.env_file)
        if read.stderr.startswith("sudo:"):
            self.fail(f"could not run as another local account: {read.stderr.strip()}")

        problems = []
        if mode != 0o600:
            problems.append(f"mode is {oct(mode)}, expected 0o600")
        if read.returncode == 0:
            marker = f"STRAVA_REFRESH_TOKEN={refresh_token}"
            if marker not in read.stdout:
                problems.append("other account read a file that was not the credential file")
            else:
                problems.append("another local account read the credential file")
        self.assertEqual(problems, [])
