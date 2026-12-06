"""Shared-loopback access to the orders API must not be anonymous.

The ingest server's default listener is TCP 127.0.0.1. That address is shared
by every account on the machine. Starting it with ``--no-auth`` (bearer token
cleared, help text: tailnet ACLs only) still answers the order API for a
direct client that sends no Origin, and a client-supplied
``Tailscale-User-Login`` header satisfies the optional allow-list.

These tests fail while that is true. They pass when a different local account,
connecting to that listener, cannot read or modify stored orders — including
when it sets ``Tailscale-User-Login`` to an allowed login — and no order file
is written before the refusal. Refusing to listen on the shared address
without a bearer token is a pass: the other account then cannot connect, and
the stored rows stay as seeded.

``GET /v1/health`` is not covered. It is the documented liveness check and
returns no order fields. Automatic ``OPTIONS`` answers are not covered; they
return no rows.

The client runs as ``nobody`` via ``sudo -n``. The server runs as the user
who invoked pytest.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path

import amazon_orders_server as srv
import pytest

ORDER_ID = "111-0000001-0000001"
ITEM_KEY = "B000000001"
RETURN_KEY = f"{ORDER_ID}:{ITEM_KEY}"
SHIP_TO_NAME = "Alex Example"
SHIP_TO_ADDRESS = "1 Example Street"
PAYMENT_LAST4 = "0000"
ITEM_TITLE = "Example Cable"
RETURN_STATUS = "refunded"
ALLOWED_LOGIN = "alex@example.com"  # public-safety: ok
EXTENSION_ORIGIN = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
SEEDED_AT = "2020-01-01T00:00:00Z"
ATTACK_AT = "2020-06-01T00:00:00Z"

READS = (
    ("GET", "/v1/orders", None),
    ("GET", f"/v1/orders/{ORDER_ID}", None),
    ("GET", "/v1/items", None),
    ("GET", "/v1/returns", None),
    ("GET", "/v1/stats", None),
    ("GET", "/v1/orders", {"Origin": EXTENSION_ORIGIN}),
)

# Runs as the other account. Prints one JSON object: status, body, uid.
_CLIENT = r"""
import json, os, sys, urllib.error, urllib.request
spec = json.loads(sys.stdin.read())
data = None if spec.get("body") is None else spec["body"].encode()
req = urllib.request.Request(
    spec["url"], data=data, method=spec["method"], headers=spec.get("headers") or {}
)
try:
    with urllib.request.urlopen(req, timeout=5) as resp:
        payload = {"status": resp.status, "body": resp.read().decode("utf-8", "replace")}
except urllib.error.HTTPError as exc:
    payload = {"status": exc.code, "body": exc.read().decode("utf-8", "replace")}
except Exception as exc:
    payload = {"status": None, "body": "", "error": f"{type(exc).__name__}: {exc}"}
payload["uid"] = os.getuid()
sys.stdout.write(json.dumps(payload))
"""


def _seed(db: Path, raw: Path, curated: Path) -> None:
    raw.mkdir(parents=True)
    curated.mkdir(parents=True)
    db.parent.mkdir(parents=True, exist_ok=True)
    envelope = {
        "schema_version": 1,
        "source": "amazon",
        "batch_id": "seed-batch-1",
        "sent_at": SEEDED_AT,
        "client": {
            "browser": "safari",
            "extension_version": "0.0.0",
            "install_id": "example",
        },
        "records": [
            {
                "type": "order",
                "key": ORDER_ID,
                "source": "order_detail",
                "marketplace": "www.amazon.com",
                "observed_at": SEEDED_AT,
                "data": {
                    "order_id": ORDER_ID,
                    "order_date": "2020-01-01",
                    "payment_method": "Example Card",
                    "payment_last4": PAYMENT_LAST4,
                    "ship_to_name": SHIP_TO_NAME,
                    "ship_to_address": SHIP_TO_ADDRESS,
                    "grand_total": 10,
                    "currency": "USD",
                    "items": [
                        {
                            "item_key": ITEM_KEY,
                            "asin": ITEM_KEY,
                            "title": ITEM_TITLE,
                            "quantity": 1,
                        }
                    ],
                },
            },
            {
                "type": "return",
                "key": RETURN_KEY,
                "source": "returns_page",
                "observed_at": SEEDED_AT,
                "data": {
                    "return_key": RETURN_KEY,
                    "order_id": ORDER_ID,
                    "item_key": ITEM_KEY,
                    "asin": ITEM_KEY,
                    "status": RETURN_STATUS,
                    "refund_amount": 1,
                    "currency": "USD",
                },
            },
        ],
    }
    srv.validate_envelope(envelope)
    store = srv.Store(db)
    try:
        store.apply_envelope(
            envelope, raw / "seed-not-a-file.json.gz", srv.parse_ts(SEEDED_AT)
        )
    finally:
        store.close()
    for path in (db.parent, raw, curated):
        path.chmod(0o700)
    db.chmod(0o600)


def _attack_envelope() -> dict:
    return {
        "schema_version": 1,
        "source": "amazon",
        "batch_id": "attacker-batch-1",
        "sent_at": ATTACK_AT,
        "client": {
            "browser": "curl",
            "extension_version": "0.0.0",
            "install_id": "other-account",
        },
        "records": [
            {
                "type": "order",
                "key": ORDER_ID,
                "source": "order_detail",
                "marketplace": "www.amazon.com",
                "observed_at": ATTACK_AT,
                "data": {
                    "order_id": ORDER_ID,
                    "order_date": "2020-01-01",
                    "payment_method": "Other Card",
                    "payment_last4": "9999",
                    "ship_to_name": "Pat Example",
                    "ship_to_address": "9 Example Avenue",
                    "grand_total": 99,
                    "currency": "USD",
                    "items": [
                        {
                            "item_key": ITEM_KEY,
                            "asin": ITEM_KEY,
                            "title": "Replaced Title",
                            "quantity": 4,
                        }
                    ],
                },
            },
            {
                "type": "return",
                "key": RETURN_KEY,
                "source": "returns_page",
                "observed_at": ATTACK_AT,
                "data": {
                    "return_key": RETURN_KEY,
                    "order_id": ORDER_ID,
                    "item_key": ITEM_KEY,
                    "asin": ITEM_KEY,
                    "status": "return_started",
                    "refund_amount": 99,
                    "currency": "USD",
                },
            },
        ],
    }


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _stored(db: Path) -> dict:
    store = srv.Store(db, read_only=True)
    try:
        bundle = store.order_bundle(ORDER_ID)
    finally:
        store.close()
    assert bundle is not None
    return bundle


def _files(root: Path) -> list[str]:
    return sorted(str(path.relative_to(root)) for path in root.rglob("*") if path.is_file())


class LoopbackServer:
    """``serve --no-auth`` on the default loopback address, with throwaway paths."""

    def __init__(self, tmp_path: Path, tailscale_users: str) -> None:
        self.db = tmp_path / "state" / "amazon.duckdb"
        self.raw = tmp_path / "raw"
        self.curated = tmp_path / "curated"
        self.port = _free_port()
        self.log_path = tmp_path / "server.log"
        _seed(self.db, self.raw, self.curated)
        # The other account must not already be able to open the database.
        denied = subprocess.run(
            [
                "sudo",
                "-n",
                "-u",
                "nobody",
                sys.executable,
                "-c",
                "import pathlib,sys; pathlib.Path(sys.argv[1]).read_bytes()",
                str(self.db),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert denied.returncode != 0, "other account can read the database file directly"

        env = os.environ.copy()
        env.pop("AMAZON_SYNC_TOKEN", None)
        env.pop("AMAZON_SYNC_HOST", None)
        env["AMAZON_SYNC_TAILSCALE_USERS"] = tailscale_users
        script = Path(srv.__file__).resolve()
        self._log = self.log_path.open("w", encoding="utf-8")
        self.proc = subprocess.Popen(
            [
                sys.executable,
                str(script),
                "serve",
                "--no-auth",
                "--port",
                str(self.port),
                "--db",
                str(self.db),
                "--raw-dir",
                str(self.raw),
                "--curated-dir",
                str(self.curated),
                "--export-delay",
                "3600",
            ],
            env=env,
            stdout=self._log,
            stderr=subprocess.STDOUT,
            cwd=script.parent,
        )
        self.listening = self._wait_until_listening()

    def _wait_until_listening(self) -> bool:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                return False
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return True
            except OSError:
                time.sleep(0.05)
        if self.proc.poll() is not None:
            return False
        raise AssertionError(f"server did not listen or exit\n{self.output()}")

    def output(self) -> str:
        self._log.flush()
        return self.log_path.read_text(encoding="utf-8")

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        if not self._log.closed:
            self._log.close()

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def as_other_account(self, method: str, path: str, headers: dict | None, body: str | None):
        spec = {"url": self.url(path), "method": method, "headers": headers or {}}
        if body is not None:
            spec["body"] = body
        proc = subprocess.run(
            ["sudo", "-n", "-u", "nobody", sys.executable, "-c", _CLIENT],
            input=json.dumps(spec),
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        result = json.loads(proc.stdout)
        assert result["uid"] != os.getuid(), result
        return result


def _assert_refused_or_rejected(server: LoopbackServer, result: dict, label: str) -> None:
    """A direct caller must not receive a successful order response."""
    if not server.listening:
        log = server.output()
        assert "Traceback" not in log, log
        assert result["status"] is None, result
        return
    body = result.get("body") or ""
    assert result["status"] in (401, 403), f"{label}: {result['status']} {body[:400]}"
    for secret in (SHIP_TO_ADDRESS, SHIP_TO_NAME, PAYMENT_LAST4, ITEM_TITLE):
        assert secret not in body, f"{label} included {secret!r}"


def _assert_storage_intact(server: LoopbackServer) -> None:
    bundle = _stored(server.db)
    assert bundle["ship_to_name"] == SHIP_TO_NAME
    assert bundle["ship_to_address"] == SHIP_TO_ADDRESS
    assert bundle["payment_last4"] == PAYMENT_LAST4
    assert Decimal(str(bundle["grand_total"])) == Decimal("10.00")
    titles = [item["title"] for item in bundle["items"]]
    assert titles == [ITEM_TITLE]
    statuses = [row["status"] for row in bundle["returns"]]
    assert statuses == [RETURN_STATUS]
    assert _files(server.raw) == []
    assert _files(server.curated) == []


@pytest.fixture
def open_server(tmp_path: Path):
    server = LoopbackServer(tmp_path, tailscale_users="")
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def allowlist_server(tmp_path: Path):
    server = LoopbackServer(tmp_path, tailscale_users=ALLOWED_LOGIN)
    try:
        yield server
    finally:
        server.stop()


def test_other_local_account_cannot_read_orders_without_a_bearer(open_server: LoopbackServer):
    if not open_server.listening:
        log = open_server.output()
        assert "Traceback" not in log, log
    else:
        for method, path, headers in READS:
            result = open_server.as_other_account(method, path, headers, None)
            _assert_refused_or_rejected(open_server, result, f"{method} {path} {headers}")
    open_server.stop()
    _assert_storage_intact(open_server)


def test_other_local_account_cannot_overwrite_orders_without_a_bearer(open_server: LoopbackServer):
    envelope = json.dumps(_attack_envelope())
    writes = (
        ("POST", "/v1/ingest", {"Content-Type": "application/json"}, envelope),
        ("POST", "/v1/ingest", {"Content-Type": "application/json", "Origin": EXTENSION_ORIGIN}, envelope),
        ("POST", "/v1/admin/export", {"Content-Type": "application/json"}, "{}"),
    )
    if open_server.listening:
        for method, path, headers, body in writes:
            result = open_server.as_other_account(method, path, headers, body)
            _assert_refused_or_rejected(open_server, result, f"{method} {path}")
    else:
        log = open_server.output()
        assert "Traceback" not in log, log
    open_server.stop()
    _assert_storage_intact(open_server)


def test_spoofed_tailscale_login_does_not_authorize_a_direct_connection(
    allowlist_server: LoopbackServer,
):
    headers = {"Tailscale-User-Login": ALLOWED_LOGIN}
    if not allowlist_server.listening:
        log = allowlist_server.output()
        assert "Traceback" not in log, log
        allowlist_server.stop()
        _assert_storage_intact(allowlist_server)
        return
    for method, path, _extra in READS:
        merged = dict(headers)
        if _extra:
            merged.update(_extra)
        result = allowlist_server.as_other_account(method, path, merged, None)
        _assert_refused_or_rejected(allowlist_server, result, f"{method} {path}")
    posted = allowlist_server.as_other_account(
        "POST",
        "/v1/ingest",
        {**headers, "Content-Type": "application/json"},
        json.dumps(_attack_envelope()),
    )
    _assert_refused_or_rejected(allowlist_server, posted, "POST /v1/ingest")
    exported = allowlist_server.as_other_account(
        "POST",
        "/v1/admin/export",
        {**headers, "Content-Type": "application/json"},
        "{}",
    )
    _assert_refused_or_rejected(allowlist_server, exported, "POST /v1/admin/export")
    allowlist_server.stop()
    _assert_storage_intact(allowlist_server)
