"""Orders files must be unreadable by any other local account.

The ingest server creates the DuckDB database, its write-ahead log, the raw
batch, and the curated parquet as a side effect of ``serve`` (and of
``rebuild`` / ``import-export``, which use the same writers). Those files hold
ship-to names, shipping addresses, and card last-four digits. Creation goes
through ``Path.mkdir`` (mode 0o777) and DuckDB's ``open`` (mode 0666, because
the database and WAL are not opened with FILE_FLAGS_PRIVATE), then the process
umask. Nothing in the server or the launch agent tightens the result, so umask
022 leaves the files mode 0644 and the directories mode 0755.

These tests are the spec for that fix. They fail while the modes stay at the
process default.
"""

from __future__ import annotations

import argparse
import json
import os
import plistlib
import pwd
import re
import stat
import subprocess
from contextlib import contextmanager
from pathlib import Path

import amazon_export_import as ax
import amazon_orders_server as srv
import pytest

TOKEN = "test-token"
ORDER_ID = "111-0000001-0000001"
SHIP_TO_NAME = "Alex Example"
SHIP_TO_ADDRESS = "1 Example Street"
PAYMENT_LAST4 = "4242"
# launchd.plist(5): Umask is a decimal integer because plists have no octal.
# 63 is octal 077, which denies group and other every permission.
LAUNCHD_OWNER_UMASK = 0o077
PLIST = (
    Path(__file__).resolve().parents[1]
    / "launchd"
    / "com.mohit.tools.amazon-orders-server.plist"
)


@contextmanager
def umask(mask: int):
    previous = os.umask(mask)
    try:
        yield
    finally:
        os.umask(previous)


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _assert_owner_only(path: Path) -> None:
    """Group and other must have no permissions. Owner keeps the access they need."""
    got = _mode(path)
    assert got & 0o077 == 0, (
        f"{path} is mode {oct(got)}; another local account can reach it"
    )


def _assert_tree_owner_only(root: Path) -> None:
    assert root.exists(), root
    _assert_owner_only(root)
    for path in root.rglob("*"):
        assert not path.is_symlink(), path
        _assert_owner_only(path)


def _config(tmp_path: Path) -> srv.Config:
    return srv.Config(
        raw_dir=tmp_path / "raw" / "amazon",
        curated_dir=tmp_path / "curated" / "amazon",
        db_path=tmp_path / "databases" / "amazon-orders-sync" / "amazon.duckdb",
        token=TOKEN,
        allowed_tailscale_users=frozenset(),
        export_delay_s=0,
    )


def _detail_envelope() -> dict:
    return {
        "schema_version": 1,
        "source": "amazon",
        "batch_id": "batch-example-1",
        "sent_at": "2020-01-15T12:00:01Z",
        "client": {
            "browser": "safari",
            "extension_version": "0.0.0",
            "install_id": "example-install",
        },
        "records": [
            {
                "type": "order",
                "key": ORDER_ID,
                "source": "order_detail",
                "source_url": "https://example.com/orders",
                "marketplace": "example.com",
                "observed_at": "2020-01-15T12:00:00Z",
                "data": {
                    "order_id": ORDER_ID,
                    "order_date": "2020-01-15",
                    "total_amount": 10,
                    "currency": "USD",
                    "status": "Closed",
                    "ship_to_name": SHIP_TO_NAME,
                    "ship_to_address": SHIP_TO_ADDRESS,
                    "payment_method": "Example Card",
                    "payment_last4": PAYMENT_LAST4,
                    "items": [
                        {
                            "item_key": "B000000001",
                            "asin": "B000000001",
                            "title": "Example Cable",
                            "quantity": 1,
                        }
                    ],
                },
            }
        ],
    }


def _ingest(cfg: srv.Config):
    app = srv.create_app(cfg)
    client = app.test_client()
    res = client.post(
        "/v1/ingest",
        data=json.dumps(_detail_envelope()).encode(),
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/json",
        },
    )
    assert res.status_code == 200, res.get_json()
    order = client.get(
        f"/v1/orders/{ORDER_ID}",
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    assert order.status_code == 200, order.get_json()
    body = order.get_json()
    assert body["ship_to_name"] == SHIP_TO_NAME
    assert body["ship_to_address"] == SHIP_TO_ADDRESS
    assert body["payment_last4"] == PAYMENT_LAST4
    return app


def _open_pytest_ancestors(tmp_path: Path) -> None:
    """pytest's temp dir is mode 0700. Loosen only that scratch dir so a second
    account is blocked by the server's own directories, not by pytest."""
    current = tmp_path.resolve()
    while current != Path("/") and current != Path("/tmp"):
        os.chmod(current, 0o755)
        current = current.parent


def _other_account() -> str | None:
    me = os.geteuid()
    for entry in pwd.getpwall():
        if entry.pw_uid in (0, me) or entry.pw_name in {"root", "sync", "shutdown", "halt"}:
            continue
        probe = subprocess.run(
            ["sudo", "-n", "-u", entry.pw_name, "python3", "-c", "print('ok')"],
            capture_output=True,
            text=True,
        )
        if probe.returncode == 0 and probe.stdout.strip() == "ok":
            return entry.pw_name
    return None


def _other_account_reads(account: str, paths: list[Path]) -> str:
    script = (
        "import pathlib, sys\n"
        "needles = {\n"
        "    'ship_to_name': sys.argv[1].encode(),\n"
        "    'ship_to_address': sys.argv[2].encode(),\n"
        "    'payment_last4': sys.argv[3].encode(),\n"
        "}\n"
        "for raw in sys.argv[4:]:\n"
        "    path = pathlib.Path(raw)\n"
        "    if not path.exists():\n"
        "        continue\n"
        "    try:\n"
        "        data = path.read_bytes()\n"
        "    except OSError as exc:\n"
        "        print(f'DENIED {path.name} {exc.errno}')\n"
        "        continue\n"
        "    found = [label for label, needle in needles.items() if needle in data]\n"
        "    print('READ ' + path.name + ' fields=' + ','.join(found))\n"
    )
    existing = [str(path) for path in paths if path.exists()]
    result = subprocess.run(
        [
            "sudo",
            "-n",
            "-u",
            account,
            "python3",
            "-c",
            script,
            SHIP_TO_NAME,
            SHIP_TO_ADDRESS,
            PAYMENT_LAST4,
            *existing,
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_serve_startup_and_ingest_leave_orders_files_owner_only(tmp_path):
    """``serve`` creates the database before any request, then ingest writes the
    same sensitive row into the database, the raw batch, and curated parquet."""
    with umask(0o022):
        cfg = _config(tmp_path)
        app = _ingest(cfg)
        try:
            _assert_tree_owner_only(cfg.db_path.parent)
            _assert_tree_owner_only(cfg.raw_dir)
            _assert_tree_owner_only(cfg.curated_dir)
        finally:
            app.extensions["amazon_sync"]["store"].close()
        # Closing checkpoints the WAL. The database file must stay owner-only.
        _assert_owner_only(cfg.db_path)
        _assert_owner_only(cfg.db_path.parent)


def test_reopen_tightens_an_existing_world_readable_database(tmp_path):
    """launchd KeepAlive starts the server again against the database it already
    created. Opening that file must remove group and other access, including on
    a WAL created by the new process under umask 022."""
    with umask(0o022):
        cfg = _config(tmp_path)
        first = srv.Store(cfg.db_path)
        first.close()
        os.chmod(cfg.db_path, 0o644)
        os.chmod(cfg.db_path.parent, 0o755)
        second = srv.Store(cfg.db_path)
        try:
            _assert_tree_owner_only(cfg.db_path.parent)
        finally:
            second.close()
        _assert_owner_only(cfg.db_path)
        _assert_owner_only(cfg.db_path.parent)


def test_rebuild_backup_and_new_database_are_owner_only(tmp_path):
    """``rebuild`` moves the old database aside and creates a new one. The backup
    still holds the orders, so it has to become owner-only too."""
    with umask(0o022):
        cfg = _config(tmp_path)
        store = srv.Store(cfg.db_path)
        store.close()
        os.chmod(cfg.db_path, 0o644)
        os.chmod(cfg.db_path.parent, 0o755)
        args = argparse.Namespace(
            db=str(cfg.db_path),
            raw_dir=str(cfg.raw_dir),
            curated_dir=str(cfg.curated_dir),
        )
        assert srv.cmd_rebuild(args) == 0
        _assert_tree_owner_only(cfg.db_path.parent)
        backups = list(cfg.db_path.parent.glob("*.bak"))
        assert len(backups) == 1
        _assert_owner_only(backups[0])
        _assert_tree_owner_only(cfg.curated_dir)


def test_privacy_export_copy_is_owner_only(tmp_path):
    """``import-export`` copies the Amazon export into raw via publish_file.
    shutil.copy2 keeps the source mode, so a mode-0644 download stays readable."""
    with umask(0o022):
        export_dir = tmp_path / "export"
        history = export_dir / "Your Amazon Orders" / "Order History.csv"
        history.parent.mkdir(parents=True)
        history.write_text(
            "Order ID,Ship To\n"
            f"{ORDER_ID},{SHIP_TO_NAME} {SHIP_TO_ADDRESS}\n",
            encoding="utf-8",
        )
        os.chmod(history, 0o644)
        os.chmod(history.parent, 0o755)
        dest = tmp_path / "raw" / "amazon" / "exports" / "2020-01-01"
        copied = ax.copy_to_raw(export_dir, dest, ax.manifest_for(export_dir))
        assert copied == "copied"
        _assert_tree_owner_only(dest)


def _launch_agent_job() -> dict:
    """Load the agent plist. Its header comment contains ``--``, which expat
    rejects inside an XML comment, so comments are removed before parsing."""
    text = PLIST.read_text(encoding="utf-8")
    text = re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)
    return plistlib.loads(text.encode())


def test_launch_agent_sets_owner_only_umask():
    """The production agent does not pass Umask, and launchd applies a job
    umask only when that key is set. 63 is octal 077."""
    job = _launch_agent_job()
    assert job.get("Umask") == LAUNCHD_OWNER_UMASK, job.get("Umask")


def test_other_local_account_cannot_open_orders_files(tmp_path):
    """A different uid on this machine must not be able to open the files the
    running server just wrote. pytest's own temp dir is not the control, so it
    is made traversable first."""
    account = _other_account()
    if account is None:
        pytest.skip("no second local account can be switched to without a password")
    with umask(0o022):
        cfg = _config(tmp_path)
        app = _ingest(cfg)
        try:
            _open_pytest_ancestors(tmp_path)
            paths = [
                cfg.db_path,
                Path(str(cfg.db_path) + ".wal"),
                *cfg.raw_dir.rglob("*"),
                *cfg.curated_dir.rglob("*"),
            ]
            files = [path for path in paths if path.is_file()]
            assert files, "ingest created no files to read"
            output = _other_account_reads(account, files)
        finally:
            app.extensions["amazon_sync"]["store"].close()
    assert "READ " not in output, output
    assert "DENIED" in output
