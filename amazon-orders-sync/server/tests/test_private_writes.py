"""Raw order batches and curated parquet stay unreadable by other local accounts.

Fails while write_raw_batch and export_curated publish through atomic_output,
which discards the mode-0600 temporary file and lets gzip or DuckDB create the
path under the process umask. The launch agent also leaves that umask unset.
"""

from __future__ import annotations

import datetime as dt
import gzip
import os
import plistlib
import re
import stat
import subprocess
from pathlib import Path

import amazon_orders_server as srv

ADDRESS = "1 Example Street"
LAST4 = "1111"
TITLE = "Example Soap"


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _assert_owner_only_tree(root: Path, target: Path) -> None:
    assert _mode(target) == 0o600, oct(_mode(target))
    current = target.parent
    while current != root:
        assert _mode(current) == 0o700, f"{current} is {oct(_mode(current))}"
        current = current.parent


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


def _read_gzip_as_nobody(path: Path) -> subprocess.CompletedProcess[str]:
    code = (
        "import gzip, sys\n"
        "with gzip.open(sys.argv[1], 'rt', encoding='utf-8') as handle:\n"
        "    sys.stdout.write(handle.read())\n"
    )
    return subprocess.run(
        ["sudo", "-n", "-u", "nobody", "--", "/usr/bin/python3", "-c", code, str(path)],
        check=False,
        capture_output=True,
        text=True,
    )


def _envelope() -> dict:
    return {
        "batch_id": "batch-example-1",
        "records": [
            {
                "type": "order",
                "key": "111-0000001-0000001",
                "data": {
                    "order_id": "111-0000001-0000001",
                    "title": TITLE,
                    "ship_to_name": "Alex Example",
                    "ship_to_address": ADDRESS,
                    "payment_last4": LAST4,
                },
            }
        ],
    }


def test_raw_batch_and_new_directories_are_owner_only(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        root = tmp_path / "lake"
        root.mkdir()
        path = srv.write_raw_batch(root, _envelope(), dt.datetime(2020, 1, 1, 0, 0, 0))
        _assert_owner_only_tree(root, path)
    finally:
        os.umask(previous)


def test_other_local_account_cannot_read_raw_batch() -> None:
    if not _nobody_can_run():
        import pytest

        pytest.skip("passwordless sudo to nobody is not available")
    previous = os.umask(0o022)
    base = Path("/tmp") / f"amazon-batch-perms-{os.getpid()}"
    base.mkdir(parents=True, exist_ok=True)
    os.chmod(base, 0o755)
    try:
        path = srv.write_raw_batch(base, _envelope(), dt.datetime(2020, 1, 1, 0, 0, 0))
        owned = gzip.open(path, "rt", encoding="utf-8").read()
        assert ADDRESS in owned
        assert LAST4 in owned
        assert TITLE in owned
        other = _read_gzip_as_nobody(path)
        assert other.returncode != 0, other.stdout
        assert ADDRESS not in other.stdout
        assert LAST4 not in other.stdout
        assert TITLE not in other.stdout
    finally:
        os.umask(previous)
        for child in sorted(base.rglob("*"), reverse=True):
            if child.is_file() or child.is_symlink():
                child.chmod(0o600)
                child.unlink()
            else:
                child.chmod(0o700)
                child.rmdir()
        base.rmdir()


def test_curated_parquet_is_owner_only(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        curated = tmp_path / "curated"
        store = srv.Store(tmp_path / "db" / "amazon.duckdb")
        try:
            written = store.export_curated(curated)
        finally:
            store.close()
        assert set(written) == {"orders", "order_items", "returns"}
        for name, raw_path in written.items():
            path = Path(raw_path)
            assert path.name == f"{name}.parquet"
            assert _mode(path) == 0o600, f"{path} is {oct(_mode(path))}"
        assert _mode(curated) == 0o700, oct(_mode(curated))
    finally:
        os.umask(previous)


def test_orders_launch_agent_sets_private_umask() -> None:
    plist_path = Path(__file__).resolve().parents[1] / "launchd" / "com.mohit.tools.amazon-orders-server.plist"
    # The leading comment contains "--", which is not well-formed XML. Drop comments
    # so this assertion is about the Umask key.
    text = re.sub(r"<!--.*?-->", "", plist_path.read_text(encoding="utf-8"), flags=re.DOTALL)
    plist = plistlib.loads(text.encode())
    assert plist.get("Umask") == 0o077
