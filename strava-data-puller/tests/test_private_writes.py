"""Strava parquet exported through atomic_output stays owner-only.

Fails while export_parquet lets DuckDB create each staged file after the
shared writer has discarded its mode-0600 temporary file.
"""

from __future__ import annotations

import importlib.util
import json
import os
import stat
import sys
from pathlib import Path


def _load_strava():
    """Load the real module even if another test stubbed duckdb at import time."""
    name = "strava_pull_permissions"
    if name in sys.modules:
        return sys.modules[name]
    current = sys.modules.get("duckdb")
    if current is None or not hasattr(current, "connect"):
        sys.modules.pop("duckdb", None)
    path = Path(__file__).resolve().parents[1] / "strava_pull.py"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_exported_parquet_is_owner_only(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        out_dir = tmp_path / "raw"
        out_dir.mkdir()
        (out_dir / "activities.ndjson").write_text(
            json.dumps(
                {
                    "id": 1,
                    "name": "Example Ride",
                    "distance": 1000,
                    "moving_time": 600,
                    "elapsed_time": 700,
                    "total_elevation_gain": 10,
                }
            )
            + "\n",
            encoding="utf-8",
        )
        (out_dir / "athlete.json").write_text(
            json.dumps({"id": 1, "firstname": "Alex"}),
            encoding="utf-8",
        )
        (out_dir / "stats.json").write_text(
            json.dumps({"all_ride_totals": {"count": 1}}),
            encoding="utf-8",
        )
        _load_strava().export_parquet(out_dir)
        for name in ("activities.parquet", "athlete.parquet", "stats.parquet"):
            path = out_dir / name
            mode = stat.S_IMODE(path.stat().st_mode)
            assert mode == 0o600, f"{name} is {oct(mode)}"
    finally:
        os.umask(previous)
