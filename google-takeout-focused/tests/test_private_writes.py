"""Partitioned takeout parquet written through atomic_output stays owner-only.

Fails while _write_partitioned_parquet lets DuckDB create the staged file
after the shared writer has discarded its mode-0600 temporary file.
"""

from __future__ import annotations

import os
import stat
from datetime import UTC, datetime
from pathlib import Path

from google_takeout_focused import _write_partitioned_parquet


def test_takeout_parquet_is_owner_only(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        dataset = tmp_path / "location_visits"
        written = _write_partitioned_parquet(
            rows=[{"event_id": "evt-example", "visited_at": datetime(2020, 1, 1, tzinfo=UTC)}],
            dataset_root=dataset,
            source_token="example",
            table_name="location_visits",
            columns=[("event_id", "VARCHAR"), ("visited_at", "TIMESTAMP")],
            ts_column="visited_at",
        )
        assert written == 1
        parquet_files = list(dataset.rglob("*.parquet"))
        assert len(parquet_files) == 1
        mode = stat.S_IMODE(parquet_files[0].stat().st_mode)
        assert mode == 0o600, oct(mode)
    finally:
        os.umask(previous)
