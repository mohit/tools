"""Scrobble parquet written through atomic_output stays owner-only.

Fails while append_parquet_partitions lets PyArrow create the staged file
after the shared writer has discarded its mode-0600 temporary file.
"""

from __future__ import annotations

import importlib.util
import os
import stat
import sys
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parents[1] / "scripts" / "lastfm_ingest.py"
SPEC = importlib.util.spec_from_file_location("lastfm_ingest_permissions", MODULE_PATH)
assert SPEC and SPEC.loader
lastfm_ingest = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = lastfm_ingest
SPEC.loader.exec_module(lastfm_ingest)


def test_scrobble_parquet_is_owner_only(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        rows = [
            {
                "uts": 1577836800,
                "played_at_utc": lastfm_ingest.pd.to_datetime(1577836800, unit="s", utc=True),
                "artist": "Example Artist",
                "track": "Example Track",
                "album": "Example Album",
                "mbid_track": None,
                "source": "lastfm",
            }
        ]
        written = lastfm_ingest.append_parquet_partitions(tmp_path, 1, 1, rows, set())
        assert written == 1
        parquet_files = list(tmp_path.rglob("*.parquet"))
        assert len(parquet_files) == 1
        mode = stat.S_IMODE(parquet_files[0].stat().st_mode)
        assert mode == 0o600, oct(mode)
    finally:
        os.umask(previous)
