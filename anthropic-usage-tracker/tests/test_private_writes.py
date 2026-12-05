"""Usage parquet written through atomic_output stays owner-only.

Fails while write_parquet lets DuckDB create the staged file after the shared
writer has discarded its mode-0600 temporary file.
"""

from __future__ import annotations

import os
import stat
from pathlib import Path

from anthropic_usage_tracker import write_parquet


def test_usage_parquet_is_owner_only(tmp_path: Path) -> None:
    previous = os.umask(0)
    try:
        path = tmp_path / "usage" / "2020-01-01.parquet"
        write_parquet(path, [{"model": "example-model", "input_tokens": 1}])
        mode = stat.S_IMODE(path.stat().st_mode)
        assert mode == 0o600, oct(mode)
    finally:
        os.umask(previous)
