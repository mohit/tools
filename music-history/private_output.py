"""Owner-only output for listening-history writers.

Output is staged in a directory that is mode 0o700 from the moment it exists,
so files a writer such as DuckDB ``COPY`` creates there at the umask default
are unreachable by other local accounts until they are restricted and renamed
into place. Modes are set explicitly, so the result does not depend on umask.
"""

from __future__ import annotations

import os
import stat
import tempfile
from pathlib import Path

import datalake_paths as dp

PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600


def private_staging_dir(parent: Path, prefix: str) -> Path:
    """Create a new, uniquely named mode 0o700 directory under *parent*."""
    parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
    os.chmod(staging, PRIVATE_DIR_MODE)
    return staging


def restrict_tree(root: Path) -> None:
    """Set every directory under *root* to 0o700 and every file to 0o600."""
    os.chmod(root, PRIVATE_DIR_MODE)
    for dirpath, dirnames, filenames in os.walk(root):
        for name in [*dirnames, *filenames]:
            path = os.path.join(dirpath, name)
            mode = os.lstat(path).st_mode
            if stat.S_ISDIR(mode):
                os.chmod(path, PRIVATE_DIR_MODE)
            elif stat.S_ISREG(mode):
                os.chmod(path, PRIVATE_FILE_MODE)
            else:
                raise RuntimeError(f"Refusing to publish non-regular file {path}")


def atomic_write_private_text(target: Path, text: str, encoding: str = "utf-8") -> None:
    """Publish *text* at *target* as a mode 0o600 file, atomically."""
    data = text.encode(encoding)
    with dp.atomic_output(target) as tmp:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, PRIVATE_FILE_MODE)
        with os.fdopen(fd, "wb") as handle:
            os.fchmod(fd, PRIVATE_FILE_MODE)
            handle.write(data)
