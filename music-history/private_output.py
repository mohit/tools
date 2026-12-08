"""Owner-only file modes for listening-history output.

DuckDB, pyarrow and ``open`` create files as 0666 minus the process umask, so
the usual 022 umask leaves them readable by every local account. Writers here
stage output in a directory that is 0700 from the moment it exists, so another
account cannot reach anything inside while it is written, and tighten every
entry before the staged output is renamed into place.
"""
from __future__ import annotations

import contextlib
import os
import stat
import tempfile
from pathlib import Path

PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600


def private_staging_dir(parent: Path, prefix: str) -> Path:
    """Create a new, uniquely named 0700 directory inside *parent*."""
    parent.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=prefix, dir=parent))


def restrict_tree(root: Path) -> None:
    """Set every directory under *root* (inclusive) to 0700 and every regular file to 0600.

    Symlinks are never followed.
    """
    for _dirpath, _dirnames, filenames, dirfd in os.fwalk(root, follow_symlinks=False):
        os.fchmod(dirfd, PRIVATE_DIR_MODE)
        for name in filenames:
            if not stat.S_ISREG(os.stat(name, dir_fd=dirfd, follow_symlinks=False).st_mode):
                continue
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dirfd)
            try:
                os.fchmod(fd, PRIVATE_FILE_MODE)
            finally:
                os.close(fd)


def write_private_file(target: Path, data: bytes) -> None:
    """Publish *data* at *target* as a new 0600 file, replacing any existing one atomically."""
    target.parent.mkdir(parents=True, exist_ok=True, mode=PRIVATE_DIR_MODE)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            os.fchmod(handle.fileno(), PRIVATE_FILE_MODE)
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp_name)
        raise
