"""Owner-only creation for the orders database, raw batches, exports and curated parquet.

These files hold ship-to names, addresses and card last-four digits, so no other local
account may open them. DuckDB creates the database and its WAL itself with mode 0666, so the
process umask is the only control over their mode at creation. Every directory this tool
writes into is made owner-only before anything is created in it, and pre-existing paths are
tightened through a descriptor, so the object changed is the one that was opened.
"""

from __future__ import annotations

import os
import shutil
import stat
from pathlib import Path

GROUP_OTHER = 0o077
PRIVATE_FILE_MODE = 0o600
PRIVATE_DIR_MODE = 0o700


def restrict_umask() -> None:
    """Mask group and other bits for everything this process creates from now on.

    The umask is never loosened. Between the two calls it is exactly 0o077, so no thread can
    create a group- or other-accessible file in the gap.
    """
    previous = os.umask(GROUP_OTHER)
    os.umask(previous | GROUP_OTHER)


def make_private(path: Path) -> None:
    """Remove group and other permissions from an existing file or directory."""
    flags = os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return
    try:
        mode = stat.S_IMODE(os.fstat(fd).st_mode)
        if mode & GROUP_OTHER:
            os.fchmod(fd, mode & ~GROUP_OTHER)
    finally:
        os.close(fd)


def private_dir(path: Path) -> Path:
    """Create *path* (and missing parents) owner-only, or tighten it if it already exists."""
    restrict_umask()
    path.mkdir(mode=PRIVATE_DIR_MODE, parents=True, exist_ok=True)
    make_private(path)
    return path


def copy_private(src: Path, dst: Path) -> None:
    """Copy *src* to the new path *dst* as an owner-only file, keeping its timestamps.

    ``shutil.copy2`` would copy the source's mode, so a world-readable download would stay
    world-readable in raw.
    """
    st = os.stat(src)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(dst, flags, PRIVATE_FILE_MODE)
    with open(src, "rb") as reader, os.fdopen(fd, "wb") as writer:
        shutil.copyfileobj(reader, writer)
    os.utime(dst, ns=(st.st_atime_ns, st.st_mtime_ns))
