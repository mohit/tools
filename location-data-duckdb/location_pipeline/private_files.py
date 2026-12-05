"""Owner-only directories and files for location history.

Visits, coordinates and place details must never be readable by another local
account, whatever the process umask. The directory that holds a private file
is made 0700 before anything is created inside it, so no other account can
open a file there even for the instant between creation and chmod.
"""

from __future__ import annotations

import contextlib
import os
import secrets
from collections.abc import Iterator
from pathlib import Path

PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600


def _open_private_directory(path: Path) -> int:
    path.mkdir(mode=PRIVATE_DIR_MODE, parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fchmod(fd, PRIVATE_DIR_MODE)
    except BaseException:
        os.close(fd)
        raise
    return fd


def make_private_directory(path: Path) -> None:
    os.close(_open_private_directory(path))


def restrict_existing_file(path: Path) -> None:
    """Set an existing regular file to 0600; refuse symlinks."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return
    try:
        os.fchmod(fd, PRIVATE_FILE_MODE)
    finally:
        os.close(fd)


@contextlib.contextmanager
def private_umask() -> Iterator[None]:
    """Mask group/other bits for files created by path (DuckDB's database and WAL)."""
    previous = os.umask(0o077)
    os.umask(previous | 0o077)
    try:
        yield
    finally:
        os.umask(previous)


def write_private_text(target: Path, text: str, encoding: str = "utf-8") -> None:
    """Publish *text* at *target* as a new 0600 file inside a 0700 directory.

    The temporary file is created and renamed relative to the directory that
    was secured, and the old inode is replaced rather than rewritten.
    """
    dir_fd = _open_private_directory(target.parent)
    try:
        tmp_name = f".{target.name}.{secrets.token_hex(8)}.tmp"
        fd = os.open(
            tmp_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            PRIVATE_FILE_MODE,
            dir_fd=dir_fd,
        )
        try:
            with os.fdopen(fd, "w", encoding=encoding) as handle:
                os.fchmod(handle.fileno(), PRIVATE_FILE_MODE)
                handle.write(text)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, target.name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp_name, dir_fd=dir_fd)
            raise
    finally:
        os.close(dir_fd)
