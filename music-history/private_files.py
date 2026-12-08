"""Owner-only storage for listening history.

Files and directories created with default modes follow the process umask (022
on macOS), which lets every other account on the Mac read them. These helpers
create directories as 0700 and files as 0600 and set the mode on the open
descriptor, so the result does not depend on the umask. Directories are bound
by descriptor once and every later step acts on that descriptor.
"""

from __future__ import annotations

import contextlib
import os
import secrets
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import BinaryIO

DIR_MODE = 0o700
FILE_MODE = 0o600

_DIR_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | os.O_CLOEXEC
_NEW_FILE_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
_EXISTING_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC


def _restrict(fd: int, label: object, file_type: int, mode: int) -> None:
    info = os.fstat(fd)
    if stat.S_IFMT(info.st_mode) != file_type:
        raise PermissionError(f"Refusing to use {label}: unexpected file type")
    if info.st_uid != os.geteuid():
        raise PermissionError(f"Refusing to use {label}: owned by another account")
    if stat.S_IMODE(info.st_mode) != mode:
        os.fchmod(fd, mode)


def _bind_dir(fd: int, label: object) -> int:
    try:
        _restrict(fd, label, stat.S_IFDIR, DIR_MODE)
    except BaseException:
        os.close(fd)
        raise
    return fd


def open_private_dir(path: Path | str) -> int:
    """Create *path* if needed, make it owner-only and return a descriptor for it."""
    path = Path(path)
    path.mkdir(mode=DIR_MODE, parents=True, exist_ok=True)
    return _bind_dir(os.open(path, _DIR_FLAGS), path)


def open_private_subdir(parent_fd: int, name: str) -> int:
    """Create *name* inside *parent_fd* if needed, make it owner-only and return its descriptor."""
    with contextlib.suppress(FileExistsError):
        os.mkdir(name, DIR_MODE, dir_fd=parent_fd)
    return _bind_dir(os.open(name, _DIR_FLAGS | os.O_NOFOLLOW, dir_fd=parent_fd), name)


@contextlib.contextmanager
def private_file(dir_fd: int, name: str) -> Iterator[BinaryIO]:
    """Yield a handle to a new 0600 file; on success rename it to *name* in *dir_fd*.

    The bytes go to a fresh inode, so an existing *name* (and any hard-linked
    alias of it) is replaced rather than rewritten.
    """
    tmp = f".{name}.{secrets.token_hex(8)}.tmp"
    handle = os.fdopen(os.open(tmp, _NEW_FILE_FLAGS, FILE_MODE, dir_fd=dir_fd), "wb")
    try:
        with handle:
            os.fchmod(handle.fileno(), FILE_MODE)
            yield handle
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp, dir_fd=dir_fd)
        raise


@contextlib.contextmanager
def private_output(target: Path | str, *, private_parent: bool = True) -> Iterator[BinaryIO]:
    """Publish *target* as a 0600 file; with *private_parent* its directory becomes 0700."""
    target = Path(target)
    dir_fd = open_private_dir(target.parent) if private_parent else os.open(target.parent, _DIR_FLAGS)
    try:
        with private_file(dir_fd, target.name) as handle:
            yield handle
    finally:
        os.close(dir_fd)


def write_private_text(target: Path | str, text: str, encoding: str = "utf-8") -> None:
    with private_output(target) as handle:
        handle.write(text.encode(encoding))


def make_tree_private(dir_fd: int) -> None:
    """Make every directory under *dir_fd* 0700 and every file 0600; refuse symlinks."""
    for _, dirnames, filenames, fd in os.fwalk(".", dir_fd=dir_fd, follow_symlinks=False):
        _restrict(fd, "directory", stat.S_IFDIR, DIR_MODE)
        for name in dirnames:
            if stat.S_ISLNK(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                raise PermissionError(f"Refusing to use {name}: unexpected file type")
        for name in filenames:
            child = os.open(name, _EXISTING_FILE_FLAGS, dir_fd=fd)
            try:
                _restrict(child, name, stat.S_IFREG, FILE_MODE)
            finally:
                os.close(child)
