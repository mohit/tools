"""Keep written listening history readable only by its owner.

Directories are 0700 and files 0600. New output is created private (umask 077
and a private root before the first write), so there is no window in which
another local account can open it. :func:`restrict_tree` tightens output that
already exists; it changes modes only, never contents, so hard-linked
historical aliases keep their bytes.
"""

from __future__ import annotations

import contextlib
import errno
import os
import shutil
import stat
import tempfile
from collections.abc import Iterator
from pathlib import Path

PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600
PRIVATE_UMASK = 0o077

_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


@contextlib.contextmanager
def private_umask() -> Iterator[None]:
    """Create files 0600 and directories 0700 for the duration of the block."""
    previous = os.umask(PRIVATE_UMASK)
    try:
        yield
    finally:
        os.umask(previous)


def _open_root(root: Path) -> int:
    try:
        return os.open(root, _DIR_FLAGS)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise OSError(exc.errno, "refusing to use a symlinked output directory", str(root)) from None
        raise


def _restrict_file(name: str, dir_fd: int) -> None:
    try:
        fd = os.open(name, _FILE_FLAGS, dir_fd=dir_fd)
    except OSError as exc:
        if exc.errno == errno.ELOOP:  # symlink: never follow it out of the tree
            return
        raise
    try:
        if stat.S_ISREG(os.fstat(fd).st_mode):
            os.fchmod(fd, PRIVATE_FILE_MODE)
    finally:
        os.close(fd)


def restrict_tree(root: Path) -> None:
    """Set *root* and every directory below it to 0700 and every file to 0600.

    The walk runs on descriptors opened from *root*'s own descriptor and never
    follows symlinks.
    """
    root_fd = _open_root(Path(root))
    try:
        os.fchmod(root_fd, PRIVATE_DIR_MODE)
        for _, _, filenames, dir_fd in os.fwalk(".", dir_fd=root_fd, follow_symlinks=False):
            os.fchmod(dir_fd, PRIVATE_DIR_MODE)
            for name in filenames:
                _restrict_file(name, dir_fd)
    finally:
        os.close(root_fd)


@contextlib.contextmanager
def private_writes(root: Path) -> Iterator[Path]:
    """Make *root* 0700 before anything is written, and write under umask 077.

    Cheap enough to wrap every write; files that already exist are untouched
    (see :func:`restrict_tree`).
    """
    root = Path(root)
    with private_umask():
        root.mkdir(parents=True, exist_ok=True)
        root_fd = _open_root(root)
        try:
            os.fchmod(root_fd, PRIVATE_DIR_MODE)
        finally:
            os.close(root_fd)
        yield root


@contextlib.contextmanager
def private_output(root: Path) -> Iterator[Path]:
    """:func:`private_writes`, with *root*'s whole tree restricted before and after."""
    with private_writes(root):
        restrict_tree(root)
        yield root
        restrict_tree(root)


@contextlib.contextmanager
def staged_private_output(root: Path) -> Iterator[Path]:
    """Yield a private staging directory whose files are renamed into *root* on success.

    Each staged file replaces its counterpart under *root* as a new inode, so
    an existing file, its hard-linked aliases and any handle already open on
    it never receive the new bytes. Files under *root* with no staged
    counterpart are kept.
    """
    root = Path(root)
    with private_output(root):
        staging = Path(tempfile.mkdtemp(prefix=f".{root.name}.", suffix=".tmp", dir=root.parent))
        try:
            yield staging
            for dirpath, _, filenames in os.walk(staging):
                target_dir = root / Path(dirpath).relative_to(staging)
                target_dir.mkdir(parents=True, exist_ok=True)
                for name in filenames:
                    os.replace(Path(dirpath, name), target_dir / name)
        finally:
            shutil.rmtree(staging, ignore_errors=True)
