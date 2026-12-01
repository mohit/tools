"""Spec for the orders LaunchAgent log path.

The shipped plist points StandardOutPath and StandardErrorPath at one fixed
path. launchd opens that path with O_WRONLY|O_CREAT|O_APPEND and no
O_NOFOLLOW (job_setup_fd in launchd 842.92.1). These tests plant a symlink
at that name when the parent directory lets another user create entries, then
run the server startup writes. They fail while those writes land in the
symlink target.
"""

from __future__ import annotations

import os
import plistlib
import stat
import sys
from pathlib import Path

import pytest

import amazon_orders_server as srv

PLIST = Path(__file__).resolve().parents[1] / "launchd" / "com.mohit.tools.amazon-orders-server.plist"

# launchd src/core.c job_setup_fd, stdout and stderr (launchd-842.92.1):
#   open(path, O_WRONLY|O_CREAT|O_APPEND|O_NOCTTY, DEFFILEMODE)
# DEFFILEMODE is 0666 (xnu bsd/sys/stat.h).
_LAUNCHD_LOG_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOCTTY
_DEFFILEMODE = 0o666

_STDIO_KEYS = ("StandardOutPath", "StandardErrorPath")


def _skip_cf_plist_comment(text: str, index: int) -> int:
    """index is just past ``<!--``. Match CFPropertyList.c skipXMLComment.

    That scanner accepts ``--`` inside a comment and stops only at ``-->``.
    """
    end = len(text) - 3
    cursor = index
    while cursor < end:
        if text[cursor] == "-" and text[cursor + 1] == "-" and text[cursor + 2] == ">":
            return cursor + 3
        cursor += 1
    raise ValueError("unterminated plist comment")


def _load_job_plist() -> dict:
    text = PLIST.read_text(encoding="utf-8")
    pieces: list[str] = []
    cursor = 0
    while True:
        start = text.find("<!--", cursor)
        if start < 0:
            pieces.append(text[cursor:])
            break
        pieces.append(text[cursor:start])
        cursor = _skip_cf_plist_comment(text, start + 4)
    return plistlib.loads("".join(pieces).encode())


def _stdio_paths() -> list[tuple[str, str]]:
    job = _load_job_plist()
    return [(key, job[key]) for key in _STDIO_KEYS if job.get(key)]


def _others_can_create(directory: Path) -> bool:
    """True when an account other than the directory owner can create a name there.

    Walks up to the nearest existing directory. A sticky bit does not stop
    creation; it only restricts unlink.
    """
    current = directory
    while not current.exists():
        parent = current.parent
        if parent == current:
            return False
        current = parent
    mode = current.stat().st_mode
    return stat.S_ISDIR(mode) and bool(mode & stat.S_IWOTH) and bool(mode & stat.S_IXOTH)


def _launchd_open(path: Path) -> int:
    return os.open(path, _LAUNCHD_LOG_FLAGS, _DEFFILEMODE)


class _StdioRedirect:
    def __init__(self, out_fd: int, err_fd: int) -> None:
        self._out_fd = out_fd
        self._err_fd = err_fd
        self._saved_out = -1
        self._saved_err = -1
        self._saved_stdout = None
        self._saved_stderr = None

    def __enter__(self) -> "_StdioRedirect":
        self._saved_out = os.dup(1)
        self._saved_err = os.dup(2)
        self._saved_stdout = sys.stdout
        self._saved_stderr = sys.stderr
        os.dup2(self._out_fd, 1)
        os.dup2(self._err_fd, 2)
        sys.stdout = open(1, "w", closefd=False, buffering=1)
        sys.stderr = open(2, "w", closefd=False, buffering=1)
        return self

    def __exit__(self, *exc: object) -> None:
        sys.stdout.flush()
        sys.stderr.flush()
        sys.stdout.close()
        sys.stderr.close()
        os.dup2(self._saved_out, 1)
        os.dup2(self._saved_err, 2)
        os.close(self._saved_out)
        os.close(self._saved_err)
        sys.stdout = self._saved_stdout
        sys.stderr = self._saved_stderr


def _run_serve_startup(out_fd: int, err_fd: int, work: Path) -> None:
    """Run cmd_serve through its startup prints, without listening."""
    args = srv.build_parser().parse_args(
        [
            "serve",
            "--no-auth",
            "--host",
            "127.0.0.1",
            "--port",
            "8765",
            "--db",
            str(work / "db.duckdb"),
            "--raw-dir",
            str(work / "raw"),
            "--curated-dir",
            str(work / "curated"),
        ]
    )
    real_create = srv.create_app
    opened: dict[str, object] = {}

    def wrapped(cfg: srv.Config):
        app = real_create(cfg)
        app.run = lambda *unused_a, **unused_k: None
        opened["app"] = app
        return app

    srv.create_app = wrapped
    try:
        with _StdioRedirect(out_fd, err_fd):
            srv.cmd_serve(args)
    finally:
        srv.create_app = real_create
        app = opened.get("app")
        if app is not None:
            app.extensions["amazon_sync"]["store"].close()


def _plant(arena: Path, name: str, target: Path) -> Path:
    arena.mkdir()
    os.chmod(arena, 0o1777)
    link = arena / name
    link.symlink_to(target)
    return link


@pytest.mark.parametrize("key", _STDIO_KEYS)
def test_planted_symlink_does_not_receive_server_startup_output(key: str, tmp_path: Path) -> None:
    paths = dict(_stdio_paths())
    configured = paths.get(key)
    if configured is None or not _others_can_create(Path(configured).parent):
        return

    original = "VICTIM-FILE-MARKER\n"
    victim = tmp_path / "victim-startup-file"
    victim.write_text(original)
    link = _plant(tmp_path / "sticky-tmp", Path(configured).name, victim)

    out_fd = _launchd_open(link)
    err_fd = _launchd_open(link)
    try:
        _run_serve_startup(out_fd, err_fd, tmp_path / "work")
    finally:
        os.close(out_fd)
        os.close(err_fd)

    found = victim.read_text()
    assert found == original, (
        f"{key} {configured}: opening the planted symlink appended server output "
        f"to the target:\n{found}"
    )


@pytest.mark.parametrize("key", _STDIO_KEYS)
def test_dangling_symlink_does_not_create_the_target(key: str, tmp_path: Path) -> None:
    paths = dict(_stdio_paths())
    configured = paths.get(key)
    if configured is None or not _others_can_create(Path(configured).parent):
        return

    target = tmp_path / "created-through-symlink"
    link = _plant(tmp_path / "sticky-tmp", Path(configured).name, target)
    assert not target.exists()

    out_fd = _launchd_open(link)
    err_fd = _launchd_open(link)
    try:
        _run_serve_startup(out_fd, err_fd, tmp_path / "work")
    finally:
        os.close(out_fd)
        os.close(err_fd)

    assert not target.exists(), (
        f"{key} {configured}: opening the dangling symlink created {target} "
        f"with contents {target.read_text()!r}"
    )


def test_stdio_paths_are_not_writable_by_other_users() -> None:
    """Both streams are configured. A fix that moves only one still fails."""
    paths = dict(_stdio_paths())
    assert set(paths) == set(_STDIO_KEYS)
    plantable = [key for key, value in paths.items() if _others_can_create(Path(value).parent)]
    assert not plantable, (
        "another local user can create "
        + ", ".join(f"{key}={paths[key]}" for key in plantable)
    )
