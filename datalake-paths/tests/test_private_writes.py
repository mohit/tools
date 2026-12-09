"""Owner-only modes for files and directories created by the shared writer.

These tests fail while ``atomic_output`` discards the mode-0600 file from
``mkstemp`` and lets the real write create the path again. With a permissive
umask that second create is group- and world-readable, and new parent
directories are group- and world-searchable.
"""

from __future__ import annotations

import os
import stat
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import datalake_paths as dp


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _assert_owner_only_file(testcase: unittest.TestCase, path: Path) -> None:
    testcase.assertEqual(_mode(path), 0o600, f"{path} is {oct(_mode(path))}")


def _assert_new_directories_owner_only(testcase: unittest.TestCase, root: Path, target: Path) -> None:
    current = target.parent
    while current != root:
        testcase.assertEqual(_mode(current), 0o700, f"{current} is {oct(_mode(current))}")
        current = current.parent


class PrivateAtomicWritesTest(unittest.TestCase):
    def setUp(self) -> None:
        self._previous_umask = os.umask(0)
        # A world-searchable base stands in for a datalake root the writer did not create.
        base = Path("/tmp") / f"datalake-private-writes-{os.getpid()}-{id(self)}"
        base.mkdir(parents=True, exist_ok=True)
        os.chmod(base, 0o755)
        self.base = base

    def tearDown(self) -> None:
        os.umask(self._previous_umask)
        if self.base.exists():
            for child in sorted(self.base.rglob("*"), reverse=True):
                if child.is_file() or child.is_symlink():
                    child.unlink()
                else:
                    child.rmdir()
            self.base.rmdir()

    def test_atomic_write_bytes_stays_owner_only_under_permissive_umask(self) -> None:
        target = self.base / "raw" / "example" / "blob.bin"
        dp.atomic_write_bytes(target, b"example-bytes")
        _assert_owner_only_file(self, target)
        _assert_new_directories_owner_only(self, self.base, target)

    def test_atomic_write_text_stays_owner_only_under_permissive_umask(self) -> None:
        target = self.base / "state" / "example" / "note.txt"
        dp.atomic_write_text(target, "example text\n")
        _assert_owner_only_file(self, target)
        _assert_new_directories_owner_only(self, self.base, target)
        self.assertEqual(target.read_text(encoding="utf-8"), "example text\n")

    def test_atomic_append_text_stays_owner_only_under_permissive_umask(self) -> None:
        target = self.base / "raw" / "example" / "log.ndjson"
        dp.atomic_append_text(target, '{"id": 1}\n')
        _assert_owner_only_file(self, target)
        _assert_new_directories_owner_only(self, self.base, target)

    def test_umask_022_does_not_widen_atomic_write_text(self) -> None:
        os.umask(0o022)
        target = self.base / "calendar" / "Personal" / "2020-01-01.json"
        dp.atomic_write_text(target, '{"summary": "Synthetic appointment"}\n')
        _assert_owner_only_file(self, target)
        _assert_new_directories_owner_only(self, self.base, target)


if __name__ == "__main__":
    unittest.main()
