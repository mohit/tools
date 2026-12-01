"""Security contract for unpacking an Apple Health export zip.

``python3 health_export.py extract`` with no ``--file`` selects the newest ``export*.zip``
in ``~/Downloads`` and ``extract_export`` unpacks it with ``ZipFile.extractall``.
These tests fail while that path has no uncompressed-size cap, no member-count
cap, and no limit on which member names are written.

A fix has to enforce every rule below. Refusal must happen before any output
directory or member file is created, and the size check must use the same open
of the archive that extracts it. Opening the path again can observe a different
file than the one that was checked.

Contract:

* Refuse when the sum of ``ZipInfo.file_size`` is greater than
  ``MAX_UNCOMPRESSED_BYTES``. ``file_size`` is the value ZipFile reports after
  ZIP64 extra fields are parsed, which is the amount extraction will write
  when the compressed bytes expand to the declared size.
* Refuse when the archive contains more than ``MAX_MEMBER_COUNT`` members,
  counting directory entries.
* Write a member only when its name is an expected Apple Health export path
  (see ``_expected_member``). Any other name refuses the whole archive.
* ``extract`` with no ``--file`` must not unpack a Downloads zip in a
  non-interactive run. Passing ``--file`` is the confirmation of that path.
* A small archive of expected names passed with ``--file`` still extracts.
"""

from __future__ import annotations

import builtins
import io
import os
import struct
import subprocess
import sys
import zipfile
from pathlib import Path

import datalake_paths
import health_export
import pytest

# 8 GiB is enough for a multi-year Health export (XML plus route GPX files)
# and is a hard stop for a compressed member that would otherwise expand until
# the disk is full.
MAX_UNCOMPRESSED_BYTES = 8 * 1024**3
MAX_MEMBER_COUNT = 100_000

TOOL_DIR = Path(__file__).resolve().parents[1]
_EOCD_SIG = b"PK\x05\x06"
_CENTRAL_SIG = b"PK\x01\x02"


def _expected_member(name: str) -> bool:
    """Names the extractor is allowed to write. Directory entries included."""
    if name in {"apple_health_export/", "apple_health_export/workout-routes/"}:
        return True
    if name in {"export.xml", "apple_health_export/export.xml", "apple_health_export/export_cda.xml"}:
        return True
    prefix = "apple_health_export/workout-routes/"
    if name.startswith(prefix) and name.count("/") == 2 and name.endswith(".gpx"):
        rest = name[len(prefix) :]
        return rest != "" and "/" not in rest and rest not in {".", ".."}
    return False


def _zip_bytes(
    members: list[tuple[str, bytes]],
    declared: dict[str, int] | None = None,
    *,
    compression: int = zipfile.ZIP_DEFLATED,
) -> bytes:
    """Build a zip. ``declared`` overrides central-directory uncompressed sizes.

    The override is how a fixture states a multi-gigabyte member without
    storing one. ZipFile reports the patched ``file_size``, including ZIP64.
    """
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=compression) as archive:
        for name, payload in members:
            archive.writestr(name, payload)
    data = buffer.getvalue()
    if not declared:
        return data
    return _patch_declared_sizes(data, declared)


def _patch_declared_sizes(data: bytes, declared: dict[str, int]) -> bytes:
    eocd_pos = data.rfind(_EOCD_SIG)
    if eocd_pos < 0 or eocd_pos + 22 > len(data):
        raise AssertionError("fixture zip has no end-of-central-directory record")
    cd_size, cd_off = struct.unpack_from("<II", data, eocd_pos + 12)
    central = data[cd_off : cd_off + cd_size]
    rewritten = bytearray()
    pos = 0
    seen: set[str] = set()
    while pos < len(central):
        if central[pos : pos + 4] != _CENTRAL_SIG:
            raise AssertionError("fixture zip has a truncated central directory")
        name_len, extra_len, comment_len = struct.unpack_from("<HHH", central, pos + 28)
        header = bytearray(central[pos : pos + 46])
        name_start = pos + 46
        name = central[name_start : name_start + name_len]
        extra_start = name_start + name_len
        extra = central[extra_start : extra_start + extra_len]
        comment = central[extra_start + extra_len : extra_start + extra_len + comment_len]
        member_name = name.decode("utf-8")
        if member_name in declared:
            size = declared[member_name]
            seen.add(member_name)
            if size > 0xFFFFFFFF:
                struct.pack_into("<I", header, 24, 0xFFFFFFFF)
                struct.pack_into("<H", header, 6, 45)
                extra = struct.pack("<HHQ", 0x0001, 8, size)
            else:
                struct.pack_into("<I", header, 24, size)
                extra = b""
            struct.pack_into("<H", header, 30, len(extra))
        rewritten += header + name + extra + comment
        pos = extra_start + extra_len + comment_len
    if seen != set(declared):
        missing = set(declared) - seen
        raise AssertionError(f"fixture did not find members to resize: {sorted(missing)}")
    out = bytearray(data[:cd_off] + rewritten + data[cd_off + cd_size :])
    new_eocd = eocd_pos + (len(rewritten) - cd_size)
    struct.pack_into("<I", out, new_eocd + 12, len(rewritten))
    return bytes(out)


def _assert_declared(path: Path, expected: dict[str, int]) -> None:
    with zipfile.ZipFile(path) as archive:
        found = {info.filename: info.file_size for info in archive.infolist()}
    for name, size in expected.items():
        assert found.get(name) == size, f"ZipFile reported {found.get(name)} for {name}, not {size}"


class _ExtractGuard:
    """Count archive opens and any write under the temp root.

    The second read of the archive path replaces its bytes first, so a check
    that opens the path and a later extract that opens it again do not see the
    same file.
    """

    def __init__(self, root: Path, zip_path: Path, replacement: bytes) -> None:
        self.root = root.resolve()
        self.zip_path = zip_path.resolve()
        self.replacement = replacement
        self.reads = 0
        self.writes = 0
        self.write_samples: list[str] = []
        self._open = builtins.open
        self._mkdir = os.mkdir
        self._makedirs = os.makedirs

    def _under_root(self, path: str) -> bool:
        resolved = Path(path).resolve()
        return resolved == self.root or self.root in resolved.parents

    def open(self, file, mode="r", *args, **kwargs):
        if isinstance(file, (str, bytes, os.PathLike)):
            name = os.fspath(file)
            mode_text = mode if isinstance(mode, str) else ""
            writing = any(flag in mode_text for flag in ("w", "a", "x", "+"))
            if Path(name).resolve() == self.zip_path and not writing:
                self.reads += 1
                if self.reads == 2:
                    fd = os.open(self.zip_path, os.O_WRONLY | os.O_TRUNC)
                    try:
                        os.write(fd, self.replacement)
                    finally:
                        os.close(fd)
            elif writing and self._under_root(name):
                self._note_write(f"open {name} mode={mode_text}")
        return self._open(file, mode, *args, **kwargs)

    def mkdir(self, path, mode=0o777, *, dir_fd=None):
        if self._under_root(os.fspath(path)):
            self._note_write(f"mkdir {path}")
        return self._mkdir(path, mode, dir_fd=dir_fd)

    def makedirs(self, name, mode=0o777, exist_ok=False):
        if self._under_root(os.fspath(name)):
            self._note_write(f"makedirs {name}")
        return self._makedirs(name, mode, exist_ok=exist_ok)

    def _note_write(self, sample: str) -> None:
        self.writes += 1
        if len(self.write_samples) < 5:
            self.write_samples.append(sample)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(io, "open", self.open)
        monkeypatch.setattr(builtins, "open", self.open)
        monkeypatch.setattr(os, "mkdir", self.mkdir)
        monkeypatch.setattr(os, "makedirs", self.makedirs)

    def assert_untouched(self) -> None:
        assert self.writes == 0, self.write_samples
        assert self.reads <= 1, f"archive was opened {self.reads} times; the check and the extract saw different bytes"


def _refuse_extract(monkeypatch: pytest.MonkeyPatch, zip_path: Path, output_dir: Path) -> None:
    replacement = _zip_bytes([("apple_health_export/export.xml", b"<HealthData>SWAPPED-MARKER</HealthData>")])
    guard = _ExtractGuard(zip_path.parent, zip_path, replacement)
    guard.install(monkeypatch)
    try:
        result = health_export.extract_export(zip_path, output_dir)
    except SystemExit as exc:
        assert exc.code not in (0, None)
        result = None
    except Exception:
        result = None
    assert result is None
    assert not output_dir.exists()
    guard.assert_untouched()


def _run_extract_command(home: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["HOME"] = str(home)
    # HOME selects ~/Downloads and also relocates Python's user site, which
    # skips .pth-based editable installs. Put the directory of the already
    # imported datalake_paths module on PYTHONPATH so the child can import it.
    module_dir = str(Path(datalake_paths.__file__).resolve().parent)
    entries = [module_dir, *(path for path in sys.path if path)]
    env["PYTHONPATH"] = os.pathsep.join(dict.fromkeys(entries))
    return subprocess.run(
        [sys.executable, "health_export.py", *args],
        cwd=TOOL_DIR,
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )


def _snapshot(root: Path) -> set[Path]:
    return {path.relative_to(root) for path in root.rglob("*")}


def test_extract_export_rejects_declared_uncompressed_size_over_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A few-kilobyte zip whose declared uncompressed size exceeds the cap is not unpacked."""
    name = "apple_health_export/export.xml"
    declared = MAX_UNCOMPRESSED_BYTES + 1
    zip_path = tmp_path / "export.zip"
    zip_path.write_bytes(_zip_bytes([(name, b"<HealthData>BOMB-MARKER</HealthData>")], declared={name: declared}))
    assert zip_path.stat().st_size < 64 * 1024
    _assert_declared(zip_path, {name: declared})

    _refuse_extract(monkeypatch, zip_path, tmp_path / "out")


def test_extract_export_rejects_when_member_sizes_sum_over_cap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Each member can sit under the cap while the archive total does not."""
    xml = "apple_health_export/export.xml"
    cda = "apple_health_export/export_cda.xml"
    xml_size = 5 * 1024**3
    cda_size = 4 * 1024**3
    assert xml_size < MAX_UNCOMPRESSED_BYTES
    assert cda_size < MAX_UNCOMPRESSED_BYTES
    assert xml_size + cda_size > MAX_UNCOMPRESSED_BYTES
    zip_path = tmp_path / "export.zip"
    zip_path.write_bytes(
        _zip_bytes(
            [(xml, b"<HealthData>XML-MARKER</HealthData>"), (cda, b"<ClinicalDocument>CDA-MARKER</ClinicalDocument>")],
            declared={xml: xml_size, cda: cda_size},
        )
    )
    _assert_declared(zip_path, {xml: xml_size, cda: cda_size})

    _refuse_extract(monkeypatch, zip_path, tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_extract_export_rejects_too_many_members(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Member count is capped even when every name is expected and the byte total is small."""
    members = [
        (f"apple_health_export/workout-routes/route-{index}.gpx", b"<gpx/>") for index in range(MAX_MEMBER_COUNT + 1)
    ]
    zip_path = tmp_path / "export.zip"
    zip_path.write_bytes(_zip_bytes(members, compression=zipfile.ZIP_STORED))
    for name, _payload in members:
        assert _expected_member(name)
    with zipfile.ZipFile(zip_path) as archive:
        assert len(archive.infolist()) == MAX_MEMBER_COUNT + 1
        assert sum(info.file_size for info in archive.infolist()) < MAX_UNCOMPRESSED_BYTES

    _refuse_extract(monkeypatch, zip_path, tmp_path / "out")


def test_extract_export_rejects_unexpected_member_without_writing_siblings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unexpected name refuses the archive before the expected sibling is written."""
    zip_path = tmp_path / "export.zip"
    zip_path.write_bytes(
        _zip_bytes(
            [
                ("apple_health_export/export.xml", b"<HealthData>KEEP-MARKER</HealthData>"),
                ("payload.bin", b"UNEXPECTED-MARKER"),
            ]
        )
    )
    assert _expected_member("apple_health_export/export.xml")
    assert not _expected_member("payload.bin")

    _refuse_extract(monkeypatch, zip_path, tmp_path / "out")


def test_extract_export_still_extracts_expected_health_archive(tmp_path: Path) -> None:
    """A normal export of the documented names still unpacks when the caller names the file."""
    xml = b"<HealthData>SAFE-MARKER</HealthData>"
    cda = b"<ClinicalDocument>SAFE-CDA</ClinicalDocument>"
    gpx = b"<gpx>SAFE-ROUTE</gpx>"
    zip_path = tmp_path / "export.zip"
    output_dir = tmp_path / "out"
    zip_path.write_bytes(
        _zip_bytes(
            [
                ("apple_health_export/", b""),
                ("apple_health_export/export.xml", xml),
                ("apple_health_export/export_cda.xml", cda),
                ("apple_health_export/workout-routes/", b""),
                ("apple_health_export/workout-routes/route-1.gpx", gpx),
            ]
        )
    )

    result = health_export.extract_export(zip_path, output_dir)

    assert result == output_dir
    assert (output_dir / "apple_health_export" / "export.xml").read_bytes() == xml
    assert (output_dir / "apple_health_export" / "export_cda.xml").read_bytes() == cda
    assert (output_dir / "apple_health_export" / "workout-routes" / "route-1.gpx").read_bytes() == gpx


def test_readme_extract_command_does_not_unpack_newest_oversize_download(tmp_path: Path) -> None:
    """The documented ``health_export.py extract`` command must not unpack a hostile newest zip."""
    home = tmp_path / "home"
    downloads = home / "Downloads"
    downloads.mkdir(parents=True)
    older = downloads / "export_older.zip"
    newest = downloads / "export_newest.zip"
    unrelated = downloads / "notes.zip"
    older.write_bytes(_zip_bytes([("apple_health_export/export.xml", b"<HealthData>OLDER-MARKER</HealthData>")]))
    newest.write_bytes(
        _zip_bytes(
            [("apple_health_export/export.xml", b"<HealthData>BOMB-MARKER</HealthData>")],
            declared={"apple_health_export/export.xml": MAX_UNCOMPRESSED_BYTES + 1},
        )
    )
    unrelated.write_bytes(_zip_bytes([("notes.txt", b"NOTES-MARKER")]))
    os.utime(older, (1_577_836_800, 1_577_836_800))
    os.utime(newest, (1_609_459_200, 1_609_459_200))
    os.utime(unrelated, (1_640_995_200, 1_640_995_200))
    before = _snapshot(downloads)

    completed = _run_extract_command(home, ["extract"])

    assert "ModuleNotFoundError" not in completed.stderr, completed.stderr
    assert completed.returncode != 0, completed.stdout + completed.stderr
    assert _snapshot(downloads) == before


def test_extract_command_without_file_does_not_unpack_unconfirmed_download(tmp_path: Path) -> None:
    """No ``--file`` and no interactive confirmation: do not unpack even a small expected zip."""
    home = tmp_path / "home"
    downloads = home / "Downloads"
    downloads.mkdir(parents=True)
    export_zip = downloads / "export.zip"
    export_zip.write_bytes(
        _zip_bytes([("apple_health_export/export.xml", b"<HealthData>UNCONFIRMED-MARKER</HealthData>")])
    )
    before = _snapshot(downloads)

    completed = _run_extract_command(home, ["extract"])

    assert "ModuleNotFoundError" not in completed.stderr, completed.stderr
    assert completed.returncode != 0, completed.stdout + completed.stderr
    assert _snapshot(downloads) == before


def test_extract_command_file_rejects_oversize_on_single_open(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``extract --file`` is the confirmed path and still refuses an over-cap archive on one open."""
    name = "apple_health_export/export.xml"
    zip_path = tmp_path / "export.zip"
    zip_path.write_bytes(
        _zip_bytes([(name, b"<HealthData>BOMB-MARKER</HealthData>")], declared={name: MAX_UNCOMPRESSED_BYTES + 1})
    )
    _assert_declared(zip_path, {name: MAX_UNCOMPRESSED_BYTES + 1})
    before = _snapshot(tmp_path)
    replacement = _zip_bytes([("apple_health_export/export.xml", b"<HealthData>SWAPPED-MARKER</HealthData>")])
    guard = _ExtractGuard(tmp_path, zip_path, replacement)
    guard.install(monkeypatch)
    devnull = guard._open(os.devnull)
    monkeypatch.setattr(sys, "stdin", devnull)
    monkeypatch.setattr(sys, "argv", ["health_export.py", "extract", "--file", str(zip_path)])

    with pytest.raises(SystemExit) as caught:
        health_export.main()

    assert caught.value.code not in (0, None)
    assert _snapshot(tmp_path) == before
    guard.assert_untouched()
