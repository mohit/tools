import argparse
import os
import re
import shutil
import stat
import sys
import webbrowser
import zipfile
import zlib
from datetime import UTC, datetime
from pathlib import Path

import datalake_paths as dp
from config import CURATED_ROOT, RAW_ROOT, STATE_ROOT, require_datalake  # noqa: F401

DEFAULT_RAW_BASE = RAW_ROOT
DEFAULT_RAW_ROOT = DEFAULT_RAW_BASE / "apple-music"
DEFAULT_DOWNLOADS = Path.home() / "Downloads"
PRIVACY_EXPORT_URL = "https://privacy.apple.com/account"

# A Play Activity CSV covering many years of listening stays far below this;
# a larger declared size is refused before anything is written.
MAX_PLAY_ACTIVITY_BYTES = 4 * 1024**3
# Free space that must remain after extraction so later datalake writes still succeed.
FREE_SPACE_RESERVE_BYTES = 1024**3
_COPY_CHUNK = 1024 * 1024


class UnsafeArchive(ValueError):
    """The zip is refused before the Play Activity CSV is written."""


def _find_latest_zip(downloads_dir: Path) -> Path | None:
    zips = sorted(downloads_dir.glob("*.zip"), key=lambda path: path.stat().st_mtime, reverse=True)
    return zips[0] if zips else None


def _is_play_activity_csv_name(name: str) -> bool:
    if not name.lower().endswith(".csv"):
        return False
    normalized = re.sub(r"[^a-z0-9]+", " ", Path(name).stem.lower())
    return bool(re.search(r"\bplay\b.*\bactivity\b", normalized))


def _file_identity(st: os.stat_result) -> tuple[int, int, int, int]:
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def _open_zip(zip_path: Path, expected_identity: tuple[int, int, int, int] | None):
    """Open *zip_path* once as a regular file; O_NONBLOCK keeps a FIFO from blocking."""
    fd = os.open(zip_path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise UnsafeArchive(f"{zip_path} is not a regular file")
        if expected_identity is not None and _file_identity(st) != expected_identity:
            raise UnsafeArchive(f"{zip_path} changed after it was confirmed")
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _existing_ancestor(path: Path) -> Path:
    path = path.absolute()
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


def _extract_play_activity(
    zip_path: Path,
    output_root: Path,
    expected_identity: tuple[int, int, int, int] | None = None,
) -> Path:
    stamp = datetime.now(UTC).strftime("%Y%m%d")
    target_dir = output_root / stamp

    with _open_zip(zip_path, expected_identity) as handle, zipfile.ZipFile(handle, "r") as zf:
        info = next(
            (i for i in zf.infolist() if not i.is_dir() and _is_play_activity_csv_name(i.filename)),
            None,
        )
        if info is None:
            raise FileNotFoundError(
                "Could not find a Play Activity CSV in the Apple privacy export zip. "
                "Expected a file name containing play and activity (space/underscore/hyphen variants supported)."
            )
        if info.flag_bits & 0x1:
            raise UnsafeArchive(f"{info.filename!r} is encrypted")
        if info.file_size > MAX_PLAY_ACTIVITY_BYTES:
            raise UnsafeArchive(
                f"{info.filename!r} expands to {info.file_size} bytes; "
                f"the limit is {MAX_PLAY_ACTIVITY_BYTES}"
            )
        free = shutil.disk_usage(_existing_ancestor(target_dir)).free
        if info.file_size + FREE_SPACE_RESERVE_BYTES > free:
            raise UnsafeArchive(
                f"{info.filename!r} expands to {info.file_size} bytes, which would leave "
                f"less than {FREE_SPACE_RESERVE_BYTES} of the {free} free bytes"
            )

        out_path = target_dir / Path(info.filename).name
        written = 0
        with dp.atomic_output(out_path) as tmp, zf.open(info) as src, tmp.open("wb") as dst:
            while chunk := src.read(_COPY_CHUNK):
                written += len(chunk)
                if written > info.file_size:
                    raise UnsafeArchive(f"{info.filename!r} expands past its declared size")
                dst.write(chunk)
            if written != info.file_size:
                raise zipfile.BadZipFile(f"{info.filename!r} is truncated")

    return out_path


def _confirm_zip(zip_path: Path) -> tuple[int, int, int, int] | None:
    """Ask before using an auto-selected Downloads zip; return its identity if confirmed."""
    if not sys.stdin or not sys.stdin.isatty():
        print(
            f"Found {zip_path}, but --extract without --zip-file needs an interactive "
            f"confirmation.\nRe-run with: --zip-file {zip_path}",
            file=sys.stderr,
        )
        return None
    st = os.stat(zip_path, follow_symlinks=False)
    if not stat.S_ISREG(st.st_mode):
        print(f"{zip_path} is not a regular file", file=sys.stderr)
        return None
    modified = datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S")
    try:
        answer = input(f"Extract Play Activity from {zip_path} ({st.st_size} bytes, modified {modified})? [y/N] ")
    except EOFError:
        answer = ""
    if answer.strip().lower() not in ("y", "yes"):
        print("Not extracting.", file=sys.stderr)
        return None
    return _file_identity(st)


def _open_privacy_portal(use_selenium: bool) -> None:
    if not use_selenium:
        webbrowser.open(PRIVACY_EXPORT_URL)
        return

    try:
        from selenium import webdriver
        from selenium.webdriver.chrome.options import Options
    except ImportError:
        print("Selenium not installed; opening browser with default webbrowser module.")
        webbrowser.open(PRIVACY_EXPORT_URL)
        return

    options = Options()
    # Keep browser visible for interactive login/2FA.
    driver = webdriver.Chrome(options=options)
    driver.get(PRIVACY_EXPORT_URL)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Helper for Apple privacy export workflow. Opens privacy.apple.com and optionally "
            "extracts Apple Music Play Activity CSV from a downloaded zip."
        )
    )
    parser.add_argument("--raw-root", type=Path, default=Path(str(DEFAULT_RAW_ROOT)))
    parser.add_argument("--downloads-dir", type=Path, default=Path(str(DEFAULT_DOWNLOADS)))
    parser.add_argument(
        "--zip-file",
        type=Path,
        default=None,
        help="Path to a downloaded privacy export zip (skip browser step).",
    )
    parser.add_argument(
        "--open-browser",
        action="store_true",
        help="Open privacy.apple.com to start a manual export request.",
    )
    parser.add_argument(
        "--use-selenium",
        action="store_true",
        help="Try Selenium to open browser; falls back to webbrowser if unavailable.",
    )
    parser.add_argument(
        "--extract",
        action="store_true",
        help="Extract Play Activity CSV from the provided zip or latest Downloads zip.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    require_datalake()

    raw_root = Path(args.raw_root).expanduser()
    downloads_dir = Path(args.downloads_dir).expanduser()
    zip_file = Path(args.zip_file).expanduser() if args.zip_file else None

    if args.open_browser:
        _open_privacy_portal(use_selenium=args.use_selenium)
        print(
            "Opened privacy.apple.com. Complete login + export request manually. "
            "When Apple emails your export zip, re-run with --extract."
        )

    if args.extract:
        selected_zip = zip_file or _find_latest_zip(downloads_dir)
        if not selected_zip:
            raise FileNotFoundError(f"No zip file found in {downloads_dir}")
        if not selected_zip.exists():
            raise FileNotFoundError(f"Zip file not found: {selected_zip}")
        expected_identity = None
        if zip_file is None:
            expected_identity = _confirm_zip(selected_zip)
            if expected_identity is None:
                raise SystemExit(1)

        extracted = _extract_play_activity(selected_zip, raw_root, expected_identity)
        print(f"Extracted Play Activity CSV: {extracted}")
        print("Next step: run apple_music_processor.py to refresh curated parquet.")

    if not args.open_browser and not args.extract:
        print(
            "Nothing to do. Use --open-browser, --extract, or both.\n"
            "Example:\n"
            "  python apple_music_export_helper.py --open-browser\n"
            "  python apple_music_export_helper.py --extract"
        )
        raise SystemExit(1)


if __name__ == "__main__":
    try:
        main()
    except (OSError, zipfile.BadZipFile, KeyError, ValueError, RuntimeError, EOFError, zlib.error) as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from exc
