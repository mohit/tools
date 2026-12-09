import argparse
import re
import sys
import webbrowser
import zipfile
from datetime import UTC, datetime
from pathlib import Path

from config import CURATED_ROOT, RAW_ROOT, STATE_ROOT, require_datalake  # noqa: F401
from datalake_paths import atomic_output

DEFAULT_RAW_BASE = RAW_ROOT
DEFAULT_RAW_ROOT = DEFAULT_RAW_BASE / "apple-music"
DEFAULT_DOWNLOADS = Path.home() / "Downloads"
PRIVACY_EXPORT_URL = "https://privacy.apple.com/account"

MAX_DECOMPRESSED_BYTES = 1024**3
READ_CHUNK_BYTES = 1024 * 1024
APPLE_EXPORT_ZIP_NAME = re.compile(
    r"Apple Media Services information( Part \d+ of \d+)?( \(\d+\))?\.zip",
    re.IGNORECASE,
)


def _find_latest_zip(downloads_dir: Path) -> Path | None:
    """Return the newest zip in *downloads_dir* named like Apple's privacy export.

    Any other zip in Downloads is ignored; pass ``--zip-file`` to use one.
    """
    candidates = [
        path
        for path in downloads_dir.glob("*.zip")
        if APPLE_EXPORT_ZIP_NAME.fullmatch(path.name) and path.is_file()
    ]
    candidates.sort(key=lambda path: path.stat().st_mtime, reverse=True)
    return candidates[0] if candidates else None


def _is_play_activity_csv_name(name: str) -> bool:
    if not name.lower().endswith(".csv"):
        return False
    normalized = re.sub(r"[^a-z0-9]+", " ", Path(name).stem.lower())
    return bool(re.search(r"\bplay\b.*\bactivity\b", normalized))


def _copy_member_bounded(zf: zipfile.ZipFile, info: zipfile.ZipInfo, out_path: Path) -> None:
    """Stream *info* to *out_path*, refusing once it decompresses past the ceiling.

    The declared size in the zip header is untrusted, so the running total of
    decompressed bytes is what enforces the limit. Output is published
    atomically, so a refused member leaves no file and never replaces one.
    """
    limit = MAX_DECOMPRESSED_BYTES
    too_large = OSError(
        f"Refusing to extract {info.filename!r}: decompressed size exceeds {limit} bytes."
    )
    if info.file_size > limit:
        raise too_large

    with atomic_output(out_path) as tmp, zf.open(info) as src, tmp.open("wb") as dst:
        total = 0
        while chunk := src.read(READ_CHUNK_BYTES):
            total += len(chunk)
            if total > limit:
                raise too_large
            dst.write(chunk)


def _extract_play_activity(zip_path: Path, output_root: Path) -> Path:
    stamp = datetime.now(UTC).strftime("%Y%m%d")
    target_dir = output_root / stamp

    extracted = None
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            if _is_play_activity_csv_name(info.filename):
                out_path = target_dir / Path(info.filename).name
                _copy_member_bounded(zf, info, out_path)
                extracted = out_path
                break

    if not extracted:
        raise FileNotFoundError(
            "Could not find a Play Activity CSV in the Apple privacy export zip. "
            "Expected a file name containing play and activity (space/underscore/hyphen variants supported)."
        )

    return extracted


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
        help=(
            "Extract Play Activity CSV from the provided zip, or from the newest "
            "'Apple Media Services information*.zip' in the downloads directory."
        ),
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
            raise FileNotFoundError(
                f"No 'Apple Media Services information*.zip' found in {downloads_dir}. "
                "Pass --zip-file to extract from a zip with another name."
            )
        if not selected_zip.exists():
            raise FileNotFoundError(f"Zip file not found: {selected_zip}")

        extracted = _extract_play_activity(selected_zip, raw_root)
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
    except (OSError, zipfile.BadZipFile, KeyError) as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from exc
