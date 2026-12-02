#!/usr/bin/env python3
"""
Apple Health Data Exporter

This script helps export health data from Apple Health on macOS.
It can trigger exports via AppleScript and parse the resulting XML data.
"""

import contextlib
import os
import shutil
import stat
import subprocess
import sys
import zipfile
import zlib
from datetime import UTC, datetime
from pathlib import Path

import datalake_paths as dp

# A multi-year Health export (XML plus workout routes) fits well under these;
# anything larger is refused before a single byte is written.
MAX_UNCOMPRESSED_BYTES = 8 * 1024**3
MAX_MEMBER_COUNT = 100_000
# Free space that must remain after extraction so later writes still succeed.
FREE_SPACE_RESERVE_BYTES = 1024**3
_COPY_CHUNK = 1024 * 1024

_EXPECTED_DIRS = frozenset({
    "apple_health_export/",
    "apple_health_export/workout-routes/",
    "apple_health_export/electrocardiograms/",
    "apple_health_export/clinical-records/",
})
_EXPECTED_FILES = frozenset({
    "export.xml",
    "apple_health_export/export.xml",
    "apple_health_export/export_cda.xml",
})
# Directory -> file suffix allowed for its direct (non-nested) children.
_EXPECTED_CHILDREN = {
    "apple_health_export/workout-routes/": ".gpx",
    "apple_health_export/electrocardiograms/": ".csv",
    "apple_health_export/clinical-records/": ".json",
}


class UnsafeArchive(ValueError):
    """The archive is refused before anything is extracted."""


def trigger_health_export(output_dir=None):
    """
    Trigger Apple Health export using AppleScript automation.

    This will open Health.app and attempt to navigate to the export function.
    Note: You'll still need to manually confirm the export dialog.
    """
    if output_dir is None:
        output_dir = Path.home() / "Downloads"

    applescript = '''
    tell application "Health"
        activate
    end tell

    display notification "Please export your health data manually:" with title "Health Export"
    display notification "1. Click your profile icon (top right)" with title "Step 1"
    display notification "2. Scroll down and tap 'Export All Health Data'" with title "Step 2"
    display notification "3. Save the export.zip file" with title "Step 3"
    '''

    try:
        subprocess.run(['osascript', '-e', applescript], check=True)
        print("Health.app opened. Please manually export your data:")
        print("  1. Click your profile icon (top right)")
        print("  2. Scroll down and click 'Export All Health Data'")
        print("  3. Save the export.zip file")
        print(f"\nSuggested save location: {output_dir}")
        return True
    except subprocess.CalledProcessError as e:
        print(f"Error opening Health.app: {e}", file=sys.stderr)
        return False
    except FileNotFoundError:
        print("Error: osascript not found. Are you running on macOS?", file=sys.stderr)
        return False


def find_health_export(search_dir=None):
    """
    Find the most recent Apple Health export.zip file.
    """
    if search_dir is None:
        search_dir = Path.home() / "Downloads"

    search_path = Path(search_dir)
    export_files = list(search_path.glob("export*.zip"))

    if not export_files:
        return None

    # Return the most recently modified file
    most_recent = max(export_files, key=lambda p: p.stat().st_mtime)
    return most_recent


def file_identity(st):
    """Fields that change if the file at a path is replaced or rewritten."""
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def _open_archive(zip_path, expected_identity=None):
    """Open *zip_path* once, as a regular file, and return the binary handle.

    O_NONBLOCK keeps a FIFO planted under the export name from blocking the
    open; it has no effect on the regular file that is accepted.
    """
    fd = os.open(zip_path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise UnsafeArchive(f"{zip_path} is not a regular file")
        if expected_identity is not None and file_identity(st) != expected_identity:
            raise UnsafeArchive(f"{zip_path} changed after it was confirmed")
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _is_expected_member(name):
    if name in _EXPECTED_DIRS or name in _EXPECTED_FILES:
        return True
    for prefix, suffix in _EXPECTED_CHILDREN.items():
        if not name.startswith(prefix):
            continue
        rest = name[len(prefix):]
        return (
            rest.endswith(suffix)
            and len(rest) > len(suffix)
            and "/" not in rest
            and "\\" not in rest
            and "\x00" not in rest
        )
    return False


def _existing_ancestor(path):
    path = Path(path).absolute()
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


def _validate_members(zip_ref, output_dir):
    """Return the members to extract, or raise UnsafeArchive."""
    members = zip_ref.infolist()
    if len(members) > MAX_MEMBER_COUNT:
        raise UnsafeArchive(
            f"archive has {len(members)} members; the limit is {MAX_MEMBER_COUNT}"
        )
    total = 0
    for info in members:
        if not _is_expected_member(info.filename):
            raise UnsafeArchive(
                f"unexpected member {info.filename!r}; not an Apple Health export"
            )
        if info.flag_bits & 0x1:
            raise UnsafeArchive(f"member {info.filename!r} is encrypted")
        total += info.file_size
    if total > MAX_UNCOMPRESSED_BYTES:
        raise UnsafeArchive(
            f"archive expands to {total} bytes; the limit is {MAX_UNCOMPRESSED_BYTES}"
        )
    free = shutil.disk_usage(_existing_ancestor(output_dir)).free
    if total + FREE_SPACE_RESERVE_BYTES > free:
        raise UnsafeArchive(
            f"archive expands to {total} bytes, which would leave less than "
            f"{FREE_SPACE_RESERVE_BYTES} of the {free} free bytes"
        )
    return members


def _copy_member(zip_ref, info, target):
    """Write one member, never more than its declared size."""
    written = 0
    with zip_ref.open(info) as src, open(target, "wb") as dst:
        while True:
            chunk = src.read(_COPY_CHUNK)
            if not chunk:
                break
            written += len(chunk)
            if written > info.file_size:
                raise UnsafeArchive(
                    f"member {info.filename!r} expands past its declared size"
                )
            dst.write(chunk)
    if written != info.file_size:
        raise zipfile.BadZipFile(f"member {info.filename!r} is truncated")


def _remove_partial(output_dir, created_output_dir, written):
    if created_output_dir:
        shutil.rmtree(output_dir, ignore_errors=True)
        return
    for path in reversed(written):
        with contextlib.suppress(OSError):
            if path.is_dir():
                path.rmdir()
            else:
                path.unlink()


def extract_export(zip_path, output_dir=None, expected_identity=None):
    """
    Extract the Apple Health export.zip file.

    The archive is opened once. Its member names, member count, total
    uncompressed size and the free disk space are checked on that open handle
    before any directory or file is created, and extraction reads the same
    handle. When *expected_identity* is given (see ``file_identity``), the
    opened file must still be the one the user confirmed.
    """
    zip_path = Path(zip_path)

    if output_dir is None:
        output_dir = zip_path.parent / f"apple_health_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    output_dir = Path(output_dir)

    try:
        handle = _open_archive(zip_path, expected_identity)
    except FileNotFoundError:
        print(f"Error: Export file not found: {zip_path}", file=sys.stderr)
        return None
    except (OSError, UnsafeArchive) as e:
        print(f"Error: refusing to extract {zip_path}: {e}", file=sys.stderr)
        return None

    created_output_dir = False
    written = []
    with handle:
        try:
            with zipfile.ZipFile(handle, 'r') as zip_ref:
                members = _validate_members(zip_ref, output_dir)

                print(f"Extracting {zip_path} to {output_dir}...")
                created_output_dir = not output_dir.exists()
                output_dir.mkdir(exist_ok=True)

                for info in members:
                    target = output_dir.joinpath(*info.filename.rstrip("/").split("/"))
                    for parent in reversed(target.parents):
                        if parent != output_dir and output_dir in parent.parents and not parent.exists():
                            parent.mkdir()
                            written.append(parent)
                    if info.is_dir():
                        if not target.exists():
                            target.mkdir()
                            written.append(target)
                        continue
                    written.append(target)
                    _copy_member(zip_ref, info, target)
        except UnsafeArchive as e:
            print(f"Error: refusing to extract {zip_path}: {e}", file=sys.stderr)
            _remove_partial(output_dir, created_output_dir, written)
            return None
        except (OSError, EOFError, RuntimeError, NotImplementedError,
                zipfile.BadZipFile, zlib.error) as e:
            print(f"Error extracting file: {e}", file=sys.stderr)
            _remove_partial(output_dir, created_output_dir, written)
            return None

    print(f"Extraction complete: {output_dir}")
    return output_dir


def confirm_export(zip_path):
    """Ask the user to confirm an auto-selected export.

    Returns the confirmed file's identity, or None when the run is not
    interactive or the user declines. An auto-selected Downloads file can be
    any download that matches ``export*.zip``, so it is never unpacked without
    a person naming or confirming it.
    """
    if not sys.stdin or not sys.stdin.isatty():
        print(
            f"Found {zip_path}, but extract without --file needs an interactive "
            f"confirmation.\nRe-run with: --file {zip_path}",
            file=sys.stderr,
        )
        return None
    try:
        st = os.stat(zip_path, follow_symlinks=False)
    except OSError as e:
        print(f"Error: cannot read {zip_path}: {e}", file=sys.stderr)
        return None
    if not stat.S_ISREG(st.st_mode):
        print(f"Error: {zip_path} is not a regular file", file=sys.stderr)
        return None
    modified = datetime.fromtimestamp(st.st_mtime).strftime('%Y-%m-%d %H:%M:%S')
    try:
        answer = input(
            f"Extract {zip_path} ({st.st_size} bytes, modified {modified})? [y/N] "
        )
    except EOFError:
        answer = ""
    if answer.strip().lower() not in ("y", "yes"):
        print("Not extracting.", file=sys.stderr)
        return None
    return file_identity(st)


def get_export_info(export_dir):
    """
    Get information about an extracted Apple Health export.
    """
    export_dir = Path(export_dir)

    if not export_dir.exists():
        print(f"Error: Directory not found: {export_dir}", file=sys.stderr)
        return None

    # Look for the main export.xml file
    xml_file = export_dir / "apple_health_export" / "export.xml"
    if not xml_file.exists():
        # Try alternate location
        xml_file = export_dir / "export.xml"

    if not xml_file.exists():
        print(f"Error: export.xml not found in {export_dir}", file=sys.stderr)
        return None

    # Get file size
    file_size_mb = xml_file.stat().st_size / (1024 * 1024)

    info = {
        'xml_file': xml_file,
        'size_mb': file_size_mb,
        'export_dir': export_dir
    }

    print("\nExport Information:")
    print(f"  Location: {xml_file}")
    print(f"  Size: {file_size_mb:.2f} MB")

    return info


# ---------------------------------------------------------------------------
# Staleness detection
# ---------------------------------------------------------------------------

# Files that must exist and be fresh in the raw data lake directory.
_FRESHNESS_FILES = [
    "health_workouts.parquet",
    "health_records.parquet",
    "export.xml",
]

_ACTION_MESSAGE = """
To refresh your Apple Health data:
  1. On your iPhone, go to: Settings → Privacy & Security → Health → Export All Health Data
     OR visit https://privacy.apple.com and request an Apple Health export.
  2. Once the export.zip arrives, run:
       health-export extract --file <path/to/export.zip>
  3. Then re-run your ingestion pipeline to rebuild the Parquet files.
"""


def check_freshness(data_dir=None, threshold_days=30):
    """Check whether key Apple Health data files are fresh.

    Inspects the mtime of each file listed in *_FRESHNESS_FILES* inside
    *data_dir* and reports any file whose age exceeds *threshold_days*.

    Args:
        data_dir: Directory containing the raw Apple Health files.
                  Defaults to ``$DATALAKE_ROOT/raw/apple-health/``.
        threshold_days: Maximum acceptable age in days (default 30).

    Returns:
        list[dict]: One entry per *stale* file, each with keys
                    ``name``, ``path``, ``age_days``, ``mtime``.
                    Empty list means all files are fresh (or the directory
                    does not exist yet).
    """
    if data_dir is None:
        data_dir = dp.configured_root() / "raw" / "apple-health"
    data_dir = Path(data_dir)

    if not data_dir.exists():
        print(
            f"Warning: data directory not found: {data_dir}\n"
            "Treating all required files as missing (stale).",
            file=sys.stderr,
        )
        return [
            {
                "name": filename,
                "path": data_dir / filename,
                "age_days": float("inf"),
                "mtime": "(missing)",
            }
            for filename in _FRESHNESS_FILES
        ]

    now = datetime.now(tz=UTC)
    stale = []

    for filename in _FRESHNESS_FILES:
        fpath = data_dir / filename
        if not fpath.exists():
            stale.append(
                {
                    "name": filename,
                    "path": fpath,
                    "age_days": float("inf"),
                    "mtime": "(missing)",
                }
            )
        else:
            mtime = datetime.fromtimestamp(fpath.stat().st_mtime, tz=UTC)
            age_days = (now - mtime).days
            if age_days > threshold_days:
                stale.append(
                    {
                        "name": filename,
                        "path": fpath,
                        "age_days": age_days,
                        "mtime": mtime.strftime("%Y-%m-%d"),
                    }
                )

    return stale


def print_freshness_report(stale_files, threshold_days=30, data_dir=None):
    """Print a human-readable freshness report and return True if all fresh.

    Args:
        stale_files: List returned by :func:`check_freshness`.
        threshold_days: Threshold used for the check (for display only).
        data_dir: Directory that was checked (for display only).

    Returns:
        bool: ``True`` if *stale_files* is empty (everything is fresh),
              ``False`` otherwise.
    """
    if not stale_files:
        print("✓ All Apple Health data files are fresh.")
        return True

    print(
        f"\n⚠️  Apple Health data is STALE (threshold: {threshold_days} days)\n"
    )
    print(f"  {'File':<32} {'Last modified':<14} {'Age':>6}")
    print(f"  {'-'*32} {'-'*14} {'-'*6}")
    for entry in stale_files:
        age = (
            f"{int(entry['age_days'])}d"
            if entry["age_days"] != float("inf")
            else "MISSING"
        )
        print(f"  {entry['name']:<32} {entry['mtime']:<14} {age:>6}")

    print(_ACTION_MESSAGE)
    return False


def main():
    """Main entry point for the health export tool."""
    import argparse

    parser = argparse.ArgumentParser(
        description='Export and manage Apple Health data on macOS'
    )
    parser.add_argument(
        'command',
        choices=['export', 'extract', 'info', 'find', 'check-freshness'],
        help='Command to run'
    )
    parser.add_argument(
        '--file',
        help='Path to export.zip file (for extract/info commands)'
    )
    parser.add_argument(
        '--dir',
        help='Directory to search or output directory'
    )
    parser.add_argument(
        '--threshold-days',
        type=int,
        default=30,
        metavar='DAYS',
        help='Staleness threshold in days for check-freshness (default: 30)'
    )

    args = parser.parse_args()

    if args.command == 'export':
        trigger_health_export(args.dir)

    elif args.command == 'find':
        export_file = find_health_export(args.dir)
        if export_file:
            print(f"Found export file: {export_file}")
            print(f"Modified: {datetime.fromtimestamp(export_file.stat().st_mtime)}")
        else:
            print("No export file found")
            sys.exit(1)

    elif args.command == 'extract':
        expected_identity = None
        if not args.file:
            # Try to find it automatically
            args.file = find_health_export(args.dir)
            if not args.file:
                print("Error: No export file specified and none found automatically")
                print("Use --file to specify the export.zip location")
                sys.exit(1)
            expected_identity = confirm_export(args.file)
            if expected_identity is None:
                sys.exit(1)

        extract_dir = extract_export(args.file, args.dir, expected_identity)
        if not extract_dir:
            sys.exit(1)
        get_export_info(extract_dir)

    elif args.command == 'info':
        if not args.dir:
            print("Error: --dir required for info command")
            sys.exit(1)
        get_export_info(args.dir)

    elif args.command == 'check-freshness':
        stale = check_freshness(
            data_dir=args.dir,
            threshold_days=args.threshold_days,
        )
        fresh = print_freshness_report(
            stale,
            threshold_days=args.threshold_days,
            data_dir=args.dir,
        )
        if not fresh:
            sys.exit(1)


if __name__ == '__main__':
    main()
