"""Curated listening history must be owner-only after it is written.

These tests run the real writers with umask 022 (the macOS default: files 0644,
directories 0755) and a second local account. They fail while a writer leaves
the output directory or files readable by that account.
"""

from __future__ import annotations

import importlib.util
import os
import stat
import subprocess
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import apple_music_export_helper
import apple_music_musickit_sync
import apple_music_processor
import duckdb
import export_apple_music
import generate_lastfm_vibe_playlists as vibe_playlists
import ingest_apple_music
import ingest_historical
import pyarrow.parquet as pq
import pytest

_LASTFM_PATH = Path(__file__).resolve().parents[1] / "scripts" / "lastfm_ingest.py"
_LASTFM_SPEC = importlib.util.spec_from_file_location("lastfm_ingest", _LASTFM_PATH)
assert _LASTFM_SPEC and _LASTFM_SPEC.loader
lastfm_ingest = importlib.util.module_from_spec(_LASTFM_SPEC)
_LASTFM_SPEC.loader.exec_module(lastfm_ingest)

TRACK = "Example Track"
ARTIST = "Alex Example"
ALBUM = "Example Album"
PLAY_COUNT = 4
PLAYED_AT = "2020-01-01T00:00:00Z"
UTS = 1577836800  # 2020-01-01T00:00:00Z


@pytest.fixture
def usual_umask() -> None:
    """macOS's default umask. Restored so later tests keep the process default."""
    previous = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(previous)


def _chmod(path: Path, mode: int) -> None:
    os.chmod(path, mode)


def _prepare_existing_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    _chmod(path, 0o755)


def _expose_above(path: Path) -> None:
    """Make directories above *path* traversable when this user owns them.

    *path* itself is not changed. A private pytest temp directory must not be
    what stops the other account; the output's own mode has to.
    """
    current = path.parent
    while current != Path("/") and str(current).startswith("/tmp"):
        if current.stat().st_uid == os.getuid():
            _chmod(current, stat.S_IMODE(current.stat().st_mode) | 0o755)
        current = current.parent


def _as_other(argv: list[str]) -> subprocess.CompletedProcess[bytes]:
    proc = subprocess.run(
        ["sudo", "-n", "-u", "nobody", *argv],
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0 and b"sudo" in proc.stderr.lower():
        raise AssertionError("could not run the other local account: " + proc.stderr.decode(errors="replace"))
    return proc


def _other_read(path: Path) -> subprocess.CompletedProcess[bytes]:
    return _as_other(["/bin/cat", str(path)])


def _other_list(path: Path) -> subprocess.CompletedProcess[bytes]:
    return _as_other(["/bin/ls", str(path)])


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _assert_owner_only_file(path: Path) -> None:
    mode = _mode(path)
    size = path.stat().st_size
    _expose_above(path)
    read = _other_read(path)
    leaked = read.returncode == 0 and len(read.stdout) == size and size > 0
    assert mode == 0o600 and not leaked, (
        f"{path} mode {oct(mode)} size {size}; other account cat exit {read.returncode} read {len(read.stdout)} bytes"
    )


def _assert_private_output(root: Path) -> None:
    """Require *root* to be 0700 and every file under it 0600.

    Ancestors of *root* are made traversable first. Nothing inside *root* is
    chmod'd, so a later fix has to change the writer rather than this test.
    """
    files = [path for path in root.rglob("*") if path.is_file()]
    assert files, f"{root} has no files"
    dir_mode = _mode(root)
    file_modes = {path: _mode(path) for path in files}
    file_sizes = {path: path.stat().st_size for path in files}
    _expose_above(root)
    listed = _other_list(root)
    problems: list[str] = []
    if dir_mode != 0o700 or listed.returncode == 0:
        problems.append(
            f"{root} mode {oct(dir_mode)}; other account ls exit {listed.returncode} stdout {listed.stdout!r}"
        )
    for path in files:
        read = _other_read(path)
        leaked = read.returncode == 0 and len(read.stdout) == file_sizes[path] and file_sizes[path] > 0
        if file_modes[path] != 0o600 or leaked:
            problems.append(
                f"{path} mode {oct(file_modes[path])} size {file_sizes[path]}; "
                f"other account cat exit {read.returncode} read {len(read.stdout)} bytes"
            )
    assert not problems, "\n".join(problems)


def _library_rows(root: Path) -> list[tuple]:
    glob = str(root / "year=*" / "month=*" / "*.parquet")
    con = duckdb.connect()
    try:
        return con.sql(
            f"""
            SELECT track, artist, album, play_count
            FROM read_parquet('{glob}', hive_partitioning=true)
            ORDER BY track
            """
        ).fetchall()
    finally:
        con.close()


@pytest.mark.parametrize("precreate", [False, True])
def test_library_ingest_curated_parquet_is_owner_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    usual_umask: None,
    precreate: bool,
) -> None:
    """Documented `ingest_apple_music.py` path: JSONL history to partitioned Parquet."""
    jsonl = tmp_path / "apple_music_history.jsonl"
    jsonl.write_text(
        f'{{"name":"{TRACK}","artist":"{ARTIST}","album":"{ALBUM}","play_count":{PLAY_COUNT},'
        f'"played_at":"{PLAYED_AT}","source":"apple_music_library"}}\n'
    )
    curated = tmp_path / "datalake" / "curated" / "apple_music" / "library"
    if precreate:
        _prepare_existing_dir(curated)
    else:
        _prepare_existing_dir(curated.parent)
    catalog = tmp_path / "datalake" / "catalog" / "datalake.duckdb"
    catalog.parent.mkdir(parents=True)
    monkeypatch.setattr(ingest_apple_music, "JSONL_PATH", jsonl)
    monkeypatch.setattr(ingest_apple_music, "CURATED_ROOT", curated)
    monkeypatch.setattr(ingest_apple_music, "CATALOG_DB", catalog)
    monkeypatch.setattr(ingest_apple_music, "RAW_APPLE_MUSIC_DIR", tmp_path / "missing-raw")
    monkeypatch.setattr(ingest_apple_music, "EXPORT_METADATA_PATH", tmp_path / "missing-metadata.json")

    ingest_apple_music.main([])

    assert _library_rows(curated) == [(TRACK, ARTIST, ALBUM, PLAY_COUNT)]
    _assert_private_output(curated)


def test_play_activity_processor_parquet_is_owner_only(tmp_path: Path, usual_umask: None) -> None:
    csv_path = tmp_path / "Apple Music Play Activity.csv"
    csv_path.write_text(
        "Track Description,Artist Name,Container Description,Event Start Timestamp,Play Count\n"
        f"{TRACK},{ARTIST},{ALBUM},{PLAYED_AT},{PLAY_COUNT}\n",
        encoding="utf-8",
    )
    curated = tmp_path / "play-activity"
    _prepare_existing_dir(curated)

    result = apple_music_processor.process_csv(csv_path=csv_path, curated_root=curated)

    assert result["total_rows"] == 1
    assert _library_rows(curated) == [(TRACK, ARTIST, ALBUM, PLAY_COUNT)]
    _assert_private_output(curated)


def test_musickit_curated_parquet_is_owner_only(tmp_path: Path, usual_umask: None) -> None:
    curated = tmp_path / "recent-played"
    _prepare_existing_dir(curated)
    payload = {
        "fetched_at_utc": UTS,
        "source": "musickit_recent_played",
        "data": [
            {
                "id": "1110000001",
                "attributes": {
                    "name": TRACK,
                    "artistName": ARTIST,
                    "albumName": ALBUM,
                    "playParams": {"id": "p-0001"},
                    "url": "https://example.com/track",
                },
            }
        ],
    }

    written = apple_music_musickit_sync.upsert_curated(payload, curated)

    assert written == 1
    glob = str(curated / "year=*" / "month=*" / "*.parquet")
    con = duckdb.connect()
    try:
        rows = con.sql(
            f"""
            SELECT track, artist, album
            FROM read_parquet('{glob}', hive_partitioning=true)
            """
        ).fetchall()
    finally:
        con.close()
    assert rows == [(TRACK, ARTIST, ALBUM)]
    _assert_private_output(curated)


def test_musickit_raw_snapshot_is_owner_only(tmp_path: Path, usual_umask: None) -> None:
    raw_root = tmp_path / "musickit-raw"
    _prepare_existing_dir(raw_root)
    payload = {
        "fetched_at_utc": UTS,
        "source": "musickit_recent_played",
        "data": [{"id": "1110000001", "attributes": {"name": TRACK, "artistName": ARTIST}}],
    }

    out_path = apple_music_musickit_sync.write_raw_snapshot(raw_root, payload)

    assert TRACK in out_path.read_text()
    _assert_private_output(raw_root)


def test_historical_lastfm_copy_is_owner_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, usual_umask: None
) -> None:
    csv_path = tmp_path / "scrobbles.csv"
    csv_path.write_text(
        f"uts,artist,track,album,track_mbid\n{UTS},{ARTIST},{TRACK},{ALBUM},mbid-0000001\n",
        encoding="utf-8",
    )
    curated = tmp_path / "datalake" / "curated" / "lastfm" / "scrobbles"
    _prepare_existing_dir(curated)
    catalog = tmp_path / "datalake" / "catalog" / "datalake.duckdb"
    catalog.parent.mkdir(parents=True)
    monkeypatch.setattr(ingest_historical, "CSV_PATH", csv_path)
    monkeypatch.setattr(ingest_historical, "CURATED_ROOT", curated)
    monkeypatch.setattr(ingest_historical, "CATALOG_DB", catalog)

    ingest_historical.ingest()

    glob = str(curated / "year=*" / "month=*" / "*.parquet")
    con = duckdb.connect()
    try:
        rows = con.sql(
            f"""
            SELECT artist, track, album
            FROM read_parquet('{glob}', hive_partitioning=true)
            """
        ).fetchall()
    finally:
        con.close()
    assert rows == [(ARTIST, TRACK, ALBUM)]
    _assert_private_output(curated)


def test_lastfm_partition_parquet_is_owner_only(tmp_path: Path, usual_umask: None) -> None:
    curated = tmp_path / "scrobbles"
    _prepare_existing_dir(curated)
    rows = lastfm_ingest.normalize(
        [
            {
                "name": TRACK,
                "artist": {"#text": ARTIST},
                "album": {"#text": ALBUM},
                "mbid": "",
                "date": {"uts": str(UTS)},
            }
        ]
    )

    written = lastfm_ingest.append_parquet_partitions(
        curated_root=curated, run_id=1, page=1, rows=rows, seen_keys=set()
    )

    assert written == 1
    parquet_files = list(curated.rglob("*.parquet"))
    assert len(parquet_files) == 1
    column = pq.read_table(parquet_files[0], columns=["track"]).column("track")
    assert column[0].as_py() == TRACK
    _assert_private_output(curated)


def test_lastfm_raw_page_is_owner_only(tmp_path: Path, usual_umask: None) -> None:
    raw_root = tmp_path / "raw"
    _prepare_existing_dir(raw_root)
    rows = lastfm_ingest.normalize(
        [
            {
                "name": TRACK,
                "artist": {"#text": ARTIST},
                "album": {"#text": ALBUM},
                "mbid": "",
                "date": {"uts": str(UTS)},
            }
        ]
    )

    out_path = lastfm_ingest.write_raw_page(raw_root, run_id=1, page=1, rows=rows)

    assert TRACK in out_path.read_text()
    _assert_private_output(raw_root)


def test_export_jsonl_is_owner_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, usual_umask: None) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        export_apple_music,
        "get_apple_music_data",
        lambda: [
            {
                "name": TRACK,
                "artist": ARTIST,
                "album": ALBUM,
                "played_at": PLAYED_AT,
                "play_count": PLAY_COUNT,
                "source": "apple_music_library",
            }
        ],
    )

    export_apple_music.main()

    output = tmp_path / "apple_music_history.jsonl"
    assert TRACK in output.read_text()
    _assert_owner_only_file(output)


def test_privacy_export_extract_is_owner_only(tmp_path: Path, usual_umask: None) -> None:
    archive = tmp_path / "export.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr(
            "Apple Music Play Activity.csv",
            f"Track Description,Event Start Timestamp\n{TRACK},{PLAYED_AT}\n",
        )
    output_root = tmp_path / "raw-apple-music"
    _prepare_existing_dir(output_root)

    extracted = apple_music_export_helper._extract_play_activity(archive, output_root)

    assert TRACK in extracted.read_text()
    _assert_private_output(extracted.parent)


def test_vibe_playlist_files_are_owner_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, usual_umask: None) -> None:
    output = tmp_path / "playlists"
    _prepare_existing_dir(output)
    monkeypatch.setattr(vibe_playlists, "OUTPUT_DIR", output)
    heard = datetime(2020, 1, 1, tzinfo=UTC)
    spec = vibe_playlists.PlaylistSpec(
        number=1,
        title="Example Hour",
        slug="example-hour",
        description="Synthetic playlist",
        target_hours=1.0,
        artists=(("Alex Example", 1),),
    )
    tracks = [
        {
            "track": TRACK,
            "artist": ARTIST,
            "album": ALBUM,
            "duration_seconds": 180,
            "plays": PLAY_COUNT,
            "first_heard": heard,
            "last_heard": heard,
            "mbid_track": "",
        }
    ]

    vibe_playlists.write_playlist_files(spec, tracks)

    assert TRACK in (output / "01-example-hour.csv").read_text()
    _assert_private_output(output)
