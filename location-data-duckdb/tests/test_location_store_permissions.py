"""Location history files must be readable only by the account that wrote them.

init-db, run-all, and run-source create the DuckDB file, and a Foursquare
export run writes a place cache. With a permissive umask those files and the
directories that contain them are left readable by every local account. The
tests below call those commands and require mode 0600 on the files and 0700
on the directories that contain them. They also require that another local
account cannot read the visit rows or the place cache.

The assertions fail until the pipeline sets those modes.
"""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
import textwrap
from collections.abc import Iterator
from pathlib import Path

import datalake_paths as dp
import duckdb
import pytest
import yaml
from location_pipeline.cli import main

VOLUME_UUID = "00000000-0000-4000-8000-00000000AB12"
PLACE_NAME = "Example Plaza"
FOURSQUARE_LAT = 1.5
FOURSQUARE_LON = 2.5
GOOGLE_LAT = 1.25
GOOGLE_LON = 2.25
PLACES_API_KEY_ENV = "FOURSQUARE_PLACES_API_KEY"


@pytest.fixture
def datalake_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    dp._verified.clear()
    root = tmp_path / "datalake.me"
    root.mkdir()
    (root / dp.IDENTITY_FILE).write_text(
        json.dumps({"volume_uuid": VOLUME_UUID, "canonical_root": str(root)}),
        encoding="utf-8",
    )
    _grant_other_users_traverse(tmp_path)
    monkeypatch.setenv("DATALAKE_ROOT", str(root))
    monkeypatch.delenv("MOER_MEDIA_VOLUME_UUID", raising=False)
    monkeypatch.setattr(dp, "_mount_point", lambda _path: Path("/Volumes/Test"))
    monkeypatch.setattr(dp, "volume_uuid", lambda _mount: VOLUME_UUID)
    yield root
    dp._verified.clear()


@pytest.mark.parametrize("permissive_umask", [0o022, 0o000], ids=["umask-022", "umask-000"])
def test_init_db_database_is_private(
    datalake_root: Path, monkeypatch: pytest.MonkeyPatch, permissive_umask: int
) -> None:
    _run(monkeypatch, ["location-pipeline", "init-db"], permissive_umask)
    db_path = datalake_root / "databases" / "location-data-duckdb" / "location.duckdb"
    _assert_private_file(db_path)
    _assert_private_directory(db_path.parent)


def test_run_all_visits_are_unreadable_by_another_account(
    datalake_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    takeout = tmp_path / "imports" / "google"
    _write_google_visit(takeout)
    foursquare = tmp_path / "imports" / "foursquare"
    foursquare.mkdir(parents=True)
    (foursquare / "checkins.csv").write_text(
        "checkin_id,created_at,latitude,longitude,venue_name,venue_id\n"
        f"chk-example-1,2020-01-01T00:00:00Z,{FOURSQUARE_LAT},{FOURSQUARE_LON},{PLACE_NAME},venue-example-1\n",
        encoding="utf-8",
    )
    config = _write_config(
        tmp_path,
        {
            "sources": {
                "google_takeout": {"enabled": True, "path": str(takeout)},
                "foursquare_export": {"enabled": True, "path": str(foursquare)},
                "foursquare_api": {"enabled": False},
                "manual_csv": {"enabled": False},
            }
        },
    )

    _run(monkeypatch, ["location-pipeline", "run-all", "--config", str(config)], 0o022)

    db_path = datalake_root / "databases" / "location-data-duckdb" / "location.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        rows = conn.execute("select source_name, lat, lon, place_name from visits order by source_name").fetchall()
    assert ("foursquare_export", FOURSQUARE_LAT, FOURSQUARE_LON, PLACE_NAME) in rows
    assert ("google_takeout", GOOGLE_LAT, GOOGLE_LON, PLACE_NAME) in rows

    queried = _query_visits_as_other_user(db_path)
    assert queried.returncode != 0, queried.stdout
    assert PLACE_NAME not in queried.stdout
    if "Permission" not in queried.stderr and "denied" not in queried.stderr.lower():
        raise AssertionError(f"other account did not fail on permissions\n{queried.stderr}")
    leaked = _read_bytes_as_other_user(db_path)
    assert leaked.returncode != 0, f"other account read {db_path}"

    _assert_private_file(db_path)
    _assert_private_directory(db_path.parent)
    for extra in db_path.parent.iterdir():
        if extra.is_file():
            _assert_private_file(extra)


def test_run_source_foursquare_cache_is_private(
    datalake_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    export = tmp_path / "imports" / "foursquare"
    export.mkdir(parents=True)
    (export / "checkins.csv").write_text(
        "checkin_id,created_at,venue_id,venue_name\nchk-example-2,2020-01-01T00:00:00Z,venue-example-2,Example Plaza\n",
        encoding="utf-8",
    )
    cache_path = datalake_root / "state" / "location-data-duckdb" / "foursquare_places_cache.json"
    config = _write_config(
        tmp_path,
        {
            "sources": {
                "foursquare_export": {
                    "enabled": True,
                    "path": str(export),
                    "places_api_key_env": PLACES_API_KEY_ENV,
                    "places_cache_path": str(cache_path),
                    "places_api_base_url": "https://example.test/places",
                },
                "google_takeout": {"enabled": False},
                "foursquare_api": {"enabled": False},
                "manual_csv": {"enabled": False},
            }
        },
    )
    monkeypatch.setenv(PLACES_API_KEY_ENV, "example-places-key")
    monkeypatch.setattr(
        "location_pipeline.sources.foursquare_export.requests.get",
        _places_response,
    )

    _run(
        monkeypatch,
        ["location-pipeline", "run-source", "--config", str(config), "--source", "foursquare_export"],
        0o022,
    )

    cached = json.loads(cache_path.read_text(encoding="utf-8"))
    assert cached["venue-example-2"]["lat"] == FOURSQUARE_LAT
    assert cached["venue-example-2"]["lon"] == FOURSQUARE_LON
    leaked = _read_bytes_as_other_user(cache_path)
    assert leaked.returncode != 0, f"other account read {cache_path}"

    db_path = datalake_root / "databases" / "location-data-duckdb" / "location.duckdb"
    _assert_private_file(db_path)
    _assert_private_directory(db_path.parent)
    _assert_private_file(cache_path)
    _assert_private_directory(cache_path.parent)


def test_foursquare_cache_beside_export_is_private(
    tmp_path: Path, datalake_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    export = tmp_path / "imports" / "foursquare-export"
    export.mkdir(parents=True)
    export.chmod(0o755)
    (export / "checkins.csv").write_text(
        "checkin_id,created_at,venue_id,venue_name\nchk-example-3,2020-01-01T00:00:00Z,venue-example-3,Example Plaza\n",
        encoding="utf-8",
    )
    config = _write_config(
        tmp_path,
        {
            "sources": {
                "foursquare_export": {
                    "enabled": True,
                    "path": str(export),
                    "places_api_key_env": PLACES_API_KEY_ENV,
                    "places_api_base_url": "https://example.test/places",
                },
                "google_takeout": {"enabled": False},
                "foursquare_api": {"enabled": False},
                "manual_csv": {"enabled": False},
            }
        },
    )
    monkeypatch.setenv(PLACES_API_KEY_ENV, "example-places-key")
    monkeypatch.setattr(
        "location_pipeline.sources.foursquare_export.requests.get",
        _places_response,
    )

    _run(
        monkeypatch,
        ["location-pipeline", "run-source", "--config", str(config), "--source", "foursquare_export"],
        0o000,
    )

    cache_path = export / ".foursquare_places_cache.json"
    cached = json.loads(cache_path.read_text(encoding="utf-8"))
    assert cached["venue-example-3"]["address"] == "1 Example Street"
    leaked = _read_bytes_as_other_user(cache_path)
    assert leaked.returncode != 0, f"other account read {cache_path}"
    _assert_private_file(cache_path)
    _assert_private_directory(export)

    db_path = datalake_root / "databases" / "location-data-duckdb" / "location.duckdb"
    _assert_private_file(db_path)
    _assert_private_directory(db_path.parent)


@pytest.mark.parametrize("command", ["init-db", "run-all"])
def test_reopening_a_world_readable_database_makes_it_private(
    datalake_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    db_path = datalake_root / "databases" / "location-data-duckdb" / "location.duckdb"
    _run(monkeypatch, ["location-pipeline", "init-db"], 0o022)
    db_path.chmod(0o644)
    db_path.parent.chmod(0o755)
    assert stat.S_IMODE(db_path.stat().st_mode) == 0o644

    if command == "init-db":
        argv = ["location-pipeline", "init-db"]
    else:
        config = _write_config(
            tmp_path,
            {
                "sources": {
                    "manual_csv": {"enabled": True, "path": str(tmp_path / "missing.csv")},
                    "google_takeout": {"enabled": False},
                    "foursquare_export": {"enabled": False},
                    "foursquare_api": {"enabled": False},
                }
            },
        )
        argv = ["location-pipeline", "run-all", "--config", str(config)]
    _run(monkeypatch, argv, 0o022)

    _assert_private_file(db_path)
    _assert_private_directory(db_path.parent)
    for extra in db_path.parent.iterdir():
        if extra.is_file():
            _assert_private_file(extra)


def _run(monkeypatch: pytest.MonkeyPatch, argv: list[str], permissive_umask: int) -> None:
    monkeypatch.setattr(sys, "argv", argv)
    previous = os.umask(permissive_umask)
    try:
        main()
    finally:
        os.umask(previous)


def _write_config(tmp_path: Path, body: dict) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(body), encoding="utf-8")
    return path


def _write_google_visit(takeout: Path) -> None:
    semantic = takeout / "Semantic Location History" / "2020" / "2020_JANUARY.json"
    semantic.parent.mkdir(parents=True)
    semantic.write_text(
        json.dumps(
            {
                "timelineObjects": [
                    {
                        "placeVisit": {
                            "location": {
                                "name": PLACE_NAME,
                                "placeId": "example-place-1",
                                "latitudeE7": int(GOOGLE_LAT * 1e7),
                                "longitudeE7": int(GOOGLE_LON * 1e7),
                            },
                            "duration": {
                                "startTimestamp": "2020-01-01T00:00:00.000Z",
                                "endTimestamp": "2020-01-01T01:00:00.000Z",
                            },
                        }
                    }
                ]
            }
        ),
        encoding="utf-8",
    )


def _places_response(_url: str, *, headers: dict, timeout: float):
    assert headers["Authorization"] == "example-places-key"
    assert timeout > 0

    class Response:
        ok = True

        @staticmethod
        def json() -> dict:
            return {
                "geocodes": {"main": {"latitude": FOURSQUARE_LAT, "longitude": FOURSQUARE_LON}},
                "location": {
                    "address": "1 Example Street",
                    "locality": "Example City",
                    "country": "EX",
                },
            }

    return Response()


def _assert_private_file(path: Path) -> None:
    mode = stat.S_IMODE(path.stat().st_mode)
    assert mode == 0o600, f"{path} mode is {oct(mode)}"


def _assert_private_directory(path: Path) -> None:
    mode = stat.S_IMODE(path.stat().st_mode)
    assert mode == 0o700, f"{path} mode is {oct(mode)}"


def _grant_other_users_traverse(path: Path) -> None:
    current = path.resolve()
    while current != Path("/tmp") and current != current.parent:
        current.chmod(stat.S_IMODE(current.stat().st_mode) | 0o005)
        current = current.parent


def _duckdb_library_for_other_user() -> Path:
    site = Path(duckdb.__file__).resolve().parent.parent
    dest = Path("/tmp") / "location-history-perm-duckdb"
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(mode=0o755)
    shutil.copytree(site / "duckdb", dest / "duckdb")
    copied = False
    for extension in site.glob("_duckdb*.so"):
        shutil.copy2(extension, dest / extension.name)
        copied = True
    for metadata in site.glob("duckdb-*.dist-info"):
        shutil.copytree(metadata, dest / metadata.name)
    if not copied:
        raise RuntimeError("The installed duckdb extension module was not found")
    for child in dest.rglob("*"):
        child.chmod(0o755 if child.is_dir() else 0o644)
    return dest


def _query_visits_as_other_user(db_path: Path) -> subprocess.CompletedProcess[str]:
    library = _duckdb_library_for_other_user()
    script = textwrap.dedent(
        f"""
        import sys
        try:
            import duckdb
            conn = duckdb.connect({str(db_path)!r}, read_only=True)
        except Exception as exc:
            print(type(exc).__name__ + ": " + str(exc), file=sys.stderr)
            sys.exit(2)
        rows = conn.execute("select lat, lon, place_name from visits").fetchall()
        print(rows)
        """
    )
    return subprocess.run(
        [
            "sudo",
            "-n",
            "-u",
            "nobody",
            "env",
            f"PYTHONPATH={library}",
            "HOME=/tmp",
            sys.executable,
            "-c",
            script,
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def _read_bytes_as_other_user(path: Path) -> subprocess.CompletedProcess[bytes]:
    script = textwrap.dedent(
        f"""
        import sys
        try:
            sys.stdout.buffer.write(open({str(path)!r}, "rb").read())
        except PermissionError:
            sys.exit(2)
        """
    )
    return subprocess.run(
        ["sudo", "-n", "-u", "nobody", "/usr/bin/python3", "-c", script],
        capture_output=True,
        check=False,
    )
