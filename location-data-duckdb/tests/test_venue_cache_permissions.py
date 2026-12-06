"""Venue-cache files must stay private to the account that ran the import.

The Foursquare enrichment path stores latitude, longitude, and street
addresses in a JSON cache. These tests run that path and require the cache
file to be mode 0600, including when it is rewritten, and any directory the
cache writer creates to be mode 0700. They fail while the writer leaves the
mode to the process umask.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from location_pipeline.database import init_db
from location_pipeline.runner import run_with_audit

_VENUE_ID = "VENUE-EXAMPLE-0001"
_LAT = 1.25
_LON = 2.5
_ADDRESS = "1 Example Street"
_CITY = "Example City"
_COUNTRY = "EX"
_API_KEY_ENV = "FOURSQUARE_PLACES_API_KEY"
_API_KEY = "example-places-key"


class _VenueHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        body = json.dumps(
            {
                "geocodes": {"main": {"latitude": _LAT, "longitude": _LON}},
                "location": {
                    "address": _ADDRESS,
                    "locality": _CITY,
                    "country": _COUNTRY,
                },
            }
        ).encode("ascii")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args) -> None:
        return


@pytest.fixture
def places_api() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _VenueHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    try:
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


@contextmanager
def _umask(mask: int) -> Iterator[None]:
    previous = os.umask(mask)
    try:
        yield
    finally:
        os.umask(previous)


def _mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


def _assert_mode(path: Path, expected: int) -> None:
    actual = _mode(path)
    assert actual == expected, f"{path} mode is {oct(actual)}, expected {oct(expected)}"


def _write_export(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    directory.chmod(0o755)
    (directory / "checkins.csv").write_text(
        "checkin_id,created_at,venue_id,venue_name\n"
        f"chk-example-1,2020-01-01T00:00:00Z,{_VENUE_ID},Example Cafe\n",
        encoding="utf-8",
    )


def _run_export(conn, export_dir: Path, places_api: str, cache_path: Path | None, monkeypatch) -> None:
    init_db(conn)
    source_cfg: dict = {
        "enabled": True,
        "path": str(export_dir),
        "places_api_key_env": _API_KEY_ENV,
        "places_api_base_url": places_api,
    }
    if cache_path is not None:
        source_cfg["places_cache_path"] = str(cache_path)
    monkeypatch.setenv(_API_KEY_ENV, _API_KEY)
    run_with_audit(conn, "foursquare_export", source_cfg)


def _assert_cached_location(cache_path: Path) -> None:
    payload = json.loads(cache_path.read_text(encoding="utf-8"))
    venue = payload[_VENUE_ID]
    assert venue["lat"] == _LAT
    assert venue["lon"] == _LON
    assert venue["address"] == _ADDRESS
    assert venue["city"] == _CITY
    assert venue["country"] == _COUNTRY


def test_configured_cache_and_created_directories_are_private(
    duckdb_conn, places_api: str, tmp_path: Path, monkeypatch
) -> None:
    export_dir = tmp_path / "imports" / "foursquare"
    _write_export(export_dir)
    shared = tmp_path / "shared-volume"
    shared.mkdir()
    shared.chmod(0o755)
    cache_path = shared / "state" / "location-data-duckdb" / "foursquare_places_cache.json"
    created_directories = [cache_path.parent.parent, cache_path.parent]

    with _umask(0o022):
        _run_export(duckdb_conn, export_dir, places_api, cache_path, monkeypatch)

    _assert_cached_location(cache_path)
    _assert_mode(cache_path, 0o600)
    for directory in created_directories:
        _assert_mode(directory, 0o700)

    with _umask(0o022):
        _run_export(duckdb_conn, export_dir, places_api, cache_path, monkeypatch)

    _assert_cached_location(cache_path)
    _assert_mode(cache_path, 0o600)
    for directory in created_directories:
        _assert_mode(directory, 0o700)


def test_rewritten_world_readable_cache_becomes_private(
    duckdb_conn, places_api: str, tmp_path: Path, monkeypatch
) -> None:
    export_dir = tmp_path / "imports" / "foursquare"
    _write_export(export_dir)
    cache_path = tmp_path / "existing" / "foursquare_places_cache.json"
    cache_path.parent.mkdir()
    cache_path.parent.chmod(0o755)
    cache_path.write_text("{}\n", encoding="utf-8")
    cache_path.chmod(0o644)

    with _umask(0o022):
        _run_export(duckdb_conn, export_dir, places_api, cache_path, monkeypatch)

    _assert_cached_location(cache_path)
    _assert_mode(cache_path, 0o600)


def test_default_cache_beside_export_is_private(
    duckdb_conn, places_api: str, tmp_path: Path, monkeypatch
) -> None:
    export_dir = tmp_path / "imports" / "foursquare"
    _write_export(export_dir)
    cache_path = export_dir / ".foursquare_places_cache.json"

    with _umask(0o022):
        _run_export(duckdb_conn, export_dir, places_api, None, monkeypatch)

    assert cache_path.is_file()
    _assert_cached_location(cache_path)
    _assert_mode(cache_path, 0o600)

    with _umask(0o022):
        _run_export(duckdb_conn, export_dir, places_api, None, monkeypatch)

    _assert_cached_location(cache_path)
    _assert_mode(cache_path, 0o600)
