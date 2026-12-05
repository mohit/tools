"""Music-history HTTPS calls must not trust the compromised emSign roots.

Fails until certifi no longer ships those roots (fixed in 2026.10.18).
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))

from emsign_trustlib import assert_call_does_not_trust_compromised_emsign_roots

import apple_music_musickit_sync as musickit
import main as lastfm_main

_INGEST_PATH = Path(__file__).resolve().parents[1] / "scripts" / "lastfm_ingest.py"
_INGEST_SPEC = importlib.util.spec_from_file_location("lastfm_ingest_emsign", _INGEST_PATH)
assert _INGEST_SPEC and _INGEST_SPEC.loader
lastfm_ingest = importlib.util.module_from_spec(_INGEST_SPEC)
_INGEST_SPEC.loader.exec_module(lastfm_ingest)


def test_lastfm_fetch_page_does_not_trust_compromised_emsign_roots(monkeypatch) -> None:
    monkeypatch.setenv("LASTFM_USER", "example-user")
    monkeypatch.setenv("LASTFM_API_KEY", "example-api-key")

    def call() -> None:
        lastfm_main.fetch_page(None, 1)

    assert_call_does_not_trust_compromised_emsign_roots(call, host="ws.audioscrobbler.com")


def test_lastfm_ingest_request_does_not_trust_compromised_emsign_roots(monkeypatch) -> None:
    monkeypatch.setattr(lastfm_ingest.time, "sleep", lambda _seconds: None)

    def call() -> None:
        lastfm_ingest.request_recent_tracks(
            "example-user",
            "example-api-key",
            1,
            1,
            max_retries=1,
        )

    assert_call_does_not_trust_compromised_emsign_roots(call, host="ws.audioscrobbler.com")


def test_musickit_fetch_does_not_trust_compromised_emsign_roots() -> None:
    def call() -> None:
        musickit.fetch_recent_tracks("example-developer-token", "example-user-token")

    assert_call_does_not_trust_compromised_emsign_roots(call, host="api.music.apple.com")
