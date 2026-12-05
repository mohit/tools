"""Strava HTTPS calls must not trust the compromised emSign roots.

Fails until certifi no longer ships those roots (fixed in 2026.10.18).
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))

from emsign_trustlib import assert_call_does_not_trust_compromised_emsign_roots

_MODULE_PATH = Path(__file__).resolve().parents[1] / "strava_pull.py"
_SPEC = importlib.util.spec_from_file_location("strava_pull_emsign", _MODULE_PATH)
assert _SPEC and _SPEC.loader
strava_pull = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(strava_pull)


def test_get_access_token_does_not_trust_compromised_emsign_roots() -> None:
    def call() -> None:
        strava_pull.get_access_token(
            "example-client-id",
            "example-client-secret",
            "example-refresh-token",
        )

    assert_call_does_not_trust_compromised_emsign_roots(call, host="www.strava.com")


def test_request_json_does_not_trust_compromised_emsign_roots() -> None:
    def call() -> None:
        strava_pull.request_json("/athlete", "example-access-token")

    assert_call_does_not_trust_compromised_emsign_roots(call, host="www.strava.com")
