"""Strava OAuth setup must not trust the compromised emSign roots.

Fails until certifi no longer ships those roots (fixed in 2026.10.18).
"""

from __future__ import annotations

import builtins
import importlib.util
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))

from emsign_trustlib import assert_call_does_not_trust_compromised_emsign_roots

_MODULE_PATH = Path(__file__).resolve().parents[1] / "setup_interactive.py"
_SPEC = importlib.util.spec_from_file_location("setup_interactive_emsign", _MODULE_PATH)
assert _SPEC and _SPEC.loader
setup_interactive = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(setup_interactive)


def test_strava_oauth_code_exchange_does_not_trust_compromised_emsign_roots(monkeypatch, tmp_path) -> None:
    answers = iter(
        [
            str(tmp_path / "reflection.duckdb"),
            "y",
            "example-client-id",
            "example-client-secret",
            "example-auth-code",
        ]
    )
    monkeypatch.setattr(builtins, "input", lambda _prompt: next(answers))
    monkeypatch.setattr(setup_interactive, "clear_screen", lambda: None)
    monkeypatch.setattr(sys, "argv", ["setup_interactive.py"])

    real_open = builtins.open

    def open_redirect(file, mode="r", *args, **kwargs):
        if any(flag in mode for flag in ("w", "a", "x", "+")):
            dest = tmp_path / Path(file).name
            return real_open(dest, mode, *args, **kwargs)
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", open_redirect)

    def call() -> None:
        setup_interactive.main()

    assert_call_does_not_trust_compromised_emsign_roots(call, host="www.strava.com")
