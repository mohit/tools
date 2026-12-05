"""Location-pipeline HTTPS calls must not trust the compromised emSign roots.

Fails until certifi no longer ships those roots (fixed in 2026.10.18).
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests"))

from emsign_trustlib import assert_call_does_not_trust_compromised_emsign_roots
from location_pipeline.enrich.google_places import _fetch_place_details
from location_pipeline.sources.foursquare_api import _get
from location_pipeline.sources.foursquare_export import _fetch_venue_location


def test_foursquare_api_get_does_not_trust_compromised_emsign_roots() -> None:
    def call() -> None:
        _get(
            "https://api.foursquare.com/v2/users/self/checkins",
            "example-oauth-token",
            "20240201",
        )

    assert_call_does_not_trust_compromised_emsign_roots(call, host="api.foursquare.com")


def test_google_places_fetch_does_not_trust_compromised_emsign_roots() -> None:
    def call() -> None:
        _fetch_place_details("example-place-id", "example-places-key")

    assert_call_does_not_trust_compromised_emsign_roots(call, host="maps.googleapis.com")


def test_foursquare_export_venue_fetch_does_not_trust_compromised_emsign_roots() -> None:
    def call() -> None:
        _fetch_venue_location(
            "example-venue",
            "example-places-key",
            "https://api.foursquare.com/v3/places",
            5.0,
        )

    assert_call_does_not_trust_compromised_emsign_roots(call, host="api.foursquare.com")
