#!/usr/bin/env python3
"""Fail when this interpreter's OpenSSL is older than 3.5.

requests, urllib3, and certifi do not choose TLS groups. They use the default
groups of the OpenSSL that Python's ssl module is linked against. OpenSSL 3.5
sends an X25519MLKEM768 key share by default. Run in CI:

    python3 scripts/check_openssl.py

The script reads ssl.OPENSSL_VERSION. It does not build an SSL context, set a
cipher list, or open a connection. scripts/tests/test_check_openssl.py covers
the version comparison.
"""

from __future__ import annotations

import re
import ssl
import sys

# Major.minor. OpenSSL 3.5 is the first release whose default groups include
# the hybrid X25519MLKEM768 key share.
MINIMUM = (3, 5)

# A release string from ssl.OPENSSL_VERSION, such as "OpenSSL 3.5.4 30 Sep 2025"
# or "OpenSSL 1.1.1w 11 Sep 2023" (the letter is the 1.1.1 patch level).
# A pre-release suffix ("3.5.0-dev", "3.5.0-beta1") does not match: the hybrid
# default is a 3.5 release behavior. LibreSSL does not match either.
_RELEASE = re.compile(r"^OpenSSL (\d+)\.(\d+)\.(\d+)[a-z]?(?:\s|$)")


def parse_openssl_version(text: str) -> tuple[int, int, int] | None:
    """Return (major, minor, patch) for an OpenSSL release string, else None."""
    match = _RELEASE.match(text.strip())
    if match is None:
        return None
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def meets_minimum(version: tuple[int, int, int], minimum: tuple[int, int] = MINIMUM) -> bool:
    """Return True when version is at least minimum's major.minor."""
    return version[:2] >= minimum


def requirement_error(
    version_text: str,
    version_info: tuple[int, ...] | None = None,
    minimum: tuple[int, int] = MINIMUM,
) -> str | None:
    """Return an error when version_text is not an OpenSSL release at or above minimum.

    version_info is ssl.OPENSSL_VERSION_INFO when the caller has it. That tuple
    is (major, minor, fix, patch, status). CPython decodes OpenSSL 3.x so the
    patch sits in the fourth field: 3.0.13 is (3, 0, 0, 13, 0) and 3.5.2 is
    (3, 5, 0, 2, 0). Compare the first two fields with the version text.
    """
    parsed = parse_openssl_version(version_text)
    if parsed is None:
        return f"ssl.OPENSSL_VERSION is not an OpenSSL release: {version_text!r}"
    if version_info is not None and (len(version_info) < 2 or version_info[:2] != parsed[:2]):
        return f"ssl.OPENSSL_VERSION {version_text!r} does not match ssl.OPENSSL_VERSION_INFO {version_info!r}"
    if not meets_minimum(parsed, minimum):
        found = f"{parsed[0]}.{parsed[1]}.{parsed[2]}"
        need = f"{minimum[0]}.{minimum[1]}"
        return (
            f"OpenSSL {found} is older than {need}. "
            "requests, urllib3, and certifi use this interpreter's default groups."
        )
    return None


def main() -> int:
    error = requirement_error(ssl.OPENSSL_VERSION, ssl.OPENSSL_VERSION_INFO)
    if error:
        print(error, file=sys.stderr)
        return 1
    print(f"openssl: {ssl.OPENSSL_VERSION}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
