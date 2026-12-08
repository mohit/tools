"""Tests for the OpenSSL 3.5 gate.

These tests compare version strings. They do not open a socket or build an SSL context.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import ssl
import unittest
from pathlib import Path
from unittest import mock

_SCRIPT = Path(__file__).resolve().parents[1] / "check_openssl.py"
_spec = importlib.util.spec_from_file_location("check_openssl", _SCRIPT)
if _spec is None or _spec.loader is None:
    raise RuntimeError(f"cannot load {_SCRIPT}")
check_openssl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(check_openssl)


class ParseOpenSSLVersionTest(unittest.TestCase):
    def test_release_with_date(self):
        self.assertEqual(check_openssl.parse_openssl_version("OpenSSL 3.5.0 8 Apr 2025"), (3, 5, 0))
        self.assertEqual(check_openssl.parse_openssl_version("OpenSSL 3.0.13 30 Jan 2024"), (3, 0, 13))
        self.assertEqual(check_openssl.parse_openssl_version("OpenSSL 3.5.10 1 Dec 2026"), (3, 5, 10))
        self.assertEqual(check_openssl.parse_openssl_version("OpenSSL 1.1.1w 11 Sep 2023"), (1, 1, 1))

    def test_release_without_date(self):
        self.assertEqual(check_openssl.parse_openssl_version("  OpenSSL 4.0.1  "), (4, 0, 1))

    def test_rejects_prerelease_libressl_and_blank(self):
        for text in ("OpenSSL 3.5.0-dev", "OpenSSL 3.5.0-beta1", "LibreSSL 3.5.0", "", "OpenSSL"):
            self.assertIsNone(check_openssl.parse_openssl_version(text), text)


class MeetsMinimumTest(unittest.TestCase):
    def test_threshold(self):
        self.assertTrue(check_openssl.meets_minimum((3, 5, 0)))
        self.assertTrue(check_openssl.meets_minimum((3, 5, 4)))
        self.assertTrue(check_openssl.meets_minimum((3, 6, 0)))
        self.assertTrue(check_openssl.meets_minimum((3, 10, 0)))
        self.assertTrue(check_openssl.meets_minimum((4, 0, 0)))
        self.assertFalse(check_openssl.meets_minimum((3, 4, 99)))
        self.assertFalse(check_openssl.meets_minimum((3, 0, 13)))
        self.assertFalse(check_openssl.meets_minimum((1, 1, 1)))


class RequirementErrorTest(unittest.TestCase):
    def test_accepts_35_and_newer(self):
        self.assertIsNone(check_openssl.requirement_error("OpenSSL 3.5.0 8 Apr 2025", (3, 5, 0, 0, 0)))
        # CPython puts the OpenSSL patch in the fourth field.
        self.assertIsNone(check_openssl.requirement_error("OpenSSL 3.5.2 5 Aug 2025", (3, 5, 0, 2, 0)))
        self.assertIsNone(check_openssl.requirement_error("OpenSSL 3.10.0 1 Jan 2026", (3, 10, 0, 0, 0)))
        self.assertIsNone(check_openssl.requirement_error("OpenSSL 4.0.1 1 Jan 2026", (4, 0, 0, 1, 0)))

    def test_accepts_35_without_version_info(self):
        self.assertIsNone(check_openssl.requirement_error("OpenSSL 3.5.4 30 Sep 2025"))

    def test_rejects_older_than_35(self):
        error = check_openssl.requirement_error("OpenSSL 3.0.13 30 Jan 2024", (3, 0, 0, 13, 0))
        self.assertIsNotNone(error)
        self.assertIn("OpenSSL 3.0.13 is older than 3.5", error)
        self.assertIn("requests, urllib3, and certifi", error)

        error = check_openssl.requirement_error("OpenSSL 3.4.1 11 Feb 2025", (3, 4, 0, 1, 0))
        self.assertIsNotNone(error)
        self.assertIn("older than 3.5", error)

        error = check_openssl.requirement_error("OpenSSL 1.1.1w 11 Sep 2023", (1, 1, 1, 23, 15))
        self.assertIsNotNone(error)
        self.assertIn("older than 3.5", error)

    def test_rejects_non_openssl(self):
        error = check_openssl.requirement_error("LibreSSL 3.9.0", (3, 9, 0, 0, 0))
        self.assertIsNotNone(error)
        self.assertIn("not an OpenSSL release", error)

    def test_rejects_text_and_tuple_mismatch(self):
        error = check_openssl.requirement_error("OpenSSL 3.5.0 8 Apr 2025", (3, 0, 0, 13, 0))
        self.assertIsNotNone(error)
        self.assertIn("does not match", error)

    def test_rejects_short_version_info(self):
        error = check_openssl.requirement_error("OpenSSL 3.5.0 8 Apr 2025", (3,))
        self.assertIsNotNone(error)
        self.assertIn("does not match", error)

    def test_live_report_is_a_consistent_openssl_release(self):
        if not ssl.OPENSSL_VERSION.startswith("OpenSSL "):
            self.skipTest("this interpreter is not linked to OpenSSL")
        error = check_openssl.requirement_error(ssl.OPENSSL_VERSION, ssl.OPENSSL_VERSION_INFO)
        if error is None:
            return
        self.assertIn("older than 3.5", error)
        self.assertNotIn("does not match", error)
        self.assertNotIn("not an OpenSSL release", error)


class ScriptConstraintTest(unittest.TestCase):
    def test_script_does_not_build_an_ssl_context(self):
        source = _SCRIPT.read_text(encoding="utf-8")
        for banned in ("SSLContext", "create_default_context", "set_ciphers", "wrap_socket"):
            self.assertNotIn(banned, source)


class MainTest(unittest.TestCase):
    def test_main_accepts_openssl_35(self):
        stdout = io.StringIO()
        with (
            mock.patch.object(check_openssl.ssl, "OPENSSL_VERSION", "OpenSSL 3.5.4 30 Sep 2025"),
            mock.patch.object(check_openssl.ssl, "OPENSSL_VERSION_INFO", (3, 5, 0, 4, 0)),
            contextlib.redirect_stdout(stdout),
        ):
            self.assertEqual(check_openssl.main(), 0)
        self.assertIn("openssl: OpenSSL 3.5.4 30 Sep 2025", stdout.getvalue())

    def test_main_rejects_openssl_30(self):
        stderr = io.StringIO()
        with (
            mock.patch.object(check_openssl.ssl, "OPENSSL_VERSION", "OpenSSL 3.0.13 30 Jan 2024"),
            mock.patch.object(check_openssl.ssl, "OPENSSL_VERSION_INFO", (3, 0, 0, 13, 0)),
            contextlib.redirect_stderr(stderr),
        ):
            self.assertEqual(check_openssl.main(), 1)
        self.assertIn("older than 3.5", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
