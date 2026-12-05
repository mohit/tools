"""Shared checks for the compromised emSign roots in certifi's CA bundle.

These tests fail while the product's requests calls verify TLS with a certifi
bundle that still contains the emSign roots. They pass once that trust store
no longer contains those certificates (certifi 2026.10.18 removes them) and
certificate verification stays enabled.

The fingerprints are the SHA-256 hashes of the root certificates themselves.
emSign ECC Root CA - G3 is the root whose subject public key matches the key
Mozilla named when it removed trust after the eMudhra intermediate-key
compromise (SPKI SHA-256 8d417db2dd8bf5e3084d1e3f196d583849d81bdd4c00c70b9d39369e96b8c782).
The other three emSign roots are in the same affected bundles and are removed
by the same fix.
"""

from __future__ import annotations

import hashlib
import os
import socket
import ssl
import subprocess
import tempfile
import threading
from collections.abc import Callable
from pathlib import Path

# Certificate SHA-256, not the SPKI hash.
COMPROMISED_EMSIGN_ROOTS = {
    "86a1ecba089c4a8d3bbe2734c612ba341d813e043cf9e8a862cd5c57a36bbe6b": "emSign ECC Root CA - G3",
    "40f6af0346a99aa1cd1d555a4e9cce62c7f9634603ee406615833dc8c8d00367": "emSign Root CA - G1",
    "125609aa301da0a249b97a8239cb6a34216f44dcac9f3954b14292f2e8c8608f": "emSign Root CA - C1",
    "bc4d809b15189d78db3e1d8cf4f9726a795da1643ca5f1358e1ddb0edc0d7eb3": "emSign ECC Root CA - C3",
}

# Still present in certifi 2026.10.18. Guards a "fix" that drops every CA.
STILL_REQUIRED_ROOT = (
    "96bcec06264976f37460779acf28c5a7cfe8a3c0aae11a8ffcee05c0bddf08c6",
    "ISRG Root X1",
)

_ENV_KEYS = (
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "SSL_CERT_FILE",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
)


def assert_call_does_not_trust_compromised_emsign_roots(call: Callable[[], object], host: str) -> None:
    """Run ``call`` up to TLS setup and require the resulting trust store to be clean.

    ``call`` must be the product function that performs the HTTPS request.
    The socket is not connected: ``HTTPSConnection.connect`` records the CA
    bundle requests installed and then stops.
    """
    saved = {key: os.environ.pop(key) for key in _ENV_KEYS if key in os.environ}
    try:
        captured = _invoke_until_tls(call)
    finally:
        os.environ.update(saved)

    assert captured, f"no HTTPS connection was attempted for {host}"
    for item in captured:
        assert item["host"] == host, item
        fingerprints = _trust_fingerprints(item)
        required_fp, required_name = STILL_REQUIRED_ROOT
        assert required_fp in fingerprints, (
            f"{host} no longer trusts {required_name}; certificate verification "
            "must stay enabled against a current public CA bundle"
        )
        _assert_bundle_anchors_are_effective(item["ca_certs"])
        trusted = {
            name: fingerprint
            for fingerprint, name in COMPROMISED_EMSIGN_ROOTS.items()
            if fingerprint in fingerprints
        }
        assert not trusted, (
            f"{host} verifies TLS with a bundle that still trusts compromised "
            f"emSign roots {trusted} from {item['ca_certs']}"
        )


def _invoke_until_tls(call: Callable[[], object]) -> list[dict[str, object]]:
    import urllib3.exceptions
    from urllib3.connection import HTTPSConnection

    captured: list[dict[str, object]] = []
    original = HTTPSConnection.connect

    def connect(self: HTTPSConnection) -> None:
        captured.append(
            {
                "host": self.host,
                "ca_certs": self.ca_certs,
                "ca_cert_dir": self.ca_cert_dir,
                "ca_cert_data": self.ca_cert_data,
                "cert_reqs": self.cert_reqs,
                "ssl_context": self.ssl_context,
            }
        )
        raise urllib3.exceptions.SSLError("stopped before the TCP connection")

    HTTPSConnection.connect = connect  # type: ignore[method-assign]
    try:
        try:
            call()
        except KeyboardInterrupt:
            raise
        except BaseException:
            # The product call is expected to fail once the handshake is refused.
            pass
    finally:
        HTTPSConnection.connect = original  # type: ignore[method-assign]
    return captured


def _trust_fingerprints(item: dict[str, object]) -> set[str]:
    """Build the SSL context the way urllib3 does for this connection."""
    from urllib3.util.ssl_ import create_urllib3_context, resolve_cert_reqs

    cert_reqs = resolve_cert_reqs(item["cert_reqs"])  # type: ignore[arg-type]
    assert cert_reqs == ssl.CERT_REQUIRED, item
    context = create_urllib3_context(cert_reqs=cert_reqs)
    context.verify_mode = cert_reqs
    ca_certs = item["ca_certs"]
    ca_cert_dir = item["ca_cert_dir"]
    ca_cert_data = item["ca_cert_data"]
    if ca_certs or ca_cert_dir or ca_cert_data:
        context.load_verify_locations(ca_certs, ca_cert_dir, ca_cert_data)  # type: ignore[arg-type]
    elif item["ssl_context"] is None and hasattr(context, "load_default_certs"):
        context.load_default_certs()
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    return {hashlib.sha256(der).hexdigest() for der in context.get_ca_certs(binary_form=True)}


def _assert_bundle_anchors_are_effective(ca_certs: object) -> None:
    """A root placed in this bundle is accepted; the bundle alone rejects it.

    Uses urllib3's ``ssl_wrap_socket`` / ``load_verify_locations`` on a local
    socket. This shows the file captured from the product call is the trust
    store, not merely a path that happens to contain PEM text.
    """
    assert isinstance(ca_certs, str) and os.path.isfile(ca_certs), ca_certs
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write_example_chain(root)
        leaf_error = _handshake(root, ca_certs)
        assert "CERTIFICATE_VERIFY_FAILED" in leaf_error, leaf_error
        combined = root / "combined.pem"
        combined.write_bytes(Path(ca_certs).read_bytes() + b"\n" + (root / "ca.pem").read_bytes())
        assert _handshake(root, str(combined)) == "accepted"


def _handshake(root: Path, cafile: str) -> str:
    from urllib3.util.ssl_ import create_urllib3_context, ssl_wrap_socket

    ready = threading.Event()
    port: dict[str, int] = {}

    def serve() -> None:
        server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_ctx.load_cert_chain(root / "leaf.pem", root / "leaf.key")
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        sock.listen(1)
        sock.settimeout(5)
        port["port"] = sock.getsockname()[1]
        ready.set()
        try:
            conn, _ = sock.accept()
            try:
                wrapped = server_ctx.wrap_socket(conn, server_side=True)
                wrapped.recv(8)
                wrapped.close()
            except Exception:
                conn.close()
        finally:
            sock.close()

    threading.Thread(target=serve, daemon=True).start()
    assert ready.wait(5)
    raw = socket.create_connection(("127.0.0.1", port["port"]), timeout=5)
    context = create_urllib3_context()
    try:
        wrapped = ssl_wrap_socket(
            sock=raw,
            server_hostname="api.example.test",
            ssl_context=context,
            ca_certs=cafile,
        )
    except ssl.SSLCertVerificationError as exc:
        raw.close()
        return str(exc)
    except Exception as exc:
        raw.close()
        return f"{type(exc).__name__}: {exc}"
    wrapped.close()
    return "accepted"


def _write_example_chain(root: Path) -> None:
    ca_cnf = root / "ca.cnf"
    ca_cnf.write_text(
        "\n".join(
            [
                "[req]",
                "distinguished_name=dn",
                "x509_extensions=ext",
                "prompt=no",
                "[dn]",
                "CN=Example Test CA",
                "[ext]",
                "basicConstraints=critical,CA:TRUE",
                "keyUsage=critical,keyCertSign,cRLSign",
                "",
            ]
        )
    )
    leaf_cnf = root / "leaf.cnf"
    leaf_cnf.write_text(
        "\n".join(
            [
                "[req]",
                "distinguished_name=dn",
                "prompt=no",
                "[dn]",
                "CN=api.example.test",
                "[ext]",
                "subjectAltName=DNS:api.example.test",
                "basicConstraints=CA:FALSE",
                "extendedKeyUsage=serverAuth",
                "",
            ]
        )
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(root / "ca.key"),
            "-out",
            str(root / "ca.pem"),
            "-days",
            "2",
            "-config",
            str(ca_cnf),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(root / "leaf.key"),
            "-out",
            str(root / "leaf.csr"),
            "-config",
            str(leaf_cnf),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "openssl",
            "x509",
            "-req",
            "-in",
            str(root / "leaf.csr"),
            "-CA",
            str(root / "ca.pem"),
            "-CAkey",
            str(root / "ca.key"),
            "-CAcreateserial",
            "-out",
            str(root / "leaf.pem"),
            "-days",
            "2",
            "-extfile",
            str(leaf_cnf),
            "-extensions",
            "ext",
        ],
        check=True,
        capture_output=True,
    )
