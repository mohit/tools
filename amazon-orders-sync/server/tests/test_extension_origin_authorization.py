"""Extension origins must be pinned, not matched by scheme.

A later change should make this file pass without editing it. It fails while
``EXTENSION_ORIGIN_RE`` treats every ``chrome-extension``, ``safari-web-extension``,
and ``moz-extension`` origin as the operator's extension.

The origin decision and the response headers are what an extension actually
gets back. Host permission in the browser skips CORS, so omitting
``Access-Control-Allow-Origin`` is not enough: the status has to be a refusal
and the handler must not read or write the store.
"""

import amazon_orders_server as srv
import pytest

# Obvious placeholders. Not a credential from any environment.
TOKEN = "placeholder-token"
PINNED = "chrome-extension://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
OTHER_EXTENSIONS = (
    "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "safari-web-extension://AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE",
    "moz-extension://aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
)
ORDER_ID = "111-0000001-0000001"
ADDRESS = "1 Example Street"
PAYMENT = "Example Card"
LAST4 = "0000"
ITEM_TITLE = "Example Cable"
RETURN_KEY = f"{ORDER_ID}:B000000001"
TAILSCALE_USER = "alex@example.com"


def _config(tmp_path, **overrides):
    cfg = srv.Config(
        raw_dir=tmp_path / "raw",
        curated_dir=tmp_path / "curated",
        db_path=tmp_path / "state" / "amazon.duckdb",
        token=None,
        allow_no_auth=True,
        allowed_tailscale_users=frozenset(),
        allowed_origins=frozenset(),
        export_delay_s=3600,
    )
    for key, value in overrides.items():
        setattr(cfg, key, value)
    return cfg


@pytest.fixture
def open_app(tmp_path):
    opened = []

    def _open(**overrides):
        cfg = _config(tmp_path, **overrides)
        app = srv.create_app(cfg)
        opened.append(app)
        return app.test_client(), cfg

    yield _open
    for app in opened:
        app.extensions["amazon_sync"]["store"].close()


def _files(root):
    if not root.exists():
        return []
    return sorted(path for path in root.rglob("*") if path.is_file())


def _order_envelope(batch_id):
    return {
        "schema_version": 1,
        "source": "amazon",
        "batch_id": batch_id,
        "sent_at": "2020-01-01T00:00:01Z",
        "client": {
            "browser": "chrome",
            "extension_version": "0.0.0",
            "install_id": "00000000",
        },
        "records": [
            {
                "type": "order",
                "key": ORDER_ID,
                "source": "order_detail",
                "source_url": "https://www.amazon.com/your-orders/orders",
                "marketplace": "www.amazon.com",
                "observed_at": "2020-01-01T00:00:00Z",
                "data": {
                    "order_id": ORDER_ID,
                    "order_date": "2020-01-01",
                    "total_amount": 10,
                    "currency": "USD",
                    "status": "Example",
                    "payment_method": PAYMENT,
                    "payment_last4": LAST4,
                    "ship_to_name": "Alex Example",
                    "ship_to_address": ADDRESS,
                    "items": [
                        {
                            "item_key": "B000000001",
                            "asin": "B000000001",
                            "title": ITEM_TITLE,
                            "quantity": 1,
                        }
                    ],
                },
            },
            {
                "type": "return",
                "key": RETURN_KEY,
                "source": "order_detail",
                "observed_at": "2020-01-01T00:00:00Z",
                "data": {
                    "return_key": RETURN_KEY,
                    "order_id": ORDER_ID,
                    "item_key": "B000000001",
                    "asin": "B000000001",
                    "title": ITEM_TITLE,
                    "status": "refunded",
                    "refund_amount": 10,
                    "currency": "USD",
                    "event_date": "2020-01-02",
                },
            },
        ],
    }


def _seed(client, headers=None):
    res = client.post("/v1/ingest", json=_order_envelope("batch-seed"), headers=headers)
    assert res.status_code == 200, res.get_data(as_text=True)


def _problems(res, secret):
    found = []
    if res.status_code != 403:
        found.append(f"status={res.status_code}")
    echoed = res.headers.get("Access-Control-Allow-Origin")
    if echoed is not None:
        found.append(f"Access-Control-Allow-Origin={echoed}")
    private_network = res.headers.get("Access-Control-Allow-Private-Network")
    if private_network is not None:
        found.append(f"Access-Control-Allow-Private-Network={private_network}")
    body = res.get_data(as_text=True)
    if secret and secret in body:
        found.append("body contains stored order data")
    if found:
        found.append(f"body={body[:400]!r}")
    return found


def _assert_refused(res, secret=ADDRESS):
    problems = _problems(res, secret)
    assert not problems, "; ".join(problems)


def _read_targets():
    return (
        ("GET", "/v1/orders", ADDRESS),
        ("GET", f"/v1/orders/{ORDER_ID}", ADDRESS),
        ("GET", "/v1/items", ITEM_TITLE),
        ("GET", "/v1/returns", ITEM_TITLE),
        ("GET", "/v1/stats", None),
        ("GET", "/v1/health", None),
    )


def _preflight(client, path, origin, extra=None):
    headers = {
        "Origin": origin,
        "Access-Control-Request-Method": "GET" if path != "/v1/ingest" else "POST",
        "Access-Control-Request-Headers": "authorization,content-type",
        "Access-Control-Request-Private-Network": "true",
    }
    if extra:
        headers.update(extra)
    return client.options(path, headers=headers)


@pytest.mark.parametrize("origin", OTHER_EXTENSIONS)
def test_no_auth_unlisted_extension_cannot_read_or_preflight(open_app, origin):
    client, _cfg = open_app()
    _seed(client)
    failures = []
    for method, path, secret in _read_targets():
        assert method == "GET"
        res = client.get(path, headers={"Origin": origin})
        for problem in _problems(res, secret):
            failures.append(f"{method} {path}: {problem}")
        pre = _preflight(client, path, origin)
        for problem in _problems(pre, secret):
            failures.append(f"OPTIONS {path}: {problem}")
    assert not failures, "\n".join(failures)


@pytest.mark.parametrize("origin", OTHER_EXTENSIONS)
def test_no_auth_unlisted_extension_cannot_ingest_or_export(open_app, origin):
    client, cfg = open_app()
    _seed(client)
    raw_before = _files(cfg.raw_dir)
    curated_before = _files(cfg.curated_dir)

    ingested = client.post(
        "/v1/ingest",
        json=_order_envelope("batch-forged"),
        headers={"Origin": origin, "Content-Type": "application/json"},
    )
    exported = client.post("/v1/admin/export", headers={"Origin": origin})
    pre = _preflight(client, "/v1/ingest", origin)

    failures = []
    for label, res in (
        ("POST /v1/ingest", ingested),
        ("POST /v1/admin/export", exported),
        ("OPTIONS /v1/ingest", pre),
    ):
        for problem in _problems(res, ADDRESS):
            failures.append(f"{label}: {problem}")
    if _files(cfg.raw_dir) != raw_before:
        failures.append("ingest wrote a raw batch before refusing")
    if _files(cfg.curated_dir) != curated_before:
        failures.append("export wrote curated parquet before refusing")

    # The forged batch must not become readable to a non-browser client either.
    stored = client.get("/v1/orders/111-0000001-0000001")
    body = stored.get_data(as_text=True)
    if stored.status_code == 200 and "batch-forged" in body:
        failures.append("forged batch was merged into the order store")
    listed = client.get("/v1/orders")
    rows = (listed.json or {}).get("rows", [])
    if any(row.get("last_batch_id") == "batch-forged" for row in rows):
        failures.append("forged batch id is stored on the order")
    assert not failures, "\n".join(failures)


@pytest.mark.parametrize("origin", OTHER_EXTENSIONS)
def test_pinning_one_extension_does_not_authorize_another(open_app, origin):
    client, cfg = open_app(allowed_origins=frozenset({PINNED}))
    _seed(client)
    raw_before = _files(cfg.raw_dir)

    failures = []
    for method, path, secret in _read_targets():
        assert method == "GET"
        blocked = client.get(path, headers={"Origin": origin})
        allowed = client.get(path, headers={"Origin": PINNED})
        for problem in _problems(blocked, secret):
            failures.append(f"{path} unlisted: {problem}")
        if allowed.status_code != 200:
            failures.append(f"{path} listed origin status={allowed.status_code}")
        if allowed.headers.get("Access-Control-Allow-Origin") != PINNED:
            failures.append(
                f"{path} listed origin ACAO={allowed.headers.get('Access-Control-Allow-Origin')!r}"
            )
        if secret and secret not in allowed.get_data(as_text=True) and path != "/v1/health":
            # stats has no row payload; health neither. Reads of rows must.
            if path not in ("/v1/stats", "/v1/health"):
                failures.append(f"{path} listed origin did not return the stored row")

    forged = client.post(
        "/v1/ingest",
        json=_order_envelope("batch-forged"),
        headers={"Origin": origin},
    )
    for problem in _problems(forged, ADDRESS):
        failures.append(f"unlisted ingest: {problem}")
    if _files(cfg.raw_dir) != raw_before:
        failures.append("unlisted ingest wrote a raw batch")

    accepted = client.post(
        "/v1/ingest",
        json=_order_envelope("batch-pinned"),
        headers={"Origin": PINNED},
    )
    if accepted.status_code != 200:
        failures.append(f"listed ingest status={accepted.status_code} body={accepted.get_data(as_text=True)[:300]!r}")
    if not any("batch-pinned" in path.name for path in _files(cfg.raw_dir)):
        failures.append("listed ingest did not write its raw batch")
    assert not failures, "\n".join(failures)


def test_matching_tailscale_user_does_not_authorize_another_extension(open_app):
    """tailscale serve stamps the browser user's login on every request from that browser."""
    client, cfg = open_app(allowed_tailscale_users=frozenset({TAILSCALE_USER}))
    victim = {"Tailscale-User-Login": TAILSCALE_USER}
    _seed(client, headers=victim)
    raw_before = _files(cfg.raw_dir)
    origin = OTHER_EXTENSIONS[0]

    failures = []
    read = client.get("/v1/orders", headers={"Origin": origin, **victim})
    for problem in _problems(read, ADDRESS):
        failures.append(f"GET /v1/orders: {problem}")
    detail = client.get(f"/v1/orders/{ORDER_ID}", headers={"Origin": origin, **victim})
    for problem in _problems(detail, LAST4):
        failures.append(f"GET /v1/orders/{ORDER_ID}: {problem}")
    forged = client.post(
        "/v1/ingest",
        json=_order_envelope("batch-forged"),
        headers={"Origin": origin, **victim},
    )
    for problem in _problems(forged, ADDRESS):
        failures.append(f"POST /v1/ingest: {problem}")
    if _files(cfg.raw_dir) != raw_before:
        failures.append("ingest wrote a raw batch before refusing")
    exported = client.post("/v1/admin/export", headers={"Origin": origin, **victim})
    for problem in _problems(exported, None):
        failures.append(f"POST /v1/admin/export: {problem}")
    if _files(cfg.curated_dir):
        failures.append("export wrote curated parquet before refusing")
    assert not failures, "\n".join(failures)


def test_bearer_token_does_not_authorize_another_extension(open_app):
    client, cfg = open_app(token=TOKEN, allow_no_auth=False)
    auth = {"Authorization": f"Bearer {TOKEN}"}
    _seed(client, headers=auth)
    raw_before = _files(cfg.raw_dir)
    origin = OTHER_EXTENSIONS[0]

    failures = []
    for path in ("/v1/orders", f"/v1/orders/{ORDER_ID}", "/v1/items", "/v1/returns", "/v1/stats"):
        res = client.get(path, headers={"Origin": origin, **auth})
        for problem in _problems(res, ADDRESS if "orders" in path else ITEM_TITLE if path != "/v1/stats" else None):
            failures.append(f"GET {path}: {problem}")
    forged = client.post(
        "/v1/ingest",
        json=_order_envelope("batch-forged"),
        headers={"Origin": origin, **auth},
    )
    for problem in _problems(forged, ADDRESS):
        failures.append(f"POST /v1/ingest: {problem}")
    if _files(cfg.raw_dir) != raw_before:
        failures.append("ingest wrote a raw batch before refusing")
    exported = client.post("/v1/admin/export", headers={"Origin": origin, **auth})
    for problem in _problems(exported, None):
        failures.append(f"POST /v1/admin/export: {problem}")
    if _files(cfg.curated_dir):
        failures.append("export wrote curated parquet before refusing")

    pinned = client.get("/v1/orders", headers={"Origin": PINNED, **auth, })
    # The pinned origin is not in the default allow-list in this test on purpose:
    # a valid bearer token must not widen the origin check. Pinning is the other test.
    for problem in _problems(pinned, ADDRESS):
        failures.append(f"GET /v1/orders pinned-but-unlisted: {problem}")
    assert not failures, "\n".join(failures)


def test_listed_origin_still_works_with_bearer_token(open_app):
    client, _cfg = open_app(
        token=TOKEN,
        allow_no_auth=False,
        allowed_origins=frozenset({PINNED}),
    )
    auth = {"Authorization": f"Bearer {TOKEN}"}
    _seed(client, headers=auth)
    res = client.get(
        f"/v1/orders/{ORDER_ID}",
        headers={"Origin": PINNED, **auth},
    )
    body = res.get_data(as_text=True)
    assert res.status_code == 200, body
    assert ADDRESS in body and LAST4 in body and PAYMENT in body
    assert res.headers["Access-Control-Allow-Origin"] == PINNED
    other = client.get(f"/v1/orders/{ORDER_ID}", headers={"Origin": OTHER_EXTENSIONS[0], **auth})
    _assert_refused(other, LAST4)
