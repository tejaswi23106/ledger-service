"""Tests run against a REAL PostgreSQL and Redis (mocks would hide exactly the locking and
transaction bugs these tests exist to catch).

Defaults: postgresql://postgres@127.0.0.1:5432/ledger_test and redis://127.0.0.1:6379/15.
Override with TEST_DATABASE_URL / TEST_REDIS_URL. The test database is wiped on every run."""

from __future__ import annotations

import os
import socket
import threading
import time

os.environ["DATABASE_URL"] = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger_test")
os.environ["REDIS_URL"] = os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/15")
os.environ.setdefault("RATE_LIMIT_CAPACITY", "100000")
os.environ.setdefault("RATE_LIMIT_REFILL_PER_SEC", "100000")
os.environ.setdefault("DB_POOL_MAX", "40")
os.environ.setdefault("LOG_LEVEL", "WARNING")

import psycopg  # noqa: E402
import pytest  # noqa: E402
import redis  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from ledger import ledger  # noqa: E402
from ledger.auth import create_merchant  # noqa: E402
from ledger.config import get_settings  # noqa: E402
from ledger.db import close_pool, get_pool, migrate  # noqa: E402

TABLES = ["webhook_deliveries", "webhook_endpoints", "outbox", "idempotency_keys", "ledger_entries",
          "transfers", "holds", "balances", "accounts", "api_keys", "merchants"]


@pytest.fixture(scope="session", autouse=True)
def database():
    url = os.environ["DATABASE_URL"]
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")
    migrate(url)
    yield
    close_pool()


@pytest.fixture(autouse=True)
def clean(database):
    with get_pool().connection() as conn:
        conn.execute(f"TRUNCATE {', '.join(TABLES)} RESTART IDENTITY CASCADE")
    redis.Redis.from_url(os.environ["REDIS_URL"]).flushdb()
    yield


@pytest.fixture
def pool():
    return get_pool()


@pytest.fixture
def conn(pool):
    with pool.connection() as c:
        yield c


@pytest.fixture
def merchant(conn):
    merchant_id, key = create_merchant(conn, "Test Merchant")
    return {"id": merchant_id, "key": key}


@pytest.fixture
def app():
    from ledger.api import create_app

    return create_app(get_settings())


@pytest.fixture
def client(app):
    with TestClient(app) as c:
        yield c


class Api:
    """Small helper: authenticated requests and common setup steps."""

    def __init__(self, http, key: str):
        self.http = http
        self.headers = {"Authorization": f"Bearer {key}"}
        self._n = 0

    def _key(self):
        self._n += 1
        return f"test-key-{self._n}-{time.monotonic_ns()}"

    def post(self, path, json=None, key: str | None | bool = True, **kw):
        headers = dict(self.headers)
        if key is True:
            headers["Idempotency-Key"] = self._key()
        elif key:
            headers["Idempotency-Key"] = key
        return self.http.post(path, json=json, headers=headers, **kw)

    def get(self, path, **kw):
        return self.http.get(path, headers=self.headers, **kw)

    def account(self, currency="INR", overdraft=False, name=""):
        r = self.post("/v1/accounts", {"currency": currency, "allow_overdraft": overdraft, "name": name}, key=False)
        assert r.status_code == 201, r.text
        return r.json()["id"]

    def transfer(self, src, dst, amount, currency="INR", key: str | bool = True):
        return self.post("/v1/transfers", {"from_account": src, "to_account": dst, "amount": amount,
                                           "currency": currency}, key=key)

    def balance(self, account_id):
        return self.get(f"/v1/accounts/{account_id}/balance").json()


@pytest.fixture
def api(client, merchant):
    return Api(client, merchant["key"])


@pytest.fixture
def funded(api):
    """A funding account (may go negative: it stands for money from outside) and two customer
    accounts holding 100,000 each."""
    funding = api.account(overdraft=True, name="funding")
    a, b = api.account(name="a"), api.account(name="b")
    for acc in (a, b):
        assert api.transfer(funding, acc, 100_000).status_code == 201
    return {"funding": funding, "a": a, "b": b}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def live_server(app):
    """The app served by a real uvicorn on a random port, for true concurrent HTTP tests."""
    import uvicorn

    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.05)
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    thread.join(timeout=5)


def db_fund(conn, merchant_id, amount=100_000, n=2, currency="INR"):
    """Create a funding account and n accounts holding `amount`, directly through the domain layer."""
    with conn.transaction():
        funding = ledger.create_account(conn, merchant_id, currency, "funding", allow_overdraft=True)["id"]
        accounts = [ledger.create_account(conn, merchant_id, currency, f"acc{i}")["id"] for i in range(n)]
        for acc in accounts:
            ledger.post_transfer(conn, merchant_id, funding, acc, amount, currency)
    return funding, accounts
