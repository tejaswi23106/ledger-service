"""Regression tests for behaviour under load.

The API once borrowed its database connection in a FastAPI dependency. With more concurrent
requests than worker threads, every thread ended up waiting to borrow a connection while the
requests already holding connections waited for a thread to finish: nothing completed until
a 30-second pool timeout. These tests fail on that version."""

import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx
from psycopg_pool import PoolTimeout

from tests.conftest import db_fund


def test_many_concurrent_requests_all_complete_quickly(live_server, merchant, conn):
    _, accounts = db_fund(conn, merchant["id"], amount=10**9, n=10)
    headers = {"Authorization": f"Bearer {merchant['key']}"}

    def one(i):
        t0 = time.perf_counter()
        r = httpx.post(f"{live_server}/v1/transfers", headers=headers | {"Idempotency-Key": str(uuid.uuid4())},
                       json={"from_account": accounts[i % 10], "to_account": accounts[(i + 3) % 10],
                             "amount": 1, "currency": "INR"}, timeout=60)
        return r.status_code, time.perf_counter() - t0

    with ThreadPoolExecutor(max_workers=200) as ex:  # far more clients than worker threads or connections
        results = list(ex.map(one, range(400)))

    codes = [c for c, _ in results]
    assert codes.count(201) == 400, {c: codes.count(c) for c in set(codes)}
    assert max(t for _, t in results) < 15  # the old version stalled for 30 s+


def test_exhausted_pool_returns_503_quickly(client, monkeypatch):
    from ledger import db

    def busy(*_, **__):
        raise PoolTimeout("couldn't get a connection after 5.00 sec")

    monkeypatch.setattr(db.get_pool(), "connection", busy)
    r = client.get("/health")
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "overloaded" and r.headers["Retry-After"] == "1"
