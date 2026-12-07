"""Reconciliation catches tampering; the rate limiter refuses bursts and fails open."""

from dataclasses import replace

from fastapi.testclient import TestClient

from ledger.api import create_app
from ledger.config import get_settings
from ledger.ratelimit import RateLimiter
from ledger.reconcile import reconcile
from tests.conftest import Api


def test_clean_ledger_reconciles(api, funded, conn):
    api.transfer(funded["a"], funded["b"], 10)
    assert not any(reconcile(conn).values())


def test_reconcile_detects_a_tampered_balance(api, funded, conn):
    conn.execute("UPDATE balances SET posted = posted + 1 WHERE account_id = %s", (funded["a"],))
    report = reconcile(conn)
    assert [r["account_id"] for r in report["balance_vs_entries"]] == [funded["a"]]
    assert report["currency_totals"][0]["total"] == 1


def test_rate_limit_refuses_bursts(merchant):
    settings = replace(get_settings(), rate_limit_capacity=3, rate_limit_refill_per_sec=0.01)
    with TestClient(create_app(settings)) as http:
        api = Api(http, merchant["key"])
        codes = [api.get("/v1/events").status_code for _ in range(5)]
        assert codes[:3] == [200, 200, 200] and codes[3:] == [429, 429]
        r = api.get("/v1/events")
        assert r.json()["error"]["code"] == "rate_limited" and int(r.headers["Retry-After"]) >= 1


def test_rate_limiter_fails_open_when_redis_is_down():
    limiter = RateLimiter("redis://127.0.0.1:1/0", capacity=1, refill_per_sec=1)
    assert all(limiter.check("m")[0] for _ in range(5))
