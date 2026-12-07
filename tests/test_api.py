"""Transfers, accounts, auth and pagination through the HTTP API."""

import psycopg
import pytest

from ledger.auth import create_merchant
from tests.conftest import Api


def test_transfer_moves_money_and_writes_two_entries(api, funded):
    r = api.transfer(funded["a"], funded["b"], 2_500)
    assert r.status_code == 201, r.text
    t = r.json()
    assert t["amount"] == 2_500 and t["status"] == "posted"
    assert api.balance(funded["a"])["available"] == 97_500
    assert api.balance(funded["b"])["available"] == 102_500

    entries = api.get(f"/v1/accounts/{funded['a']}/entries").json()["data"]
    newest = entries[0]
    assert newest["transfer_id"] == t["id"] and newest["direction"] == "debit"
    assert newest["amount"] == 2_500 and newest["balance_after"] == 97_500


def test_insufficient_funds_is_refused_and_changes_nothing(api, funded):
    r = api.transfer(funded["a"], funded["b"], 100_001)
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "insufficient_funds"
    assert api.balance(funded["a"])["available"] == 100_000


@pytest.mark.parametrize("amount", [0, -5, 10.5, "100", True])
def test_amount_must_be_a_positive_integer(api, funded, amount):
    r = api.transfer(funded["a"], funded["b"], amount)
    assert r.status_code == 400, r.text
    assert r.json()["error"]["type"] == "invalid_request_error"


def test_currency_mismatch(api, funded):
    usd = api.account(currency="USD")
    r = api.transfer(funded["a"], usd, 100)
    assert r.status_code == 422 and r.json()["error"]["code"] == "currency_mismatch"


def test_same_account(api, funded):
    r = api.transfer(funded["a"], funded["a"], 100)
    assert r.status_code == 400 and r.json()["error"]["code"] == "same_account"


def test_money_moving_endpoints_require_idempotency_key(api, funded):
    r = api.transfer(funded["a"], funded["b"], 100, key=False)
    assert r.status_code == 400 and r.json()["error"]["code"] == "idempotency_key_required"


def test_merchants_cannot_see_or_move_each_others_money(client, conn, api, funded):
    _, other_key = create_merchant(conn, "Other")
    other = Api(client, other_key)
    assert other.get(f"/v1/accounts/{funded['a']}").status_code == 404
    mine = other.account(overdraft=True)
    r = other.transfer(funded["a"], mine, 100)
    assert r.status_code == 404
    assert api.balance(funded["a"])["available"] == 100_000


def test_auth(client, conn, funded):
    assert client.get(f"/v1/accounts/{funded['a']}").status_code == 401
    bad = client.get(f"/v1/accounts/{funded['a']}", headers={"Authorization": "Bearer sk_nope"})
    assert bad.status_code == 401 and bad.json()["error"]["code"] == "invalid_api_key"
    _, read_only = create_merchant(conn, "Reader", scopes=("read",))
    r = Api(client, read_only).post("/v1/accounts", {"currency": "INR"}, key=False)
    assert r.status_code == 403 and r.json()["error"]["code"] == "missing_scope"


def test_keyset_pagination_returns_every_entry_once_newest_first(api, funded):
    for i in range(7):
        assert api.transfer(funded["a"], funded["b"], 10 + i).status_code == 201
    seen, cursor = [], None
    while True:
        params = {"limit": 3} | ({"starting_after": cursor} if cursor else {})
        page = api.get(f"/v1/accounts/{funded['a']}/entries", params=params).json()
        seen += [e["id"] for e in page["data"]]
        if not page["has_more"]:
            break
        cursor = page["next_starting_after"]
    assert len(seen) == len(set(seen)) == 8  # 7 debits + the funding credit
    assert seen == sorted(seen, reverse=True)


def test_ledger_entries_are_append_only(conn, api, funded):
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        conn.execute("UPDATE ledger_entries SET amount = 1")
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        conn.execute("DELETE FROM ledger_entries")


def test_database_constraint_blocks_overdraft_even_if_code_is_bypassed(conn, funded):
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("UPDATE balances SET posted = -1 WHERE account_id = %s", (funded["a"],))


def test_events_feed_lists_transfers(api, funded):
    api.transfer(funded["a"], funded["b"], 5)
    events = api.get("/v1/events", params={"limit": 5}).json()["data"]
    assert events[0]["event_type"] == "transfer.posted"
    assert events[0]["payload"]["amount"] == 5


def test_request_id_is_echoed(client):
    r = client.get("/health", headers={"X-Request-Id": "abc123"})
    assert r.status_code == 200 and r.headers["X-Request-Id"] == "abc123"


def test_metrics_endpoint(client):
    assert "ledger_http_requests_total" in client.get("/metrics").text
