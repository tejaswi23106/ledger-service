"""Retries must never move money twice."""

from concurrent.futures import ThreadPoolExecutor

import httpx

from ledger import idempotency, ledger
from ledger.service import execute_write
from tests.conftest import db_fund


def test_retry_returns_the_original_response(api, funded):
    first = api.transfer(funded["a"], funded["b"], 700, key="order-42")
    again = api.transfer(funded["a"], funded["b"], 700, key="order-42")
    assert first.status_code == again.status_code == 201
    assert first.json() == again.json()
    assert again.headers["Idempotent-Replayed"] == "true"
    assert api.balance(funded["a"])["available"] == 99_300  # moved once


def test_same_key_different_request_is_rejected(api, funded):
    assert api.transfer(funded["a"], funded["b"], 700, key="k").status_code == 201
    r = api.transfer(funded["a"], funded["b"], 701, key="k")
    assert r.status_code == 422 and r.json()["error"]["code"] == "idempotency_key_reused"


def test_business_errors_are_replayed_too(api, funded):
    """A refused request stays refused under the same key, even if it would now succeed."""
    r1 = api.transfer(funded["a"], funded["b"], 150_000, key="big")
    assert r1.status_code == 422
    api.transfer(funded["funding"], funded["a"], 100_000)  # now there would be enough
    r2 = api.transfer(funded["a"], funded["b"], 150_000, key="big")
    assert r2.status_code == 422 and r2.json() == r1.json()
    assert r2.headers["Idempotent-Replayed"] == "true"


def test_parallel_requests_with_one_key_move_money_once(live_server, merchant, conn):
    _, (a, b) = db_fund(conn, merchant["id"])
    headers = {"Authorization": f"Bearer {merchant['key']}", "Idempotency-Key": "same-key"}
    body = {"from_account": a, "to_account": b, "amount": 1_000, "currency": "INR"}

    def send(_):
        with httpx.Client(base_url=live_server, timeout=10) as c:
            return c.post("/v1/transfers", json=body, headers=headers)

    with ThreadPoolExecutor(max_workers=10) as ex:
        responses = list(ex.map(send, range(10)))

    codes = [r.status_code for r in responses]
    assert set(codes) <= {201, 409}, codes  # 409 = "in progress, retry shortly"
    created = [r.json() for r in responses if r.status_code == 201]
    assert created and all(c == created[0] for c in created)  # every success has the same body
    count = conn.execute("SELECT count(*) AS n FROM transfers WHERE from_account = %s", (a,)).fetchone()["n"]
    assert count == 1
    with httpx.Client(base_url=live_server) as c:  # a retry after things settle replays the result
        assert c.post("/v1/transfers", json=body, headers=headers).json() == created[0]


def test_stale_in_progress_key_is_taken_over(conn, merchant):
    """If the first attempt crashed before committing, its lock expires and a retry proceeds."""
    _, (a, b) = db_fund(conn, merchant["id"])
    body = {"amount": 5}
    conn.execute(
        """INSERT INTO idempotency_keys (merchant_id, key, request_method, request_path, request_hash,
                                         status, locked_until)
           VALUES (%s, 'crashed', 'POST', '/v1/transfers', %s, 'in_progress', now() - interval '1 second')""",
        (merchant["id"], idempotency.request_hash("POST", "/v1/transfers", body)))
    res = execute_write(conn, merchant["id"],
                        lambda c: ledger.post_transfer(c, merchant["id"], a, b, 5, "INR"),
                        idem_key="crashed", method="POST", path="/v1/transfers", request_body=body)
    assert res.status == 201 and not res.replayed


def test_two_attempts_racing_on_a_stale_key_apply_once(conn, pool, merchant):
    """Attempt 1 is slow; its lock expires; attempt 2 takes over and commits first. When attempt 1
    finally tries to record its result, complete() finds the key done and attempt 1 rolls back."""
    _, (a, b) = db_fund(conn, merchant["id"])
    body = {"amount": 9}
    assert not idempotency.begin(conn, merchant["id"], "race", "POST", "/t", body, 30).replay
    conn.execute("UPDATE idempotency_keys SET locked_until = now() - interval '1 second' WHERE key = 'race'")

    with pool.connection() as conn2:  # attempt 2, start to finish
        res2 = execute_write(conn2, merchant["id"],
                             lambda c: ledger.post_transfer(c, merchant["id"], a, b, 9, "INR"),
                             idem_key="race", method="POST", path="/t", request_body=body)
    assert res2.status == 201

    # attempt 1 resumes: runs its business change and tries to complete the key
    try:
        with conn.transaction():
            ledger.post_transfer(conn, merchant["id"], a, b, 9, "INR")
            idempotency.complete(conn, merchant["id"], "race", 201, {"x": 1})
        raise AssertionError("attempt 1 should have been rolled back")
    except idempotency.AlreadyCompleted:
        pass
    n = conn.execute("SELECT count(*) AS n FROM transfers WHERE amount = 9").fetchone()["n"]
    assert n == 1
