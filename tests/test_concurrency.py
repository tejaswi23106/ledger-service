"""Many threads moving money at once: no lost updates, no overdrafts, no deadlocks, for both
locking strategies."""

import random
import threading
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from ledger import ledger
from ledger.errors import BusinessRuleError, Conflict
from ledger.reconcile import reconcile
from ledger.service import execute_write
from tests.conftest import db_fund

STRATEGIES = ["pessimistic", "optimistic"]


def _transfer(pool, merchant_id, src, dst, amount, strategy, max_retries=50):
    with pool.connection() as conn:
        return execute_write(
            conn, merchant_id,
            lambda c: ledger.post_transfer(c, merchant_id, src, dst, amount, "INR", strategy=strategy),
            max_retries=max_retries, strategy=strategy)


def _sum_posted(conn):
    return conn.execute("SELECT SUM(posted) AS s FROM balances").fetchone()["s"]


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_random_concurrent_transfers_conserve_money(pool, conn, merchant, strategy):
    _, accounts = db_fund(conn, merchant["id"], amount=10_000, n=5)
    rng = random.Random(7)
    jobs = []
    for _ in range(400):
        src, dst = rng.sample(accounts, 2)
        jobs.append((src, dst, rng.randint(1, 3_000)))

    ok = refused = 0
    lock = threading.Lock()

    def run(job):
        nonlocal ok, refused
        try:
            _transfer(pool, merchant["id"], *job, strategy)
            with lock:
                ok += 1
        except (BusinessRuleError, Conflict):
            with lock:
                refused += 1

    with ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(run, jobs))

    assert ok + refused == 400 and ok > 0
    assert _sum_posted(conn) == 0  # double entry: every debit has its credit
    for acc in accounts:
        assert ledger.get_account(conn, merchant["id"], acc)["available"] >= 0
    entries = conn.execute("SELECT count(*) AS n FROM ledger_entries").fetchone()["n"]
    assert entries == 2 * (ok + 5)  # + the 5 funding transfers
    assert not any(reconcile(conn).values())


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_hot_account_never_overdraws(pool, conn, merchant, strategy):
    """200 concurrent attempts to spend 1 unit from an account holding exactly 100."""
    _, (hot, sink) = db_fund(conn, merchant["id"], amount=100, n=2)
    results = []

    def spend(_):
        try:
            _transfer(pool, merchant["id"], hot, sink, 1, strategy)
            return "ok"
        except BusinessRuleError:
            return "refused"
        except Conflict:
            return "contention"

    with ThreadPoolExecutor(max_workers=20) as ex:
        results = list(ex.map(spend, range(200)))

    succeeded = results.count("ok")
    balance = ledger.get_account(conn, merchant["id"], hot)["available"]
    assert balance == 100 - succeeded >= 0
    if strategy == "pessimistic":
        assert succeeded == 100  # with row locks every request is served in turn
    assert not any(reconcile(conn).values())


def test_opposite_direction_transfers_do_not_deadlock(pool, conn, merchant):
    """A->B and B->A at the same time would deadlock if rows were locked in request order;
    locking in account-id order prevents it."""
    _, (a, b) = db_fund(conn, merchant["id"], amount=100_000, n=2)
    errors = []

    def run(i):
        src, dst = (a, b) if i % 2 else (b, a)
        try:
            _transfer(pool, merchant["id"], src, dst, 1, "pessimistic")
        except psycopg.errors.DeadlockDetected as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(run, range(300)))
    assert not errors
    assert ledger.get_account(conn, merchant["id"], a)["available"] == 100_000
