"""Property-based test: Hypothesis generates random sequences of ledger operations and checks the
invariants after every step, against a simple in-memory model of what the balances should be."""

from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

from ledger import ledger
from ledger.auth import create_merchant
from ledger.db import get_pool
from ledger.errors import BusinessRuleError
from ledger.reconcile import reconcile

N_ACCOUNTS = 4


class LedgerMachine(RuleBasedStateMachine):
    @initialize()
    def setup(self):
        self.pool = get_pool()
        with self.pool.connection() as conn:
            self.merchant, _ = create_merchant(conn, "prop")
            with conn.transaction():
                self.funding = ledger.create_account(conn, self.merchant, "INR", allow_overdraft=True)["id"]
                self.accounts = [ledger.create_account(conn, self.merchant, "INR")["id"] for _ in range(N_ACCOUNTS)]
        self.posted = {a: 0 for a in self.accounts} | {self.funding: 0}
        self.pending = {a: 0 for a in self.accounts}
        self.holds = {}  # hold id -> (account, amount)

    def _available(self, acc):
        return self.posted[acc] - self.pending.get(acc, 0)

    def _tx(self, fn):
        with self.pool.connection() as conn:
            with conn.transaction():
                return fn(conn)

    @rule(i=st.integers(0, N_ACCOUNTS - 1), amount=st.integers(1, 50_000))
    def fund(self, i, amount):
        acc = self.accounts[i]
        self._tx(lambda c: ledger.post_transfer(c, self.merchant, self.funding, acc, amount, "INR"))
        self.posted[self.funding] -= amount
        self.posted[acc] += amount

    @rule(i=st.integers(0, N_ACCOUNTS - 1), j=st.integers(0, N_ACCOUNTS - 1), amount=st.integers(1, 60_000),
          strategy=st.sampled_from(["pessimistic", "optimistic"]))
    def transfer(self, i, j, amount, strategy):
        if i == j:
            return
        src, dst = self.accounts[i], self.accounts[j]
        should_work = self._available(src) >= amount
        try:
            self._tx(lambda c: ledger.post_transfer(c, self.merchant, src, dst, amount, "INR", strategy=strategy))
            assert should_work, "transfer succeeded without enough funds"
            self.posted[src] -= amount
            self.posted[dst] += amount
        except BusinessRuleError as exc:
            assert not should_work and exc.code == "insufficient_funds"

    @rule(i=st.integers(0, N_ACCOUNTS - 1), amount=st.integers(1, 40_000))
    def hold(self, i, amount):
        acc = self.accounts[i]
        should_work = self._available(acc) >= amount
        try:
            h = self._tx(lambda c: ledger.create_hold(c, self.merchant, acc, amount, "INR", 3600))
            assert should_work
            self.pending[acc] += amount
            self.holds[h["id"]] = (acc, amount)
        except BusinessRuleError:
            assert not should_work

    @precondition(lambda self: self.holds)
    @rule(data=st.data(), fraction=st.floats(0.01, 1.0))
    def capture(self, data, fraction):
        hold_id = data.draw(st.sampled_from(sorted(self.holds)))
        acc, amount = self.holds.pop(hold_id)
        dst = next(a for a in self.accounts if a != acc)
        take = max(1, int(amount * fraction))
        self._tx(lambda c: ledger.capture_hold(c, self.merchant, hold_id, dst, take))
        self.pending[acc] -= amount
        self.posted[acc] -= take
        self.posted[dst] += take

    @precondition(lambda self: self.holds)
    @rule(data=st.data())
    def void(self, data):
        hold_id = data.draw(st.sampled_from(sorted(self.holds)))
        acc, amount = self.holds.pop(hold_id)
        self._tx(lambda c: ledger.void_hold(c, self.merchant, hold_id))
        self.pending[acc] -= amount

    @invariant()
    def matches_model_and_reconciles(self):
        if not hasattr(self, "pool"):
            return
        with self.pool.connection() as conn:
            for acc, posted in self.posted.items():
                got = ledger.get_account(conn, self.merchant, acc)
                assert got["posted"] == posted
                assert got["pending"] == self.pending.get(acc, 0)
                if acc != self.funding:
                    assert got["available"] >= 0
            assert sum(self.posted.values()) == 0  # money is only ever moved
            assert not any(reconcile(conn).values())


TestLedgerProperties = LedgerMachine.TestCase
TestLedgerProperties.settings = settings(
    max_examples=25, stateful_step_count=25, deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture])
