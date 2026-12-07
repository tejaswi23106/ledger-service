"""Reconciliation: independent checks that the stored balances agree with the ledger.

All checks run in ONE read-only REPEATABLE READ transaction, so they see a single consistent
snapshot. In READ COMMITTED each query would see a different moment, and transfers committing
between queries would show up as false mismatches."""

from __future__ import annotations

from . import metrics

CHECKS = {
    # stored posted balance vs credits - debits in the entries
    "balance_vs_entries": """
        SELECT b.account_id::text AS account_id, b.posted AS stored, COALESCE(e.net, 0) AS expected
          FROM balances b
          LEFT JOIN (SELECT account_id,
                            SUM(CASE WHEN direction = 'credit' THEN amount ELSE -amount END) AS net
                       FROM ledger_entries GROUP BY account_id) e ON e.account_id = b.account_id
         WHERE b.posted <> COALESCE(e.net, 0)""",
    # stored pending amount vs the sum of active holds
    "pending_vs_holds": """
        SELECT b.account_id::text AS account_id, b.pending_out AS stored, COALESCE(h.total, 0) AS expected
          FROM balances b
          LEFT JOIN (SELECT account_id, SUM(amount) AS total FROM holds
                      WHERE status = 'active' GROUP BY account_id) h ON h.account_id = b.account_id
         WHERE b.pending_out <> COALESCE(h.total, 0)""",
    # every transfer has exactly one debit and one credit of the same amount
    "unbalanced_transfers": """
        SELECT transfer_id::text AS transfer_id, COUNT(*) AS entries,
               SUM(CASE WHEN direction = 'debit' THEN amount ELSE -amount END) AS net
          FROM ledger_entries GROUP BY transfer_id
        HAVING COUNT(*) <> 2 OR SUM(CASE WHEN direction = 'debit' THEN amount ELSE -amount END) <> 0""",
    # double entry: money only moves, so all balances in a currency sum to zero
    "currency_totals": """
        SELECT currency, SUM(posted) AS total FROM balances GROUP BY currency HAVING SUM(posted) <> 0""",
}


def reconcile(conn) -> dict[str, list[dict]]:
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        report = {name: [dict(r) for r in conn.execute(sql).fetchall()] for name, sql in CHECKS.items()}
    metrics.RECONCILE_MISMATCHES.set(sum(len(v) for v in report.values()))
    return report
