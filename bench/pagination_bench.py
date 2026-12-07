"""OFFSET vs keyset pagination on one account with many entries.

    python bench/pagination_bench.py --entries 1000000

Seeds one account with N ledger entries directly in SQL (fast), then times fetching a 50-row
page at increasing depths both ways. Uses DATABASE_URL (default ledger_bench, a scratch database:
the seeded rows deliberately skip balance updates, so do not run it on real data)."""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from datetime import datetime
from pathlib import Path

os.environ.setdefault("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger_bench")

from ledger import ledger  # noqa: E402
from ledger.auth import create_merchant  # noqa: E402
from ledger.db import close_pool, get_pool, migrate  # noqa: E402

PAGE = 50


def seed(conn, n: int) -> str:
    merchant, _ = create_merchant(conn, "pagination-bench")
    with conn.transaction():
        a = ledger.create_account(conn, merchant, "INR", allow_overdraft=True)["id"]
        b = ledger.create_account(conn, merchant, "INR")["id"]
        conn.execute(
            """WITH t AS (
                 INSERT INTO transfers (merchant_id, from_account, to_account, amount, currency)
                 SELECT %s, %s, %s, 1, 'INR' FROM generate_series(1, %s)
                 RETURNING id)
               INSERT INTO ledger_entries (transfer_id, account_id, direction, amount, balance_after)
               SELECT id, %s, 'debit', 1, 0 FROM t""", (merchant, a, b, n, a))
    conn.execute("ANALYZE ledger_entries")
    return a


def timed(conn, sql, params, runs=15):
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        conn.execute(sql, params).fetchall()
        samples.append((time.perf_counter() - t0) * 1000)
    return round(statistics.median(samples), 3)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--entries", type=int, default=1_000_000)
    args = p.parse_args()
    migrate()
    with get_pool().connection() as conn:
        t0 = time.perf_counter()
        account = seed(conn, args.entries)
        print(f"seeded {args.entries:,} entries in {time.perf_counter() - t0:.1f}s")
        cols = "id, transfer_id, direction, amount, balance_after, created_at"
        offset_sql = f"SELECT {cols} FROM ledger_entries WHERE account_id = %s ORDER BY id DESC LIMIT {PAGE} OFFSET %s"
        keyset_sql = f"SELECT {cols} FROM ledger_entries WHERE account_id = %s AND id < %s ORDER BY id DESC LIMIT {PAGE}"
        rows = []
        depths = [d for d in (0, 1_000, 10_000, 100_000, 500_000, 900_000) if d < args.entries]
        for depth in depths:
            cursor = conn.execute(
                "SELECT id FROM ledger_entries WHERE account_id = %s ORDER BY id DESC LIMIT 1 OFFSET %s",
                (account, max(depth - 1, 0))).fetchone()["id"] + (1 if depth == 0 else 0)
            row = {"depth": depth, "offset_ms": timed(conn, offset_sql, (account, depth)),
                   "keyset_ms": timed(conn, keyset_sql, (account, cursor))}
            rows.append(row)
            print(json.dumps(row))
        deepest = depths[-1]
        plans = {
            "offset": [r["QUERY PLAN"] for r in conn.execute("EXPLAIN ANALYZE " + offset_sql, (account, deepest))],
            "keyset": [r["QUERY PLAN"] for r in conn.execute(
                "EXPLAIN ANALYZE " + keyset_sql, (account, cursor))],
        }
    out = Path(__file__).parent / "results" / f"pagination_{datetime.now():%Y%m%d_%H%M%S}.json"
    out.write_text(json.dumps({"entries": args.entries, "page": PAGE, "results": rows, "plans": plans}, indent=2))
    print(f"\nsaved {out} (includes EXPLAIN ANALYZE plans for depth {deepest:,})")
    close_pool()


if __name__ == "__main__":
    main()
