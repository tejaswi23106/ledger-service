"""Compare pessimistic and optimistic locking under contention.

    python bench/lock_bench.py --threads 16 --ops 4000 --accounts 1 --accounts 50

`--accounts 1` = every transfer debits the same "hot" account (maximum contention);
`--accounts 50` = transfers spread over 50 accounts. Runs against DATABASE_URL, so point it at a
scratch database (default: ledger_bench). Results go to bench/results/ with the machine details.

This drives the domain layer directly (no HTTP), so it measures database locking behaviour,
not web-server overhead. Use the k6 scripts for end-to-end API numbers."""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger_bench")

from ledger import ledger  # noqa: E402
from ledger.auth import create_merchant  # noqa: E402
from ledger.db import close_pool, get_pool, migrate  # noqa: E402
from ledger.errors import BusinessRuleError, Conflict  # noqa: E402
from ledger.service import execute_write  # noqa: E402


def pct(values, p):
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))] if s else float("nan")


def setup(pool, n_accounts: int, balance: int):
    with pool.connection() as conn:
        merchant, _ = create_merchant(conn, f"bench-{time.time()}")
        with conn.transaction():
            funding = ledger.create_account(conn, merchant, "INR", allow_overdraft=True)["id"]
            sources = [ledger.create_account(conn, merchant, "INR")["id"] for _ in range(n_accounts)]
            sinks = [ledger.create_account(conn, merchant, "INR")["id"] for _ in range(max(8, n_accounts))]
            for s in sources:
                ledger.post_transfer(conn, merchant, funding, s, balance, "INR")
    return merchant, sources, sinks


def run(pool, strategy: str, threads: int, ops: int, n_accounts: int) -> dict:
    merchant, sources, sinks = setup(pool, n_accounts, balance=10**12)
    rng = random.Random(1)
    jobs = [(rng.choice(sources), rng.choice(sinks)) for _ in range(ops)]
    latencies, outcome = [], {"ok": 0, "contention": 0, "refused": 0}
    retries_before = _retries(strategy)

    def one(job):
        src, dst = job
        t0 = time.perf_counter()
        try:
            with pool.connection() as conn:
                execute_write(conn, merchant,
                              lambda c: ledger.post_transfer(c, merchant, src, dst, 1, "INR", strategy=strategy),
                              strategy=strategy, max_retries=20)
            result = "ok"
        except Conflict:
            result = "contention"
        except BusinessRuleError:
            result = "refused"
        return result, (time.perf_counter() - t0) * 1000

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as ex:
        for result, ms in ex.map(one, jobs):
            outcome[result] += 1
            if result == "ok":
                latencies.append(ms)
    wall = time.perf_counter() - start
    return {
        "strategy": strategy, "threads": threads, "ops": ops, "source_accounts": n_accounts,
        "succeeded": outcome["ok"], "gave_up_contention": outcome["contention"],
        "throughput_per_s": round(outcome["ok"] / wall, 1),
        "p50_ms": round(pct(latencies, 50), 2), "p95_ms": round(pct(latencies, 95), 2),
        "p99_ms": round(pct(latencies, 99), 2), "mean_ms": round(statistics.mean(latencies), 2) if latencies else None,
        "optimistic_retries": int(_retries(strategy) - retries_before),
    }


def _retries(strategy):
    from ledger import metrics

    return metrics.TRANSFER_RETRIES.labels(strategy)._value.get()


def machine() -> dict:
    with get_pool().connection() as conn:
        pg = conn.execute("SHOW server_version").fetchone()["server_version"]
    return {"python": platform.python_version(), "platform": platform.platform(), "cpus": os.cpu_count(),
            "postgres": pg, "date": datetime.now(timezone.utc).isoformat(timespec="seconds")}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--threads", type=int, default=16)
    p.add_argument("--ops", type=int, default=4000)
    p.add_argument("--accounts", type=int, action="append", help="source accounts (repeatable)")
    p.add_argument("--repeat", type=int, default=3, help="runs per setting; the median run is reported")
    args = p.parse_args()
    migrate()
    pool = get_pool()
    rows = []
    for n in args.accounts or [1, 50]:
        for strategy in ("pessimistic", "optimistic"):
            runs = [run(pool, strategy, args.threads, args.ops, n) for _ in range(args.repeat)]
            best = sorted(runs, key=lambda r: r["throughput_per_s"])[len(runs) // 2]
            rows.append(best)
            print(json.dumps(best))
    out = Path(__file__).parent / "results" / f"lock_bench_{datetime.now():%Y%m%d_%H%M%S}.json"
    out.write_text(json.dumps({"machine": machine(), "results": rows}, indent=2))
    print(f"\nsaved {out}")
    close_pool()


if __name__ == "__main__":
    main()
