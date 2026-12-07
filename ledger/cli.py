"""Command line.

  ledger migrate                     apply database migrations
  ledger create-merchant NAME        create a merchant and print its API key (shown once)
  ledger worker relay|sender|maintenance|all [--metrics-port 9101]
  ledger reconcile                   run the reconciliation checks; exit 1 on any mismatch
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading

from .config import get_settings
from .db import close_pool, get_pool, migrate
from .logging_setup import setup_logging


def cmd_migrate(_):
    applied = migrate()
    print("applied:", ", ".join(applied) if applied else "nothing (up to date)")


def cmd_create_merchant(args):
    from .auth import create_merchant

    with get_pool().connection() as conn:
        merchant_id, key = create_merchant(conn, args.name)
    print(json.dumps({"merchant_id": merchant_id, "api_key": key}, indent=2))
    print("Store this API key now; it cannot be shown again.", file=sys.stderr)


def cmd_reconcile(_):
    from .reconcile import reconcile

    with get_pool().connection() as conn:
        report = reconcile(conn)
    print(json.dumps(report, indent=2, default=str))
    return 1 if any(report.values()) else 0


def cmd_worker(args):
    from prometheus_client import start_http_server

    from . import idempotency, ledger
    from .workers import run_forever
    from .workers.relay import outbox_lag_seconds, relay_once
    from .workers.sender import send_once

    settings = get_settings()
    setup_logging(settings.log_level)
    pool = get_pool(settings)
    if args.metrics_port:
        start_http_server(args.metrics_port)

    def relay_step():
        with pool.connection() as conn:
            n = relay_once(conn)
            outbox_lag_seconds(conn)
        return n

    def sender_step():
        return send_once(pool, settings)

    last_reconcile = [0.0]

    def maintenance_step():
        import time

        from .reconcile import reconcile

        with pool.connection() as conn:
            expired = ledger.expire_holds(conn)
            idempotency.purge_expired(conn, settings.idempotency_ttl_hours)
            outbox_lag_seconds(conn)
            if time.monotonic() - last_reconcile[0] >= settings.reconcile_interval_seconds:
                report = reconcile(conn)  # sets the ledger_reconcile_mismatches gauge
                last_reconcile[0] = time.monotonic()
                if any(report.values()):
                    logging.getLogger("ledger.reconcile").error(
                        "reconciliation mismatches", extra={"fields": {"report": report}})
        return expired

    steps = {"relay": (relay_step, 0.2), "sender": (sender_step, 0.5), "maintenance": (maintenance_step, 5.0)}
    names = list(steps) if args.kind == "all" else [args.kind]
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    threads = [threading.Thread(target=run_forever, args=(n, *steps[n], stop), daemon=True) for n in names]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def main(argv=None):
    p = argparse.ArgumentParser(prog="ledger", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate").set_defaults(func=cmd_migrate)
    m = sub.add_parser("create-merchant")
    m.add_argument("name")
    m.set_defaults(func=cmd_create_merchant)
    sub.add_parser("reconcile").set_defaults(func=cmd_reconcile)
    w = sub.add_parser("worker")
    w.add_argument("kind", choices=["relay", "sender", "maintenance", "all"])
    w.add_argument("--metrics-port", type=int, default=0)
    w.set_defaults(func=cmd_worker)
    args = p.parse_args(argv)
    try:
        return args.func(args) or 0
    finally:
        close_pool()


if __name__ == "__main__":
    sys.exit(main())
