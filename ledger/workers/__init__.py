"""Background workers: outbox relay, webhook sender, maintenance (hold expiry, key cleanup)."""

from __future__ import annotations

import logging
import threading
import time
from typing import Callable

log = logging.getLogger("ledger.workers")


def run_forever(name: str, step: Callable[[], int], idle_seconds: float, stop: threading.Event):
    """Call `step` repeatedly. When it reports work done, call again at once; when idle, sleep.
    An error in one step is logged and the loop continues after a pause."""
    log.info("worker started", extra={"fields": {"worker": name}})
    while not stop.is_set():
        try:
            done = step()
        except Exception:
            log.exception("worker step failed", extra={"fields": {"worker": name}})
            stop.wait(min(idle_seconds * 5, 10))
            continue
        if not done:
            stop.wait(idle_seconds)
    log.info("worker stopped", extra={"fields": {"worker": name}})
