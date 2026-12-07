"""Runs a write as one transaction, with idempotency and optimistic-lock retries."""

from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Callable

from . import idempotency, metrics
from .errors import APIError, Conflict, OptimisticConflict

log = logging.getLogger(__name__)

# Business errors are part of the request's result and are replayed like successes.
# 409 and 429 are about timing, not the request, so a retry should run again.
_REPLAYABLE_ERRORS = {400, 404, 422}


@dataclass
class Result:
    status: int
    body: dict
    replayed: bool = False


def execute_write(conn, merchant_id: str, op: Callable[[object], dict], *, status: int = 201,
                  idem_key: str | None = None, method: str = "", path: str = "", request_body: dict | None = None,
                  lock_seconds: int = 30, max_retries: int = 10, strategy: str = "pessimistic") -> Result:
    if idem_key:
        begun = idempotency.begin(conn, merchant_id, idem_key, method, path, request_body or {}, lock_seconds)
        if begun.replay:
            metrics.IDEMPOTENT_REPLAYS.inc()
            return Result(begun.status, begun.body, replayed=True)

    attempt = 0
    while True:
        try:
            with conn.transaction():
                body = op(conn)
                if idem_key:
                    idempotency.complete(conn, merchant_id, idem_key, status, body)
            return Result(status, body)
        except OptimisticConflict:
            attempt += 1
            metrics.TRANSFER_RETRIES.labels(strategy).inc()
            if attempt > max_retries:
                if idem_key:
                    idempotency.release(conn, merchant_id, idem_key)
                raise Conflict("The account is busy; retry the request.", code="lock_contention")
            # Full jitter: spreads retries out so they don't collide again in lockstep.
            time.sleep(random.uniform(0, min(0.05, 0.002 * 2 ** attempt)))
        except idempotency.AlreadyCompleted:
            stored = idempotency.stored_response(conn, merchant_id, idem_key)
            metrics.IDEMPOTENT_REPLAYS.inc()
            return Result(stored[0], stored[1], replayed=True)
        except APIError as exc:
            if idem_key:
                if exc.status in _REPLAYABLE_ERRORS:
                    try:
                        with conn.transaction():
                            idempotency.complete(conn, merchant_id, idem_key, exc.status, exc.body())
                    except idempotency.AlreadyCompleted:
                        pass
                else:
                    idempotency.release(conn, merchant_id, idem_key)
            raise
        except Exception:
            if idem_key:
                try:
                    idempotency.release(conn, merchant_id, idem_key)
                except Exception:  # pragma: no cover - the original error matters more
                    log.exception("could not release idempotency key")
            raise
