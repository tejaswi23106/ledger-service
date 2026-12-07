"""Webhook sender: at-least-once delivery with signatures, backoff and a dead-letter state.

1. Claim due deliveries in a short transaction: bump attempts and push next_attempt_at forward by
   a lease. If this process dies mid-send, the lease runs out and another sender retries it.
2. Send over HTTP OUTSIDE any transaction (never hold database locks during network calls).
3. Record the result: 2xx -> delivered; otherwise retry with exponential backoff and jitter,
   until max attempts, then 'dead'.

Receivers must deduplicate by the Ledger-Event-Id header: at-least-once means a delivery can
arrive twice (e.g. the receiver got it but the sender crashed before recording success)."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import random
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

from .. import metrics
from ..config import Settings

log = logging.getLogger("ledger.workers.sender")


def sign(secret: str, timestamp: int, body: bytes) -> str:
    """Ledger-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<body>">.
    Including the timestamp lets receivers reject replays of old messages."""
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify(secret: str, header: str, body: bytes, tolerance_seconds: int = 300, now: float | None = None) -> bool:
    """What a receiver does: recompute the HMAC and compare in constant time."""
    try:
        parts = dict(p.split("=", 1) for p in header.split(","))
        ts = int(parts["t"])
    except (ValueError, KeyError):
        return False
    if abs((now or time.time()) - ts) > tolerance_seconds:
        return False
    expected = sign(secret, ts, body).split("v1=", 1)[1]
    return hmac.compare_digest(expected, parts.get("v1", ""))


def backoff_seconds(attempt: int, base: float, cap: float) -> float:
    """Exponential backoff with 'equal jitter': half fixed, half random, so retries from many
    deliveries spread out instead of hitting a recovering receiver at the same instant."""
    delay = min(cap, base * 2 ** (attempt - 1))
    return delay / 2 + random.uniform(0, delay / 2)


def _claim(conn, batch: int, lease_seconds: int) -> list[dict]:
    with conn.transaction():
        claimed = conn.execute(
            """WITH due AS (
                   SELECT id FROM webhook_deliveries
                    WHERE status = 'pending' AND next_attempt_at <= now()
                    ORDER BY next_attempt_at LIMIT %s FOR UPDATE SKIP LOCKED)
               UPDATE webhook_deliveries d
                  SET attempts = d.attempts + 1,
                      next_attempt_at = now() + make_interval(secs => %s)
                 FROM due WHERE d.id = due.id
               RETURNING d.id""", (batch, lease_seconds)).fetchall()
        if not claimed:
            return []
        return conn.execute(
            """SELECT d.id, d.attempts, o.event_id, o.event_type, o.payload, o.created_at,
                      EXTRACT(EPOCH FROM o.created_at) AS created_epoch,
                      w.url, w.secret, w.enabled
                 FROM webhook_deliveries d
                 JOIN outbox o ON o.event_id = d.event_id
                 JOIN webhook_endpoints w ON w.id = d.endpoint_id
                WHERE d.id = ANY(%s)""", ([c["id"] for c in claimed],)).fetchall()


def _send(client: httpx.Client, d: dict) -> tuple[bool, int | None, str | None]:
    if not d["enabled"]:
        return False, None, "endpoint disabled"
    body = json.dumps({
        "id": str(d["event_id"]), "type": d["event_type"],
        "created": d["created_at"].isoformat(), "data": d["payload"],
    }, separators=(",", ":")).encode()
    headers = {
        "Content-Type": "application/json",
        "Ledger-Event-Id": str(d["event_id"]),
        "Ledger-Signature": sign(d["secret"], int(time.time()), body),
    }
    try:
        resp = client.post(d["url"], content=body, headers=headers)
    except httpx.HTTPError as exc:
        return False, None, f"{type(exc).__name__}: {exc}"[:500]
    if 200 <= resp.status_code < 300:
        return True, resp.status_code, None
    return False, resp.status_code, f"HTTP {resp.status_code}"


def _record(conn, d: dict, ok: bool, code: int | None, error: str | None, settings: Settings):
    if ok:
        conn.execute(
            """UPDATE webhook_deliveries SET status = 'delivered', delivered_at = now(),
                      last_status_code = %s, last_error = NULL WHERE id = %s""", (code, d["id"]))
        metrics.WEBHOOK_ATTEMPTS.labels("delivered").inc()
        metrics.WEBHOOK_DELIVERY_LAG.observe(max(0.0, time.time() - float(d["created_epoch"])))
    elif d["attempts"] >= settings.webhook_max_attempts or not d["enabled"]:
        conn.execute(
            """UPDATE webhook_deliveries SET status = 'dead', last_status_code = %s, last_error = %s
                WHERE id = %s""", (code, error, d["id"]))
        metrics.WEBHOOK_ATTEMPTS.labels("dead").inc()
        log.warning("webhook dead-lettered", extra={"fields": {"delivery": d["id"], "error": error}})
    else:
        delay = backoff_seconds(d["attempts"], settings.webhook_base_delay_seconds, settings.webhook_max_delay_seconds)
        conn.execute(
            """UPDATE webhook_deliveries SET next_attempt_at = now() + make_interval(secs => %s),
                      last_status_code = %s, last_error = %s WHERE id = %s""", (delay, code, error, d["id"]))
        metrics.WEBHOOK_ATTEMPTS.labels("retry").inc()


def send_once(pool, settings: Settings, batch: int = 50, concurrency: int = 10,
              client: httpx.Client | None = None) -> int:
    with pool.connection() as conn:
        due = _claim(conn, batch, settings.webhook_lease_seconds)
    if not due:
        return 0
    own_client = client is None
    client = client or httpx.Client(timeout=settings.webhook_timeout_seconds)
    try:
        with ThreadPoolExecutor(max_workers=min(concurrency, len(due))) as pool_ex:
            results = list(pool_ex.map(lambda d: _send(client, d), due))
    finally:
        if own_client:
            client.close()
    with pool.connection() as conn:
        for d, (ok, code, error) in zip(due, results):
            _record(conn, d, ok, code, error, settings)
    return len(due)
