"""Outbox relay: turns committed outbox events into one pending delivery per webhook endpoint.

FOR UPDATE SKIP LOCKED lets several relay processes run at once without handing out the same
event twice: each locks a different batch, and rows locked by another relay are skipped."""

from __future__ import annotations

from .. import metrics


def relay_once(conn, batch: int = 200) -> int:
    with conn.transaction():
        events = conn.execute(
            """SELECT id FROM outbox WHERE published_at IS NULL
                ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED""", (batch,)).fetchall()
        if not events:
            return 0
        ids = [e["id"] for e in events]
        conn.execute(
            """INSERT INTO webhook_deliveries (event_id, endpoint_id)
               SELECT o.event_id, w.id
                 FROM outbox o JOIN webhook_endpoints w ON w.merchant_id = o.merchant_id AND w.enabled
                WHERE o.id = ANY(%s)
               ON CONFLICT (event_id, endpoint_id) DO NOTHING""", (ids,))
        conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", (ids,))
    metrics.OUTBOX_PUBLISHED.inc(len(ids))
    return len(ids)


def outbox_lag_seconds(conn) -> float:
    row = conn.execute(
        """SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS lag
             FROM outbox WHERE published_at IS NULL""").fetchone()
    lag = float(row["lag"])
    metrics.OUTBOX_LAG.set(lag)
    return lag
