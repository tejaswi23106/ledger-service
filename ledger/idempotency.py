"""Idempotency keys: a client may safely retry a write; it runs at most once.

Flow for a request carrying `Idempotency-Key: k`:
  1. begin()    - in its own short transaction, claim k (status in_progress, locked for N s).
                  If k already exists: a different request body -> 422; completed -> replay the
                  stored response; still in progress -> 409 (the client retries later).
  2. The business change runs in a transaction that ALSO calls complete(), so the money moving
     and the response being recorded commit together. complete() only succeeds while k is still
     in_progress; if another attempt finished first, this one rolls back instead of running twice.
  3. Unexpected errors call release() so the client can retry with the same key.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from psycopg.types.json import Jsonb

from .errors import Conflict, InvalidRequest


class AlreadyCompleted(Exception):
    """Another attempt with the same key committed first; this attempt must roll back."""


@dataclass
class Begin:
    replay: bool
    status: int | None = None
    body: dict | None = None


def request_hash(method: str, path: str, body: dict) -> bytes:
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(f"{method} {path}\n{canonical}".encode()).digest()


def begin(conn, merchant_id: str, key: str, method: str, path: str, body: dict, lock_seconds: int) -> Begin:
    if not key or len(key) > 255:
        raise InvalidRequest("Idempotency-Key must be 1-255 characters.", code="invalid_idempotency_key")
    h = request_hash(method, path, body)
    with conn.transaction():
        inserted = conn.execute(
            """INSERT INTO idempotency_keys
                   (merchant_id, key, request_method, request_path, request_hash, status, locked_until)
               VALUES (%s, %s, %s, %s, %s, 'in_progress', now() + make_interval(secs => %s))
               ON CONFLICT (merchant_id, key) DO NOTHING
               RETURNING key""",
            (merchant_id, key, method, path, h, lock_seconds),
        ).fetchone()
        if inserted:
            return Begin(replay=False)

        row = conn.execute(
            """SELECT request_hash, request_method, request_path, status, response_code, response_body,
                      locked_until > now() AS locked
                 FROM idempotency_keys WHERE merchant_id = %s AND key = %s FOR UPDATE""",
            (merchant_id, key),
        ).fetchone()
        if row is None:  # released between our insert attempt and the select; claim it again
            conn.execute(
                """INSERT INTO idempotency_keys
                       (merchant_id, key, request_method, request_path, request_hash, status, locked_until)
                   VALUES (%s, %s, %s, %s, %s, 'in_progress', now() + make_interval(secs => %s))""",
                (merchant_id, key, method, path, h, lock_seconds))
            return Begin(replay=False)
        if bytes(row["request_hash"]) != h:
            raise InvalidRequest(
                "This Idempotency-Key was already used with a different request.",
                code="idempotency_key_reused", status=422)
        if row["status"] == "completed":
            return Begin(replay=True, status=row["response_code"], body=row["response_body"])
        if row["locked"]:
            raise Conflict("A request with this Idempotency-Key is still in progress; retry shortly.",
                           code="idempotency_request_in_progress")
        # The earlier attempt died without committing anything: take the key over.
        conn.execute(
            """UPDATE idempotency_keys SET locked_until = now() + make_interval(secs => %s)
                WHERE merchant_id = %s AND key = %s""", (lock_seconds, merchant_id, key))
        return Begin(replay=False)


def complete(conn, merchant_id: str, key: str, status: int, body: dict):
    """Record the response. Must run in the same transaction as the business change."""
    done = conn.execute(
        """UPDATE idempotency_keys
              SET status = 'completed', response_code = %s, response_body = %s, locked_until = NULL
            WHERE merchant_id = %s AND key = %s AND status = 'in_progress'""",
        (status, Jsonb(body), merchant_id, key),
    )
    if done.rowcount != 1:
        raise AlreadyCompleted(key)


def stored_response(conn, merchant_id: str, key: str) -> tuple[int, dict] | None:
    row = conn.execute(
        """SELECT response_code, response_body FROM idempotency_keys
            WHERE merchant_id = %s AND key = %s AND status = 'completed'""", (merchant_id, key)).fetchone()
    return (row["response_code"], row["response_body"]) if row else None


def release(conn, merchant_id: str, key: str):
    conn.execute("DELETE FROM idempotency_keys WHERE merchant_id = %s AND key = %s AND status = 'in_progress'",
                 (merchant_id, key))


def purge_expired(conn, ttl_hours: int) -> int:
    cur = conn.execute("DELETE FROM idempotency_keys WHERE created_at < now() - make_interval(hours => %s)",
                       (ttl_hours,))
    return cur.rowcount
