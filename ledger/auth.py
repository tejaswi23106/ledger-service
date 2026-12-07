"""API keys: `Authorization: Bearer sk_<random>`. Only the SHA-256 hash is stored."""

from __future__ import annotations

import hashlib
import secrets
from dataclasses import dataclass

from .errors import Forbidden, Unauthorized


@dataclass(frozen=True)
class Merchant:
    id: str
    scopes: frozenset[str]

    def require(self, scope: str):
        if scope not in self.scopes:
            raise Forbidden(f"This API key lacks the '{scope}' scope.")


def hash_key(raw: str) -> bytes:
    return hashlib.sha256(raw.encode()).digest()


def create_merchant(conn, name: str, scopes: tuple[str, ...] = ("read", "write")) -> tuple[str, str]:
    """Create a merchant and its first API key. Returns (merchant_id, raw_key); the raw key is
    shown once and never stored."""
    raw = "sk_" + secrets.token_urlsafe(32)
    with conn.transaction():
        merchant_id = conn.execute("INSERT INTO merchants (name) VALUES (%s) RETURNING id",
                                   (name,)).fetchone()["id"]
        conn.execute(
            "INSERT INTO api_keys (merchant_id, key_prefix, key_hash, scopes) VALUES (%s, %s, %s, %s)",
            (merchant_id, raw[:10], hash_key(raw), list(scopes)),
        )
    return str(merchant_id), raw


def authenticate(conn, authorization: str | None) -> Merchant:
    if not authorization or not authorization.startswith("Bearer "):
        raise Unauthorized("Provide an API key as 'Authorization: Bearer <key>'.")
    raw = authorization.removeprefix("Bearer ").strip()
    row = conn.execute(
        "SELECT merchant_id, scopes FROM api_keys WHERE key_hash = %s AND revoked_at IS NULL",
        (hash_key(raw),),
    ).fetchone()
    if row is None:
        raise Unauthorized("Invalid API key.")
    return Merchant(str(row["merchant_id"]), frozenset(row["scopes"]))
