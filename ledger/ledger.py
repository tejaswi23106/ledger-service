"""Double-entry ledger operations.

Every function that changes money expects to run INSIDE a database transaction opened by the
caller (see service.execute_write), so the balance updates, ledger entries, outbox event and
idempotency record all commit together or not at all.

Locking rules (they prevent deadlocks):
  1. A hold row is locked before any balance row.
  2. Balance rows are always locked in ascending account-id order.
"""

from __future__ import annotations

import datetime as dt
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from . import metrics
from .errors import BusinessRuleError, InvalidRequest, NotFound, OptimisticConflict

STRATEGIES = ("pessimistic", "optimistic")


# ---------------------------------------------------------------- helpers

def _uuid(value: str, what: str) -> str:
    try:
        return str(UUID(str(value)))
    except ValueError:
        raise NotFound(f"No such {what}: '{value}'.")


def _iso(value):
    return value.isoformat() if isinstance(value, (dt.datetime, dt.date)) else value


def _clean(row: dict) -> dict:
    return {k: (str(v) if isinstance(v, UUID) else _iso(v)) for k, v in row.items()}


def emit(conn, merchant_id: str, event_type: str, data: dict) -> str:
    """Write an event to the outbox, in the caller's transaction."""
    row = conn.execute(
        "INSERT INTO outbox (merchant_id, event_type, payload) VALUES (%s, %s, %s) RETURNING event_id",
        (merchant_id, event_type, Jsonb(data)),
    ).fetchone()
    return str(row["event_id"])


def _validate_amount(amount) -> int:
    if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
        raise InvalidRequest("amount must be a positive integer in minor units (e.g. paise).",
                             code="invalid_amount")
    return amount


def _lock_balances(conn, account_ids: list[str], *, for_update: bool) -> dict[str, dict]:
    """Read balance rows (joined with their account), locking them in ascending id order."""
    ids = sorted(set(account_ids))
    lock = "FOR UPDATE OF b" if for_update else ""
    rows = conn.execute(
        f"""SELECT b.account_id, b.currency, b.allow_overdraft, b.posted, b.pending_out, b.version,
                   a.merchant_id
              FROM balances b JOIN accounts a ON a.id = b.account_id
             WHERE b.account_id = ANY(%s::uuid[])
             ORDER BY b.account_id {lock}""",
        (ids,),
    ).fetchall()
    return {str(r["account_id"]): r for r in rows}


def _owned(rows: dict, account_id: str, merchant_id: str) -> dict:
    row = rows.get(account_id)
    if row is None or str(row["merchant_id"]) != merchant_id:
        raise NotFound(f"No such account: '{account_id}'.")
    return row


def _write_entries(conn, transfer_id, from_id, to_id, amount, from_after, to_after):
    conn.execute(
        """INSERT INTO ledger_entries (transfer_id, account_id, direction, amount, balance_after)
           VALUES (%s, %s, 'debit', %s, %s), (%s, %s, 'credit', %s, %s)""",
        (transfer_id, from_id, amount, from_after, transfer_id, to_id, amount, to_after),
    )


# ---------------------------------------------------------------- accounts

def create_account(conn, merchant_id: str, currency: str, name: str = "",
                   allow_overdraft: bool = False) -> dict:
    currency = (currency or "").upper()
    if len(currency) != 3 or not currency.isalpha():
        raise InvalidRequest("currency must be a 3-letter ISO code such as INR.", code="invalid_currency")
    acc = conn.execute(
        """INSERT INTO accounts (merchant_id, name, currency, allow_overdraft)
           VALUES (%s, %s, %s, %s)
           RETURNING id, name, currency, allow_overdraft, created_at""",
        (merchant_id, name, currency, allow_overdraft),
    ).fetchone()
    conn.execute("INSERT INTO balances (account_id, currency, allow_overdraft) VALUES (%s, %s, %s)",
                 (acc["id"], currency, allow_overdraft))
    out = _clean(acc) | {"posted": 0, "pending": 0, "available": 0}
    emit(conn, merchant_id, "account.created", out)
    return out


def get_account(conn, merchant_id: str, account_id: str) -> dict:
    account_id = _uuid(account_id, "account")
    row = conn.execute(
        """SELECT a.id, a.name, a.currency, a.allow_overdraft, a.created_at,
                  b.posted, b.pending_out
             FROM accounts a JOIN balances b ON b.account_id = a.id
            WHERE a.id = %s AND a.merchant_id = %s""",
        (account_id, merchant_id),
    ).fetchone()
    if row is None:
        raise NotFound(f"No such account: '{account_id}'.")
    out = _clean({k: v for k, v in row.items() if k not in ("posted", "pending_out")})
    out.update(posted=row["posted"], pending=row["pending_out"], available=row["posted"] - row["pending_out"])
    return out


def list_entries(conn, merchant_id: str, account_id: str, limit: int = 50,
                 starting_after: int | None = None) -> dict:
    """Keyset pagination, newest first. Cost stays flat however deep the page, unlike OFFSET,
    which reads and throws away every skipped row."""
    get_account(conn, merchant_id, account_id)  # 404 if not this merchant's
    limit = max(1, min(int(limit), 100))
    cols = "id, transfer_id, direction, amount, balance_after, created_at"
    if starting_after is None:
        rows = conn.execute(
            f"SELECT {cols} FROM ledger_entries WHERE account_id = %s ORDER BY id DESC LIMIT %s",
            (account_id, limit + 1)).fetchall()
    else:
        rows = conn.execute(
            f"SELECT {cols} FROM ledger_entries WHERE account_id = %s AND id < %s ORDER BY id DESC LIMIT %s",
            (account_id, starting_after, limit + 1)).fetchall()
    has_more = len(rows) > limit
    data = [_clean(r) for r in rows[:limit]]
    return {"data": data, "has_more": has_more,
            "next_starting_after": data[-1]["id"] if has_more else None}


# ---------------------------------------------------------------- transfers

def post_transfer(conn, merchant_id: str, from_id: str, to_id: str, amount: int, currency: str,
                  description: str = "", strategy: str = "pessimistic") -> dict:
    amount = _validate_amount(amount)
    from_id, to_id = _uuid(from_id, "account"), _uuid(to_id, "account")
    if from_id == to_id:
        raise InvalidRequest("from_account and to_account must differ.", code="same_account")
    if strategy not in STRATEGIES:
        raise ValueError(f"unknown lock strategy {strategy}")
    currency = (currency or "").upper()

    rows = _lock_balances(conn, [from_id, to_id], for_update=strategy == "pessimistic")
    src, dst = _owned(rows, from_id, merchant_id), _owned(rows, to_id, merchant_id)
    for r in (src, dst):
        if r["currency"].strip() != currency:
            raise BusinessRuleError(
                f"Account {r['account_id']} holds {r['currency']}, not {currency}.", code="currency_mismatch")
    available = src["posted"] - src["pending_out"]
    if not src["allow_overdraft"] and available < amount:
        metrics.BUSINESS_ERRORS.labels("insufficient_funds").inc()
        raise BusinessRuleError(f"Insufficient funds: available {available}, requested {amount}.",
                                code="insufficient_funds")

    transfer = conn.execute(
        """INSERT INTO transfers (merchant_id, from_account, to_account, amount, currency, description)
           VALUES (%s, %s, %s, %s, %s, %s)
           RETURNING id, from_account, to_account, amount, currency, description, hold_id, created_at""",
        (merchant_id, from_id, to_id, amount, currency, description),
    ).fetchone()

    after = {}
    try:
        for acc_id in sorted((from_id, to_id)):
            delta = -amount if acc_id == from_id else amount
            if strategy == "pessimistic":
                row = conn.execute(
                    """UPDATE balances SET posted = posted + %s, version = version + 1, updated_at = now()
                        WHERE account_id = %s RETURNING posted""", (delta, acc_id)).fetchone()
            else:
                row = conn.execute(
                    """UPDATE balances SET posted = posted + %s, version = version + 1, updated_at = now()
                        WHERE account_id = %s AND version = %s RETURNING posted""",
                    (delta, acc_id, rows[acc_id]["version"])).fetchone()
                if row is None:  # someone else changed this balance since we read it
                    raise OptimisticConflict(acc_id)
            after[acc_id] = row["posted"]
    except psycopg.errors.CheckViolation:
        # The database's own no-overdraft constraint caught a race the checks above missed.
        metrics.BUSINESS_ERRORS.labels("insufficient_funds").inc()
        raise BusinessRuleError("Insufficient funds.", code="insufficient_funds")

    _write_entries(conn, transfer["id"], from_id, to_id, amount, after[from_id], after[to_id])
    out = _clean(transfer) | {"status": "posted"}
    emit(conn, merchant_id, "transfer.posted", out)
    metrics.TRANSFERS.labels(strategy).inc()
    return out


def get_transfer(conn, merchant_id: str, transfer_id: str) -> dict:
    transfer_id = _uuid(transfer_id, "transfer")
    row = conn.execute(
        """SELECT id, from_account, to_account, amount, currency, description, hold_id, created_at
             FROM transfers WHERE id = %s AND merchant_id = %s""", (transfer_id, merchant_id)).fetchone()
    if row is None:
        raise NotFound(f"No such transfer: '{transfer_id}'.")
    return _clean(row) | {"status": "posted"}


# ---------------------------------------------------------------- holds

def create_hold(conn, merchant_id: str, account_id: str, amount: int, currency: str,
                ttl_seconds: int) -> dict:
    amount = _validate_amount(amount)
    account_id = _uuid(account_id, "account")
    currency = (currency or "").upper()
    if ttl_seconds <= 0:
        raise InvalidRequest("expires_in_seconds must be positive.", code="invalid_expiry")
    bal = _owned(_lock_balances(conn, [account_id], for_update=True), account_id, merchant_id)
    if bal["currency"].strip() != currency:
        raise BusinessRuleError(f"Account holds {bal['currency']}, not {currency}.", code="currency_mismatch")
    available = bal["posted"] - bal["pending_out"]
    if not bal["allow_overdraft"] and available < amount:
        metrics.BUSINESS_ERRORS.labels("insufficient_funds").inc()
        raise BusinessRuleError(f"Insufficient funds: available {available}, requested {amount}.",
                                code="insufficient_funds")
    conn.execute("""UPDATE balances SET pending_out = pending_out + %s, version = version + 1,
                           updated_at = now() WHERE account_id = %s""", (amount, account_id))
    hold = conn.execute(
        """INSERT INTO holds (merchant_id, account_id, amount, currency, status, expires_at)
           VALUES (%s, %s, %s, %s, 'active', now() + make_interval(secs => %s))
           RETURNING id, account_id, amount, currency, status, expires_at, created_at""",
        (merchant_id, account_id, amount, currency, ttl_seconds),
    ).fetchone()
    out = _clean(hold)
    emit(conn, merchant_id, "hold.created", out)
    return out


def _lock_active_hold(conn, merchant_id: str, hold_id: str) -> dict:
    hold_id = _uuid(hold_id, "hold")
    hold = conn.execute(
        """SELECT id, account_id, amount, currency, status, expires_at, expires_at <= now() AS expired
             FROM holds WHERE id = %s AND merchant_id = %s FOR UPDATE""", (hold_id, merchant_id)).fetchone()
    if hold is None:
        raise NotFound(f"No such hold: '{hold_id}'.")
    if hold["status"] != "active":
        raise BusinessRuleError(f"Hold is {hold['status']}, not active.", code="hold_not_active")
    if hold["expired"]:
        raise BusinessRuleError("Hold has expired.", code="hold_expired")
    return hold


def capture_hold(conn, merchant_id: str, hold_id: str, to_account: str, amount: int | None = None,
                 description: str = "") -> dict:
    """Turn a hold into a posted transfer. A partial capture releases the rest of the hold."""
    hold = _lock_active_hold(conn, merchant_id, hold_id)
    amount = hold["amount"] if amount is None else _validate_amount(amount)
    if amount > hold["amount"]:
        raise InvalidRequest(f"Cannot capture {amount}; the hold is for {hold['amount']}.",
                             code="capture_exceeds_hold")
    from_id, to_id = str(hold["account_id"]), _uuid(to_account, "account")
    if from_id == to_id:
        raise InvalidRequest("to_account must differ from the held account.", code="same_account")
    rows = _lock_balances(conn, [from_id, to_id], for_update=True)
    _owned(rows, from_id, merchant_id)
    dst = _owned(rows, to_id, merchant_id)
    currency = hold["currency"].strip()
    if dst["currency"].strip() != currency:
        raise BusinessRuleError(f"Account holds {dst['currency']}, not {currency}.", code="currency_mismatch")

    transfer = conn.execute(
        """INSERT INTO transfers (merchant_id, from_account, to_account, amount, currency, description, hold_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s)
           RETURNING id, from_account, to_account, amount, currency, description, hold_id, created_at""",
        (merchant_id, from_id, to_id, amount, currency, description, hold["id"]),
    ).fetchone()
    from_after = conn.execute(
        """UPDATE balances SET posted = posted - %s, pending_out = pending_out - %s,
                  version = version + 1, updated_at = now()
            WHERE account_id = %s RETURNING posted""", (amount, hold["amount"], from_id)).fetchone()["posted"]
    to_after = conn.execute(
        """UPDATE balances SET posted = posted + %s, version = version + 1, updated_at = now()
            WHERE account_id = %s RETURNING posted""", (amount, to_id)).fetchone()["posted"]
    _write_entries(conn, transfer["id"], from_id, to_id, amount, from_after, to_after)
    conn.execute("UPDATE holds SET status = 'captured', updated_at = now() WHERE id = %s", (hold["id"],))
    out = _clean(transfer) | {"status": "posted"}
    emit(conn, merchant_id, "hold.captured", {"hold_id": str(hold["id"]), "captured": amount,
                                              "released": hold["amount"] - amount})
    emit(conn, merchant_id, "transfer.posted", out)
    metrics.TRANSFERS.labels("hold_capture").inc()
    return out


def _release_hold(conn, hold: dict, new_status: str):
    conn.execute("""UPDATE balances SET pending_out = pending_out - %s, version = version + 1,
                           updated_at = now() WHERE account_id = %s""", (hold["amount"], hold["account_id"]))
    conn.execute("UPDATE holds SET status = %s, updated_at = now() WHERE id = %s", (new_status, hold["id"]))


def void_hold(conn, merchant_id: str, hold_id: str) -> dict:
    hold = _lock_active_hold(conn, merchant_id, hold_id)
    _lock_balances(conn, [str(hold["account_id"])], for_update=True)
    _release_hold(conn, hold, "voided")
    out = _clean({k: v for k, v in hold.items() if k != "expired"}) | {"status": "voided"}
    emit(conn, merchant_id, "hold.voided", out)
    return out


def get_hold(conn, merchant_id: str, hold_id: str) -> dict:
    hold_id = _uuid(hold_id, "hold")
    row = conn.execute(
        """SELECT id, account_id, amount, currency, status, expires_at, created_at
             FROM holds WHERE id = %s AND merchant_id = %s""", (hold_id, merchant_id)).fetchone()
    if row is None:
        raise NotFound(f"No such hold: '{hold_id}'.")
    return _clean(row)


def expire_holds(conn, batch: int = 100) -> int:
    """Release active holds past their expiry. SKIP LOCKED lets several workers share the work
    and skips holds a capture or void is handling right now."""
    with conn.transaction():
        holds = conn.execute(
            """SELECT id, merchant_id, account_id, amount, currency, expires_at FROM holds
                WHERE status = 'active' AND expires_at <= now()
                ORDER BY expires_at LIMIT %s FOR UPDATE SKIP LOCKED""", (batch,)).fetchall()
        if not holds:
            return 0
        _lock_balances(conn, [str(h["account_id"]) for h in holds], for_update=True)
        for h in holds:
            _release_hold(conn, h, "expired")
            emit(conn, str(h["merchant_id"]), "hold.expired",
                 _clean({k: v for k, v in h.items() if k != "merchant_id"}) | {"status": "expired"})
    metrics.HOLDS_EXPIRED.inc(len(holds))
    return len(holds)


# ---------------------------------------------------------------- events and webhooks

def list_events(conn, merchant_id: str, limit: int = 50, starting_after: int | None = None) -> dict:
    limit = max(1, min(int(limit), 100))
    cols = "id, event_id, event_type, payload, created_at"
    if starting_after is None:
        rows = conn.execute(f"SELECT {cols} FROM outbox WHERE merchant_id = %s ORDER BY id DESC LIMIT %s",
                            (merchant_id, limit + 1)).fetchall()
    else:
        rows = conn.execute(
            f"SELECT {cols} FROM outbox WHERE merchant_id = %s AND id < %s ORDER BY id DESC LIMIT %s",
            (merchant_id, starting_after, limit + 1)).fetchall()
    has_more = len(rows) > limit
    data = [_clean(r) for r in rows[:limit]]
    return {"data": data, "has_more": has_more, "next_starting_after": data[-1]["id"] if has_more else None}


def create_webhook_endpoint(conn, merchant_id: str, url: str) -> dict:
    import secrets

    if not (url.startswith("https://") or url.startswith("http://")):
        raise InvalidRequest("url must start with http:// or https://", code="invalid_url")
    secret = "whsec_" + secrets.token_urlsafe(24)
    row = conn.execute(
        """INSERT INTO webhook_endpoints (merchant_id, url, secret) VALUES (%s, %s, %s)
           RETURNING id, url, enabled, created_at""", (merchant_id, url, secret)).fetchone()
    return _clean(row) | {"secret": secret}  # the secret is shown only here
