"""Settings from environment variables (and a .env file, if present)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    database_url: str = field(default_factory=lambda: os.environ.get(
        "DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger"))
    redis_url: str = field(default_factory=lambda: os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))

    db_pool_min: int = field(default_factory=lambda: _int("DB_POOL_MIN", 2))
    db_pool_max: int = field(default_factory=lambda: _int("DB_POOL_MAX", 20))
    # How long a request waits for a free connection before getting 503 (backpressure).
    db_pool_timeout_seconds: float = field(default_factory=lambda: _float("DB_POOL_TIMEOUT_SECONDS", 5))

    # pessimistic: SELECT ... FOR UPDATE on both balance rows (in account-id order)
    # optimistic:  read, then UPDATE ... WHERE version = n; retry the transaction on conflict
    lock_strategy: str = field(default_factory=lambda: os.environ.get("LOCK_STRATEGY", "pessimistic"))
    optimistic_max_retries: int = field(default_factory=lambda: _int("OPTIMISTIC_MAX_RETRIES", 10))

    # Token bucket per merchant: `capacity` requests at once, refilled at `refill_per_sec`.
    rate_limit_capacity: int = field(default_factory=lambda: _int("RATE_LIMIT_CAPACITY", 100))
    rate_limit_refill_per_sec: float = field(default_factory=lambda: _float("RATE_LIMIT_REFILL_PER_SEC", 50))

    idempotency_lock_seconds: int = field(default_factory=lambda: _int("IDEMPOTENCY_LOCK_SECONDS", 30))
    idempotency_ttl_hours: int = field(default_factory=lambda: _int("IDEMPOTENCY_TTL_HOURS", 24))

    hold_default_ttl_seconds: int = field(default_factory=lambda: _int("HOLD_DEFAULT_TTL_SECONDS", 7 * 24 * 3600))

    webhook_max_attempts: int = field(default_factory=lambda: _int("WEBHOOK_MAX_ATTEMPTS", 8))
    webhook_base_delay_seconds: float = field(default_factory=lambda: _float("WEBHOOK_BASE_DELAY_SECONDS", 2.0))
    webhook_max_delay_seconds: float = field(default_factory=lambda: _float("WEBHOOK_MAX_DELAY_SECONDS", 3600))
    webhook_timeout_seconds: float = field(default_factory=lambda: _float("WEBHOOK_TIMEOUT_SECONDS", 5.0))
    webhook_lease_seconds: int = field(default_factory=lambda: _int("WEBHOOK_LEASE_SECONDS", 60))

    reconcile_interval_seconds: int = field(default_factory=lambda: _int("RECONCILE_INTERVAL_SECONDS", 3600))

    log_level: str = field(default_factory=lambda: os.environ.get("LOG_LEVEL", "INFO"))


def get_settings() -> Settings:
    return Settings()
