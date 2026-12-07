"""Prometheus metrics shared by the API and the workers."""

from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS = Counter("ledger_http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram(
    "ledger_http_request_duration_seconds", "HTTP request latency", ["method", "route"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
TRANSFERS = Counter("ledger_transfers_total", "Transfers posted", ["strategy"])
TRANSFER_RETRIES = Counter("ledger_transfer_retries_total", "Optimistic-lock retries", ["strategy"])
BUSINESS_ERRORS = Counter("ledger_business_errors_total", "Refused requests", ["code"])
IDEMPOTENT_REPLAYS = Counter("ledger_idempotent_replays_total", "Responses replayed from an idempotency key")
RATE_LIMITED = Counter("ledger_rate_limited_total", "Requests refused by the rate limiter")
OVERLOADED = Counter("ledger_overloaded_total", "Requests refused with 503 because no DB connection was free")
RATE_LIMITER_ERRORS = Counter("ledger_rate_limiter_errors_total", "Rate limiter failed open (Redis error)")

OUTBOX_PUBLISHED = Counter("ledger_outbox_published_total", "Outbox events fanned out to deliveries")
OUTBOX_LAG = Gauge("ledger_outbox_lag_seconds", "Age of the oldest unpublished outbox event")
WEBHOOK_ATTEMPTS = Counter("ledger_webhook_attempts_total", "Webhook delivery attempts", ["result"])
WEBHOOK_DELIVERY_LAG = Histogram(
    "ledger_webhook_delivery_lag_seconds", "Time from event commit to successful delivery",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 1800),
)
HOLDS_EXPIRED = Counter("ledger_holds_expired_total", "Holds released by expiry")
RECONCILE_MISMATCHES = Gauge("ledger_reconcile_mismatches", "Mismatches found by the last reconciliation")
