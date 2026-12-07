"""Per-merchant token bucket in Redis.

The whole check-refill-take step runs as one Lua script, so concurrent API processes can't
both read "1 token left" and both take it. If Redis is down the limiter fails OPEN (requests
are allowed and a metric is incremented): for a payments API, refusing all traffic because a
rate-limit cache is down is the worse failure."""

from __future__ import annotations

import logging
import time

import redis

from . import metrics

log = logging.getLogger(__name__)

TOKEN_BUCKET_LUA = """
local key      = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local now      = tonumber(ARGV[3])
local cost     = tonumber(ARGV[4])

local state  = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts     = tonumber(state[2])
if tokens == nil then
  tokens = capacity
  ts = now
end

tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)
local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, math.ceil(capacity / rate) + 1)
return {allowed, tostring(tokens), tostring(retry_after)}
"""


class RateLimiter:
    def __init__(self, redis_url: str, capacity: int, refill_per_sec: float):
        self.client = redis.Redis.from_url(redis_url, socket_timeout=0.2, socket_connect_timeout=0.2)
        self.capacity = capacity
        self.rate = refill_per_sec
        self._script = self.client.register_script(TOKEN_BUCKET_LUA)

    def check(self, merchant_id: str, cost: int = 1) -> tuple[bool, float, float]:
        """Returns (allowed, tokens_left, retry_after_seconds)."""
        try:
            allowed, tokens, retry = self._script(
                keys=[f"ratelimit:{merchant_id}"],
                args=[self.capacity, self.rate, time.time(), cost],
            )
            return bool(allowed), float(tokens), float(retry)
        except redis.RedisError as exc:
            metrics.RATE_LIMITER_ERRORS.inc()
            log.warning("rate limiter unavailable, failing open: %s", exc)
            return True, float(self.capacity), 0.0
