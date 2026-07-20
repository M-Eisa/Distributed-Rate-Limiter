"""
Distributed Token Bucket Rate Limiter

Why a Lua script instead of plain GET/SET from Python?
--------------------------------------------------------
A naive implementation does something like:

    tokens = redis.get(key)          # read
    tokens = refill(tokens)          # compute
    if tokens > 0:
        redis.set(key, tokens - 1)   # write

That's three separate round trips to Redis. If two requests from the same
user hit two different server instances at almost the same time, both can
read the bucket BEFORE either writes back the decremented value. Both then
think a token is available and both get allowed through -- the rate limit
is silently violated under concurrency (a classic check-then-act race
condition).

Redis executes Lua scripts atomically: the whole script (read + refill
math + decrement + write) runs as a single, uninterruptible operation on
the Redis server. No other client's script or command can interleave in
the middle of it, no matter how many app server instances are calling it
at once. This is what makes the limiter *correct* under real concurrent
load, not just "correct when you test it one request at a time."
"""

import time
import redis


TOKEN_BUCKET_LUA = """
-- KEYS[1] = bucket key (e.g. "ratelimit:{user_id}")
-- ARGV[1] = max_tokens (bucket capacity)
-- ARGV[2] = refill_rate (tokens added per second)
-- ARGV[3] = now (current unix time, float seconds)
-- ARGV[4] = requested_cost (tokens this request consumes, usually 1)

local key = KEYS[1]
local max_tokens = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    -- First time we've seen this key: bucket starts full.
    tokens = max_tokens
    last_refill = now
end

-- Refill based on elapsed time since the last check.
local elapsed = math.max(0, now - last_refill)
local refilled = math.min(max_tokens, tokens + (elapsed * refill_rate))

local allowed = 0
local remaining = refilled

if refilled >= cost then
    allowed = 1
    remaining = refilled - cost
end

redis.call("HMSET", key, "tokens", remaining, "last_refill", now)
-- Expire the key if unused for a while, so idle users don't leak memory.
redis.call("EXPIRE", key, math.ceil(max_tokens / refill_rate) + 60)

return {allowed, remaining}
"""


class TokenBucketRateLimiter:
    """
    A distributed token bucket rate limiter backed by Redis.

    Every app server instance that points at the same Redis instance shares
    the same bucket state, so the limit is enforced correctly regardless of
    which server instance a given request happens to land on.
    """

    def __init__(self, redis_client: redis.Redis, max_tokens: int, refill_rate: float):
        """
        max_tokens: bucket capacity (burst size) -- max requests allowed
                    instantaneously before throttling kicks in.
        refill_rate: tokens regenerated per second (sustained rate).
        """
        self.redis = redis_client
        self.max_tokens = max_tokens
        self.refill_rate = refill_rate
        self._script = self.redis.register_script(TOKEN_BUCKET_LUA)

    def allow(self, identifier: str, cost: int = 1) -> tuple[bool, float]:
        """
        Check whether a request identified by `identifier` (e.g. user id,
        API key, or IP address) should be allowed.

        Returns (allowed: bool, remaining_tokens: float).
        """
        key = f"ratelimit:{identifier}"
        now = time.time()
        result = self._script(
            keys=[key],
            args=[self.max_tokens, self.refill_rate, now, cost],
        )
        allowed, remaining = result
        return bool(int(allowed)), float(remaining)
