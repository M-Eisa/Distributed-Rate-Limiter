"""
Unit tests for TokenBucketRateLimiter.

Requires a Redis instance running locally (redis://localhost:6379).
Run with: pytest tests/test_rate_limiter.py -v
"""

import sys
import os
import time

import pytest
import redis

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from rate_limiter import TokenBucketRateLimiter


@pytest.fixture
def redis_client():
    client = redis.Redis(host="localhost", port=6379, decode_responses=True)
    client.flushall()
    yield client
    client.flushall()


def test_allows_requests_up_to_bucket_capacity(redis_client):
    limiter = TokenBucketRateLimiter(redis_client, max_tokens=5, refill_rate=0.001)
    results = [limiter.allow("user_a")[0] for _ in range(5)]
    assert all(results), "all requests within bucket capacity should be allowed"


def test_rejects_requests_beyond_bucket_capacity(redis_client):
    limiter = TokenBucketRateLimiter(redis_client, max_tokens=3, refill_rate=0.001)
    results = [limiter.allow("user_b")[0] for _ in range(6)]
    assert sum(results) == 3, "only exactly 3 requests should be allowed"
    assert results[3:] == [False, False, False], "requests past capacity should be rejected"


def test_tokens_refill_over_time(redis_client):
    limiter = TokenBucketRateLimiter(redis_client, max_tokens=2, refill_rate=2)  # 2 tokens/sec
    # Drain the bucket
    assert limiter.allow("user_c")[0] is True
    assert limiter.allow("user_c")[0] is True
    assert limiter.allow("user_c")[0] is False  # bucket empty

    time.sleep(1.1)  # should refill ~2 tokens
    allowed, remaining = limiter.allow("user_c")
    assert allowed is True, "request should be allowed after refill window"


def test_different_users_have_independent_buckets(redis_client):
    limiter = TokenBucketRateLimiter(redis_client, max_tokens=1, refill_rate=0.001)
    assert limiter.allow("user_d")[0] is True
    assert limiter.allow("user_d")[0] is False  # user_d bucket now empty
    assert limiter.allow("user_e")[0] is True  # separate user, separate bucket, unaffected


def test_concurrent_requests_never_exceed_capacity(redis_client):
    """
    The critical correctness test: fires many concurrent requests at the
    SAME bucket from multiple threads. Without Lua-script atomicity, a
    naive read-then-write implementation would allow more than `max_tokens`
    requests through due to a check-then-act race condition.
    """
    from concurrent.futures import ThreadPoolExecutor

    limiter = TokenBucketRateLimiter(redis_client, max_tokens=10, refill_rate=0.001)

    with ThreadPoolExecutor(max_workers=50) as pool:
        results = list(pool.map(lambda _: limiter.allow("concurrent_user")[0], range(100)))

    allowed_count = sum(results)
    assert allowed_count == 10, (
        f"expected exactly 10 allowed under concurrency, got {allowed_count} "
        f"(a value >10 here would indicate a race condition)"
    )


def test_cost_greater_than_one(redis_client):
    limiter = TokenBucketRateLimiter(redis_client, max_tokens=10, refill_rate=0.001)
    allowed, remaining = limiter.allow("user_f", cost=7)
    assert allowed is True
    assert remaining == pytest.approx(3.0)

    allowed2, _ = limiter.allow("user_f", cost=5)
    assert allowed2 is False, "insufficient tokens remaining for this cost should be rejected"
