# Distributed Token Bucket Rate Limiter

A rate limiter for a Flask API, using the **token bucket** algorithm with
**Redis** as shared state, so that the limit is enforced correctly across
multiple server instances, not just within a single process.

## Why this exists

Most simple rate limiters keep a request counter in local memory. That
works fine on a single server but the moment you run more than one
instance behind a load balancer (which any real production service does),
a client can bypass the limit just by getting routed to a different
instance, since each instance has its own, unsynchronized counter.

This project solves that by moving the counter into Redis, shared by every
instance, and critically, it makes the read-refill-decrement-write
sequence **atomic** via a Lua script, so concurrent requests from the same
client hitting different instances at the same time can't race past each
other and both get allowed through.

## Architecture

```
                     ┌─────────┐
   client ──────────▶│  nginx  │  (load balancer)
                     └────┬────┘
              ┌───────────┼───────────┐
              ▼           ▼           ▼
          ┌───────┐   ┌───────┐   ┌───────┐
          │ app1  │   │ app2  │   │ app3  │   (Flask instances)
          └───┬───┘   └───┬───┘   └───┬───┘
              └───────────┼───────────┘
                          ▼
                     ┌─────────┐
                     │  Redis  │  (shared bucket state)
                     └─────────┘
```

Every instance runs the same Flask app and calls the same rate limiter
logic, but because they all read/write bucket state in the same Redis
instance, the limit holds regardless of which instance serves a given
request.

## The algorithm: token bucket

Each client (identified by an API key, user id, or IP) has a "bucket" with:
- **Capacity**: max tokens it can hold (controls burst size)
- **Refill rate**: tokens added per second (controls sustained throughput)

Each request consumes 1 token (configurable). If the bucket has a token,
the request is allowed and a token is deducted. If not, the request is
rejected with `429 Too Many Requests`. Tokens regenerate continuously
based on elapsed time since the bucket was last checked. No separate
background job needed.

Token bucket was chosen over simpler alternatives (fixed window, sliding
log) because it naturally allows short bursts while still enforcing a
sustained average rate, which matches how real APIs are usually throttled
(e.g. Stripe's and GitHub's public rate limit docs describe similar
burst-plus-sustained-rate behavior).

## The atomicity problem (and why it's the interesting part)

A naive implementation does three separate Redis round-trips:

```python
tokens = redis.get(key)      # 1. read
tokens = refill(tokens)      # 2. compute
redis.set(key, tokens - 1)   # 3. write
```

If two requests for the same client hit two different app instances at
nearly the same instant, both can complete step 1 before either completes
step 3 as both see a token available, both get allowed, and the limit is
silently violated. This is a classic check-then-act race condition, and it
gets worse (more frequent) under real concurrent load, not better.

The fix used here: the entire read-refill-decrement-write sequence is a
single Redis Lua script (`src/rate_limiter.py`), which Redis guarantees
executes atomically that no other client's command or script can interleave
partway through it, regardless of how many app instances are calling it
concurrently.

**Verified with a real concurrency test** (`tests/test_rate_limiter.py::test_concurrent_requests_never_exceed_capacity`):
100 simultaneous requests fired from 50 threads at a single 10-token
bucket. Result: **exactly 10 allowed, every time** and no over-allowance.

## Real measured results

Ran against 3 independent Flask processes sharing one Redis instance
(bucket capacity 20, refill rate 5 tokens/sec), with 300 requests fired
at 50-way concurrency, round-robined across all 3 instances:

```
Total requests: 300 (round-robined across 3 independent server processes)
Concurrency: 50
Wall time: 0.46s | Throughput: 648.0 req/sec
Allowed: 23 | Rejected (429): 277
Latency p50: 56.9ms | p95: 147.6ms
Theoretical max allowed (bucket=20 + 5/sec * 0.46s): ~22
```

The allowed count (23) lands right at the theoretical ceiling given the
bucket capacity and elapsed refill time which confirms the limiter enforces
the configured rate correctly even when requests are split across
completely separate server processes.

## Project structure

```
rate-limiter/
├── docker-compose.yml       # redis + 3 app instances + nginx load balancer
├── Dockerfile
├── nginx.conf
├── requirements.txt
├── src/
│   ├── app.py               # Flask API with a rate-limited endpoint
│   └── rate_limiter.py      # core token bucket logic + Lua script
├── tests/
│   └── test_rate_limiter.py # unit tests, incl. concurrency correctness test
└── load_test/
    └── load_test.py         # async load generator + latency/throughput report
```

## Running it

**Full multi-instance setup (requires Docker):**
```bash
docker-compose up --build
python load_test/load_test.py --requests 300 --concurrency 50
```

**Single instance, local (requires Redis running locally):**
```bash
pip install -r requirements.txt
redis-server &
cd src && python app.py
curl http://localhost:5000/api/resource -H "X-Client-Id: alice"
```

**Run tests:**
```bash
pytest tests/ -v
```

## Configuration

Set via environment variables:
- `RATE_LIMIT_MAX_TOKENS`: bucket capacity / burst size (default: 20)
- `RATE_LIMIT_REFILL_RATE`: tokens per second (default: 5)
- `REDIS_HOST`, `REDIS_PORT`: Redis connection

## Known limitations

- Client identification is header-based (`X-Client-Id`) for demo purposes;
  a production version would use an authenticated API key or user id.
- Single Redis instance is a single point of failure; a production
  deployment would use Redis Cluster or Sentinel for HA.
- No distributed rate-limit-info dashboard as limiter decisions are only
  visible via response headers (`X-RateLimit-Remaining`) and app logs.
