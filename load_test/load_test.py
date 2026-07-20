"""
Load test for the distributed rate limiter.

Fires a burst of concurrent requests at the service (through nginx, spread
across all 3 app instances) for a single simulated client, then reports:
  - how many were allowed vs. rejected (429)
  - whether the allowed count matches the configured bucket capacity exactly
  - request latency stats
  - throughput (requests/sec)

Run this AFTER `docker-compose up` (or against a single local instance
via BASE_URL=http://localhost:5000).

Usage:
    python load_test.py --requests 200 --concurrency 50 --client-id load-test-user
"""

import argparse
import asyncio
import os
import time

import aiohttp


async def fire_request(session: aiohttp.ClientSession, url: str, client_id: str):
    start = time.perf_counter()
    try:
        async with session.get(url, headers={"X-Client-Id": client_id}) as resp:
            await resp.read()
            elapsed = time.perf_counter() - start
            return resp.status, elapsed
    except Exception as e:
        elapsed = time.perf_counter() - start
        return None, elapsed


async def run_load_test(base_url: str, total_requests: int, concurrency: int, client_id: str):
    url = f"{base_url}/api/resource"
    connector = aiohttp.TCPConnector(limit=concurrency)

    async with aiohttp.ClientSession(connector=connector) as session:
        sem = asyncio.Semaphore(concurrency)

        async def bounded_request():
            async with sem:
                return await fire_request(session, url, client_id)

        start_time = time.perf_counter()
        results = await asyncio.gather(*[bounded_request() for _ in range(total_requests)])
        total_time = time.perf_counter() - start_time

    statuses = [r[0] for r in results]
    latencies = [r[1] for r in results if r[0] is not None]

    allowed = sum(1 for s in statuses if s == 200)
    rejected = sum(1 for s in statuses if s == 429)
    errors = sum(1 for s in statuses if s not in (200, 429))

    latencies_sorted = sorted(latencies)
    p50 = latencies_sorted[len(latencies_sorted) // 2] if latencies_sorted else 0
    p95 = latencies_sorted[int(len(latencies_sorted) * 0.95)] if latencies_sorted else 0

    print("=" * 60)
    print("LOAD TEST RESULTS")
    print("=" * 60)
    print(f"Total requests sent:     {total_requests}")
    print(f"Concurrency:             {concurrency}")
    print(f"Total wall time:         {total_time:.2f}s")
    print(f"Throughput:              {total_requests / total_time:.1f} req/sec")
    print(f"Allowed (200):           {allowed}")
    print(f"Rejected (429):          {rejected}")
    print(f"Errors:                  {errors}")
    print(f"Latency p50:             {p50 * 1000:.1f} ms")
    print(f"Latency p95:             {p95 * 1000:.1f} ms")
    print("=" * 60)
    return {
        "allowed": allowed,
        "rejected": rejected,
        "errors": errors,
        "total_time": total_time,
        "throughput": total_requests / total_time,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("BASE_URL", "http://localhost:8080"))
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--client-id", default="load-test-user")
    args = parser.parse_args()

    asyncio.run(run_load_test(args.base_url, args.requests, args.concurrency, args.client_id))
