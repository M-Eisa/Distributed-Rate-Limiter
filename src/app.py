import os
import socket
import redis
from flask import Flask, request, jsonify

from rate_limiter import TokenBucketRateLimiter

app = Flask(__name__)

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))
MAX_TOKENS = int(os.environ.get("RATE_LIMIT_MAX_TOKENS", 20))
REFILL_RATE = float(os.environ.get("RATE_LIMIT_REFILL_RATE", 5))  # tokens/sec
INSTANCE_ID = os.environ.get("INSTANCE_ID", socket.gethostname())

redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
limiter = TokenBucketRateLimiter(redis_client, max_tokens=MAX_TOKENS, refill_rate=REFILL_RATE)


def get_client_id() -> str:
    """
    Identify the caller for rate-limiting purposes. In production this would
    typically be an API key or authenticated user id; here we accept an
    explicit header so the load test can simulate many distinct clients.
    """
    return request.headers.get("X-Client-Id", request.remote_addr or "anonymous")


@app.route("/api/resource", methods=["GET"])
def get_resource():
    client_id = get_client_id()
    allowed, remaining = limiter.allow(client_id)

    headers = {
        "X-RateLimit-Limit": str(MAX_TOKENS),
        "X-RateLimit-Remaining": str(round(remaining, 2)),
        "X-Served-By": INSTANCE_ID,
    }

    if not allowed:
        return (
            jsonify(error="rate limit exceeded", client_id=client_id, served_by=INSTANCE_ID),
            429,
            headers,
        )

    return (
        jsonify(message="ok", client_id=client_id, served_by=INSTANCE_ID),
        200,
        headers,
    )


@app.route("/health", methods=["GET"])
def health():
    return jsonify(status="ok", instance=INSTANCE_ID)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
