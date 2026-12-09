"""Checks the rate limit over real HTTP: many simultaneous requests from one client.

Run against a cluster with the normal limits (no docker-compose.loadtest.yml).
Exits with an error if more requests get through than the token bucket allows.

    python load_test/enforcement.py --host http://localhost
"""
import argparse
import asyncio
from collections import Counter
import math
import sys
import time

import httpx


async def main(args) -> int:
    limits = httpx.Limits(max_connections=args.requests)
    async with httpx.AsyncClient(base_url=args.host, limits=limits, timeout=30) as client:
        start = time.perf_counter()
        responses = await asyncio.gather(
            *(client.get("/no-such-code", follow_redirects=False) for _ in range(args.requests))
        )
        elapsed = time.perf_counter() - start

    statuses = Counter(r.status_code for r in responses)
    allowed = args.requests - statuses[429]
    ceiling = args.capacity + math.ceil(elapsed * args.refill)
    print(f"{args.requests} simultaneous requests in {elapsed:.2f}s: {dict(statuses)}")
    print(f"Allowed {allowed}; bucket permits {args.capacity} to {ceiling}")
    # Anything but 404 (passed the limiter) or 429 (blocked) means the test is invalid
    ok = set(statuses) <= {404, 429} and args.capacity <= allowed <= ceiling
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="http://localhost")
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--capacity", type=int, default=10)
    parser.add_argument("--refill", type=float, default=2.0)
    sys.exit(asyncio.run(main(parser.parse_args())))
