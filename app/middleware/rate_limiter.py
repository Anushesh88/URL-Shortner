import ipaddress
import logging
import math
import os
import uuid
from typing import Optional
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from app.config import settings
from app.services.sharded_cache import sharded_cache_manager

logger = logging.getLogger("rate_limiter")


def is_trusted_proxy(ip_str: str) -> bool:
    """Verifies whether the immediate peer IP is in the configured trusted proxy list."""
    if not ip_str:
        return False
    try:
        peer = ipaddress.ip_address(ip_str)
        for proxy_net in settings.trusted_proxy_list:
            try:
                if "/" in proxy_net:
                    if peer in ipaddress.ip_network(proxy_net, strict=False):
                        return True
                elif peer == ipaddress.ip_address(proxy_net):
                    return True
            except ValueError:
                continue
        return False
    except ValueError:
        return False


def extract_client_ip(request: Request) -> str:
    """Safely extracts client IP address with reverse-proxy trust validation.
    
    Security Defense:
    Prevents IP spoofing. X-Forwarded-For and X-Real-IP are ONLY accepted if
    the immediate peer is a verified trusted proxy (e.g., local Nginx or Docker gateway).
    Direct client requests cannot forge their IP via custom headers.
    """
    peer_ip = request.client.host if request.client else "unknown"

    if is_trusted_proxy(peer_ip):
        # 1. Prefer X-Real-IP (overwritten by Nginx to $remote_addr)
        real_ip = request.headers.get("X-Real-IP")
        if real_ip and real_ip.strip():
            return real_ip.strip()

        # 2. Check X-Forwarded-For
        forwarded_for = request.headers.get("X-Forwarded-For")
        if forwarded_for:
            ips = [ip.strip() for ip in forwarded_for.split(",") if ip.strip()]
            if ips:
                return ips[0]

    return peer_ip

# Load Lua script definitions
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
# Root project directory is parent of 'app'
PROJECT_ROOT = os.path.dirname(os.path.dirname(CURRENT_DIR))
SCRIPTS_DIR = os.path.join(PROJECT_ROOT, "scripts")

TOKEN_BUCKET_LUA_PATH = os.path.join(SCRIPTS_DIR, "rate_limiter_token_bucket.lua")
SLIDING_WINDOW_LUA_PATH = os.path.join(SCRIPTS_DIR, "rate_limiter_sliding_window.lua")

with open(TOKEN_BUCKET_LUA_PATH, "r", encoding="utf-8") as f:
    TOKEN_BUCKET_LUA = f.read()

with open(SLIDING_WINDOW_LUA_PATH, "r", encoding="utf-8") as f:
    SLIDING_WINDOW_LUA = f.read()


class RateLimitMiddleware(BaseHTTPMiddleware):
    """FastAPI Rate Limiting Middleware implementing Token Bucket & Sliding Window.
    
    Operates atomically in Redis via Lua scripts to eliminate race conditions
    under heavy horizontal concurrency.
    """

    def __init__(self, app, exempt_paths: Optional[set] = None):
        super().__init__(app)
        self.exempt_paths = exempt_paths or {
            "/docs",
            "/redoc",
            "/openapi.json",
            "/health",
            "/health/ready",
            "/health/live",
            "/metrics",
            "/favicon.ico",
        }

    def _get_client_identifier(self, request: Request) -> str:
        """Known API keys get their own bucket; everyone else is limited by IP."""
        api_key = (request.headers.get("X-API-Key") or "").strip()
        if api_key and api_key in settings.api_key_set:
            return f"apikey:{api_key}"
        return f"ip:{extract_client_ip(request)}"

    async def _check(self, client_id: str) -> Optional[tuple[bool, int, int, float]]:
        """Returns (allowed, limit, remaining, retry_after), or None if Redis is unavailable.

        Both scripts use the Redis clock, so API nodes with slightly different
        clocks cannot hand out extra tokens.
        """
        shard = sharded_cache_manager.get_manager_for_key(client_id)
        if not shard.circuit_breaker.can_execute():
            return None

        try:
            redis = await shard.get_client()
            if settings.RATE_LIMIT_STRATEGY == "sliding_window":
                limit = settings.RATE_LIMIT_MAX_REQUESTS
                result = await redis.eval(
                    SLIDING_WINDOW_LUA,
                    1,
                    f"rate_limit:sw:{client_id}",
                    settings.RATE_LIMIT_WINDOW_SECONDS * 1000,
                    limit,
                    uuid.uuid4().hex,
                )
                wait = float(settings.RATE_LIMIT_WINDOW_SECONDS)
            else:
                limit = settings.RATE_LIMIT_CAPACITY
                result = await redis.eval(
                    TOKEN_BUCKET_LUA,
                    1,
                    f"rate_limit:tb:{client_id}",
                    limit,
                    settings.RATE_LIMIT_REFILL_RATE,
                )
                wait = round(1.0 / settings.RATE_LIMIT_REFILL_RATE, 2)
        except Exception as e:
            shard.circuit_breaker.record_failure(e)
            logger.error(f"Rate limiter unavailable: {e}. Allowing request (fail-open).")
            return None

        shard.circuit_breaker.record_success()
        allowed = int(result[0]) == 1
        return allowed, limit, max(0, int(result[1])), 0.0 if allowed else wait

    async def dispatch(self, request: Request, call_next) -> Response:
        if request.url.path in self.exempt_paths:
            return await call_next(request)

        client_id = self._get_client_identifier(request)
        decision = await self._check(client_id)
        if decision is None:
            # Fail open: a Redis outage should not take redirects down with it
            return await call_next(request)

        allowed, limit, remaining, retry_after = decision
        if not allowed:
            from app.middleware.metrics import rate_limit_exceeded_counter
            rate_limit_exceeded_counter.labels(client_type=client_id.split(":", 1)[0]).inc()

            return JSONResponse(
                status_code=429,
                content={
                    "detail": "Too Many Requests. Rate limit exceeded.",
                    "retry_after_seconds": retry_after,
                },
                headers={
                    "Retry-After": str(max(1, math.ceil(retry_after))),
                    "X-RateLimit-Limit": str(limit),
                    "X-RateLimit-Remaining": "0",
                },
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response
