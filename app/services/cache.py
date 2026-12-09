import json
import logging
from typing import Any, Dict, Optional
import redis.asyncio as aioredis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from app.config import settings
from app.services.circuit_breaker import CircuitBreaker, redis_circuit_breaker

logger = logging.getLogger("cache_service")


class CacheManager:
    """Manages Redis cache-aside operations with integrated Circuit Breaker protection."""

    def __init__(
        self,
        redis_url: Optional[str] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
    ):
        self.redis_url = redis_url or settings.REDIS_URL
        self.circuit_breaker = circuit_breaker or redis_circuit_breaker
        self._client: Optional[aioredis.Redis] = None
        self._is_fake = False

    async def get_client(self) -> aioredis.Redis:
        """Lazily initializes and returns an async Redis client, with fakeredis fallback ONLY in development/test."""
        if self._client is None:
            try:
                # Blocking pool: a traffic spike waits briefly for a connection
                # instead of erroring and tripping the circuit breaker.
                pool = aioredis.BlockingConnectionPool.from_url(
                    self.redis_url,
                    encoding="utf-8",
                    decode_responses=True,
                    max_connections=settings.REDIS_MAX_CONNECTIONS,
                    timeout=settings.REDIS_TIMEOUT_SECONDS,
                    socket_connect_timeout=settings.REDIS_TIMEOUT_SECONDS,
                    socket_timeout=settings.REDIS_TIMEOUT_SECONDS,
                    # Fail fast; the circuit breaker handles repeated failures
                    retry=Retry(NoBackoff(), 0),
                )
                client = aioredis.Redis.from_pool(pool)
                try:
                    await client.ping()
                except BaseException:
                    await client.aclose()
                    raise
                if self._client is not None:
                    # Another request connected while we were waiting
                    await client.aclose()
                    return self._client
                self._client = client
                self._is_fake = False
                logger.info(f"Connected to live Redis at {self.redis_url}")
            except Exception as e:
                if settings.is_development_or_test:
                    logger.warning(
                        f"Could not connect to Redis at {self.redis_url}: {e}. "
                        f"APP_ENV='{settings.APP_ENV}' permits in-memory FakeRedis fallback for local dev/testing."
                    )
                    if self._client is not None:
                        return self._client
                    import fakeredis.aioredis as fake_aioredis
                    self._client = fake_aioredis.FakeRedis(decode_responses=True)
                    self._is_fake = True
                else:
                    logger.error(
                        f"CRITICAL: Failed to connect to Redis at {self.redis_url} in '{settings.APP_ENV}' environment: {e}. "
                        "Refusing silent FakeRedis fallback in production."
                    )
                    raise e
        return self._client

    async def get_url(self, short_code: str) -> Optional[Dict[str, Any]]:
        """Retrieves cached URL metadata by short code using cache-aside pattern."""
        if not self.circuit_breaker.can_execute():
            logger.info(f"Circuit breaker [{self.circuit_breaker.name}] OPEN. Skipping Redis cache lookup.")
            return None

        key = f"url:{short_code}"
        try:
            client = await self.get_client()
            raw_data = await client.get(key)
            # A miss is still a healthy response from Redis
            self.circuit_breaker.record_success()
            return json.loads(raw_data) if raw_data else None
        except Exception as e:
            self.circuit_breaker.record_failure(e)
            logger.warning(f"Cache lookup failed for key {key}: {e}. Falling back to DB.")
            return None

    async def set_url(self, short_code: str, data: Dict[str, Any], ttl: Optional[int] = None) -> bool:
        """Caches URL metadata with TTL."""
        if not self.circuit_breaker.can_execute():
            return False

        key = f"url:{short_code}"
        ttl_seconds = ttl if ttl is not None else settings.CACHE_TTL_SECONDS
        try:
            client = await self.get_client()
            serialized = json.dumps(data)
            await client.set(key, serialized, ex=ttl_seconds)
            self.circuit_breaker.record_success()
            return True
        except Exception as e:
            self.circuit_breaker.record_failure(e)
            logger.warning(f"Cache write failed for key {key}: {e}")
            return False

    async def delete_url(self, short_code: str) -> bool:
        """Invalidates cached URL metadata on deletion."""
        if not self.circuit_breaker.can_execute():
            return False

        key = f"url:{short_code}"
        try:
            client = await self.get_client()
            await client.delete(key)
            self.circuit_breaker.record_success()
            return True
        except Exception as e:
            self.circuit_breaker.record_failure(e)
            logger.warning(f"Cache invalidation failed for key {key}: {e}")
            return False

    async def close(self):
        """Closes Redis connections."""
        if self._client and not self._is_fake:
            await self._client.aclose()
            self._client = None


cache_manager = CacheManager()
