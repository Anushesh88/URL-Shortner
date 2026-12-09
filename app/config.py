import re
from typing import List, Optional
from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

    # Application settings
    APP_NAME: str = "Distributed URL Shortener"
    APP_ENV: str = "development"
    BASE_URL: str = "http://localhost:8000"
    LOG_LEVEL: str = "INFO"

    # Database settings (Defaults to SQLite for instant local dev/test, seamlessly overrides with Postgres)
    DATABASE_URL: str = "sqlite+aiosqlite:///./urls.db"
    DATABASE_READ_URL: Optional[str] = None
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 10

    # Redis settings
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_NODES: str = "redis://localhost:6379/0"  # Comma-separated for sharded ring
    REDIS_TIMEOUT_SECONDS: float = 0.5
    REDIS_MAX_CONNECTIONS: int = 100  # per shard, per API process
    CACHE_TTL_SECONDS: int = 86400  # 24 hours

    # Rate limiting
    RATE_LIMIT_CAPACITY: int = 10
    RATE_LIMIT_REFILL_RATE: float = 2.0  # tokens per second
    RATE_LIMIT_WINDOW_SECONDS: int = 60
    RATE_LIMIT_MAX_REQUESTS: int = 60
    RATE_LIMIT_STRATEGY: str = "token_bucket"  # "token_bucket" or "sliding_window"

    # Comma-separated keys that get their own bucket. Unknown keys are ignored
    # and the caller is limited by IP, so inventing keys gains nothing.
    API_KEYS: str = ""

    # Distributed ID (Snowflake). Every running process needs its own WORKER_ID.
    # On Kubernetes it comes from the StatefulSet pod ordinal in POD_NAME.
    WORKER_ID: int = Field(default=1, ge=0, le=1023)
    POD_NAME: Optional[str] = None

    # Fault Tolerance & Circuit Breaker
    CIRCUIT_BREAKER_FAILURE_THRESHOLD: int = 3
    CIRCUIT_BREAKER_RECOVERY_TIMEOUT: float = 10.0  # seconds

    # Click Analytics Batch Worker
    CLICK_BATCH_SIZE: int = 50
    CLICK_FLUSH_INTERVAL: float = 1.0  # seconds
    CLICK_STREAM_KEY: str = "clicks:events"
    CLICK_CONSUMER_GROUP: str = "click-workers"
    CLICK_STREAM_MAXLEN: int = 1_000_000  # memory cap if no worker is running
    CLICK_CLAIM_IDLE_MS: int = 30_000  # take over a crashed worker's events after this
    RUN_CLICK_DRAINER: bool = True  # off when scripts/click_worker.py runs separately

    # Observability
    PROMETHEUS_ENABLED: bool = True

    # Dev/Test safety flags
    ALLOW_FAKE_REDIS: bool = False

    # Security: Reverse Proxy IP Trust (Comma-separated IPs or CIDR networks)
    TRUSTED_PROXIES: str = "127.0.0.1,::1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16"

    @model_validator(mode="after")
    def _worker_id_from_pod_ordinal(self):
        if self.POD_NAME and "WORKER_ID" not in self.model_fields_set:
            match = re.search(r"-(\d+)$", self.POD_NAME)
            if not match or int(match.group(1)) > 1023:
                raise ValueError(
                    f"Cannot derive a unique WORKER_ID from POD_NAME={self.POD_NAME!r}. "
                    "Run as a StatefulSet or set WORKER_ID."
                )
            self.WORKER_ID = int(match.group(1))
        return self

    @property
    def api_key_set(self) -> set:
        return {k.strip() for k in self.API_KEYS.split(",") if k.strip()}

    @property
    def is_development_or_test(self) -> bool:
        """Only allow in-memory FakeRedis fallback in explicit dev/test environments."""
        return self.APP_ENV in ("development", "testing") or self.ALLOW_FAKE_REDIS

    @property
    def trusted_proxy_list(self) -> List[str]:
        return [p.strip() for p in self.TRUSTED_PROXIES.split(",") if p.strip()]

    @property
    def redis_node_list(self) -> List[str]:
        return [node.strip() for node in self.REDIS_NODES.split(",") if node.strip()]


settings = Settings()
