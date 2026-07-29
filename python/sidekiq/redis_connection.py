"""
Redis connection pool management.

Maps to Ruby Sidekiq's lib/sidekiq/redis_connection.rb.
Uses the redis-py library's built-in connection pooling.

Ruby equivalent::

    Sidekiq.redis { |conn| conn.get("key") }

Python equivalent::

    with sidekiq.redis() as conn:
        conn.get("key")
"""

from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from typing import Any, Generator, Optional

import redis


DEFAULT_POOL_SIZE = 5
DEFAULT_POOL_TIMEOUT = 1
DEFAULT_REDIS_URL = "redis://localhost:6379/0"


class RedisConnection:
    """
    Thread-safe Redis connection pool wrapper.

    Provides a context manager interface for obtaining connections,
    similar to Ruby Sidekiq's ``Sidekiq.redis { |conn| ... }`` pattern.
    """

    def __init__(
        self,
        url: Optional[str] = None,
        pool_size: int = DEFAULT_POOL_SIZE,
        pool_timeout: int = DEFAULT_POOL_TIMEOUT,
        namespace: Optional[str] = None,
        **redis_options: Any,
    ):
        self.url = url or self._determine_redis_url()
        self.namespace = namespace
        self._pool = redis.ConnectionPool.from_url(
            self.url,
            max_connections=pool_size,
            socket_timeout=pool_timeout,
            **redis_options,
        )
        self._local = threading.local()

    def _determine_redis_url(self) -> str:
        provider = os.environ.get("REDIS_PROVIDER")
        if provider:
            return os.environ.get(provider, DEFAULT_REDIS_URL)
        return os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)

    def _prefix(self, key: str) -> str:
        if self.namespace:
            return f"{self.namespace}:{key}"
        return key

    @contextmanager
    def connection(self) -> Generator[redis.Redis, None, None]:
        """Yield a Redis connection from the pool."""
        client = redis.Redis(connection_pool=self._pool)
        try:
            yield client
        finally:
            pass

    def get_client(self) -> redis.Redis:
        """Get a raw Redis client (caller manages lifecycle)."""
        return redis.Redis(connection_pool=self._pool)

    @property
    def info(self) -> dict:
        with self.connection() as conn:
            return conn.info()

    def close(self) -> None:
        self._pool.disconnect()
