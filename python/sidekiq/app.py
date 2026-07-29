"""
Main Sidekiq application — configuration, worker registry, and lifecycle.

This is the central object that ties together Redis connections,
middleware chains, worker registration, and the processing server.

Ruby equivalent::

    Sidekiq.configure_server do |config|
      config.redis = { url: 'redis://...' }
      config.server_middleware do |chain|
        chain.add MyMiddleware
      end
    end

    Sidekiq.configure_client do |config|
      config.redis = { url: 'redis://...' }
    end

Python equivalent::

    app = Sidekiq(redis_url="redis://localhost:6379/0")
    app.server_middleware.add(MyMiddleware())

    @app.worker(queue="default")
    def my_job(x, y):
        return x + y
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, List, Optional, Type

from sidekiq.middleware import MiddlewareChain
from sidekiq.middleware.logging_middleware import LoggingMiddleware
from sidekiq.middleware.retry_jobs import RetryJobs
from sidekiq.redis_connection import RedisConnection
from sidekiq.worker import FunctionWorker, Worker

logger = logging.getLogger("sidekiq")

DEFAULTS: Dict[str, Any] = {
    "queues": ["default"],
    "labels": [],
    "concurrency": 25,
    "timeout": 8,
    "average_scheduled_poll_interval": 15,
    "dead_max_jobs": 10_000,
    "dead_timeout_in_seconds": 180 * 24 * 60 * 60,
    "strict": False,
}


class Sidekiq:
    """
    Core application object — the Python equivalent of the ``Sidekiq`` module.

    Manages configuration, Redis connections, middleware chains,
    and the worker registry.

    Args:
        redis_url: Redis connection URL.
        namespace: Optional Redis key namespace.
        concurrency: Number of worker threads (default 25).
        queues: List of queues to process (may contain duplicates for weights).
        **options: Additional options merged with DEFAULTS.
    """

    def __init__(
        self,
        redis_url: Optional[str] = None,
        namespace: Optional[str] = None,
        concurrency: int = 25,
        queues: Optional[List[str]] = None,
        **options: Any,
    ):
        self.options: Dict[str, Any] = {**DEFAULTS, **options}
        self.options["concurrency"] = concurrency
        if queues:
            self.options["queues"] = queues

        pool_size = concurrency + 2
        self.redis = RedisConnection(
            url=redis_url,
            pool_size=pool_size,
            namespace=namespace,
        )

        self._client_middleware = MiddlewareChain()
        self._server_middleware = MiddlewareChain()
        self._setup_default_middleware()

        self._worker_registry: Dict[str, Any] = {}

        self._lifecycle_hooks: Dict[str, List[Callable]] = {
            "startup": [],
            "quiet": [],
            "shutdown": [],
        }

    def _setup_default_middleware(self) -> None:
        self._server_middleware.add(LoggingMiddleware())
        self._server_middleware.add(RetryJobs(self))

    @property
    def client_middleware(self) -> MiddlewareChain:
        return self._client_middleware

    @property
    def server_middleware(self) -> MiddlewareChain:
        return self._server_middleware

    @property
    def worker_registry(self) -> Dict[str, Any]:
        return self._worker_registry

    def worker(
        self,
        queue: str = "default",
        retry: int | bool = True,
        backtrace: bool | int = False,
    ) -> Callable:
        """
        Decorator to register a function as a Sidekiq worker.

        Usage::

            @app.worker(queue="critical", retry=5)
            def process_image(image_id):
                ...

            process_image.perform_async(42)
        """

        def decorator(func: Callable) -> FunctionWorker:
            fw = FunctionWorker(
                func=func,
                app=self,
                queue=queue,
                retry_count=retry,
                backtrace=backtrace,
            )
            self._worker_registry[fw.worker_name()] = fw
            return fw

        return decorator

    def register(self, worker_cls: Type[Worker]) -> Type[Worker]:
        """
        Decorator to register a class-based worker.

        Usage::

            @app.register
            class ImageProcessor(Worker):
                queue = "critical"
                retry_count = 5

                def perform(self, image_id):
                    ...

            ImageProcessor.perform_async(42)
        """
        worker_cls._app = self
        name = worker_cls.worker_name()
        self._worker_registry[name] = worker_cls
        return worker_cls

    def register_worker(self, name: str, handler: Any) -> None:
        """Register a worker by explicit name (useful for Ruby interop)."""
        self._worker_registry[name] = handler

    def on(self, event: str, callback: Callable) -> None:
        """
        Register a lifecycle hook.

        Args:
            event: One of "startup", "quiet", "shutdown".
            callback: Callable to invoke when the event occurs.
        """
        if event not in self._lifecycle_hooks:
            raise ValueError(f"Unknown event: {event}. Use startup/quiet/shutdown.")
        self._lifecycle_hooks[event].append(callback)

    def fire_event(self, event: str) -> None:
        for hook in self._lifecycle_hooks.get(event, []):
            try:
                hook()
            except Exception:
                logger.error("Error in %s hook", event, exc_info=True)
