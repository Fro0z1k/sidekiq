"""
Manager — orchestrates a pool of threads that fetch and process jobs.

Maps to Ruby Sidekiq's lib/sidekiq/manager.rb.

Ruby Sidekiq uses Celluloid actors; here we use a standard Python
ThreadPoolExecutor for concurrency, matching the threading model that
later Ruby Sidekiq versions adopted.
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List, Optional, TYPE_CHECKING

from sidekiq.fetch import BasicFetch, UnitOfWork
from sidekiq.processor import Processor

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq

logger = logging.getLogger("sidekiq")


class Manager:
    """
    Manages a pool of worker threads that continuously fetch and process jobs.

    Lifecycle:
    1. ``start()``  — launch fetch loops in thread pool
    2. ``quiet()``  — stop fetching (USR1 equivalent)
    3. ``stop()``   — wait for in-progress jobs, requeue the rest
    """

    def __init__(self, app: "Sidekiq"):
        self.app = app
        self.concurrency: int = app.options.get("concurrency", 25)
        self.timeout: float = app.options.get("timeout", 8)

        queues = app.options.get("queues", ["default"])
        strict = app.options.get("strict", False)
        self.fetcher = BasicFetch(app, queues=queues, strict=strict)
        self.processor = Processor(app)

        self._pool: Optional[ThreadPoolExecutor] = None
        self._running = threading.Event()
        self._quiet = threading.Event()
        self._in_progress: List[UnitOfWork] = []
        self._lock = threading.Lock()

    def start(self) -> None:
        """Start the fetch-process loop across all worker threads."""
        logger.info(
            "Starting processing with %d workers, queues: %s",
            self.concurrency,
            self.app.options.get("queues", ["default"]),
        )
        self._running.set()
        self._pool = ThreadPoolExecutor(
            max_workers=self.concurrency,
            thread_name_prefix="sidekiq-worker",
        )
        for _ in range(self.concurrency):
            self._pool.submit(self._fetch_loop)

    def quiet(self) -> None:
        """Stop fetching new work but let current jobs finish."""
        logger.info("Quieting — no new work will be fetched")
        self._quiet.set()

    def stop(self) -> None:
        """
        Graceful shutdown: stop fetching, wait for in-progress work,
        then requeue anything that didn't finish.
        """
        logger.info("Shutting down...")
        self._quiet.set()
        self._running.clear()

        if self._pool:
            self._pool.shutdown(wait=True, cancel_futures=False)

        with self._lock:
            if self._in_progress:
                count = self.fetcher.bulk_requeue(self._in_progress)
                logger.info("Requeued %d in-progress jobs", count)
                self._in_progress.clear()

        logger.info("Shutdown complete")

    def _fetch_loop(self) -> None:
        """
        Main loop for each worker thread: fetch a job, process it, repeat.
        """
        while self._running.is_set():
            if self._quiet.is_set():
                time.sleep(0.5)
                continue

            try:
                work = self.fetcher.retrieve_work()
            except Exception:
                logger.error("Fetch error", exc_info=True)
                time.sleep(1)
                continue

            if work is None:
                continue

            with self._lock:
                self._in_progress.append(work)

            try:
                self.processor.process(work)
            except Exception:
                logger.error("Processor error", exc_info=True)
            finally:
                with self._lock:
                    try:
                        self._in_progress.remove(work)
                    except ValueError:
                        pass
