"""
Scheduled job poller — promotes jobs from sorted sets to queues.

Maps to Ruby Sidekiq's lib/sidekiq/scheduled.rb.

Periodically scans the ``schedule`` and ``retry`` sorted sets for jobs
whose score (timestamp) is <= now, then atomically removes and re-enqueues them.
"""

from __future__ import annotations

import json
import logging
import random
import threading
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq

logger = logging.getLogger("sidekiq")

SETS = ["schedule", "retry"]
DEFAULT_POLL_INTERVAL = 15


class Poller:
    """
    Background thread that polls ``schedule`` and ``retry`` sorted sets,
    moving due jobs back into their target queues.
    """

    def __init__(self, app: "Sidekiq"):
        self.app = app
        self.poll_interval: float = app.options.get(
            "average_scheduled_poll_interval", DEFAULT_POLL_INTERVAL
        )
        self._thread: threading.Thread | None = None
        self._running = threading.Event()

    def start(self) -> None:
        self._running.set()
        self._thread = threading.Thread(
            target=self._run, name="sidekiq-poller", daemon=True
        )
        self._thread.start()
        logger.debug("Scheduled poller started (interval=%.1fs)", self.poll_interval)

    def stop(self) -> None:
        self._running.clear()
        if self._thread:
            self._thread.join(timeout=self.poll_interval + 1)

    def _run(self) -> None:
        initial_wait = random.random() * self.poll_interval
        self._running.wait(timeout=initial_wait)

        while self._running.is_set():
            try:
                self._enqueue_jobs()
            except Exception:
                logger.error("Poller error", exc_info=True)

            interval = self.poll_interval + (random.random() * self.poll_interval * 0.2)
            if not self._running.wait(timeout=interval):
                break

    def _enqueue_jobs(self) -> None:
        now = time.time()
        for sorted_set in SETS:
            self._enqueue_from_set(sorted_set, now)

    def _enqueue_from_set(self, sorted_set: str, now: float) -> None:
        with self.app.redis.connection() as conn:
            while True:
                jobs = conn.zrangebyscore(sorted_set, "-inf", now, start=0, num=100)
                if not jobs:
                    break

                for job_data in jobs:
                    if isinstance(job_data, bytes):
                        job_data = job_data.decode("utf-8")

                    removed = conn.zrem(sorted_set, job_data)
                    if removed:
                        msg = json.loads(job_data)
                        queue = msg.get("queue", "default")
                        msg.pop("at", None)
                        msg["enqueued_at"] = now
                        payload = json.dumps(msg, default=str)

                        pipe = conn.pipeline()
                        pipe.sadd("queues", queue)
                        pipe.lpush(f"queue:{queue}", payload)
                        pipe.execute()
