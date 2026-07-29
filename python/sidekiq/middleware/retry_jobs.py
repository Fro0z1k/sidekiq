"""
Retry middleware — automatic exponential backoff for failed jobs.

Maps to Ruby Sidekiq's lib/sidekiq/middleware/server/retry_jobs.rb.

When a job fails, it's added to the ``retry`` sorted set with a score
calculated as: ``(retry_count ** 4) + 15 + (random * 30 * (retry_count + 1))``.

After exhausting retries (default 25), the job moves to the ``dead`` set.
"""

from __future__ import annotations

import json
import logging
import random
import time
import traceback
from typing import Any, Callable, Dict

from sidekiq.middleware.chain import ServerMiddleware

logger = logging.getLogger("sidekiq")

DEFAULT_MAX_RETRY_ATTEMPTS = 25
DEAD_MAX_JOBS = 10_000
DEAD_TIMEOUT = 180 * 24 * 60 * 60  # ~6 months


class RetryJobs(ServerMiddleware):
    """
    Server middleware that catches exceptions during job execution
    and schedules retries with exponential backoff.
    """

    def __init__(self, app: Any):
        self.app = app

    def call(
        self,
        worker: Any,
        msg: Dict[str, Any],
        queue: str,
        yield_fn: Callable,
    ) -> Any:
        try:
            return yield_fn(worker, msg, queue)
        except Exception as exc:
            retry_setting = msg.get("retry", True)
            if retry_setting is False or retry_setting == 0:
                raise

            max_retries = (
                retry_setting
                if isinstance(retry_setting, int)
                else DEFAULT_MAX_RETRY_ATTEMPTS
            )

            retry_count = msg.get("retry_count", -1) + 1
            msg["retry_count"] = retry_count
            msg["error_message"] = str(exc)
            msg["error_class"] = type(exc).__name__
            msg["failed_at"] = msg.get("failed_at", time.time())
            msg["retried_at"] = time.time()

            if msg.get("backtrace"):
                limit = (
                    msg["backtrace"]
                    if isinstance(msg["backtrace"], int)
                    else None
                )
                tb_lines = traceback.format_exc().splitlines()
                if limit:
                    tb_lines = tb_lines[:limit]
                msg["error_backtrace"] = tb_lines

            if retry_count < max_retries:
                delay = self._delay_for(retry_count)
                retry_at = time.time() + delay
                logger.warning(
                    "Job %s (%s) failed, retrying in %.0fs. Error: %s",
                    msg.get("jid"),
                    msg.get("class"),
                    delay,
                    exc,
                )
                payload = json.dumps(msg, default=str)
                with self.app.redis.connection() as conn:
                    conn.zadd("retry", {payload: retry_at})
            else:
                logger.error(
                    "Job %s (%s) exhausted %d retries, moving to dead set.",
                    msg.get("jid"),
                    msg.get("class"),
                    max_retries,
                )
                self._send_to_morgue(msg)

    def _delay_for(self, count: int) -> float:
        return (count ** 4) + 15 + (random.random() * 30 * (count + 1))

    def _send_to_morgue(self, msg: Dict[str, Any]) -> None:
        now = time.time()
        payload = json.dumps(msg, default=str)
        with self.app.redis.connection() as conn:
            pipe = conn.pipeline()
            pipe.zadd("dead", {payload: now})
            pipe.zremrangebyscore("dead", "-inf", now - DEAD_TIMEOUT)
            pipe.zremrangebyrank("dead", 0, -(DEAD_MAX_JOBS + 1))
            pipe.execute()
