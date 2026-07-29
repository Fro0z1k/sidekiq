"""
Logging middleware — logs job start/done/fail with timing.

Maps to Ruby Sidekiq's lib/sidekiq/middleware/server/logging.rb.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Callable, Dict

from sidekiq.middleware.chain import ServerMiddleware

logger = logging.getLogger("sidekiq")


class LoggingMiddleware(ServerMiddleware):
    """
    Server middleware that logs job start, completion, and failure
    with elapsed time and JID context.
    """

    def call(
        self,
        worker: Any,
        msg: Dict[str, Any],
        queue: str,
        yield_fn: Callable,
    ) -> Any:
        jid = msg.get("jid", "unknown")
        klass = msg.get("class", "unknown")

        logger.info("JID-%s: start %s", jid, klass)
        start = time.monotonic()

        try:
            result = yield_fn(worker, msg, queue)
            elapsed = time.monotonic() - start
            logger.info("JID-%s: done %s (%.3f sec)", jid, klass, elapsed)
            return result
        except Exception as exc:
            elapsed = time.monotonic() - start
            logger.error(
                "JID-%s: fail %s (%.3f sec): %s: %s",
                jid,
                klass,
                elapsed,
                type(exc).__name__,
                exc,
            )
            raise
