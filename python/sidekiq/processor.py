"""
Processor — executes a single job through the server middleware chain.

Maps to Ruby Sidekiq's lib/sidekiq/processor.rb.

Deserializes the JSON payload, resolves the worker class/function,
instantiates it, and runs ``perform(*args)`` through middleware.
"""

from __future__ import annotations

import copy
import importlib
import json
import logging
import time
from typing import Any, Callable, Dict, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq
    from sidekiq.fetch import UnitOfWork

logger = logging.getLogger("sidekiq")


class Processor:
    """
    Processes a single UnitOfWork: deserialize → middleware → perform.

    Called by Manager within a thread pool.
    """

    def __init__(self, app: "Sidekiq"):
        self.app = app

    def process(self, work: "UnitOfWork") -> None:
        """
        Execute a unit of work. Exceptions are handled by middleware
        (RetryJobs); any that escape are logged and swallowed.
        """
        msg = json.loads(work.job)
        queue = work.queue_name

        klass_name = msg["class"]
        worker = self._resolve_worker(klass_name)
        if worker is None:
            logger.error(
                "JID-%s: unknown worker class %s", msg.get("jid"), klass_name
            )
            return

        if hasattr(worker, "jid"):
            worker.jid = msg.get("jid")

        args = copy.deepcopy(msg.get("args", []))

        try:
            self._execute_middleware(worker, msg, queue, args)
            self._update_stats(success=True)
        except Exception:
            self._update_stats(success=False)

    def _resolve_worker(self, klass_name: str) -> Any:
        """
        Resolve a worker by its registered name.
        Looks up in the app's worker registry first, then tries
        module-path-based import.
        """
        registry = self.app.worker_registry
        if klass_name in registry:
            entry = registry[klass_name]
            if isinstance(entry, type):
                return entry()
            return entry

        parts = klass_name.rsplit(".", 1)
        if len(parts) == 2:
            module_path, attr_name = parts
            try:
                module = importlib.import_module(module_path)
                obj = getattr(module, attr_name)
                if isinstance(obj, type):
                    return obj()
                return obj
            except (ImportError, AttributeError) as exc:
                logger.debug("Could not import %s: %s", klass_name, exc)

        return None

    def _execute_middleware(
        self, worker: Any, msg: Dict[str, Any], queue: str, args: list
    ) -> Any:
        chain = self.app.server_middleware

        def terminal(w: Any, m: Dict, q: str) -> Any:
            if callable(w) and not isinstance(w, type):
                return w(*args)
            return w.perform(*args)

        handler = terminal
        for mw in reversed(chain.entries):
            prev = handler

            def make_handler(middleware, prev_handler):
                def h(w, m, q):
                    return middleware.call(w, m, q, prev_handler)

                return h

            handler = make_handler(mw, prev)

        return handler(worker, msg, queue)

    def _update_stats(self, success: bool) -> None:
        now = time.strftime("%Y-%m-%d")
        try:
            with self.app.redis.connection() as conn:
                pipe = conn.pipeline()
                if success:
                    pipe.incr("stat:processed")
                    pipe.incr(f"stat:processed:{now}")
                else:
                    pipe.incr("stat:failed")
                    pipe.incr(f"stat:failed:{now}")
                pipe.execute()
        except Exception:
            logger.debug("Failed to update stats", exc_info=True)
