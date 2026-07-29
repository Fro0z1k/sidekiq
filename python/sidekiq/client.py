"""
Client — enqueues jobs to Redis.

Maps to Ruby Sidekiq's lib/sidekiq/client.rb.
Pushes JSON payloads through the client middleware chain into Redis.

Ruby equivalent::

    Sidekiq::Client.push('class' => 'HardWorker', 'args' => [1, 2])
    Sidekiq::Client.push_bulk('class' => 'HardWorker', 'args' => [[1], [2]])

Python equivalent::

    client = Client(app)
    client.push(worker_class="myapp.HardWorker", args=[1, 2])
    client.push_bulk(worker_class="myapp.HardWorker", args=[[1], [2]])
"""

from __future__ import annotations

import json
import time
import uuid
from typing import Any, Dict, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq


def generate_jid() -> str:
    return uuid.uuid4().hex[:24]


class Client:
    """
    Enqueues jobs to Redis, passing each through the client middleware chain.
    """

    def __init__(self, app: "Sidekiq"):
        self.app = app

    def push(
        self,
        worker_class: str,
        args: List[Any],
        queue: str = "default",
        retry: int | bool = True,
        at: Optional[float] = None,
        **extra: Any,
    ) -> Optional[str]:
        """
        Push a single job. Returns the jid if successful, None if
        middleware aborted the push.
        """
        item = self._normalize_item(
            worker_class=worker_class,
            args=args,
            queue=queue,
            retry=retry,
            at=at,
            **extra,
        )

        result = self._process_through_middleware(item)
        if result is None:
            return None

        self._atomic_push(result)
        return result["jid"]

    def push_bulk(
        self,
        worker_class: str,
        args: List[List[Any]],
        queue: str = "default",
        retry: int | bool = True,
        at: Optional[float] = None,
    ) -> List[str]:
        """
        Push multiple jobs atomically. Returns list of jids.
        """
        jids = []
        items = []
        for arg_set in args:
            item = self._normalize_item(
                worker_class=worker_class,
                args=arg_set,
                queue=queue,
                retry=retry,
                at=at,
            )
            result = self._process_through_middleware(item)
            if result is not None:
                items.append(result)
                jids.append(result["jid"])

        if items:
            self._atomic_push_bulk(items)

        return jids

    def _normalize_item(
        self,
        worker_class: str,
        args: List[Any],
        queue: str = "default",
        retry: int | bool = True,
        at: Optional[float] = None,
        **extra: Any,
    ) -> Dict[str, Any]:
        now = time.time()
        item: Dict[str, Any] = {
            "class": worker_class,
            "args": args,
            "queue": queue,
            "retry": retry,
            "jid": generate_jid(),
            "created_at": now,
            "enqueued_at": now,
        }
        if at is not None:
            item["at"] = at
        item.update(extra)
        return item

    def _process_through_middleware(
        self, item: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        chain = self.app.client_middleware
        worker_class = item["class"]
        queue = item["queue"]

        def terminal(worker_cls: str, msg: Dict, q: str) -> Dict:
            return msg

        handler = terminal
        for mw in reversed(chain.entries):
            prev = handler

            def make_handler(middleware, prev_handler):
                def h(wc, msg, q):
                    return middleware.call(wc, msg, q, prev_handler)

                return h

            handler = make_handler(mw, prev)

        return handler(worker_class, item, queue)

    def _atomic_push(self, item: Dict[str, Any]) -> None:
        payload = json.dumps(item, default=str)
        queue = item["queue"]

        with self.app.redis.connection() as conn:
            if "at" in item:
                conn.zadd("schedule", {payload: item["at"]})
            else:
                pipe = conn.pipeline()
                pipe.sadd("queues", queue)
                pipe.lpush(f"queue:{queue}", payload)
                pipe.execute()

    def _atomic_push_bulk(self, items: List[Dict[str, Any]]) -> None:
        with self.app.redis.connection() as conn:
            pipe = conn.pipeline()
            for item in items:
                payload = json.dumps(item, default=str)
                queue = item["queue"]
                if "at" in item:
                    pipe.zadd("schedule", {payload: item["at"]})
                else:
                    pipe.sadd("queues", queue)
                    pipe.lpush(f"queue:{queue}", payload)
            pipe.execute()
