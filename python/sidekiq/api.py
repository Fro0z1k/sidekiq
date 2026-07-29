"""
Programmatic API for inspecting Sidekiq's Redis data.

Maps to Ruby Sidekiq's lib/sidekiq/api.rb.
Provides Stats, Queue, Job, RetrySet, ScheduledSet, DeadSet, ProcessSet.

Ruby equivalent::

    Sidekiq::Stats.new.processed       # => 12345
    Sidekiq::Queue.new('default').size  # => 42
    Sidekiq::RetrySet.new.size         # => 3

Python equivalent::

    stats = Stats(app)
    stats.processed        # => 12345
    Queue(app, "default").size  # => 42
    RetrySet(app).size     # => 3
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, Iterator, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq


class Stats:
    """Global Sidekiq statistics."""

    def __init__(self, app: "Sidekiq"):
        self.app = app

    @property
    def processed(self) -> int:
        with self.app.redis.connection() as conn:
            val = conn.get("stat:processed")
            return int(val) if val else 0

    @property
    def failed(self) -> int:
        with self.app.redis.connection() as conn:
            val = conn.get("stat:failed")
            return int(val) if val else 0

    @property
    def queues(self) -> Dict[str, int]:
        with self.app.redis.connection() as conn:
            queue_names = conn.smembers("queues")
            result = {}
            for q in queue_names:
                if isinstance(q, bytes):
                    q = q.decode("utf-8")
                result[q] = conn.llen(f"queue:{q}")
            return result

    @property
    def enqueued(self) -> int:
        return sum(self.queues.values())

    @property
    def retry_size(self) -> int:
        with self.app.redis.connection() as conn:
            return conn.zcard("retry")

    @property
    def scheduled_size(self) -> int:
        with self.app.redis.connection() as conn:
            return conn.zcard("schedule")

    @property
    def dead_size(self) -> int:
        with self.app.redis.connection() as conn:
            return conn.zcard("dead")

    def reset(self, stat: str = "all") -> None:
        with self.app.redis.connection() as conn:
            if stat == "all" or stat == "processed":
                conn.delete("stat:processed")
            if stat == "all" or stat == "failed":
                conn.delete("stat:failed")


class Job:
    """Represents a single job hash with helper methods."""

    def __init__(self, data: Dict[str, Any]):
        self._data = data

    @property
    def jid(self) -> str:
        return self._data.get("jid", "")

    @property
    def queue(self) -> str:
        return self._data.get("queue", "default")

    @property
    def worker_class(self) -> str:
        return self._data.get("class", "")

    @property
    def args(self) -> List[Any]:
        return self._data.get("args", [])

    @property
    def created_at(self) -> Optional[float]:
        return self._data.get("created_at")

    @property
    def enqueued_at(self) -> Optional[float]:
        return self._data.get("enqueued_at")

    @property
    def retry_count(self) -> int:
        return self._data.get("retry_count", 0)

    @property
    def error_message(self) -> Optional[str]:
        return self._data.get("error_message")

    @property
    def error_class(self) -> Optional[str]:
        return self._data.get("error_class")

    @property
    def raw(self) -> Dict[str, Any]:
        return self._data

    def __repr__(self) -> str:
        return f"Job(jid={self.jid!r}, class={self.worker_class!r})"


class Queue:
    """Interface to a single Sidekiq queue (Redis LIST)."""

    def __init__(self, app: "Sidekiq", name: str = "default"):
        self.app = app
        self.name = name

    @property
    def size(self) -> int:
        with self.app.redis.connection() as conn:
            return conn.llen(f"queue:{self.name}")

    def clear(self) -> int:
        with self.app.redis.connection() as conn:
            pipe = conn.pipeline()
            pipe.llen(f"queue:{self.name}")
            pipe.delete(f"queue:{self.name}")
            pipe.srem("queues", self.name)
            results = pipe.execute()
            return results[0]

    def jobs(self, start: int = 0, count: int = 25) -> List[Job]:
        with self.app.redis.connection() as conn:
            items = conn.lrange(f"queue:{self.name}", start, start + count - 1)
            return [Job(json.loads(item)) for item in items]

    def __iter__(self) -> Iterator[Job]:
        page = 0
        page_size = 50
        while True:
            batch = self.jobs(start=page * page_size, count=page_size)
            if not batch:
                break
            yield from batch
            page += 1

    def __len__(self) -> int:
        return self.size

    def __repr__(self) -> str:
        return f"Queue(name={self.name!r}, size={self.size})"


class SortedSet:
    """Base class for sorted-set-backed collections (retry, schedule, dead)."""

    SET_NAME: str = ""

    def __init__(self, app: "Sidekiq"):
        self.app = app

    @property
    def size(self) -> int:
        with self.app.redis.connection() as conn:
            return conn.zcard(self.SET_NAME)

    def clear(self) -> int:
        with self.app.redis.connection() as conn:
            count = conn.zcard(self.SET_NAME)
            conn.delete(self.SET_NAME)
            return count

    def each(self, start: int = 0, count: int = 25) -> List[Job]:
        with self.app.redis.connection() as conn:
            items = conn.zrange(self.SET_NAME, start, start + count - 1)
            return [Job(json.loads(item)) for item in items]

    def find_job(self, jid: str) -> Optional[Job]:
        for job in self:
            if job.jid == jid:
                return job
        return None

    def delete_job(self, jid: str) -> bool:
        with self.app.redis.connection() as conn:
            items = conn.zrange(self.SET_NAME, 0, -1)
            for item in items:
                data = json.loads(item)
                if data.get("jid") == jid:
                    conn.zrem(self.SET_NAME, item)
                    return True
        return False

    def __iter__(self) -> Iterator[Job]:
        page = 0
        page_size = 50
        while True:
            batch = self.each(start=page * page_size, count=page_size)
            if not batch:
                break
            yield from batch
            page += 1

    def __len__(self) -> int:
        return self.size


class RetrySet(SortedSet):
    """Failed jobs waiting to be retried."""
    SET_NAME = "retry"

    def retry_all(self) -> int:
        return self._move_all_to_queue()

    def _move_all_to_queue(self) -> int:
        count = 0
        with self.app.redis.connection() as conn:
            while True:
                items = conn.zrange(self.SET_NAME, 0, 99)
                if not items:
                    break
                for item in items:
                    data = json.loads(item)
                    queue = data.get("queue", "default")
                    data.pop("at", None)
                    data["enqueued_at"] = time.time()
                    data.pop("retry_count", None)
                    data.pop("error_message", None)
                    data.pop("error_class", None)
                    data.pop("error_backtrace", None)
                    data.pop("failed_at", None)
                    data.pop("retried_at", None)
                    payload = json.dumps(data, default=str)
                    pipe = conn.pipeline()
                    pipe.zrem(self.SET_NAME, item)
                    pipe.sadd("queues", queue)
                    pipe.lpush(f"queue:{queue}", payload)
                    pipe.execute()
                    count += 1
        return count


class ScheduledSet(SortedSet):
    """Jobs scheduled for future execution."""
    SET_NAME = "schedule"


class DeadSet(SortedSet):
    """Jobs that exhausted all retries (the morgue)."""
    SET_NAME = "dead"

    def retry_job(self, jid: str) -> bool:
        with self.app.redis.connection() as conn:
            items = conn.zrange(self.SET_NAME, 0, -1)
            for item in items:
                data = json.loads(item)
                if data.get("jid") == jid:
                    queue = data.get("queue", "default")
                    data.pop("at", None)
                    data["enqueued_at"] = time.time()
                    data.pop("retry_count", None)
                    data.pop("error_message", None)
                    data.pop("error_class", None)
                    data.pop("error_backtrace", None)
                    data.pop("failed_at", None)
                    data.pop("retried_at", None)
                    payload = json.dumps(data, default=str)
                    pipe = conn.pipeline()
                    pipe.zrem(self.SET_NAME, item)
                    pipe.sadd("queues", queue)
                    pipe.lpush(f"queue:{queue}", payload)
                    pipe.execute()
                    return True
        return False
