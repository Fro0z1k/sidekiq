"""
Fetcher — retrieves jobs from Redis queues via BRPOP.

Maps to Ruby Sidekiq's lib/sidekiq/fetch.rb (BasicFetch strategy).

Uses Redis BRPOP to block-wait for jobs across multiple queues.
Queue weights are supported by duplicating queue names in the BRPOP list,
then shuffling to distribute load.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Any, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq


@dataclass
class UnitOfWork:
    """A single fetched job — queue name + raw JSON payload."""

    queue: str
    job: str

    @property
    def queue_name(self) -> str:
        """Strip the ``queue:`` prefix."""
        if self.queue.startswith("queue:"):
            return self.queue[6:]
        return self.queue

    def requeue(self, app: "Sidekiq") -> None:
        """Push the job back to its original queue."""
        with app.redis.connection() as conn:
            conn.rpush(self.queue, self.job)


class BasicFetch:
    """
    Default fetch strategy using Redis BRPOP.

    Supports weighted queues: a queue with weight 3 appears
    three times in the BRPOP list, giving it 3x the chance of
    being checked first after shuffle.
    """

    TIMEOUT = 2  # BRPOP timeout in seconds

    def __init__(self, app: "Sidekiq", queues: List[str], strict: bool = False):
        self.app = app
        self.strict = strict
        self._queues = [f"queue:{q}" for q in queues]
        self._unique_queues = list(dict.fromkeys(self._queues))

    def retrieve_work(self) -> Optional[UnitOfWork]:
        """
        Block until a job is available or timeout expires.
        Returns UnitOfWork or None.
        """
        queues = self._queues_cmd()
        with self.app.redis.connection() as conn:
            result = conn.brpop(queues, timeout=self.TIMEOUT)

        if result is None:
            return None

        queue_name, job_data = result
        if isinstance(queue_name, bytes):
            queue_name = queue_name.decode("utf-8")
        if isinstance(job_data, bytes):
            job_data = job_data.decode("utf-8")

        return UnitOfWork(queue=queue_name, job=job_data)

    def _queues_cmd(self) -> List[str]:
        if self.strict:
            return self._unique_queues
        queues = list(self._queues)
        random.shuffle(queues)
        return list(dict.fromkeys(queues))

    def bulk_requeue(self, units: List[UnitOfWork]) -> int:
        """Re-push interrupted jobs back to their queues."""
        if not units:
            return 0

        with self.app.redis.connection() as conn:
            pipe = conn.pipeline()
            for unit in units:
                pipe.rpush(unit.queue, unit.job)
            pipe.execute()

        return len(units)
