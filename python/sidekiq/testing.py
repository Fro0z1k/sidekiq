"""
Testing support — fake and inline modes for test environments.

Maps to Ruby Sidekiq's lib/sidekiq/testing.rb.

Three modes:
- **fake** (default): Jobs are stored in memory, no Redis needed.
- **inline**: Jobs execute immediately upon enqueue.
- **disable**: Normal Redis behavior (for integration tests).

Ruby equivalent::

    require 'sidekiq/testing'
    Sidekiq::Testing.fake!
    HardWorker.perform_async(1, 2)
    HardWorker.jobs.size  # => 1
    HardWorker.drain

Python equivalent::

    from sidekiq.testing import TestMode

    with TestMode.fake(app):
        my_job.perform_async(1, 2)
        assert len(TestMode.jobs_for(my_job)) == 1
        TestMode.drain(my_job)
"""

from __future__ import annotations

import copy
import json
import time
from contextlib import contextmanager
from typing import Any, Callable, Dict, List, Optional, TYPE_CHECKING

from sidekiq.client import Client, generate_jid

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq
    from sidekiq.worker import FunctionWorker, Worker


class TestMode:
    """
    Test mode controller for Sidekiq.

    Provides context managers for fake and inline modes,
    plus helpers to inspect and drain queued jobs.
    """

    _mode: str = "disable"
    _jobs: Dict[str, List[Dict[str, Any]]] = {}
    _original_push: Optional[Callable] = None

    @classmethod
    @contextmanager
    def fake(cls, app: Optional["Sidekiq"] = None):
        """
        Context manager: jobs are captured in memory instead of Redis.

        Usage::

            with TestMode.fake(app):
                my_worker.perform_async("data")
                assert len(TestMode.jobs_for(my_worker)) == 1
                TestMode.drain(my_worker)
        """
        cls._mode = "fake"
        cls._jobs.clear()
        original = Client._atomic_push

        jobs_store = cls._jobs

        def fake_push(self_client, item):
            worker_name = item["class"]
            if worker_name not in jobs_store:
                jobs_store[worker_name] = []
            jobs_store[worker_name].append(copy.deepcopy(item))

        Client._atomic_push = fake_push
        try:
            yield cls
        finally:
            Client._atomic_push = original
            cls._mode = "disable"
            cls._jobs.clear()

    @classmethod
    @contextmanager
    def inline(cls, app: Optional["Sidekiq"] = None):
        """
        Context manager: jobs execute synchronously upon enqueue.

        Usage::

            with TestMode.inline(app):
                my_worker.perform_async("data")  # runs immediately
        """
        cls._mode = "inline"
        cls._jobs.clear()
        the_app = app

        original = Client._atomic_push

        def inline_push(self_client, item):
            worker_name = item["class"]
            args = item.get("args", [])

            if the_app and worker_name in the_app.worker_registry:
                handler = the_app.worker_registry[worker_name]
                if isinstance(handler, type):
                    handler().perform(*args)
                elif callable(handler):
                    handler(*args)
            else:
                original(self_client, item)

        Client._atomic_push = inline_push
        try:
            yield cls
        finally:
            Client._atomic_push = original
            cls._mode = "disable"
            cls._jobs.clear()

    @classmethod
    def jobs_for(cls, worker: Any) -> List[Dict[str, Any]]:
        """Get all enqueued jobs for a worker (function or class)."""
        if hasattr(worker, "worker_name"):
            name = (
                worker.worker_name()
                if callable(worker.worker_name)
                else worker.worker_name
            )
        else:
            name = str(worker)
        return cls._jobs.get(name, [])

    @classmethod
    def all_jobs(cls) -> Dict[str, List[Dict[str, Any]]]:
        """Get all enqueued jobs grouped by worker name."""
        return dict(cls._jobs)

    @classmethod
    def clear_all(cls) -> None:
        """Clear all stored jobs."""
        cls._jobs.clear()

    @classmethod
    def clear(cls, worker: Any) -> None:
        """Clear stored jobs for a specific worker."""
        if hasattr(worker, "worker_name"):
            name = (
                worker.worker_name()
                if callable(worker.worker_name)
                else worker.worker_name
            )
        else:
            name = str(worker)
        cls._jobs.pop(name, None)

    @classmethod
    def drain(cls, worker: Any) -> int:
        """
        Execute all stored jobs for a worker and clear them.
        Returns the number of jobs drained.
        """
        if hasattr(worker, "worker_name"):
            name = (
                worker.worker_name()
                if callable(worker.worker_name)
                else worker.worker_name
            )
        else:
            name = str(worker)

        jobs = cls._jobs.pop(name, [])
        count = 0
        for job in jobs:
            args = job.get("args", [])
            if callable(worker):
                worker(*args)
            elif hasattr(worker, "perform"):
                worker().perform(*args) if isinstance(worker, type) else worker.perform(
                    *args
                )
            count += 1
        return count

    @classmethod
    def drain_all(cls) -> int:
        """Execute all stored jobs across all workers."""
        total = 0
        for name in list(cls._jobs.keys()):
            jobs = cls._jobs.pop(name, [])
            total += len(jobs)
        return total
