"""
Sidekiq for Python — Redis-backed background job processor.

A Python port of the Ruby Sidekiq library, designed to be wire-compatible
with Ruby Sidekiq's Redis format so jobs can be enqueued from Python
and processed by Ruby workers (and vice versa).

Usage::

    from sidekiq import Sidekiq, worker

    app = Sidekiq(redis_url="redis://localhost:6379/0")

    @app.worker(queue="default", retry=5)
    def hard_work(name, count):
        print(f"Doing {name} x{count}")

    # Enqueue a job
    hard_work.perform_async("task", 42)

    # Schedule for later
    hard_work.perform_in(300, "task", 42)  # 5 minutes from now
"""

__version__ = "0.1.0"

from sidekiq.app import Sidekiq
from sidekiq.worker import Worker

__all__ = ["Sidekiq", "Worker", "__version__"]
