"""
Worker definition — the heart of job processing.

Maps to Ruby Sidekiq's ``include Sidekiq::Worker`` mixin.
In Python, workers are either decorated functions or classes.

Ruby equivalent::

    class HardWorker
      include Sidekiq::Worker
      sidekiq_options queue: 'critical', retry: 5

      def perform(name, count)
        puts "Doing #{name} #{count} times"
      end
    end

    HardWorker.perform_async("heavy", 10)

Python equivalent (function-based)::

    @app.worker(queue="critical", retry_count=5)
    def hard_work(name, count):
        print(f"Doing {name} {count} times")

    hard_work.perform_async("heavy", 10)

Python equivalent (class-based)::

    class HardWork(Worker):
        queue = "critical"
        retry_count = 5

        def perform(self, name, count):
            print(f"Doing {name} {count} times")

    HardWork.perform_async("heavy", 10)
"""

from __future__ import annotations

import copy
from typing import Any, Callable, Dict, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from sidekiq.app import Sidekiq


DEFAULT_WORKER_OPTIONS: Dict[str, Any] = {
    "retry": True,
    "queue": "default",
}


class Worker:
    """
    Base class for class-based workers.

    Subclass and implement ``perform()`` to define a job.
    Use ``sidekiq_options`` class variable or ``Meta`` inner class for config.

    Class-based workers must be registered with an app instance::

        app = Sidekiq()

        @app.register
        class HardWork(Worker):
            queue = "critical"
            retry_count = 5

            def perform(self, name, count):
                ...
    """

    queue: str = "default"
    retry_count: int | bool = True
    backtrace: bool | int = False

    _app: Optional["Sidekiq"] = None
    _jid: Optional[str] = None

    @property
    def jid(self) -> Optional[str]:
        return self._jid

    @jid.setter
    def jid(self, value: str) -> None:
        self._jid = value

    def perform(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Subclasses must implement perform()")

    @classmethod
    def perform_async(cls, *args: Any) -> Optional[str]:
        """Enqueue job for immediate processing. Returns jid."""
        if cls._app is None:
            raise RuntimeError(
                f"Worker {cls.__name__} not registered with a Sidekiq app. "
                "Use @app.register or app.register_worker()."
            )
        from sidekiq.client import Client

        return Client(cls._app).push(
            worker_class=cls.worker_name(),
            args=list(args),
            queue=cls.queue,
            retry=cls.retry_count,
        )

    @classmethod
    def perform_in(cls, interval: float, *args: Any) -> Optional[str]:
        """Enqueue job to run after ``interval`` seconds."""
        import time

        return cls.perform_at(time.time() + interval, *args)

    @classmethod
    def perform_at(cls, timestamp: float, *args: Any) -> Optional[str]:
        """Enqueue job to run at a specific Unix timestamp."""
        if cls._app is None:
            raise RuntimeError(
                f"Worker {cls.__name__} not registered with a Sidekiq app."
            )
        from sidekiq.client import Client

        return Client(cls._app).push(
            worker_class=cls.worker_name(),
            args=list(args),
            queue=cls.queue,
            retry=cls.retry_count,
            at=timestamp,
        )

    @classmethod
    def worker_name(cls) -> str:
        return f"{cls.__module__}.{cls.__qualname__}"

    @classmethod
    def get_options(cls) -> Dict[str, Any]:
        return {
            "queue": cls.queue,
            "retry": cls.retry_count,
            "backtrace": cls.backtrace,
        }


class FunctionWorker:
    """
    Wrapper that turns a decorated function into a Sidekiq worker.

    Created by ``@app.worker()`` decorator. Provides ``perform_async``,
    ``perform_in``, ``perform_at`` just like class-based workers.
    """

    def __init__(
        self,
        func: Callable,
        app: "Sidekiq",
        queue: str = "default",
        retry_count: int | bool = True,
        backtrace: bool | int = False,
    ):
        self.func = func
        self.app = app
        self.queue = queue
        self.retry_count = retry_count
        self.backtrace = backtrace
        self.__name__ = func.__name__
        self.__doc__ = func.__doc__
        self.__module__ = func.__module__

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Direct call — runs the function synchronously (useful in tests)."""
        return self.func(*args, **kwargs)

    def worker_name(self) -> str:
        return f"{self.__module__}.{self.__name__}"

    def perform_async(self, *args: Any) -> Optional[str]:
        """Enqueue for immediate processing. Returns jid."""
        from sidekiq.client import Client

        return Client(self.app).push(
            worker_class=self.worker_name(),
            args=list(args),
            queue=self.queue,
            retry=self.retry_count,
        )

    def perform_in(self, interval: float, *args: Any) -> Optional[str]:
        """Enqueue to run after ``interval`` seconds."""
        import time

        return self.perform_at(time.time() + interval, *args)

    def perform_at(self, timestamp: float, *args: Any) -> Optional[str]:
        """Enqueue to run at a specific Unix timestamp."""
        from sidekiq.client import Client

        return Client(self.app).push(
            worker_class=self.worker_name(),
            args=list(args),
            queue=self.queue,
            retry=self.retry_count,
            at=timestamp,
        )

    def get_options(self) -> Dict[str, Any]:
        return {
            "queue": self.queue,
            "retry": self.retry_count,
            "backtrace": self.backtrace,
        }
