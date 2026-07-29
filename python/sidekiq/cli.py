"""
CLI launcher — starts the Sidekiq server process.

Maps to Ruby Sidekiq's bin/sidekiq + lib/sidekiq/cli.rb.

Usage::

    sidekiq-py -r myapp.workers -q default,5 -q critical,10 -c 15

Or programmatically::

    from sidekiq.cli import Launcher

    app = Sidekiq(redis_url="redis://localhost:6379/0")
    launcher = Launcher(app)
    launcher.run()
"""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import signal
import sys
import time
from typing import List, Optional

from sidekiq.app import Sidekiq
from sidekiq.manager import Manager
from sidekiq.scheduled import Poller

logger = logging.getLogger("sidekiq")


class Launcher:
    """
    Top-level orchestrator: starts Manager (thread pool) and Poller.

    Handles signals for graceful shutdown:
    - SIGTERM / SIGINT → graceful stop
    - SIGUSR1 → quiet (stop fetching)
    """

    def __init__(self, app: Sidekiq):
        self.app = app
        self.manager = Manager(app)
        self.poller = Poller(app)
        self._stopping = False

    def run(self) -> None:
        """Start processing and block until shutdown signal."""
        self._setup_signals()
        self.app.fire_event("startup")

        logger.info("Sidekiq for Python v%s starting", _get_version())
        logger.info(
            "Concurrency: %d | Queues: %s",
            self.app.options["concurrency"],
            ", ".join(self.app.options["queues"]),
        )

        self.poller.start()
        self.manager.start()

        try:
            while not self._stopping:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self) -> None:
        if self._stopping:
            return
        self._stopping = True
        self.app.fire_event("quiet")
        self.manager.quiet()
        self.manager.stop()
        self.poller.stop()
        self.app.fire_event("shutdown")
        logger.info("Bye!")

    def quiet(self) -> None:
        self.app.fire_event("quiet")
        self.manager.quiet()

    def _setup_signals(self) -> None:
        signal.signal(signal.SIGTERM, self._handle_stop)
        signal.signal(signal.SIGINT, self._handle_stop)
        if hasattr(signal, "SIGUSR1"):
            signal.signal(signal.SIGUSR1, self._handle_quiet)

    def _handle_stop(self, signum: int, frame: object) -> None:
        logger.info("Received signal %s, shutting down...", signum)
        self._stopping = True

    def _handle_quiet(self, signum: int, frame: object) -> None:
        logger.info("Received USR1, quieting...")
        self.quiet()


def _get_version() -> str:
    try:
        from sidekiq import __version__

        return __version__
    except ImportError:
        return "0.1.0"


def parse_queues(queue_args: List[str]) -> List[str]:
    """
    Parse queue arguments with optional weights.

    ``"critical,3"`` → ``["critical", "critical", "critical"]``
    ``"default"``     → ``["default"]``
    """
    queues = []
    for arg in queue_args:
        parts = arg.split(",")
        name = parts[0]
        weight = int(parts[1]) if len(parts) > 1 else 1
        queues.extend([name] * weight)
    return queues


def main() -> None:
    """CLI entry point (``sidekiq-py`` command)."""
    parser = argparse.ArgumentParser(
        description="Sidekiq for Python — background job processor",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  sidekiq-py -r myapp.workers
  sidekiq-py -r myapp.workers -q default,5 -q critical,10 -c 15
  sidekiq-py -r myapp.workers --redis-url redis://host:6379/1
        """,
    )
    parser.add_argument(
        "-r",
        "--require",
        required=True,
        help="Python module to import (must register workers with a Sidekiq app)",
    )
    parser.add_argument(
        "-q",
        "--queue",
        action="append",
        default=[],
        help="Queue to process (NAME or NAME,WEIGHT). Can be repeated.",
    )
    parser.add_argument(
        "-c",
        "--concurrency",
        type=int,
        default=25,
        help="Number of worker threads (default: 25)",
    )
    parser.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (default: redis://localhost:6379/0 or REDIS_URL env)",
    )
    parser.add_argument(
        "--namespace",
        default=None,
        help="Redis key namespace",
    )
    parser.add_argument(
        "-t",
        "--timeout",
        type=int,
        default=8,
        help="Shutdown timeout in seconds (default: 8)",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable verbose (DEBUG) logging",
    )

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    queues = parse_queues(args.queue) if args.queue else ["default"]

    app = Sidekiq(
        redis_url=args.redis_url,
        namespace=args.namespace,
        concurrency=args.concurrency,
        queues=queues,
        timeout=args.timeout,
    )

    try:
        module = importlib.import_module(args.require)
    except ImportError as exc:
        logger.error("Could not import %r: %s", args.require, exc)
        sys.exit(1)

    sidekiq_apps = [
        obj
        for name in dir(module)
        if isinstance((obj := getattr(module, name, None)), Sidekiq)
    ]
    if sidekiq_apps:
        for found_app in sidekiq_apps:
            for name, handler in found_app.worker_registry.items():
                app.register_worker(name, handler)

    launcher = Launcher(app)
    launcher.run()


if __name__ == "__main__":
    main()
