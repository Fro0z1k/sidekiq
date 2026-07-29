"""
Rack-style middleware chain.

Maps to Ruby Sidekiq's lib/sidekiq/middleware/chain.rb.
Middleware can be added to both client and server chains.

Ruby equivalent::

    Sidekiq.configure_server do |config|
      config.server_middleware do |chain|
        chain.add MyMiddleware
        chain.remove OtherMiddleware
      end
    end

Python equivalent::

    app.server_middleware.add(MyMiddleware())
    app.server_middleware.remove(MyMiddleware)
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Type


class ServerMiddleware:
    """
    Base class for server (processing) middleware.

    Override ``call()`` and invoke ``yield_fn()`` to continue the chain::

        class MyMiddleware(ServerMiddleware):
            def call(self, worker, msg, queue, yield_fn):
                print("before")
                result = yield_fn(worker, msg, queue)
                print("after")
                return result
    """

    def call(
        self,
        worker: Any,
        msg: Dict[str, Any],
        queue: str,
        yield_fn: Callable,
    ) -> Any:
        return yield_fn(worker, msg, queue)


class ClientMiddleware:
    """
    Base class for client (enqueue) middleware.

    Override ``call()`` and invoke ``yield_fn()`` to continue the chain::

        class MyClientMiddleware(ClientMiddleware):
            def call(self, worker_class, msg, queue, yield_fn):
                msg["custom_field"] = "value"
                return yield_fn(worker_class, msg, queue)
    """

    def call(
        self,
        worker_class: str,
        msg: Dict[str, Any],
        queue: str,
        yield_fn: Callable,
    ) -> Optional[Dict[str, Any]]:
        return yield_fn(worker_class, msg, queue)


class MiddlewareChain:
    """
    Ordered list of middleware entries.

    Supports add, remove, insert_before, insert_after, and clear operations.
    """

    def __init__(self) -> None:
        self._entries: List[Any] = []

    @property
    def entries(self) -> List[Any]:
        return list(self._entries)

    def add(self, middleware: Any) -> "MiddlewareChain":
        self._entries.append(middleware)
        return self

    def prepend(self, middleware: Any) -> "MiddlewareChain":
        self._entries.insert(0, middleware)
        return self

    def insert_before(self, existing_type: Type, middleware: Any) -> "MiddlewareChain":
        for i, entry in enumerate(self._entries):
            if isinstance(entry, existing_type):
                self._entries.insert(i, middleware)
                return self
        self._entries.append(middleware)
        return self

    def insert_after(self, existing_type: Type, middleware: Any) -> "MiddlewareChain":
        for i, entry in enumerate(self._entries):
            if isinstance(entry, existing_type):
                self._entries.insert(i + 1, middleware)
                return self
        self._entries.append(middleware)
        return self

    def remove(self, middleware_type: Type) -> "MiddlewareChain":
        self._entries = [e for e in self._entries if not isinstance(e, middleware_type)]
        return self

    def clear(self) -> "MiddlewareChain":
        self._entries.clear()
        return self

    def exists(self, middleware_type: Type) -> bool:
        return any(isinstance(e, middleware_type) for e in self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def __iter__(self):
        return iter(self._entries)

    def invoke(self, *args: Any) -> Any:
        """Run args through the entire chain."""
        def terminal(*a):
            return a[0] if len(a) == 1 else a

        handler = terminal
        for mw in reversed(self._entries):
            prev = handler

            def make_handler(middleware, prev_handler):
                def h(*a):
                    return middleware.call(*a, yield_fn=prev_handler)
                return h

            handler = make_handler(mw, prev)

        return handler(*args)
