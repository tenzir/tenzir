"""Lazy services shared by suites within one test project."""

from __future__ import annotations

import atexit
import threading
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from functools import cache
from typing import TypeVar

_T = TypeVar("_T")
_services = ExitStack()
_services_lock = threading.Lock()


@atexit.register
def stop_services() -> None:
    """The project hook normally runs this before the runner exits."""
    _services.close()


def shared_service(factory: Callable[[], Iterator[_T]]) -> Callable[[], _T]:
    """Start once, keeping the lock local so unrelated services start in parallel."""
    lock = threading.Lock()

    @cache
    def start() -> _T:
        with ExitStack() as cleanup:
            service = cleanup.enter_context(contextmanager(factory)())
            cleanup.callback(start.cache_clear)
            with _services_lock:
                _services.callback(cleanup.pop_all().close)
            return service

    def get() -> _T:
        # functools.cache alone can run the factory twice on a concurrent miss.
        with lock:
            return start()

    return get
