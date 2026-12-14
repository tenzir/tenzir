"""Services that start on the first suite and stop at project finish."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from threading import Lock
from typing import Generic, TypeVar

_T = TypeVar("_T")


class SharedService(Generic[_T]):
    """Give each server its own lock so unrelated servers start in parallel."""

    def __init__(self, factory: Callable[[], Iterator[_T]]) -> None:
        self._start = contextmanager(factory)
        self._lock = Lock()
        self._lifetime = ExitStack()
        self._value: _T | None = None

    def get(self) -> _T:
        with self._lock:
            if self._value is None:
                self._value = self._lifetime.enter_context(self._start())
            return self._value

    def close(self) -> None:
        self._value = None
        self._lifetime.close()
