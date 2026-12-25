"""Objects held weakly, with no callback.

A ``KeyboardInterrupt`` that lands in a weakref callback is printed and lost, which a ``WeakSet``
would do to ``Ctrl-C``.
"""

from __future__ import annotations

import weakref
from typing import Final, Generic, TypeVar

T = TypeVar("T")

_PRUNE_AT: Final = 64


class Weakly(Generic[T]):
    def __init__(self) -> None:
        self._held: dict[int, weakref.ref[T]] = {}
        self._limit = _PRUNE_AT

    def add(self, item: T) -> None:
        if len(self._held) >= self._limit:
            # What was never discarded and has been collected.
            for key, held in list(self._held.items()):
                if held() is None:
                    self._held.pop(key, None)
            self._limit = max(_PRUNE_AT, 2 * len(self._held))
        self._held[id(item)] = weakref.ref(item)

    def discard(self, item: T) -> None:
        self._held.pop(id(item), None)

    def alive(self) -> list[T]:
        return [item for held in list(self._held.values()) if (item := held()) is not None]
