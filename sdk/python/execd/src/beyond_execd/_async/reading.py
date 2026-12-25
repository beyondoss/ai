"""What every call that gives things as they arrive returns."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Generic, Self, TypeVar

from ..errors import InvalidRequestError

T = TypeVar("T")


class AsyncReading(Generic[T]):
    """What arrives, iterated once.

    Leave the ``async with`` block, call ``aclose``, or drop it, to let the connection go.

    A read that is broken off closes it too. The next one then raises: it is never taken for the
    end.

    """

    def __init__(self, items: AsyncGenerator[T]) -> None:
        """Wrap what arrives. The client makes these.

        Args:
            items: Where it comes from.
        """
        self._items = items
        self._inside = False

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> T:
        if self._inside:
            raise InvalidRequestError(
                "an earlier read of this was interrupted, which closed it, or is still running: "
                "ask again from where you are"
            )
        self._inside = True
        try:
            item = await anext(self._items)
        except Exception:
            self._inside = False
            raise
        # A cancellation is no Exception: it leaves the mark.
        self._inside = False
        return item

    async def aclose(self) -> None:
        """Let the connection go."""
        await self._items.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
