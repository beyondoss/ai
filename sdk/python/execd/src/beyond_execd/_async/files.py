"""``sb.files``: the files agent's module."""

from __future__ import annotations

from .transport import AsyncTransport


class AsyncFiles:
    """The sandbox's files."""

    def __init__(self, transport: AsyncTransport) -> None:
        self._transport = transport
