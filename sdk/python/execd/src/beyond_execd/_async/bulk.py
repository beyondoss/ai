"""``upload`` and ``download``: the files agent's module."""

from __future__ import annotations

from .transport import AsyncTransport


class AsyncTransferMethods:
    """``upload`` and ``download`` of a sandbox."""

    _transport: AsyncTransport
