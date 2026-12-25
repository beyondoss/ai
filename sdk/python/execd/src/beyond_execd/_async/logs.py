"""``logs``, ``count_logs`` and ``log_fields``: the logs agent's module."""

from __future__ import annotations

from .transport import AsyncTransport


class AsyncLogMethods:
    """``logs``, ``count_logs`` and ``log_fields`` of a sandbox."""

    _transport: AsyncTransport
    _scope: str
