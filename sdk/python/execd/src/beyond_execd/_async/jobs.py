"""``sb.jobs``: the jobs agent's module."""

from __future__ import annotations

from .transport import AsyncTransport


class AsyncJobs:
    """The sandbox's jobs of one scope."""

    def __init__(self, transport: AsyncTransport, scope: str) -> None:
        self._transport = transport
        self.scope = scope
