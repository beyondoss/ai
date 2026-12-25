"""A sandbox: everything this package does, over one connection to its execd."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Self

from .._compat import for_async as compat
from .bulk import AsyncTransferMethods
from .exec import AsyncExecMethods
from .files import AsyncFiles
from .jobs import AsyncJobs
from .logs import AsyncLogMethods
from .transport import AsyncTransport


class AsyncSandbox(AsyncExecMethods, AsyncLogMethods, AsyncTransferMethods):
    """One sandbox. Make it with ``connect``; close it, or use ``async with``.

    Calls may run at once. A client is for one event loop; a forked child gets connections of its
    own."""

    def __init__(self, transport: AsyncTransport, *, scope: str = "default") -> None:
        self._transport = transport
        self._scope = scope
        self.files: AsyncFiles = AsyncFiles(transport)
        self.jobs: AsyncJobs = AsyncJobs(transport, scope)

    @classmethod
    def connect(
        cls,
        url: str,
        *,
        token: str | compat.TokenFn | None = None,
        headers: Mapping[str, str] | None = None,
        sandbox_id: str | None = None,
        scope: str = "default",
    ) -> compat.Connecting[AsyncSandbox]:
        """Connect to the sandbox at ``url``, its exec URL. One request checks the URL and the
        token, so a bad one fails here.

        ``token`` is the bearer, or a function that gives it: it is called once, and again after a
        ``401``. ``headers`` go with every request. ``scope`` is that of ``jobs`` and ``logs``."""
        try:
            transport = AsyncTransport(url, token=token, headers=headers, sandbox_id=sandbox_id)
        finally:
            url, token, headers = "", None, None
        return compat.connecting(cls._open(transport, scope))

    @classmethod
    async def _open(cls, transport: AsyncTransport, scope: str) -> AsyncSandbox:
        try:
            await transport.prove()
        except BaseException:
            await transport.aclose()
            raise
        return cls(transport, scope=scope)

    async def aclose(self) -> None:
        await self._transport.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self._transport.label!r})"
