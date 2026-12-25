"""The client under test, sync or async, and how one op is written for both."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

from beyond_execd import AsyncSandbox, Sandbox
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.transport import Transport
from beyond_execd.sandbox import AsyncSandbox as OldAsyncSandbox
from beyond_execd.sandbox import Sandbox as OldSandbox

from .answers import Answer

T = TypeVar("T")


@dataclass(frozen=True)
class SyncClient:
    #: ``exec``, ``stream`` and ``jobs``.
    new: Sandbox
    #: ``new``'s connection, for the layer-1 ``job_*`` ops.
    transport: Transport
    #: Everything that is not yet on the new surface.
    sb: OldSandbox


@dataclass(frozen=True)
class AsyncClient:
    new: AsyncSandbox
    transport: AsyncTransport
    sb: OldAsyncSandbox


@dataclass(frozen=True)
class Plan:
    """A decoded request, ready to run on either client."""

    run: Callable[[SyncClient], Answer]
    arun: Callable[[AsyncClient], Awaitable[Answer]]


@dataclass(frozen=True)
class _Shaped(Generic[T]):
    sync: Callable[[SyncClient], T]
    asynchronous: Callable[[AsyncClient], Awaitable[T]]
    shape: Callable[[T], Answer]

    def run(self, c: SyncClient) -> Answer:
        return self.shape(self.sync(c))

    async def arun(self, c: AsyncClient) -> Answer:
        return self.shape(await self.asynchronous(c))


def plan(
    sync: Callable[[SyncClient], T],
    asynchronous: Callable[[AsyncClient], Awaitable[T]],
    shape: Callable[[T], Answer],
) -> Plan:
    shaped = _Shaped(sync, asynchronous, shape)
    return Plan(shaped.run, shaped.arun)
