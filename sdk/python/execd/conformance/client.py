"""The client under test, sync or async, and how one op is written for both."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

from beyond_execd import AsyncSandbox, Sandbox
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.transport import Transport

from .answers import Answer

T = TypeVar("T")


@dataclass(frozen=True)
class SyncClient:
    sb: Sandbox
    #: ``sb``'s connection, for the layer-1 ``job_*`` ops.
    transport: Transport


@dataclass(frozen=True)
class AsyncClient:
    sb: AsyncSandbox
    transport: AsyncTransport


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
