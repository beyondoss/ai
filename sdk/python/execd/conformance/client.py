"""The client under test, sync or async, and how one op is written for both."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

from beyond_execd import AsyncSandbox, Sandbox
from beyond_execd._jobcalls import AsyncJobCalls, JobCalls
from beyond_execd.sandbox import AsyncSandbox as OldAsyncSandbox
from beyond_execd.sandbox import Sandbox as OldSandbox

from .answers import Answer

T = TypeVar("T")


@dataclass(frozen=True)
class SyncClient:
    #: ``exec`` and ``stream``.
    new: Sandbox
    #: Everything that is not yet on the new surface.
    sb: OldSandbox
    #: The job operations under the handle surface (the contract's layer-1 ``job_*`` ops).
    calls: JobCalls


@dataclass(frozen=True)
class AsyncClient:
    new: AsyncSandbox
    sb: OldAsyncSandbox
    calls: AsyncJobCalls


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
