"""This client against another of the same endpoint (main's ``beyond_sandbox``, on ``PYTHONPATH``).

``python scripts/bench_against.py server PORT`` is the scripted endpoint for the job rows.
``... calls`` needs a real execd at ``PLAIN`` and ``TLS`` with ``TOK`` and ``CA``: short commands,
64 at once, 100 MB of stream, import time; the two clients alternate in one process.
``... jobs new|main URL LABEL`` (URL of the scripted endpoint): a chatty job and 100 followed ones,
one client in this process, so run it for both in turn.
"""

from __future__ import annotations

import asyncio
import base64
import gc
import os
import re
import ssl
import statistics
import subprocess
import sys
import time
import tracemalloc
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor

from beyond_execd import AsyncSandbox, Sandbox, Stdout

SIZE = 100_000_000
ARGV = ["-c", str(SIZE), "/dev/zero"]
LINE = base64.b64encode(b"x" * 79 + b"\n")
FRAMES = 20000


def pct(xs: list[float], q: float) -> float:
    s = sorted(xs)
    return s[min(len(s) - 1, round(q * (len(s) - 1)))]


def report(row: str, got: dict[str, list[float]]) -> None:
    a, b = got["main"], got["new"]
    r50, r95 = pct(b, 0.5) / pct(a, 0.5), pct(b, 0.95) / pct(a, 0.95)
    print(
        f"SPEED {row}: n={len(a)} main p50 {pct(a, 0.5):.2f} p95 {pct(a, 0.95):.2f} | new p50 "
        f"{pct(b, 0.5):.2f} p95 {pct(b, 0.95):.2f} ms | new/main {r50:.2f} {r95:.2f} "
        f"{'MISS' if r50 > 1.02 else 'ok'}",
        flush=True,
    )


def alternate(
    variants: dict[str, Callable[[], object]], n: int, warm: int, budget: float
) -> dict[str, list[float]]:
    got: dict[str, list[float]] = {k: [] for k in variants}
    keys, end = list(variants), time.monotonic() + budget
    for i in range(warm + n):
        for k in keys if i % 2 else keys[::-1]:
            t = time.perf_counter()
            variants[k]()
            if i >= warm:
                got[k].append((time.perf_counter() - t) * 1000)
        if time.monotonic() > end and i >= warm + 10:
            break
    return got


async def aalternate(
    variants: dict[str, Callable[[], Awaitable[object]]], n: int, warm: int, budget: float
) -> dict[str, list[float]]:
    got: dict[str, list[float]] = {k: [] for k in variants}
    keys, end = list(variants), time.monotonic() + budget
    for i in range(warm + n):
        for k in keys if i % 2 else keys[::-1]:
            t = time.perf_counter()
            await variants[k]()
            if i >= warm:
                got[k].append((time.perf_counter() - t) * 1000)
        if time.monotonic() > end and i >= warm + 10:
            break
    return got


def context() -> ssl.SSLContext:
    return ssl.create_default_context(cafile=os.environ["CA"])


def sync(scheme: str) -> None:
    from beyond_sandbox import HttpTransport

    url, token = os.environ[scheme.upper()], os.environ["TOK"]
    old = HttpTransport(url, token, ssl_context=context())
    with Sandbox.connect(url, token=token) as new, ThreadPoolExecutor(64) as threads:

        def old_true() -> None:
            assert old.run("true").exit_code == 0

        def new_true() -> None:
            assert new.exec(["true"]).exit_code == 0

        report(f"short sync {scheme}", alternate({"main": old_true, "new": new_true}, 500, 30, 30))

        def many(one: Callable[[], None]) -> None:
            for done in [threads.submit(one) for _ in range(64)]:
                done.result()

        report(
            f"64 at once sync {scheme}",
            alternate({"main": lambda: many(old_true), "new": lambda: many(new_true)}, 100, 3, 40),
        )

        def old_stream() -> None:
            assert (
                sum(len(getattr(f, "data", b"") or b"") for f in old.stream("head", ARGV)) == SIZE
            )

        def new_stream() -> None:
            with new.stream(["head", *ARGV]) as frames:
                assert sum(len(f.data) for f in frames if isinstance(f, Stdout)) == SIZE

        report(
            f"stream 100 MB sync {scheme}",
            alternate({"main": old_stream, "new": new_stream}, 30, 2, 60),
        )


async def asynch(scheme: str) -> None:
    from beyond_sandbox import AsyncHttpTransport

    url, token = os.environ[scheme.upper()], os.environ["TOK"]
    old = AsyncHttpTransport(url, token, ssl_context=context())
    async with AsyncSandbox.connect(url, token=token) as new:

        async def old_true() -> None:
            assert (await old.run("true")).exit_code == 0

        async def new_true() -> None:
            assert (await new.exec(["true"])).exit_code == 0

        report(
            f"short async {scheme}",
            await aalternate({"main": old_true, "new": new_true}, 500, 30, 30),
        )

        async def many(one: Callable[[], Awaitable[None]]) -> None:
            await asyncio.gather(*(one() for _ in range(64)))

        report(
            f"64 at once async {scheme}",
            await aalternate(
                {"main": lambda: many(old_true), "new": lambda: many(new_true)}, 100, 3, 40
            ),
        )

        async def old_stream() -> None:
            got = 0
            async for f in await old.stream("head", ARGV):
                got += len(getattr(f, "data", b"") or b"")
            assert got == SIZE

        async def new_stream() -> None:
            got = 0
            async with new.stream(["head", *ARGV]) as frames:
                async for f in frames:
                    if isinstance(f, Stdout):
                        got += len(f.data)
            assert got == SIZE

        report(
            f"stream 100 MB async {scheme}",
            await aalternate({"main": old_stream, "new": new_stream}, 30, 2, 60),
        )


def imports() -> None:
    cases = {
        "main": "from beyond_sandbox import HttpTransport",
        "new": "from beyond_execd import Sandbox",
    }
    runs = {
        k: (lambda c=c: subprocess.run([sys.executable, "-c", c], check=True))
        for k, c in cases.items()
    }
    report("process start + import", alternate(runs, 100, 3, 40))


def calls() -> None:
    for scheme in ("plain", "tls"):
        sync(scheme)
        asyncio.run(asynch(scheme))
    imports()


# ---- jobs --------------------------------------------------------------------------------------


def server(port: int) -> None:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        def chunk(data: bytes) -> bytes:
            return b"%x\r\n%s\r\n" % (len(data), data)

        try:
            while head := await reader.readuntil(b"\r\n\r\n"):
                method, target = head.split(b" ")[:2]
                sent = re.search(rb"(?i)content-length: *(\d+)", head)
                body = await reader.readexactly(int(sent[1])) if sent else b""
                # main's client posts a job request to the exec URL; this one reads /v1.
                old = method == b"POST" and b'"job"' in body
                if b"/output" not in target and not old:
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n" + b'{"jobs":[]}')
                    continue
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                )
                writer.write(chunk(b'{"attached":{"mark":"ab12","from":0}}\n'))
                frame = chunk(b'{"stdout":"%s"}\n' % LINE)
                if b"/jobs/j/" in target or (old and b'"j"' in body):
                    writer.write(frame * FRAMES + chunk(b'{"exit_code":0}\n') + b"0\r\n\r\n")
                else:
                    writer.write(frame)
                    await reader.read()
                    return
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    async def serve() -> None:
        async with await asyncio.start_server(handle, "127.0.0.1", port, backlog=512) as s:
            await s.serve_forever()

    asyncio.run(serve())


def outputs(
    which: str, url: str
) -> tuple[Callable[[str], Iterator[int]], Callable[[str], AsyncIterator[int]], Callable[[], None]]:
    """``which`` client's job output as the sizes of its chunks, and what forgets its transport."""
    if which == "new":
        from beyond_execd._async.job import AsyncJob
        from beyond_execd._async.transport import AsyncTransport
        from beyond_execd._sync.job import Job
        from beyond_execd._sync.transport import Transport

        kept: list[AsyncTransport] = []

        def sync_new(job: str) -> Iterator[int]:
            for chunk in Job(Transport(url), "default", job, mark="ab12").output():
                yield len(chunk.data)

        async def async_new(job: str) -> AsyncIterator[int]:
            if not kept:
                kept.append(AsyncTransport(url))
            async for chunk in AsyncJob(kept[0], "default", job, mark="ab12").output():
                yield len(chunk.data)

        return sync_new, async_new, kept.clear

    from beyond_sandbox._jobcalls import AsyncJobCalls, JobCalls
    from beyond_sandbox.atransport import AsyncHttpTransport
    from beyond_sandbox.jobs import AsyncJob as OldAsyncJob
    from beyond_sandbox.jobs import Job as OldJob
    from beyond_sandbox.transport import HttpTransport

    calls: list[AsyncJobCalls] = []

    def sync_old(job: str) -> Iterator[int]:
        handle = OldJob(JobCalls(HttpTransport(url)), "default", job, "ab12", 1, 0, None, None)
        for chunk in handle.output():
            yield len(chunk.data)

    async def async_old(job: str) -> AsyncIterator[int]:
        if not calls:
            calls.append(AsyncJobCalls(AsyncHttpTransport(url)))
        async for chunk in OldAsyncJob(calls[0], "default", job, "ab12", 1, 0, None, None).output():
            yield len(chunk.data)

    return sync_old, async_old, calls.clear


def jobs(which: str, url: str, label: str) -> None:
    sync_output, async_output, forget = outputs(which, url)

    def chatty_sync() -> int:
        return sum(sync_output("j"))

    async def chatty_async() -> int:
        n = 0
        async for size in async_output("j"):
            n += size
        return n

    for name, run in (("sync", chatty_sync), ("async", lambda: asyncio.run(chatty_async()))):
        times: list[float] = []
        for _ in range(7):
            forget()
            gc.collect()
            t = time.perf_counter()
            assert run() == FRAMES * 80
            times.append(time.perf_counter() - t)
        us = statistics.median(times) * 1e6 / FRAMES
        print(f"JOBS {which} {label} chatty {name}: {us:.2f} us/frame (median of 7)", flush=True)

    async def followed(measure_memory: bool) -> None:
        forget()
        gc.collect()
        if measure_memory:
            tracemalloc.start()
        base = tracemalloc.get_traced_memory()[0]
        got = 0

        async def follow(i: int) -> None:
            nonlocal got
            async for _ in async_output(f"f{i}"):
                got += 1

        t = time.perf_counter()
        tasks = [asyncio.create_task(follow(i)) for i in range(100)]
        while got < 100:
            await asyncio.sleep(0.002)
            for task in tasks:
                if task.done():
                    task.result()
        took = (time.perf_counter() - t) * 1e3
        gc.collect()
        mem = tracemalloc.get_traced_memory()[0] - base
        extra = len(asyncio.all_tasks()) - 1 - len(tasks)
        fds = len(os.listdir("/proc/self/fd"))
        t = time.perf_counter()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        cancelled = (time.perf_counter() - t) * 1e3
        if measure_memory:
            print(
                f"JOBS {which} {label} 100 followed: {mem / 100 / 1024:.1f} KiB/job, {extra / 100:.1f} extra tasks/job, {fds} fds, cancel all {cancelled:.0f} ms",
                flush=True,
            )
            tracemalloc.stop()
        else:
            times.append(took)

    times: list[float] = []
    for _ in range(9):
        asyncio.run(followed(False))
    print(
        f"JOBS {which} {label} 100 followed: first frames {statistics.median(times):.0f} ms (median of 9; the first {times[0]:.0f})",
        flush=True,
    )
    asyncio.run(followed(True))


if __name__ == "__main__":
    if sys.argv[1] == "server":
        server(int(sys.argv[2]))
    elif sys.argv[1] == "calls":
        calls()
    else:
        jobs(sys.argv[2], sys.argv[3], sys.argv[4])
