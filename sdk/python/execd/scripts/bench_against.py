"""This client against an older one (``beyond_sandbox``, on ``PYTHONPATH``), alternating in one
process, against one real execd: short commands, 64 at once, 100 MB of decoded stream, sync and
async, plain and TLS; then import time and memory, each in a process of its own.

Needs ``TOK`` (the bearer), ``CA``, and execd at ``PLAIN`` and ``TLS``.
"""

from __future__ import annotations

import asyncio
import os
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable

from beyond_sandbox import AsyncHttpTransport, HttpTransport

from beyond_execd import AsyncSandbox, Sandbox, Stdout

TOKEN, CA = os.environ["TOK"], os.environ["CA"]
URLS = {"plain": os.environ["PLAIN"], "tls": os.environ["TLS"]}
SIZE = 100_000_000
ARGV = ["-c", str(SIZE), "/dev/zero"]


def pct(xs: list[float], q: float) -> float:
    s = sorted(xs)
    return s[min(len(s) - 1, round(q * (len(s) - 1)))]


def report(row: str, out: dict[str, list[float]]) -> None:
    a, b = out["main"], out["new"]
    r50, r95 = pct(b, 0.5) / pct(a, 0.5), pct(b, 0.95) / pct(a, 0.95)
    print(
        f"SPEED {row}: n={len(a)} main p50 {pct(a, 0.5):.2f} p95 {pct(a, 0.95):.2f} | "
        f"new p50 {pct(b, 0.5):.2f} p95 {pct(b, 0.95):.2f} ms | new/main {r50:.2f} {r95:.2f} "
        f"{'MISS' if r50 > 1.02 else 'ok'}",
        flush=True,
    )


def alternate(
    variants: dict[str, Callable[[], object]], n: int, warm: int
) -> dict[str, list[float]]:
    out: dict[str, list[float]] = {k: [] for k in variants}
    keys = list(variants)
    for i in range(warm + n):
        for k in keys if i % 2 else keys[::-1]:
            t = time.perf_counter()
            variants[k]()
            if i >= warm:
                out[k].append((time.perf_counter() - t) * 1000)
    return out


async def aalternate(
    variants: dict[str, Callable[[], Awaitable[object]]], n: int, warm: int
) -> dict[str, list[float]]:
    out: dict[str, list[float]] = {k: [] for k in variants}
    keys = list(variants)
    for i in range(warm + n):
        for k in keys if i % 2 else keys[::-1]:
            t = time.perf_counter()
            await variants[k]()
            if i >= warm:
                out[k].append((time.perf_counter() - t) * 1000)
    return out


def at_once(work: Callable[[], object], n: int = 64) -> None:
    failed: list[BaseException] = []

    def one() -> None:
        try:
            work()
        except BaseException as e:
            failed.append(e)

    threads = [threading.Thread(target=one) for _ in range(n)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if failed:
        raise failed[0]


def sync(scheme: str) -> None:
    url = URLS[scheme]
    old = HttpTransport(url, TOKEN, ssl_context=ssl.create_default_context(cafile=CA))
    with Sandbox.connect(url, token=TOKEN) as new:

        def old_true() -> None:
            assert old.run("true").exit_code == 0

        def new_true() -> None:
            assert new.exec(["true"]).exit_code == 0

        def old_stream() -> None:
            assert (
                sum(len(getattr(f, "data", b"") or b"") for f in old.stream("head", ARGV)) == SIZE
            )

        def new_stream() -> None:
            with new.stream(["head", *ARGV]) as frames:
                assert sum(len(f.data) for f in frames if isinstance(f, Stdout)) == SIZE

        report(f"short sync {scheme}", alternate({"main": old_true, "new": new_true}, 500, 30))
        report(
            f"64-at-once sync {scheme}",
            alternate(
                {"main": lambda: at_once(old_true), "new": lambda: at_once(new_true)}, 100, 3
            ),
        )
        report(
            f"stream100MB sync {scheme}", alternate({"main": old_stream, "new": new_stream}, 30, 2)
        )


async def asynch(scheme: str) -> None:
    url = URLS[scheme]
    old = AsyncHttpTransport(url, TOKEN, ssl_context=ssl.create_default_context(cafile=CA))
    async with AsyncSandbox.connect(url, token=TOKEN) as new:

        async def old_true() -> None:
            assert (await old.run("true")).exit_code == 0

        async def new_true() -> None:
            assert (await new.exec(["true"])).exit_code == 0

        async def old_many() -> None:
            await asyncio.gather(*[old_true() for _ in range(64)])

        async def new_many() -> None:
            await asyncio.gather(*[new_true() for _ in range(64)])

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
            f"short async {scheme}", await aalternate({"main": old_true, "new": new_true}, 500, 30)
        )
        report(
            f"64-at-once async {scheme}",
            await aalternate({"main": old_many, "new": new_many}, 100, 3),
        )
        report(
            f"stream100MB async {scheme}",
            await aalternate({"main": old_stream, "new": new_stream}, 30, 2),
        )


#: What a process does, then prints its peak resident size (Linux; ``ru_maxrss`` keeps the parent's).
PEAK = (
    "print(next(line.split()[1] for line in open('/proc/self/status') if line.startswith('VmHWM')))"
)
CONNECT = "import os, ssl; T = os.environ['TOK']; U = os.environ['PLAIN']\n"
PROCESSES = {
    "import": {
        "main": "from beyond_sandbox import HttpTransport",
        "new": "from beyond_execd import Sandbox",
    },
    "one command": {
        "main": CONNECT
        + "from beyond_sandbox import HttpTransport\nassert HttpTransport(U, T).run('true').exit_code == 0",
        "new": CONNECT
        + "from beyond_execd import Sandbox\nassert Sandbox.connect(U, token=T).exec(['true']).exit_code == 0",
    },
    "stream 100 MB": {
        "main": CONNECT
        + "from beyond_sandbox import HttpTransport\nfor f in HttpTransport(U, T).stream('head', ['-c', '100000000', '/dev/zero']): pass",
        "new": CONNECT
        + "from beyond_execd import Sandbox\nwith Sandbox.connect(U, token=T).stream(['head', '-c', '100000000', '/dev/zero']) as s:\n    for f in s: pass",
    },
    "16 MB result": {
        "main": CONNECT
        + "from beyond_sandbox import HttpTransport\nr = HttpTransport(U, T).run('head', ['-c', '16000000', '/dev/zero'])",
        "new": CONNECT
        + "from beyond_execd import Sandbox\nr = Sandbox.connect(U, token=T).exec(['head', '-c', '16000000', '/dev/zero'])",
    },
}


def processes() -> None:
    for name, codes in PROCESSES.items():
        sizes: dict[str, list[float]] = {k: [] for k in codes}

        def run(k: str, code: str, sizes: dict[str, list[float]] = sizes) -> None:
            done = subprocess.run(
                [sys.executable, "-c", f"{code}\n{PEAK}"],
                check=True,
                capture_output=True,
                text=True,
            )
            sizes[k].append(int(done.stdout.split()[-1]) / 1024)

        n = 100 if name in ("import", "one command") else 30
        report(
            f"process: {name}",
            alternate({k: (lambda k=k, c=c: run(k, c)) for k, c in codes.items()}, n, 3),
        )
        print(
            f"MEMORY {name}: peak RSS MiB main {pct(sizes['main'], 0.5):.1f} new {pct(sizes['new'], 0.5):.1f}",
            flush=True,
        )


SECTIONS: dict[str, Callable[[], None]] = {
    "sync-plain": lambda: sync("plain"),
    "sync-tls": lambda: sync("tls"),
    "async-plain": lambda: asyncio.run(asynch("plain")),
    "async-tls": lambda: asyncio.run(asynch("tls")),
    "processes": processes,
}

for wanted in sys.argv[1:] or list(SECTIONS):
    SECTIONS[wanted]()
