"""The interrupt and cancel gate.

``Ctrl-C`` (a ``SIGALRM`` that raises ``KeyboardInterrupt``) at random moments of thousands of
calls, then tasks cancelled at random moments.

``python scripts/gate_interrupts.py [--hits N] [--seconds S] [--only SCHEME:KIND:THREADS ...]``, on
Linux, with ``CERT`` and ``KEY`` naming a certificate for 127.0.0.1 and ``SSL_CERT_FILE`` its CA.

It fails when a later call blocks or fails, an interrupted call takes over 1 s to return, a
``Ctrl-C`` is swallowed, or descriptors grow without end. An interrupted call that deadlocks in the
library's own cleanup is counted, with its stack, and freed by a second signal. The scripted server
runs in a process of its own, so the descriptors counted are the client's.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import collections
import faulthandler
import gc
import os
import random
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path
from types import FrameType

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))

from beyond_execd._sync.front import Direct
from fake import Conn, Fake, Seen

from beyond_execd import AsyncSandbox, Sandbox
from beyond_execd._async.front import AsyncDirect
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.transport import Transport

ONE = b'{"exit_code":0,"stdout":"%s","stderr":""}' % base64.b64encode(b"x" * 20000)
FRAME = b'{"stdout":"%s"}\n' % base64.b64encode(b"x" * 2000)
FRAMES = 10
KINDS = ("exec", "exec-timeout", "stream")


# ---- the server --------------------------------------------------------------------------------


def handler(conn: Conn, seen: Seen) -> bool:
    if b'"stream":true' not in seen.body:
        conn.answer(ONE)
        return True
    conn.stream()
    for _ in range(FRAMES):
        conn.chunk(FRAME)
    conn.chunk(b'{"exit_code":0}\n')
    conn.end()
    return True


class Server(Fake):
    """With ``TCP_NODELAY``, as execd has: else delayed ACKs hold each new connection 40 ms."""

    def _serve(self, conn: Conn) -> None:
        conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        super()._serve(conn)


class Tls(Server):
    def _serve(self, conn: Conn) -> None:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(os.environ["CERT"], os.environ["KEY"])
        try:
            conn.sock = context.wrap_socket(conn.sock, server_side=True)
        except OSError:
            conn.sock.close()
            return
        super()._serve(conn)


def serve(scheme: str) -> None:
    server = Tls(handler) if scheme == "tls" else Server(handler)
    print(server.port, flush=True)
    sys.stdin.read()


def server(scheme: str) -> tuple[str, subprocess.Popen[str]]:
    process = subprocess.Popen(
        [sys.executable, __file__, "--serve", scheme],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert process.stdout is not None
    port = int(process.stdout.readline())
    return f"{'https' if scheme == 'tls' else 'http'}://127.0.0.1:{port}/", process


# ---- interrupts --------------------------------------------------------------------------------


def call(sb: Sandbox, kind: str) -> None:
    if kind == "exec":
        assert sb.exec(["x"]).exit_code == 0
    elif kind == "exec-timeout":
        assert sb.exec(["x"], timeout=5).exit_code == 0
    else:
        with sb.stream(["x"]) as frames:
            assert sum(1 for _ in frames) == FRAMES + 1


def descriptors() -> int:
    return len(os.listdir("/proc/self/fd"))


def where(stack: traceback.StackSummary) -> str:
    return " <- ".join(f"{Path(f.filename).name}:{f.lineno}:{f.name}" for f in stack[::-1][:6])


class Gate:
    """One run: the signal's handler, and a watch over the main thread."""

    def __init__(self, label: str) -> None:
        self.label = label
        self.fired: list[float] = []
        self.swallowed: collections.Counter[str] = collections.Counter()
        self.deadlocks: collections.Counter[str] = collections.Counter()
        #: What the main thread is in, and since when.
        self.now: tuple[str, float] | None = None
        self.main = threading.get_ident()
        self.kicked = 0.0
        self.kicked_at: float | None = None
        signal.signal(signal.SIGALRM, self.interrupt)
        sys.unraisablehook = self.unraisable
        threading.Thread(target=self.watch, daemon=True).start()

    def interrupt(self, _signum: int, at: FrameType | None) -> None:
        self.fired.append(time.perf_counter())
        if self.kicked_at is not None:
            # The watch's signal: ``at`` is where the main thread was stuck.
            self.kicked_at = None
            self.deadlocks[where(traceback.extract_stack(at))] += 1
        raise KeyboardInterrupt

    def unraisable(self, what: sys.UnraisableHookArgs) -> None:
        if isinstance(what.exc_value, KeyboardInterrupt):
            self.swallowed[where(traceback.extract_tb(what.exc_traceback))] += 1

    def hung(self, what: str) -> None:
        print(f"GATE FAIL {self.label}: {what}", flush=True)
        faulthandler.dump_traceback(file=sys.stdout)
        os._exit(3)

    def watch(self) -> None:
        while True:
            time.sleep(0.5)
            now = self.now
            if now is None:
                continue
            phase, since = now
            waited = time.monotonic() - since
            if phase == "interrupted" and waited > 3 and self.kicked != since:
                # A second Ctrl-C: it must free a deadlock in the library's cleanup.
                self.kicked = since
                self.kicked_at = since
                signal.pthread_kill(self.main, signal.SIGALRM)
            elif waited > (20 if phase == "interrupted" else 10):
                self.hung(f"the {phase} call is still blocked after {waited:.0f} s")


class Others:
    """Threads that use the same sandbox while the main one is interrupted."""

    def __init__(self, sb: Sandbox, kind: str, number: int) -> None:
        self.failed: collections.Counter[str] = collections.Counter()
        self.done = [0] * number
        self.since = [time.monotonic()] * number
        self.slowest = 0.0
        self.stop = threading.Event()
        self.threads = [
            threading.Thread(target=self.run, args=(sb, kind, i), daemon=True)
            for i in range(number)
        ]
        for thread in self.threads:
            thread.start()

    def run(self, sb: Sandbox, kind: str, i: int) -> None:
        while not self.stop.is_set():
            self.since[i] = time.monotonic()
            try:
                call(sb, kind)
            except Exception as e:
                self.failed[f"{type(e).__name__}: {e}"[:160]] += 1
            self.slowest = max(self.slowest, time.monotonic() - self.since[i])
            self.done[i] += 1

    def stuck(self) -> bool:
        return any(time.monotonic() - since > 10 for since in self.since)


def interrupts(scheme: str, kind: str, threads: int, hits: int, seconds: float) -> bool:
    url, process = server(scheme)
    gate = Gate(f"{scheme} {kind} {threads} thread(s)")
    sb = Sandbox(Transport(Direct(url, token="t")))
    others = Others(sb, kind, threads - 1)
    began = time.perf_counter()
    for _ in range(50):
        call(sb, kind)
    within = (time.perf_counter() - began) / 50 * 1.2
    gc.collect()
    start_fds = descriptors()

    hit = converted = 0
    failed: collections.Counter[str] = collections.Counter()
    returned: list[float] = []
    later = 0.0
    fds: list[int] = []
    end = time.monotonic() + seconds
    while hit < hits and time.monotonic() < end:
        before = len(gate.fired)
        caught = False
        gate.now = ("interrupted", time.monotonic())
        try:
            signal.setitimer(signal.ITIMER_REAL, random.uniform(0.00002, within))
            try:
                call(sb, kind)
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
        except KeyboardInterrupt:
            caught = True
        except Exception as e:
            if len(gate.fired) > before:
                converted += 1
            failed[f"interrupted: {type(e).__name__}: {e}"[:160]] += 1
        if len(gate.fired) > before:
            hit += 1
            if caught:
                returned.append(time.perf_counter() - gate.fired[before])
            else:
                gate.swallowed["(the call ended without it)"] += 1
            if hit % 1000 == 0:
                fds.append(descriptors())
        # The next call, left alone.
        gate.now = ("later", time.monotonic())
        began = time.perf_counter()
        try:
            call(sb, kind)
        except Exception as e:
            failed[f"later: {type(e).__name__}: {e}"[:160]] += 1
        later = max(later, time.perf_counter() - began)
        gate.now = None
        if others.stuck():
            gate.hung("another thread's call is blocked")

    others.stop.set()
    for thread in others.threads:
        thread.join(15)
        if thread.is_alive():
            gate.hung("another thread's call never ended")
    gate.now = ("later", time.monotonic())
    sb.close()
    gate.now = None
    gc.collect()
    time.sleep(0.5)
    end_fds = descriptors()
    process.kill()

    failed.update(others.failed)
    slow = sum(1 for r in returned if r > 1)
    grew = len(fds) > 3 and fds[-1] > max(fds[: len(fds) // 2]) + 200
    ok = not (failed or converted or gate.swallowed or slow or grew)
    print(
        f"GATE {'pass' if ok else 'FAIL'} {gate.label}: {hit} interrupts; interrupted call returned in "
        f"max {max(returned, default=0) * 1000:.0f} ms ({slow} over 1 s); slowest later call {later * 1000:.0f} ms; "
        f"other threads {sum(others.done)} calls, slowest {others.slowest * 1000:.0f} ms; "
        f"swallowed {sum(gate.swallowed.values())}; failed {sum(failed.values())}; deadlocked in cleanup "
        f"{sum(gate.deadlocks.values())}; fds {start_fds} -> every 1000: {fds} -> closed {end_fds}; "
        f"threads {threading.active_count()}",
        flush=True,
    )
    for title, counts in (
        ("failed", failed),
        ("swallowed", gate.swallowed),
        ("deadlock", gate.deadlocks),
    ):
        for what, n in counts.most_common(4):
            print(f"    {title} {n}x {what}", flush=True)
    return ok


# ---- cancels -----------------------------------------------------------------------------------


async def cancels(scheme: str, rounds: int) -> bool:
    url, process = server(scheme)
    sb = AsyncSandbox(AsyncTransport(AsyncDirect(url, token="t")))

    async def one(kind: str) -> None:
        if kind == "stream":
            async with sb.stream(["x"]) as frames:
                async for _ in frames:
                    pass
        else:
            await sb.exec(["x"], timeout=5)

    gc.collect()
    start_fds = descriptors()
    verdict = ""
    for i in range(rounds):
        tasks = [asyncio.create_task(one(KINDS[n % len(KINDS)])) for n in range(6)]
        await asyncio.sleep(random.uniform(0, 0.012))
        for task in tasks:
            task.cancel()
        _, pending = await asyncio.wait(tasks, timeout=5)
        if pending:
            verdict = f"a cancelled task did not end in 5 s at round {i}"
            break
        if i % 25 == 0 or i == rounds - 1:
            try:
                await asyncio.wait_for(one("exec"), 5)
            except Exception as e:
                verdict = f"a call left alone fails with {type(e).__name__}: {e} at round {i}"
                break
    await sb.aclose()
    gc.collect()
    await asyncio.sleep(0.5)
    end_fds = descriptors()
    process.kill()
    ok = not verdict and end_fds < start_fds + 50
    print(
        f"GATE {'pass' if ok else 'FAIL'} cancel {scheme}: {verdict or f'{rounds} rounds of 6, still serving'}; "
        f"fds {start_fds} -> closed {end_fds}",
        flush=True,
    )
    return ok


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--serve")
    parser.add_argument("--hits", type=int, default=10_000)
    parser.add_argument("--seconds", type=float, default=900)
    parser.add_argument("--rounds", type=int, default=1500)
    parser.add_argument("--only", nargs="*", default=[])
    given = parser.parse_args()
    if given.serve:
        serve(given.serve)
        return
    ok = True
    for name in given.only:
        scheme, kind, threads = name.split(":")
        if kind == "cancel":
            ok = asyncio.run(cancels(scheme, given.rounds)) and ok
            continue
        # A process each: a Gate takes the signal and the hook for itself.
        ok = interrupts(scheme, kind, int(threads), given.hits, given.seconds) and ok
    raise SystemExit(0 if ok else 1)


main()
