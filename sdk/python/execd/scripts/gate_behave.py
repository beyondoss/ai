"""The network behaviour table: what the client does with interrupts, forks, proxies, certificates,
bad framing, silence and lost connections, against scripted servers and a real execd.

``python scripts/gate_behave.py [check ...]``, on Linux. Needs ``CERT``, ``KEY`` (for ``execd.test``,
``localhost`` and 127.0.0.1), ``CA``, ``CADIR`` (the CA under its hash) and, for ``real_execd``,
``EXECD``. ``PHASE=ca-installed`` when the CA is in the system's store. A line is
``B|check|PASS/FAIL|detail``; every check runs in a process of its own.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import gzip
import io
import logging
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import tracemalloc
import warnings
from collections.abc import Callable
from typing import ClassVar

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from gate_fakes import CHUNKED_HEAD, OK, Base, Fake, Proxy, Tap, chunk, resp, rst

from beyond_execd import AsyncSandbox, ExecdError, Sandbox, _api
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.transport import Transport

CHECKS: dict[str, Callable[[], None]] = {}
TOKEN = "sk-SECRETSECRET-0123456789"
FRAME = b'{"stdout":"aGk="}\n'
ENDED = chunk(FRAME) + chunk(b'{"exit_code":0}\n') + b"0\r\n\r\n"


def check(f: Callable[[], None]) -> Callable[[], None]:
    CHECKS[f.__name__] = f
    return f


def out(name: str, ok: bool, detail: str = "") -> None:
    print(f"B|{name}|{'PASS' if ok else 'FAIL'}|{detail}", flush=True)


def ex(e: BaseException) -> str:
    return f"{type(e).__name__}: {str(e)[:110]}"


def outcome(fn: Callable[[], object]) -> str:
    try:
        fn()
    except BaseException as e:
        return ex(e)
    return "ok"


def wait_for(fn: Callable[[], object], limit: float = 3.0) -> bool:
    end = time.monotonic() + limit
    while time.monotonic() < end:
        if fn():
            return True
        time.sleep(0.002)
    return False


def sync(url: str, token: str | None = None) -> Sandbox:
    return Sandbox(Transport(url, token=token))


def shown(error: BaseException) -> str:
    """The error as a crash reporter shows it: with the locals of every frame that is not this
    script's, which hold the token themselves."""
    parts = [str(error), repr(error)]
    seen: BaseException | None = error
    while seen is not None:
        for at, _ in traceback.walk_tb(seen.__traceback__):
            if at.f_code.co_filename != __file__:
                parts.extend(f"{k}={v!r}" for k, v in at.f_locals.items())
        seen = seen.__cause__ or (None if seen.__suppress_context__ else seen.__context__)
    return "\n".join(parts)


def clear_env() -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "REQUEST_METHOD"):
        os.environ.pop(name, None)
        os.environ.pop(name.lower(), None)


def consume(sb: Sandbox) -> list[object]:
    with sb.stream(["x"]) as frames:
        return list(frames)


async def aconsume(sb: AsyncSandbox) -> list[object]:
    async with sb.stream(["x"]) as frames:
        return [f async for f in frames]


def holding(tls: bool, head: bool = True) -> tuple[Fake, Tap]:
    """Sends one frame and then nothing, behind a tap that sees the client's FIN. A request whose
    path ends in ``/again`` is answered."""

    def handler(c: socket.socket, n: int, nth: int, path: str) -> bool:
        if len(fake.log) > 1:
            c.sendall(resp())
            return True
        if head:
            c.sendall(CHUNKED_HEAD + chunk(FRAME))
        fake.eof(c)
        return False

    fake = Fake(handler, tls=tls)
    return fake, Tap(fake.port, "https" if tls else "http")


def sigint(after: float) -> None:
    threading.Timer(after, os.kill, (os.getpid(), signal.SIGINT)).start()


# ---- interrupts and cancellation ----------------------------------------------------------------


@check
def ctrlc_sync() -> None:
    for tls in (False, True):
        for variant in ("with-block", "stream-still-referenced", "one-shot, waiting for the head"):
            _fake, tap = holding(tls, head=not variant.startswith("one-shot"))
            sb = sync(tap.url)
            keep: list[object] = []
            sigint(0.3)
            try:
                if variant.startswith("one-shot"):
                    sb.exec(["x"])
                else:
                    with sb.stream(["x"]) as frames:
                        keep.append(frames)
                        for _ in frames:
                            pass
                said = "no KeyboardInterrupt"
            except KeyboardInterrupt:
                said = "interrupted"
            seen = wait_for(lambda tap=tap: tap.client_gone, 2)
            after = outcome(lambda sb=sb: sb.exec(["x"]))
            out(
                f"ctrlc_sync {'tls' if tls else 'plain'} {variant}",
                said == "interrupted" and seen and after == "ok",
                f"{said}; server saw close: {seen}; next call: {after}",
            )


@check
def cancel_async() -> None:
    async def one(tls: bool, how: str, head: bool) -> None:
        _fake, tap = holding(tls, head=head)
        sb = AsyncSandbox(AsyncTransport(tap.url))

        async def use() -> None:
            if head:
                await aconsume(sb)
            else:
                await sb.exec(["x"])

        if how == "cancel":
            task = asyncio.ensure_future(use())
            await asyncio.sleep(0.3)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        else:
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0.3):
                    await use()
        seen = await asyncio.to_thread(wait_for, lambda: tap.client_gone, 2)
        try:
            await sb.exec(["x"])
            after = "ok"
        except ExecdError as e:
            after = ex(e)
        out(
            f"cancel_async {'tls' if tls else 'plain'} {how}, {'mid-stream' if head else 'waiting for the head'}",
            seen and after == "ok",
            f"server saw close: {seen}; next call: {after}",
        )

    async def handshake() -> None:
        class Mute(Base):
            gone: ClassVar[list[float]] = []

            def serve(self, c: socket.socket, n: int) -> None:
                while c.recv(65536):
                    pass
                self.gone.append(time.monotonic())

        mute = Mute()
        sb = AsyncSandbox(AsyncTransport(f"https://127.0.0.1:{mute.port}/"))
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(0.3):
                await sb.exec(["x"])
        seen = await asyncio.to_thread(wait_for, lambda: mute.gone, 2)
        out("cancel_async during the TLS handshake", seen, f"server saw close: {seen}")

    for tls in (False, True):
        for how in ("cancel", "timeout"):
            for head in (True, False):
                asyncio.run(one(tls, how, head))
    asyncio.run(handshake())


# ---- silence ------------------------------------------------------------------------------------


@check
def silence() -> None:
    def quiet(tls: bool) -> Fake:
        def handler(c: socket.socket, n: int, nth: int, path: str) -> bool:
            c.sendall(CHUNKED_HEAD + chunk(FRAME))
            fake.eof(c)
            return False

        fake = Fake(handler, tls=tls)
        return fake

    op = _api.exec_(_api.ExecRequest(command="x"))
    for tls in (False, True):
        s = "tls" if tls else "plain"
        fake = quiet(tls)

        def read(fake: Fake = fake) -> None:
            with Transport(fake.url).stream(op, silence=1.0) as stream:
                while stream.next_line() is not None:
                    pass

        async def aread(fake: Fake = fake) -> None:
            async with AsyncTransport(fake.url).stream(op, silence=1.0) as stream:
                while await stream.next_line() is not None:
                    pass

        for name, run in (("sync", read), ("async", lambda: asyncio.run(aread()))):
            began = time.monotonic()
            said = outcome(run)
            took = time.monotonic() - began
            out(
                f"silence {name} {s}",
                "nothing arrived" in said and 0.9 < took < 2.5,
                f"{said[:60]} after {took:.2f} s",
            )


# ---- fork ---------------------------------------------------------------------------------------


def fork_child(fn: Callable[[], str]) -> str:
    r, w = os.pipe()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pid = os.fork()
    if pid == 0:
        os.close(r)
        signal.alarm(8)
        try:
            msg = fn()
        except BaseException as e:
            msg = ex(e)
        gc.collect()
        os.write(w, msg.encode())
        os._exit(0)
    os.close(w)
    got = b""
    while d := os.read(r, 4096):
        got += d
    _, status = os.waitpid(pid, 0)
    return got.decode() or f"child died, status {status}"


@check
def fork_sync() -> None:
    for tls in (False, True):
        for mode in ("child calls", "child closes the client"):
            fake = Fake(tls=tls)
            sb = sync(fake.url)
            sb.exec(["x"])

            def child(sb: Sandbox = sb, mode: str = mode) -> str:
                if mode.endswith("client"):
                    sb.close()
                else:
                    sb.exec(["x"])
                return "ok"

            said = fork_child(child)
            child_conns = [e[0] for e in fake.log[1:]]
            time.sleep(0.2)
            parent = outcome(lambda sb=sb: sb.exec(["x"]))
            last = fake.log[-1][0]
            out(
                f"fork_sync {'tls' if tls else 'plain'} {mode}",
                said == "ok" and parent == "ok" and last == 1 and 1 not in child_conns,
                f"child: {said} on {child_conns}; parent: {parent} on connection {last}",
            )


@check
def fork_async() -> None:
    for tls in (False, True):
        fake = Fake(tls=tls)
        sb = AsyncSandbox(AsyncTransport(fake.url))
        loop = asyncio.new_event_loop()
        loop.run_until_complete(sb.exec(["x"]))

        def child(sb: AsyncSandbox = sb) -> str:
            asyncio.events._set_running_loop(None)
            asyncio.run(sb.exec(["x"]))
            return "ok"

        said = fork_child(child)
        child_conns = [e[0] for e in fake.log[1:]]
        parent = outcome(lambda sb=sb, loop=loop: loop.run_until_complete(sb.exec(["x"])))
        last = fake.log[-1][0]
        out(
            f"fork_async {'tls' if tls else 'plain'}",
            said == "ok" and parent == "ok" and last == 1 and 1 not in child_conns,
            f"child: {said} on {child_conns}; parent: {parent} on connection {last}",
        )


# ---- proxies ------------------------------------------------------------------------------------


def slow_stream(tls: bool = False) -> Fake:
    def handler(c: socket.socket, n: int, nth: int, path: str) -> bool:
        c.sendall(CHUNKED_HEAD)
        c.sendall(chunk(FRAME))
        time.sleep(1.0)
        c.sendall(ENDED)
        return True

    return Fake(handler, tls=tls)


@check
def proxy() -> None:
    for tls in (False, True):
        var = "HTTPS_PROXY" if tls else "HTTP_PROXY"
        for name in (var, var.lower(), "ALL_PROXY", "all_proxy"):
            clear_env()
            px = Proxy()
            f = slow_stream(tls)
            url = f"{'https' if tls else 'http'}://execd.test:{f.port}/"
            os.environ[name] = f"http://127.0.0.1:{px.port}"
            try:
                at: list[float] = []
                began = time.monotonic()
                with sync(url).stream(["x"]) as frames:
                    for _ in frames:
                        at.append(time.monotonic() - began)
                got = asyncio.run(aconsume(AsyncSandbox(AsyncTransport(url))))
                out(
                    f"proxy {name}",
                    len(px.log) == 2 and at[0] < 0.6 and at[-1] > 0.9 and len(got) == 3,
                    f"{len(px.log)} through the proxy, {px.log[0].split(chr(13))[0]!r}; chunks at {at[0]:.2f}, {at[-1]:.2f} s",
                )
            except Exception as e:
                out(f"proxy {name}", False, ex(e))
    clear_env()
    px = Proxy()
    f = Fake()
    os.environ["HTTP_PROXY"] = f"http://u:p@127.0.0.1:{px.port}"
    name_url = f"http://execd.test:{f.port}/"
    sync(name_url).exec(["x"])
    out("proxy Basic auth is sent", "Proxy-Authorization: Basic dTpw" in px.log[-1], "")
    ip_url = f"http://127.0.0.1:{f.port}/"

    def went(url: str, no_proxy: str | None) -> str:
        os.environ.pop("NO_PROXY", None)
        if no_proxy is not None:
            os.environ["NO_PROXY"] = no_proxy
        before = len(px.log)
        outcome(lambda: sync(url).exec(["x"]))
        return "proxy" if len(px.log) > before else "direct"

    cases = [
        (ip_url, None, "proxy"),
        (ip_url, "127.0.0.1", "direct"),
        (ip_url, "localhost", "proxy"),
        (ip_url, "127.0.0.0/8", "direct"),
        (name_url, "execd.test", "direct"),
        (name_url, ".test", "direct"),
        (name_url, "test", "direct"),
        (name_url, f"execd.test:{f.port}", "direct"),
        (name_url, "*.test", "direct"),
        (name_url, "*", "direct"),
        (name_url, "other.test", "proxy"),
    ]
    for url, listed, want in cases:
        got = went(url, listed)
        out(f"proxy NO_PROXY={listed!r} for {url.split('/')[2].split(':')[0]}", got == want, got)
    clear_env()
    os.environ["HTTP_PROXY"] = f"http://127.0.0.1:{px.port}"
    os.environ["REQUEST_METHOD"] = "GET"
    before = len(px.log)
    outcome(lambda: sync(ip_url).exec(["x"]))
    out("proxy HTTP_PROXY is ignored under CGI", len(px.log) == before, "")
    clear_env()
    refuse = Fake(
        lambda c, *a: c.sendall(resp(b"no", "407 Proxy Authentication Required")) or False
    )
    os.environ["HTTPS_PROXY"] = f"http://u:hunter2@127.0.0.1:{refuse.port}"
    try:
        sync("https://execd.test:1/").exec(["x"])
        out("proxy CONNECT refused", False, "no error")
    except ExecdError as e:
        shown = "".join(
            traceback.TracebackException.from_exception(e, capture_locals=True).format()
        )
        out("proxy CONNECT refused", e.code == "connect" and "hunter2" not in shown, ex(e))
    for scheme in ("https", "socks5"):
        os.environ["HTTPS_PROXY"] = f"{scheme}://u:hunter2@127.0.0.1:1"
        said = outcome(lambda: sync("https://execd.test:1/").exec(["x"]))
        out(
            f"proxy {scheme}:// is refused, not skipped",
            said.startswith("InvalidRequestError") and "hunter2" not in said,
            said,
        )
    clear_env()
    _fake, tap = holding(False)
    px = Proxy()
    os.environ["HTTP_PROXY"] = f"http://127.0.0.1:{px.port}"
    with sync(f"http://execd.test:{tap.port}/").stream(["x"]) as frames:
        next(frames)
    out("proxy close mid-stream reaches the proxy", wait_for(lambda: px.gone), "")
    clear_env()


# ---- certificates -------------------------------------------------------------------------------


@check
def certs() -> None:
    phase = os.environ.get("PHASE", "ca-not-installed")
    clear_env()
    f = Fake(tls=True)
    version = f"py{sys.version_info.major}.{sys.version_info.minor}"

    def attempt(label: str, want: bool, env: dict[str, str], url: str = "") -> None:
        for name in ("SSL_CERT_FILE", "SSL_CERT_DIR"):
            os.environ.pop(name, None)
        os.environ.update(env)

        async def go() -> None:
            await AsyncSandbox(AsyncTransport(url or f.url)).exec(["x"])

        got = [outcome(lambda: sync(url or f.url).exec(["x"])), outcome(lambda: asyncio.run(go()))]
        good = all((r == "ok") == want and (want or "CERTIFICATE_VERIFY_FAILED" in r) for r in got)
        out(f"certs {version} {phase} {label}", good, f"sync={got[0][:70]} async={got[1][:70]}")

    ca = os.environ["CA"]
    attempt("the system's store", phase == "ca-installed", {})
    attempt("SSL_CERT_FILE", True, {"SSL_CERT_FILE": ca})
    attempt("SSL_CERT_DIR", True, {"SSL_CERT_DIR": os.environ["CADIR"]})
    attempt(
        "a name the certificate does not have",
        False,
        {"SSL_CERT_FILE": ca},
        f"https://127.1:{f.port}/",
    )


# ---- redirects, compression, framing, head limits -----------------------------------------------


@check
def redirects() -> None:
    for code in (
        "301 Moved",
        "302 Found",
        "303 See Other",
        "307 Temporary Redirect",
        "308 Permanent Redirect",
    ):
        f = Fake(
            lambda c, n, nth, path, code=code: c.sendall(resp(b"", code, ("Location: /elsewhere",)))
        )
        said = outcome(lambda f=f: sync(f.url).exec(["x"]))
        out(
            f"redirect {code[:3]} is refused",
            said.startswith("EndpointError") and len(f.log) == 1,
            said,
        )


@check
def compressed() -> None:
    bomb = gzip.compress(b"\0" * 100_000_000)
    f = Fake(lambda c, *a: c.sendall(resp(bomb, headers=("Content-Encoding: gzip",))))
    tracemalloc.start()
    said = outcome(lambda: sync(f.url).exec(["x"]))
    peak = tracemalloc.get_traced_memory()[1] / 1e6
    out(
        "compressed answer is refused and not inflated",
        "compressed" in said and peak < 5,
        f"{said[:80]}; peak {peak:.1f} MB",
    )
    big = Fake(lambda c, *a: c.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 400000000\r\n\r\n"))
    said = outcome(lambda: sync(big.url).exec(["x"]))
    out(
        "an answer over the cap is refused by its length",
        said.startswith("TooLargeError"),
        said[:80],
    )


@check
def framing() -> None:
    body = chunk(OK) + b"0\r\n\r\n"
    cases = {
        "Content-Length + Transfer-Encoding": "Content-Length: 5\r\nTransfer-Encoding: chunked\r\n",
        "two different Content-Length": "Content-Length: 5\r\nContent-Length: 6\r\n",
        "bad Content-Length": "Content-Length: -1\r\n",
        "Transfer-Encoding: gzip, chunked": "Transfer-Encoding: gzip, chunked\r\n",
        "header with a NUL": "X-A: a\x00b\r\nTransfer-Encoding: chunked\r\n",
        "space before the colon": "Transfer-Encoding : chunked\r\n",
        "folded header": "X-A: a\r\n b\r\nTransfer-Encoding: chunked\r\n",
    }
    for label, head in cases.items():
        f = Fake(
            lambda c, n, nth, path, head=head: c.sendall(
                ("HTTP/1.1 200 OK\r\n" + head + "\r\n").encode() + body
            )
        )
        sb = sync(f.url)
        said = [outcome(lambda sb=sb: sb.exec(["x"])), outcome(lambda sb=sb: sb.exec(["x"]))]
        conns = [e[0] for e in f.log]
        out(
            f"framing {label}",
            all(s.startswith("TransportError") for s in said) and conns == [1, 2],
            f"{said[0][:70]}; connections {conns}",
        )


@check
def head_limits() -> None:
    def served(data: bytes, piece: int) -> Fake:
        def handler(c: socket.socket, n: int, nth: int, path: str) -> bool:
            c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for i in range(0, len(data), piece):
                c.sendall(data[i : i + piece])
                time.sleep(0.0005)
            return True

        return Fake(handler)

    def one(label: str, head: bytes, want: bool, piece: int = 1000) -> None:
        f = served(
            b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n" % len(OK) + head + b"\r\n" + OK, piece
        )
        said = outcome(lambda: sync(f.url).exec(["x"]))
        out(f"head {label}", (said == "ok") == want, said[:80])

    one("60 KiB in pieces", b"X-Big: " + b"a" * (60 * 1024) + b"\r\n", True)
    for k in (70, 99, 110, 200):
        one(f"{k} KiB in pieces", b"X-Big: " + b"a" * (k * 1024) + b"\r\n", False)
    one("150 KiB at once", b"X-Big: " + b"a" * (150 * 1024) + b"\r\n", False, 1 << 20)
    one(
        "10000 small headers (~90 KiB)",
        b"".join(b"X%d: 1\r\n" % i for i in range(10000)),
        False,
        4096,
    )
    f = Fake(lambda c, *a: c.sendall(CHUNKED_HEAD + b"1;" + b"a" * 300_000) or time.sleep(1))
    said = outcome(lambda: sync(f.url).exec(["x"]))
    out("head endless chunk-size line, 300 kB", "too long" in said, said[:80])


# ---- is a request ever sent twice? --------------------------------------------------------------


@check
def resend() -> None:
    def close(c: socket.socket) -> bool:
        return False

    def reset(c: socket.socket) -> bool:
        rst(c)
        return False

    def partial(c: socket.socket) -> bool:
        c.sendall(b"HTTP/1.1 200 OK\r\nContent-Le")
        return False

    def r408(c: socket.socket) -> bool:
        c.sendall(resp(b"", "408 Request Timeout", ("Connection: close",)))
        return False

    def r503(c: socket.socket) -> bool:
        c.sendall(resp(b"", "503 Service Unavailable", ("Retry-After: 0",)))
        return True

    def cut(c: socket.socket) -> bool:
        c.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\n{")
        return False

    def scenario(
        label: str,
        second: Callable[[socket.socket], bool],
        who: str,
        tls: bool = False,
        via: bool = False,
    ) -> None:
        hits: list[int] = []
        firsts = 0

        def handler(c: socket.socket, n: int, nth: int, path: str) -> bool:
            nonlocal firsts
            if not firsts:
                firsts = n
                c.sendall(resp())
                return True
            hits.append(n)
            if len(hits) > 1:
                c.sendall(resp())
                return True
            return second(c)

        clear_env()
        f = Fake(handler, tls=tls)
        if via:
            px = Proxy()
            os.environ["HTTP_PROXY"] = f"http://127.0.0.1:{px.port}"
        if who == "sync":
            sb = sync(f.url)
            sb.exec(["first"])
            said = outcome(lambda: sb.exec(["cmd"]))
        else:

            async def go() -> None:
                sb = AsyncSandbox(AsyncTransport(f.url))
                await sb.exec(["first"])
                await sb.exec(["cmd"])

            said = outcome(lambda: asyncio.run(go()))
        time.sleep(0.2)
        clear_env()
        out(
            f"resend {who} {'tls ' if tls else ''}{'proxy ' if via else ''}{label}",
            len(hits) == 1 and said != "ok",
            f"delivered {len(hits)}x on {'the kept' if hits[:1] == [firsts] else 'a new'} connection; {said[:70]}",
        )

    for who in ("sync", "async"):
        for tls in (False, True):
            for label, fn in (
                ("server read it then closed", close),
                ("server read it then RST", reset),
                ("half a head then close", partial),
                ("cut body", cut),
            ):
                scenario(label, fn, who, tls=tls)
        scenario("408 + Connection: close", r408, who)
        scenario("503 Retry-After: 0", r503, who)
        scenario("server read it then closed", close, who, via=True)

    for tls in (False, True):
        f = Fake(lambda c, *a: c.sendall(resp()) or False, tls=tls)
        sb = sync(f.url)
        sb.exec(["x"])
        time.sleep(0.2)
        said = outcome(lambda sb=sb: sb.exec(["x"]))
        out(
            f"resend {'tls ' if tls else ''}closed while idle, before the next request",
            len(f.log) == 2 and said == "ok",
            f"{len(f.log)} of 2 delivered; second: {said[:70]}",
        )

    class Idle(Base):
        """Closes 1 ms after each answer: the close crosses the next request."""

        seen: ClassVar[list[bytes]] = []

        def serve(self, c: socket.socket, n: int) -> None:
            buf = b""
            first = True
            while True:
                c.settimeout(None if first else 0.001)
                try:
                    while b"}" not in buf:
                        d = c.recv(65536)
                        if not d:
                            return
                        buf += d
                except TimeoutError:
                    return
                one, buf = buf.split(b"}", 1)
                self.seen.append(one[one.index(b'["r') + 2 :].split(b'"')[0])
                c.sendall(resp())
                first = False

    f = Idle()
    sb = sync(f.url)
    failures = 0
    for i in range(2000):
        try:
            sb.exec(["x", f"r{i}"])
        except ExecdError:
            failures += 1
    time.sleep(0.3)
    twice = len(f.seen) - len(set(f.seen))
    out(
        "resend race: idle close 1 ms after each answer, 2000 calls",
        twice == 0 and 2000 - len(set(f.seen)) <= failures,
        f"{len(set(f.seen))} delivered, {twice} twice, {failures} visible failures",
    )


# ---- the token ----------------------------------------------------------------------------------


@check
def leaks() -> None:
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    logging.getLogger().addHandler(handler)
    logging.getLogger().setLevel(logging.DEBUG)
    f = Fake()
    px = Proxy()
    sync(f.url, TOKEN).exec(["x"])
    os.environ["HTTP_PROXY"] = f"http://u:{TOKEN}@127.0.0.1:{px.port}"
    sync(f"http://execd.test:{f.port}/", TOKEN).exec(["x"])
    clear_env()
    out(
        "leak DEBUG logs, direct and through a proxy",
        "SECRETSECRET" not in buf.getvalue(),
        f"{len(buf.getvalue())} bytes logged",
    )
    logging.getLogger().removeHandler(handler)
    logging.getLogger().setLevel(logging.WARNING)

    sb = sync(f"{f.url}?k={TOKEN}", TOKEN)
    out("leak repr", "SECRETSECRET" not in repr(sb) + repr(sb._transport), repr(sb))
    silent = Fake(lambda c, *a: time.sleep(1.5) or False)
    garbage = Fake(lambda c, *a: c.sendall(b"nonsense\r\n\r\n") or False)
    denied = Fake(lambda c, *a: c.sendall(resp(b"", "401 Unauthorized")))
    cases: dict[str, Callable[[], object]] = {
        "connect refused": lambda: sync("http://127.0.0.1:1/", TOKEN).exec(["x"]),
        "read timeout": lambda: Transport(silent.url, token=TOKEN).send(
            _api.list_jobs(), deadline=time.monotonic() + 0.3
        ),
        "bad response": lambda: sync(garbage.url, TOKEN).exec(["x"]),
        "401": lambda: sync(denied.url, TOKEN).exec(["x"]),
        "token with a newline": lambda: sync(f.url, TOKEN + "\n").exec(["x"]),
        "token not ASCII": lambda: sync(f.url, TOKEN + "\xe9").exec(["x"]),
        "a URL query, connect refused": lambda: sync(f"http://127.0.0.1:1/?k={TOKEN}").exec(["x"]),
    }
    for label, call in cases.items():
        try:
            call()
            out(f"leak {label}", False, "no error")
        except ExecdError as e:
            out(f"leak {label}", "SECRETSECRET" not in shown(e), ex(e)[:80])
    later = Fake(lambda c, *a: time.sleep(3) or False)
    sigint(0.3)
    try:
        sync(later.url, TOKEN).exec(["x"])
    except KeyboardInterrupt as e:
        out("leak Ctrl-C traceback with locals", "SECRETSECRET" not in shown(e), "")


# ---- a real execd -------------------------------------------------------------------------------


@check
def real_execd() -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    process = subprocess.Popen(
        [os.environ["EXECD"]],
        env={
            **os.environ,
            "EXECD_LISTEN": f"127.0.0.1:{port}",
            "EXECD_ROOT": "/tmp",
            "EXECD_LOG": "off",
        },
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{port}/"

    def running(marker: str) -> bool:
        return (
            subprocess.run(["pgrep", "-f", f"^sleep {marker}$"], capture_output=True).returncode
            == 0
        )

    wait_for(lambda: outcome(lambda: Sandbox.connect(url)) == "ok", 10)
    marker = 0

    def command() -> tuple[str, list[str]]:
        nonlocal marker
        marker += 1
        name = f"{3000 + marker}.{os.getpid()}"
        return name, ["sh", "-c", f"echo hi; exec sleep {name}"]

    def gone(label: str, name: str) -> None:
        out(f"real_execd {label} kills the command", wait_for(lambda: not running(name), 3), "")

    sb = Sandbox.connect(url)
    name, argv = command()
    with sb.stream(argv) as frames:
        next(frames)
        out("real_execd the command runs", wait_for(lambda: running(name)), "")
    gone("close", name)
    name, argv = command()
    with contextlib.suppress(ExecdError), sb.stream(argv, timeout=None) as frames:
        for _ in frames:
            signal.signal(signal.SIGINT, signal.default_int_handler)
            sigint(0.3)
            with contextlib.suppress(KeyboardInterrupt):
                time.sleep(2)
                raise AssertionError("no interrupt")
            break
    gone("Ctrl-C", name)
    name, argv = command()
    with (
        contextlib.suppress(ExecdError),
        sb._transport.stream(
            _api.exec_(_api.ExecRequest(command=argv[0], args=argv[1:], stream=True)), silence=1.0
        ) as stream,
    ):
        while stream.next_line() is not None:
            pass
    gone("the silence limit", name)

    async def cancelled() -> str:
        name, argv = command()
        async with AsyncSandbox.connect(url) as asb:
            task = asyncio.ensure_future(asb.exec(argv))
            await asyncio.to_thread(wait_for, lambda: running(name))
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        return name

    gone("cancel", asyncio.run(cancelled()))
    out("real_execd the next call", outcome(lambda: sb.exec(["true"])) == "ok", "")
    process.kill()


def main() -> None:
    wanted = sys.argv[1:]
    if wanted[:1] == ["--one"]:
        CHECKS[wanted[1]]()
        return
    for name in wanted or CHECKS:
        try:
            got = subprocess.run([sys.executable, __file__, "--one", name], timeout=240)
            if got.returncode:
                out(name, False, f"the check's process ended with {got.returncode}")
        except subprocess.TimeoutExpired:
            out(name, False, "hung")


main()
