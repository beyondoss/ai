"""One request line in, one answer line out. Every op is the thinnest mapping from a request to one
public call of :class:`~beyond_execd.Sandbox` or its async twin; the error vocabulary is the
``kind`` of the exception. An op this driver does not implement is ``unsupported``."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import traceback
from collections.abc import Awaitable, Callable

import msgspec

from beyond_execd import (
    AsyncSandbox,
    AuthError,
    BusyError,
    ConflictError,
    ConnectError,
    DiskFullError,
    EndedBeforeOutputError,
    EndpointError,
    ExecdError,
    InvalidRequestError,
    JobExistsError,
    JobGoneError,
    JobRunningError,
    KeyConflictError,
    NotOfferedError,
    OutputLostError,
    PermissionDeniedError,
    ProtocolError,
    RemoteFileNotFoundError,
    RemoteIOError,
    RemoteIsADirectoryError,
    RemoteNotADirectoryError,
    RequestTimeoutError,
    Sandbox,
    SandboxGoneError,
    SessionEndedError,
    StdinClosedError,
    StdinGapError,
    StdinTimeoutError,
    TooLargeError,
    TransportError,
    WaitTimeoutError,
)
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._errors_old import SandboxError
from beyond_execd._models_old import Capabilities
from beyond_execd._sync.transport import Transport
from beyond_execd.atransport import AsyncHttpTransport
from beyond_execd.files import CapsOverride
from beyond_execd.sandbox import AsyncSandbox as OldAsyncSandbox
from beyond_execd.sandbox import Sandbox as OldSandbox
from beyond_execd.transport import HttpTransport

from . import bulk_ops, exec_ops, file_ops, job_ops
from .answers import Answer
from .client import AsyncClient, Plan, SyncClient
from .handle_ops import HANDLE_OPS, AsyncHandles, Handles
from .requests import Envelope, decode

# What a scenario's `requires.features` may name (sdk/conformance/DRIVER.md): this client reads the
# raw stream, so it has all of them.
FEATURES = [
    "frames", "unbounded_stream", "exit_signal", "exec_env", "job_streams", "job_stdin",
    "job_signal_op", "job_errors", "job_options", "job_marks", "job_pty", "job_start_key",
    "job_handle_cursor", "job_handle_keep", "job_handle_remove_on_exit", "job_handle_gap",
    "job_handle_hold", "job_handle_notify", "job_handle_times",
]  # fmt: skip

PLANS: dict[str, Callable[[bytes], Plan]] = {
    "exec": exec_ops.exec_,
    "exec_stream": exec_ops.exec_stream,
    "job_start": job_ops.start,
    "job_start_held": job_ops.start_held,
    "job_keep": job_ops.keep,
    "job_seen": job_ops.seen,
    "job_list": job_ops.list_,
    "job_read": job_ops.read,
    "job_attach": job_ops.attach,
    "job_kill": job_ops.kill,
    "job_remove": job_ops.remove,
    "job_wipe": job_ops.wipe,
    "job_write": job_ops.write,
    "job_signal": job_ops.signal,
    "job_resize": job_ops.resize,
    "stat": file_ops.stat,
    "read": file_ops.read,
    "write": file_ops.write,
    "write_if_unchanged": file_ops.write_if_unchanged,
    "mkdir": file_ops.mkdir,
    "list": file_ops.list_,
    "search": file_ops.search,
    "upload": bulk_ops.upload,
    "download": bulk_ops.download,
    "extract": bulk_ops.extract,
}

OPS = ["hello", "capabilities", *HANDLE_OPS, *PLANS]


class Unsupported(SandboxError):
    """An op this driver does not implement."""

    kind = "unsupported"


def _code(e: ExecdError) -> str | None:
    """The job condition of an error, by its class (DRIVER.md, ``job_errors``)."""
    if isinstance(e, StdinClosedError):
        return "stdin_never_opened" if e.code == "no_stdin" else "stdin_closed"
    return next((code for cls, code in _CODES if isinstance(e, cls)), None)


_CODES: tuple[tuple[type[ExecdError], str], ...] = (
    (JobGoneError, "job_gone"),
    (SandboxGoneError, "sandbox_gone"),
    (SessionEndedError, "session_ended"),
    (JobExistsError, "job_exists"),
    (KeyConflictError, "key_conflict"),
    (DiskFullError, "disk_full"),
    (JobRunningError, "job_running"),
    (StdinGapError, "stdin_gap"),
    (OutputLostError, "output_lost"),
)


#: The scenarios' word for each error of the new surface, the narrower class first.
_KINDS: tuple[tuple[type[ExecdError], str], ...] = (
    (JobGoneError, "not_found"),
    (SandboxGoneError, "not_found"),
    (SessionEndedError, "not_found"),
    (DiskFullError, "io"),
    (OutputLostError, "output_lost"),
    (WaitTimeoutError, "timeout"),
    (StdinTimeoutError, "timeout"),
    (EndedBeforeOutputError, "conflict"),
    (ConflictError, "conflict"),
    (ConnectError, "transport"),
    (TransportError, "transport"),
    (RequestTimeoutError, "timeout"),
    (AuthError, "auth"),
    (TooLargeError, "too_large"),
    (ProtocolError, "protocol"),
    (NotOfferedError, "not_offered"),
    (InvalidRequestError, "invalid_request"),
    (RemoteFileNotFoundError, "not_found"),
    (RemoteIsADirectoryError, "is_directory"),
    (RemoteNotADirectoryError, "not_a_directory"),
    (PermissionDeniedError, "permission_denied"),
    (RemoteIOError, "io"),
    (BusyError, "endpoint"),
    (EndpointError, "endpoint"),
)


def _failure(e: Exception) -> Answer:
    if isinstance(e, ExecdError):
        kind = next((k for cls, k in _KINDS if isinstance(e, cls)), "endpoint")
        code = _code(e)
        written = e.written if isinstance(e, (StdinClosedError, StdinGapError)) else None
        return {
            "kind": kind,
            "detail": e.message,
            **({} if code is None else {"code": code}),
            **({} if written is None else {"written": written}),
        }
    if isinstance(e, SandboxError):
        return {"kind": e.kind, "detail": e.detail}
    traceback.print_exception(e, file=sys.stderr)
    return {"kind": "io", "detail": f"driver bug: {type(e).__name__}: {e}"}


def _line(id_: msgspec.Raw, key: str, value: Answer) -> bytes:
    return msgspec.json.encode({"id": id_, key: value})


def _capabilities(c: Capabilities) -> Answer:
    return {
        "search_engine": c.search_engine,
        "find_printf": c.find_printf,
        "read_window": c.read_window,
    }


def _override() -> CapsOverride | None:
    raw = os.environ.get("CONFORMANCE_CAPS", "").strip()
    return msgspec.json.decode(raw, type=CapsOverride) if raw else None


def _token_of(code: int | None, out: str, err: str) -> str:
    """A token command's stdout, trimmed (``CONFORMANCE_TOKEN_CMD``)."""
    if code != 0:
        said = err.strip()
        raise RuntimeError(f"the token command exited with {code}" + (f": {said}" if said else ""))
    token = out.strip()
    if not token:
        raise RuntimeError("the token command printed nothing")
    return token


def _token(cmd: str) -> Callable[[], str]:
    def token() -> str:
        done = subprocess.run(["sh", "-c", cmd], capture_output=True, text=True)
        return _token_of(done.returncode, done.stdout, done.stderr)

    return token


def _async_token(cmd: str) -> Callable[[], Awaitable[str]]:
    async def token() -> str:
        proc = await asyncio.create_subprocess_exec(
            "sh", "-c", cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        out, err = await proc.communicate()
        return _token_of(proc.returncode, out.decode(), err.decode(errors="replace"))

    return token


class _Shared:
    """One token for the driver's two clients, so the scenarios count one client's mints. A client's
    first request takes the other's token; a later call is its renewal."""

    def __init__(self, source: Callable[[], str]) -> None:
        self._source = source
        self.last: str | None = None

    def one_client(self) -> Callable[[], str]:
        asked = False

        def token() -> str:
            nonlocal asked
            if asked or self.last is None:
                self.last = self._source()
            asked = True
            return self.last

        return token


class _AsyncShared:
    def __init__(self, source: Callable[[], Awaitable[str]]) -> None:
        self._source = source
        self.last: str | None = None

    def one_client(self) -> Callable[[], Awaitable[str]]:
        asked = False

        async def token() -> str:
            nonlocal asked
            if asked or self.last is None:
                self.last = await self._source()
            asked = True
            return self.last

        return token


class Driver:
    def __init__(self, use_async: bool) -> None:
        self.name = "python-async" if use_async else "python"
        self._url = os.environ.get("CONFORMANCE_URL", "")
        self._bearer = os.environ.get("CONFORMANCE_BEARER") or None
        self._token_cmd = os.environ.get("CONFORMANCE_TOKEN_CMD")
        self._override = _override()
        self._client: SyncClient | None = None
        self._aclient: AsyncClient | None = None
        self._handles = Handles()
        self._ahandles = AsyncHandles()

    # Construct without probing: a request is decoded and the client validates it before anything
    # is sent, so a bad job id stays invalid_request instead of racing a transport error. Public
    # Sandbox.connect still probes.
    def _sync(self) -> SyncClient:
        if self._client is None:
            token: str | Callable[[], str] | None = self._bearer
            new_token = token
            if self._token_cmd:
                shared = _Shared(_token(self._token_cmd))
                token, new_token = shared.one_client(), shared.one_client()
            transport = HttpTransport(self._url, token)
            sb = OldSandbox(transport, override=self._override)
            own = Transport(self._url, token=new_token)
            self._client = SyncClient(Sandbox(own), own, sb)
        return self._client

    def _async(self) -> AsyncClient:
        if self._aclient is None:
            token: str | Callable[[], Awaitable[str]] | None = self._bearer
            new_token = token
            if self._token_cmd:
                shared = _AsyncShared(_async_token(self._token_cmd))
                token, new_token = shared.one_client(), shared.one_client()
            transport = AsyncHttpTransport(self._url, token)
            sb = OldAsyncSandbox(transport, override=self._override)
            own = AsyncTransport(self._url, token=new_token)
            self._aclient = AsyncClient(AsyncSandbox(own), own, sb)
        return self._aclient

    async def aclose(self) -> None:
        if self._aclient is not None:
            await self._aclient.sb.aclose()
            await self._aclient.new.aclose()

    def _hello(self) -> Answer:
        return {"driver": self.name, "protocol": 1, "ops": OPS, "features": FEATURES}

    @staticmethod
    def _op(envelope: Envelope) -> str:
        op = envelope.op
        if not isinstance(op, str) or op not in OPS:
            raise Unsupported(f"no such op {op!r}")
        return op

    def handle(self, line: str) -> bytes:
        id_ = msgspec.Raw(b"null")
        try:
            raw = line.encode()
            envelope = decode(raw, Envelope)
            id_ = envelope.id
            op = self._op(envelope)
            if op == "hello":
                answer = self._hello()
            elif op == "capabilities":
                answer = _capabilities(self._sync().sb.capabilities())
            elif op in HANDLE_OPS:
                answer = self._handles.run(op, raw, self._sync().new)
            else:
                # Decoded before connecting, so a bad payload is never a transport error.
                plan = PLANS[op](raw)
                answer = plan.run(self._sync())
            return _line(id_, "ok", answer)
        except Exception as e:
            return _line(id_, "error", _failure(e))

    async def ahandle(self, line: str) -> bytes:
        id_ = msgspec.Raw(b"null")
        try:
            raw = line.encode()
            envelope = decode(raw, Envelope)
            id_ = envelope.id
            op = self._op(envelope)
            if op == "hello":
                answer = self._hello()
            elif op == "capabilities":
                answer = _capabilities(await self._async().sb.capabilities())
            elif op in HANDLE_OPS:
                answer = await self._ahandles.run(op, raw, self._async().new)
            else:
                plan = PLANS[op](raw)
                answer = await plan.arun(self._async())
            return _line(id_, "ok", answer)
        except Exception as e:
            return _line(id_, "error", _failure(e))
