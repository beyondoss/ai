"""Commands that end with their request: ``exec``, ``shell`` and ``stream``."""

from __future__ import annotations

import binascii
import math
import time
from collections.abc import AsyncGenerator, Mapping
from dataclasses import dataclass
from typing import Final

import msgspec

from .. import _api
from .._args import Duration, command, seconds
from .._compat import for_async as compat
from ..errors import InvalidRequestError, ProtocolError, TooLargeError, TransportError
from ..models import (
    ExecResult,
    Exit,
    Frame,
    Killed,
    Process,
    ShellExit,
    Stderr,
    Stdout,
    TimedOut,
)
from .reading import AsyncReading
from .transport import LARGE, AsyncStream, AsyncTransport

#: The most output ``exec`` returns, both streams together.
MAX_OUTPUT: Final = 16 * 1024 * 1024
#: The answer that carries it: base64 and the JSON around it.
_MAX_BODY: Final = (MAX_OUTPUT + 2) // 3 * 4 + 4096
#: The client waits this long past the command's limit, so the sandbox's own verdict arrives.
_GRACE: Final = 30.0


@dataclass(frozen=True, slots=True)
class _Call:
    """A command made into a request. (Its ``repr`` shows no body, so no environment.)"""

    op: _api.Operation[_api.ExecResult, _api.Frame]
    argv: tuple[str, ...]
    timeout: float | None
    has_env: bool

    def deadline(self) -> float | None:
        return None if self.timeout is None else time.monotonic() + self.timeout + _GRACE


def _base64(data: bytes) -> str:
    return binascii.b2a_base64(data, newline=False).decode("ascii")


def _operation(
    argv: tuple[str, ...],
    cwd: str | None,
    env: Mapping[str, str] | None,
    stdin: bytes | str | None,
    timeout: float | None,
    stream: bool,
) -> _api.Operation[_api.ExecResult, _api.Frame]:
    try:
        return _api.exec_(
            _api.ExecRequest(
                command=argv[0],
                args=list(argv[1:]),
                cwd=cwd,
                env=dict(env) if env else None,
                stdin=None
                if stdin is None
                else _base64(stdin.encode() if isinstance(stdin, str) else stdin),
                timeout_ms=None if timeout is None else math.ceil(timeout * 1000),
                stream=True if stream else None,
            )
        )
    except (UnicodeError, msgspec.MsgspecError):
        # The exception holds the text that failed, which may be a secret.
        raise InvalidRequestError("the command holds text that is not UTF-8") from None
    finally:
        env = stdin = None


async def _call(
    argv: list[str] | tuple[str, ...],
    cwd: str | None,
    env: Mapping[str, str] | None,
    stdin: bytes | str | None,
    timeout: Duration | None,
) -> _Call:
    try:
        words = command(argv)
        limit = seconds(timeout, "timeout")
        has_env = bool(env)
        if stdin is not None and len(stdin) > LARGE:
            op = await compat.run_in_thread(_operation, words, cwd, env, stdin, limit, False)
        else:
            op = _operation(words, cwd, env, stdin, limit, False)
        return _Call(op, words, limit, has_env)
    finally:
        env = stdin = None


def _processes(
    listed: list[_api.ExecResultBackgroundItem] | list[_api.FrameBackgroundItem] | None,
) -> tuple[Process, ...]:
    return tuple(Process(p.pid, p.argv0) for p in listed or ())


def _bytes(encoded: str) -> bytes:
    try:
        return binascii.a2b_base64(encoded, strict_mode=True)
    except ValueError as e:
        raise ProtocolError("the output is not base64") from e


def _events(frame: _api.Frame) -> list[Frame]:
    """What one line of the stream says, in order; none for a heartbeat."""
    events: list[Frame] = []
    if frame.stdout is not None:
        events.append(Stdout(_bytes(frame.stdout)))
    if frame.stderr is not None:
        events.append(Stderr(_bytes(frame.stderr)))
    if frame.shell_exit is not None:
        events.append(ShellExit(frame.shell_exit))
    if frame.error is not None:
        raise TransportError(
            f"the sandbox failed mid-command: {frame.error} (the command may have been killed)"
        )
    if frame.exit_code is not None:
        events.append(Exit(frame.exit_code, _processes(frame.background)))
    elif frame.signal is not None:
        events.append(Killed(frame.signal, _processes(frame.background)))
    elif frame.timed_out:
        events.append(TimedOut())
    return events


async def _frames(stream: AsyncStream[_api.Frame]) -> AsyncGenerator[Frame]:
    while (line := await stream.next_frame()) is not None:
        events = _events(line)
        final = bool(events) and isinstance(events[-1], (Exit, Killed, TimedOut))
        if final:
            # The body ends here: read to it, so that the connection is kept.
            while await stream.read() is not None:
                pass
        while events:
            yield events.pop(0)
        if final:
            return
    raise TransportError(
        "the stream ended before the command's final frame (the command may have been killed)"
    )


@compat.contextmanager
async def _streaming(transport: AsyncTransport, call: _Call) -> AsyncGenerator[AsyncReading[Frame]]:
    deadline = call.deadline()
    if call.has_env:
        await transport.prove(deadline)
    async with transport.stream(call.op, deadline=deadline) as stream:
        if stream.content_type != "application/x-ndjson":
            raise ProtocolError(f"{transport.label} answered a stream with something else")
        frames = AsyncReading(_frames(stream))
        try:
            yield frames
        finally:
            await frames.aclose()


class AsyncExecMethods:
    """``exec``, ``shell`` and ``stream`` of a sandbox."""

    _transport: AsyncTransport

    async def exec(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: bytes | str | None = None,
        timeout: Duration | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Run a program and wait for it. ``argv`` is the program and its arguments: no shell reads
        them (``shell`` does).

        A command that fails is a result, not an exception, unless ``check`` is set. ``timeout``
        kills it in the sandbox; the result then has ``timed_out``. No more than 16 MiB of output
        is returned: more is ``TooLargeError``, after the command ran."""
        try:
            call = await _call(argv, cwd, env, stdin, timeout)
        finally:
            env = stdin = None
        return await self._run(call, check)

    async def shell(
        self,
        script: str,
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: bytes | str | None = None,
        timeout: Duration | None = None,
        check: bool = False,
    ) -> ExecResult:
        """``exec`` of ``sh -c script``: pipes, ``&&`` and globs work."""
        try:
            call = await _call(("sh", "-c", script), cwd, env, stdin, timeout)
        finally:
            env = stdin = None
        return await self._run(call, check)

    async def _run(self, call: _Call, check: bool) -> ExecResult:
        deadline = call.deadline()
        if call.has_env:
            await self._transport.prove(deadline)
        answer = await self._transport.send(call.op, deadline=deadline, cap=_MAX_BODY)
        if len(answer.stdout) + len(answer.stderr) > MAX_OUTPUT:
            raise TooLargeError("the command ran, and its output is over 16 MiB")
        result = ExecResult(
            argv=call.argv,
            exit_code=answer.exit_code,
            stdout=answer.stdout,
            stderr=answer.stderr,
            timed_out=bool(answer.timed_out),
            background=_processes(answer.background),
        )
        return result.check() if check else result

    def stream(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: Duration | None = None,
    ) -> compat.AbstractAsyncContextManager[AsyncReading[Frame]]:
        """Run a program and read what it writes as it writes it. Leaving the block kills it.

        The last frame is ``Exit``, ``Killed`` or ``TimedOut``; a stream that ends without one is
        a ``TransportError``."""
        try:
            words = command(argv)
            limit = seconds(timeout, "timeout")
            op = _operation(words, cwd, env, None, limit, True)
            call = _Call(op, words, limit, bool(env))
        finally:
            env = None
        return _streaming(self._transport, call)
