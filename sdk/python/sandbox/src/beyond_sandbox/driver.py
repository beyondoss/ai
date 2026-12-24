"""The conformance driver (sdk/conformance/DRIVER.md): JSON lines on stdin, answers on stdout.

    python -m beyond_sandbox.driver            # the sync client, driver name "python"
    python -m beyond_sandbox.driver --async    # the asyncio client, driver name "python-async"

(``BEYOND_SANDBOX_DRIVER=async`` also selects the async client.) Every op is the thinnest mapping
from a request to one public call of :class:`~beyond_sandbox.Sandbox` or its async twin; the error
vocabulary is the ``kind`` of the exception. An op this driver does not implement is ``unsupported``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import hashlib
import inspect
import json
import os
import shutil
import stat as stat_mod
import subprocess
import sys
import tempfile
import traceback
from typing import Any, Callable, cast

from . import AsyncSandbox, Exit, Sandbox, SandboxError, Signal, Stderr, Stdout, TimedOut, _bulk
from ._jobcalls import AsyncJobCalls, JobCalls
from .atransport import AsyncHttpTransport
from .driver_handle import HANDLE_OPS, AsyncHandles, Handles
from .errors import (
    DiskFullError,
    InvalidRequestError,
    IoError,
    JobExistsError,
    JobGoneError,
    JobRunningError,
    KeyConflictError,
    ProtocolError,
    SandboxGoneError,
    SessionEndedError,
    StdinClosedError,
    StdinGapError,
)
from .files import CapsOverride
from .models import JobRead, JobStart, JobStarted, Pty, PtyInfo, Stat
from .transport import HttpTransport

Result = dict[str, Any]


def _calls(sb: Any) -> Any:
    """The job operations under the handle surface (the contract's layer-1 ``job_*`` ops)."""
    if isinstance(sb, AsyncSandbox):
        return AsyncJobCalls(sb.transport)
    return JobCalls(sb.transport)


class _Unsupported(SandboxError):
    """An op this driver does not implement."""

    kind = "unsupported"


# What a scenario's `requires.features` may name (sdk/conformance/DRIVER.md): this client reads the
# raw stream, so it has all of them.
FEATURES = [
    "frames", "unbounded_stream", "exit_signal", "exec_env", "job_streams", "job_stdin",
    "job_signal_op", "job_errors", "job_options", "job_marks", "job_pty",
    "job_signal_op", "job_errors", "job_options", "job_start_key", "job_handle_cursor",
    "job_handle_keep", "job_handle_remove_on_exit", "job_handle_gap", "job_handle_hold",
    "job_handle_notify", "job_handle_times",
]  # fmt: skip

OPS = [
    "hello", "capabilities", "exec", "exec_stream",
    "job_start", "job_start_held", "job_keep", "job_seen", "job_list", "job_read", "job_attach",
    "job_kill", "job_remove", "job_wipe", "job_write", "job_signal", "job_resize",
    *HANDLE_OPS,
    "stat", "read", "write", "write_if_unchanged", "mkdir", "list", "search",
    "upload", "download", "extract",
]  # fmt: skip


# ---- request fields --------------------------------------------------------------------------------


def _str(req: dict[str, Any], key: str) -> str:
    v = req.get(key)
    if not isinstance(v, str):
        raise InvalidRequestError(f"`{key}` must be a string")
    return v


def _opt_str(req: dict[str, Any], key: str) -> str | None:
    v = req.get(key)
    if v is None or isinstance(v, str):
        return v
    raise InvalidRequestError(f"`{key}` must be a string")


def _count(req: dict[str, Any], key: str) -> int | None:
    v = req.get(key)
    if v is None:
        return None
    if isinstance(v, bool) or not isinstance(v, int) or v < 0:
        raise InvalidRequestError(f"`{key}` must be a count")
    return v


def _number(req: dict[str, Any], key: str) -> float | None:
    v = req.get(key)
    if v is None:
        return None
    if (
        isinstance(v, bool)
        or not isinstance(v, (int, float))
        or v < 0
        or v != v
        or v == float("inf")
    ):
        raise InvalidRequestError(f"`{key}` must be a non-negative number")
    return v


def _env(req: dict[str, Any]) -> dict[str, str] | None:
    v = req.get("env")
    if v is None:
        return None
    if not isinstance(v, dict) or not all(isinstance(x, str) for x in v.values()):
        raise InvalidRequestError("`env` must be an object of strings")
    return dict(v)


def _flag(req: dict[str, Any], key: str) -> bool:
    v = req.get(key)
    if v is None:
        return False
    if not isinstance(v, bool):
        raise InvalidRequestError(f"`{key}` must be true or false")
    return v


def _strings(req: dict[str, Any], key: str) -> list[str]:
    v = req.get(key)
    if v is None:
        return []
    if not isinstance(v, list):
        raise InvalidRequestError(f"`{key}` must be a list")
    if not all(isinstance(x, str) for x in v):
        raise InvalidRequestError(f"`{key}` must hold strings")
    return v


def _bytes(req: dict[str, Any], key: str) -> bytes:
    try:
        return base64.b64decode(_str(req, key), validate=True)
    except (binascii.Error, ValueError) as e:
        raise InvalidRequestError(f"`{key}` is not base64: {e}") from None


def _b64(b: bytes) -> str:
    return base64.b64encode(b).decode("ascii")


# ---- ops: each is (call on the sandbox, shape of the answer) ---------------------------------------

Plan = tuple[Callable[[Any], Any], Callable[[Any], Result]]


def _stat_result(st: Stat | None) -> Result:
    if st is None:
        return {"exists": False}
    return {
        "exists": True,
        "kind": st.kind,
        "size": st.size,
        "mtime": st.mtime,
        "writable": st.writable,
    }


def _stream_result(items: list[Any], stdout: bytearray, stderr: bytearray) -> Result:
    out: Result = {"stdout_b64": _b64(bytes(stdout)), "stderr_b64": _b64(bytes(stderr))}
    for frame in items:
        if isinstance(frame, Exit):
            out["exit_code"] = frame.code
        elif isinstance(frame, Signal):
            out["signal"] = frame.signal
        elif isinstance(frame, TimedOut):
            out["timed_out"] = True
    return out


def plan(op: str, req: dict[str, Any]) -> Plan:
    if op == "exec":
        command, args = _str(req, "command"), _strings(req, "args")
        cwd, timeout = _opt_str(req, "cwd"), _count(req, "timeout_ms")
        stdin = _bytes(req, "stdin_b64") if req.get("stdin_b64") is not None else None
        kw: dict[str, Any] = {"cwd": cwd, "stdin": stdin}
        env = _env(req)
        if env:
            kw["env"] = env
        if timeout is not None:
            kw["timeout_ms"] = timeout
        return (
            lambda sb: sb.exec(command, args, **kw),
            lambda r: {
                "exit_code": r.exit_code,
                "stdout_b64": _b64(r.stdout),
                "stderr_b64": _b64(r.stderr),
            },
        )
    if op == "exec_stream":
        command, args = _str(req, "command"), _strings(req, "args")
        cwd, timeout = _opt_str(req, "cwd"), _count(req, "timeout_ms")
        return (lambda sb: _collect_stream(sb, command, args, cwd, timeout), lambda r: r)
    if op in (
        "job_start",
        "job_start_held",
        "job_keep",
        "job_seen",
        "job_list",
        "job_read",
        "job_attach",
        "job_kill",
        "job_remove",
        "job_wipe",
        "job_write",
        "job_signal",
        "job_resize",
    ):
        return _job_plan(op, req)
    if op == "stat":
        path = _str(req, "path")
        return (lambda sb: sb.files.stat(path), _stat_result)
    if op == "read":
        path, offset, limit = _str(req, "path"), _count(req, "offset"), _count(req, "max")
        return (
            lambda sb: sb.files.read(path, offset or 0, limit),
            lambda b: {"data_b64": _b64(b)},
        )
    if op == "write":
        path, data = _str(req, "path"), _bytes(req, "data_b64")
        return (lambda sb: sb.files.write(path, data), lambda _: {})
    if op == "write_if_unchanged":
        path, data = _str(req, "path"), _bytes(req, "data_b64")
        if "expected_mtime" not in req:
            raise InvalidRequestError(
                "`expected_mtime` is required (null means the file must not exist)"
            )
        expected = _number(req, "expected_mtime")
        return (lambda sb: sb.files.write_if_unchanged(path, data, expected), lambda _: {})
    if op == "mkdir":
        path = _str(req, "path")
        return (lambda sb: sb.files.mkdir(path), lambda _: {})
    if op == "list":
        path, hidden, limit = _str(req, "path"), _flag(req, "include_hidden"), _count(req, "limit")
        kws: dict[str, Any] = {"include_hidden": hidden}
        if limit is not None:
            kws["limit"] = limit
        return (
            lambda sb: sb.files.list(path, **kws),
            lambda es: {"entries": [{"name": e.name, "kind": e.kind, "size": e.size} for e in es]},
        )
    if op == "search":
        pattern, root = _str(req, "pattern"), _str(req, "root")
        glob = _opt_str(req, "glob")
        kwq: dict[str, Any] = {
            "literal": _flag(req, "literal"),
            "ignore_case": _flag(req, "ignore_case"),
            "glob": glob,
            "glob_exclude": _flag(req, "glob_exclude"),
            "before": _count(req, "before") or 0,
            "after": _count(req, "after") or 0,
        }
        limit = _count(req, "limit")
        if limit is not None:
            kwq["limit"] = limit
        return (
            lambda sb: sb.files.search(pattern, root, **kwq),
            lambda r: {
                "hits": [
                    {"path": h.path, "line": h.line, "text": h.text, "is_match": h.is_match}
                    for h in r.hits
                ],
                "truncated": r.truncated,
                "note": r.note,
            },
        )
    raise _Unsupported(f"no such op {op!r}")  # unreachable: callers check OPS


def _job_plan(op: str, req: dict[str, Any]) -> Plan:
    scope = _str(req, "scope")
    if op == "job_wipe":
        # Conformance wire: wipe survivors are detail strings (see DRIVER.md / TS driver).
        return (
            lambda sb: _calls(sb).wipe(scope, **_grace(req)),
            lambda ss: {"survivors": [s.detail for s in ss]},
        )
    if op == "job_list":
        return (
            lambda sb: _calls(sb).list(scope),
            lambda js: {
                "jobs": [
                    {
                        "id": j.id, "state": j.state, "code": j.code, "kept": j.kept, "num": j.num,
                        "kind": j.kind, "seen": j.seen, "started": j.started, "ended": j.ended,
                        "label": j.label, "mark": j.mark, "command": j.command,
                        "args": list(j.args), "output_start": j.output_start,
                        "output_end": j.output_end,
                        **({} if j.signal is None else {"signal": j.signal}),
                        **_pty_json(j.pty),
                    }
                    for j in js
                ]
            },
        )  # fmt: skip
    if op == "job_signal":
        ids, name = _strings(req, "jobs"), _str(req, "signal")
        return (lambda sb: _calls(sb).signal(scope, ids, name), lambda sent: {"sent": sent})
    if op in ("job_kill", "job_remove"):
        ids = _strings(req, "jobs")
        if op == "job_remove":
            marks = _marks(req)
            return (
                lambda sb: _calls(sb).remove(scope, ids, marks=marks),
                lambda r: {"running": list(r.running), "mismatch": list(r.mismatch)},
            )
        remove = _flag(req, "remove")
        return (
            lambda sb: _calls(sb).kill(scope, ids, remove=remove, **_grace(req)),
            lambda ss: {"survivors": [{"id": s.id, "detail": s.detail} for s in ss]},
        )
    job = _str(req, "job")
    if op == "job_resize":
        cols, rows = _wire_int(req, "cols"), _wire_int(req, "rows")
        return (
            lambda sb: _calls(sb).resize(scope, job, cols, rows),
            lambda p: {"cols": p.cols, "rows": p.rows},
        )
    if op == "job_write":
        at = _count(req, "at")
        if at is None:
            raise InvalidRequestError("`at` must be a count")
        data, eof = _bytes(req, "data_b64"), _flag(req, "eof")
        return (
            lambda sb: _calls(sb).write_stdin(scope, job, at, data, eof),
            lambda w: {"written": w.written, **({"closed": True} if w.closed else {})},
        )
    if op == "job_keep":
        num, kind, seen = _count(req, "num"), _opt_str(req, "kind"), _count(req, "seen")
        fields = {k: v for k, v in (("num", num), ("kind", kind), ("seen", seen)) if v is not None}
        return (lambda sb: _calls(sb).keep(scope, job, **fields), lambda _: {})
    if op == "job_seen":
        at = _count(req, "offset") or 0
        return (lambda sb: _calls(sb).seen(scope, job, at), lambda _: {})
    if op == "job_start_held":
        command, args = _str(req, "command"), _strings(req, "args")
        cwd, label = _opt_str(req, "cwd"), _opt_str(req, "label") or ""
        env, stdin_open, keep = _env(req), _flag(req, "stdin_open"), _flag(req, "keep")
        beat, pty = _count(req, "heartbeat_seconds"), _pty(req)
        key = _opt_str(req, "idempotency_key")
        return (
            lambda sb: _start_held(
                sb, scope, job, command, args, cwd, label, env, stdin_open, keep, beat, pty, key
            ),
            lambda st: {"pgid": st.pgid, "mark": st.mark, **_echo(pty)},
        )
    if op == "job_start":
        command, args = _str(req, "command"), _strings(req, "args")
        cwd, label = _opt_str(req, "cwd"), _opt_str(req, "label") or ""
        env, stdin_open, pty = _env(req), _flag(req, "stdin_open"), _pty(req)
        key = _opt_str(req, "idempotency_key")
        return (
            lambda sb: _calls(sb).start(
                scope,
                job,
                command,
                args,
                cwd=cwd,
                label=label,
                env=env,
                stdin_open=stdin_open,
                pty=pty,
                idempotency_key=key,
            ),
            # The client refused (`not_offered`) an endpoint that did not echo `pty`, so a start
            # that came back echoed it.
            lambda st: {"pgid": st.pgid, "mark": st.mark, **_echo(pty)},
        )
    offset = _count(req, "offset") or 0
    if op == "job_read":
        limit = _count(req, "max")
        kw: dict[str, Any] = {} if limit is None else {"max": limit}
        gone_as_error = _flag(req, "gone_as_error")
        return (
            lambda sb: _read(sb, scope, job, offset, kw, gone_as_error),
            lambda r: {
                "state": r.state, "code": r.code, "offset": r.offset, "end": r.end,
                "data_b64": _b64(r.data),
                **({} if r.signal is None else {"signal": r.signal}),
                **({"stderr_ranges": [list(p) for p in r.stderr_ranges]} if r.stderr_ranges else {}),
                **_pty_json(r.pty),
            },
        )  # fmt: skip
    return (  # job_attach
        lambda sb: _calls(sb).collect(
            scope,
            job,
            offset,
            mark=_opt_str(req, "mark"),
            output=req.get("output") is not False,
            **_beat(req),
        ),
        # As ``exec_stream`` ends: ``signal`` in place of ``exit_code`` for a death by signal.
        lambda a: {
            **(
                {"attached": {"mark": a.attached.mark, "from": a.attached.from_offset}}
                if a.attached
                else {}
            ),
            **({"exit_code": a.exit_code} if a.signal is None else {"signal": a.signal}),
            "output_b64": _b64(a.output),
            **({"stderr_b64": _b64(a.stderr)} if a.stderr else {}),
            "gap": a.gap,
        },
    )


def _marks(req: dict[str, Any]) -> dict[str, str] | None:
    m = req.get("marks")
    if m is None:
        return None
    if not isinstance(m, dict) or not all(isinstance(v, str) for v in m.values()):
        raise InvalidRequestError("`marks` must be an object of strings")
    return m


def _grace(req: dict[str, Any]) -> dict[str, Any]:
    g = _count(req, "grace_ms")
    return {} if g is None else {"grace_ms": g}


def _beat(req: dict[str, Any]) -> dict[str, Any]:
    """``heartbeat_seconds`` as the client takes it. Not a count: a wrong value (0, 241) is the
    client's ``invalid_request``, so a non-integer is passed through for it to refuse."""
    v = req.get("heartbeat_seconds")
    return {} if v is None else {"heartbeat_seconds": v}


_GONE = JobRead("gone", None, 0, 0, b"")


def _read(
    sb: Any, scope: str, job: str, offset: int, kw: dict[str, Any], gone_as_error: bool
) -> Any:
    """``job_read``: the wire answers ``gone`` for a job that is not there; the client says
    ``JobGoneError``. ``gone_as_error`` asks for the error, as a caller of the client gets it."""

    def absorb(e: BaseException) -> JobRead:
        if isinstance(e, JobGoneError) and not gone_as_error:
            return _GONE
        raise e

    if isinstance(sb, AsyncSandbox):

        async def go() -> JobRead:
            try:
                return cast(JobRead, await _calls(sb).read(scope, job, offset, **kw))
            except JobGoneError as e:
                return absorb(e)

        return go()
    try:
        return _calls(sb).read(scope, job, offset, **kw)
    except JobGoneError as e:
        return absorb(e)


def _pty(req: dict[str, Any]) -> Pty | None:
    """``pty``: ``{cols, rows}`` or nothing. The client checks the range."""
    v = req.get("pty")
    if v is None:
        return None
    if not isinstance(v, dict):
        raise InvalidRequestError("`pty` must be an object")
    cols, rows = v.get("cols"), v.get("rows")
    if (
        not isinstance(cols, int)
        or isinstance(cols, bool)
        or not isinstance(rows, int)
        or isinstance(rows, bool)
    ):
        raise InvalidRequestError("`pty` needs integer `cols` and `rows`")
    return Pty(cols, rows)


def _wire_int(req: dict[str, Any], key: str) -> int:
    v = req.get(key)
    if isinstance(v, bool) or not isinstance(v, int):
        raise InvalidRequestError(f"`{key}` must be an integer")
    return v


def _echo(p: Pty | None) -> dict[str, Any]:
    return {} if p is None else {"pty": {"cols": p.cols, "rows": p.rows}}


def _pty_json(p: PtyInfo | None) -> dict[str, Any]:
    return {} if p is None else {"pty": {"cols": p.cols, "rows": p.rows, "open": p.open}}


def _start_held(
    sb: Any,
    scope: str,
    job: str,
    command: str,
    args: list[str],
    cwd: str | None,
    label: str,
    env: dict[str, str] | None,
    stdin_open: bool,
    keep: bool,
    beat: int | None,
    pty: Pty | None,
    key: str | None,
) -> Any:
    """``job_start_held``: start held, learn the pgid from the first frame, optionally ``keep``, then
    drop the stream: a job nobody kept dies with it (wire ``hold: true``)."""
    kw: dict[str, Any] = {
        "cwd": cwd, "label": label, "env": env, "stdin_open": stdin_open, "heartbeat_seconds": beat,
        "pty": pty, "idempotency_key": key,
    }  # fmt: skip
    if isinstance(sb, AsyncSandbox):

        async def go() -> JobStart:
            stream = _calls(sb).start_held(scope, job, command, args, **kw)
            try:
                async for f in stream:
                    if isinstance(f, JobStarted):
                        if keep:
                            await _calls(sb).keep(scope, job)
                        return JobStart(f.pgid, f.mark)
            finally:
                await stream.aclose()
            raise ProtocolError("the held start ended before `started`")

        return go()
    sync = _calls(sb).start_held(scope, job, command, args, **kw)
    try:
        for f in sync:
            if isinstance(f, JobStarted):
                if keep:
                    _calls(sb).keep(scope, job)
                return JobStart(f.pgid, f.mark)
    finally:
        sync.close()
    raise ProtocolError("the held start ended before `started`")


def _collect_stream(
    sb: Any, command: str, args: list[str], cwd: str | None, timeout: int | None
) -> Any:
    """Sync or async, by what the sandbox is: the one place the driver's two clients differ."""
    if isinstance(sb, AsyncSandbox):
        return _collect_async(sb, command, args, cwd, timeout)
    out, err, final = bytearray(), bytearray(), list[Any]()
    with sb.stream(command, args, cwd=cwd, timeout_ms=timeout) as frames:
        for f in frames:
            _take(f, out, err, final)
    return _stream_result(final, out, err)


async def _collect_async(
    sb: AsyncSandbox, command: str, args: list[str], cwd: str | None, timeout: int | None
) -> Result:
    out, err, final = bytearray(), bytearray(), list[Any]()
    frames = await sb.stream(command, args, cwd=cwd, timeout_ms=timeout)
    try:
        async for f in frames:
            _take(f, out, err, final)
    finally:
        await frames.aclose()
    return _stream_result(final, out, err)


def _take(frame: Any, out: bytearray, err: bytearray, final: list[Any]) -> None:
    if isinstance(frame, Stdout):
        out += frame.data
    elif isinstance(frame, Stderr):
        err += frame.data
    elif isinstance(frame, (Exit, Signal, TimedOut)):
        final.append(frame)


# ---- bulk copy: trees (DRIVER.md, "Trees") ---------------------------------------------------------

_BULK_OPS = ("upload", "download", "extract")


def _os_error(e: OSError, path: object = "") -> SandboxError:
    return _bulk.local_error(path, e)


def _tree(req: dict[str, Any], key: str) -> list[dict[str, Any]]:
    v = req.get(key)
    if v is None:
        return []
    if not isinstance(v, list) or not all(isinstance(e, dict) for e in v):
        raise InvalidRequestError(f"`{key}` must be a list of entries")
    return v


def _materialize(root: str, entries: list[dict[str, Any]], outside: str) -> None:
    """Build the local tree an entry list describes. Directory modes are applied last."""
    dirs: list[tuple[str, int]] = []
    times: list[tuple[str, int]] = []
    for e in entries:
        rel = _str(e, "path")
        path = os.path.join(root, rel)
        # The directories this creates are 0755 whatever the umask.
        missing: list[str] = []
        p = os.path.dirname(path)
        while p != root and not os.path.exists(p):
            missing.append(p)
            p = os.path.dirname(p)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        dirs.extend((m, 0o755) for m in missing)
        raw_mode = e.get("mode")
        try:
            mode = int(raw_mode, 8) if isinstance(raw_mode, str) else 0o644
        except ValueError:
            raise InvalidRequestError(f"bad mode {raw_mode!r}") from None
        kind = e.get("type", "file")
        if kind == "dir":
            os.makedirs(path, exist_ok=True)
            dirs = [d for d in dirs if d[0] != path]
            dirs.append((path, mode if isinstance(raw_mode, str) else 0o755))
        elif kind == "symlink":
            os.symlink(_str(e, "target").replace("${OUTSIDE}", outside), path)
        elif kind == "fifo":
            os.mkfifo(path)
        else:
            with open(path, "wb") as f:
                if isinstance(e.get("pattern_b64"), str):
                    pat = _bytes(e, "pattern_b64")
                    left = _count(e, "size") or 0
                    if not pat:
                        raise InvalidRequestError("`pattern_b64` is empty")
                    step = (1 << 20) - (1 << 20) % len(pat) if len(pat) <= 1 << 20 else len(pat)
                    block = pat * (step // len(pat))
                    while left > 0:
                        n = min(left, len(block))
                        f.write(block[:n])
                        left -= n
                elif isinstance(e.get("data_b64"), str):
                    f.write(_bytes(e, "data_b64"))
            os.chmod(path, mode)
            if (t := _count(e, "mtime")) is not None:
                times.append((path, t))
    for path, t in times:
        os.utime(path, (t, t))
    for path, mode in sorted(dirs, key=lambda d: -d[0].count("/")):
        os.chmod(path, mode)


def _describe(root: str) -> list[dict[str, Any]]:
    """What is under ``root``, sorted by path."""
    out: list[dict[str, Any]] = []

    def walk(d: str) -> None:
        for name in sorted(os.listdir(d)):
            p = os.path.join(d, name)
            rel = os.path.relpath(p, root)
            st = os.lstat(p)
            m = st.st_mode
            if stat_mod.S_ISLNK(m):
                out.append({"path": rel, "type": "symlink", "target": os.readlink(p)})
            elif stat_mod.S_ISDIR(m):
                out.append(
                    {
                        "path": rel,
                        "type": "dir",
                        "mode": f"{m & 0o7777:04o}",
                        "mtime": int(st.st_mtime),
                    }
                )
                # A mode-000 directory is listed, not entered.
                if m & 0o500 == 0o500:
                    walk(p)
            else:
                h = hashlib.sha256()
                with open(p, "rb") as f:
                    while block := f.read(1 << 20):
                        h.update(block)
                out.append(
                    {
                        "path": rel, "type": "file", "mode": f"{m & 0o7777:04o}",
                        "size": st.st_size, "sha256": h.hexdigest(), "mtime": int(st.st_mtime),
                    }
                )  # fmt: skip

    walk(root)
    return out


def _transfer(t: Any, entries: list[dict[str, Any]] | None) -> Result:
    out: Result = {"files": t.files, "dirs": t.dirs, "links": t.links, "bytes": t.bytes}
    out["skipped_links"] = [{"path": s.path, "target": s.target} for s in t.skipped_links]
    out["skipped_link_count"] = t.skipped_link_count
    if entries is not None:
        out["entries"] = entries
    return out


class _Scratch:
    """The sentinel layout of a download-side op: the target is ``<tmp>/local``; ``<tmp>/outside``
    is where a ``${OUTSIDE}`` link points. Anything else that appears, or anything in
    ``outside``, is a write that escaped its target, and fails the op."""

    def __init__(self, req: dict[str, Any]) -> None:
        self.tmp = tempfile.mkdtemp(prefix="bulk-")
        self.local = os.path.join(self.tmp, "local")
        self.outside = os.path.join(self.tmp, "outside")
        os.mkdir(self.local)
        os.mkdir(self.outside)
        try:
            _materialize(self.local, _tree(req, "prefill"), self.outside)
        except OSError as e:
            self.close()
            raise _os_error(e) from None

    def check(self) -> None:
        extra = [n for n in os.listdir(self.tmp) if n not in ("local", "outside")]
        if extra:
            raise IoError(f"the extraction wrote outside its directory: {extra[0]}")
        if os.listdir(self.outside):
            raise IoError("the extraction wrote through a link into `outside`")

    def describe(self) -> list[dict[str, Any]]:
        try:
            return _describe(self.local)
        except OSError as e:
            raise _os_error(e) from None

    def close(self) -> None:
        # Modes may have made directories unreadable; the scratch is ours to open up.
        for dirpath, dirnames, _ in os.walk(self.tmp):
            for d in dirnames:
                with contextlib.suppress(OSError):
                    os.chmod(os.path.join(dirpath, d), 0o700)
        shutil.rmtree(self.tmp, ignore_errors=True)


def _upload_args(
    req: dict[str, Any],
) -> tuple[str, list[dict[str, Any]], list[str] | None, int | None]:
    dest = _str(req, "path")
    if not isinstance(req.get("entries"), list):
        raise InvalidRequestError("`entries` must be a list")
    sources = _strings(req, "sources") if req.get("sources") is not None else None
    return dest, _tree(req, "entries"), sources, _count(req, "chunk_bytes")


def _bulk_sync(op: str, req: dict[str, Any], sb: Any) -> Result:
    if op == "upload":
        dest, entries, names, chunk = _upload_args(req)
        tmp = tempfile.mkdtemp(prefix="bulk-up-")
        try:
            src = os.path.join(tmp, "src")
            os.mkdir(src)
            try:
                _materialize(src, entries, tmp)
            except OSError as e:
                raise _os_error(e) from None
            sources: Any = [os.path.join(src, n) for n in names] if names is not None else src
            return _transfer(sb.upload(sources, dest, chunk_bytes=chunk), None)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    scratch = _Scratch(req)
    try:
        err: BaseException | None = None
        result = None
        try:
            if op == "download":
                result = sb.download(_str(req, "path"), scratch.local)
            else:
                result = _bulk.extract(_bytes(req, "tar_b64"), scratch.local)
        except SandboxError as e:
            err = e
        scratch.check()
        if err is not None:
            raise err
        return _transfer(result, scratch.describe())
    finally:
        scratch.close()


async def _bulk_async(op: str, req: dict[str, Any], sb: Any) -> Result:
    if op == "upload":
        dest, entries, names, chunk = _upload_args(req)
        tmp = tempfile.mkdtemp(prefix="bulk-up-")
        try:
            src = os.path.join(tmp, "src")
            os.mkdir(src)
            try:
                _materialize(src, entries, tmp)
            except OSError as e:
                raise _os_error(e) from None
            sources: Any = [os.path.join(src, n) for n in names] if names is not None else src
            return _transfer(await sb.upload(sources, dest, chunk_bytes=chunk), None)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    scratch = _Scratch(req)
    try:
        err: BaseException | None = None
        result = None
        try:
            if op == "download":
                result = await sb.download(_str(req, "path"), scratch.local)
            else:
                result = _bulk.extract(_bytes(req, "tar_b64"), scratch.local)
        except SandboxError as e:
            err = e
        scratch.check()
        if err is not None:
            raise err
        return _transfer(result, scratch.describe())
    finally:
        scratch.close()


# ---- the loop --------------------------------------------------------------------------------------


def _override() -> CapsOverride | None:
    raw = os.environ.get("CONFORMANCE_CAPS", "").strip()
    if not raw:
        return None
    caps = json.loads(raw)
    out: dict[str, Any] = {}
    for key in ("find_printf", "search_engine"):
        if key in caps and caps[key] is not None:
            out[key] = caps[key]
    return cast(CapsOverride, out)


def _code(e: SandboxError) -> str | None:
    """The job condition of an error, by its class (DRIVER.md, ``job_errors``)."""
    if isinstance(e, JobGoneError):
        return "job_gone"
    if isinstance(e, SandboxGoneError):
        return "sandbox_gone"
    if isinstance(e, SessionEndedError):
        return "session_ended"
    if isinstance(e, JobExistsError):
        return "job_exists"
    if isinstance(e, KeyConflictError):
        return "key_conflict"
    if isinstance(e, DiskFullError):
        return "disk_full"
    if isinstance(e, JobRunningError):
        return "job_running"
    if isinstance(e, StdinClosedError):
        return "stdin_never_opened" if e.reason == "never_opened" else "stdin_closed"
    if isinstance(e, StdinGapError):
        return "stdin_gap"
    return None


def _fail(id_: Any, e: BaseException) -> Result:
    if isinstance(e, SandboxError):
        code = _code(e)
        written = e.written if isinstance(e, (StdinClosedError, StdinGapError)) else None
        return {
            "id": id_,
            "error": {
                "kind": e.kind,
                "detail": e.detail,
                **({} if code is None else {"code": code}),
                **({} if written is None else {"written": written}),
            },
        }
    traceback.print_exception(e, file=sys.stderr)
    return {"id": id_, "error": {"kind": "io", "detail": f"driver bug: {type(e).__name__}: {e}"}}


def _command_failure(code: int | None, stderr: str) -> str:
    detail = stderr.strip()
    return f"the token command exited with {code}" + (f": {detail}" if detail else "")


def _token_from(cmd: str, use_async: bool) -> Callable[[], Any]:
    """A token function over a shell command: its stdout, trimmed (CONFORMANCE_TOKEN_CMD)."""

    def sync() -> str:
        done = subprocess.run(["sh", "-c", cmd], capture_output=True, text=True)
        if done.returncode != 0:
            raise RuntimeError(_command_failure(done.returncode, done.stderr))
        token = done.stdout.strip()
        if not token:
            raise RuntimeError("the token command printed nothing")
        return token

    async def asynchronous() -> str:
        proc = await asyncio.create_subprocess_exec(
            "sh", "-c", cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        out, err = await proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(_command_failure(proc.returncode, err.decode(errors="replace")))
        token = out.decode().strip()
        if not token:
            raise RuntimeError("the token command printed nothing")
        return token

    return asynchronous if use_async else sync


class Driver:
    def __init__(self, use_async: bool) -> None:
        self.use_async = use_async
        self.name = "python-async" if use_async else "python"
        url = os.environ.get("CONFORMANCE_URL", "")
        token: Any = os.environ.get("CONFORMANCE_BEARER") or None
        cmd = os.environ.get("CONFORMANCE_TOKEN_CMD")
        if cmd:
            token = _token_from(cmd, use_async)
        self._url = url
        self._token = token
        self._override = _override()
        # Public Sandbox.connect probes; the driver defers that until an op needs the endpoint
        # so hello/bad-request answers work without a live URL.
        self.sb: Any = None
        self._handles = Handles()
        self._ahandles = AsyncHandles()

    def _ensure_sync(self) -> Any:
        # Construct without probing: plan()/Jobs validate client-side first, so a bad job id
        # stays invalid_request instead of racing a transport error. Public Sandbox.connect still probes.
        if self.sb is None:
            self.sb = Sandbox(HttpTransport(self._url, self._token), override=self._override)
        return self.sb

    async def _ensure_async(self) -> Any:
        if self.sb is None:
            self.sb = AsyncSandbox(
                AsyncHttpTransport(self._url, self._token), override=self._override
            )
        return self.sb

    def parse(self, line: str) -> tuple[Any, str, dict[str, Any]]:
        try:
            req = json.loads(line)
        except ValueError:
            raise InvalidRequestError("the request is not JSON") from None
        if not isinstance(req, dict):
            raise InvalidRequestError("the request is not an object")
        op = req.get("op")
        return req.get("id"), op if isinstance(op, str) else "", req

    def meta(self, op: str) -> Any:
        if op == "hello":
            return {"driver": self.name, "protocol": 1, "ops": OPS, "features": FEATURES}
        return self._ensure_sync().capabilities()

    @staticmethod
    def caps_result(c: Any) -> Result:
        return {
            "search_engine": c.search_engine,
            "find_printf": c.find_printf,
            "read_window": c.read_window,
        }

    def handle(self, line: str) -> Result:
        id_: Any = None
        try:
            id_, op, req = self.parse(line)
            if op not in OPS:
                raise _Unsupported(f"no such op {op!r}")
            if op == "hello":
                return {"id": id_, "ok": self.meta(op)}
            if op == "capabilities":
                sb = self._ensure_sync()
                return {"id": id_, "ok": self.caps_result(sb.capabilities())}
            if op in _BULK_OPS:
                return {"id": id_, "ok": _bulk_sync(op, req, self._ensure_sync())}
            if op in HANDLE_OPS:
                return {"id": id_, "ok": self._handles.run(op, req, self._ensure_sync())}
            # Validate the request before connecting so a bad payload is never a transport error.
            call, shape = plan(op, req)
            return {"id": id_, "ok": shape(call(self._ensure_sync()))}
        except Exception as e:
            return _fail(id_, e)

    async def ahandle(self, line: str) -> Result:
        id_: Any = None
        try:
            id_, op, req = self.parse(line)
            if op not in OPS:
                raise _Unsupported(f"no such op {op!r}")
            if op == "hello":
                return {"id": id_, "ok": self.meta(op)}
            if op == "capabilities":
                sb = await self._ensure_async()
                return {"id": id_, "ok": self.caps_result(await sb.capabilities())}
            if op in _BULK_OPS:
                sb = await self._ensure_async()
                return {"id": id_, "ok": await _bulk_async(op, req, sb)}
            if op in HANDLE_OPS:
                sb = await self._ensure_async()
                return {"id": id_, "ok": await self._ahandles.run(op, req, sb)}
            call, shape = plan(op, req)
            sb = await self._ensure_async()
            result = call(sb)
            if inspect.isawaitable(result):
                result = await result
            return {"id": id_, "ok": shape(result)}
        except Exception as e:
            return _fail(id_, e)


def _emit(answer: Result) -> None:
    sys.stdout.write(json.dumps(answer, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    use_async = "--async" in args or os.environ.get("BEYOND_SANDBOX_DRIVER") == "async"
    driver = Driver(use_async)
    if use_async:
        asyncio.run(_serve_async(driver))
    else:
        for line in sys.stdin:
            if line.strip():
                _emit(driver.handle(line))
    return 0


async def _serve_async(driver: Driver) -> None:
    # One request at a time and nothing else to run, so a blocking read of stdin is fine.
    while line := sys.stdin.readline():
        if line.strip():
            _emit(await driver.ahandle(line))
    if driver.sb is not None:
        await driver.sb.aclose()


if __name__ == "__main__":
    raise SystemExit(main())
