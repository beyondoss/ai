"""The job client's kernel (``crates/job-client``, proven in Verus), loaded as a native library.

The library is ``crates/job-client-ffi`` built as a ``cdylib``: the same function the Rust SDK links and
the TypeScript SDK runs as WASM, behind one integer ABI (``crates/job-client-ffi/src/codec.rs``). This
file is its codec: bytes in, bytes out. It decides nothing. ``_async/follow.py`` does the I/O the
kernel's actions name.

A wheel carries the library in ``_native/``; a source checkout builds it with ``mise run build:py-kernel``.
A library that is missing, or whose ABI is not the one this codec speaks, is an ``ImportError`` at first
use: there is no fallback to a Python implementation of the decisions.
"""

from __future__ import annotations

import ctypes
import random
import secrets
import struct
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Union

import msgspec

from . import _api
from .errors import UNREADABLE, ProtocolError
from .models import JobEnd, JobExited, JobKilled, JobLost

#: The ABI ``codec.rs`` lays out. A change to a layout there bumps ``ABI_VERSION`` in ``abi.rs``.
ABI_VERSION = 10
#: Room for any one call's input or answer: a state (96 B) and an event (45 B at most), or a cursor.
_BUF = 1024
_STATE = 96
#: A ``Deliver`` action, the one every frame of output gets.
_DELIVER = struct.Struct("<QQQ")
#: Answer buffers between calls. One is popped for each call, so no two calls share one, on other
#: threads or in a signal handler.
_spare: list[ctypes.Array[ctypes.c_char]] = []

#: The one vocabulary of typed failures: the kernel's ``Fault``, in its declared order.
FAULTS = (
    "job_gone",
    "job_exists",
    "disk_full",
    "no_pty",
    "deadline",
    "not_offered",
    "protocol",
    "auth",
    "transport",
    "sandbox_gone",
    "session_ended",
)

#: Whose word an answer is, as the kernel reads it (``job_client::step::Authority``), in its declared order.
AUTHORITIES = ("none", "sandbox_gone", "session_ended")

#: The longest one field of ``authority``'s input: four of them and the status fit one call's buffer.
MAX_FIELD = 240

#: The kernel's ``WFault`` for a stdin write, in its declared order.
WRITE_FAULTS = (
    "job_gone",
    "no_stdin",
    "closed",
    "hung_up",
    "gap",
    "too_large",
    "invalid",
    "auth",
    "protocol",
    "sandbox_gone",
    "session_ended",
    "cancelled",
    "stale",
    "not_offered",
)
_WSTATE = 40

_LIB_NAMES = {
    "linux": "libjob_client_ffi.so",
    "darwin": "libjob_client_ffi.dylib",
    "win32": "job_client_ffi.dll",
}


# ---- what the kernel is told ------------------------------------------------------------------------


def _optional(n: int | None) -> bytes:
    return b"\0" if n is None else b"\1" + struct.pack("<Q", n)


def _mark(hex_: str) -> bytes:
    raw = hex_.encode("ascii", "replace")
    if len(raw) > 32:
        raise ProtocolError("a job mark is at most 32 characters")
    return bytes([len(raw)]) + raw.ljust(32, b"\0")


class Frame:
    """What a stream line said, as the kernel's bytes. The payload stays in the shell."""

    @staticmethod
    def attached(mark: str, from_: int) -> bytes:
        return b"\0" + _mark(mark) + struct.pack("<Q", from_)

    @staticmethod
    def started(mark: str, *, stdin: bool, pty: bool = False, key: bool = False) -> bytes:
        return b"\1" + _mark(mark) + bytes([stdin, pty, key])

    @staticmethod
    def output(length: int) -> bytes:
        return b"\2" + struct.pack("<Q", length)

    @staticmethod
    def gap(n: int) -> bytes:
        return b"\3" + struct.pack("<Q", n)

    HEARTBEAT = b"\4"

    @staticmethod
    def exit(code: int, signal: int) -> bytes:
        return b"\5" + struct.pack("<ii", code, signal)

    BAD = b"\6"

    @staticmethod
    def shell_exit(code: int) -> bytes:
        return b"\7" + struct.pack("<i", code)


class Event:
    """What the shell observed, as the kernel's bytes."""

    GO = b"\0"

    @staticmethod
    def answered(status: int, retry_after_s: int, authority: str = "none") -> bytes:
        """The request was answered. ``authority`` is whose word it is (:meth:`Kernel.authority`)."""
        return b"\x08" + struct.pack("<HIB", status, retry_after_s, AUTHORITIES.index(authority))

    @staticmethod
    def succeeded() -> bytes:
        """A request with no status of its own (a ``Call``) that the endpoint answered with success."""
        return Event.answered(200, 0)

    @staticmethod
    def frame(frame: bytes) -> bytes:
        return b"\2" + frame

    BROKE = b"\3"
    TICK = b"\4"
    EXIT_TAKEN = b"\5"
    CLOSE = b"\6"
    DEADLINE = b"\7"
    #: The request never reached a server: refused, unreachable, or the name did not resolve.
    UNREACHED = b"\x09"

    @staticmethod
    def resize(cols: int, rows: int) -> bytes:
        """The consumer set the terminal's size."""
        return b"\x0a" + struct.pack("<HH", cols, rows)


class WriteEvent:
    """What a stdin write's shell observed, as the kernel's bytes."""

    GO = b"\0"
    BROKE = b"\2"
    TICK = b"\3"
    CLOSE = b"\4"

    @staticmethod
    def answered(
        status: int,
        retry_after_s: int,
        *,
        closed: bool = False,
        written: int | None = None,
        fence: int | None = None,
        error: str = "",
    ) -> bytes:
        """An answer.

        ``error`` is the ``error`` text of a refusal's JSON body (empty when it has none): the
        kernel reads it. Kept within the buffer: the longest text the endpoint writes is far
        shorter.

        Returns:
            The event, encoded for the kernel.
        """
        head = struct.pack("<BHIBB", 1, status, retry_after_s, 0, closed)
        return head + _optional(written) + _optional(fence) + error.encode("utf-8")[:64]


@dataclass(frozen=True, slots=True)
class WriteSend:
    """Send the write's data from stream position ``at`` to its end, naming ``fence``."""

    at: int
    fence: int | None


@dataclass(frozen=True, slots=True)
class WriteTake:
    """Take the stream: ask for its next fence and its position."""


@dataclass(frozen=True, slots=True)
class WriteSleep:
    until_ms: int


@dataclass(frozen=True, slots=True)
class WriteDone:
    written: int
    closed: bool


@dataclass(frozen=True, slots=True)
class WriteFail:
    fault: str
    status: int
    held: int | None


WriteAction = Union[WriteSend, WriteTake, WriteSleep, WriteDone, WriteFail]


@dataclass(frozen=True, slots=True)
class Policy:
    watch: bool = False
    remove_on_exit: bool = False
    #: A start that needs the job's stdin opened: an echo that says it was not is refused.
    stdin_open: bool = False
    #: A start on a terminal: an echo that says none was opened is refused.
    pty_open: bool = False
    #: A start that sent a key: an echo that does not say it was kept is refused.
    key_sent: bool = False
    #: A start of a kept job (``hold: false``): a refused echo stops the job.
    kept: bool = False
    #: The heartbeat the request chose, whole seconds; 0 for the default.
    beat_s: int = 0
    #: The job is on a terminal (an attach; a start says it with ``pty_open``).
    term: bool = False
    #: The size the handle holds: the start's, or the latest it set; 0 and 0 when it holds none.
    cols: int = 0
    rows: int = 0


# ---- what the kernel says ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Start:
    key: int
    silence_ms: int


@dataclass(frozen=True, slots=True)
class OpenAttach:
    offset: int
    mark: str
    silence_ms: int


@dataclass(frozen=True, slots=True)
class CloseStream:
    pass


@dataclass(frozen=True, slots=True)
class Kill:
    """A kept start whose echo was refused: nothing else can name the job, so stop it."""


@dataclass(frozen=True, slots=True)
class Started:
    mark: str
    stdin: bool
    pty: bool


@dataclass(frozen=True, slots=True)
class Attached:
    mark: str
    from_offset: int


@dataclass(frozen=True, slots=True)
class ShellExit:
    code: int


@dataclass(frozen=True, slots=True)
class Reconnecting:
    attempts: int
    since_ms: int


@dataclass(frozen=True, slots=True)
class Deliver:
    at: int
    len: int
    dropped: int


@dataclass(frozen=True, slots=True)
class DeliverExit:
    code: int
    signal: int
    dropped: int
    #: A signal killed the shell: the end is ``signal``, not an exit with ``code``.
    killed: bool


@dataclass(frozen=True, slots=True)
class Sleep:
    until_ms: int


@dataclass(frozen=True, slots=True)
class Remove:
    mark: str


@dataclass(frozen=True, slots=True)
class Fail:
    fault: str
    status: int
    offset: int


@dataclass(frozen=True, slots=True)
class Resize:
    """Set the terminal's size to this (the wire's ``resize``)."""

    cols: int
    rows: int


@dataclass(frozen=True, slots=True)
class Finish:
    pass


@dataclass(frozen=True, slots=True)
class Detached:
    pass


Action = Union[
    Start,
    OpenAttach,
    CloseStream,
    Kill,
    Started,
    Attached,
    ShellExit,
    Reconnecting,
    Deliver,
    DeliverExit,
    Sleep,
    Remove,
    Fail,
    Resize,
    Finish,
    Detached,
]


@dataclass(frozen=True, slots=True)
class Class:
    """What an HTTP answer to one op means: ``"ok"``, ``"retry"`` or ``"terminal"`` (with its fault)."""

    kind: str
    fault: str = ""


# ---- the library ------------------------------------------------------------------------------------


class _Rd:
    __slots__ = ("a", "o")

    def __init__(self, a: bytes) -> None:
        self.a, self.o = a, 0

    def u8(self) -> int:
        self.o += 1
        return self.a[self.o - 1]

    def take(self, fmt: str) -> int:
        (v,) = struct.unpack_from(fmt, self.a, self.o)
        self.o += struct.calcsize(fmt)
        return int(v)

    def take_bytes(self, n: int) -> bytes:
        self.o += n
        return self.a[self.o - n : self.o]

    def mark(self) -> str:
        n = self.u8()
        raw = self.a[self.o : self.o + 32]
        self.o += 32
        return raw[:n].decode("ascii", "replace")


def _action(r: _Rd) -> Action:
    tag = r.u8()
    if tag == 3:
        dropped, length, at = _DELIVER.unpack_from(r.a, r.o)
        r.o += _DELIVER.size
        return Deliver(dropped, length, at)
    if tag == 0:
        return Start(r.take("<Q"), r.take("<Q"))
    if tag == 1:
        return OpenAttach(r.take("<Q"), r.mark(), r.take("<Q"))
    if tag == 2:
        return CloseStream()
    if tag == 4:
        return DeliverExit(r.take("<i"), r.take("<i"), r.take("<Q"), bool(r.u8()))
    if tag == 5:
        return Sleep(r.take("<Q"))
    if tag == 6:
        return Remove(r.mark())
    if tag == 7:
        i = r.u8()
        if i >= len(FAULTS):
            raise ProtocolError("kernel: unknown fault")
        return Fail(FAULTS[i], r.take("<H"), r.take("<Q"))
    if tag == 8:
        return Finish()
    if tag == 9:
        return Detached()
    if tag == 10:
        return Reconnecting(r.take("<I"), r.take("<Q"))
    if tag == 11:
        return Started(r.mark(), bool(r.u8()), bool(r.u8()))
    if tag == 12:
        return Attached(r.mark(), r.take("<Q"))
    if tag == 13:
        return ShellExit(r.take("<i"))
    if tag == 14:
        return Kill()
    if tag == 15:
        return Resize(r.take("<H"), r.take("<H"))
    raise ProtocolError(f"kernel: unknown action {tag}")


class Kernel:
    """One loaded library. Calls keep nothing between them: a state is a value the caller holds."""

    def __init__(self, path: str) -> None:
        lib = ctypes.CDLL(path)
        lib.jc_abi_version.restype = ctypes.c_uint32
        lib.jc_abi_version.argtypes = []
        if lib.jc_abi_version() != ABI_VERSION:
            raise ImportError(
                f"the job kernel at {path} speaks ABI {lib.jc_abi_version()}, not {ABI_VERSION}"
            )
        for name in (
            "jc_state_for_start",
            "jc_state_for_attach",
            "jc_state_for_cursor",
            "jc_step",
            "jc_write_state",
            "jc_write_step",
            "jc_classify",
            "jc_authority",
            "jc_silence_ms",
            "jc_cursor_of",
            "jc_decode_cursor",
        ):
            fn = getattr(lib, name)
            fn.restype = ctypes.c_int32
            fn.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t]
        self._lib = lib

    def _call(self, name: str, data: bytes) -> bytes:
        if len(data) > _BUF:
            # The answer buffer is this size; an input this long is no record the kernel makes.
            raise ProtocolError(
                f"kernel: an input of {len(data)} bytes is past the {_BUF} it takes"
            )
        try:
            out = _spare.pop()
        except IndexError:
            out = ctypes.create_string_buffer(_BUF)
        n = getattr(self._lib, name)(data, len(data), out, _BUF)
        if n < 0:
            raise ProtocolError(f"kernel: refused its input ({n})")
        said = ctypes.string_at(out, n)
        _spare.append(out)
        return said

    def state_for_start(self, key: int, p: Policy) -> bytes:
        return self._call(
            "jc_state_for_start",
            struct.pack(
                "<QBBIBBBBHH",
                key,
                p.watch,
                p.remove_on_exit,
                p.beat_s,
                p.stdin_open,
                p.pty_open,
                p.key_sent,
                p.kept,
                p.cols,
                p.rows,
            ),
        )

    def state_for_attach(self, mark: str, offset: int, p: Policy) -> bytes:
        return self._call(
            "jc_state_for_attach",
            _mark(mark)
            + struct.pack(
                "<QBBIBHH", offset, p.watch, p.remove_on_exit, p.beat_s, p.term, p.cols, p.rows
            ),
        )

    def state_for_cursor(self, cursor: str, p: Policy) -> bytes:
        head = struct.pack("<BBIBHH", p.watch, p.remove_on_exit, p.beat_s, p.term, p.cols, p.rows)
        return self._call("jc_state_for_cursor", head + cursor.encode("utf-8"))

    def step(
        self, state: bytes, event: bytes, now_ms: int, draw: int
    ) -> tuple[bytes, list[Action]]:
        r = _Rd(self._call("jc_step", state + event + struct.pack("<QI", now_ms, draw)))
        next_state = r.a[:_STATE]
        r.o = _STATE
        return next_state, [_action(r) for _ in range(r.u8())]

    def write_state(self, at: int | None, length: int, *, take: bool, fence: int | None) -> bytes:
        """A stdin write of ``length`` bytes, not yet sent.

        Args:
            at: Its stream position; ``None``: where the take says the stream stands.
            length: How many bytes.
            take: The stream is taken first.
            fence: What the handle's last take was given.

        Returns:
            The write's state.
        """
        write = _optional(at) + struct.pack("<QB", length, take) + _optional(fence)
        return self._call("jc_write_state", write)

    def write_step(
        self, state: bytes, event: bytes, now_ms: int, draw: int
    ) -> tuple[bytes, list[WriteAction]]:
        r = _Rd(self._call("jc_write_step", state + struct.pack("<QI", now_ms, draw) + event))
        next_state = r.a[:_WSTATE]
        r.o = _WSTATE
        actions: list[WriteAction] = []
        for _ in range(r.u8()):
            tag = r.u8()
            if tag == 0:
                at, named, fence = r.take("<Q"), r.u8(), r.take("<Q")
                actions.append(WriteSend(at, fence if named else None))
            elif tag == 1:
                actions.append(WriteSleep(r.take("<Q")))
            elif tag == 2:
                actions.append(WriteDone(r.take("<Q"), bool(r.u8())))
            elif tag == 3:
                fault = WRITE_FAULTS[r.u8()]
                status = r.take("<H")
                has = r.u8()
                held = r.take("<Q")
                actions.append(WriteFail(fault, status, held if has else None))
            elif tag == 4:
                actions.append(WriteTake())
            else:
                raise ProtocolError(f"kernel: unknown write action {tag}")
        return next_state, actions

    def classify(self, op: str, status: int) -> Class:
        r = _Rd(
            self._call(
                "jc_classify",
                struct.pack("<BH", ("start", "attach", "remove", "other").index(op), status),
            )
        )
        tag = r.u8()
        if tag == 0:
            return Class("ok")
        if tag == 1:
            return Class("retry")
        return Class("terminal", FAULTS[r.u8()])

    def authority(
        self,
        status: int,
        message: str,
        code: int | None,
        code_text: str,
        sandbox_id: str,
        ours: str,
    ) -> str:
        """Say whose word a refusal is.

        The backend's own answer that the sandbox is gone (``"sandbox_gone"``), Beyond's front
        saying the session has ended (``"session_ended"``), or neither (``"none"``). The kernel's
        ``authority``, proven; this only encodes the parsed fields. A field longer than the call's
        buffer holds is none of the answers the kernel recognises, so the answer is not
        authoritative: it fails closed.

        Returns:
            ``"sandbox_gone"``, ``"session_ended"`` or ``"none"``.
        """
        fields = [f.encode("utf-8") for f in (message, code_text, sandbox_id, ours)]
        if any(len(f) > MAX_FIELD for f in fields):
            return "none"
        data = struct.pack("<H", status)
        data += b"\0" if code is None else b"\1" + struct.pack("<Q", code)
        for f in fields:
            data += struct.pack("<H", len(f)) + f
        return AUTHORITIES[self._call("jc_authority", data)[0]]

    def silence_ms(self, beat_s: int) -> int:
        return _Rd(self._call("jc_silence_ms", struct.pack("<I", beat_s))).take("<Q")

    def cursor_of(self, state: bytes, scope: str, job: str) -> str:
        data = state + bytes([len(scope)]) + (scope + job).encode("ascii")
        return self._call("jc_cursor_of", data).decode("ascii")

    def decode_cursor(self, cursor: str) -> tuple[str, str, str, int]:
        """The (scope, id, mark, offset) a cursor names, read by the kernel; anything else is refused."""
        r = _Rd(self._call("jc_decode_cursor", cursor.encode("utf-8")))
        out = [r.take_bytes(r.u8()).decode("ascii") for _ in range(3)]
        return out[0], out[1], out[2], r.take("<Q")


_loaded: Kernel | None = None


def library_path() -> Path:
    """Where this package keeps the native library."""
    return (
        Path(__file__).resolve().parent
        / "_native"
        / _LIB_NAMES.get(sys.platform, "libjob_client_ffi.so")
    )


def load(path: str | None = None) -> Kernel:
    """The kernel, loaded once per process from ``path`` (the package's own library when omitted)."""
    global _loaded
    if path is not None:
        return Kernel(path)
    if _loaded is None:
        lib = library_path()
        if not lib.is_file():
            raise ImportError(
                f"the job kernel is missing ({lib}): install a wheel for this platform, or build it "
                "from a source checkout with `mise run build:py-kernel`"
            )
        _loaded = Kernel(str(lib))
    return _loaded


# ---- the shell's clock and entropy (inputs, never decisions) ----------------------------------------


def now_ms() -> int:
    """The shell's clock, in the milliseconds the kernel's times are on."""
    return time.monotonic_ns() // 1_000_000


def wait_s(until_ms: int, deadline_ms: int | None = None) -> float:
    """Seconds from now to a time the kernel named, or to the caller's deadline if that comes first."""
    end = until_ms if deadline_ms is None else min(until_ms, deadline_ms)
    return max(end - now_ms(), 0) / 1000


class Limit:
    """The caller's timeout, on the shell's clock.

    The kernel's `Deadline` event is what ends a handle; this only says when the shell sends it.
    """

    __slots__ = ("ends_ms",)

    def __init__(self, timeout_s: float | None) -> None:
        self.ends_ms = None if timeout_s is None else now_ms() + round(timeout_s * 1000)

    def passed(self) -> bool:
        return self.ends_ms is not None and now_ms() >= self.ends_ms

    @property
    def at(self) -> float | None:
        """The end in ``time.monotonic()`` seconds, as the transport takes it."""
        return None if self.ends_ms is None else self.ends_ms / 1000

    def server_wait_ms(self) -> int:
        """How long the sandbox may wait on a stdin write.

        A little less than is left, so that its answer, which says how much was taken, arrives
        before this side stops listening.

        Returns:
            The time in milliseconds.
        """
        if self.ends_ms is None:
            return STDIN_WAIT_MS
        left = max(self.ends_ms - now_ms(), 0)
        return max(1, min(STDIN_WAIT_MS, left - min(left // 4, 500)))


#: The longest the sandbox waits on one stdin request.
STDIN_WAIT_MS = 30_000
#: The most one stdin write carries (the kernel's ``WRITE_MAX``), for messages: the kernel refuses.
WRITE_MAX = 128 * 1024
#: Between SIGTERM and SIGKILL, unless the caller says otherwise.
KILL_GRACE_MS = 300


def seconds(ms: int) -> float:
    return ms / 1000


# ---- what the sandbox said, as the kernel's bytes ----------------------------------------------


def instant(epoch: int) -> datetime:
    """The wire's epoch seconds as a time. One past what ``datetime`` holds is a ``ProtocolError``."""
    try:
        return datetime.fromtimestamp(epoch, tz=UTC)
    except (OverflowError, ValueError, OSError):
        raise ProtocolError("the sandbox sent a time that is none") from None


def end_of(code: int, signal: int | None, ended: int | None, *, oom_killed: bool | None) -> JobEnd:
    """How a job ended, from the wire's status. execd's status for an end nobody saw is -1."""
    when = instant(ended) if ended else None
    if signal is not None:
        return JobKilled(signal, when, oom_killed)
    return JobLost(when, oom_killed) if code < 0 else JobExited(code, when, oom_killed)


def authority_of(k: Kernel, status: int, body: bytes, ours: str) -> str:
    """Whose word a refusal is.

    A body that is not a JSON object, or a field of another type, is a field that is not there.

    Returns:
        ``"sandbox_gone"``, ``"session_ended"`` or ``"none"``.
    """
    try:
        said = msgspec.json.decode(body, type=dict[str, object])
    except UNREADABLE:
        said = {}
    message, code, sandbox = said.get("message"), said.get("code"), said.get("sandboxId")
    return k.authority(
        status,
        message if isinstance(message, str) else "",
        code if isinstance(code, int) and not isinstance(code, bool) and code >= 0 else None,
        code if isinstance(code, str) else "",
        sandbox if isinstance(sandbox, str) else "",
        ours,
    )


@dataclass(slots=True)
class Line:
    """One line of a job stream: the frame the kernel is told of, and what the shell keeps of it."""

    frame: bytes
    #: An output frame's bytes: they stay here, and the kernel is told only their length.
    data: bytes | None = None
    stderr: bool = False
    #: A started frame's process group, job name and run of that name.
    pid: int = 0
    name: str | None = None
    run: int | None = None
    #: A final frame's end time, in epoch seconds.
    ended: int | None = None
    #: A final frame's ``oom_killed``.
    oom_killed: bool | None = None
    #: Why the frame is bad.
    note: str = ""


def bad_line(note: str) -> Line:
    return Line(Frame.BAD, note=note[:400])


def read_line(line: bytes, decode: Callable[[bytes], _api.Frame], sent_key: str) -> Line:
    """``line`` for the facts the kernel decides on.

    Never raises. Which member counts when a line has several is the wire's: an error, the first
    frames, output, a gap, the shell's exit, the end.

    Returns:
        The frame and what was read from it.
    """
    if not line.strip():
        return Line(Frame.HEARTBEAT)
    try:
        return _read_frame(decode(line), sent_key)
    except (*UNREADABLE, struct.error, ProtocolError) as e:
        return bad_line(f"a line that is not a job frame: {e}")


def _read_frame(said: _api.Frame, sent_key: str) -> Line:
    if said.error is not None:
        return bad_line(said.error)
    if said.attached is not None:
        return Line(Frame.attached(said.attached.mark, said.attached.from_))
    if said.started is not None:
        echoed = bool(sent_key) and said.key == sent_key
        frame = Frame.started(
            said.mark or "", stdin=said.stdin is True, pty=said.pty is not None, key=echoed
        )
        return Line(frame, pid=said.started, name=said.name, run=said.run)
    data = said.stdout if said.stdout is not None else said.stderr
    if data is not None:
        return Line(Frame.output(len(data)), data=data, stderr=said.stdout is None)
    if said.gap is not None:
        return Line(Frame.gap(said.gap))
    if said.shell_exit is not None:
        return Line(Frame.shell_exit(said.shell_exit))
    if said.exit_code is not None:
        return Line(Frame.exit(said.exit_code, 0), ended=said.ended, oom_killed=said.oom_killed)
    if said.signal is not None:
        return Line(Frame.exit(0, said.signal), ended=said.ended, oom_killed=said.oom_killed)
    if said.timed_out:
        return bad_line("the sandbox timed the job out")
    return Line(Frame.HEARTBEAT)


def elapsed_ms(since_ms: int) -> int:
    """Milliseconds since a time the kernel named."""
    return max(now_ms() - since_ms, 0)


def draw() -> int:
    """A uniform 32-bit value: the jitter of a backoff."""
    return random.getrandbits(32)


def key() -> int:
    """A fresh idempotency key's handle."""
    return secrets.randbits(64)
