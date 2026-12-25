"""Plain data returned by the transport and the helpers."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, Union

Kind = Literal["file", "dir", "other"]


@dataclass(frozen=True, slots=True)
class ExecResult:
    """The result of a one-shot exec: the command's output as **bytes**. A non-zero ``exit_code`` is a
    normal result (``128 + N`` for a signal, ``124`` for a deadline, ``127`` for a command that could
    not be started)."""

    exit_code: int
    stdout: bytes
    stderr: bytes

    # The one place the client reads output as text: helpers parse ``stdout_text`` / ``stderr_text``.
    @property
    def stdout_text(self) -> str:
        return self.stdout.decode("utf-8", "replace")

    @property
    def stderr_text(self) -> str:
        return self.stderr.decode("utf-8", "replace")


# ---- stream frames -----------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Stdout:
    data: bytes


@dataclass(frozen=True, slots=True)
class Stderr:
    data: bytes


@dataclass(frozen=True, slots=True)
class ShellExit:
    """The command exited but its process group runs on. Not final."""

    code: int


@dataclass(frozen=True, slots=True)
class Exit:
    """Final: the command exited with ``code``."""

    code: int


@dataclass(frozen=True, slots=True)
class Signal:
    """Final: the command was killed by signal ``signal``."""

    signal: int


@dataclass(frozen=True, slots=True)
class TimedOut:
    """Final: the endpoint killed the command at its ``timeout_ms``."""


Frame = Union[Stdout, Stderr, ShellExit, Exit, Signal, TimedOut]
FINAL = (Exit, Signal, TimedOut)


# ---- files -------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Stat:
    kind: Kind
    size: int
    mtime: float  # epoch seconds, with the fraction stat reports (nanoseconds on GNU and busybox)
    writable: bool


@dataclass(frozen=True, slots=True)
class Entry:
    name: str
    kind: Kind
    size: int


@dataclass(frozen=True, slots=True)
class Hit:
    path: str
    line: int
    text: str
    is_match: bool


@dataclass(frozen=True, slots=True)
class SearchResult:
    hits: list[Hit]
    truncated: bool
    note: str | None


@dataclass(frozen=True, slots=True)
class Capabilities:
    """What the environment probe found. ``search_engine`` is ``rg``, ``grep`` or ``busybox-grep``."""

    find_printf: bool
    search_engine: str
    read_window: bool
    rg: bool = False
    grep_null: bool = False


# ---- jobs --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Pty:
    """A terminal's size: ``cols`` and ``rows`` are integers from 1 to 1024."""

    cols: int
    rows: int


@dataclass(frozen=True, slots=True)
class Notify:
    """Where the sandbox reports a kept job's state changes (wire ``notify``): ``url`` is an absolute ``https`` URL
    (``http`` only to ``localhost``, ``127.0.0.0/8`` or ``[::1]``), at most 2048 bytes, with no userinfo and no
    fragment; ``token`` is the bearer the sandbox sends there, 1 to 512 bytes of ``token68``. The sandbox checks the
    grammar and refuses a ``keep`` whose ``notify`` fails it (:class:`~beyond_execd.InvalidRequestError`, the rule
    named and never the token). A callback is a hint: a receiver learns what happened the way a reattach does, with
    ``list``. The token is sent once; it never appears in a ``repr``, a log line or an error."""

    url: str
    token: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class PtyInfo:
    """A terminal job's size and whether its terminal is still held (``open`` is False once its
    keeper is gone). ``list`` and ``read`` carry it for terminal jobs only."""

    cols: int
    rows: int
    open: bool


@dataclass(frozen=True, slots=True)
class JobInfoWire:
    id: str
    state: str  # running | exited | ended | lost | gone
    code: int | None  # 128 + N when signal N killed the shell
    kept: bool
    num: int | None
    kind: str | None
    seen: int
    started: int
    ended: int
    label: str
    mark: str  # names this incarnation of the id
    command: str
    args: tuple[str, ...]
    output_start: int  # the offset of the oldest byte of output the sandbox holds
    output_end: int  # the offset of the next byte of output
    signal: int | None = None  # the signal that killed the shell; None for a shell that exited
    pty: PtyInfo | None = None  # a terminal job only
    name: str | None = None  # a named job's name, and which run of it
    run: int | None = None


@dataclass(frozen=True, slots=True)
class JobRead:
    state: str
    code: int | None
    offset: int  # where ``data`` starts (later than asked when old output was dropped)
    end: int  # the end of the job's output so far
    data: bytes
    signal: int | None = None  # the signal that killed the shell; None for a shell that exited
    #: Absolute ``(from, len)`` offsets of the bytes of ``data`` that came from stderr (the rest is
    #: stdout); empty when the window holds none.
    stderr_ranges: tuple[tuple[int, int], ...] = ()
    pty: PtyInfo | None = None  # a terminal job only; its output is one stream (no stderr_ranges)


@dataclass(frozen=True, slots=True)
class Survivor:
    id: str | None
    detail: str


@dataclass(frozen=True, slots=True)
class JobOutput:
    """Output of a job, in order. ``stderr`` is the pipe it came from; ``at`` is the offset of ``data``'s
    first byte, as the client kernel counted it."""

    data: bytes
    stderr: bool = False
    at: int = 0


@dataclass(frozen=True, slots=True)
class JobGap:
    """``bytes`` of output are gone (past the cap) before they could be read."""

    bytes: int


@dataclass(frozen=True, slots=True)
class JobShellExit:
    code: int


@dataclass(frozen=True, slots=True)
class JobStarted:
    pgid: int
    stdin: bool = False  # the job was started with its stdin open (the echo of ``stdin_open``)
    mark: str = ""  # names this incarnation of the id; empty only from an endpoint that predates it
    pty: Pty | None = None  # the terminal's size (the echo of ``pty``); None: no terminal
    name: str | None = None  # the job's name (the echo of ``name``)
    run: int | None = None  # which run of the name


@dataclass(frozen=True, slots=True)
class JobStart:
    """What ``start`` answers: the job's process group and the mark of this incarnation of its id."""

    pgid: int
    mark: str
    name: str | None = None
    run: int | None = None


@dataclass(frozen=True, slots=True)
class JobAttached:
    """First frame of an attach: the incarnation it is following and the offset it starts at."""

    mark: str
    from_offset: int


@dataclass(frozen=True, slots=True)
class JobRemoved:
    """What ``remove`` skipped: ``running`` jobs (their group is not empty) and ``mismatch`` jobs (their
    mark is not the one named). An id with no job is in neither."""

    running: tuple[str, ...]
    mismatch: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class StdinWritten:
    """What a ``write`` left: bytes of the stdin stream applied in all, and whether it is closed."""

    written: int
    closed: bool = False


@dataclass(frozen=True, slots=True)
class JobEndFrame:
    """Final frame of a job stream: the job's status (``code`` is the exit code, or 128 + signal
    when a signal killed the shell, in which case ``signal`` is that signal)."""

    code: int
    signal: int | None = None
    #: When the job ended (epoch seconds), as the frame says it; None from an endpoint that does not say.
    ended: int | None = None

    @classmethod
    def of(cls, code: int, signal: int, killed: bool, ended: int | None = None) -> JobEndFrame:
        """The end the kernel delivered: an exit with ``code``, or (``killed``) ``signal`` killed the shell."""
        return cls(128 + signal, signal, ended) if killed else cls(code, None, ended)


@dataclass(frozen=True, slots=True)
class Reconnecting:
    """The handle cannot reach the endpoint and keeps trying: ``attempts`` failed opens in a row, the
    first ``since_ms`` milliseconds ago. A status, never an end."""

    attempts: int
    since_ms: int


JobEvent = Union[JobOutput, JobGap, JobShellExit, JobStarted, JobAttached]
JobFrame = Union[JobOutput, JobGap, JobShellExit, JobStarted, JobAttached, JobEndFrame]


@dataclass(slots=True)
class Attached:
    """What following a job to its end collected."""

    exit_code: int  # the shell's status: 128 + ``signal`` when a signal killed it
    output: bytes = b""
    stderr: bytes = b""  # the part of ``output`` that came from stderr frames
    gap: int = 0
    shell_exit: int | None = field(default=None)
    signal: int | None = None  # the signal that killed the shell; None for a shell that exited
    attached: JobAttached | None = None  # the stream's first frame


@dataclass(frozen=True, slots=True)
class SkippedLink:
    """A link a download did not make: its target is absolute or leads out of the folder."""

    path: str  #: where it would have been, relative to the folder
    target: str  #: what it points at, as the archive says it


@dataclass(frozen=True, slots=True)
class Transfer:
    """What a bulk copy moved: members that are regular files, directories (not the root), links,
    and the bytes of file content.

    A download also says which links it left out: ``skipped_links`` lists the first 1,000 and
    ``skipped_link_count`` counts them all. ``links`` does not count them."""

    files: int = 0
    dirs: int = 0
    links: int = 0
    bytes: int = 0
    skipped_links: tuple[SkippedLink, ...] = ()
    skipped_link_count: int = 0


# ---- the job handle ---------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JobExited:
    """The shell exited by itself. ``status`` is the wire's: the exit code."""

    exit_code: int
    status: int
    #: When the job ended: the time ``info`` reports, from the end's own frame; None from an endpoint that does
    #: not say.
    ended_at: datetime | None = None
    signal: None = None
    type: Literal["exited"] = "exited"


@dataclass(frozen=True, slots=True)
class JobKilled:
    """A signal killed the shell. ``signal`` is the Linux name, ``"SIGKILL"``, never a host number; ``status`` is
    128 + its number."""

    signal: str
    status: int
    ended_at: datetime | None = None
    exit_code: None = None
    type: Literal["killed"] = "killed"


@dataclass(frozen=True, slots=True)
class JobLost:
    """The sandbox no longer knows how the job ended (it restarted, or lost the job's keeper)."""

    ended_at: datetime | None = None
    exit_code: None = None
    signal: None = None
    status: None = None
    type: Literal["lost"] = "lost"


#: How a job ended. Narrow it with ``isinstance`` or on ``type``.
JobEnd = Union[JobExited, JobKilled, JobLost]


@dataclass(frozen=True, slots=True)
class Chunk:
    """A piece of a job's output. ``data`` is bytes, or ``str`` with ``text=True``; ``offset`` and ``end`` are byte
    offsets either way; ``dropped`` is how many bytes were lost immediately before it (almost always 0)."""

    stream: Literal["stdout", "stderr", "pty"]
    data: bytes | str
    offset: int
    end: int
    dropped: int = 0


@dataclass(frozen=True, slots=True)
class Collected:
    """Everything a job wrote, and how it ended. ``dropped`` is the bytes lost before they could be read."""

    end: JobEnd
    output: bytes
    stdout: bytes
    stderr: bytes
    dropped: int = 0


@dataclass(frozen=True, slots=True)
class JobInfo:
    """A job as ``list`` and ``info`` report it. ``gone`` is never a state: it is ``JobGoneError``."""

    id: str
    state: str  # running | exited | ended | lost
    mark: str
    command: str
    args: tuple[str, ...]
    label: str
    pty: Pty | None
    end: JobEnd | None
    started_at: datetime
    ended_at: datetime | None
    kept: bool
    num: int | None
    kind: str | None
    seen: int
    output_end: int  # the offset after the newest byte
    output_start: int  # the offset of the oldest byte still kept
    name: str | None = None  # a named job's name
    run: int | None = None  # which run of the name


# ---- logs ------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class _LogBase:
    #: When it happened, RFC 3339 with nanoseconds.
    t: str
    #: The job's name, or its id when it has none.
    job: str
    #: Which run of the name; 0 for an unnamed job.
    run: int
    #: With ``all_scopes`` only.
    scope: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class LogLine(_LogBase):
    """A line of output. ``line`` is the text exactly as written."""

    stream: Literal["stdout", "stderr"]
    #: Where its first byte is in the job's output.
    offset: int
    line: str
    #: The line's level and message, when it has them.
    level: str | None = None
    message: str | None = None
    #: A part of a line longer than 64 KiB; the next part continues it.
    partial: bool = False
    #: With ``context``: ``True`` on the lines that matched.
    match: bool | None = None
    #: ``True`` on a ``context`` line whose neighbours were left out: the context here is not all there was.
    context_cut: bool = False
    type: Literal["line"] = "line"


@dataclass(frozen=True, slots=True, kw_only=True)
class LogStarted(_LogBase):
    """A run started."""

    type: Literal["started"] = "started"


@dataclass(frozen=True, slots=True, kw_only=True)
class LogExited(_LogBase):
    """A run ended: ``code`` is the exit code (128 + ``signal`` when a signal killed it)."""

    code: int
    signal: int | None = None
    type: Literal["exited"] = "exited"


@dataclass(frozen=True, slots=True, kw_only=True)
class LogGap(_LogBase):
    """Output that is missing here: ``bytes`` of it, when the sandbox knows (not for a program that was
    removed)."""

    bytes: int | None = None
    type: Literal["gap"] = "gap"


@dataclass(frozen=True, slots=True, kw_only=True)
class LogUnknown:
    """An entry of a type this version does not know."""

    #: The entry's ``type``.
    kind: str
    #: The entry as it came.
    raw: dict[str, object]
    type: Literal["unknown"] = "unknown"


LogEntry = Union[LogLine, LogStarted, LogExited, LogGap, LogUnknown]


@dataclass(frozen=True, slots=True)
class LogReconnecting:
    """A ``follow`` stream is being reopened: how many attempts have failed, and for how long."""

    attempts: int
    since_ms: int


# ---- log counts and fields -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LogCalculation:
    """One calculation over the lines: ``count`` needs no field, the others name one."""

    op: str  # count | count_distinct | sum | avg | max | min | p50 | p75 | p90 | p95 | p99 | p999
    field: str | None = None


@dataclass(frozen=True, slots=True)
class LogValue:
    value: str
    count: int


@dataclass(frozen=True, slots=True)
class LogField:
    name: str
    type: str  # string | number | boolean | mixed
    count: int
    values: tuple[LogValue, ...]
    capped: bool  # not every value was counted


@dataclass(frozen=True, slots=True, kw_only=True)
class _LogReach:
    #: Where the kept output begins when older output was dropped, else ``None``.
    reaches_from: str | None
    #: Not every line was counted: send ``cursor`` for the rest.
    more: bool
    cursor: str | None
    #: With ``more``: the time of the newest line counted.
    counted_until: str | None
    #: Lines over 1 MiB a ``query`` left out without searching them.
    skipped_long_lines: int
    #: Lines over 64 KiB whose fields were not read.
    unread_long_lines: int


@dataclass(frozen=True, slots=True, kw_only=True)
class LogFields(_LogReach):
    """What fields the lines have (``sandbox.log_fields()``)."""

    fields: tuple[LogField, ...]
    capped: bool  # some field names were left out


@dataclass(frozen=True, slots=True)
class LogSeries:
    calculation: LogCalculation
    group: dict[str, str]
    values: tuple[float, ...]  # one per timestamp
    total: float | None


@dataclass(frozen=True, slots=True)
class LogCapped:
    lines_dropped: int
    entries: bool
    values: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class LogCounts(_LogReach):
    """Counts over time (``sandbox.log_counts()``)."""

    period_start: str
    period_end: str
    granularity_seconds: int
    timestamps: tuple[str, ...]
    series: tuple[LogSeries, ...]
    capped: LogCapped | None  # present only when a cap was reached
