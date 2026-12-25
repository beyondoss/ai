"""What a call returns: frozen values."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

from .errors import CommandFailedError


@dataclass(frozen=True, slots=True)
class Process:
    """A process a command left running, which was killed when the command ended."""

    pid: int
    argv0: str


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecResult:
    """A command that ran. Its output is bytes; a failing command is a result, not an error."""

    argv: tuple[str, ...]
    #: ``128 + N`` for signal ``N``, ``124`` at the time limit, ``126`` or ``127`` when it could not start.
    exit_code: int
    stdout: bytes
    stderr: bytes
    #: ``timeout`` ended it. (A command may exit 124 by itself.)
    timed_out: bool = False
    background: tuple[Process, ...] = ()

    @property
    def ok(self) -> bool:
        return self.exit_code == 0 and not self.timed_out

    @property
    def stdout_text(self) -> str:
        """``stdout`` as UTF-8, with U+FFFD for what is not."""
        return self.stdout.decode("utf-8", "replace")

    @property
    def stderr_text(self) -> str:
        return self.stderr.decode("utf-8", "replace")

    def check(self) -> ExecResult:
        """This result, or ``CommandFailedError`` if the command did not exit 0 in time."""
        if not self.ok:
            raise CommandFailedError(self)
        return self


# ---- what a streamed command says --------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Stdout:
    data: bytes


@dataclass(frozen=True, slots=True)
class Stderr:
    data: bytes


@dataclass(frozen=True, slots=True)
class ShellExit:
    """The command exited and its process group runs on. Not final."""

    code: int


@dataclass(frozen=True, slots=True)
class Exit:
    """Final: the command exited."""

    code: int
    background: tuple[Process, ...] = ()


@dataclass(frozen=True, slots=True)
class Killed:
    """Final: this signal killed the command."""

    signal: int
    background: tuple[Process, ...] = ()


@dataclass(frozen=True, slots=True)
class TimedOut:
    """Final: ``timeout`` ended the command."""


Frame = Stdout | Stderr | ShellExit | Exit | Killed | TimedOut


# ---- how a job ended ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JobExited:
    exit_code: int


@dataclass(frozen=True, slots=True)
class JobKilled:
    signal: int


@dataclass(frozen=True, slots=True)
class JobLost:
    """The sandbox lost the job: how it ended is not known."""


JobEnd = JobExited | JobKilled | JobLost


# ---- files -------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class FileStat:
    """What a path is. A symlink is described by its target."""

    path: str
    #: ``file``, ``directory`` or ``other``.
    kind: str
    size: int
    #: With its zone. (The sandbox gives nanoseconds; this keeps microseconds.)
    mtime: datetime
    #: The permission bits, as ``os.stat`` gives them: ``0o644``.
    mode: int
    #: By the identity commands run as.
    writable: bool
    #: The link's text, when the path itself is a symlink.
    symlink: str | None = None
    #: For ``write(..., if_match=)``. ``stat`` gives it only when asked, ``write`` always.
    etag: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class DirEntry:
    #: Relative to the directory listed.
    path: str
    kind: str
    size: int
    symlink: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class Listing:
    """The entries of a directory, sorted by path."""

    entries: tuple[DirEntry, ...]
    truncated: bool
    #: ``limit`` or ``scan``, when ``truncated``.
    truncated_by: str | None
    #: Files and folders that could not be read, so may be missing.
    skipped_unreadable: int


@dataclass(frozen=True, slots=True, kw_only=True)
class SearchMatch:
    """A matching line, or (``is_match`` false) a line of its context."""

    #: Relative to the directory searched; the path as given when it is a file.
    path: str
    #: From 1.
    line: int
    text: str
    is_match: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class SearchResult:
    """The matches, sorted by path and line."""

    matches: tuple[SearchMatch, ...]
    truncated: bool
    truncated_by: str | None
    skipped_unreadable: int


@dataclass(frozen=True, slots=True)
class SkippedLink:
    """A link a download did not make: its target is absolute or leads out of the folder."""

    path: str
    target: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Transfer:
    """What a copy moved: files, directories (not the root), links, and bytes of file content."""

    files: int
    dirs: int
    links: int
    bytes: int
    #: The first 1,000 links a download left out; ``skipped_link_count`` counts them all.
    skipped_links: tuple[SkippedLink, ...] = ()
    skipped_link_count: int = 0


# ---- logs --------------------------------------------------------------------------------------
#
# An entry's ``t`` is when it happened, ``job`` the job's name (its id when it has none), ``run``
# which run of that name (0 for an unnamed job) and ``scope`` the job's scope (with ``all_scopes``).
#
# The entries have no ``slots``: msgspec then builds a page of 10,000 three times as fast.


@dataclass(frozen=True, kw_only=True)
class LogLine:
    """A line a job wrote. ``line`` is the text exactly as written."""

    t: datetime
    job: str
    run: int
    stream: Literal["stdout", "stderr"]
    #: Where its first byte is in the job's output.
    offset: int
    line: str
    #: The level and message of a JSON line.
    level: str | None = None
    message: str | None = None
    #: A part of a line longer than 64 KiB; the next part continues it.
    partial: bool = False
    #: With ``context``: ``True`` on the lines that matched.
    match: bool | None = None
    #: With ``context``: fewer lines than asked come before this match, for their size.
    context_cut: bool = False
    scope: str | None = None
    type: Literal["line"] = "line"


@dataclass(frozen=True, kw_only=True)
class LogStarted:
    """A run started."""

    t: datetime
    job: str
    run: int
    scope: str | None = None
    type: Literal["started"] = "started"


@dataclass(frozen=True, kw_only=True)
class LogExited:
    """A run ended. ``code`` is -1 when none is known."""

    t: datetime
    job: str
    run: int
    code: int
    signal: int | None = None
    scope: str | None = None
    type: Literal["exited"] = "exited"


@dataclass(frozen=True, kw_only=True)
class LogGap:
    """Output missing here: ``bytes`` of it, when the sandbox knows."""

    t: datetime
    job: str
    run: int
    bytes: int | None = None
    scope: str | None = None
    type: Literal["gap"] = "gap"


@dataclass(frozen=True, slots=True, kw_only=True)
class LogUnknown:
    """An entry of a type this version does not know: ``kind`` is its type, ``raw`` all of it."""

    kind: str
    raw: dict[str, object]
    type: Literal["unknown"] = "unknown"


LogEntry = LogLine | LogStarted | LogExited | LogGap | LogUnknown


@dataclass(frozen=True, slots=True)
class LogReconnecting:
    """A followed read is being opened again: the failed attempts so far, and the seconds since the
    first."""

    attempts: int
    elapsed: float


CalculationOp = Literal[
    "count",
    "count_distinct",
    "sum",
    "avg",
    "max",
    "min",
    "p50",
    "p75",
    "p90",
    "p95",
    "p99",
    "p999",
]


@dataclass(frozen=True, slots=True)
class LogCalculation:
    """One calculation over the lines: ``count`` needs no field, the others name one."""

    op: CalculationOp
    field: str | None = None


@dataclass(frozen=True, slots=True)
class LogValue:
    value: str
    count: int


@dataclass(frozen=True, slots=True, kw_only=True)
class LogField:
    name: str
    #: ``string``, ``number``, ``boolean`` or ``mixed``.
    type: str
    count: int
    values: tuple[LogValue, ...]
    #: Not every value was counted.
    capped: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class LogFields:
    """Which fields the lines have."""

    fields: tuple[LogField, ...]
    #: Some field names were left out.
    capped: bool
    #: Where the kept output begins, when older output was dropped.
    reaches_from: datetime | None
    #: Not every line was counted: pass ``cursor`` back for the rest.
    more: bool
    cursor: str | None
    #: With ``more``: the time of the newest line counted.
    counted_until: datetime | None
    #: Lines over 1 MiB a ``query`` left out without searching them.
    skipped_long_lines: int
    #: Lines over 64 KiB whose fields were not read.
    unread_long_lines: int


@dataclass(frozen=True, slots=True, kw_only=True)
class LogSeries:
    op: str
    field: str | None
    group: dict[str, str]
    #: One per timestamp of the answer.
    values: tuple[float, ...]
    total: float | None


@dataclass(frozen=True, slots=True)
class LogCapped:
    lines_dropped: int
    entries: bool
    values: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class LogCounts:
    """Counts over time. ``timestamps`` are the starts of the buckets."""

    period_start: datetime
    period_end: datetime
    granularity: timedelta
    timestamps: tuple[datetime, ...]
    series: tuple[LogSeries, ...]
    #: Set when a cap was reached.
    capped: LogCapped | None
    reaches_from: datetime | None
    more: bool
    cursor: str | None
    counted_until: datetime | None
    skipped_long_lines: int
    unread_long_lines: int
