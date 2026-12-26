"""What a call takes and returns, as frozen values."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Generic, Literal, TypeVar

from ._words import EntryKind, FieldType, TruncatedBy
from .errors import CommandFailedError


@dataclass(frozen=True, slots=True)
class Process:
    """A process a command left running, which was killed when the command ended.

    Attributes:
        pid: Its process id.
        argv0: The name it was started by.
    """

    pid: int
    argv0: str


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecResult:
    """A command that ran. A failing command is a result, not an error.

    Attributes:
        argv: The program and its arguments, as sent.
        exit_code: ``128 + N`` for signal ``N``, ``124`` at the time limit, ``126`` or ``127`` when it
            could not start.
        stdout: What it wrote to stdout.
        stderr: What it wrote to stderr.
        timed_out: ``timeout`` ended it. (A command may exit 124 by itself.)
        background: Processes it left running, which were killed.
        oom_killed: ``True``: the kernel stopped a program in this command for memory, whatever the
            exit code says. ``False``: it did not. ``None``: this server can't tell (exit code 137
            alone does not).
    """

    argv: tuple[str, ...]
    exit_code: int
    stdout: bytes
    stderr: bytes
    timed_out: bool = False
    background: tuple[Process, ...] = ()
    oom_killed: bool | None = None

    @property
    def ok(self) -> bool:
        """Whether it exited 0 within its time limit."""
        return self.exit_code == 0 and not self.timed_out

    @property
    def stdout_text(self) -> str:
        """``stdout`` as UTF-8, with U+FFFD for what is not."""
        return self.stdout.decode("utf-8", "replace")

    @property
    def stderr_text(self) -> str:
        """``stderr`` as UTF-8, with U+FFFD for what is not."""
        return self.stderr.decode("utf-8", "replace")

    def check(self) -> ExecResult:
        """Require that the command succeeded.

        Returns:
            This result.

        Raises:
            CommandFailedError: It did not exit 0 in time.
        """
        if not self.ok:
            raise CommandFailedError(self)
        return self


# ---- what a streamed command says --------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Stdout:
    """Bytes the command wrote to stdout.

    Attributes:
        data: The bytes.
    """

    data: bytes


@dataclass(frozen=True, slots=True)
class Stderr:
    """Bytes the command wrote to stderr.

    Attributes:
        data: The bytes.
    """

    data: bytes


@dataclass(frozen=True, slots=True)
class ShellExit:
    """The command exited and its process group runs on. Not the last frame.

    Attributes:
        code: The command's exit code.
    """

    code: int


@dataclass(frozen=True, slots=True)
class Exit:
    """The last frame: the command exited.

    Attributes:
        code: Its exit code.
        background: Processes it left running, which were killed.
        oom_killed: As ``ExecResult.oom_killed``.
    """

    code: int
    background: tuple[Process, ...] = ()
    oom_killed: bool | None = None


@dataclass(frozen=True, slots=True)
class Killed:
    """The last frame: a signal killed the command.

    Attributes:
        signal: The signal's number.
        background: Processes it left running, which were killed.
        oom_killed: As ``ExecResult.oom_killed``.
    """

    signal: int
    background: tuple[Process, ...] = ()
    oom_killed: bool | None = None


@dataclass(frozen=True, slots=True)
class TimedOut:
    """The last frame: ``timeout`` ended the command.

    Attributes:
        oom_killed: As ``ExecResult.oom_killed``.
    """

    oom_killed: bool | None = None


Frame = Stdout | Stderr | ShellExit | Exit | Killed | TimedOut
"""What ``stream`` gives: output, then one last frame that says how the command ended."""


# ---- how a job ended ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JobExited:
    """The job exited.

    Attributes:
        exit_code: Its exit code.
        ended_at: When it ended, or ``None`` when the sandbox did not say.
        oom_killed: As ``ExecResult.oom_killed``.
    """

    exit_code: int
    ended_at: datetime | None = None
    oom_killed: bool | None = None


@dataclass(frozen=True, slots=True)
class JobKilled:
    """A signal killed the job.

    Attributes:
        signal: The signal's number.
        ended_at: When it ended, or ``None`` when the sandbox did not say.
        oom_killed: As ``ExecResult.oom_killed``.
    """

    signal: int
    ended_at: datetime | None = None
    oom_killed: bool | None = None


@dataclass(frozen=True, slots=True)
class JobLost:
    """The sandbox lost the job: how it ended is not known.

    Attributes:
        ended_at: When it ended, or ``None`` when the sandbox did not say.
        oom_killed: As ``ExecResult.oom_killed``.
    """

    ended_at: datetime | None = None
    oom_killed: bool | None = None


JobEnd = JobExited | JobKilled | JobLost
"""How a job ended: it exited, was killed, or was lost."""


# ---- files -------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class FileStat:
    """What a path is. A symlink is described by its target.

    Attributes:
        path: The path.
        kind: ``file``, ``directory``, ``other``, or ``unknown``.
        api_kind: The sandbox's word for ``kind``.
        size: In bytes.
        mtime: When it was last changed, with its zone, to the microsecond.
        mtime_ns: The same in nanoseconds since 1970, as ``os.stat`` gives it: exact.
        mode: The permission bits, as ``os.stat`` gives them: ``0o644``.
        writable: Whether the identity commands run as may write it.
        symlink: The link's text when the path itself is a symlink, else ``None``.
        etag: For ``write(..., if_match=)``. ``stat`` gives it only when asked, ``write`` always.
    """

    path: str
    kind: EntryKind
    api_kind: str
    size: int
    mtime: datetime
    mtime_ns: int
    mode: int
    writable: bool
    symlink: str | None = None
    etag: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class DirEntry:
    """One entry of a listed directory.

    Attributes:
        path: Relative to the directory listed.
        kind: ``file``, ``directory``, ``other``, or ``unknown``.
        api_kind: The sandbox's word for ``kind``.
        size: In bytes.
        symlink: The link's text when it is a symlink, else ``None``.
    """

    path: str
    kind: EntryKind
    api_kind: str
    size: int
    symlink: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class Listing:
    """The entries of a directory, sorted by path.

    Attributes:
        entries: The entries.
        truncated: Not every entry is here.
        truncated_by: ``limit`` or ``scan`` when ``truncated``, else ``None``.
        api_truncated_by: The sandbox's word for ``truncated_by``.
        skipped_unreadable: Files and folders that could not be read, so may be missing.
    """

    entries: tuple[DirEntry, ...]
    truncated: bool
    truncated_by: TruncatedBy | None
    api_truncated_by: str | None
    skipped_unreadable: int


@dataclass(frozen=True, slots=True, kw_only=True)
class SearchMatch:
    """A matching line, or a line of its context.

    Attributes:
        path: Relative to the directory searched; the path as given when it is a file.
        line: The line's number, from 1.
        text: The line.
        is_match: ``False`` for a line of context.
    """

    path: str
    line: int
    text: str
    is_match: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class SearchResult:
    """The matches of a search, sorted by path and line.

    Attributes:
        matches: The lines.
        truncated: Not every match is here.
        truncated_by: ``limit`` or ``scan`` when ``truncated``, else ``None``.
        api_truncated_by: The sandbox's word for ``truncated_by``.
        skipped_unreadable: Files and folders that could not be read, so were not searched.
    """

    matches: tuple[SearchMatch, ...]
    truncated: bool
    truncated_by: TruncatedBy | None
    api_truncated_by: str | None
    skipped_unreadable: int


@dataclass(frozen=True, slots=True, kw_only=True)
class SkippedLink:
    """A link a download did not make: its target is absolute or leads out of the folder.

    Attributes:
        path: Where the link would be, relative to the local folder.
        target: What it pointed at.
    """

    path: str
    target: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Transfer:
    """What a copy moved.

    Attributes:
        files: Files.
        dirs: Directories, not counting the root.
        links: Links.
        bytes: Bytes of file content.
        skipped_links: The first 1,000 links a download left out.
        skipped_link_count: How many it left out in all.
    """

    files: int
    dirs: int
    links: int
    bytes: int
    skipped_links: tuple[SkippedLink, ...] = ()
    skipped_link_count: int = 0


# ---- logs --------------------------------------------------------------------------------------
#
# The entries have no ``slots``: msgspec then builds a page of 10,000 three times as fast.


@dataclass(frozen=True, kw_only=True)
class LogLine:
    """A line a job wrote.

    Attributes:
        t: When it happened.
        job: The job's name, or its id when it has none.
        run: Which run of that name; 0 for an unnamed job.
        stream: ``stdout``, ``stderr``, or ``unknown``.
        offset: Where the line's first byte is in the job's output.
        line: The text exactly as written.
        api_stream: The sandbox's word when ``stream`` is ``unknown``, else ``None``.
        level: The level of a JSON line, or ``None``.
        message: The message of a JSON line, or ``None``.
        partial: A part of a line longer than 64 KiB; the next part continues it.
        match: With ``context``, ``True`` on the lines that matched; otherwise ``None``.
        context_cut: With ``context``, fewer lines than asked come before this match, for their size.
        scope: The job's scope, with ``all_scopes``.
        type: ``line``.
    """

    t: datetime
    job: str
    run: int
    stream: Literal["stdout", "stderr", "unknown"]
    offset: int
    line: str
    api_stream: str | None = None
    level: str | None = None
    message: str | None = None
    partial: bool = False
    match: bool | None = None
    context_cut: bool = False
    scope: str | None = None
    type: Literal["line"] = "line"


@dataclass(frozen=True, kw_only=True)
class LogStarted:
    """A run started.

    Attributes:
        t: When it happened.
        job: The job's name, or its id when it has none.
        run: Which run of that name; 0 for an unnamed job.
        scope: The job's scope, with ``all_scopes``.
        type: ``started``.
    """

    t: datetime
    job: str
    run: int
    scope: str | None = None
    type: Literal["started"] = "started"


@dataclass(frozen=True, kw_only=True)
class LogExited:
    """A run ended.

    Attributes:
        t: When it happened.
        job: The job's name, or its id when it has none.
        run: Which run of that name; 0 for an unnamed job.
        code: Its exit code; -1 when none is known.
        signal: The signal that killed it, or ``None``.
        oom_killed: Whether the kernel killed any of its processes because memory
            ran out; ``None`` when the sandbox could not tell.
        scope: The job's scope, with ``all_scopes``.
        type: ``exited``.
    """

    t: datetime
    job: str
    run: int
    code: int
    signal: int | None = None
    oom_killed: bool | None = None
    scope: str | None = None
    type: Literal["exited"] = "exited"


@dataclass(frozen=True, kw_only=True)
class LogGap:
    """Output is missing here.

    Attributes:
        t: When it happened.
        job: The job's name, or its id when it has none.
        run: Which run of that name; 0 for an unnamed job.
        bytes: How many bytes, or ``None`` when the sandbox does not know.
        scope: The job's scope, with ``all_scopes``.
        type: ``gap``.
    """

    t: datetime
    job: str
    run: int
    bytes: int | None = None
    scope: str | None = None
    type: Literal["gap"] = "gap"


@dataclass(frozen=True, slots=True, kw_only=True)
class LogUnknown:
    """An entry of a type this version does not know.

    Attributes:
        api_type: The sandbox's word for its type.
        raw: The whole entry.
        type: ``unknown``.
    """

    api_type: str
    raw: dict[str, object]
    type: Literal["unknown"] = "unknown"


LogEntry = LogLine | LogStarted | LogExited | LogGap | LogUnknown
"""What ``logs`` gives. Match on ``type``."""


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
"""What ``LogCalculation`` works out over the lines."""


@dataclass(frozen=True, slots=True)
class LogCalculation:
    """One calculation over the lines.

    Attributes:
        op: What to compute.
        field: The field of the JSON lines it is over. Only ``count`` needs none.
    """

    op: CalculationOp
    field: str | None = None


@dataclass(frozen=True, slots=True)
class LogValue:
    """One value of a field and how often it came.

    Attributes:
        value: The value, as text.
        count: The lines that have it.
    """

    value: str
    count: int


@dataclass(frozen=True, slots=True, kw_only=True)
class LogField:
    """A field of the JSON lines.

    Attributes:
        name: The field's name.
        type: ``string``, ``number``, ``boolean``, ``mixed``, or ``unknown``.
        api_type: The sandbox's word for ``type``.
        count: The lines that have it.
        values: Its commonest values.
        capped: Not every value was counted.
    """

    name: str
    type: FieldType
    api_type: str
    count: int
    values: tuple[LogValue, ...]
    capped: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class LogFields:
    """Which fields the lines have.

    Attributes:
        fields: The fields.
        capped: Some field names were left out.
        reaches_from: Where the kept output begins when older output was dropped, else ``None``.
        more: Not every line was counted: pass ``cursor`` back for the rest.
        cursor: Where to go on from.
        counted_until: With ``more``, the time of the newest line counted.
        skipped_long_lines: Lines over 1 MiB a ``query`` left out without searching them.
        unread_long_lines: Lines over 64 KiB whose fields were not read.
    """

    fields: tuple[LogField, ...]
    capped: bool
    reaches_from: datetime | None
    more: bool
    cursor: str | None
    counted_until: datetime | None
    skipped_long_lines: int
    unread_long_lines: int


@dataclass(frozen=True, slots=True, kw_only=True)
class LogSeries:
    """One line of a chart: a calculation for one group.

    Attributes:
        op: The calculation, or ``unknown``.
        api_op: The sandbox's word for ``op``.
        field: The field it is over, or ``None``.
        group: The group's value of each breakdown.
        values: One for each timestamp of the answer.
        total: Over the whole period, or ``None``.
    """

    op: CalculationOp | Literal["unknown"]
    api_op: str
    field: str | None
    group: dict[str, str]
    values: tuple[float, ...]
    total: float | None


@dataclass(frozen=True, slots=True)
class LogCapped:
    """What a cap left out of counts.

    Attributes:
        lines_dropped: Lines that were not counted.
        entries: Some groups were left out.
        values: Some values were left out.
    """

    lines_dropped: int
    entries: bool
    values: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class LogCounts:
    """Counts over time.

    Attributes:
        period_start: The start of the period counted.
        period_end: Its end.
        granularity: The width of a bucket.
        timestamps: The start of each bucket.
        series: A series for each calculation and group.
        capped: Set when a cap was reached, else ``None``.
        reaches_from: Where the kept output begins when older output was dropped, else ``None``.
        more: Not every line was counted: send the same call with ``cursor``.
        cursor: Where to go on from.
        counted_until: With ``more``, the time of the newest line counted.
        skipped_long_lines: Lines over 1 MiB a ``query`` left out without searching them.
        unread_long_lines: Lines over 64 KiB whose fields were not read.
    """

    period_start: datetime
    period_end: datetime
    granularity: timedelta
    timestamps: tuple[datetime, ...]
    series: tuple[LogSeries, ...]
    capped: LogCapped | None
    reaches_from: datetime | None
    more: bool
    cursor: str | None
    counted_until: datetime | None
    skipped_long_lines: int
    unread_long_lines: int


# ---- jobs --------------------------------------------------------------------------------------

Data = TypeVar("Data", bytes, str)
"""The type of output: ``bytes``, or ``str`` with ``text=True``."""

SignalName = Literal["SIGHUP", "SIGINT", "SIGQUIT", "SIGUSR1", "SIGUSR2", "SIGTERM", "SIGKILL"]
"""The signals a job can be sent."""

JobState = Literal["running", "exited", "ended", "lost", "unknown"]
"""``exited``: the shell is gone and processes of its group run on. ``unknown``: a state this
client does not know (``api_state`` has the sandbox's word)."""


@dataclass(frozen=True, slots=True)
class PtySize:
    """A terminal's size.

    Attributes:
        cols: From 1 to 1024.
        rows: From 1 to 1024.
    """

    cols: int
    rows: int


@dataclass(frozen=True, slots=True)
class PtyInfo:
    """A job's terminal.

    Attributes:
        cols: Its width.
        rows: Its height.
        open: ``False`` once it hung up.
    """

    cols: int
    rows: int
    open: bool


@dataclass(frozen=True, slots=True)
class Notify:
    """Where the sandbox reports a kept job's state changes.

    Attributes:
        url: Where it sends them.
        token: What it sends them with. Not shown by ``repr``.
    """

    url: str
    token: str = field(repr=False, kw_only=True)


@dataclass(frozen=True, slots=True)
class Chunk(Generic[Data]):
    """A piece of a job's output.

    Attributes:
        stream: ``stdout``, ``stderr``, or ``pty`` for a terminal job, whose output is one stream.
        data: The output: ``bytes``, or ``str`` with ``text=True``.
        offset: The byte offset of its first byte (bytes also with text).
        end: The byte offset after its last.
        dropped: Bytes lost immediately before this chunk.
    """

    stream: Literal["stdout", "stderr", "pty"]
    data: Data
    offset: int
    end: int
    dropped: int


def _join(like: Data, pieces: list[Data]) -> Data:
    """``pieces`` as one, of the kind of ``like``."""
    if isinstance(like, bytes):
        return like[:0].join(p for p in pieces if isinstance(p, bytes))
    return like[:0].join(p for p in pieces if isinstance(p, str))


@dataclass(frozen=True, slots=True)
class Collected(Generic[Data]):
    """Everything a job wrote, and how it ended.

    Attributes:
        end: How it ended.
        output: Both streams, in order.
        stderr_ranges: Where stderr is in ``output``, each as (start, length).
        dropped: Bytes lost before they could be read.
    """

    end: JobEnd
    output: Data
    stderr_ranges: tuple[tuple[int, int], ...] = ()
    dropped: int = 0

    @property
    def stderr(self) -> Data:
        """The stderr of ``output``."""
        return _join(self.output, [self.output[a : a + n] for a, n in self.stderr_ranges])

    @property
    def stdout(self) -> Data:
        """The stdout of ``output``."""
        if not self.stderr_ranges:
            return self.output
        pieces: list[Data] = []
        done = 0
        for start, length in self.stderr_ranges:
            pieces.append(self.output[done:start])
            done = start + length
        pieces.append(self.output[done:])
        return _join(self.output, pieces)


@dataclass(frozen=True, slots=True, kw_only=True)
class JobInfo:
    """A job as the sandbox has it.

    Attributes:
        id: The job's id.
        state: ``running``; ``exited`` when the shell is gone and processes of its group run on;
            ``ended``; ``lost``; or ``unknown``.
        api_state: The sandbox's word for ``state``.
        mark: Which incarnation of the id this is.
        command: The program.
        args: Its arguments.
        label: The caller's label.
        name: The name its output goes by in the logs, or ``None``.
        run: Which run of that name, or ``None``.
        pty: Its terminal, or ``None`` for a job on pipes.
        end: How it ended, once the shell has.
        started_at: When it started.
        ended_at: When it ended, or ``None``.
        kept: Whether it was kept.
        num: The number ``keep`` gave it, or ``None``.
        kind: The kind ``keep`` gave it, or ``None``.
        seen: The offset of the output a person has been shown.
        output_start: The offset of the oldest byte still kept.
        output_end: The offset after the newest.
    """

    id: str
    state: JobState
    api_state: str
    mark: str
    command: str
    args: tuple[str, ...]
    label: str
    name: str | None
    run: int | None
    pty: PtyInfo | None
    end: JobEnd | None
    started_at: datetime
    ended_at: datetime | None
    kept: bool
    num: int | None
    kind: str | None
    seen: int
    output_start: int
    output_end: int


@dataclass(frozen=True, slots=True)
class JobList:
    """The jobs of a scope, in start order.

    The sandbox lists every running job and the newest 512 ended ones. Iterate it, or take its
    ``len``.

    Attributes:
        jobs: The jobs.
        omitted: Ended jobs left out.
    """

    jobs: tuple[JobInfo, ...]
    omitted: int = 0

    @property
    def truncated(self) -> bool:
        """Whether ended jobs were left out."""
        return self.omitted > 0

    def __iter__(self) -> Iterator[JobInfo]:
        return iter(self.jobs)

    def __len__(self) -> int:
        return len(self.jobs)


@dataclass(frozen=True, slots=True)
class Survivor:
    """A job with processes still alive after a stop.

    Attributes:
        id: The job's id.
        pids: The processes.
    """

    id: str
    pids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Reconnecting:
    """The connection was lost and is being opened again.

    Attributes:
        attempts: The failed attempts so far.
        elapsed: Seconds since the first.
    """

    attempts: int
    elapsed: float


@dataclass(frozen=True, slots=True)
class StdinWritten:
    """What a positional stdin write left.

    Attributes:
        written: The job's stdin position: how much it has taken.
        closed: Whether its stdin is closed.
    """

    written: int
    closed: bool
