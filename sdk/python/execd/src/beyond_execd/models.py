"""What a call returns: frozen values."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Generic, Literal, TypeVar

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
    #: When it ended, when the sandbox said.
    ended_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobKilled:
    signal: int
    ended_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobLost:
    """The sandbox lost the job: how it ended is not known."""

    ended_at: datetime | None = None


JobEnd = JobExited | JobKilled | JobLost


# ---- jobs --------------------------------------------------------------------------------------

#: The type of output: ``bytes``, or ``str`` with ``text=True``.
Data = TypeVar("Data", bytes, str)

#: The signals a job can be sent.
SignalName = Literal["SIGHUP", "SIGINT", "SIGQUIT", "SIGUSR1", "SIGUSR2", "SIGTERM", "SIGKILL"]

#: ``exited``: the shell is gone and processes of its group run on. ``unknown``: a state this client
#: does not know (``raw_state`` has the sandbox's word).
JobState = Literal["running", "exited", "ended", "lost", "unknown"]


@dataclass(frozen=True, slots=True)
class PtySize:
    """A terminal's size, each from 1 to 1024."""

    cols: int
    rows: int


@dataclass(frozen=True, slots=True)
class PtyInfo:
    cols: int
    rows: int
    #: False once the terminal hung up.
    open: bool


@dataclass(frozen=True, slots=True)
class Notify:
    """Where the sandbox reports a kept job's state changes."""

    url: str
    token: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class Chunk(Generic[Data]):
    """A piece of a job's output."""

    #: ``"pty"`` for a terminal job, whose output is one stream.
    stream: Literal["stdout", "stderr", "pty"]
    data: Data
    #: The offset of its first byte, and of the byte after it (byte offsets, also with text).
    offset: int
    end: int
    #: Bytes lost immediately before this chunk.
    dropped: int


def _join(like: Data, pieces: list[Data]) -> Data:
    """``pieces`` as one, of the kind of ``like``."""
    if isinstance(like, bytes):
        return like[:0].join(p for p in pieces if isinstance(p, bytes))
    return like[:0].join(p for p in pieces if isinstance(p, str))


@dataclass(frozen=True, slots=True)
class Collected(Generic[Data]):
    """Everything a job wrote, and how it ended."""

    end: JobEnd
    #: Both streams, in order.
    output: Data
    #: Where stderr is in ``output``: (start, length).
    stderr_ranges: tuple[tuple[int, int], ...] = ()
    #: Bytes lost before they could be read.
    dropped: int = 0

    @property
    def stderr(self) -> Data:
        return _join(self.output, [self.output[a : a + n] for a, n in self.stderr_ranges])

    @property
    def stdout(self) -> Data:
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
    """A job as the sandbox lists it."""

    id: str
    state: JobState
    #: With ``state="unknown"``: the sandbox's word.
    raw_state: str | None = None
    #: Which incarnation of the id this is.
    mark: str
    command: str
    args: tuple[str, ...]
    label: str
    #: The name its output goes by in the logs, and which run of that name it is.
    name: str | None
    run: int | None
    pty: PtyInfo | None
    #: Set once the shell has ended.
    end: JobEnd | None
    started_at: datetime
    ended_at: datetime | None
    kept: bool
    num: int | None
    kind: str | None
    #: The offset of the output a person has been shown.
    seen: int
    #: The offset of the oldest byte still kept, and after the newest.
    output_start: int
    output_end: int


@dataclass(frozen=True, slots=True)
class JobList:
    """The jobs of a scope, in start order. The sandbox lists every running job and the newest 512
    ended ones."""

    jobs: tuple[JobInfo, ...]
    #: Ended jobs left out.
    omitted: int = 0

    @property
    def truncated(self) -> bool:
        return self.omitted > 0

    def __iter__(self) -> Iterator[JobInfo]:
        return iter(self.jobs)

    def __len__(self) -> int:
        return len(self.jobs)


@dataclass(frozen=True, slots=True)
class Survivor:
    """A job with processes still alive after a stop."""

    id: str
    pids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Reconnecting:
    """The sandbox is out of reach and the handle keeps trying."""

    attempts: int
    #: Since when, in ``time.monotonic()`` seconds.
    since: float


@dataclass(frozen=True, slots=True)
class StdinWritten:
    #: The job's stdin position: how much it has taken.
    written: int
    closed: bool
