"""What a call returns: frozen values."""

from __future__ import annotations

from dataclasses import dataclass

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
