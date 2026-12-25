"""Errors. Every failure of this package is an ``ExecdError``; ``code`` says what went wrong.

Where Python has the same idea, the class is that too: a mistake in an argument is also a
``ValueError`` (a wrong type a ``TypeError`` as well), a missing file also ``FileNotFoundError``, a
time limit also ``TimeoutError``, a connection that failed also ``ConnectionError``. A local file's
own ``OSError`` is raised as it is.

An error's attributes say what happened; its note, which a traceback shows, says what to do next.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Final, Literal, Self, TypeVar, get_args

import msgspec

E = TypeVar("E", bound="ExecdError")
"""The class of an error that is made again."""

if TYPE_CHECKING:
    from .models import ExecResult, JobEnd

#: What reading a hostile answer can raise: each is a ``ProtocolError``, never itself.
UNREADABLE: Final = (msgspec.MsgspecError, UnicodeError, RecursionError, OverflowError)


ErrorCode = Literal[
    "archive_conflict",
    "command_failed",
    "conflict",
    "connect",
    "cursor_query_mismatch",
    "directory_not_empty",
    "disk_full",
    "ended_before_output",
    "endpoint",
    "forbidden",
    "gap",
    "internal_error",
    "invalid_archive",
    "invalid_framing",
    "invalid_idempotency_key",
    "invalid_job_id",
    "invalid_job_name",
    "invalid_notify",
    "invalid_pty",
    "invalid_query",
    "invalid_request",
    "invalid_retain_bytes",
    "io_error",
    "is_directory",
    "job_ended",
    "job_exists",
    "job_failed",
    "job_not_found",
    "job_starting",
    "key_conflict",
    "mark_mismatch",
    "missing_path",
    "missing_scope",
    "name_taken",
    "no_stdin",
    "no_terminal",
    "no_terminal_free",
    "not_a_directory",
    "not_found",
    "not_implemented",
    "not_offered",
    "output_lost",
    "output_too_large",
    "overloaded",
    "path_stuck",
    "permission_denied",
    "precondition_failed",
    "protocol",
    "range_not_satisfiable",
    "read_failed",
    "request_timeout",
    "retain_over_budget",
    "retiring",
    "sandbox_gone",
    "search_busy",
    "session_ended",
    "spawn_failed",
    "stale_writer",
    "stdin_closed",
    "stdin_timeout",
    "survivors",
    "terminal_has_no_eof",
    "terminal_hung_up",
    "terminal_stalled",
    "too_large",
    "too_many_writes",
    "transport",
    "unauthorized",
    "unknown_field",
    "unsupported_signal",
    "wait_timeout",
    "unknown",
]
"""The sandbox's word for an error. ``unknown``: one this client does not know (``api_code``)."""
_ERROR_CODES: Final = tuple[ErrorCode, ...](get_args(ErrorCode))


#: What a terminal obeys: every control character but the tab and the newline.
_CONTROLS: Final = {
    c: f"\\x{c:02x}" for c in (*range(32), *range(127, 160)) if chr(c) not in "\t\n"
}


def _printable(said: str) -> str:
    """``said``, which a sandbox may have worded, with its control characters shown."""
    return said.translate(_CONTROLS)


def _code(api_code: str) -> ErrorCode:
    for code in _ERROR_CODES:
        if code == api_code:
            return code
    return "unknown"


class ExecdError(Exception):
    """Base class of every failure of this package.

    Its note, which a traceback prints, holds the hint, the code and, where there is one, what the
    sandbox asked to wait, the exit code and the end of stderr.

    Attributes:
        message: What happened. Control characters in it are escaped.
        code: A stable name of what went wrong, to branch on. ``unknown`` for one newer than this
            version.
        api_code: The code as it was given, also when ``code`` is ``unknown``.
        status: The HTTP status of the answer that refused, or ``None``.
        hint: What to do next, or ``None``.
        retry_after: Seconds the sandbox asked to wait, or ``None``.
        nothing_written: A streamed body never left whole, so the sandbox cannot have applied it.
    """

    #: The code when the sandbox gave none.
    default_code: str = "endpoint"

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status: int | None = None,
        hint: str | None = None,
        retry_after: float | None = None,
        nothing_written: bool = False,
    ) -> None:
        message = _printable(message)
        super().__init__(message)
        api_code = self.default_code if code is None else code
        self.message: Final = message
        self.code: Final[ErrorCode] = _code(api_code)
        self.api_code: Final = api_code
        self.status: Final = status
        self.hint: Final = _HINTS.get(api_code) if hint is None else hint
        self.retry_after: Final = retry_after
        self.nothing_written: Final = nothing_written
        lines = [f"hint: {self.hint}"] if self.hint else []
        lines.append(f"code: {api_code}")
        if retry_after is not None:
            lines.append(f"retry after: {retry_after:g} s")
        lines += self._details()
        self.add_note(_printable("\n".join(lines)))

    def _details(self) -> list[str]:
        """More lines for the note. What it reads is set before ``ExecdError.__init__`` runs."""
        return []

    @property
    def retryable(self) -> bool:
        """Whether sending the same request again is safe and may work.

        True when the sandbox said it did nothing (429, 503) or no connection was made. False when
        the outcome is unknown.
        """
        return self.status in (429, 503)

    def __str__(self) -> str:
        return f"{_printable(self.api_code)}: {self.message}"

    def unwritten(self) -> Self:
        """A copy that says ``nothing_written``.

        Returns:
            An error like this one.
        """
        state = {**self.__dict__, "nothing_written": True}
        return _rebuild(type(self), self.args, state)

    def __reduce__(self) -> tuple[object, ...]:
        # Every subclass pickles, whatever its `__init__` takes.
        return (_rebuild, (type(self), self.args, dict(self.__dict__)))


def _rebuild(cls: type[E], args: tuple[object, ...], state: Mapping[str, object]) -> E:
    error = cls.__new__(cls)
    error.args = args
    error.__dict__.update(state)
    # ``add_note`` on a copy must not add to the original's.
    notes: object = state.get("__notes__")
    if isinstance(notes, list):
        error.__dict__["__notes__"] = [*notes]
    return error


def _tail(stderr: bytes) -> list[str]:
    last = stderr[-400:].decode("utf-8", "replace").strip()
    return [f"end of stderr:\n{last}"] if last else []


# ---- the connection ----------------------------------------------------------------------------


class TransportError(ExecdError, ConnectionError):
    """The connection broke or went silent. What the sandbox did is not known."""

    default_code = "transport"


class ConnectError(TransportError):
    """No connection was made: nothing was sent, so nothing happened."""

    default_code = "connect"

    @property
    def retryable(self) -> bool:
        """Always true: nothing was sent."""
        return True


class RequestTimeoutError(ExecdError, TimeoutError):
    """The client's limit passed, or the sandbox gave up waiting for a request body."""

    default_code = "request_timeout"


class ProtocolError(ExecdError):
    """The answer is not the protocol."""

    default_code = "protocol"


class EndpointError(ExecdError):
    """A refusal with no class of its own: see ``status`` and ``code``."""


class NotOfferedError(ExecdError):
    """The sandbox does not have what was asked for."""

    default_code = "not_offered"


class AuthError(ExecdError):
    """The token was refused, or the token function gave none."""

    default_code = "unauthorized"


class BusyError(ExecdError):
    """The sandbox did nothing because it is busy: wait ``retry_after`` and send again."""

    default_code = "overloaded"


class SearchBusyError(BusyError, TimeoutError):
    """Other log searches held the sandbox's one search turn past ``busy_timeout``."""

    default_code = "search_busy"


class SandboxGoneError(ExecdError):
    """The sandbox no longer exists, and the backend itself said so."""

    default_code = "sandbox_gone"


class SessionEndedError(ExecdError):
    """The session has ended, and the sandbox with it."""

    default_code = "session_ended"


# ---- commands ----------------------------------------------------------------------------------


class CommandFailedError(ExecdError):
    """``check`` was set and the command did not exit 0 in time.

    Attributes:
        result: What the command said.
    """

    default_code = "command_failed"

    def __init__(self, result: ExecResult) -> None:
        how = "ran past its time limit" if result.timed_out else f"exited {result.exit_code}"
        self.result: Final = result
        super().__init__(f"{result.argv[0]!r} {how}")

    def _details(self) -> list[str]:
        return [f"exit code: {self.result.exit_code}", *_tail(self.result.stderr)]


class SpawnFailedError(ExecdError):
    """The program could not be started."""

    default_code = "spawn_failed"


class WaitTimeoutError(ExecdError, TimeoutError):
    """A wait passed its limit. The job runs on."""

    default_code = "wait_timeout"


class TooLargeError(ExecdError):
    """An answer is over the limit for what is held in memory."""

    default_code = "too_large"


class OutputTooLargeError(TooLargeError):
    """A job's output passed the ``max_bytes`` of ``collect``. The job is untouched.

    Attributes:
        output: What was read, both streams in order.
        stdout: The stdout in ``output``.
        stderr: The stderr in ``output``.
        dropped: Bytes lost before they could be read.
    """

    default_code = "output_too_large"

    def __init__(
        self,
        message: str,
        *,
        output: bytes = b"",
        stdout: bytes = b"",
        stderr: bytes = b"",
        dropped: int = 0,
    ) -> None:
        self.output: Final = output
        self.stdout: Final = stdout
        self.stderr: Final = stderr
        self.dropped: Final = dropped
        super().__init__(message)


class OutputLostError(ExecdError):
    """Output was lost before it was read, and ``gaps="error"`` was asked for.

    Attributes:
        dropped: How many bytes were lost.
        offset: The offset reached when they were.
    """

    default_code = "output_lost"

    def __init__(self, message: str, *, dropped: int, offset: int) -> None:
        self.dropped: Final = dropped
        self.offset: Final = offset
        super().__init__(message)


# ---- the request -------------------------------------------------------------------------------


class InvalidRequestError(ExecdError, ValueError):
    """An argument or a request was refused: nothing was done."""

    default_code = "invalid_request"


class InvalidTypeError(InvalidRequestError, TypeError):
    """An argument has the wrong type: nothing was sent."""


class InvalidQueryError(InvalidRequestError):
    """A pattern, glob or log query was refused.

    Attributes:
        at: Where in it the mistake is, or ``None`` when that is not certain.
    """

    default_code = "invalid_query"

    def __init__(
        self,
        message: str,
        *,
        at: int | None = None,
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.at: Final = at
        super().__init__(message, code=code, status=status, retry_after=retry_after)


# ---- files -------------------------------------------------------------------------------------


class RemoteFileNotFoundError(ExecdError, FileNotFoundError):
    """No such file or directory in the sandbox."""

    default_code = "not_found"


class RemoteIsADirectoryError(ExecdError, IsADirectoryError):
    """The path in the sandbox is a directory."""

    default_code = "is_directory"


class RemoteNotADirectoryError(ExecdError, NotADirectoryError):
    """The path in the sandbox is not a directory."""

    default_code = "not_a_directory"


class PermissionDeniedError(ExecdError, PermissionError):
    """The sandbox may not touch the path."""

    default_code = "permission_denied"


class RemoteIOError(ExecdError, OSError):
    """A file operation failed in the sandbox."""

    default_code = "internal_error"


class DiskFullError(RemoteIOError):
    """The sandbox's disk is full."""

    default_code = "disk_full"


class PartialUploadError(RemoteIOError):
    """An upload failed while it was applied.

    Attributes:
        applied: The paths that are in place.
        not_applied: The paths that are not.
    """

    def __init__(
        self,
        message: str,
        *,
        applied: tuple[str, ...],
        not_applied: tuple[str, ...],
        code: str | None = None,
        status: int | None = None,
    ) -> None:
        self.applied: Final = applied
        self.not_applied: Final = not_applied
        super().__init__(message, code=code, status=status)


class ConflictError(ExecdError):
    """What is there refuses the change."""

    default_code = "conflict"


class PreconditionFailedError(ConflictError):
    """``if_match`` or create-only did not hold: nothing was written."""

    default_code = "precondition_failed"


class ArchiveConflictError(ConflictError):
    """An upload puts a file where a directory is, or the reverse: nothing was changed."""

    default_code = "archive_conflict"


# ---- jobs --------------------------------------------------------------------------------------


class JobGoneError(ExecdError, LookupError):
    """No such job: removed, never started, or its id now names another one.

    Attributes:
        id: The job's id.
    """

    default_code = "job_not_found"

    def __init__(
        self,
        message: str,
        *,
        job_id: str = "",
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        """Say which job is gone. The client makes these.

        Args:
            message: What happened.
            job_id: The job's id, kept as ``id``.
            code: The sandbox's word for it.
            status: The HTTP status of the answer.
            retry_after: Seconds to wait.
        """
        self.id: Final = job_id
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class _JobConflictError(ConflictError):
    def __init__(
        self,
        message: str,
        *,
        job_id: str = "",
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        """Say which job is in the way. The client makes these.

        Args:
            message: What happened.
            job_id: The job's id, kept as ``id``.
            code: The sandbox's word for it.
            status: The HTTP status of the answer.
            retry_after: Seconds to wait.
        """
        self.id: Final = job_id
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class JobExistsError(_JobConflictError):
    """A job with this id is there already.

    Attributes:
        id: The job's id.
    """

    default_code = "job_exists"


class KeyConflictError(_JobConflictError):
    """The idempotency key was used for another command or id. Nothing started.

    Attributes:
        id: The job's id.
    """

    default_code = "key_conflict"


class JobRunningError(_JobConflictError):
    """``remove`` of a running job: kill it first.

    Attributes:
        id: The job's id.
    """

    default_code = "job_running"


class SurvivorsError(ConflictError):
    """Processes outlived the stop, so the job is kept.

    Attributes:
        survivors: Each as (job id, pids).
    """

    default_code = "survivors"

    def __init__(
        self,
        message: str,
        *,
        survivors: tuple[tuple[str, tuple[int, ...]], ...] = (),
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.survivors: Final = survivors
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class StdinClosedError(ConflictError):
    """The job takes no more input: never opened, closed, or its terminal hung up.

    Attributes:
        written: How much it took, or ``None`` when the sandbox did not say.
    """

    default_code = "stdin_closed"

    def __init__(
        self,
        message: str,
        *,
        written: int | None = None,
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.written: Final = written
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class StdinGapError(ConflictError):
    """A positional write waited for the bytes before it, which never came.

    Attributes:
        written: How much the job has taken, or ``None``.
    """

    default_code = "gap"

    def __init__(
        self,
        message: str,
        *,
        written: int | None = None,
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.written: Final = written
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class StdinTakenError(ConflictError):
    """Another writer took the job's stdin. Nothing more of this write lands.

    Another handle or process wrote to it after losing track of an earlier write. The next ``write``
    of this handle takes the stream back.

    Attributes:
        written: How many bytes of this write the job is known to have taken.
        position: How much the job has taken in all, the other writer's included, or ``None``.
    """

    default_code = "stale_writer"

    def __init__(
        self,
        message: str,
        *,
        written: int = 0,
        position: int | None = None,
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.written: Final = written
        self.position: Final = position
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class TerminalStalledError(ExecdError):
    """The terminal is not being read. The bytes past ``written`` may still land.

    Attributes:
        written: How much the job has taken, or ``None``.
    """

    default_code = "terminal_stalled"

    def __init__(
        self,
        message: str,
        *,
        written: int | None = None,
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.written: Final = written
        super().__init__(message, code=code, status=status, retry_after=retry_after)


class StdinTimeoutError(ExecdError, TimeoutError):
    """A stdin write passed its limit.

    Attributes:
        written: How many bytes of this write the job took.
    """

    default_code = "stdin_timeout"

    def __init__(self, message: str, *, written: int) -> None:
        self.written: Final = written
        super().__init__(message)


class JobFailedError(ExecdError):
    """``check`` was set and the job did not exit 0.

    Attributes:
        id: The job's id.
        end: How it ended.
        output: With ``collect``, what was read; otherwise empty.
    """

    default_code = "job_failed"

    def __init__(
        self, *, job_id: str, end: JobEnd, output: bytes = b"", stderr: bytes = b""
    ) -> None:
        """Say how the job ended. The client makes these.

        Args:
            job_id: The job's id, kept as ``id``.
            end: How it ended.
            output: What was collected.
            stderr: The end of it goes into the note.
        """
        self.id: Final = job_id
        self.end: Final = end
        self.output: Final = output
        self._stderr = stderr[-400:]
        super().__init__(f"job {job_id} {_end_text(end)}")

    def _details(self) -> list[str]:
        from .models import JobExited

        code = [f"exit code: {self.end.exit_code}"] if isinstance(self.end, JobExited) else []
        return [*code, *_tail(self._stderr)]


def _end_text(end: JobEnd) -> str:
    from .models import JobExited, JobKilled

    if isinstance(end, JobExited):
        return f"exited with code {end.exit_code}"
    if isinstance(end, JobKilled):
        return f"was killed by signal {end.signal}"
    return "was lost (how it ended is unknown)"


class EndedBeforeOutputError(ConflictError):
    """``wait_for_output``: the job ended and the pattern was not found.

    With ``dropped`` bytes, or a lost job, it may have been printed.

    Attributes:
        id: The job's id.
        end: How the job ended.
        output: The end of what was read.
        dropped: Bytes lost before they could be read.
    """

    default_code = "ended_before_output"

    def __init__(self, *, job_id: str, what: str, end: JobEnd, output: str, dropped: int) -> None:
        """Say what was waited for. The client makes these.

        Args:
            job_id: The job's id, kept as ``id``.
            what: The pattern, as shown in the message.
            end: How it ended.
            output: The end of what was read.
            dropped: Bytes lost before they could be read.
        """
        from .models import JobLost

        message = f"job {job_id} {_end_text(end)}"
        if dropped:
            message += f"; {what} was not in the output still kept, and {dropped} bytes were dropped, so it may have been printed"
        elif isinstance(end, JobLost):
            message += f"; {what} was not in the output that was read, and it may have been printed"
        else:
            message += f" without printing {what}"
        self.id: Final = job_id
        self.end: Final = end
        self.output: Final = output
        self.dropped: Final = dropped
        super().__init__(message)


# ---- a refusal -> an error ---------------------------------------------------------------------

#: Every code of execd's ``/v1`` (the test compares with openapi.json), and those of its job table.
CODES: Final[Mapping[str, type[ExecdError]]] = {
    "archive_conflict": ArchiveConflictError,
    "conflict": ConflictError,
    "cursor_query_mismatch": InvalidRequestError,
    "directory_not_empty": ConflictError,
    "disk_full": DiskFullError,
    "forbidden": AuthError,
    "gap": StdinGapError,
    "internal_error": RemoteIOError,
    "invalid_archive": InvalidRequestError,
    "invalid_framing": InvalidRequestError,
    "invalid_idempotency_key": InvalidRequestError,
    "invalid_job_id": InvalidRequestError,
    "invalid_job_name": InvalidRequestError,
    "invalid_notify": InvalidRequestError,
    "invalid_pty": InvalidRequestError,
    "invalid_query": InvalidQueryError,
    "invalid_request": InvalidRequestError,
    "invalid_retain_bytes": InvalidRequestError,
    "io_error": RemoteIOError,
    "is_directory": RemoteIsADirectoryError,
    "job_ended": ConflictError,
    "job_exists": JobExistsError,
    "job_not_found": JobGoneError,
    "job_starting": ConflictError,
    "key_conflict": KeyConflictError,
    "mark_mismatch": JobGoneError,
    "missing_path": RemoteFileNotFoundError,
    "missing_scope": InvalidRequestError,
    "name_taken": ConflictError,
    "no_stdin": StdinClosedError,
    "no_terminal": ConflictError,
    "no_terminal_free": BusyError,
    "not_a_directory": RemoteNotADirectoryError,
    "not_found": RemoteFileNotFoundError,
    "not_implemented": NotOfferedError,
    "output_too_large": TooLargeError,
    "overloaded": BusyError,
    "path_stuck": BusyError,
    "permission_denied": PermissionDeniedError,
    "precondition_failed": PreconditionFailedError,
    "range_not_satisfiable": InvalidRequestError,
    "request_timeout": RequestTimeoutError,
    "retain_over_budget": ConflictError,
    "retiring": BusyError,
    "search_busy": SearchBusyError,
    "spawn_failed": SpawnFailedError,
    "stale_writer": StdinTakenError,
    "stdin_closed": StdinClosedError,
    "survivors": SurvivorsError,
    "terminal_has_no_eof": InvalidRequestError,
    "terminal_hung_up": StdinClosedError,
    "terminal_stalled": TerminalStalledError,
    "too_large": TooLargeError,
    "too_many_writes": BusyError,
    "unauthorized": AuthError,
    "unknown_field": InvalidRequestError,
    "unsupported_signal": InvalidRequestError,
}

#: The sandbox sends no hint: what to do next, for the codes where there is something to do.
_HINTS: Final[Mapping[str, str]] = {
    "connect": "Nothing was sent: check the URL, then send it again.",
    "directory_not_empty": "Delete it with recursive set.",
    "disk_full": "Free disk space in the sandbox.",
    "ended_before_output": "Read `end` and `output` to see why the job stopped.",
    "gap": "Send the bytes from `written` first.",
    "invalid_retain_bytes": "retain_bytes is at least 8 MiB.",
    "job_exists": "Pick another id, or remove the job first.",
    "job_not_found": "The job was removed or never started: list the jobs.",
    "key_conflict": "Use a new idempotency key for a different command or id.",
    "name_taken": "Kill the job that holds the name, or pick another name.",
    "no_stdin": "Start the job with stdin open.",
    "no_terminal_free": "Wait, then send it again.",
    "overloaded": "Wait for retry_after, then send it again.",
    "request_timeout": "The outcome is unknown: check what happened before retrying.",
    "retain_over_budget": "Ask for fewer retain_bytes, or remove running jobs.",
    "retiring": "Wait for retry_after, then send it again.",
    "search_busy": "Another log search is running: try again.",
    "stale_writer": "Stop, or write again to take the stream back.",
    "stdin_closed": "Start the job with stdin open, and write before closing it.",
    "too_large": "The command ran. Narrow its output instead of running it again.",
    "too_many_writes": "Wait for earlier writes, then send it again.",
    "transport": "The outcome is unknown: check what happened before retrying.",
    "unauthorized": "Check the token.",
    "wait_timeout": "The job runs on: wait again, or kill it.",
}


class _Survivor(msgspec.Struct):
    id: str
    pids: list[int]


class _Said(msgspec.Struct):
    """The members of a ``/v1`` error this client reads."""

    code: str
    message: str = ""
    written: int | None = None
    at: int | None = None
    survivors: list[_Survivor] | None = None
    applied: list[str] | None = None
    not_applied: list[str] | None = None


class _Body(msgspec.Struct):
    error: _Said


_BODY: Final = msgspec.json.Decoder(_Body)


def from_elsewhere(error: ExecdError) -> bool:
    """Whether ``error`` is a 404 that execd did not give.

    execd's own always has a code. One without is from what stands in front of the sandbox, and says
    nothing about a file or a job: only that the address leads to no sandbox.

    Args:
        error: The error of an answer.

    Returns:
        ``True`` for such a 404.
    """
    return error.status == 404 and error.api_code == "endpoint"


def refusal(status: int, body: bytes, *, what: str, retry_after: float | None = None) -> ExecdError:
    """The error of an answer that refused.

    Args:
        status: The HTTP status.
        body: The answer's body.
        what: Names the request.
        retry_after: Seconds to wait, from the answer.

    Returns:
        The error to raise.
    """
    try:
        said = _BODY.decode(body).error
    except UNREADABLE:
        # A proxy's own page.
        said = _Said(code="", message=body[:400].decode("utf-8", "replace").strip())
    code = said.code
    if not code:
        if status in (401, 403):
            code = "unauthorized"
        elif status == 405:
            code = "not_implemented"
        else:
            code = "endpoint"
        if status == 404:
            # A page for a browser, of no use in an error.
            said.message = "no sandbox answers at this address"
    message = f"{what} returned {status}" + (f": {said.message[:400]}" if said.message else "")
    cls: type[ExecdError] = CODES.get(code, EndpointError)
    if cls is EndpointError and status in (401, 403):
        cls = AuthError
    elif cls is EndpointError and status == 422 and "cap" in said.message:
        # The older exec protocol's answer for output over the cap, which a front may still give.
        cls = TooLargeError
    if said.applied is not None and said.not_applied is not None:
        return PartialUploadError(
            message,
            applied=tuple(said.applied),
            not_applied=tuple(said.not_applied),
            code=code,
            status=status,
        )
    if cls is SurvivorsError:
        survivors = tuple((s.id, tuple(s.pids)) for s in said.survivors or ())
        return SurvivorsError(
            message, survivors=survivors, code=code, status=status, retry_after=retry_after
        )
    if cls is InvalidQueryError:
        return InvalidQueryError(
            message, at=said.at, code=code, status=status, retry_after=retry_after
        )
    if cls is StdinClosedError:
        return StdinClosedError(message, written=said.written, code=code, status=status)
    if cls is StdinTakenError:
        return StdinTakenError(message, position=said.written, code=code, status=status)
    if cls is StdinGapError:
        return StdinGapError(message, written=said.written, code=code, status=status)
    if cls is TerminalStalledError:
        return TerminalStalledError(
            message, written=said.written, code=code, status=status, retry_after=retry_after
        )
    return cls(message, code=code, status=status, retry_after=retry_after)
