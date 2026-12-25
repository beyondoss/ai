"""Errors. Every failure of this package is an ``ExecdError``; ``code`` says what went wrong.

Where Python has the same idea, the class is that too: a missing file is also ``FileNotFoundError``,
a time limit also ``TimeoutError``. A local file's own ``OSError`` is raised as it is.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Final, Self, TypeVar

import msgspec

E = TypeVar("E", bound="ExecdError")

if TYPE_CHECKING:
    from .models import ExecResult, JobEnd

#: What reading a hostile answer can raise: each is a ``ProtocolError``, never itself.
UNREADABLE: Final = (msgspec.MsgspecError, UnicodeError, RecursionError, OverflowError)


class ExecdError(Exception):
    """Base class."""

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
        super().__init__(message)
        self.message = message
        #: A stable name of what went wrong, to branch on.
        self.code: str = self.default_code if code is None else code
        #: The HTTP status of the answer that refused, when one did.
        self.status = status
        #: What to do next, when there is something to say.
        self.hint: str | None = _HINTS.get(self.code) if hint is None else hint
        #: Seconds the sandbox asked to wait.
        self.retry_after = retry_after
        #: A streamed body never left whole, so the sandbox cannot have applied it.
        self.nothing_written = nothing_written
        if self.hint:
            # A traceback that nobody caught says what to do.
            self.add_note(f"hint: {self.hint}")

    @property
    def retryable(self) -> bool:
        """Sending the same request again is safe and may work: the sandbox said it did nothing (429,
        503), or no connection was made. False when the outcome is unknown."""
        return self.status in (429, 503)

    def __str__(self) -> str:
        return f"{self.code}: {self.message}"

    def unwritten(self) -> Self:
        """A copy that says ``nothing_written``."""
        state = {**self.__dict__, "nothing_written": True}
        return _rebuild(type(self), self.args, state)

    def __reduce__(self) -> tuple[object, ...]:
        # Every subclass pickles, whatever its `__init__` takes.
        return (_rebuild, (type(self), self.args, dict(self.__dict__)))


def _rebuild(cls: type[E], args: tuple[object, ...], state: Mapping[str, object]) -> E:
    error = cls.__new__(cls)
    error.args = args
    error.__dict__.update(state)
    return error


# ---- the connection ----------------------------------------------------------------------------


class TransportError(ExecdError, ConnectionError):
    """The connection broke or went silent. What the sandbox did is not known."""

    default_code = "transport"


class ConnectError(TransportError):
    """No connection was made: nothing was sent, so nothing happened."""

    default_code = "connect"

    @property
    def retryable(self) -> bool:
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
    default_code = "unauthorized"


class BusyError(ExecdError):
    """Nothing was done: wait ``retry_after`` and send it again."""

    default_code = "overloaded"


class SearchBusyError(BusyError):
    """Other log searches held the sandbox's one search turn."""

    default_code = "search_busy"


class SandboxGoneError(ExecdError):
    """The sandbox no longer exists, and the backend itself said so."""

    default_code = "sandbox_gone"


class SessionEndedError(ExecdError):
    """The session has ended, and the sandbox with it."""

    default_code = "session_ended"


# ---- commands ----------------------------------------------------------------------------------


class CommandFailedError(ExecdError):
    """``check``: the command did not exit 0 in time. ``result`` is what it said."""

    default_code = "command_failed"

    def __init__(self, result: ExecResult) -> None:
        how = "ran past its time limit" if result.timed_out else f"exited {result.exit_code}"
        last = result.stderr[-400:].decode("utf-8", "replace").strip()
        super().__init__(f"{result.argv[0]!r} {how}" + (f": {last}" if last else ""))
        self.result = result


class SpawnFailedError(ExecdError):
    default_code = "spawn_failed"


class WaitTimeoutError(ExecdError, TimeoutError):
    """A wait passed its limit. The job runs on."""

    default_code = "wait_timeout"


class TooLargeError(ExecdError):
    default_code = "too_large"


class OutputTooLargeError(TooLargeError):
    """A job's output passed the limit of ``collect``. It carries what was read; the job is untouched."""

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
        super().__init__(message)
        self.output = output
        self.stdout = stdout
        self.stderr = stderr
        self.dropped = dropped


class OutputLostError(ExecdError):
    """Output was lost before it was read, and the caller asked for that to be an error."""

    default_code = "output_lost"

    def __init__(self, message: str, *, dropped: int, offset: int) -> None:
        super().__init__(message)
        self.dropped = dropped
        self.offset = offset


# ---- the request -------------------------------------------------------------------------------


class InvalidRequestError(ExecdError, ValueError):
    default_code = "invalid_request"


class InvalidQueryError(InvalidRequestError):
    """A pattern, glob or log query was refused. ``at`` is where in it, when that is certain."""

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
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.at = at


# ---- files -------------------------------------------------------------------------------------


class RemoteFileNotFoundError(ExecdError, FileNotFoundError):
    default_code = "not_found"


class RemoteIsADirectoryError(ExecdError, IsADirectoryError):
    default_code = "is_directory"


class RemoteNotADirectoryError(ExecdError, NotADirectoryError):
    default_code = "not_a_directory"


class PermissionDeniedError(ExecdError, PermissionError):
    default_code = "permission_denied"


class RemoteIOError(ExecdError, OSError):
    default_code = "internal_error"


class DiskFullError(RemoteIOError):
    default_code = "disk_full"


class PartialUploadError(RemoteIOError):
    """An upload failed while it was applied: ``applied`` paths are in place, ``not_applied`` are not."""

    def __init__(
        self,
        message: str,
        *,
        applied: tuple[str, ...],
        not_applied: tuple[str, ...],
        code: str | None = None,
        status: int | None = None,
    ) -> None:
        super().__init__(message, code=code, status=status)
        self.applied = applied
        self.not_applied = not_applied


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
    """No such job: removed, never started, or its id now names another one."""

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
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.id = job_id


class _JobConflict(ConflictError):
    def __init__(
        self,
        message: str,
        *,
        job_id: str = "",
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.id = job_id


class JobExistsError(_JobConflict):
    default_code = "job_exists"


class KeyConflictError(_JobConflict):
    """The idempotency key was used for another command or id. Nothing started."""

    default_code = "key_conflict"


class JobRunningError(_JobConflict):
    """``remove`` of a running job: kill it first."""

    default_code = "job_running"


class SurvivorsError(ConflictError):
    """Processes outlived the stop, so the job is kept. ``survivors`` are (job id, pids)."""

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
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.survivors = survivors


class StdinClosedError(ConflictError):
    """The job takes no more input: never opened (``no_stdin``), closed, or its terminal hung up.
    ``written`` is how much it took, when the sandbox says."""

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
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.written = written


class StdinGapError(ConflictError):
    """A positional write waited for the bytes before it, which never came. ``written`` were taken."""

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
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.written = written


class TerminalStalledError(ExecdError):
    """The terminal is not being read. The bytes past ``written`` may still land."""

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
        super().__init__(message, code=code, status=status, retry_after=retry_after)
        self.written = written


class StdinTimeoutError(ExecdError, TimeoutError):
    """A stdin write passed its limit. The job took ``written`` bytes of it."""

    default_code = "stdin_timeout"

    def __init__(self, message: str, *, written: int) -> None:
        super().__init__(message)
        self.written = written


class JobFailedError(ExecdError):
    """``check``: the job did not exit 0."""

    default_code = "job_failed"

    def __init__(self, *, job_id: str, end: JobEnd, output: bytes = b"") -> None:
        super().__init__(f"job {job_id} {_end_text(end)}")
        self.id = job_id
        self.end = end
        #: With ``collect``: what was read.
        self.output = output


def _end_text(end: JobEnd) -> str:
    from .models import JobExited, JobKilled

    if isinstance(end, JobExited):
        return f"exited with code {end.exit_code}"
    if isinstance(end, JobKilled):
        return f"was killed by signal {end.signal}"
    return "was lost (how it ended is unknown)"


class EndedBeforeOutputError(ConflictError):
    """``wait_for_output``: the job ended and the text was not found. ``output`` is the end of what was
    read; with ``dropped`` bytes, or a lost job, the text may have been printed."""

    default_code = "ended_before_output"

    def __init__(self, *, job_id: str, what: str, end: JobEnd, output: str, dropped: int) -> None:
        from .models import JobLost

        message = f"job {job_id} {_end_text(end)}"
        if dropped:
            message += f"; {what} was not in the output still kept, and {dropped} bytes were dropped, so it may have been printed"
        elif isinstance(end, JobLost):
            message += f"; {what} was not in the output that was read, and it may have been printed"
        else:
            message += f" without printing {what}"
        super().__init__(message)
        self.id = job_id
        self.end = end
        self.output = output
        self.dropped = dropped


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


def refusal(status: int, body: bytes, *, what: str, retry_after: float | None = None) -> ExecdError:
    """The error of an answer that refused. ``what`` names the request."""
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
    if cls is StdinGapError:
        return StdinGapError(message, written=said.written, code=code, status=status)
    if cls is TerminalStalledError:
        return TerminalStalledError(
            message, written=said.written, code=code, status=status, retry_after=retry_after
        )
    return cls(message, code=code, status=status, retry_after=retry_after)
