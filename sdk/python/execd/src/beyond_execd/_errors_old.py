"""Errors. Every failure is a :class:`SandboxError` carrying the spec's error ``kind``."""

from __future__ import annotations

import builtins
import json
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from ._models_old import JobEnd


class SandboxError(Exception):
    """Base class. ``kind`` is a name from the error vocabulary of FILES-OVER-EXEC.md section 3."""

    kind: str = "io"
    #: The server's ``Retry-After`` in whole seconds, for a refusal that carried one; 0 otherwise.
    retry_after_s: int = 0

    def __init__(self, detail: str = "", *, status: int | None = None) -> None:
        super().__init__(detail)
        self.detail = detail
        #: The HTTP status, for errors that came from a non-2xx answer.
        self.status = status
        self._code: str | None = None
        self._hint: str | None = None
        #: The status of the answer that refused, when there was one (see :func:`with_answer`).
        self._answered: int | None = None

    def _cause(self) -> SandboxError | None:
        """The error this one was made from (``raise ... from``), whose fields it keeps."""
        return self.__cause__ if isinstance(self.__cause__, SandboxError) else None

    @property
    def code(self) -> str:
        """A stable name of what went wrong, to branch on: the sandbox's own code when it answered with one
        (``job_exists``, ``name_taken``, ...), else this error's :attr:`kind`."""
        cause = self._cause()
        return self._code or (cause.code if cause else self.kind)

    @property
    def hint(self) -> str | None:
        """What to do next, when there is something to say."""
        cause = self._cause()
        return self._hint or (cause.hint if cause else None) or _HINTS.get(self.code)

    @property
    def retryable(self) -> bool:
        """Whether sending the same request again is safe and may work: the sandbox said it did nothing (429,
        503), or the connection was never made. False when the outcome is unknown, so a command is never run
        twice on this word."""
        if self._answered is not None:
            return self._answered in (429, 503)
        cause = self._cause()
        return cause.retryable if cause else False

    def __str__(self) -> str:
        return f"{self.kind}: {self.detail}" if self.detail else self.kind


E = TypeVar("E", bound=SandboxError)

#: The RPC's refusal sentences (execd's ``Refused`` table), each with the ``/v1`` code of the same refusal.
_SENTENCES: tuple[tuple[str, str], ...] = (
    ("no such job", "job_not_found"),
    ("bad job id", "invalid_job_id"),
    ("bad job name", "invalid_job_name"),
    ("pty: ", "invalid_pty"),
    ("bad idempotency key", "invalid_idempotency_key"),
    ("retain_bytes: an integer", "invalid_retain_bytes"),
    ("retain_bytes: the running jobs", "retain_over_budget"),
    ("a running job has the name", "name_taken"),
    ("unsupported signal", "unsupported_signal"),
    ("refused notify", "invalid_notify"),
    ("the key was used", "key_conflict"),
    ("the job exists", "job_exists"),
    ("stdin is closed", "stdin_closed"),
    ("the job has no stdin", "no_stdin"),
    ("the terminal hung up", "terminal_hung_up"),
    ("the job has no terminal", "no_terminal"),
    ("the job has ended", "job_ended"),
    ("the terminal's keeper is not reading", "terminal_stalled"),
    ("the job has not started yet", "job_starting"),
    ("write too large", "too_large"),
    ("too many writes", "too_many_writes"),
    ("no pseudo-terminal is free", "no_terminal_free"),
)

#: The sandbox sends no hint, so the client says what to do next for the codes where there is something to do.
_HINTS: dict[str, str] = {
    "ended_before_output": "Read `end` and `output` to see why the job stopped.",
    "job_exists": "Pick another id, or remove the job first.",
    "name_taken": "Kill the job that holds the name, or pick another name.",
    "key_conflict": "Use a new idempotency key for a different command or id.",
    "retain_over_budget": "Ask for fewer retain_bytes, or remove running jobs.",
    "invalid_retain_bytes": "retain_bytes is at least 8 MiB.",
    "directory_not_empty": "Delete it with recursive set.",
    "job_not_found": "The job was removed or never started: list the jobs.",
    "stdin_closed": "Start the job with stdin open, and write before closing it.",
    "no_stdin": "Start the job with stdin open.",
    "gap": "Send the bytes from `written` first.",
    "disk_full": "Free disk space in the sandbox.",
    "too_large": "The command ran. Narrow its output instead of running it again.",
    "too_many_writes": "Wait for earlier writes, then send it again.",
    "no_terminal_free": "Wait, then send it again.",
    "search_busy": "Another log search is running: try again.",
    "overloaded": "Wait for Retry-After, then send it again.",
    "retiring": "Wait for Retry-After, then send it again.",
    "unauthorized": "Check the token.",
    "auth": "Check the token.",
    "transport": "The outcome is unknown: check what happened before retrying.",
    "timeout": "The outcome is unknown: check what happened before retrying.",
}


def with_answer(error: E, status: int, body: str, retry_after_s: int = 0) -> E:
    """``error``, carrying what the answer with this status and body said: its ``code`` (``/v1`` puts it in
    ``error.code``, the RPC in ``code``, and for the rest the RPC's sentence, which is its contract, names it),
    a ``hint`` and ``Retry-After``."""
    code: str | None = None
    hint: str | None = None
    said = ""
    try:
        v = json.loads(body)
    except ValueError:
        v, said = None, body.strip()
    if isinstance(v, dict):
        inner = v.get("error")
        holder = inner if isinstance(inner, dict) else v
        if isinstance(holder.get("code"), str):
            code = holder["code"]
        if isinstance(holder.get("hint"), str):
            hint = holder["hint"]
        if isinstance(inner, str):
            said = inner
    if code is None:
        code = (
            "gap"
            if said == "gap"
            else next((c for start, c in _SENTENCES if said.startswith(start)), None)
        )
    if code is None and status == 401:
        code = "unauthorized"
    error._code, error._hint, error._answered = code, hint, status
    error.retry_after_s = retry_after_s
    return error


# A command ran and failed (section 3.3).
class NotFoundError(SandboxError):
    kind = "not_found"


class IsDirectoryError(SandboxError):
    kind = "is_directory"


class NotADirectoryError(SandboxError):
    kind = "not_a_directory"


class PermissionDeniedError(SandboxError):
    kind = "permission_denied"


class IoError(SandboxError):
    kind = "io"


# The request or the caller.
class InvalidQueryError(SandboxError):
    kind = "invalid_query"
    #: Where a log query goes wrong, when the sandbox is sure: an index into the ``query`` you sent (``query[at:]``).
    at: int | None = None

    def __init__(
        self, detail: str = "", *, status: int | None = None, at: int | None = None
    ) -> None:
        super().__init__(detail, status=status)
        self.at = at


class ConflictError(SandboxError):
    kind = "conflict"


class InvalidRequestError(SandboxError):
    kind = "invalid_request"


# The transport (section 3.2).
class TooLargeError(SandboxError):
    kind = "too_large"


class AuthError(SandboxError):
    kind = "auth"


class TimeoutError(SandboxError, builtins.TimeoutError):
    kind = "timeout"


class TransportError(SandboxError):
    kind = "transport"


class ConnectError(TransportError):
    """The connection was never made: refused, no route, or the name did not resolve. Nothing was sent, so
    nothing happened. (A ``TransportError``: a caller that catches that keeps working.)"""

    @property
    def retryable(self) -> bool:
        return True

    @property
    def hint(self) -> str | None:
        return "Nothing was sent: check the URL, then send it again."


class ProtocolError(SandboxError):
    kind = "protocol"


class EndpointError(SandboxError):
    kind = "endpoint"


class SearchBusyError(EndpointError):
    """Other log searches held the sandbox's one search turn for longer than ``busy_timeout_ms`` (they run one at a
    time). Nothing was lost: read again, from ``cursor`` when there is one."""


class NotOfferedError(SandboxError):
    """The endpoint or transport lacks the capability (no stream, no jobs, …)."""

    kind = "not_offered"


# Job conditions: finer types of the kinds above, so ``except NotFoundError`` keeps working.
class JobGoneError(NotFoundError):
    """The job does not exist or was removed: ``attach`` answered 404, or ``read`` said ``gone``.
    Also a stdin ``write``, ``keep`` or ``seen`` to a job that is not there."""

    def __init__(self, detail: str = "", *, id: str = "", status: int | None = None) -> None:  # noqa: A002
        super().__init__(detail, status=status)
        self.id = id


class SandboxGoneError(NotFoundError):
    """The sandbox no longer exists, and the backend itself said so (the client kernel's ``SandboxGone``): a job
    handle ends with this and with nothing less. An unreachable or refusing endpoint never ends a handle; only that
    answer does."""


class SessionEndedError(NotFoundError):
    """The session has ended, and the front said so (the client kernel's ``SessionEnded``): the job's sandbox went
    with it."""


class JobExistsError(ConflictError):
    """``start`` of an id that already exists in the scope (409). The first job is left alone."""

    def __init__(self, detail: str = "", *, id: str = "", status: int | None = None) -> None:  # noqa: A002
        super().__init__(detail, status=status)
        self.id = id


class KeyConflictError(ConflictError):
    """``start`` whose idempotency key was already used for another command or under another id (409
    ``key_conflict``): the id is part of what the call asked for. Nothing started."""

    def __init__(self, detail: str = "", *, id: str = "", status: int | None = None) -> None:  # noqa: A002
        super().__init__(detail, status=status)
        self.id = id


class JobRunningError(ConflictError):
    """``remove`` of a job that is still running: kill it first."""

    def __init__(self, detail: str = "", *, id: str = "", status: int | None = None) -> None:  # noqa: A002
        super().__init__(detail, status=status)
        self.id = id


class OutputLostError(SandboxError):
    """Output was lost (past the sandbox's retained window) and the caller asked for ``gaps="error"``.
    ``bytes`` is how much, ``offset`` where the loss was found."""

    kind = "output_lost"

    def __init__(self, detail: str = "", *, bytes: int = 0, offset: int = 0) -> None:  # noqa: A002
        super().__init__(detail)
        self.bytes = bytes
        self.offset = offset


def _end_text(end: JobEnd) -> str:
    if end.type == "exited":
        return f"exited with code {end.exit_code}"
    if end.type == "killed":
        return f"was killed by {end.signal}"
    return "was lost (how it ended is unknown)"


class EndedBeforeOutputError(ConflictError):
    """``wait_for_output``: the job ended and the text was not found. ``end`` is how it ended, ``output`` the end of
    what was read (up to 4096 characters) and ``dropped`` the bytes that were lost and so never searched: with
    any, or with a lost end, the text may have been printed."""

    def __init__(self, *, id: str, what: str, end: JobEnd, output: str, dropped: int) -> None:  # noqa: A002
        if dropped:
            detail = (
                f"job {id} {_end_text(end)}; {what} was not in the output that was still kept, and {dropped} "
                "bytes were dropped, so it may have been printed"
            )
        elif end.type == "lost":
            detail = f"job {id} {_end_text(end)}; {what} was not in the output that was read, and it may have been printed"
        else:
            detail = f"job {id} {_end_text(end)} without printing {what}"
        super().__init__(detail)
        self.id = id
        self.end = end
        self.output = output
        self.dropped = dropped

    @property
    def code(self) -> str:
        return "ended_before_output"


class DiskFullError(IoError):
    """``start`` refused because the sandbox's disk is full (507): no room for the job's output."""


class StdinClosedError(ConflictError):
    """A stdin ``write`` the job cannot take (409): ``reason`` is ``"never_opened"`` (started without
    ``stdin_open``) or ``"closed"`` (EOF sent, the job ended or its reader left) or ``"hung_up"`` (a terminal's keeper is gone). Retrying cannot
    succeed. ``written`` is the stream's length applied so far, when the endpoint says."""

    def __init__(
        self,
        detail: str = "",
        *,
        reason: str = "closed",
        written: int | None = None,
        status: int | None = None,
    ) -> None:
        super().__init__(detail, status=status)
        self.reason = reason
        self.written = written


class StdinGapError(ConflictError):
    """A positional stdin ``write`` waited for the bytes before it and they never came (409 ``gap``).
    Writing the missing bytes first, then this one again, succeeds."""

    def __init__(
        self, detail: str = "", *, written: int | None = None, status: int | None = None
    ) -> None:
        super().__init__(detail, status=status)
        self.written = written


_BY_KIND: dict[str, type[SandboxError]] = {
    cls.kind: cls
    for cls in (
        NotFoundError,
        IsDirectoryError,
        NotADirectoryError,
        PermissionDeniedError,
        IoError,
        InvalidQueryError,
        ConflictError,
        InvalidRequestError,
        TooLargeError,
        AuthError,
        TimeoutError,
        TransportError,
        ProtocolError,
        EndpointError,
        NotOfferedError,
        OutputLostError,
    )
}


def error_for(kind: str, detail: str) -> SandboxError:
    """The exception class of ``kind``, for code that has only the name."""
    return _BY_KIND.get(kind, IoError)(detail)


def classify_stderr(detail: str) -> SandboxError:
    """FILES-OVER-EXEC.md 3.3: the kind of a command that ran and failed, from its stderr."""
    low = detail.lower()
    if (
        "no such file or directory" in low
        or "directory nonexistent" in low
        or "nonexistent directory" in low
    ):
        return NotFoundError(detail)
    if "is a directory" in low:
        return IsDirectoryError(detail)
    if "not a directory" in low:
        return NotADirectoryError(detail)
    if "permission denied" in low:
        return PermissionDeniedError(detail)
    return IoError(detail)
