"""The job handle's value logic, shared by the sync and the async handle: shaping the kernel's frames into
:class:`~beyond_sandbox.Chunk` s and a :class:`~beyond_sandbox.JobEnd`, a wire job into a
:class:`~beyond_sandbox.JobInfo`, and the cursor. It makes no decision about reaching the job: that is the
kernel's (``_held.py``)."""

from __future__ import annotations

import codecs
from datetime import datetime, timezone
from typing import Any, Literal

from . import _kernel as K
from .errors import InvalidRequestError, OutputLostError
from .models import (
    Chunk,
    JobEnd,
    JobEndFrame,
    JobExited,
    JobGap,
    JobInfo,
    JobInfoWire,
    JobKilled,
    JobLost,
    JobOutput,
    Pty,
)

#: The Linux signal names. The sandbox is Linux whatever the client is.
_SIGNALS = {
    1: "SIGHUP", 2: "SIGINT", 3: "SIGQUIT", 4: "SIGILL", 5: "SIGTRAP", 6: "SIGABRT", 7: "SIGBUS",
    8: "SIGFPE", 9: "SIGKILL", 10: "SIGUSR1", 11: "SIGSEGV", 12: "SIGUSR2", 13: "SIGPIPE",
    14: "SIGALRM", 15: "SIGTERM", 16: "SIGSTKFLT", 17: "SIGCHLD", 18: "SIGCONT", 19: "SIGSTOP",
    20: "SIGTSTP", 21: "SIGTTIN", 22: "SIGTTOU", 23: "SIGURG", 24: "SIGXCPU", 25: "SIGXFSZ",
    26: "SIGVTALRM", 27: "SIGPROF", 28: "SIGWINCH", 29: "SIGIO", 30: "SIGPWR", 31: "SIGSYS",
}  # fmt: skip


def signal_name(n: int) -> str:
    """The Linux name of signal ``n``."""
    return _SIGNALS.get(n, f"SIG{n}")


def _at(seconds: int | None) -> datetime | None:
    return None if not seconds else datetime.fromtimestamp(seconds, tz=timezone.utc)


#: execd's status for a job whose end nobody saw: no exit status is negative.
_LOST_CODE = -1


def _end(status: int, signal: int | None, ended: int | None) -> JobEnd:
    at = _at(ended)
    if signal is not None:
        return JobKilled(signal_name(signal), status, at)
    return JobLost(at) if status == _LOST_CODE else JobExited(status, status, at)


def end_of(frame: JobEndFrame) -> JobEnd:
    return _end(frame.code, frame.signal, frame.ended)


def info_of(w: JobInfoWire) -> JobInfo:
    end: JobEnd | None = None
    if w.state == "lost":
        end = JobLost(_at(w.ended))
    elif w.code is not None:
        end = _end(w.code, w.signal, w.ended)
    return JobInfo(
        id=w.id,
        state="lost" if w.state == "gone" else w.state,
        mark=w.mark,
        command=w.command,
        args=tuple(w.args),
        label=w.label,
        pty=Pty(w.pty.cols, w.pty.rows) if w.pty is not None else None,
        end=end,
        started_at=datetime.fromtimestamp(w.started, tz=timezone.utc),
        ended_at=datetime.fromtimestamp(w.ended, tz=timezone.utc) if w.ended else None,
        kept=w.kept,
        num=w.num,
        kind=w.kind,
        seen=w.seen,
        output_end=w.output_end,
        output_start=w.output_start,
        name=w.name,
        run=w.run,
    )


class Shaper:
    """Frames in, chunks out: one per output frame, with the gap before it, and one decoder per stream for text."""

    def __init__(self, text: bool, gaps: Literal["report", "error"], pty: bool, position: int):
        self.position = position
        self.end: JobEnd | None = None
        self._gaps = gaps
        self._pty = pty
        self._dropped = 0
        self._dec = (
            {
                False: codecs.getincrementaldecoder("utf-8")(errors="replace"),
                True: codecs.getincrementaldecoder("utf-8")(errors="replace"),
            }
            if text
            else None
        )

    def _stream(self, stderr: bool) -> Literal["stdout", "stderr", "pty"]:
        return "pty" if self._pty else ("stderr" if stderr else "stdout")

    def take(self, ev: Any) -> list[Chunk]:
        """What this frame delivers: zero or one chunk."""
        if isinstance(ev, JobGap):
            if self._gaps == "error":
                raise OutputLostError(
                    f"{ev.bytes} bytes of the job's output were lost",
                    bytes=ev.bytes,
                    offset=self.position,
                )
            self._dropped += ev.bytes
        elif isinstance(ev, JobOutput):
            end = ev.at + len(ev.data)
            self.position = max(self.position, end)
            data: bytes | str = (
                self._dec[ev.stderr].decode(ev.data) if self._dec is not None else ev.data
            )
            dropped, self._dropped = self._dropped, 0
            return [Chunk(self._stream(ev.stderr), data, ev.at, end, dropped)]
        elif isinstance(ev, JobEndFrame):
            self.end = end_of(ev)
        return []

    def finish(self) -> list[Chunk]:
        """What the end leaves: the text a decoder held, and a loss no byte followed."""
        out: list[Chunk] = []
        if self._dec is not None:
            for stderr, dec in self._dec.items():
                rest = dec.decode(b"", final=True)
                if rest:
                    out.append(Chunk(self._stream(stderr), rest, self.position, self.position, 0))
        if self._dropped:
            out.append(
                Chunk(
                    self._stream(False),
                    "" if self._dec is not None else b"",
                    self.position,
                    self.position,
                    self._dropped,
                )
            )
        return out


def cursor_of(mark: str, position: int, scope: str, job: str) -> str:
    k = K.load()
    return k.cursor_of(k.state_for_attach(mark, position, K.Policy()), scope, job)


def split_cursor(cursor: str) -> tuple[str, str, str, int]:
    """(scope, id, mark, offset) of a cursor, as the kernel reads it; anything else is refused."""
    try:
        return K.load().decode_cursor(cursor)
    except Exception as e:
        raise InvalidRequestError("not a job cursor") from e
