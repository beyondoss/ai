"""``wait_for_output``'s value logic, shared by the sync and the async handle: find a string or a pattern in
output that arrives in pieces, holding only what a match could still begin in. No I/O."""

from __future__ import annotations

import codecs
import re

from ._errors_old import EndedBeforeOutputError, InvalidRequestError, ProtocolError
from ._job import end_of
from ._models_old import JobEnd, JobEndFrame, JobGap, JobOutput

#: How long a regular expression's match may be, in characters, and still be found wherever the output is cut
#: into chunks. A string is found whatever its length.
REGEXP_WINDOW = 16 * 1024

#: How much of the end of the output :class:`EndedBeforeOutputError` carries, in characters.
OUTPUT_TAIL = 4096


class Matcher:
    """Looks for ``pattern`` in the text pushed to it. For a regular expression it holds one character more than
    :data:`REGEXP_WINDOW`: the extra one is context, so ``^`` and ``\\b`` see what really came before the held
    text, and the search starts after it."""

    def __init__(self, pattern: str | re.Pattern[str]) -> None:
        self._pattern = pattern
        self._keep = len(pattern) - 1 if isinstance(pattern, str) else REGEXP_WINDOW + 1
        self._held = ""
        #: The held text no longer begins at the start of the output: its first character is only context.
        self._cut = False

    @property
    def held(self) -> int:
        """How much text is held, in characters."""
        return len(self._held)

    def push(self, text: str) -> bool:
        """Whether the pattern is in what has arrived, ``text`` included."""
        all_ = self._held + text
        pattern = self._pattern
        if isinstance(pattern, str):
            if pattern in all_:
                return True
        elif pattern.search(all_, 1 if self._cut else 0) is not None:
            return True
        start = max(0, len(all_) - self._keep)
        self._cut = self._cut or start > 0
        self._held = all_[start:]
        return False

    def gap(self) -> None:
        """Output was lost here: nothing before it may join what comes after, and what comes after starts no
        line."""
        context = "" if isinstance(self._pattern, str) else "\0"
        self._held, self._cut = context, bool(context)


def _decoder() -> codecs.IncrementalDecoder:
    return codecs.getincrementaldecoder("utf-8")(errors="replace")


class Search:
    """One ``wait_for_output``: a job's frames in, stdout and stderr searched each by itself."""

    def __init__(self, pattern: str | re.Pattern[str]) -> None:
        if isinstance(pattern, re.Pattern):
            if not isinstance(pattern.pattern, str):
                raise InvalidRequestError(
                    "the pattern must be a text one: output is decoded as UTF-8"
                )
        elif not isinstance(pattern, str) or not pattern:
            raise InvalidRequestError(
                "nothing to wait for: give a non-empty str or a compiled pattern"
            )
        self._what = repr(pattern[:200] if isinstance(pattern, str) else pattern.pattern[:200])
        self._streams = {stderr: (Matcher(pattern), _decoder()) for stderr in (False, True)}
        self._tail = ""
        self._dropped = 0
        #: How the job ended, once its frame came.
        self.end: JobEnd | None = None

    def take(self, ev: object) -> bool:
        """Whether this frame completes a match."""
        if isinstance(ev, JobGap):
            self._dropped += ev.bytes
            for stderr, (matcher, _) in self._streams.items():
                matcher.gap()
                self._streams[stderr] = (matcher, _decoder())
        elif isinstance(ev, JobOutput):
            matcher, decoder = self._streams[ev.stderr]
            text = decoder.decode(ev.data)
            if matcher.push(text):
                return True
            self._tail = (self._tail + text)[-OUTPUT_TAIL:]
        elif isinstance(ev, JobEndFrame):
            self.end = end_of(ev)
        return False

    def finish(self, job: str) -> None:
        """The stream is over with no match: return if the last, unfinished character makes one, else raise."""
        if self.end is None:
            raise ProtocolError("the job stream ended before the job's end")
        for matcher, decoder in self._streams.values():
            rest = decoder.decode(b"", True)
            if rest and matcher.push(rest):
                return
        raise EndedBeforeOutputError(
            id=job, what=self._what, end=self.end, output=self._tail, dropped=self._dropped
        )
