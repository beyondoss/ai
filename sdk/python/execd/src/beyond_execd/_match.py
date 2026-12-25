"""Find a string or a pattern in text that arrives in pieces.

It holds only what a match could still begin in. Pure.
"""

from __future__ import annotations

import re
from typing import Final

#: How long a regular expression's match may be, in characters, and still be found wherever the
#: output is cut. A string is found whatever its length.
REGEXP_WINDOW: Final = 16 * 1024


class Matcher:
    r"""Looks for ``pattern`` in the text pushed to it.

    Push everything that has arrived at once: one push is one search.

    For a regular expression it holds one character more than ``REGEXP_WINDOW``: the extra one is
    context, so ``^`` and ``\\b`` see what came before the held text, and the search starts after it.

    """

    def __init__(self, pattern: str | re.Pattern[str]) -> None:
        self._pattern = pattern
        self._keep = len(pattern) - 1 if isinstance(pattern, str) else REGEXP_WINDOW + 1
        self._held = ""
        #: The held text no longer begins at the start: its first character is only context.
        self._cut = False

    @property
    def held(self) -> int:
        """How much text is held, in characters."""
        return len(self._held)

    def push(self, text: str) -> str | re.Match[str] | None:
        """What matched in what has arrived, ``text`` included: the string, or the match."""
        all_ = self._held + text
        pattern = self._pattern
        if isinstance(pattern, str):
            if pattern in all_:
                return pattern
        else:
            found = pattern.search(all_, 1 if self._cut else 0)
            if found is not None:
                return found
        start = max(0, len(all_) - self._keep)
        self._cut = self._cut or start > 0
        self._held = all_[start:]
        return None

    def gap(self) -> None:
        """Note that output was lost here.

        Nothing before it may join what comes after, and what comes after starts no line.
        """
        context = "" if isinstance(self._pattern, str) else "\0"
        self._held, self._cut = context, bool(context)
