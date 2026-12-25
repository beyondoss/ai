"""One UTF-8 stream decoded in pieces, as a value.

What is held can be kept by a handle and gone on from later. Pure.
"""

from __future__ import annotations

import codecs
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Held:
    """What is kept of a character that is not whole yet.

    Its bytes, the offset of the first of them, and whether any byte was decoded (a byte order mark
    is dropped only before that).
    """

    data: bytes = b""
    at: int = 0
    begun: bool = False


def step(held: Held, data: bytes, at: int) -> tuple[str, Held]:
    """The text of ``held`` and ``data``, and what is held after it.

    ``data`` starts at offset ``at``. What is not UTF-8 is U+FFFD.

    Returns:
        The text, and what to hold for the next step.
    """
    final = False
    whole = held.data + data if held.data else data
    text, used = codecs.utf_8_decode(whole, "replace", final)
    begun = held.begun or used > 0
    if not held.begun:
        text = text.removeprefix("\ufeff")
    tail = len(whole) - used
    if not tail:
        return text, Held(begun=begun)
    # A tail longer than this piece began in what was already held.
    return text, Held(whole[used:], at + len(data) - tail if tail <= len(data) else held.at, begun)


def end(held: Held) -> str:
    """The text of a stream that ended: U+FFFD for a character it ended inside."""
    return held.data.decode("utf-8", "replace")
