"""Checks of what a caller passes. Pure: nothing is sent."""

from __future__ import annotations

import math
from datetime import timedelta

from .errors import InvalidRequestError

#: A length of time: seconds, or a ``timedelta``.
Duration = float | timedelta


def seconds(value: Duration | None, name: str) -> float | None:
    """``value`` in seconds. ``None``, and infinity, are no limit."""
    if value is None:
        return None
    s = value.total_seconds() if isinstance(value, timedelta) else float(value)
    if math.isnan(s) or s < 0:
        raise InvalidRequestError(f"{name} must be zero or more")
    return None if math.isinf(s) else s


def command(argv: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    """``argv`` as a program and its arguments."""
    _refuse_text(argv)
    if not argv:
        raise InvalidRequestError("the command is empty")
    for word in argv:
        _check_word(word)
    return tuple(argv)


def _refuse_text(argv: object) -> None:
    # A str is a sequence of str to Python: without this "ls -la" runs a program named "l".
    if isinstance(argv, (str, bytes)):
        raise InvalidRequestError(
            'the command is a list such as ["ls", "-la"]; for a line of shell, use shell("...")'
        )
    if not isinstance(argv, (list, tuple)):
        raise InvalidRequestError("the command is a list or a tuple of str")


def _check_word(word: object) -> None:
    if not isinstance(word, str):
        raise InvalidRequestError("every member of the command is a str")
