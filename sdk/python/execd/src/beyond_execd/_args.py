"""Checks of what a caller passes. Pure: nothing is sent.

A value of the wrong type is ``InvalidTypeError``, a wrong value ``InvalidRequestError``. They take
``object``: a caller without a type checker is why they exist.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import timedelta

from .errors import InvalidRequestError, InvalidTypeError

Duration = float | timedelta
"""A length of time: seconds, or a ``timedelta``."""


def is_a(value: object, kinds: type | tuple[type, ...]) -> bool:
    """Whether ``value`` really is what its type says: a caller may run no checker."""
    return isinstance(value, kinds)


def seconds(value: object, name: str) -> float | None:
    """``value`` in seconds. ``None``, and infinity, are ``None``."""
    if value is None:
        return None
    if isinstance(value, timedelta):
        s = value.total_seconds()
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        s = float(value)
    else:
        raise InvalidTypeError(f"{name} is seconds as a number, or a timedelta")
    if math.isnan(s) or s < 0:
        raise InvalidRequestError(f"{name} must be zero or more")
    return None if math.isinf(s) else s


def bounded(value: object, name: str) -> float | None:
    """``value`` in seconds where there is no such thing as no limit."""
    s = seconds(value, name)
    if s is None and value is not None:
        raise InvalidRequestError(f"{name} cannot be without limit")
    return s


def count(value: object, name: str) -> int:
    """``value`` as a whole number, zero or more."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidTypeError(f"{name} must be a whole number, zero or more")
    if value < 0:
        raise InvalidRequestError(f"{name} must be a whole number, zero or more")
    return value


def limit(value: object, name: str) -> float | None:
    """A size that may be without limit: ``None``, ``math.inf``, or a count."""
    if value is None:
        return None
    if isinstance(value, float) and value == math.inf:
        return math.inf
    return count(value, name)


def text(value: object, name: str) -> str:
    """``value``, which is a ``str``."""
    if not isinstance(value, str):
        raise InvalidTypeError(f"{name} is a str")
    return value


def environment(env: Mapping[str, str] | None) -> dict[str, str] | None:
    """``env`` as the request carries it. An empty one is left out."""
    if env is None:
        return None
    words = _words(env)
    env = None
    if words is None:
        raise InvalidTypeError("env is a mapping of str to str")
    return words or None


def _words(env: Mapping[str, str]) -> dict[str, str] | None:
    """A copy of ``env``, or ``None`` when it is not one. Raises nothing: it holds the values."""
    if not _is_mapping(env):
        return None
    out = dict(env.items())
    if not all(_is_str(name) and _is_str(value) for name, value in out.items()):
        return None
    return out


def _is_mapping(value: object) -> bool:
    return isinstance(value, Mapping)


def _is_str(value: object) -> bool:
    return isinstance(value, str)


def command(argv: object) -> tuple[str, ...]:
    """``argv`` as a program and its arguments."""
    # A str is a sequence of str to Python: without this "ls -la" runs a program named "l".
    if isinstance(argv, (str, bytes)):
        raise InvalidTypeError(
            'the command is a list such as ["ls", "-la"]; for a line of shell, use shell("...")'
        )
    if not isinstance(argv, (list, tuple)):
        raise InvalidTypeError("the command is a list or a tuple of str")
    words: list[object] = [*argv]
    if not words:
        raise InvalidRequestError("the command is empty")
    return tuple(text(word, "every member of the command") for word in words)
