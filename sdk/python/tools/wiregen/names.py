"""Spec names as Python names."""

from __future__ import annotations

import builtins
import keyword
import re

_WORD_START = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_NOT_WORD = re.compile(r"[^0-9a-zA-Z]+")


def camel(name: str) -> str:
    """A class name; capitals already there are kept."""
    out = "".join(p[:1].upper() + p[1:] for p in _NOT_WORD.split(name) if p)
    return f"N{out}" if out[:1].isdigit() else out


def snake(name: str) -> str:
    """A field, parameter or function name."""
    out = _NOT_WORD.sub("_", _WORD_START.sub("_", name)).strip("_").lower()
    return f"n_{out}" if out[:1].isdigit() else out or "value"


def safe(name: str, taken: set[str] | frozenset[str] = frozenset()) -> str:
    """``name``, with underscores added until it is not a keyword or in ``taken``."""
    while keyword.iskeyword(name) or name in taken:
        name += "_"
    return name


BUILTINS = frozenset(dir(builtins))
