"""Reading what the sandbox said: what cannot be read is a ``ProtocolError``, never anything else."""

from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from .errors import UNREADABLE, ProtocolError

D = TypeVar("D")
R = TypeVar("R")


def decoded(read: Callable[[D], R], data: D, what: str) -> R:
    """``read(data)``. ``what`` names it in the error."""
    try:
        return read(data)
    except UNREADABLE as e:
        raise ProtocolError(f"{what}: {e}") from e
