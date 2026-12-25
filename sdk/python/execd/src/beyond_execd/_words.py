"""The words the sandbox answers with, and how one this version does not know still reads. No I/O.

Each result with such a word has a closed ``Literal`` with ``"unknown"``, so that a misspelt
comparison fails a type checker, and keeps the word as it came in an ``api_`` attribute.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final, Literal, TypeAlias, TypeVar, get_args

EntryKind: TypeAlias = Literal["file", "directory", "other", "unknown"]
"""What a directory entry is."""
TruncatedBy: TypeAlias = Literal["limit", "scan", "unknown"]
"""What cut a listing or a search short."""
FieldType: TypeAlias = Literal["string", "number", "boolean", "mixed", "unknown"]
"""What the values of a log field are."""

W = TypeVar("W", bound=str)


def known(value: str, words: Sequence[W]) -> W | None:
    """``value`` when it is one of ``words``.

    Args:
        value: The word as it came.
        words: The words this version knows.

    Returns:
        The word, or ``None``.
    """
    for word in words:
        if word == value:
            return word
    return None


ENTRY_KINDS: Final = tuple[EntryKind, ...](get_args(EntryKind))
TRUNCATIONS: Final = tuple[TruncatedBy, ...](get_args(TruncatedBy))
FIELD_TYPES: Final = tuple[FieldType, ...](get_args(FieldType))
