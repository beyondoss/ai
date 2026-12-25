"""The check that refuses ``Any``, ``cast`` and ignore comments can fail."""

from __future__ import annotations

import pytest
from no_escapes import escapes


@pytest.mark.parametrize(
    "line",
    [
        "from typing import Any",
        "x = typing.cast(int, y)",
        "x = 1  # type: ignore",
        "x = 1  # type: ignore[misc]",
        "x = 1  # pyright: ignore",
        "x = 1  # noqa: E501",
        "# pyright: basic",
        "# ruff: noqa",
    ],
)
def test_an_escape_is_found(line: str) -> None:
    assert escapes(line + "\n"), line


def test_words_in_prose_and_strings_are_not_code() -> None:
    assert escapes('"""Any cast of thousands."""\nx = "Any"  # any type: here\n') == []
