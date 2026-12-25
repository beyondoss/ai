"""Hand-written beside ``_api``: the union whose members no field tells apart, a line of a followed ``/v1/logs``."""

from __future__ import annotations

from typing import Final

import msgspec
from msgspec import UNSET, Struct

from . import _api


class _Which(Struct, frozen=True):
    """Which members a line has. Their values are read by the member it is."""

    error: object = UNSET
    type: object = UNSET
    cursor: object = UNSET


_WHICH: Final = msgspec.json.Decoder(_Which)
_ERROR: Final = msgspec.json.Decoder(_api.LogsErrorFrame)
_CURSOR: Final = msgspec.json.Decoder(_api.LogsCursorFrame)


def read_logs_frame(line: bytes) -> _api.LogsFrame | _api.UnknownVariant:
    """An error if it says one, else an entry if it has a ``type``, else a cursor, else a heartbeat."""
    which = _WHICH.decode(line)
    if which.error is not UNSET:
        return _ERROR.decode(line)
    if which.type is not UNSET:
        return _api.read_log_entry(line)
    if which.cursor is not UNSET:
        return _CURSOR.decode(line)
    return _api.LogsHeartbeat()
