"""A scenario's request is untrusted JSON: it is decoded into one of these types before anything else.

A missing or mistyped member is ``invalid_request`` and nothing is sent; unknown members are ignored
(DRIVER.md, "Envelope"). Members ending ``_b64`` are ``bytes``, which msgspec reads as base64.
"""

from __future__ import annotations

from typing import Annotated, Literal, TypeVar

import msgspec
from msgspec import Meta, Struct, field

from beyond_execd._errors_old import InvalidRequestError
from beyond_execd.jobs import Gaps, SignalName

Count = Annotated[int, Meta(ge=0)]
Seconds = Annotated[float, Meta(ge=0)]

S = TypeVar("S", bound=Struct)


def decode(line: bytes, kind: type[S]) -> S:
    try:
        return msgspec.json.decode(line, type=kind)
    except msgspec.MsgspecError as e:
        raise InvalidRequestError(f"bad request: {e}") from None


class Envelope(Struct):
    #: Echoed as it came.
    id: msgspec.Raw = msgspec.Raw(b"null")
    op: object = None


class PtySize(Struct):
    cols: int
    rows: int


class NotifyTo(Struct):
    url: str
    token: str


# ---- exec ------------------------------------------------------------------------------------------


class ExecStream(Struct):
    command: str
    args: list[str] | None = None
    cwd: str | None = None
    timeout_ms: Count | None = None


class Exec(ExecStream):
    env: dict[str, str] | None = None
    stdin_b64: bytes | None = None


# ---- jobs ------------------------------------------------------------------------------------------


class Scoped(Struct):
    scope: str


class Wipe(Scoped):
    grace_ms: Count | None = None


class Signal(Scoped):
    jobs: list[str] | None = None
    signal: str = ""


class Kill(Scoped):
    jobs: list[str] | None = None
    remove: bool | None = None
    grace_ms: Count | None = None


class Remove(Scoped):
    jobs: list[str] | None = None
    marks: dict[str, str] | None = None


class OneJob(Scoped):
    job: str


class Resize(OneJob):
    cols: int
    rows: int


class Write(OneJob):
    at: Count
    data_b64: bytes
    eof: bool | None = None


class Keep(OneJob):
    num: Count | None = None
    kind: str | None = None
    seen: Count | None = None


class Seen(OneJob):
    offset: Count | None = None


class Start(OneJob):
    command: str
    args: list[str] | None = None
    cwd: str | None = None
    label: str | None = None
    env: dict[str, str] | None = None
    stdin_open: bool | None = None
    pty: PtySize | None = None
    idempotency_key: str | None = None


class StartHeld(Start):
    keep: bool | None = None
    heartbeat_seconds: int | None = None


class Read(OneJob):
    offset: Count | None = None
    max: Count | None = None
    gone_as_error: bool | None = None


class Attach(OneJob):
    offset: Count | None = None
    mark: str | None = None
    output: bool | None = None
    heartbeat_seconds: int | None = None


# ---- job handles -----------------------------------------------------------------------------------


class Handle(Scoped):
    h: str


class HandleStart(Handle):
    command: str
    args: list[str] | None = None
    job: str | None = None
    cwd: str | None = None
    label: str | None = None
    idempotency_key: str | None = None
    env: dict[str, str] | None = None
    stdin: bool | None = None
    hold: bool | None = None
    pty: PtySize | None = None


class HandleGet(Handle):
    job: str


class HandleResume(Handle):
    cursor: str


class HandleOutput(Handle):
    text: bool | None = None
    gaps: Gaps | None = None
    from_: int | Literal["seen"] | None = field(default=None, name="from")
    stop_after_bytes: int | None = None


class HandleCollect(Handle):
    from_: int | None = field(default=None, name="from")
    remove: bool | None = None


class HandleWait(Handle):
    timeout_ms: int | None = None
    remove: bool | None = None


class HandleKill(Handle):
    grace_ms: int | None = None
    remove: bool | None = None


class HandleSignal(Handle):
    name: SignalName


class HandleKeep(Handle):
    num: int | None = None
    kind: str | None = None
    seen: int | None = None
    notify: NotifyTo | None = None


class HandleMarkSeen(Handle):
    offset: int


class HandleStdinWrite(Handle):
    data_b64: bytes
    at: int | None = None
    eof: bool | None = None


class HandleResize(Handle):
    cols: int
    rows: int


# ---- files -----------------------------------------------------------------------------------------


class Path(Struct):
    path: str


class ReadFile(Path):
    offset: Count | None = None
    max: Count | None = None


class WriteFile(Path):
    data_b64: bytes


class WriteIfUnchanged(WriteFile):
    #: Required: ``null`` means the file must not exist.
    expected_mtime: Seconds | None


class ListDir(Path):
    include_hidden: bool | None = None
    limit: Count | None = None


class Search(Struct):
    pattern: str
    root: str
    glob: str | None = None
    literal: bool | None = None
    ignore_case: bool | None = None
    glob_exclude: bool | None = None
    before: Count | None = None
    after: Count | None = None
    limit: Count | None = None


# ---- bulk copy: trees (DRIVER.md, "Trees") ---------------------------------------------------------


class TreeEntry(Struct):
    path: str
    type: str = "file"
    #: Octal digits.
    mode: str | None = None
    target: str | None = None
    pattern_b64: bytes | None = None
    data_b64: bytes | None = None
    size: Count | None = None
    mtime: Count | None = None


class Upload(Path):
    entries: list[TreeEntry]
    sources: list[str] | None = None
    chunk_bytes: Count | None = None


class Download(Path):
    prefill: list[TreeEntry] | None = None


class Extract(Struct):
    tar_b64: bytes
    prefill: list[TreeEntry] | None = None
