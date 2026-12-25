"""Local directory trees for the bulk copy ops (DRIVER.md, "Trees")."""

from __future__ import annotations

import contextlib
import hashlib
import os
import shutil
import stat
import tempfile

from beyond_execd import InvalidRequestError

from .answers import Answer
from .requests import TreeEntry


class TreeError(Exception):
    """A local tree could not be built or read, in the scenarios' words."""

    def __init__(self, kind: str, detail: str) -> None:
        super().__init__(detail)
        self.kind = kind
        self.detail = detail


#: The scenarios' word for a local failure, by Python's class of it; any other is ``io``.
_LOCAL: tuple[tuple[type[OSError], str], ...] = (
    (FileNotFoundError, "not_found"),
    (IsADirectoryError, "is_directory"),
    (NotADirectoryError, "not_a_directory"),
    (PermissionError, "permission_denied"),
)


def os_error(e: OSError) -> TreeError:
    kind = next((k for cls, k in _LOCAL if isinstance(e, cls)), "io")
    return TreeError(kind, str(e))


def lossy(name: str) -> str:
    """A local name as the answer's text: U+FFFD for bytes that are not UTF-8."""
    return name.encode("utf-8", "surrogateescape").decode("utf-8", "replace")


def _fill(path: str, e: TreeEntry) -> None:
    with open(path, "wb") as f:
        if e.pattern_b64 is None:
            if e.data_b64 is not None:
                f.write(e.data_b64)
            return
        pat, left = e.pattern_b64, e.size or 0
        if not pat:
            raise InvalidRequestError("`pattern_b64` is empty")
        step = (1 << 20) - (1 << 20) % len(pat) if len(pat) <= 1 << 20 else len(pat)
        block = pat * (step // len(pat))
        while left > 0:
            n = min(left, len(block))
            f.write(block[:n])
            left -= n


def materialize(root: str, entries: list[TreeEntry], outside: str) -> None:
    """Build the local tree an entry list describes. Directory modes are applied last."""
    dirs: list[tuple[str, int]] = []
    times: list[tuple[str, int]] = []
    for e in entries:
        path = os.path.join(root, e.path)
        # The directories this creates are 0755 whatever the umask.
        missing: list[str] = []
        p = os.path.dirname(path)
        while p != root and not os.path.exists(p):
            missing.append(p)
            p = os.path.dirname(p)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        dirs.extend((m, 0o755) for m in missing)
        try:
            mode = None if e.mode is None else int(e.mode, 8)
        except ValueError:
            raise InvalidRequestError(f"bad mode {e.mode!r}") from None
        if e.type == "dir":
            os.makedirs(path, exist_ok=True)
            dirs = [d for d in dirs if d[0] != path]
            dirs.append((path, 0o755 if mode is None else mode))
        elif e.type == "symlink":
            if e.target is None:
                raise InvalidRequestError("a symlink needs a `target`")
            os.symlink(e.target.replace("${OUTSIDE}", outside), path)
        elif e.type == "fifo":
            os.mkfifo(path)
        else:
            _fill(path, e)
            os.chmod(path, 0o644 if mode is None else mode)
            if e.mtime is not None:
                times.append((path, e.mtime))
    for path, t in times:
        os.utime(path, (t, t))
    for path, mode in sorted(dirs, key=lambda d: -d[0].count("/")):
        os.chmod(path, mode)


def describe(root: str) -> list[Answer]:
    """What is under ``root``, sorted by path."""
    out: list[Answer] = []

    def walk(d: str) -> None:
        for name in sorted(os.listdir(d)):
            p = os.path.join(d, name)
            rel = lossy(os.path.relpath(p, root))
            st = os.lstat(p)
            m = st.st_mode
            if stat.S_ISLNK(m):
                out.append({"path": rel, "type": "symlink", "target": lossy(os.readlink(p))})
            elif stat.S_ISDIR(m):
                mode, mtime = f"{m & 0o7777:04o}", int(st.st_mtime)
                out.append({"path": rel, "type": "dir", "mode": mode, "mtime": mtime})
                # A mode-000 directory is listed, not entered.
                if m & 0o500 == 0o500:
                    walk(p)
            else:
                h = hashlib.sha256()
                with open(p, "rb") as f:
                    while block := f.read(1 << 20):
                        h.update(block)
                out.append(
                    {
                        "path": rel, "type": "file", "mode": f"{m & 0o7777:04o}",
                        "size": st.st_size, "sha256": h.hexdigest(), "mtime": int(st.st_mtime),
                    }
                )  # fmt: skip

    walk(root)
    return out


class Scratch:
    """The sentinel layout of a download-side op: the target is ``<tmp>/local``; ``<tmp>/outside``
    is where a ``${OUTSIDE}`` link points. Anything else that appears, or anything in
    ``outside``, is a write that escaped its target, and fails the op."""

    def __init__(self, prefill: list[TreeEntry]) -> None:
        self.tmp = tempfile.mkdtemp(prefix="bulk-")
        self.local = os.path.join(self.tmp, "local")
        self.outside = os.path.join(self.tmp, "outside")
        os.mkdir(self.local)
        os.mkdir(self.outside)
        try:
            materialize(self.local, prefill, self.outside)
        except OSError as e:
            self.close()
            raise os_error(e) from None

    def check(self) -> None:
        extra = [n for n in os.listdir(self.tmp) if n not in ("local", "outside")]
        if extra:
            raise TreeError("io", f"the extraction wrote outside its directory: {extra[0]}")
        if os.listdir(self.outside):
            raise TreeError("io", "the extraction wrote through a link into `outside`")

    def describe(self) -> list[Answer]:
        try:
            return describe(self.local)
        except OSError as e:
            raise os_error(e) from None

    def close(self) -> None:
        # Modes may have made directories unreadable; the scratch is ours to open up.
        for dirpath, dirnames, _ in os.walk(self.tmp):
            for d in dirnames:
                with contextlib.suppress(OSError):
                    os.chmod(os.path.join(dirpath, d), 0o700)
        shutil.rmtree(self.tmp, ignore_errors=True)
