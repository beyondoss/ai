"""Which fields of the API's types hold a secret, so that printing one does not show it.

A field that looks as if it might must be listed here, secret or not, or the generator stops.
"""

from __future__ import annotations

import re

#: Words of a field's name that make it look like one.
_NAMES = frozenset(
    {
        "auth",
        "authorization",
        "cookie",
        "credential",
        "credentials",
        "env",
        "headers",
        "key",
        "keys",
        "password",
        "secret",
        "stdin",
        "token",
        "tokens",
        "url",
    }
)
_SAYS = re.compile(r"password|secret|bearer token|signed url", re.IGNORECASE)

#: ``Class.field`` as generated, with the API's spelling of the field. True: hidden.
FIELDS: dict[str, bool] = {
    "ExecRequest.env": True,
    "ExecRequest.stdin": True,
    "Frame.key": False,
    "Frame.stdin": False,
    "JobNotify.url": True,
    "JobPatchNotify.token": True,
    "JobPatchNotify.url": True,
    "JobStartRequest.env": True,
    "JobStartRequest.stdin_open": False,
    "JobStarted.key": False,
    "JobStarted.stdin": False,
    "Notify.token": True,
    "Notify.url": True,
    "RpcRequest.env": True,
    "RpcRequest.stdin": True,
    "RpcRequestJob.idempotency_key": False,
    "RpcRequestJob.stdin_open": False,
}


def hidden(name: str, key: str, words: str, description: str) -> bool:
    """Whether the field ``key`` of the class ``name`` is hidden. ``words`` is its name split."""
    looks = not _NAMES.isdisjoint(words.split("_")) or _SAYS.search(description) is not None
    field = f"{name}.{key}"
    if field not in FIELDS:
        if looks:
            raise ValueError(
                f"{field} looks as if it could hold a secret: say in tools/wiregen/hidden.py"
                " whether it does."
            )
        return False
    return FIELDS[field]
