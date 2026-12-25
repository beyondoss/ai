"""Where a sandbox is and what proves who calls it. Pure: nothing is sent.

Nothing here is shown by ``repr`` or quoted by an error: not the token, not the URL's query.
"""

from __future__ import annotations

import ipaddress
from collections.abc import Mapping
from urllib.parse import urljoin, urlsplit, urlunsplit

from .errors import InvalidRequestError


class Secret:
    """A value that a traceback's locals and a ``repr`` do not show."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "Secret(***)"


def sendable(value: str) -> bool:
    """Printable ASCII (and tab): what a header may carry."""
    return all(c == "\t" or " " <= c <= "~" for c in value)


def _loopback(host: str) -> str | None:
    """The ``httpx2`` URL pattern of ``host`` when it is this machine."""
    if host != "localhost":
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            return None
        if not address.is_loopback:
            return None
        if address.version == 6:
            return f"all://[{host}]"
    return f"all://{host}"


#: What ``_loopback`` gives for the usual names of this machine.
LOOPBACKS = frozenset({"all://localhost", "all://127.0.0.1", "all://[::1]"})


class Endpoint:
    """The sandbox's exec URL. The routes are beside it."""

    __slots__ = ("_base", "label", "loopback", "query")

    #: ``scheme://host:port/path``: what errors name.
    label: str
    #: The URL pattern of a loopback host, which never goes through a proxy.
    loopback: str | None
    #: The URL's own query, sent with every request.
    query: str

    def __init__(self, url: str) -> None:
        try:
            parts = urlsplit(url)
        except ValueError:
            url = ""
            raise InvalidRequestError("the URL is not an http or https URL") from None
        url = ""
        try:
            port = parts.port
        except ValueError:
            port = -1
        refused = None
        if parts.scheme not in ("http", "https") or not parts.hostname or port == -1:
            refused = "the URL is not an http or https URL"
        elif parts.username is not None or parts.password is not None:
            refused = "the URL holds a user or password: pass a token instead"
        query = parts.query
        parts = parts._replace(query="", fragment="", netloc=parts.netloc.rpartition("@")[2])
        if refused is not None:
            query = ""
            raise InvalidRequestError(refused)
        self.query = query
        self.loopback = _loopback(parts.hostname or "")
        self._base = urlunsplit(parts)
        self.label = self._base

    def url(self, target: str) -> str:
        """``target`` (an operation's path and query) beside this URL."""
        url = urljoin(self._base, target.lstrip("/"))
        if not self.query:
            return url
        return f"{url}{'&' if '?' in url else '?'}{self.query}"

    def __repr__(self) -> str:
        # A crash reporter can see one that refused its URL, and has none.
        return f"Endpoint({getattr(self, 'label', '')!r})"


def checked_headers(headers: Mapping[str, str] | None) -> tuple[tuple[str, Secret], ...]:
    """A caller's own headers, refused here: a library's refusal would quote the value."""
    held = tuple((name, Secret(value)) for name, value in (headers or {}).items())
    headers = None
    for name, value in held:
        if not name or not sendable(name) or any(c in ' \t:"(),/;<=>?@[\\]{}' for c in name):
            raise InvalidRequestError("a header name is not one")
        if not sendable(value.reveal()):
            raise InvalidRequestError(f"the header {name} has a character a header cannot carry")
    return held
