"""Where a sandbox is and what proves who calls it. Pure: nothing is sent.

Nothing here is shown by ``repr`` or quoted by an error: not the token, not the URL's query.
"""

from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import quote, urlsplit, urlunsplit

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


#: Left as they are when a caller's URL is made sendable.
_PATH_SAFE = "/%:@!$&'()*+,;=-._~"
_QUERY_SAFE = _PATH_SAFE + "?"
#: Set by the client: a caller's own would contradict the body it frames.
_FRAMING = frozenset({"content-length", "transfer-encoding", "connection"})


def sendable(value: str) -> bool:
    """Printable ASCII (and tab): what a header may carry."""
    return all(c == "\t" or " " <= c <= "~" for c in value)


class Endpoint:
    """The sandbox's exec URL. The routes are beside it."""

    __slots__ = ("_directory", "authority", "host", "label", "port", "query", "scheme")

    #: ``scheme://host:port/path``: what errors name.
    label: str
    #: ``http`` or ``https``.
    scheme: str
    #: To connect to and to check the certificate of: an IPv6 one without brackets.
    host: str
    port: int
    #: The ``Host`` header.
    authority: str
    #: The URL's own query, sent with every request.
    query: Secret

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
        host = parts.hostname or ""
        try:
            host = host if host.isascii() else host.encode("idna").decode("ascii")
        except UnicodeError:
            host = ""
        if parts.scheme not in ("http", "https") or not host or not sendable(host) or port == -1:
            refused = "the URL is not an http or https URL"
        elif parts.username is not None or parts.password is not None:
            refused = "the URL holds a user or password: pass a token instead"
        query = Secret(quote(parts.query, safe=_QUERY_SAFE))
        parts = parts._replace(query="", fragment="", netloc=parts.netloc.rpartition("@")[2])
        if refused is not None:
            raise InvalidRequestError(refused)
        self.query = query
        self.scheme = parts.scheme
        self.host = host
        default = 443 if parts.scheme == "https" else 80
        self.port = default if port is None else port
        shown = f"[{host}]" if ":" in host else host
        self.authority = shown if self.port == default else f"{shown}:{self.port}"
        self._directory = quote(parts.path.rpartition("/")[0], safe=_PATH_SAFE) + "/"
        self.label = urlunsplit(parts)

    def path(self, target: str) -> str:
        """``target`` (an operation's path and query) beside this URL's path, without its query."""
        return self._directory + target.lstrip("/")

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
        if name.lower() in _FRAMING:
            raise InvalidRequestError(f"the header {name} is the client's to set")
        if not sendable(value.reveal()):
            raise InvalidRequestError(f"the header {name} has a character a header cannot carry")
    return held
