"""Which proxy a request takes, from what ``urllib.request.getproxies()`` gives. No I/O."""

from __future__ import annotations

import binascii
import ipaddress
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import SplitResult, unquote, urlsplit

from ._endpoint import Secret
from .errors import InvalidRequestError


@dataclass(frozen=True, slots=True)
class Proxy:
    host: str
    port: int
    #: The ``Proxy-Authorization`` value.
    auth: Secret | None


def environment() -> Mapping[str, str]:
    """The proxy settings, from the environment and the system."""
    # Imported here: ``urllib.request`` is a large part of what importing this package would cost.
    from urllib.request import getproxies

    return getproxies()


def _address(text: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(text)
    except ValueError:
        return None


def bypassed(host: str, port: int, listed: str) -> bool:
    """Whether ``NO_PROXY`` names this host: ``*``, a name and what is under it, ``.domain`` or
    ``*.domain`` (only what is under it), an IP, a CIDR block, any of them with ``:port``."""
    host = host.lower().rstrip(".")
    address = _address(host)
    for raw in listed.split(","):
        entry = raw.strip().lower()
        if entry == "*":
            return True
        if "/" in entry:
            try:
                network = ipaddress.ip_network(entry, strict=False)
            except ValueError:
                continue
            if address is not None and address in network:
                return True
            continue
        name, wanted = entry, ""
        if entry.startswith("["):
            name, _, after = entry[1:].partition("]")
            wanted = after.removeprefix(":")
        elif entry.count(":") == 1:
            name, _, wanted = entry.partition(":")
        if not name or (wanted and wanted != str(port)):
            continue
        if address is not None:
            if _address(name) == address:
                return True
            continue
        name = name.removeprefix("*").rstrip(".")
        if name.startswith("."):
            if host.endswith(name):
                return True
        elif host == name or host.endswith(f".{name}"):
            return True
    return False


def proxy_for(scheme: str, host: str, port: int, proxies: Mapping[str, str]) -> Proxy | None:
    """The proxy for ``scheme://host:port``, or ``None`` to go there directly."""
    url = proxies.get(scheme) or proxies.get("all") or ""
    parts: SplitResult | None = None
    try:
        if not url or bypassed(host, port, proxies.get("no", "")):
            return None
        if "://" not in url:
            url = f"http://{url}"
        try:
            parts = urlsplit(url)
            at = parts.port
        except ValueError:
            raise InvalidRequestError("the proxy's URL is not one") from None
        if parts.scheme != "http":
            raise InvalidRequestError(
                f"the {scheme} proxy is a {parts.scheme[:12]}:// one: only http:// is supported"
            )
        if not parts.hostname:
            raise InvalidRequestError("the proxy's URL names no host")
        auth = None
        if parts.username is not None:
            pair = f"{unquote(parts.username)}:{unquote(parts.password or '')}".encode()
            auth = Secret("Basic " + binascii.b2a_base64(pair, newline=False).decode("ascii"))
            pair = b""
        return Proxy(parts.hostname, 80 if at is None else at, auth)
    finally:
        url, parts = "", None
        proxies = {}
