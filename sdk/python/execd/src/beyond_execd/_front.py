"""What a client and what stands in front of its sandbox say to each other. Pure: nothing is sent."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

from ._endpoint import LOOPBACKS, Endpoint, Secret, checked_headers
from .errors import InvalidRequestError


@dataclass(frozen=True, slots=True)
class Reach:
    """Where a request goes, and the headers it is sent with."""

    endpoint: Endpoint
    headers: tuple[tuple[str, Secret], ...]


class Address:
    """Where a front sends a request, and the headers that let it in.

    No ``repr`` or error shows a header's value.
    """

    __slots__ = ("_reach",)

    _reach: Reach

    def __init__(self, url: str, headers: Mapping[str, str] | None = None) -> None:
        """Make an address.

        Args:
            url: The sandbox's exec URL. It has no query: a secret goes in a header.
            headers: Sent with the request, such as its ``Authorization``. Left out, none.

        Raises:
            InvalidRequestError: The URL or a header cannot be sent.
        """
        given, headers = headers, None
        try:
            endpoint = Endpoint(url)
            held = checked_headers(given)
        finally:
            url, given = "", None
        if endpoint.query:
            raise InvalidRequestError("an address has no query: send a secret as a header")
        if endpoint.loopback not in {None, *LOOPBACKS}:
            # Any other would go to the environment's proxy, with the token.
            raise InvalidRequestError("an address on this machine is localhost, 127.0.0.1 or [::1]")
        self._reach = Reach(endpoint, held)

    def __repr__(self) -> str:
        label = self._reach.endpoint.label if hasattr(self, "_reach") else ""
        return f"{type(self).__name__}({label!r})"


class OwnAddress(Address):
    """The address ``connect`` was given, whose URL may have a query."""

    __slots__ = ()

    def __init__(self, endpoint: Endpoint, headers: tuple[tuple[str, Secret], ...]) -> None:
        self._reach = Reach(endpoint, headers)

    @staticmethod
    def reach(address: Address) -> Reach:
        return address._reach


@dataclass(frozen=True, slots=True, eq=False)
class Outgoing:
    """A request about to be sent. Each attempt at it is given the same object.

    Attributes:
        method: The HTTP method.
        path: The path of the operation, with no query.
        idempotency_key: The key of a start, else ``None``.
        once: Its body is streamed, so it is sent one time and never again.
        began: When it was first about to be sent, in ``time.monotonic()``.
    """

    method: str
    path: str
    idempotency_key: str | None
    once: bool
    began: float


@dataclass(frozen=True, slots=True)
class Refused:
    """An answer that a front may know the reason of.

    Attributes:
        status: The HTTP status: 401, 403, 404, 409 or 503.
        code: The error code in the answer, as it was given. An answer with none has one that stands
            for the status. A 404 is always ``endpoint``: one of the sandbox's own, such as for a
            file or a job that is not there, is never told.
        retry_after: The seconds its ``Retry-After`` asked for, or ``None``.
        attempt: How many times the request has been sent, this one included.
    """

    status: int
    code: str
    retry_after: float | None
    attempt: int


@dataclass(frozen=True, slots=True, eq=False)
class Attempt:
    """One sending of a request. Its answer is told with the same object.

    Attributes:
        method: The HTTP method.
        path: The path of the operation, with no query.
        number: How many times the request has been sent, this one included.
    """

    method: str
    path: str
    number: int


@dataclass(frozen=True, slots=True)
class Watch:
    """What a caller hears of the requests to its sandbox."""

    on_request: Callable[[Attempt], None] | None = None
    on_response: Callable[[Attempt, int], None] | None = None
