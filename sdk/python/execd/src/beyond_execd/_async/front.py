"""What stands in front of a sandbox: it says where each request goes and what a refusal means."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Protocol

from .._compat import for_async as compat
from .._endpoint import Endpoint, Secret, checked_headers, sendable
from .._front import Address, Outgoing, OwnAddress, Refused
from ..errors import AuthError, ExecdError, InvalidRequestError, RequestTimeoutError


class AsyncFront(Protocol):
    """Decides where a sandbox's requests go. Give one to ``AsyncSandbox.behind``.

    For an address or a token that changes while the client lives. Both methods may wait, and are
    called for many requests at once. What they raise reaches the caller as it is and ends what the
    request was for, a followed job or log included. The exception to that is an ``ExecdError``,
    which is taken as the client's own: a ``ConnectError`` in a follow is tried again.
    """

    async def address(self, request: Outgoing, deadline: float | None) -> Address:
        """Say where to send a request. Asked before every attempt.

        A request with ``once`` cannot be repeated, so wait here until the sandbox can take it.

        Args:
            request: The request.
            deadline: When the caller stops waiting, in ``time.monotonic()``. ``None``: never.

        Returns:
            The address.
        """
        ...

    async def answered(
        self, request: Outgoing, refused: Refused, address: Address, deadline: float | None
    ) -> bool:
        """Say whether to send a request again that was answered 401, 403, 409 or 503.

        Asked too about a 404 that is not the sandbox's own, with the code ``endpoint``: nothing at
        the address knows the sandbox. Never asked about a request with ``once``.

        Args:
            request: The request.
            refused: The answer.
            address: Where it was sent: the object ``address`` returned.
            deadline: When the caller stops waiting, in ``time.monotonic()``. ``None``: never.

        Returns:
            ``True`` to send it again, ``False`` to let the client raise what the answer means.
        """
        ...


class AsyncDirect:
    """The front of ``connect``: one URL, and a token asked for again after a ``401``."""

    def __init__(
        self,
        url: str,
        *,
        token: str | compat.AsyncTokenFn | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        fixed = token if isinstance(token, str) else None
        source = None if isinstance(token, str) else token
        token = None
        usable = fixed is None or (bool(fixed.strip()) and sendable(fixed))
        held = None if fixed is None else Secret(f"Bearer {fixed}")
        fixed = None
        given, headers = headers, None
        try:
            self.endpoint: Endpoint = Endpoint(url)
            self._headers = checked_headers(given)
        finally:
            url, given = "", None
        if not usable:
            raise InvalidRequestError("the token is empty or has a character a header cannot carry")
        self._source = source
        #: ``None`` until the token function has given a token.
        self._address = None if source is not None else self._with(held)

    def _with(self, bearer: Secret | None) -> Address:
        own = () if bearer is None else (("authorization", bearer),)
        return OwnAddress(self.endpoint, self._headers + own)

    async def address(self, request: Outgoing, deadline: float | None) -> Address:
        # A streamed body cannot be sent twice, so its token is asked for before.
        if self._source is not None and (request.once or self._address is None):
            return await self._renew(self._source, deadline)
        return self._address or self._with(None)

    async def answered(
        self, request: Outgoing, refused: Refused, address: Address, deadline: float | None
    ) -> bool:
        del request, address
        if refused.status != 401 or refused.attempt > 1 or self._source is None:
            return False
        await self._renew(self._source, deadline)
        return True

    async def _renew(self, source: compat.AsyncTokenFn, deadline: float | None) -> Address:
        try:
            given = await compat.before(deadline, compat.fetch_token(source))
        except ExecdError:
            raise
        except Exception as e:
            if isinstance(e, TimeoutError) and deadline is not None and time.monotonic() > deadline:
                raise RequestTimeoutError(f"{self.endpoint.label}: no token in time") from None
            raise AuthError(f"the token function failed: {type(e).__name__}") from e
        usable = isinstance(given, str) and bool(given.strip()) and sendable(given)
        held = Secret(f"Bearer {given}") if usable else None
        given = None
        if held is None:
            self._address = None
            raise AuthError("the token function gave no token that can be sent")
        address = self._address = self._with(held)
        return address
