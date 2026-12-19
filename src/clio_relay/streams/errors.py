"""Typed errors for host-agnostic message streams over active relay links.

Every failure on a stream carries a stable error code, a retryable flag, and
optional site context so callers can distinguish link drops, upstream outages,
and protocol errors without parsing prose.
"""

from __future__ import annotations

from typing import Any

from clio_relay.errors import RelayError
from clio_relay.jobs.refusals import Refusal, RefusalReason

TRANSPORT_UNAVAILABLE = "transport_unavailable"
STREAM_PROTOCOL_ERROR = "stream_protocol_error"


class StreamError(RelayError):
    """Base error for relay message-stream failures."""

    def __init__(
        self,
        message: str,
        *,
        code: str = TRANSPORT_UNAVAILABLE,
        retryable: bool = True,
        site_id: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.site_id = site_id
        self.detail: dict[str, Any] = dict(detail) if detail is not None else {}

    def to_error_dict(self) -> dict[str, Any]:
        """Return the wire error shape matching ``StreamErrorDetail``."""
        payload: dict[str, Any] = {
            "code": self.code,
            "message": str(self),
            "retryable": self.retryable,
        }
        if self.detail:
            payload["detail"] = dict(self.detail)
        elif self.site_id:
            payload["detail"] = {"site_id": self.site_id}
        return payload

    def to_refusal(self, reason: RefusalReason = RefusalReason.UNREACHABLE) -> Refusal:
        """Convert this stream failure into a typed relay ``Refusal``."""
        data: dict[str, Any] = {
            "code": self.code,
            "retryable": self.retryable,
        }
        if self.site_id:
            data["site"] = self.site_id
        if self.detail:
            data["detail"] = dict(self.detail)
        return Refusal(reason, str(self), **data)


class StreamLinkDownError(StreamError):
    """The active relay link to the site is down, dropped, or could not start."""

    def __init__(
        self,
        message: str,
        *,
        site_id: str | None = None,
        retryable: bool = True,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            code=TRANSPORT_UNAVAILABLE,
            retryable=retryable,
            site_id=site_id,
            detail=detail,
        )


class StreamUpstreamUnavailableError(StreamError):
    """The workstation-side upstream handler or WebSocket is disconnected."""

    def __init__(
        self,
        message: str,
        *,
        site_id: str | None = None,
        retryable: bool = True,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            code=TRANSPORT_UNAVAILABLE,
            retryable=retryable,
            site_id=site_id,
            detail=detail,
        )


class StreamClosedError(StreamError):
    """The stream was explicitly closed by the caller or remote endpoint."""

    def __init__(
        self,
        message: str = "the message stream is closed",
        *,
        site_id: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            code=TRANSPORT_UNAVAILABLE,
            retryable=False,
            site_id=site_id,
            detail=detail,
        )


class StreamProtocolError(StreamError):
    """A wire frame was malformed, oversized, or violated envelope invariants."""

    def __init__(
        self,
        message: str,
        *,
        site_id: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            code=STREAM_PROTOCOL_ERROR,
            retryable=False,
            site_id=site_id,
            detail=detail,
        )
