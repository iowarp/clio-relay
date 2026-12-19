"""Opaque NDJSON wire framing for bidirectional relay message streams.

Relay validates only the outer framing envelope (frame type, correlation ID,
size limit, valid JSON object) and forwards ``payload`` untouched without any
grant logic or host-specific semantics.
"""

from __future__ import annotations

import json
from typing import Any, Final, Literal, cast

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from clio_relay.streams.errors import TRANSPORT_UNAVAILABLE, StreamProtocolError

DEFAULT_SCHEMA_VERSION: Final[str] = "clio.issuer.v1"
MAX_FRAME_BYTES: Final[int] = 1_048_576
REMOTE_SOCKET_ENV: Final[str] = "CLIO_RELAY_ISSUER_SOCK"

HEARTBEAT_INTERVAL_S: Final[float] = 10.0
HEARTBEAT_TIMEOUT_S: Final[float] = 30.0
HEARTBEAT_FIELD: Final[str] = "_relay_heartbeat"
HEARTBEAT_PING_JSON: Final[str] = '{"_relay_heartbeat":"ping"}'
HEARTBEAT_PONG_JSON: Final[str] = '{"_relay_heartbeat":"pong"}'
HEARTBEAT_PING_LINE: Final[bytes] = b'{"_relay_heartbeat":"ping"}\n'
HEARTBEAT_PONG_LINE: Final[bytes] = b'{"_relay_heartbeat":"pong"}\n'

FrameType = Literal["request", "response", "push"]
HeartbeatKind = Literal["ping", "pong"]


class StreamErrorDetail(BaseModel):
    """Typed error payload carried on an ``ok=False`` response frame."""

    model_config = ConfigDict(extra="allow")

    code: str
    message: str
    retryable: bool = False
    detail: dict[str, Any] = Field(default_factory=dict)


class MessageFrame(BaseModel):
    """One framed message carried over a relay link.

    Matches the ``clio.issuer.v1`` wire envelope while keeping ``payload``
    completely opaque to relay and allowing forward-compatible extra fields.
    """

    model_config = ConfigDict(extra="allow")

    schema_version: str = DEFAULT_SCHEMA_VERSION
    frame_type: FrameType
    correlation_id: str = ""
    method: str | None = None
    push_kind: str | None = None
    ok: bool = True
    payload: dict[str, Any] = Field(default_factory=dict)
    error: StreamErrorDetail | None = None

    @model_validator(mode="after")
    def _validate_envelope(self) -> MessageFrame:
        if self.frame_type == "request":
            if not self.correlation_id:
                raise ValueError("request frame requires a non-empty correlation_id")
            if self.method is None:
                raise ValueError("request frame requires method")
            if self.push_kind is not None or self.error is not None:
                raise ValueError("request frame cannot carry push_kind or error")
        elif self.frame_type == "response":
            if not self.correlation_id:
                raise ValueError("response frame requires a non-empty correlation_id")
            if self.method is None:
                raise ValueError("response frame requires method")
            if self.push_kind is not None:
                raise ValueError("response frame cannot carry push_kind")
            if not self.ok and self.error is None:
                raise ValueError("error response frame (ok=False) requires an error detail")
            if self.ok and self.error is not None:
                raise ValueError("successful response frame (ok=True) cannot carry error")
        elif self.frame_type == "push":
            if self.correlation_id:
                raise ValueError("push frame must have an empty correlation_id")
            if self.push_kind is None:
                raise ValueError("push frame requires push_kind")
            if self.method is not None or self.error is not None:
                raise ValueError("push frame cannot carry method or error")
        return self


def heartbeat_kind(raw: bytes | str) -> HeartbeatKind | None:
    """Return ``'ping'`` or ``'pong'`` if ``raw`` is a relay transport heartbeat line."""
    if isinstance(raw, bytes):
        if b'"_relay_heartbeat"' not in raw:
            return None
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    else:
        if '"_relay_heartbeat"' not in raw:
            return None
        text = raw
    stripped = text.strip()
    if not stripped:
        return None
    try:
        parsed: Any = json.loads(stripped)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict) or "frame_type" in parsed:
        return None
    mapping = cast(dict[str, Any], parsed)
    kind = mapping.get(HEARTBEAT_FIELD)
    if kind == "ping":
        return "ping"
    if kind == "pong":
        return "pong"
    return None


def encode_frame(frame: MessageFrame, *, max_bytes: int = MAX_FRAME_BYTES) -> bytes:
    """Serialize ``frame`` as a single UTF-8 NDJSON line (compact JSON + ``\\n``)."""
    encoded = (frame.model_dump_json() + "\n").encode("utf-8")
    if len(encoded) > max_bytes:
        raise StreamProtocolError(
            f"message frame exceeds maximum size ({len(encoded)} > {max_bytes} bytes)",
            detail={"size_bytes": len(encoded), "max_bytes": max_bytes},
        )
    return encoded


def decode_frame(
    raw: bytes | str,
    *,
    site_id: str | None = None,
    max_bytes: int = MAX_FRAME_BYTES,
) -> MessageFrame:
    """Parse one NDJSON line or WebSocket text payload into a :class:`MessageFrame`."""
    if isinstance(raw, bytes):
        if len(raw) > max_bytes:
            raise StreamProtocolError(
                f"incoming frame exceeds maximum size ({len(raw)} > {max_bytes} bytes)",
                site_id=site_id,
                detail={"size_bytes": len(raw), "max_bytes": max_bytes},
            )
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise StreamProtocolError(
                f"incoming frame is not valid UTF-8: {exc}",
                site_id=site_id,
            ) from exc
    else:
        text = raw
        size = len(text.encode("utf-8"))
        if size > max_bytes:
            raise StreamProtocolError(
                f"incoming frame exceeds maximum size ({size} > {max_bytes} bytes)",
                site_id=site_id,
                detail={"size_bytes": size, "max_bytes": max_bytes},
            )
    stripped = text.strip()
    if not stripped:
        raise StreamProtocolError("incoming frame is empty", site_id=site_id)
    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise StreamProtocolError(
            f"incoming frame is not valid JSON: {exc}",
            site_id=site_id,
        ) from exc
    if not isinstance(parsed, dict):
        raise StreamProtocolError(
            "incoming frame must be a JSON object",
            site_id=site_id,
        )
    try:
        return MessageFrame.model_validate(parsed)
    except ValidationError as exc:
        raise StreamProtocolError(
            f"incoming frame violated envelope schema: {exc}",
            site_id=site_id,
        ) from exc


def transport_error_response(
    request: MessageFrame,
    *,
    message: str,
    code: str = TRANSPORT_UNAVAILABLE,
    retryable: bool = True,
    detail: dict[str, Any] | None = None,
) -> MessageFrame:
    """Build a typed ``ok=False`` response echoing ``request``'s correlation ID and method."""
    wire_detail = {str(k): str(v) for k, v in detail.items()} if detail else {}
    return MessageFrame(
        schema_version=request.schema_version,
        frame_type="response",
        correlation_id=request.correlation_id,
        method=request.method,
        ok=False,
        payload={},
        error=StreamErrorDetail(
            code=code,
            message=message,
            retryable=retryable,
            detail=wire_detail,
        ),
    )
