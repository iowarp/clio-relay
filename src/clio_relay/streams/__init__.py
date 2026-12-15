"""Host-agnostic bidirectional message streams over active relay links.

Relay carries opaque ``MessageFrame`` envelopes (matching ``clio.issuer.v1``)
between a site's ``0600`` ``SO_PEERCRED`` Unix domain socket (or direct stdio
peer) and a workstation upstream handler or WebSocket without any grant logic,
CLIO coupling, or secrets stored on the site.
"""

from __future__ import annotations

from clio_relay.streams.bridge import MessageBridge, RequestHandler, WebSocketUpstreamBridge
from clio_relay.streams.channel import (
    LocalSocketMessageStream,
    MessageStream,
    PipeMessageStream,
    StreamRegistry,
    WebSocketMessageStream,
)
from clio_relay.streams.errors import (
    STREAM_PROTOCOL_ERROR,
    TRANSPORT_UNAVAILABLE,
    StreamClosedError,
    StreamError,
    StreamLinkDownError,
    StreamProtocolError,
    StreamUpstreamUnavailableError,
)
from clio_relay.streams.routes import STREAM_ROUTE_PATH, STREAM_SOCKET_HEADER, mount_stream_routes
from clio_relay.streams.scoping import SiteStreamScope, site_stream_scope
from clio_relay.streams.site_socket import (
    READY_MARKER,
    REMOTE_SOCKET_BRIDGE_SCRIPT,
    SiteSocketMux,
    parse_ready_line,
    remote_bridge_command,
    resolve_site_socket_path,
    verify_peer_uid,
)
from clio_relay.streams.wire import (
    DEFAULT_SCHEMA_VERSION,
    HEARTBEAT_INTERVAL_S,
    HEARTBEAT_TIMEOUT_S,
    MAX_FRAME_BYTES,
    REMOTE_SOCKET_ENV,
    FrameType,
    MessageFrame,
    StreamErrorDetail,
    decode_frame,
    encode_frame,
    heartbeat_kind,
    transport_error_response,
)

__all__ = [
    "DEFAULT_SCHEMA_VERSION",
    "HEARTBEAT_INTERVAL_S",
    "HEARTBEAT_TIMEOUT_S",
    "MAX_FRAME_BYTES",
    "READY_MARKER",
    "REMOTE_SOCKET_BRIDGE_SCRIPT",
    "REMOTE_SOCKET_ENV",
    "STREAM_PROTOCOL_ERROR",
    "STREAM_ROUTE_PATH",
    "STREAM_SOCKET_HEADER",
    "TRANSPORT_UNAVAILABLE",
    "FrameType",
    "LocalSocketMessageStream",
    "MessageBridge",
    "MessageFrame",
    "MessageStream",
    "PipeMessageStream",
    "RequestHandler",
    "SiteSocketMux",
    "SiteStreamScope",
    "StreamClosedError",
    "StreamError",
    "StreamErrorDetail",
    "StreamLinkDownError",
    "StreamProtocolError",
    "StreamRegistry",
    "StreamUpstreamUnavailableError",
    "WebSocketMessageStream",
    "WebSocketUpstreamBridge",
    "decode_frame",
    "encode_frame",
    "heartbeat_kind",
    "mount_stream_routes",
    "parse_ready_line",
    "remote_bridge_command",
    "resolve_site_socket_path",
    "site_stream_scope",
    "transport_error_response",
    "verify_peer_uid",
]
