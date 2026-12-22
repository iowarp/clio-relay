"""Authenticated WebSocket route on relay's HTTP server for per-site message streams.

Mounted at ``/relay/sites/{site_id}/stream`` when relay runs over Streamable HTTP
(``clio-relay serve --http``). Authenticated with the relay HTTP bearer token so
any local host process can attach to an active site's message stream over loopback.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
from typing import TYPE_CHECKING, Any, cast

from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect

from clio_relay.jobs.refusals import Refusal
from clio_relay.streams.errors import (
    StreamClosedError,
    StreamError,
    StreamProtocolError,
)
from clio_relay.streams.wire import decode_frame

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

STREAM_ROUTE_PATH = "/relay/sites/{site_id}/stream"
STREAM_SOCKET_HEADER = "x-relay-stream-socket"


def _authorized_bearer(header: str | None, expected_token: str) -> bool:
    if not header:
        return False
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return False
    return hmac.compare_digest(token.encode("utf-8"), expected_token.encode("utf-8"))


def mount_stream_routes(server: Any, service: RelayService, *, bearer_token: str) -> None:
    """Attach the authenticated ``/relay/sites/{site_id}/stream`` WebSocket route."""

    async def site_stream_endpoint(websocket: WebSocket) -> None:
        if not _authorized_bearer(websocket.headers.get("authorization"), bearer_token):
            await websocket.close(code=4401, reason="unauthorized")
            return
        site_id = str(websocket.path_params.get("site_id", "")).strip()
        socket_path = websocket.query_params.get("socket_path") or None
        try:
            stream = await service.open_stream(site_id, socket_path=socket_path)
        except Refusal as refusal:
            await websocket.close(
                code=4400, reason=f"{refusal.reason.value}: {refusal.message}"[:120]
            )
            return
        except StreamError as exc:
            await websocket.close(code=4503, reason=f"{exc.code}: {exc}"[:120])
            return

        accept_headers: list[tuple[bytes, bytes]] = []
        if stream.remote_socket_path:
            accept_headers.append(
                (STREAM_SOCKET_HEADER.encode("ascii"), stream.remote_socket_path.encode("utf-8"))
            )
        await websocket.accept(headers=accept_headers)

        async def remote_to_client() -> None:
            while True:
                frame = await stream.receive()
                await websocket.send_text(frame.model_dump_json())

        async def client_to_remote() -> None:
            while True:
                raw = await websocket.receive_text()
                frame = decode_frame(raw, site_id=site_id, max_bytes=stream.max_bytes)
                await stream.send(frame)

        r2c = asyncio.create_task(remote_to_client())
        c2r = asyncio.create_task(client_to_remote())
        try:
            done, pending = await asyncio.wait({r2c, c2r}, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                exc = task.exception()
                if exc is None or isinstance(exc, (WebSocketDisconnect, StreamClosedError)):
                    continue
                if isinstance(exc, StreamProtocolError):
                    with contextlib.suppress(Exception):
                        await websocket.close(code=1003, reason=str(exc)[:120])
                elif isinstance(exc, StreamError):
                    with contextlib.suppress(Exception):
                        await websocket.close(code=1011, reason=f"{exc.code}: {exc}"[:120])
        finally:
            await stream.close()
            service.streams.unregister(stream)

    add_route = getattr(server, "_additional_http_routes", None)
    if isinstance(add_route, list):
        cast(list[Any], add_route).append(
            WebSocketRoute(STREAM_ROUTE_PATH, endpoint=site_stream_endpoint)
        )
