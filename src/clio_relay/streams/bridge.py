"""Workstation-side bridges connecting a site :class:`MessageStream` to an upstream.

Two host-agnostic ways to drive a site stream without coupling relay to any
particular host or grant implementation:

1. :class:`MessageBridge` — connects to an in-process async request handler and
   provides :meth:`MessageBridge.push` for workstation-to-site pushes.
2. :class:`WebSocketUpstreamBridge` — connects to any workstation WebSocket URL
   (with optional bearer token) carrying ``MessageFrame`` JSON text frames.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Self

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from clio_relay.streams.channel import MessageStream
from clio_relay.streams.errors import (
    TRANSPORT_UNAVAILABLE,
    StreamClosedError,
    StreamError,
    StreamLinkDownError,
    StreamProtocolError,
    StreamUpstreamUnavailableError,
)
from clio_relay.streams.wire import MessageFrame, decode_frame, transport_error_response

logger = logging.getLogger(__name__)

RequestHandler = Callable[[MessageFrame], Awaitable[MessageFrame]]


class MessageBridge:
    """Bridges a site :class:`MessageStream` to an in-process async request handler.

    - Incoming ``request`` frames from the site are dispatched concurrently to
      ``on_request`` and their responses are sent back over ``stream``.
    - If ``on_request`` raises a :class:`StreamError` or unexpected exception,
      a typed ``ok=False`` error response is sent back with ``correlation_id``
      preserved (never silently dropped).
    - :meth:`push` sends workstation-initiated ``push`` frames (such as
      ``grant_revoked``) directly to the site, failing closed with
      :class:`StreamLinkDownError` when the link is down.
    """

    def __init__(
        self,
        stream: MessageStream,
        *,
        on_request: RequestHandler,
        on_push: Callable[[MessageFrame], Awaitable[None]] | None = None,
    ) -> None:
        self.stream = stream
        self._on_request = on_request
        self._on_push = on_push
        self._task: asyncio.Task[None] | None = None
        self._inflight: set[asyncio.Task[None]] = set()
        self._closed = False
        self.last_error: StreamError | None = None

    @property
    def alive(self) -> bool:
        return not self._closed and self.stream.alive

    def start(self) -> asyncio.Task[None]:
        """Start pumping frames in a background task on the current event loop."""
        if self._task is None:
            self._task = asyncio.create_task(
                self.run(), name=f"relay-stream-bridge-{self.stream.site_id}"
            )
        return self._task

    async def run(self) -> None:
        """Pump frames until the stream closes or the link drops."""
        try:
            while not self._closed:
                frame = await self.stream.receive()
                if frame.frame_type == "request":
                    task = asyncio.create_task(self._dispatch_request(frame))
                    self._inflight.add(task)
                    task.add_done_callback(self._inflight.discard)
                elif frame.frame_type == "push" and self._on_push is not None:
                    task = asyncio.create_task(self._dispatch_push(frame))
                    self._inflight.add(task)
                    task.add_done_callback(self._inflight.discard)
        except StreamClosedError:
            return
        except StreamError as exc:
            self.last_error = exc
            raise
        finally:
            await self._cancel_inflight()

    async def _dispatch_push(self, frame: MessageFrame) -> None:
        if self._on_push is not None:
            await self._on_push(frame)

    async def _dispatch_request(self, request: MessageFrame) -> None:
        try:
            response = await self._on_request(request)
        except StreamError as exc:
            response = transport_error_response(
                request,
                code=exc.code,
                message=str(exc),
                retryable=exc.retryable,
                detail=exc.detail or None,
            )
        except Exception as exc:  # noqa: BLE001 - upstream handler failures return typed errors
            response = transport_error_response(
                request,
                code=TRANSPORT_UNAVAILABLE,
                message=f"upstream handler failed: {exc}",
                retryable=True,
            )
        with contextlib.suppress(StreamLinkDownError, StreamClosedError):
            await self.stream.send(response)

    async def push(self, frame: MessageFrame) -> None:
        """Push a workstation-initiated frame (for example a revoke push) to the site."""
        if self._closed:
            raise StreamClosedError(
                f"message bridge for {self.stream.site_id!r} is closed",
                site_id=self.stream.site_id,
            )
        await self.stream.push(frame)

    async def _cancel_inflight(self) -> None:
        for task in list(self._inflight):
            task.cancel()
        if self._inflight:
            await asyncio.gather(*self._inflight, return_exceptions=True)
        self._inflight.clear()

    async def close(self) -> None:
        """Stop the bridge and close the underlying site stream."""
        if self._closed:
            return
        self._closed = True
        await self.stream.close()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, StreamError):
                await self._task
        await self._cancel_inflight()

    async def __aenter__(self) -> Self:
        self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


class WebSocketUpstreamBridge:
    """Bridges a site :class:`MessageStream` to a workstation WebSocket upstream.

    Carries one :class:`MessageFrame` JSON text frame per message in both
    directions:

    - Site → Workstation: ``request`` frames (and any remote ``push`` frames).
    - Workstation → Site: ``response`` and server-initiated ``push`` frames
      (for example ``grant_revoked``).

    If the upstream WebSocket is down when a remote ``request`` arrives, the
    bridge immediately answers with a typed ``transport_unavailable`` error
    response instead of silently dropping or falling back.
    """

    def __init__(
        self,
        stream: MessageStream,
        *,
        upstream_url: str,
        bearer_token: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
        connect_timeout_s: float = 15.0,
    ) -> None:
        self.stream = stream
        self.upstream_url = upstream_url
        self._bearer_token = bearer_token
        self._extra_headers = dict(extra_headers) if extra_headers is not None else {}
        self._connect_timeout_s = connect_timeout_s
        self._ws: ClientConnection | None = None
        self._ws_lock = asyncio.Lock()
        self._closed = False
        self._task: asyncio.Task[None] | None = None
        self.last_error: StreamError | None = None

    @property
    def alive(self) -> bool:
        return (
            not self._closed
            and self.stream.alive
            and self._ws is not None
            and self._ws.close_code is None
        )

    def _headers(self) -> dict[str, str]:
        headers = dict(self._extra_headers)
        if self._bearer_token:
            headers["Authorization"] = f"Bearer {self._bearer_token}"
        return headers

    async def connect_upstream(self) -> ClientConnection:
        """Open the workstation WebSocket connection, raising typed errors on failure."""
        if self._ws is not None and self._ws.close_code is None:
            return self._ws
        try:
            self._ws = await connect(
                self.upstream_url,
                additional_headers=self._headers() or None,
                open_timeout=self._connect_timeout_s,
                max_size=self.stream.max_bytes,
            )
        except (OSError, TimeoutError, WebSocketException) as exc:
            err = StreamUpstreamUnavailableError(
                f"could not connect to workstation upstream {self.upstream_url}: {exc}",
                site_id=self.stream.site_id,
                detail={"upstream_url": self.upstream_url},
            )
            self.last_error = err
            raise err from exc
        return self._ws

    def start(self) -> asyncio.Task[None]:
        """Connect (if needed) and pump frames in a background task."""
        if self._task is None:
            self._task = asyncio.create_task(
                self.run(), name=f"relay-ws-bridge-{self.stream.site_id}"
            )
        return self._task

    async def wait(self) -> None:
        """Wait for the running bridge task to complete."""
        if self._task is not None:
            await self._task

    async def run(self) -> None:
        """Connect to the upstream WebSocket and pump frames in both directions."""
        ws = await self.connect_upstream()
        remote_to_ws = asyncio.create_task(self._pump_remote_to_upstream(ws))
        ws_to_remote = asyncio.create_task(self._pump_upstream_to_remote(ws))
        try:
            done, pending = await asyncio.wait(
                {remote_to_ws, ws_to_remote}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                exc = task.exception()
                if exc is not None and not isinstance(exc, StreamClosedError):
                    if isinstance(exc, StreamError):
                        self.last_error = exc
                    raise exc
        finally:
            await self._close_ws()

    async def _pump_remote_to_upstream(self, ws: ClientConnection) -> None:
        while not self._closed:
            frame = await self.stream.receive()
            payload = frame.model_dump_json()
            try:
                async with self._ws_lock:
                    await ws.send(payload)
            except (ConnectionClosed, WebSocketException, OSError) as exc:
                err = StreamUpstreamUnavailableError(
                    f"workstation upstream disconnected while forwarding to {self.upstream_url}: "
                    f"{exc}",
                    site_id=self.stream.site_id,
                )
                self.last_error = err
                if frame.frame_type == "request":
                    with contextlib.suppress(StreamLinkDownError, StreamClosedError):
                        await self.stream.send(
                            transport_error_response(
                                frame,
                                code=err.code,
                                message=str(err),
                                retryable=True,
                            )
                        )
                raise err from exc

    async def _pump_upstream_to_remote(self, ws: ClientConnection) -> None:
        while not self._closed:
            try:
                raw: Any = await ws.recv()
            except (ConnectionClosed, WebSocketException, OSError) as exc:
                if self._closed:
                    return
                err = StreamUpstreamUnavailableError(
                    f"workstation upstream {self.upstream_url} closed: {exc}",
                    site_id=self.stream.site_id,
                )
                self.last_error = err
                raise err from exc
            try:
                frame = decode_frame(
                    raw, site_id=self.stream.site_id, max_bytes=self.stream.max_bytes
                )
            except StreamProtocolError as exc:
                self.last_error = exc
                raise
            await self.stream.send(frame)

    async def push(self, frame: MessageFrame) -> None:
        """Push a frame directly to the site stream."""
        if self._closed:
            raise StreamClosedError(
                f"message bridge for {self.stream.site_id!r} is closed",
                site_id=self.stream.site_id,
            )
        await self.stream.push(frame)

    async def _close_ws(self) -> None:
        ws, self._ws = self._ws, None
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.close()

    async def close(self) -> None:
        """Close the upstream WebSocket and the underlying site stream."""
        if self._closed:
            return
        self._closed = True
        await self._close_ws()
        await self.stream.close()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, StreamError):
                await self._task

    async def __aenter__(self) -> Self:
        await self.connect_upstream()
        self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()
