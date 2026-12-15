"""Full-duplex, per-site message stream implementations and registry."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Self

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed, WebSocketException

from clio_relay.streams.errors import (
    StreamClosedError,
    StreamLinkDownError,
    StreamProtocolError,
)
from clio_relay.streams.scoping import SiteStreamScope
from clio_relay.streams.site_socket import SiteSocketMux
from clio_relay.streams.wire import MAX_FRAME_BYTES, MessageFrame, decode_frame, encode_frame

logger = logging.getLogger(__name__)


class MessageStream(ABC):
    """One full-duplex, opaque :class:`MessageFrame` stream over an active relay link."""

    def __init__(
        self,
        scope: SiteStreamScope,
        *,
        remote_socket_path: str | None = None,
        max_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        self.scope = scope
        self.remote_socket_path = remote_socket_path
        self.max_bytes = max_bytes
        self._closed = False

    @property
    def site_id(self) -> str:
        """Return the site this stream is scoped to."""
        return self.scope.site_id

    @property
    @abstractmethod
    def alive(self) -> bool:
        """Return ``True`` only while the underlying relay link and channel are up."""

    @abstractmethod
    async def send(self, frame: MessageFrame) -> None:
        """Send one framed message toward the remote site.

        Raises :class:`StreamLinkDownError` when the link is down and
        :class:`StreamClosedError` after :meth:`close`.
        """

    @abstractmethod
    async def receive(self, *, timeout_s: float | None = None) -> MessageFrame:
        """Receive the next framed message from the remote site.

        Raises :class:`StreamLinkDownError` on unexpected link drop,
        :class:`StreamClosedError` after :meth:`close`, and ``TimeoutError`` on
        ``timeout_s`` expiry.
        """

    async def push(self, frame: MessageFrame) -> None:
        """Send a workstation-initiated ``push`` frame (for example a revoke push)."""
        if frame.frame_type != "push":
            raise StreamProtocolError(
                f"push() requires frame_type='push', got {frame.frame_type!r}",
                site_id=self.site_id,
            )
        await self.send(frame)

    @abstractmethod
    async def close(self) -> None:
        """Close the stream and tear down any site-side bridge resources."""

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> MessageFrame:
        try:
            return await self.receive()
        except StreamClosedError:
            raise StopAsyncIteration from None


class PipeMessageStream(MessageStream):
    """NDJSON :class:`MessageStream` over any async line reader and byte writer.

    Used by both the ``ssh`` adapter (dispatching onto ``held.runner``) and the
    ``local`` adapter (stdio subprocess).
    """

    def __init__(
        self,
        scope: SiteStreamScope,
        *,
        read_line: Callable[[], Awaitable[bytes]],
        write_bytes: Callable[[bytes], Awaitable[None]],
        is_alive: Callable[[], bool],
        on_close: Callable[[], Awaitable[None]],
        remote_socket_path: str | None = None,
        stderr_tail: Callable[[], str] | None = None,
        max_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        super().__init__(scope, remote_socket_path=remote_socket_path, max_bytes=max_bytes)
        self._read_line = read_line
        self._write_bytes = write_bytes
        self._is_alive = is_alive
        self._on_close = on_close
        self._stderr_tail = stderr_tail
        self._send_lock = asyncio.Lock()

    @property
    def alive(self) -> bool:
        return not self._closed and self._is_alive()

    def _link_down(self, reason: str) -> StreamLinkDownError:
        detail: dict[str, Any] = {"site_id": self.site_id, "adapter": self.scope.adapter}
        if self._stderr_tail is not None:
            tail = self._stderr_tail().strip()
            if tail:
                detail["stderr"] = tail[-1000:]
        return StreamLinkDownError(reason, site_id=self.site_id, detail=detail)

    async def send(self, frame: MessageFrame) -> None:
        if self._closed:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        if not self._is_alive():
            raise self._link_down(f"the active link to {self.site_id!r} is down")
        encoded = encode_frame(frame, max_bytes=self.max_bytes)
        async with self._send_lock:
            if self._closed:
                raise StreamClosedError(
                    f"message stream for {self.site_id!r} is closed", site_id=self.site_id
                )
            try:
                await self._write_bytes(encoded)
            except StreamClosedError:
                raise
            except StreamLinkDownError:
                raise
            except (OSError, ConnectionError, EOFError, RuntimeError) as exc:
                raise self._link_down(
                    f"failed to send message over link to {self.site_id!r}: {exc}"
                ) from exc

    async def receive(self, *, timeout_s: float | None = None) -> MessageFrame:
        if self._closed:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        while True:
            try:
                coro = self._read_line()
                raw = await (
                    asyncio.wait_for(coro, timeout=timeout_s) if timeout_s is not None else coro
                )
            except TimeoutError:
                raise
            except StreamClosedError:
                raise
            except StreamLinkDownError:
                raise
            except (OSError, ConnectionError, EOFError, RuntimeError) as exc:
                if self._closed:
                    raise StreamClosedError(
                        f"message stream for {self.site_id!r} is closed", site_id=self.site_id
                    ) from exc
                raise self._link_down(
                    f"the active link to {self.site_id!r} dropped while receiving: {exc}"
                ) from exc
            if not raw:
                if self._closed:
                    raise StreamClosedError(
                        f"message stream for {self.site_id!r} is closed", site_id=self.site_id
                    )
                raise self._link_down(f"the active link to {self.site_id!r} closed unexpectedly")
            if not raw.strip():
                continue
            return decode_frame(raw, site_id=self.site_id, max_bytes=self.max_bytes)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(Exception):
            await self._on_close()


class WebSocketMessageStream(MessageStream):
    """Full-duplex :class:`MessageStream` carried over an authenticated WebSocket.

    Used by the ``worker`` adapter over its unified ``Link`` (``ssh``, ``stcp``,
    or ``xtcp``).
    """

    def __init__(
        self,
        scope: SiteStreamScope,
        websocket: ClientConnection,
        *,
        remote_socket_path: str | None = None,
        link_alive: Callable[[], bool] | None = None,
        on_close: Callable[[], Awaitable[None]] | None = None,
        max_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        super().__init__(scope, remote_socket_path=remote_socket_path, max_bytes=max_bytes)
        self._ws = websocket
        self._link_alive = link_alive
        self._on_close = on_close
        self._send_lock = asyncio.Lock()

    @property
    def alive(self) -> bool:
        if self._closed:
            return False
        if self._link_alive is not None and not self._link_alive():
            return False
        return self._ws.close_code is None

    async def send(self, frame: MessageFrame) -> None:
        if self._closed:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        if not self.alive:
            raise StreamLinkDownError(
                f"the active worker link to {self.site_id!r} is down",
                site_id=self.site_id,
            )
        payload = encode_frame(frame, max_bytes=self.max_bytes).decode("utf-8").rstrip("\n")
        async with self._send_lock:
            try:
                await self._ws.send(payload)
            except (ConnectionClosed, WebSocketException, OSError) as exc:
                raise StreamLinkDownError(
                    f"the worker link to {self.site_id!r} dropped while sending: {exc}",
                    site_id=self.site_id,
                ) from exc

    async def receive(self, *, timeout_s: float | None = None) -> MessageFrame:
        if self._closed:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        try:
            coro = self._ws.recv()
            raw = await (
                asyncio.wait_for(coro, timeout=timeout_s) if timeout_s is not None else coro
            )
        except TimeoutError:
            raise
        except (ConnectionClosed, WebSocketException, OSError) as exc:
            if self._closed:
                raise StreamClosedError(
                    f"message stream for {self.site_id!r} is closed", site_id=self.site_id
                ) from exc
            raise StreamLinkDownError(
                f"the worker link to {self.site_id!r} dropped while receiving: {exc}",
                site_id=self.site_id,
            ) from exc
        return decode_frame(raw, site_id=self.site_id, max_bytes=self.max_bytes)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(Exception):
            await self._ws.close()
        if self._on_close is not None:
            with contextlib.suppress(Exception):
                await self._on_close()


class LocalSocketMessageStream(MessageStream):
    """In-process :class:`MessageStream` backed by a local ``0600`` :class:`SiteSocketMux`."""

    def __init__(
        self,
        scope: SiteStreamScope,
        socket_path: Path,
        *,
        max_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        super().__init__(scope, remote_socket_path=str(socket_path), max_bytes=max_bytes)
        self._inbox: asyncio.Queue[MessageFrame | None] = asyncio.Queue(maxsize=256)
        self._mux = SiteSocketMux(
            socket_path,
            on_upstream=self._enqueue,
            site_id=scope.site_id,
            max_bytes=max_bytes,
        )

    async def _enqueue(self, frame: MessageFrame) -> None:
        if not self._closed:
            await self._inbox.put(frame)

    async def start(self) -> Self:
        """Bind the ``0600`` Unix socket and begin accepting local clients."""
        bound = await self._mux.start()
        self.remote_socket_path = str(bound)
        return self

    @property
    def alive(self) -> bool:
        return not self._closed and self._mux.alive

    async def send(self, frame: MessageFrame) -> None:
        if self._closed:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        if not self._mux.alive:
            raise StreamLinkDownError(
                f"the local stream socket for {self.site_id!r} is not listening",
                site_id=self.site_id,
            )
        await self._mux.deliver(frame)

    async def receive(self, *, timeout_s: float | None = None) -> MessageFrame:
        if self._closed:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        coro = self._inbox.get()
        item = await (asyncio.wait_for(coro, timeout=timeout_s) if timeout_s is not None else coro)
        if item is None:
            raise StreamClosedError(
                f"message stream for {self.site_id!r} is closed", site_id=self.site_id
            )
        return item

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._mux.close()
        with contextlib.suppress(asyncio.QueueFull):
            self._inbox.put_nowait(None)


class StreamRegistry:
    """Tracks active per-site message streams owned by one :class:`RelayService`."""

    def __init__(self) -> None:
        self._streams: dict[str, set[MessageStream]] = {}

    def register(self, stream: MessageStream) -> MessageStream:
        """Record ``stream`` under its ``site_id``."""
        self._streams.setdefault(stream.site_id, set()).add(stream)
        return stream

    def unregister(self, stream: MessageStream) -> None:
        """Remove ``stream`` from tracking."""
        bucket = self._streams.get(stream.site_id)
        if bucket is not None:
            bucket.discard(stream)
            if not bucket:
                self._streams.pop(stream.site_id, None)

    def active_for(self, site_id: str) -> list[MessageStream]:
        """Return currently alive streams scoped to ``site_id``."""
        bucket = self._streams.get(site_id)
        if not bucket:
            return []
        live = [s for s in bucket if s.alive]
        if len(live) != len(bucket):
            if live:
                self._streams[site_id] = set(live)
            else:
                self._streams.pop(site_id, None)
        return live

    async def close_site(self, site_id: str) -> int:
        """Close every stream scoped to ``site_id`` and return how many were closed."""
        streams = list(self._streams.pop(site_id, ()))
        for stream in streams:
            with contextlib.suppress(Exception):
                await stream.close()
        return len(streams)

    async def close_all(self) -> int:
        """Close every tracked stream across all sites."""
        total = 0
        for site_id in list(self._streams):
            total += await self.close_site(site_id)
        return total
