"""Site-side ``0600`` ``SO_PEERCRED`` Unix domain socket multiplexer for message streams.

Used in two identical ways:

1. In-process (:class:`SiteSocketMux`), by the worker's site server and the
   ``local`` adapter.
2. Over an active SSH channel (:func:`remote_bridge_command`), running the same
   stdlib-only asyncio multiplexer with zero third-party site dependencies and
   zero files or secrets written to disk.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import shlex
import socket
import struct
import sys
import zlib
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Final, cast

from clio_relay.streams.errors import StreamLinkDownError, StreamProtocolError
from clio_relay.streams.scoping import SiteStreamScope
from clio_relay.streams.wire import MAX_FRAME_BYTES, MessageFrame, decode_frame, encode_frame

READY_MARKER: Final[str] = "CLIO_RELAY_STREAM_READY "


def resolve_site_socket_path(scope: SiteStreamScope, socket_path: str | None = None) -> Path:
    """Resolve the site-side Unix socket path for ``scope``."""
    if socket_path:
        return Path(os.path.expanduser(socket_path))
    xdg = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    if xdg:
        base = Path(xdg)
        if base.is_dir() and os.access(base, os.W_OK | os.X_OK):
            return base / scope.default_socket_relpath
    getuid = cast(Callable[[], int] | None, getattr(os, "getuid", None))
    uid = int(getuid()) if getuid is not None else 0
    return Path("/tmp") / f"clio-relay-{uid}" / scope.default_socket_relpath


def _ensure_private_dir(directory: Path) -> None:
    """Create ``directory`` and enforce ``0700`` permissions on POSIX."""
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    if sys.platform != "win32":
        os.chmod(directory, 0o700)
        parent = directory.parent
        if parent.name == "clio-relay" or parent.name.startswith("clio-relay-"):
            with contextlib.suppress(OSError):
                os.chmod(parent, 0o700)


def verify_peer_uid(sock: socket.socket) -> bool:
    """Verify via ``SO_PEERCRED`` (Linux) that the connected Unix socket peer has our UID."""
    getuid = cast(Callable[[], int] | None, getattr(os, "getuid", None))
    if getuid is None:
        return True
    expected_uid = int(getuid())
    so_peercred = getattr(socket, "SO_PEERCRED", None)
    if isinstance(so_peercred, int):
        try:
            raw = sock.getsockopt(socket.SOL_SOCKET, so_peercred, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", raw)
        except OSError:
            return False
        return uid == expected_uid
    return True


def _bind_private_unix_socket(path: Path) -> socket.socket:
    """Bind a ``0600`` ``AF_UNIX`` listening socket inside a ``0700`` directory."""
    af_unix = getattr(socket, "AF_UNIX", None)
    if not isinstance(af_unix, int):
        raise StreamLinkDownError(
            "Unix domain sockets are not supported on this platform",
            retryable=False,
        )
    _ensure_private_dir(path.parent)
    with contextlib.suppress(FileNotFoundError):
        path.unlink()
    sock = socket.socket(af_unix, socket.SOCK_STREAM)
    try:
        sock.bind(str(path))
        if sys.platform != "win32":
            os.chmod(path, 0o600)
        sock.listen(32)
        sock.setblocking(False)
    except BaseException:
        sock.close()
        with contextlib.suppress(OSError):
            path.unlink()
        raise
    return sock


class SiteSocketMux:
    """Multiplexes NDJSON :class:`MessageFrame` traffic across local ``0600`` Unix clients.

    - Frames arriving from any verified local client are forwarded to ``on_upstream``
      (workstation side). Requests record ``correlation_id -> client_id`` in memory only.
    - ``deliver(frame)`` routes ``response`` frames to the requesting client and
      broadcasts ``push`` frames to every connected local client.
    - Closing immediately tears down all client connections and unlinks the socket.
    """

    def __init__(
        self,
        socket_path: Path,
        *,
        on_upstream: Callable[[MessageFrame], Awaitable[None]],
        site_id: str | None = None,
        max_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        self.socket_path = socket_path
        self._on_upstream = on_upstream
        self._site_id = site_id
        self._max_bytes = max_bytes
        self._server: asyncio.AbstractServer | None = None
        self._clients: dict[int, asyncio.StreamWriter] = {}
        self._pending: dict[str, int] = {}
        self._next_id = 0
        self._closed = False
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def alive(self) -> bool:
        return self._server is not None and not self._closed

    async def start(self) -> Path:
        """Bind the ``0600`` Unix socket and start accepting local same-UID clients."""
        if self._server is not None:
            return self.socket_path
        start_unix = cast(
            Callable[..., Awaitable[asyncio.Server]] | None,
            getattr(asyncio, "start_unix_server", None),
        )
        if start_unix is None:
            raise StreamLinkDownError(
                "asyncio Unix domain socket servers are not supported on this platform",
                site_id=self._site_id,
                retryable=False,
            )
        sock = _bind_private_unix_socket(self.socket_path)
        try:
            self._server = await start_unix(
                self._handle_client,
                sock=sock,
                limit=self._max_bytes,
            )
        except BaseException:
            sock.close()
            with contextlib.suppress(OSError):
                self.socket_path.unlink()
            raise
        return self.socket_path

    async def deliver(self, frame: MessageFrame) -> None:
        """Deliver a frame arriving from the workstation to local socket client(s)."""
        if self._closed:
            return
        encoded = encode_frame(frame, max_bytes=self._max_bytes)
        if frame.frame_type == "push":
            targets = list(self._clients.items())
        else:
            client_id = self._pending.pop(frame.correlation_id, None)
            if client_id is None:
                return
            writer = self._clients.get(client_id)
            targets = [(client_id, writer)] if writer is not None else []
        for cid, writer in targets:
            try:
                writer.write(encoded)
                await writer.drain()
            except (OSError, ConnectionError):
                self._drop_client(cid)

    async def close(self) -> None:
        """Close the listening socket, drop all clients, and unlink the socket path."""
        if self._closed:
            return
        self._closed = True
        server, self._server = self._server, None
        if server is not None:
            server.close()
            with contextlib.suppress(OSError):
                await server.wait_closed()
        for cid in list(self._clients):
            self._drop_client(cid)
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._pending.clear()
        with contextlib.suppress(OSError):
            self.socket_path.unlink()
        with contextlib.suppress(OSError):
            self.socket_path.parent.rmdir()

    def _drop_client(self, client_id: int) -> None:
        writer = self._clients.pop(client_id, None)
        for corr, owner in list(self._pending.items()):
            if owner == client_id:
                self._pending.pop(corr, None)
        if writer is not None:
            with contextlib.suppress(OSError):
                writer.close()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        sock = writer.get_extra_info("socket")
        if sock is None or not verify_peer_uid(sock):
            writer.close()
            if task is not None:
                self._tasks.discard(task)
            return
        self._next_id += 1
        client_id = self._next_id
        self._clients[client_id] = writer
        try:
            while not self._closed:
                raw = await reader.readline()
                if not raw:
                    break
                if not raw.strip():
                    continue
                try:
                    frame = decode_frame(raw, site_id=self._site_id, max_bytes=self._max_bytes)
                except StreamProtocolError:
                    break
                if frame.frame_type == "request":
                    self._pending[frame.correlation_id] = client_id
                await self._on_upstream(frame)
        except (asyncio.CancelledError, OSError, ConnectionError, ValueError):
            pass
        finally:
            self._drop_client(client_id)
            if task is not None:
                self._tasks.discard(task)


# Stdlib-only POSIX bridge executed over a held SSH channel.
# Keeps stdout 100% pure NDJSON frames; announces readiness on stderr with READY_MARKER.
REMOTE_SOCKET_BRIDGE_SCRIPT: Final[str] = r"""
import asyncio, contextlib, json, os, signal, socket, struct, sys

READY_MARKER = "CLIO_RELAY_STREAM_READY "

def parse_args(argv):
    scope_key = ""
    socket_path = ""
    max_bytes = 1048576
    i = 0
    while i < len(argv):
        a = argv[i]
        if a == "--scope-key" and i + 1 < len(argv):
            scope_key = argv[i + 1]; i += 2
        elif a == "--socket-path" and i + 1 < len(argv):
            socket_path = argv[i + 1]; i += 2
        elif a == "--max-bytes" and i + 1 < len(argv):
            max_bytes = int(argv[i + 1]); i += 2
        else:
            i += 1
    return scope_key, socket_path, max_bytes

def resolve_path(scope_key, explicit):
    if explicit:
        return os.path.expanduser(explicit)
    xdg = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    if xdg and os.path.isdir(xdg) and os.access(xdg, os.W_OK | os.X_OK):
        base = xdg
    else:
        base = f"/tmp/clio-relay-{os.getuid()}"
    return os.path.join(base, "clio-relay", scope_key, "issuer.sock")

def verify_peer(sock):
    so_peercred = getattr(socket, "SO_PEERCRED", None)
    if isinstance(so_peercred, int):
        try:
            raw = sock.getsockopt(socket.SOL_SOCKET, so_peercred, struct.calcsize("3i"))
            _, uid, _ = struct.unpack("3i", raw)
            return uid == os.getuid()
        except OSError:
            return False
    return True

def bind_unix(path):
    parent = os.path.dirname(path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    os.chmod(parent, 0o700)
    grand = os.path.dirname(parent)
    if os.path.basename(grand) == "clio-relay" or os.path.basename(grand).startswith("clio-relay-"):
        with contextlib.suppress(OSError):
            os.chmod(grand, 0o700)
    with contextlib.suppress(FileNotFoundError):
        os.unlink(path)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.bind(path)
        os.chmod(path, 0o600)
        sock.listen(32)
        sock.setblocking(False)
    except BaseException:
        sock.close()
        with contextlib.suppress(OSError):
            os.unlink(path)
        raise
    return sock

async def main():
    scope_key, explicit, max_bytes = parse_args(sys.argv[1:])
    path = resolve_path(scope_key, explicit)
    clients = {}
    pending = {}
    next_id = 0
    closed = False
    stdout_lock = asyncio.Lock()
    stop_event = asyncio.Event()

    def drop_client(cid):
        w = clients.pop(cid, None)
        for corr, owner in list(pending.items()):
            if owner == cid:
                pending.pop(corr, None)
        if w is not None:
            with contextlib.suppress(OSError):
                w.close()

    async def write_stdout(line_bytes):
        async with stdout_lock:
            sys.stdout.buffer.write(line_bytes)
            sys.stdout.buffer.flush()

    async def handle_client(reader, writer):
        nonlocal next_id
        sock = writer.get_extra_info("socket")
        if sock is None or not verify_peer(sock):
            writer.close()
            return
        next_id += 1
        cid = next_id
        clients[cid] = writer
        try:
            while not closed:
                raw = await reader.readline()
                if not raw:
                    break
                if len(raw) > max_bytes:
                    break
                stripped = raw.strip()
                if not stripped:
                    continue
                try:
                    doc = json.loads(stripped.decode("utf-8"))
                except Exception:
                    break
                if not isinstance(doc, dict):
                    break
                if doc.get("frame_type") == "request":
                    corr = doc.get("correlation_id")
                    if isinstance(corr, str) and corr:
                        pending[corr] = cid
                line = (json.dumps(doc, separators=(",", ":")) + "\n").encode("utf-8")
                await write_stdout(line)
        except Exception:
            pass
        finally:
            drop_client(cid)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError, ValueError):
            loop.add_signal_handler(sig, stop_event.set)

    sock = bind_unix(path)
    server = await asyncio.start_unix_server(handle_client, sock=sock, limit=max_bytes)

    stdin_reader = asyncio.StreamReader(limit=max_bytes)
    stdin_proto = asyncio.StreamReaderProtocol(stdin_reader)
    await loop.connect_read_pipe(lambda: stdin_proto, sys.stdin.buffer)

    sys.stderr.write(READY_MARKER + json.dumps({"socket_path": path}) + "\n")
    sys.stderr.flush()

    async def pump_stdin():
        try:
            while not stop_event.is_set():
                raw = await stdin_reader.readline()
                if not raw:
                    break
                if len(raw) > max_bytes:
                    continue
                stripped = raw.strip()
                if not stripped:
                    continue
                try:
                    doc = json.loads(stripped.decode("utf-8"))
                except Exception:
                    continue
                if not isinstance(doc, dict):
                    continue
                line = (json.dumps(doc, separators=(",", ":")) + "\n").encode("utf-8")
                ftype = doc.get("frame_type")
                if ftype == "push":
                    targets = list(clients.items())
                else:
                    corr = doc.get("correlation_id")
                    cid = pending.pop(corr, None) if isinstance(corr, str) else None
                    w = clients.get(cid) if cid is not None else None
                    targets = [(cid, w)] if (cid is not None and w is not None) else []
                for cid, w in targets:
                    try:
                        w.write(line)
                        await w.drain()
                    except OSError:
                        drop_client(cid)
        finally:
            stop_event.set()

    pump_task = asyncio.create_task(pump_stdin())
    try:
        await stop_event.wait()
    finally:
        closed = True
        pump_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pump_task
        server.close()
        with contextlib.suppress(OSError):
            await server.wait_closed()
        for cid in list(clients):
            drop_client(cid)
        with contextlib.suppress(OSError):
            os.unlink(path)
        with contextlib.suppress(OSError):
            os.rmdir(os.path.dirname(path))

asyncio.run(main())
"""

_COMPRESSED_BRIDGE: Final[str] = base64.b64encode(
    zlib.compress(REMOTE_SOCKET_BRIDGE_SCRIPT.encode("utf-8"), level=9)
).decode("ascii")


def remote_bridge_command(
    scope: SiteStreamScope,
    *,
    socket_path: str | None = None,
    max_bytes: int = MAX_FRAME_BYTES,
) -> str:
    """Build the POSIX shell command that runs the ``0600`` Unix-socket bridge over SSH.

    Selects relay's managed Python when present, falling back to ``python3`` or ``python``.
    Leaves ``stdin`` and ``stdout`` untouched for pure NDJSON framing.
    """
    runner = f"import base64,zlib;exec(zlib.decompress(base64.b64decode({_COMPRESSED_BRIDGE!r})))"
    args = ["--scope-key", scope.scope_key, "--max-bytes", str(max_bytes)]
    if socket_path:
        args += ["--socket-path", socket_path]
    quoted_args = " ".join(shlex.quote(arg) for arg in args)
    return (
        'PY=""; '
        'for c in "$HOME"/.clio-relay/uv-python/*/bin/python3 "$(command -v python3 2>/dev/null)" '
        '"$(command -v python 2>/dev/null)"; do '
        'if [ -n "$c" ] && [ -x "$c" ]; then PY="$c"; break; fi; done; '
        'if [ -z "$PY" ]; then echo "clio-relay: python3 not found on site" >&2; exit 127; fi; '
        f'exec "$PY" -u -c {shlex.quote(runner)} {quoted_args}'
    )


def parse_ready_line(line: str) -> str | None:
    """Parse ``CLIO_RELAY_STREAM_READY {...}`` from the remote bridge's stderr."""
    text = line.strip()
    if not text.startswith(READY_MARKER):
        return None
    try:
        doc: Any = json.loads(text[len(READY_MARKER) :])
    except json.JSONDecodeError:
        return None
    if isinstance(doc, dict):
        sock_path = cast(dict[str, Any], doc).get("socket_path")
        if isinstance(sock_path, str):
            return sock_path
    return None
