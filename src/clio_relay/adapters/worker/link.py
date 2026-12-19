"""The held link to one placed worker, from relay's side.

One :class:`~clio_relay.links.Link` carries every call, whatever its protocol:
an ssh forward, frp ``stcp`` through the rendezvous host, or frp ``xtcp``
straight to the site with ``stcp`` carrying calls while there is no hole
(:mod:`clio_relay.links` picks, falls back and says so in :meth:`WorkerConnection.path`).
Bring-up waits for the worker's ``/healthz`` through the link, then reads its
status. Each HTTP stream proves the worker's identity before it carries the
bearer token: the worker signs a fresh nonce with the session owner token,
which relay minted at placement and keeps in the link file, so relay checks
the signature itself.

A worker that does not report :data:`WORKER_PROTOCOL` was placed by an older
relay. The link refuses it with :class:`WorkerOutdated` for calls. The adapter
places a current worker in its stead when its link was stored by other relay
code (:func:`relay_code`), so a release never keeps a worker an earlier one
placed. It does that through the old worker, which it still reaches for that
when it speaks :data:`REPLACE_FROM_PROTOCOL` or later, so an update asks for no
sign-in; only a worker it cannot reach any more asks for one.
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import hmac
import http.client
import json
import secrets
import threading
import time
import urllib.parse
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast

import clio_relay
from clio_relay.control_channel import ChannelDropped, ChannelEndpoint
from clio_relay.errors import RelayError
from clio_relay.links import FrpRoute, Link, LinkFailed, LinkPath, LinkPort, LinkSpec, SshRoute
from clio_relay.session_api import (
    OWNER_SESSION_ID_HEADER,
    SESSION_GENERATION_ID_HEADER,
    session_identity_document,
)

if TYPE_CHECKING:
    from clio_relay.adapters.worker.config import Rendezvous, WorkerLink

WORKER_PROTOCOL: Final = 8
"""3: the site's local adapter hands package jobs to ``jarvis ppl submit``. 4: it also
stops them, installs their software and installs jarvis-cd (``/stop``, ``/install``,
``/install-jarvis``), and takes multi-package pipelines. 5: it runs light on the login
node, one per user and site, exits when idle, refuses direct jobs on a batch host, stops
on ``/shutdown``, and holds an ``stcp`` or ``xtcp`` proxy as placement chose. 6: its
link is one of ``ssh``, ``stcp`` or ``xtcp`` (:mod:`clio_relay.links`); for ``xtcp`` it
holds the ``stcp`` proxy too, so calls have a path while the punch fails. 7: it reports
its :func:`relay_code`, and works in the ``work_dir`` relay sends, relay's directory on
the account, which the ``ssh`` adapter shares. 8: it serves ``/adapter/vault`` and sets
``transport.useEncryption = true`` on its frp proxies."""
REPLACE_FROM_PROTOCOL: Final = 7
"""The oldest worker protocol whose worker can place its successor: it writes files,
runs a command and stops on ``/shutdown`` as the replacement needs."""
MAX_RESPONSE_BYTES: Final = 8 * 1024 * 1024
_IDLE_STREAMS: Final = 4
# The site keeps an idle stream open for 300 s; relay drops its own sooner.
_IDLE_STREAM_S: Final = 60.0
_STREAM_CONNECT_S: Final = 30.0
_READY_S: Final = 30.0


class WorkerOutdated(RelayError):
    """The worker was placed by an older relay and has to be placed again."""


class CallDeadline(RelayError):
    """One call's answer did not arrive in full within its whole-call deadline.

    Only the call's own stream is closed: the link and the calls beside it on
    other streams carry on, so a caller may try the call again.
    """


_BODY_READ_BYTES: Final = 256 * 1024


_NOT_CODE = {"__pycache__", "_build_info.json"}


@functools.cache
def relay_code() -> str:
    """Return a digest of the relay code this process runs.

    It covers every file of the ``clio_relay`` package but compiled files and the
    build stamp, with line ends made LF, so a wheel and the tree it was built
    from agree. A worker link stored by other code places the worker again.
    """
    root = Path(clio_relay.__file__).resolve().parent
    digest = hashlib.sha256()
    found = sorted(
        (path.relative_to(root).as_posix(), path)
        for path in root.rglob("*")
        if path.is_file()
        and path.suffix != ".pyc"
        and not _NOT_CODE.intersection(path.relative_to(root).parts)
    )
    for name, path in found:
        digest.update(name.encode("utf-8") + b"\0")
        digest.update(path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


class WorkerConnection:
    """One held link to one placed worker."""

    def __init__(
        self,
        *,
        spec: LinkSpec,
        cluster: str,
        session_id: str,
        generation_id: str,
        remote_api_port: int,
        api_token: str,
        session_owner_token: str,
        oldest_protocol: int = WORKER_PROTOCOL,
    ) -> None:
        self._spec = spec
        self._oldest = oldest_protocol
        self.status: dict[str, object] = {}
        self._cluster = cluster
        self._session_id = session_id
        self._generation_id = generation_id
        self._port = remote_api_port
        self._api_token = api_token
        self._owner_token = session_owner_token
        self._link: Link | None = None
        self._endpoint: ChannelEndpoint | None = None
        self._lock = threading.Lock()
        self._closed = False
        self._idle: list[tuple[float, http.client.HTTPConnection]] = []

    @property
    def cluster(self) -> str:
        return self._cluster

    @property
    def spec(self) -> LinkSpec:
        return self._spec

    @property
    def connected(self) -> bool:
        link = self._link
        return link is not None and link.alive()

    def path(self) -> LinkPath | None:
        """Return which protocol carries the calls, or None before ``connect``."""
        link = self._link
        return link.path() if link is not None else None

    def connect(self) -> None:
        """Start the link, wait for the worker through it, then check who answers.

        A link that does not come up raises :class:`~clio_relay.links.LinkFailed`
        with the path it reached.
        """
        link = Link(self._spec)
        with self._lock:
            if self._closed:
                raise RelayError(f"the link to the worker for {self._cluster} was closed")
            # Held before it starts, so ``close`` from another thread stops it mid-start.
            self._link = link
        self._endpoint = link.start(check=_healthy, timeout_s=_READY_S)
        try:
            status = self.request_json(
                method="GET", path="/session-status", response_timeout_seconds=_READY_S
            )
            if not isinstance(status, dict):
                raise RelayError(f"the worker for {self._cluster} sent no status")
            self._check_status(cast("dict[str, object]", status))
        except BaseException:
            self.close()
            raise

    def _check_identity(self, observed: dict[str, object], nonce: str) -> None:
        expected = session_identity_document(
            owner_token=self._owner_token,
            cluster=self._cluster,
            session_id=self._session_id,
            generation_id=self._generation_id,
            nonce=nonce,
        )
        signature = observed.get("hmac_sha256")
        if (
            any(
                observed.get(key) != value
                for key, value in expected.items()
                if key != "hmac_sha256"
            )
            or not isinstance(signature, str)
            or not hmac.compare_digest(signature, expected["hmac_sha256"])
        ):
            raise RelayError(f"the worker for {self._cluster} did not prove its identity")

    def _check_status(self, status: dict[str, object]) -> None:
        protocol = status.get("worker_protocol")
        if not isinstance(protocol, int) or not self._oldest <= protocol <= WORKER_PROTOCOL:
            raise WorkerOutdated(
                f"the worker for {self._cluster} was placed by an older release "
                f"(protocol {status.get('worker_protocol')!r}; this version speaks "
                f"{WORKER_PROTOCOL}); sign in again to place a current one"
            )
        expected = {
            "cluster": self._cluster,
            "session_id": self._session_id,
            "session_generation_id": self._generation_id,
            "remote_api_port": self._port,
            "running": True,
        }
        wrong = sorted(key for key, value in expected.items() if status.get(key) != value)
        if wrong:
            raise RelayError(
                f"the worker for {self._cluster} is not the placed session: {', '.join(wrong)}"
            )
        self.status = status

    # --- streams --------------------------------------------------------

    def _new_stream(self) -> http.client.HTTPConnection:
        endpoint, link = self._endpoint, self._link
        if endpoint is None or link is None or not link.alive():
            raise ChannelDropped(f"the link to the worker for {self._cluster} is down")
        stream = http.client.HTTPConnection(endpoint.host, endpoint.port, timeout=_STREAM_CONNECT_S)
        try:
            stream.sock = link.open(timeout_s=_STREAM_CONNECT_S).socket
            stream.auto_open = 0
            nonce = secrets.token_hex(32)
            stream.request(
                "GET",
                "/session-identity?" + urllib.parse.urlencode({"nonce": nonce}),
                headers={"Accept": "application/json", "Connection": "keep-alive"},
            )
            response = stream.getresponse()
            document = _read_json(response, label="identity challenge")
            if response.status != 200 or not isinstance(document, dict):
                raise RelayError("the worker did not answer its identity challenge")
            self._check_identity(cast("dict[str, object]", document), nonce)
            if response.will_close or stream.sock is None:
                raise RelayError("the worker closed the stream before authentication")
        except (OSError, http.client.HTTPException, LinkFailed) as exc:
            stream.close()
            raise ChannelDropped(f"the worker's identity challenge failed: {exc}") from exc
        except BaseException:
            stream.close()
            raise
        return stream

    def _take_stream(self) -> tuple[http.client.HTTPConnection, bool]:
        now = time.monotonic()
        with self._lock:
            while self._idle:
                since, stream = self._idle.pop()
                if now - since < _IDLE_STREAM_S and stream.sock is not None:
                    return stream, True
                stream.close()
        return self._new_stream(), False

    def _return_stream(self, stream: http.client.HTTPConnection) -> None:
        with self._lock:
            if len(self._idle) < _IDLE_STREAMS and self._link is not None:
                self._idle.append((time.monotonic(), stream))
                return
        stream.close()

    def request_json(
        self,
        *,
        method: str,
        path: str,
        body: dict[str, object] | None = None,
        response_timeout_seconds: float | None = None,
    ) -> object:
        """Send one authenticated JSON request over the link and return its answer.

        ``response_timeout_seconds`` bounds the whole call, from sending the request
        to the answer's last byte, not each read: an answer that trickles in raises
        :class:`CallDeadline` at the deadline instead of holding the caller.
        """
        stream, reused = self._take_stream()
        deadline = (
            None
            if response_timeout_seconds is None
            else time.monotonic() + response_timeout_seconds
        )
        label = f"{method} {path}"
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {self._api_token}",
            OWNER_SESSION_ID_HEADER: self._session_id,
            SESSION_GENERATION_ID_HEADER: self._generation_id,
        }
        payload = None
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        keep = False
        try:
            while True:
                try:
                    _arm(stream, deadline, label, response_timeout_seconds)
                    stream.request(method, path, body=payload, headers=headers)
                    _arm(stream, deadline, label, response_timeout_seconds)
                    response = stream.getresponse()
                    break
                except (http.client.RemoteDisconnected, ConnectionError):
                    if not reused:
                        raise
                    stream.close()
                    reused = False
                    stream = self._new_stream()
            document = _read_json(
                response,
                label=label,
                arm=lambda: _arm(stream, deadline, label, response_timeout_seconds),
            )
            keep = not response.will_close
            if not 200 <= response.status < 300:
                detail = json.dumps(document, ensure_ascii=False)[:2_000]
                raise RelayError(
                    f"the worker answered {method} {path} with {response.status}: {detail}"
                )
            return document
        except CallDeadline:
            keep = False
            raise
        except TimeoutError as exc:
            keep = False
            raise _missed(label, response_timeout_seconds) from exc
        except (OSError, http.client.HTTPException) as exc:
            keep = False
            if not self.connected:
                raise ChannelDropped(f"the link to the worker for {self._cluster} dropped") from exc
            raise RelayError(f"{method} {path} to the worker failed: {exc}") from exc
        finally:
            if keep:
                self._return_stream(stream)
            else:
                stream.close()

    async def open_stream(
        self,
        scope: Any,
        *,
        socket_path: str | None = None,
        timeout_s: float = 30.0,
    ) -> Any:
        """Open a bidirectional :class:`WebSocketMessageStream` over this worker's active link.

        Works identically across ``ssh``, ``stcp``, and ``xtcp`` links and fails
        closed with :class:`StreamLinkDownError` when the link is not up.
        """
        import asyncio

        from websockets.asyncio.client import connect as ws_connect
        from websockets.exceptions import WebSocketException

        from clio_relay.streams.channel import WebSocketMessageStream
        from clio_relay.streams.errors import StreamLinkDownError
        from clio_relay.streams.routes import STREAM_SOCKET_HEADER
        from clio_relay.streams.wire import (
            HEARTBEAT_INTERVAL_S,
            HEARTBEAT_TIMEOUT_S,
            MAX_FRAME_BYTES,
        )

        endpoint, link = self._endpoint, self._link
        if endpoint is None or link is None or not link.alive():
            raise StreamLinkDownError(
                f"the active worker link to {self._cluster!r} is down",
                site_id=scope.site_id,
            )
        try:
            opened = await asyncio.to_thread(link.open, timeout_s=min(timeout_s, 15.0))
        except (OSError, LinkFailed) as exc:
            raise StreamLinkDownError(
                f"could not open stream channel over worker link to {self._cluster!r}: {exc}",
                site_id=scope.site_id,
            ) from exc

        raw_sock = opened.socket
        raw_sock.setblocking(False)
        params: dict[str, str] = {
            "scope_key": str(scope.scope_key),
            "heartbeat_timeout_s": f"{HEARTBEAT_TIMEOUT_S:g}",
        }
        if socket_path:
            params["socket_path"] = socket_path
        query = urllib.parse.urlencode(params)
        uri = f"ws://{endpoint.host}:{endpoint.port}/adapter/stream?{query}"
        headers = {
            "Authorization": f"Bearer {self._api_token}",
            OWNER_SESSION_ID_HEADER: self._session_id,
            SESSION_GENERATION_ID_HEADER: self._generation_id,
        }
        try:
            ws = await ws_connect(
                uri,
                sock=raw_sock,
                additional_headers=headers,
                open_timeout=timeout_s,
                max_size=MAX_FRAME_BYTES,
                ping_interval=HEARTBEAT_INTERVAL_S,
                ping_timeout=20.0,
            )
        except (OSError, TimeoutError, WebSocketException) as exc:
            with contextlib.suppress(OSError):
                raw_sock.close()
            raise StreamLinkDownError(
                f"worker stream handshake to {self._cluster!r} failed: {exc}",
                site_id=scope.site_id,
            ) from exc

        remote_sock: str | None = None
        response = getattr(ws, "response", None)
        if response is not None:
            resp_headers = getattr(response, "headers", None)
            if resp_headers is not None:
                found = resp_headers.get(STREAM_SOCKET_HEADER)
                if isinstance(found, str) and found:
                    remote_sock = found

        return WebSocketMessageStream(
            scope,
            ws,
            remote_socket_path=remote_sock,
            link_alive=lambda: self.connected,
            max_bytes=MAX_FRAME_BYTES,
            heartbeat_interval_s=HEARTBEAT_INTERVAL_S,
            heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S,
        )

    def close(self, *, at_exit: bool = False) -> None:  # noqa: ARG002 - same call at exit
        """Release the streams and the link, also while ``connect`` is still bringing it up."""
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
            link, self._link = self._link, None
        for _, stream in idle:
            stream.close()
        self._endpoint = None
        if link is not None:
            link.stop()


def connection_for(
    link: WorkerLink,
    label: str,
    *,
    ssh_argv: Callable[[], list[str]],
    rendezvous: Callable[[], tuple[Rendezvous, str]],
    oldest_protocol: int = WORKER_PROTOCOL,
) -> WorkerConnection:
    """Return an unconnected connection to a placed worker over its ``link_mode``.

    ``oldest_protocol`` lowers the protocol it accepts, for the old worker a
    replacement goes through.
    """
    assert link.session_owner_token is not None
    port = LinkPort(link.proxy_name, 0, link.port)
    if link.link_mode == "ssh":
        argv = ssh_argv()
        route = SshRoute(base=tuple(argv[:-1]), destination=argv[-1])
        spec = LinkSpec(protocol="ssh", ports=(port,), ssh=route, label=label)
    else:
        host, token = rendezvous()
        frp = FrpRoute(
            address=host.address,
            port=host.port,
            protocol=host.protocol,
            token=token,
            secret=link.stcp_secret,
            server_name=host.address,
            stun_server=host.stun_server,
            use_encryption=True,
        )
        spec = LinkSpec(
            protocol=link.link_mode, ports=(port,), frp=frp, wait_s=host.direct_wait_s, label=label
        )
    return WorkerConnection(
        spec=spec,
        cluster=link.cluster,
        session_id=link.session_id,
        generation_id=link.generation_id,
        remote_api_port=link.port,
        api_token=link.api_token,
        session_owner_token=link.session_owner_token,
        oldest_protocol=oldest_protocol,
    )


def _healthy(endpoint: ChannelEndpoint, timeout_s: float) -> None:
    """Raise unless the worker's ``/healthz`` answers 200 at ``endpoint``."""
    stream = http.client.HTTPConnection(endpoint.host, endpoint.port, timeout=timeout_s)
    try:
        stream.request("GET", "/healthz")
        response = stream.getresponse()
        response.read(4096)
        if response.status != 200:
            raise RelayError(f"the worker's /healthz answered {response.status}")
    finally:
        stream.close()


def _arm(
    stream: http.client.HTTPConnection,
    deadline: float | None,
    label: str,
    budget: float | None,
) -> None:
    """Give the stream's next reads what is left of the call's deadline, or raise."""
    if deadline is None or stream.sock is None:
        return
    left = deadline - time.monotonic()
    if left <= 0:
        raise _missed(label, budget)
    stream.sock.settimeout(left)


def _missed(label: str, budget: float | None) -> CallDeadline:
    within = f" within {budget:g} s" if budget is not None else ""
    return CallDeadline(
        f"the worker's answer to {label} did not arrive in full{within}; the link is "
        "still up, and only this call's stream was closed, so the call can be tried again"
    )


def _read_json(
    response: http.client.HTTPResponse,
    *,
    label: str,
    arm: Callable[[], None] | None = None,
) -> object:
    parts: list[bytes] = []
    got = 0
    while got <= MAX_RESPONSE_BYTES:
        if arm is not None:
            arm()
        part = response.read(min(_BODY_READ_BYTES, MAX_RESPONSE_BYTES + 1 - got))
        if not part:
            break
        parts.append(part)
        got += len(part)
    data = b"".join(parts)
    if len(data) > MAX_RESPONSE_BYTES:
        raise RelayError(f"the worker's {label} answer is over {MAX_RESPONSE_BYTES} bytes")
    try:
        return json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RelayError(f"the worker's {label} answer is not JSON") from exc
