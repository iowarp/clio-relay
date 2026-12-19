"""One factory for every link relay holds to a site: ``ssh``, frp ``stcp`` or frp ``xtcp``.

A caller builds a :class:`LinkSpec`, and from then on it only calls
:meth:`Link.start`, :meth:`Link.open` (a :class:`Stream` it can ``send`` on and
``receive`` from) and :meth:`Link.stop`. Which protocol carries the bytes is the
spec's business, never the caller's. The worker's control link holds a
:class:`Link` in relay's process. A served port's forward runs the same
:func:`launch` command as a detached process and reads its log with the same
:func:`read_path`, so both pick, fall back and report alike.

The one fallback rule (:data:`FALLBACK`): ``xtcp`` always runs with an ``stcp``
visitor beside it, and the site always holds both proxies
(:func:`site_proxies`). A call that finds no direct path waits ``wait_s`` for
the punch, then goes through the rendezvous host. Once a punch has failed, a
call goes through the rendezvous host at once while relay keeps punching. The
fallback is never silent: :meth:`Link.path` returns a typed :class:`LinkPath`
whose ``fallback`` says what carries the calls instead and why.

This module stays light: the site process imports it for :func:`site_proxies`.
"""

from __future__ import annotations

import contextlib
import os
import re
import socket
import subprocess
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Final, Literal, cast

from pydantic import BaseModel, ConfigDict, computed_field

from clio_relay.control_channel import ChannelEndpoint
from clio_relay.errors import RelayError

LinkProtocol = Literal["ssh", "stcp", "xtcp"]
"""How relay reaches a site: an ssh forward, the frp rendezvous (stcp), or a UDP hole
punched through it (xtcp)."""
PROTOCOLS: Final[tuple[LinkProtocol, ...]] = ("ssh", "stcp", "xtcp")
LEGACY_NAMES: Final[dict[str, LinkProtocol]] = {
    "ssh_forward": "ssh",
    "brokered_tcp": "stcp",
    "udp_rendezvous": "xtcp",
}
"""Names older settings and stored links use for the same protocols."""
FALLBACK: Final[dict[LinkProtocol, LinkProtocol]] = {"xtcp": "stcp"}
"""What carries a link's calls while its own protocol cannot."""
DEFAULT_WAIT_S: Final = 10.0
"""How long a call waits for the direct path before it goes through the rendezvous host."""
LOG_LINES: Final = 200

# What relay's frp visitor (and frpc) log about the direct path.
DIRECT_OPEN: Final = "establishing nat hole connection successful"
DIRECT_FAILED: Final = (
    "nathole precheck error",
    "nathole prepare error",
    "nathole exchange info error",
    "make hole error",
    "init tunnel session error",
    "keepTunnelOpenWorker get tunnel connection error",
)
FELL_BACK: Final = ("open tunnel error", "fell back to")
RESTARTED: Final = ("start frpc service", "start relay frp visitor", "relay: forward ended")
CONNECT_FAILED: Final = (
    "start new visitor connection error",
    "the rendezvous host is not connected",
    "could not open the site's port",
)
"""What relay's frp visitor (or ssh forwarder) logs when a connection cannot reach the
site's end."""
CONNECT_OPEN: Final = ("visitor connection open again", "the site's port answers again")
"""What relay's frp visitor (or ssh forwarder) logs when a connection reaches the site's
end after a failure."""
RENDEZVOUS_LOST: Final = (
    "lost the rendezvous host",
    "connect to server error",
    "lost the ssh connection",
)
"""What relay's frp visitor logs when its own session with the rendezvous host is gone,
and relay's ssh forwarder when its connection is: the desktop's own hop is reconnecting."""
RENDEZVOUS_BACK: Final = ("login to server success", "the ssh connection is back")
"""What they log when that hop is back."""
SITE_GONE: Final = "doesn't exist"
VISITOR_READY: Final = "start visitor success"
"""What frps answers a visitor whose site holds no proxy of that name (``custom listener
for [name] doesn't exist``, ``xtcp server for [name] doesn't exist``): nothing is
registered on the site's end, so no protocol carries the link until it is placed again."""

LinkState = Literal["starting", "up", "reconnecting", "down"]
"""``reconnecting``: the desktop's own hop (its rendezvous session, its ssh connection, or
the forward's process) is gone and relay is bringing it back on the same desktop port.
``down``: a connection cannot reach the site's end, or the link failed for good."""


def protocol_of(name: str) -> LinkProtocol:
    """Return the protocol ``name`` means, accepting the older names too."""
    if name == "ssh" or name == "stcp" or name == "xtcp":
        return name
    if name in LEGACY_NAMES:
        return LEGACY_NAMES[name]
    raise ValueError(f"unknown link protocol {name!r}; use one of {', '.join(PROTOCOLS)}")


def site_proxies(protocol: LinkProtocol, base: str) -> list[tuple[Literal["stcp", "xtcp"], str]]:
    """Return the frp proxies the site holds for one port: none for ssh, stcp always,
    and xtcp beside it for a direct link, so a failed punch has a path to fall back on."""
    if protocol == "ssh":
        return []
    proxies: list[tuple[Literal["stcp", "xtcp"], str]] = [("stcp", base)]
    if protocol == "xtcp":
        proxies.append(("xtcp", f"{base}-p2p"))
    return proxies


class Fallback(BaseModel):
    """A link whose own protocol does not carry its calls right now."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    to: LinkProtocol
    reason: str


class LinkEvent(BaseModel):
    """A gap: a connection over the link could not reach the site's end.

    ``error`` is the link's own words for it. ``cleared_at`` is set once a later
    connection reached the site's end again; until then the link is down.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    at: str | None = None
    """When the link logged the failure, in UTC (ISO 8601), if its line says."""
    error: str
    site_gone: bool = False
    """The rendezvous host holds nothing for the site's end: what serves it there is gone."""
    cleared_at: str | None = None


class LinkPath(BaseModel):
    """Which protocol carries a link's calls, as a record any caller can show."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    requested: LinkProtocol
    carrying: LinkProtocol | None = None
    """None while a direct link still waits for its first punch."""
    state: LinkState = "starting"
    since: str | None = None
    """When the link entered ``state``, in UTC (ISO 8601), if relay saw it happen."""
    fallback: Fallback | None = None
    wait_s: float = DEFAULT_WAIT_S
    event: LinkEvent | None = None
    """The link's last gap, open or cleared; None when no connection over it has failed."""

    @computed_field
    @property
    def note(self) -> str:
        """Say the path plainly."""
        gap = self.event
        if self.state == "reconnecting":
            at = gap.at if gap is not None and gap.cleared_at is None else self.since
            said = f": {gap.error}" if gap is not None and gap.cleared_at is None else ""
            return (
                f"the {self.requested} link lost its connection"
                f"{f' at {at}' if at else ''}{said}; connecting again on the "
                "same desktop port"
            )
        if self.state == "down" and gap is not None and gap.cleared_at is None:
            since = f" since {gap.at}" if gap.at else ""
            return (
                f"the {self.requested} link cannot reach the site's end{since}: {gap.error}; "
                "the next connection tries again"
            )
        if self.state == "down":
            return f"the {self.requested} link is down"
        if self.requested == "ssh":
            return "over ssh"
        if self.requested == "stcp":
            return "through the rendezvous host (stcp)"
        if self.fallback is not None:
            because = f" ({self.fallback.reason})" if self.fallback.reason else ""
            return (
                f"the direct path (xtcp) is not open{because}; calls go through the "
                "rendezvous host (stcp) while it is tried again"
            )
        if self.carrying == "xtcp":
            return "direct path (xtcp) open"
        return (
            f"trying the direct path (xtcp); a call waits up to {self.wait_s:g} s for it, "
            "then goes through the rendezvous host (stcp)"
        )


class PathReader:
    """Follow a link's log, line by line, to the path it is on."""

    def __init__(self, requested: LinkProtocol, *, wait_s: float = DEFAULT_WAIT_S) -> None:
        self.requested: LinkProtocol = requested
        self.wait_s = wait_s
        self._carrying: LinkProtocol | None = None if requested == "xtcp" else requested
        self._reason = ""
        self._fell_back = False
        self._event: LinkEvent | None = None
        self._rendezvous_gap = False

    def feed(self, line: str) -> None:
        """Take one log line."""
        open_gap = self._event is not None and self._event.cleared_at is None
        if open_gap and self._rendezvous_gap and any(m in line for m in CONNECT_FAILED):
            # The desktop's own hop being gone explains this failure; logging in again
            # clears it, rather than waiting for a connection nobody makes until then.
            pass
        elif any(marker in line for marker in CONNECT_FAILED):
            said = _said(line)
            since = self._event.at if open_gap and self._event is not None else _logged_at(line)
            self._event = LinkEvent(at=since, error=said, site_gone=SITE_GONE in said)
            self._rendezvous_gap = False
        elif any(marker in line for marker in RENDEZVOUS_LOST):
            if self._event is None or self._event.cleared_at is not None:
                self._event = LinkEvent(at=_logged_at(line), error=_said(line))
                self._rendezvous_gap = True
        elif self._event is not None and self._event.cleared_at is None:
            reached = (*CONNECT_OPEN, DIRECT_OPEN, *RESTARTED)
            if any(m in line for m in reached) or (
                self._rendezvous_gap and any(m in line for m in RENDEZVOUS_BACK)
            ):
                self._event = self._event.model_copy(update={"cleared_at": _logged_at(line)})
        if self.requested != "xtcp":
            return
        if any(marker in line for marker in RESTARTED):
            self._carrying, self._reason, self._fell_back = None, "", False
        elif DIRECT_OPEN in line:
            self._carrying, self._reason, self._fell_back = "xtcp", "", False
        elif any(marker in line for marker in DIRECT_FAILED):
            self._reason = _frp_message(line)
            self._fell_back = True
        elif any(marker in line for marker in FELL_BACK):
            self._fell_back = True
            if not self._reason:
                self._reason = f"no direct path within {self.wait_s:g} s"

    def path(self, state: LinkState, since: str | None = None) -> LinkPath:
        """Return the path the lines so far show.

        A gap no later connection has cleared holds an ``up`` link ``reconnecting``
        while the desktop's own hop is gone, else ``down``, since the gap began.
        """
        carrying = self._carrying
        fallback = None
        if self._fell_back and carrying != "xtcp":
            carrying = FALLBACK[self.requested]
            fallback = Fallback(to=carrying, reason=self._reason)
        event = self._event
        if state == "up" and event is not None and event.cleared_at is None:
            state = "reconnecting" if self._rendezvous_gap else "down"
            since = event.at or since
        return LinkPath(
            requested=self.requested,
            carrying=carrying,
            state=state,
            since=since,
            fallback=fallback,
            wait_s=self.wait_s,
            event=event,
        )


def read_path(
    requested: LinkProtocol,
    lines: Iterable[str],
    *,
    wait_s: float = DEFAULT_WAIT_S,
    state: LinkState = "up",
) -> LinkPath:
    """Return the path a link's whole log shows."""
    reader = PathReader(requested, wait_s=wait_s)
    for line in lines:
        reader.feed(line)
    return reader.path(state)


def _frp_message(line: str) -> str:
    """Drop frp's time, level and source prefix: ``... [W] [xtcp.go:1] [id] message``."""
    return line.rsplit("] ", 1)[-1].strip()


_PREFIX = re.compile(r"^\S+ \S+ \[\w\] \[[^\]]*\] (?:\[[^\]]*\] )?")


def _said(line: str) -> str:
    """Return an frp line's whole message: only its time, level, source and name go."""
    return _PREFIX.sub("", line, count=1).strip()


def _logged_at(line: str) -> str | None:
    """Return when an frp line was logged (frp logs local time), in UTC, if it says."""
    try:
        local = datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S.%f")
    except ValueError:
        return None
    return local.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# --- what a link needs -------------------------------------------------------


@dataclass(frozen=True)
class FrpRoute:
    """The rendezvous host an frp link logs in to, and the link's pairing secret."""

    address: str
    port: int
    protocol: Literal["tcp", "kcp", "quic", "websocket", "wss"]
    token: str
    secret: str
    ca_file: str | None = None
    server_name: str | None = None
    stun_server: str | None = None
    use_encryption: bool = True


@dataclass(frozen=True)
class SshRoute:
    """The ssh command an ssh link signs in with."""

    base: tuple[str, ...]
    """The ssh program and its options, without the destination."""
    destination: str
    node: str | None = None
    """A compute node behind the destination, reached through it."""
    known_hosts: Path | None = None
    env: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class LinkPort:
    """One port a link carries: its frp proxy name, its desktop port and the site's."""

    name: str
    local: int
    remote: int


@dataclass(frozen=True)
class LinkSpec:
    """Everything one link needs. Callers build it; nothing else depends on its protocol."""

    protocol: LinkProtocol
    ports: tuple[LinkPort, ...]
    frp: FrpRoute | None = None
    ssh: SshRoute | None = None
    wait_s: float = DEFAULT_WAIT_S
    label: str = "link"

    def __post_init__(self) -> None:
        if not self.ports:
            raise ValueError("a link carries at least one port")
        if self.protocol == "ssh" and self.ssh is None:
            raise ValueError("an ssh link needs its ssh command")
        if self.protocol != "ssh" and self.frp is None:
            raise ValueError(f"an {self.protocol} link needs its rendezvous host")


def launch(spec: LinkSpec, directory: Path) -> tuple[list[str], dict[str, str]]:
    """Return the argv and environment of the process that holds ``spec``'s ports.

    The one way relay starts a link: relay's frp visitor on a configuration it
    writes in ``directory`` (secrets stay in the environment), or relay's ssh
    forwarder. A held :class:`Link` and a served port's detached forward both
    start it.
    """
    env = dict(os.environ)
    if spec.protocol == "ssh":
        from clio_relay.adapters.ssh import forwarder

        assert spec.ssh is not None
        env.update(dict(spec.ssh.env))
        argv = forwarder.command(
            list(spec.ssh.base),
            spec.ssh.destination,
            [(port.local, port.remote) for port in spec.ports],
            spec.ssh.node,
            spec.ssh.known_hosts,
        )
        return argv, env
    from clio_relay import frp_visitor
    from clio_relay.serve import frp

    route = spec.frp
    assert route is not None
    ca_file = route.ca_file
    if route.protocol == "wss" and not ca_file:
        ca_file = frp.default_ca_file()
    common = frp.Common(
        address=route.address,
        port=route.port,
        protocol=route.protocol,
        ca_file=ca_file,
        server_name=route.server_name,
        stun_server=route.stun_server if spec.protocol == "xtcp" else None,
    )
    config = frp.render_visitors(
        common,
        [(port.name, port.local) for port in spec.ports],
        direct=spec.protocol == "xtcp",
        direct_wait_s=spec.wait_s,
        use_encryption=route.use_encryption,
    )
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "visitor.toml"
    path.write_text(config, encoding="utf-8")
    env[frp.ENV_TOKEN] = route.token
    env[frp.ENV_SECRET_KEY] = route.secret
    return frp_visitor.command(path), env


# --- a link held in relay's process --------------------------------------------


class LinkFailed(RelayError):
    """A link did not come up, or neither its protocol nor its fallback carries it.

    ``site_gone``: the rendezvous host said the site's end is not registered
    (:data:`SITE_GONE`), so what serves the link there is not running.
    """

    def __init__(self, message: str, path: LinkPath, *, site_gone: bool = False) -> None:
        super().__init__(message)
        self.path = path
        self.site_gone = site_gone


class Stream:
    """One connection over a link: what a caller sends goes to the site's port."""

    def __init__(self, sock: socket.socket) -> None:
        self.socket = sock

    def send(self, data: bytes) -> None:
        """Send all of ``data``."""
        self.socket.sendall(data)

    def receive(self, limit: int = 65_536) -> bytes:
        """Return what has arrived, up to ``limit`` bytes; empty once the site closed."""
        return self.socket.recv(limit)

    def close(self) -> None:
        """Close the connection."""
        with contextlib.suppress(OSError):
            self.socket.close()


Check = Callable[[ChannelEndpoint, float], None]
"""Raise unless the site answers at the endpoint; the float is how long one try may take."""


def connects(endpoint: ChannelEndpoint, timeout_s: float) -> None:
    """The plainest check: a TCP connection to the endpoint opens."""
    with socket.create_connection((endpoint.host, endpoint.port), timeout=timeout_s):
        pass


ProcessFactory = Callable[..., "subprocess.Popen[bytes]"]

_reconcile_lock = threading.Lock()


def _reconcile_in_background() -> None:
    """Reap stale frp visitors off the link-startup critical path."""
    if not _reconcile_lock.acquire(blocking=False):
        return

    def run() -> None:
        try:
            from clio_relay.frp_visitor_reconciliation import reconcile_stale_frp_visitors

            reconcile_stale_frp_visitors()
        except Exception:  # noqa: BLE001 - best-effort housekeeping
            pass
        finally:
            _reconcile_lock.release()

    threading.Thread(target=run, name="clio-relay-frp-reconcile", daemon=True).start()


@dataclass
class _Held:
    process: subprocess.Popen[bytes]
    directory: object | None
    lines: deque[str] = field(default_factory=lambda: deque[str](maxlen=LOG_LINES))
    pump: threading.Thread | None = None
    ready: threading.Event = field(default_factory=threading.Event)


class Link:
    """One link held by relay's process: ``start``, then ``open`` streams, then ``stop``."""

    def __init__(self, spec: LinkSpec, *, process_factory: ProcessFactory | None = None) -> None:
        self.spec = spec
        self._spawn = process_factory or _spawn
        self._held: _Held | None = None
        self._reader = PathReader(spec.protocol, wait_s=spec.wait_s)
        self._lock = threading.Lock()
        self._up = False
        self._stopped = False
        self._ports: list[LinkPort] = []

    @property
    def protocol(self) -> LinkProtocol:
        """Return the protocol the link asks for."""
        return self.spec.protocol

    @property
    def endpoint(self) -> ChannelEndpoint:
        """Return where the link's first port answers on this computer."""
        if not self._ports:
            raise RelayError(f"the {self.spec.label} is not started")
        return ChannelEndpoint(host="127.0.0.1", port=self._ports[0].local)

    def start(self, *, check: Check = connects, timeout_s: float = 30.0) -> ChannelEndpoint:
        """Start the link and wait until ``check`` passes through it.

        A direct link's first call may wait ``wait_s`` for the punch before its
        fallback carries it, so each try gets that long.
        """
        if self._held is not None:
            raise RelayError(f"the {self.spec.label} was already started")
        if self._stopped:
            raise self._failed("was stopped")
        self._ports = [
            LinkPort(port.name, port.local or _free_port(), port.remote) for port in self.spec.ports
        ]
        spec = LinkSpec(
            protocol=self.spec.protocol,
            ports=tuple(self._ports),
            frp=self.spec.frp,
            ssh=self.spec.ssh,
            wait_s=self.spec.wait_s,
            label=self.spec.label,
        )
        directory = None
        if spec.protocol != "ssh":
            from clio_relay.frp_link import VISITOR_CONFIG_DIR_PREFIX
            from clio_relay.scratch import ScratchDir

            _reconcile_in_background()
            directory = ScratchDir(VISITOR_CONFIG_DIR_PREFIX)
            argv, env = launch(spec, Path(directory.name))
        else:
            argv, env = launch(spec, Path.cwd())
            argv.append("--tether")
        try:
            process = self._spawn(argv, env)
        except BaseException:
            if directory is not None:
                with contextlib.suppress(OSError):
                    directory.cleanup()
            raise
        held = _Held(process=process, directory=directory)
        with self._lock:
            stopped = self._stopped
            self._held = held
        if stopped:
            # ``stop`` ran while the process started; it must not outlive that.
            self.stop()
            raise self._failed("was stopped")
        if process.stdout is not None:
            held.pump = threading.Thread(
                target=self._pump,
                args=(process.stdout, held),
                name=f"clio-relay-{spec.protocol}-link",
                daemon=True,
            )
            held.pump.start()
        try:
            self._wait(check, timeout_s)
        except BaseException:
            self.stop()
            raise
        self._up = True
        return self.endpoint

    def _wait(self, check: Check, timeout_s: float) -> None:
        held = self._held
        assert held is not None
        attempt_s = self.spec.wait_s + 5.0 if self.protocol == "xtcp" else 5.0
        deadline = time.monotonic() + timeout_s + (attempt_s if self.protocol == "xtcp" else 0)
        if self.protocol != "ssh" and self._spawn is _spawn and held.pump is not None:
            # Wait for the visitor to bind its loopback port before probing it:
            # on Windows, an early connect to an unbound port stalls ~2 s per try
            # in TCP SYN backoff even after the visitor starts listening.
            wait_s = min(attempt_s, max(deadline - time.monotonic(), 0.5))
            held.ready.wait(timeout=wait_s)
        last = "it did not answer"
        while True:
            if self._stopped:
                raise self._failed("was stopped")
            if held.process.poll() is not None:
                raise self._failed("exited while it came up")
            try:
                check(self.endpoint, min(attempt_s, max(deadline - time.monotonic(), 0.5)))
            except Exception as exc:  # noqa: BLE001 - the check's own words go in the refusal
                last = str(exc) or type(exc).__name__
            else:
                return
            if SITE_GONE in (self.said() or ""):
                # The site's end announces ready only once its proxies are taken, so
                # waiting longer can't bring up a link to an end that is not there.
                raise self._failed(f"found nothing registered on the site's end ({last})")
            if time.monotonic() >= deadline:
                raise self._failed(f"did not come up in {timeout_s:g} s ({last})")
            time.sleep(0.2)

    def _failed(self, what: str) -> LinkFailed:
        path = self.path()
        said = self.said()
        message = f"the {self.spec.protocol} {self.spec.label} {what}; {path.note}"
        if said:
            message += f". It said: {said}"
        return LinkFailed(message, path, site_gone=SITE_GONE in (said or ""))

    def _pump(self, stream: IO[bytes], held: _Held) -> None:
        try:
            with contextlib.suppress(OSError, ValueError):
                for raw in stream:
                    line = raw.decode("utf-8", errors="replace").rstrip()
                    with self._lock:
                        held.lines.append(line)
                        self._reader.feed(line)
                    if VISITOR_READY in line or SITE_GONE in line:
                        held.ready.set()
        finally:
            held.ready.set()

    def open(self, *, timeout_s: float = 30.0) -> Stream:
        """Open one stream to the site's first port over the link."""
        if not self.alive():
            raise LinkFailed(f"the {self.spec.label} is down", self.path())
        endpoint = self.endpoint
        sock = socket.create_connection((endpoint.host, endpoint.port), timeout=timeout_s)
        return Stream(sock)

    def alive(self) -> bool:
        """Return whether the process holding the link still runs."""
        held = self._held
        return held is not None and held.process.poll() is None

    def path(self) -> LinkPath:
        """Return which protocol carries the link's calls now."""
        state: LinkState = "starting"
        if self._held is not None and not self.alive():
            state = "down"
        elif self._up:
            state = "up"
        with self._lock:
            return self._reader.path(state)

    def said(self) -> str | None:
        """Return the link's last distinct warnings and errors, once each."""
        held = self._held
        if held is None:
            return None
        if held.pump is not None and not self.alive():
            held.pump.join(timeout=2.0)
        with self._lock:
            lines = list(held.lines)
        return summarize(lines)

    def stop(self) -> None:
        """Stop the link's process and remove what it wrote. A stopped link stays stopped.

        Safe from another thread while :meth:`start` runs: the start then fails.
        """
        with self._lock:
            self._stopped = True
            held, self._held = self._held, None
        self._up = False
        if held is None:
            return
        process = held.process
        if process.poll() is None:
            with contextlib.suppress(OSError):
                if process.stdin is not None:
                    process.stdin.close()
            process.terminate()
            try:
                process.wait(timeout=5)
            except (subprocess.TimeoutExpired, OSError):
                process.kill()
                with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                    process.wait(timeout=5)
        if process.stdout is not None:
            with contextlib.suppress(OSError):
                process.stdout.close()
        directory = held.directory
        if directory is not None:
            from clio_relay.scratch import ScratchDir

            with contextlib.suppress(OSError):
                cast(ScratchDir, directory).cleanup()
        self._held = _Held(process=process, directory=None, lines=held.lines, pump=held.pump)


def summarize(lines: Sequence[str]) -> str | None:
    """Return each distinct warning or error line, without frp's stamp, with its count."""
    counts: dict[str, int] = {}
    for line in lines:
        for level in ("[E]", "[W]"):
            if level in line:
                reason = _frp_message(line.split(level, 1)[1])
                if reason:
                    counts[reason] = counts.get(reason, 0) + 1
                break
        else:
            if line.startswith(("ssh:", "Connection ", "channel ", "bind ")) or "denied" in line:
                counts[line.strip()] = counts.get(line.strip(), 0) + 1
    if not counts:
        return None
    return "; ".join(
        reason if count == 1 else f"{reason} ({count} times)" for reason, count in counts.items()
    )


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _spawn(argv: list[str], env: dict[str, str]) -> subprocess.Popen[bytes]:
    from clio_relay import programs

    program = programs.resolved(argv, env)
    if program is None:
        raise RelayError(programs.missing(argv[0]))
    return subprocess.Popen(  # noqa: S603 - relay's own interpreter and modules
        program,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=env,
    )
