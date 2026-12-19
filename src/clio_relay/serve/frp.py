"""frp configuration for both ends of a served port (RL20).

Secrets never enter these files. frpc, and relay's own visitor on the desktop,
fill ``{{ .Envs.NAME }}`` from their environment, so the files can sit in a job
directory or relay's state. The site end runs frpc; the desktop end runs
``clio_relay.frp_visitor``, which reads the same TOML.

Over ``wss`` frpc 0.69 does not verify the server unless it is given a CA
file, so relay always gives one: the rendezvous ``ca_file``, or the certifi
bundle when the server has a public certificate.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from clio_relay.links import LinkProtocol, read_path, site_proxies
from clio_relay.serve.config import Rendezvous

ENV_TOKEN = "CLIO_RELAY_FRP_TOKEN"
ENV_SECRET_KEY = "CLIO_RELAY_FRP_SK"
ENV_HOP_TOKEN = "CLIO_RELAY_HOP_TOKEN"


def _q(value: str) -> str:
    return json.dumps(value)


def _env(name: str) -> str:
    return "{{ .Envs." + name + " }}"


@dataclass
class Common:
    """What every frpc needs to log in."""

    address: str
    port: int
    protocol: str
    ca_file: str | None = None
    server_name: str | None = None
    proxy_url: str | None = None
    stun_server: str | None = None
    extra: list[str] = field(default_factory=list[str])

    def render(self) -> list[str]:
        lines = [
            f"serverAddr = {_q(self.address)}",
            f"serverPort = {self.port}",
            "loginFailExit = false",
            'auth.method = "token"',
            f"auth.token = {_q(_env(ENV_TOKEN))}",
            f"transport.protocol = {_q(self.protocol)}",
            "transport.heartbeatInterval = 10",
            "transport.heartbeatTimeout = 30",
            'log.to = "console"',
            'log.level = "info"',
        ]
        if self.proxy_url:
            lines.append(f"transport.proxyURL = {_q(self.proxy_url)}")
        if self.stun_server:
            lines.append(f"natHoleStunServer = {_q(self.stun_server)}")
        if self.protocol == "wss":
            if not self.ca_file:
                raise ValueError("a wss rendezvous needs a CA file to verify the server")
            lines += [
                f"transport.tls.trustedCaFile = {_q(self.ca_file)}",
                f"transport.tls.serverName = {_q(self.server_name or self.address)}",
            ]
        lines += self.extra
        return lines


def proxy_name(operation_id: str, port_name: str) -> str:
    """Return the frp proxy name of one served port."""
    return f"relay-{operation_id}-{port_name}"


def render_site(
    common: Common, ports: list[tuple[str, int]], operation_id: str, *, direct: bool
) -> str:
    """The frpc beside the service: the proxies :func:`clio_relay.links.site_proxies` names."""
    return render_proxies(
        common,
        [(proxy_name(operation_id, name), port) for name, port in ports],
        "xtcp" if direct else "stcp",
    )


def render_proxies(common: Common, ports: list[tuple[str, int]], protocol: LinkProtocol) -> str:
    """An frpc holding each ``(base name, local port)`` as ``protocol`` needs it."""
    lines = common.render()
    for base, port in ports:
        for kind, proxy in site_proxies(protocol, base):
            lines += [
                "",
                "[[proxies]]",
                f"name = {_q(proxy)}",
                f"type = {_q(kind)}",
                f"secretKey = {_q(_env(ENV_SECRET_KEY))}",
                'localIP = "127.0.0.1"',
                f"localPort = {port}",
            ]
    return "\n".join(lines) + "\n"


def render_visitor(
    common: Common,
    ports: list[tuple[str, int]],
    operation_id: str,
    *,
    direct: bool,
    direct_wait_s: float = 10,
) -> str:
    """The desktop end of a served port: :func:`render_visitors` on its proxy names."""
    return render_visitors(
        common,
        [(proxy_name(operation_id, name), port) for name, port in ports],
        direct=direct,
        direct_wait_s=direct_wait_s,
    )


def render_visitors(
    common: Common,
    ports: list[tuple[str, int]],
    *,
    direct: bool,
    direct_wait_s: float = 10,
    use_encryption: bool = False,
) -> str:
    """The desktop visitor: one per ``(base name, local port)``, bound to loopback only (RL22).

    When direct, the XTCP visitor starts its punch as soon as it starts, so the
    path is usually open before the first connection. A connection that arrives
    while there is no direct path waits ``direct_wait_s``, then goes through
    the rendezvous host; once a punch has failed, it goes there at once.
    """
    lines = common.render()
    for base, local_port in ports:
        stcp = f"{base}-visitor"
        if direct:
            lines += [
                "",
                "[[visitors]]",
                f"name = {_q(f'{base}-p2p-visitor')}",
                'type = "xtcp"',
                f"serverName = {_q(f'{base}-p2p')}",
                f"secretKey = {_q(_env(ENV_SECRET_KEY))}",
                'bindAddr = "127.0.0.1"',
                f"bindPort = {local_port}",
                "keepTunnelOpen = true",
                f"fallbackTo = {_q(stcp)}",
                f"fallbackTimeoutMs = {round(direct_wait_s * 1000)}",
            ]
            if use_encryption:
                lines.append("transport.useEncryption = true")
        lines += [
            "",
            "[[visitors]]",
            f"name = {_q(stcp)}",
            'type = "stcp"',
            f"serverName = {_q(base)}",
            f"secretKey = {_q(_env(ENV_SECRET_KEY))}",
            'bindAddr = "127.0.0.1"',
            f"bindPort = {-1 if direct else local_port}",
        ]
        if use_encryption:
            lines.append("transport.useEncryption = true")
    return "\n".join(lines) + "\n"


def desktop_common(rendezvous: Rendezvous, ca_file: str | None) -> Common:
    """The desktop's login settings."""
    return Common(
        address=rendezvous.address,
        port=rendezvous.port,
        protocol=rendezvous.protocol,
        ca_file=ca_file,
        server_name=rendezvous.tls_name(),
        stun_server=rendezvous.stun_server if rendezvous.direct else None,
    )


def direct_note(log_lines: list[str], wait_s: float) -> str:
    """Say plainly which path the desktop visitor's log shows, so a fallback is never silent."""
    return read_path("xtcp", log_lines, wait_s=wait_s).note


def default_ca_file() -> str | None:
    """Return the certifi bundle, for a wss server with a public certificate."""
    try:
        import certifi
    except ImportError:  # pragma: no cover - certifi ships with httpx
        return None
    return certifi.where()
