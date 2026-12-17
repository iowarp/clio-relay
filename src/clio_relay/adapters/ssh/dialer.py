"""How relay's held ssh connection reaches a site, and how it says so when it can't.

Relay dials through the proxy its environment names (:mod:`clio_relay.net.proxy`),
unless the person's config gives a ``ProxyCommand`` or jump host.
"""

from __future__ import annotations

import asyncio
import errno
import os
import socket

from clio_relay.adapters.ssh.profile import Profile
from clio_relay.net import proxy as proxies


def where(profile: Profile) -> str:
    return f"{profile.host} port {profile.port}"


def authority(host: str, port: int) -> str:
    return f"[{host}]:{port}" if ":" in host and not host.startswith("[") else f"{host}:{port}"


async def dial(
    profile: Profile, dial_s: float, answer_s: float
) -> tuple[socket.socket | None, list[str]]:
    """Return a socket through the environment's proxy (``None``: dial directly) and the route.

    When a proxy is configured in the environment, its refusal or timeout is the real
    failure; relay never falls back to a direct dial that bypasses or violates it.
    """
    url = proxies.from_environment("ssh", profile.host, os.environ)
    if not url:
        return None, []
    try:
        proxy = proxies.parse(url)
    except ValueError as exc:
        raise proxies.ProxyError(f"the proxy setting is invalid: {exc}") from exc
    sock = await asyncio.wait_for(
        proxies.open_socket(proxy, profile.host, profile.port), dial_s + answer_s
    )
    return sock, []


def os_error(exc: OSError) -> str:
    winerror = getattr(exc, "winerror", None)
    code = f"[WinError {winerror}] " if winerror else f"[Errno {exc.errno}] " if exc.errno else ""
    return f"{code}{exc.strerror or exc}"


ERRNO_TEXT = {
    errno.ECONNREFUSED: "Connection refused",
    errno.ETIMEDOUT: "Connection timed out",
    errno.EHOSTUNREACH: "No route to host",
    errno.ENETUNREACH: "Network is unreachable",
    errno.ECONNRESET: "Connection reset by peer",
    10061: "Connection refused",
    1225: "Connection refused",
    10060: "Connection timed out",
    10065: "No route to host",
    10051: "Network is unreachable",
    10054: "Connection reset by peer",
}


def proxy_argv(command: str, profile: Profile) -> list[str]:
    """Return ssh's ``ProxyCommand`` with its tokens, run by the shell as ssh runs it."""
    tokens = {"%h": profile.host, "%p": str(profile.port), "%r": profile.user, "%%": "%"}
    out, index = "", 0
    while index < len(command):
        pair = command[index : index + 2]
        if pair in tokens:
            out += tokens[pair]
            index += 2
            continue
        out += command[index]
        index += 1
    if os.name == "nt":
        return [os.environ.get("COMSPEC", "cmd.exe"), "/c", out]
    return [os.environ.get("SHELL") or "/bin/sh", "-c", f"exec {out}"]
