"""The hosts an OpenSSH config defines, and where an ssh profile goes.

:func:`hosts` lists the config and every file it ``Include``s; it runs nothing.
Patterns (``*``, ``?``, ``!``) are not hosts, so they are left out. Where one
profile goes (:func:`resolve`) is what the person's ``ssh -G`` says, so a site's
address is the one its connection reaches; :func:`as_ssh_reads` gives a whole
list that way.
"""

from __future__ import annotations

import getpass
import glob
import os
import subprocess
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from pathlib import Path

from clio_relay import programs
from clio_relay.adapters.ssh.profile import parse

_MAX_FILES = 32


@dataclass(frozen=True)
class SshHost:
    """One ``Host`` alias and what it reaches, as its own block says.

    ``key`` is the identity's file name only, never its path or contents.
    """

    alias: str
    hostname: str | None = None
    user: str | None = None
    port: int | None = None
    key: str | None = None
    jump: str | None = None
    proxy: bool = False
    """Whether ssh reaches the host through a ``ProxyCommand``."""


_READ = ("hostname", "user", "port", "identityfile", "proxyjump", "proxycommand")


def _host(alias: str, facts: dict[str, str]) -> SshHost:
    port = facts.get("port", "")
    key = facts.get("identityfile", "")
    jump = facts.get("proxyjump", "")
    proxy = facts.get("proxycommand", "")
    return SshHost(
        alias=alias,
        hostname=facts.get("hostname"),
        user=facts.get("user"),
        port=int(port) if port.isdigit() else None,
        key=os.path.basename(key.replace("\\", "/")) or None,
        jump=None if not jump or jump.lower() == "none" else jump,
        proxy=bool(proxy) and proxy.lower() != "none",
    )


def ssh_dir() -> Path:
    """Return the person's ``~/.ssh``."""
    return Path.home() / ".ssh"


def _split(rest: str) -> list[str]:
    """Split a config line's arguments the way OpenSSH's ``argv_split`` does.

    A backslash escapes only a quote, whitespace or another backslash, so a
    Windows path (``C:\\Users\\me\\.ssh\\id``) keeps its separators. An unquoted
    ``#`` that starts a word ends the line.
    """
    words: list[str] = []
    word: list[str] = []
    started = False
    quote = ""
    index = 0
    while index < len(rest):
        char = rest[index]
        if char == "\\" and index + 1 < len(rest) and rest[index + 1] in "\\\"' \t":
            word.append(rest[index + 1])
            started = True
            index += 2
            continue
        if quote:
            if char == quote:
                quote = ""
            else:
                word.append(char)
        elif char in "\"'":
            quote = char
            started = True
        elif char in " \t":
            if started:
                words.append("".join(word))
                word, started = [], False
        elif char == "#" and not started:
            break
        else:
            word.append(char)
            started = True
        index += 1
    if started:
        words.append("".join(word))
    return words


def _words(line: str) -> tuple[str, list[str]]:
    text = line.strip()
    if not text or text.startswith("#"):
        return "", []
    key, _, rest = text.replace("=", " ", 1).partition(" ")
    return key.lower(), _split(rest)


def _include(pattern: str, base: Path) -> list[Path]:
    expanded = os.path.expanduser(pattern)
    if not os.path.isabs(expanded):
        expanded = str(base / expanded)
    return [Path(item) for item in sorted(glob.glob(expanded))]


def hosts(path: Path, seen: set[Path] | None = None) -> list[SshHost]:
    """Return the hosts ``path`` defines, following its ``Include`` lines, in file order."""
    visited: set[Path] = seen if seen is not None else set[Path]()
    try:
        resolved = path.resolve()
    except OSError:
        return []
    if resolved in visited or len(visited) >= _MAX_FILES:
        return []
    visited.add(resolved)
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    found: list[SshHost] = []
    current: list[str] = []
    facts: dict[str, str] = {}

    def close() -> None:
        found.extend(_host(alias, facts) for alias in current)

    for line in lines:
        key, values = _words(line)
        if key == "include":
            for item in values:
                for included in _include(item, ssh_dir()):
                    found.extend(hosts(included, visited))
        elif key in ("host", "match"):
            close()
            facts = {}
            current = (
                [value for value in values if not any(mark in value for mark in "*?!")]
                if key == "host"
                else []
            )
        elif key in _READ and values and key not in facts:
            facts[key] = values[0]
    close()
    unique: dict[str, SshHost] = {}
    for host in found:
        unique.setdefault(host.alias, host)
    return list(unique.values())


@dataclass(frozen=True)
class Destination:
    """Where ``ssh <profile>`` goes: the host (lowercase, no trailing dot), user, port, jumps.

    ``proxy`` says a ``ProxyCommand`` carries the connection, and ``keys`` are the
    identity files ssh would offer. ``by_ssh`` is false when ssh could not be asked and
    the config was read here instead.
    """

    host: str
    user: str
    port: int = 22
    jump: tuple[str, ...] = ()
    proxy: bool = False
    keys: tuple[str, ...] = ()
    by_ssh: bool = True


_FRESH_S = 30.0
_resolved: dict[tuple[object, ...], tuple[float, Destination]] = {}


def resolve(
    profile: str,
    config_file: str | None = None,
    *,
    ssh_command: str = "ssh",
    options: Sequence[str] = (),
) -> Destination:
    """Return where ``ssh <profile>`` connects, as the person's own ssh reads their config.

    ``ssh -G`` evaluates the config the way a connection does (``Match``, wildcard
    ``Host`` blocks, ``%h`` tokens, ``Include``, ``Port``, ``ProxyJump``), on every OS.
    It reads ``config_file``, else ``~/.ssh/config``. Without a usable ssh, the
    config is read here: the alias's own ``HostName`` and ``User``, else ssh's
    defaults (the alias as the host, the local user, port 22).
    """
    path = Path(os.path.expanduser(config_file)) if config_file else ssh_dir() / "config"
    try:
        stamp = path.stat().st_mtime_ns
    except OSError:
        stamp = None
    key = (profile.strip(), str(path), stamp, ssh_command, tuple(options))
    now = time.monotonic()
    cached = _resolved.get(key)
    if cached is not None and now - cached[0] < _FRESH_S:
        return cached[1]
    found = _by_ssh(profile.strip(), path, stamp is not None, ssh_command, options)
    found = found or _by_file(profile, path)
    _resolved[key] = (now, found)
    return found


def _by_ssh(
    profile: str, path: Path, exists: bool, ssh_command: str, options: Sequence[str]
) -> Destination | None:
    if not profile or profile.startswith("-") or any(c.isspace() for c in profile):
        return None
    argv = [ssh_command]
    if path != Path.home() / ".ssh" / "config":
        # The person's own config also brings the system one, as a connection does.
        argv += ["-F", str(path) if exists else "none"]
    for option in options:
        argv += ["-o", option]
    found = programs.resolved([*argv, "-G", profile])
    if found is None:
        return None
    try:
        done = subprocess.run(
            found, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if done.returncode != 0:
        return None
    values = parse(done.stdout)
    host = (values.get("hostname") or [""])[0].strip().lower().rstrip(".")
    if not host:
        return None
    port = (values.get("port") or ["22"])[0]
    jump = (values.get("proxyjump") or ["none"])[0]
    proxy = (values.get("proxycommand") or ["none"])[0]
    return Destination(
        host=host,
        user=(values.get("user") or [""])[0] or getpass.getuser(),
        port=int(port) if port.isdigit() else 22,
        jump=() if jump.lower() == "none" else tuple(hop.strip() for hop in jump.split(",")),
        proxy=proxy.lower() != "none",
        keys=tuple(values.get("identityfile") or ()),
    )


def _by_file(profile: str, path: Path) -> Destination:
    user, _, alias = profile.strip().rpartition("@")
    found = next((host for host in hosts(path) if host.alias == alias), None)
    hostname = (found.hostname if found and found.hostname else alias).strip().lower()
    return Destination(
        hostname.rstrip("."),
        user or (found.user if found else None) or getpass.getuser(),
        by_ssh=False,
    )


# The identities OpenSSH offers when the config names none; ssh -G always lists them.
_DEFAULT_KEYS = frozenset(
    ("id_rsa", "id_ecdsa", "id_ecdsa_sk", "id_ed25519", "id_ed25519_sk", "id_xmss", "id_dsa")
)
_WORKERS = 8


def _as_read(host: SshHost, config_file: str | None) -> SshHost:
    try:
        found = resolve(host.alias, config_file)
    except (OSError, ValueError):
        return host
    if not found.by_ssh:
        return host
    named = (os.path.basename(key.replace("\\", "/")) for key in found.keys)
    key = host.key or next((name for name in named if name not in _DEFAULT_KEYS), None)
    # ssh -G always names a user; the local login is its default, not something the config set.
    user = found.user if found.user != getpass.getuser() or host.user == found.user else None
    return SshHost(
        alias=host.alias,
        hostname=found.host,
        user=user or None,
        port=found.port,
        key=key,
        jump=", ".join(found.jump) or None,
        proxy=found.proxy,
    )


def as_ssh_reads(listed: Sequence[SshHost], config_file: str | None = None) -> list[SshHost]:
    """Return ``listed`` as ``ssh <alias>`` would connect to each, through ``ssh -G``.

    A host's own block is only part of its config: wildcard ``Host`` and ``Match``
    blocks, ``%h`` tokens and ``ProxyCommand`` change where it goes, and only ssh
    applies them the way a connection does. A host ssh cannot resolve keeps what its
    own block says. ``config_file`` is the file the aliases come from, when it is not
    ``~/.ssh/config``.
    """
    if not listed:
        return []
    with ThreadPoolExecutor(max_workers=min(_WORKERS, len(listed))) as pool:
        return list(pool.map(partial(_as_read, config_file=config_file), listed))


def destination(
    profile: str,
    config_file: str | None = None,
    *,
    ssh_command: str = "ssh",
    options: Sequence[str] = (),
) -> tuple[str, str]:
    """Return the host and user ``ssh <profile>`` connects to (see :func:`resolve`)."""
    found = resolve(profile, config_file, ssh_command=ssh_command, options=options)
    return found.host, found.user


def reaches(
    profile: str,
    config_file: str | None = None,
    *,
    ssh_command: str = "ssh",
    options: Sequence[str] = (),
) -> list[tuple[str, int]]:
    """Return every host and port ``ssh <profile>`` connects to: each jump host, then the host.

    A jump is ``[user@]host[:port]`` or ``ssh://[user@]host[:port]``; its host may itself be
    an alias, which is resolved the same way.
    """
    found = resolve(profile, config_file, ssh_command=ssh_command, options=options)
    out: list[tuple[str, int]] = []
    for hop in found.jump:
        text = hop.removeprefix("ssh://").rpartition("@")[2]
        if text.startswith("["):
            name, _close, rest = text[1:].partition("]")
            port = rest.removeprefix(":")
        else:
            name, colon, port = text.rpartition(":")
            if not colon:
                name, port = text, ""
        if not name or (port and not port.isdigit()):
            continue
        via = resolve(name, config_file, ssh_command=ssh_command, options=options)
        pair = (via.host, int(port) if port else via.port)
        if pair not in out:
            out.append(pair)
    if (found.host, found.port) not in out:
        out.append((found.host, found.port))
    return out
