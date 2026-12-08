"""A served port's desktop end over ssh: loopback ports forwarded over relay's own connection.

The desktop's ports stay bound for the forward's whole life. When the connection
drops, relay closes what it carried, connects again with growing waits, and logs
both moments (``lost the ssh connection``, ``the ssh connection is back``), so the
link reads ``reconnecting`` and then ``up`` while a viewer keeps its port.

Two ways, one routine (``carry``):

- detached (``python -m clio_relay.adapters.ssh.forwarder``): its own connection,
  signed in with the person's keys, so it outlives relay and the next relay
  process adopts it;
- in relay (``InRelay``): a site that signs in with a code forwards over the
  connection relay already holds, so the person signs in once. It ends with
  relay, and after a restart the person signs in again before it comes back.

Either way it logs OpenSSH's words for what went wrong, which ``forward_exit``
reads to tell a forward worth starting again from one that is not.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import contextlib
import dataclasses
import json
import os
import subprocess
import sys
import threading
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path

from clio_relay.adapters.ssh import held
from clio_relay.adapters.ssh import profile as profiles
from clio_relay.adapters.ssh.carry import Listeners, Ports, Say, stamp
from clio_relay.jobs.refusals import Refusal

NOT_SIGNED_IN = "relay holds no signed-in connection to"
"""What an in-relay forward logs when the person has to sign in again first."""
CONNECT_TIMEOUT_S = 30.0


def command(
    base: Sequence[str], destination: str, ports: Ports, node: str | None, known_hosts: Path | None
) -> list[str]:
    """Return the detached forwarder's argv. It holds ``127.0.0.1:local:127.0.0.1``."""
    argv = [
        sys.executable,
        "-m",
        "clio_relay.adapters.ssh.forwarder",
        "--base",
        json.dumps(list(base)),
        "--destination",
        destination,
    ]
    if node:
        argv += ["--node", node]
    if known_hosts is not None:
        argv += ["--known-hosts", str(known_hosts)]
    for local, remote in ports:
        argv += ["-L", f"127.0.0.1:{local}:127.0.0.1:{remote}"]
    return argv


PERMANENT = (
    "host key verification failed",
    "remote host identification has changed",
    "host key is known for",
    "pam_slurm_adopt",
    "no active jobs on this node",
    "permission denied (",
)
"""OpenSSH's words for a refusal that every retry meets the same way."""
BACKOFF_S = (1.0, 10.0)
"""The first and the longest wait between tries to connect again.

Kept short, so an open view is carried again within seconds of the site
answering: a try is one connection to the login host.
"""
RELOGIN_S = 120.0
"""How long an in-relay forward waits for relay's signed-in connection to come back."""

Reach = Callable[[held.Conn | None], Awaitable[tuple[held.Conn, held.Conn]]]
"""Return (login, target) for the ports, reusing a live login when given one."""


async def _node(
    login: held.Conn,
    node: str,
    *,
    extra_known: Sequence[str],
    base: Sequence[str],
    env: dict[str, str] | None,
) -> held.Conn:
    """Connect to ``node`` through the login host, with the login host's user and keys.

    Its host key is checked against the person's known_hosts and ``extra_known``
    (read on the login host).
    """
    profile = dataclasses.replace(
        login.client.profile,
        destination=node,
        host=node,
        port=22,
        proxy_jump=[],
        proxy_command=None,
        host_key_alias=None,
    )
    return await held.connect(
        profile,
        ask=None,
        timeout_s=CONNECT_TIMEOUT_S,
        base=base,
        env=env,
        extra_known=extra_known,
        via=login.conn,
    )


def reacher(
    open_login: Callable[[], Awaitable[held.Conn]],
    *,
    node: str | None,
    extra_known: Sequence[str],
    base: Sequence[str],
    env: dict[str, str] | None,
    owns_login: bool,
) -> Reach:
    """Return how to reach the ports' end: the site, or ``node`` through the login host."""

    async def reach(login: held.Conn | None) -> tuple[held.Conn, held.Conn]:
        fresh = login is None or not login.alive()
        if login is None or fresh:
            login = await open_login()
        if not node:
            return login, login
        try:
            target = await _node(login, node, extra_known=extra_known, base=base, env=env)
        except held.SshFailure:
            if fresh and owns_login:
                login.close()
            raise
        return login, target

    return reach


async def _lost(login: held.Conn, target: held.Conn) -> held.Conn:
    """Wait for the login or the target connection to drop; return the one that did."""
    waits = {asyncio.ensure_future(login.client.lost.wait())}
    if target is not login:
        waits.add(asyncio.ensure_future(target.client.lost.wait()))
    try:
        await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for wait in waits:
            wait.cancel()
    return login if login.client.lost.is_set() else target


async def _again(
    reach: Reach, login: held.Conn | None, host: str, say: Say, give_up_s: float | None
) -> tuple[held.Conn, held.Conn] | None:
    """Connect again, waiting longer each time; None once it cannot work."""
    loop = asyncio.get_running_loop()
    deadline = None if give_up_s is None else loop.time() + give_up_s
    delay = BACKOFF_S[0]
    while True:
        try:
            return await reach(login if login is not None and login.alive() else None)
        except held.SshFailure as failure:
            text = failure.text.strip()
            late = deadline is not None and loop.time() >= deadline
            if late or any(mark in text.lower() for mark in PERMANENT):
                say(failure.text)
                return None
            last = text.splitlines()[-1] if text else "no answer"
            say(stamp("W", f"could not reach {host} yet ({last}); trying again in {delay:g} s"))
        await asyncio.sleep(delay)
        delay = min(delay * 2, BACKOFF_S[1])


async def carry(
    reach: Reach,
    listeners: Listeners,
    login: held.Conn,
    target: held.Conn,
    say: Say,
    *,
    owns_login: bool,
    give_up_s: float | None,
) -> int:
    """Carry the ports, connecting again in place each time the connection drops.

    Returns ssh's 255 once a retry cannot work (a refusal every retry meets, or
    ``give_up_s`` without a connection), after logging OpenSSH's words for it.
    """
    listeners.carry(target)
    try:
        while True:
            gone = await _lost(login, target)
            listeners.drop()
            host = gone.client.profile.host
            say(stamp("W", f"lost the ssh connection to {host}; connecting again"))
            if target is not login:
                target.close()
            if owns_login and not login.alive():
                login.close()
            reached = await _again(reach, login, host, say, give_up_s)
            if reached is None:
                return held.FAILED
            login, target = reached
            listeners.carry(target)
            say(stamp("I", f"the ssh connection is back to {host}"))
    finally:
        listeners.close()
        if target is not login:
            target.close()
        if owns_login:
            login.close()


# in relay


class InRelay:
    """A forward over relay's held connection, watched as ``Forward`` watches a process."""

    pid = 0
    """Not a process of its own: nothing outside relay may signal it."""

    def __init__(self, future: concurrent.futures.Future[int], ended: threading.Event) -> None:
        self._future = future
        self._ended = ended

    @classmethod
    def start(
        cls,
        connection: held.Held,
        ports: Ports,
        *,
        node: str | None,
        known_hosts: Path | None,
        log: Path,
    ) -> InRelay:
        """Start forwarding on relay's ssh loop; failures go to ``log``."""
        extra = [str(known_hosts)] if known_hosts is not None else []
        started, ended = threading.Event(), threading.Event()
        coro = _in_relay(connection, ports, node, extra, log, started, ended)
        future = held.runner.submit(coro)
        # Cancelled before it ran, it never reaches its own cleanup.
        future.add_done_callback(lambda _f: None if started.is_set() else ended.set())
        return cls(future, ended)

    def poll(self) -> int | None:
        """Return its exit once it has ended and closed its ports, else None."""
        if not self._future.done() or not self._ended.is_set():
            return None
        if self._future.cancelled():
            return -15
        try:
            return self._future.result()
        except Exception:
            return held.FAILED

    def terminate(self) -> None:
        """Close its ports."""
        self._future.cancel()

    def kill(self) -> None:
        """Close its ports."""
        self._future.cancel()

    def wait(self, timeout: float | None = None) -> int:
        """Wait for it to end, raising ``subprocess.TimeoutExpired`` as ``Popen`` does."""
        concurrent.futures.wait([self._future], timeout=timeout)
        self._ended.wait(timeout)
        code = self.poll()
        if code is None:
            raise subprocess.TimeoutExpired("forward", timeout or 0)
        return code


async def _in_relay(
    connection: held.Held,
    ports: Ports,
    node: str | None,
    extra: list[str],
    log: Path,
    started: threading.Event,
    ended: threading.Event,
) -> int:
    started.set()
    try:
        return await _forward_in_relay(connection, ports, node, extra, log)
    finally:
        ended.set()


async def _forward(
    reach: Reach, ports: Ports, say: Say, *, owns_login: bool, give_up_s: float | None
) -> int:
    """Connect, bind the ports, and carry them until a retry cannot work."""
    try:
        login, target = await reach(None)
    except held.SshFailure as failure:
        say(failure.text)
        return held.FAILED
    listeners = Listeners(ports, say)
    try:
        await listeners.listen()
    except held.SshFailure as failure:
        say(failure.text)
        if target is not login:
            target.close()
        if owns_login:
            login.close()
        return held.FAILED
    say(f"relay: forwarding {', '.join(str(local) for local, _ in ports)}")
    return await carry(
        reach, listeners, login, target, say, owns_login=owns_login, give_up_s=give_up_s
    )


async def _forward_in_relay(
    connection: held.Held, ports: Ports, node: str | None, extra: list[str], log: Path
) -> int:
    def say(line: str) -> None:
        with contextlib.suppress(OSError), log.open("a", encoding="utf-8") as handle:
            handle.write(line.rstrip("\n") + "\n")

    async def signed_in() -> held.Conn:
        login = connection.live()
        if login is None:
            said = f"{NOT_SIGNED_IN} {connection.destination}; sign in again to serve"
            raise held.SshFailure(said)
        return login

    reach = reacher(
        signed_in, node=node, extra_known=extra, base=connection.base, env=None, owns_login=False
    )
    return await _forward(reach, ports, say, owns_login=False, give_up_s=RELOGIN_S)


# detached


async def _detached(args: argparse.Namespace) -> int:
    def say(line: str) -> None:
        print(line, file=sys.stderr, flush=True)

    base: list[str] = json.loads(args.base)
    env = dict(os.environ)
    ports = [_port(spec) for spec in args.L]
    try:
        profile = await profiles.resolve(base, args.destination, env)
    except Refusal as refusal:
        say(f"ssh: {refusal.message}")
        return held.FAILED

    async def signed_in() -> held.Conn:
        return await held.connect(
            profile,
            ask=held.asker(env),
            timeout_s=profile.connect_timeout_s or CONNECT_TIMEOUT_S,
            base=base,
            env=env,
        )

    extra = [args.known_hosts] if args.known_hosts else []
    reach = reacher(
        signed_in, node=args.node, extra_known=extra, base=base, env=env, owns_login=True
    )
    return await _forward(reach, ports, say, owns_login=True, give_up_s=None)


def _port(spec: str) -> tuple[int, int]:
    """Read ``127.0.0.1:local:127.0.0.1:remote``."""
    parts = spec.split(":")
    return int(parts[1]), int(parts[3])


def _end_with_parent(fd: int) -> None:
    """Exit once relay closes our stdin: on purpose, or because its process is gone.

    It reads the descriptor, never ``sys.stdin``: a read on the buffered stream
    holds that stream's lock, so when the forwarder ends on its own, interpreter
    shutdown finalizes stdin while this daemon thread still waits in the read,
    and aborts with "Fatal Python error: _enter_buffered_busy". ``os.read``
    holds no lock, and the thread just stays blocked until the process ends.
    """
    with contextlib.suppress(OSError):
        while os.read(fd, 4096):
            pass
    os._exit(0)


def main(argv: Sequence[str] | None = None) -> int:
    """Hold the forwards until the connection drops; exit 255 then, as ssh does."""
    parser = argparse.ArgumentParser(prog="clio-relay-forwarder")
    parser.add_argument("--base", required=True)
    parser.add_argument("--destination", required=True)
    parser.add_argument("--node")
    parser.add_argument("--known-hosts")
    parser.add_argument("-L", action="append", default=[])
    parser.add_argument("--tether", action="store_true")
    args = parser.parse_args(argv)
    if args.tether:
        threading.Thread(
            target=_end_with_parent, args=(sys.stdin.fileno(),), name="tether", daemon=True
        ).start()
    try:
        return asyncio.run(_detached(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
