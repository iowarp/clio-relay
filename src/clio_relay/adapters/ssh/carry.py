"""Carry a forward's desktop ports over whichever ssh connection is up now.

The ports are bound once (``Listeners``) and kept through a lost connection, so a
viewer keeps its port while ``forwarder.carry`` connects again.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Protocol, cast

import asyncssh

from clio_relay.adapters.ssh import held

CONNECT_TIMEOUT_S = 30.0
"""How long a new connection on a port waits for the ssh connection to be up."""
CHUNK = 65536

Ports = Sequence[tuple[int, int]]
Say = Callable[[str], None]


class _Reads(Protocol):
    async def read(self, n: int = -1) -> bytes: ...


class _Writes(Protocol):
    def write(self, data: bytes) -> None: ...
    async def drain(self) -> None: ...
    def can_write_eof(self) -> bool: ...
    def write_eof(self) -> None: ...
    def close(self) -> None: ...


def stamp(level: str, message: str) -> str:
    """Log a line as frp does, so the link's reader can tell when it happened."""
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:23]
    return f"{stamp} [{level}] [relay/forward] {message}"


class Listeners:
    """The desktop's loopback ports, bound once and kept through a lost connection.

    Each connection to one is carried over the ssh connection up now. While that
    connection is gone, a new one waits for it to come back; the ones it carried
    are closed, so their clients see the drop and connect again on the same port.
    """

    def __init__(self, ports: Ports, say: Say) -> None:
        self.ports = list(ports)
        self.say = say
        self.carrier: held.Conn | None = None
        self._up = asyncio.Event()
        self._servers: list[asyncio.Server] = []
        self._clients: set[asyncio.StreamWriter] = set()
        self._failing: set[int] = set()

    async def listen(self) -> None:
        """Bind every port, or raise ``SshFailure`` in OpenSSH's words."""
        for local, remote in self.ports:
            try:
                server = await asyncio.start_server(
                    functools.partial(self._serve, remote), "127.0.0.1", local
                )
            except OSError as exc:
                self.close()
                raise held.SshFailure(
                    f"bind [127.0.0.1]:{local}: {exc.strerror or exc}\n"
                    f"Could not request local forwarding."
                ) from exc
            self._servers.append(server)

    def carry(self, carrier: held.Conn) -> None:
        """Carry new connections over ``carrier``."""
        self.carrier = carrier
        self._up.set()

    def drop(self) -> None:
        """Close what the lost connection carried; new ones wait for the next."""
        self.carrier = None
        self._up.clear()
        for writer in list(self._clients):
            writer.close()

    def close(self) -> None:
        """Stop listening and close every connection."""
        for server in self._servers:
            server.close()
        self._servers.clear()
        self.drop()

    async def _serve(
        self, remote: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._clients.add(writer)
        try:
            await self._through(remote, reader, writer)
        except (OSError, asyncssh.Error):
            pass
        finally:
            self._clients.discard(writer)
            writer.close()

    async def _through(
        self, remote: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            async with asyncio.timeout(CONNECT_TIMEOUT_S):
                await self._up.wait()
        except TimeoutError:
            return
        carrier = self.carrier
        if carrier is None:
            return
        try:
            far_reader, far_writer = cast(
                "tuple[asyncssh.SSHReader[bytes], asyncssh.SSHWriter[bytes]]",
                await carrier.conn.open_connection("127.0.0.1", remote),  # pyright: ignore[reportUnknownMemberType]
            )
        except (asyncssh.Error, OSError) as exc:
            if carrier.alive() and remote not in self._failing:
                self._failing.add(remote)
                self.say(stamp("W", f"could not open the site's port {remote}: {exc}"))
            return
        if remote in self._failing:
            self._failing.discard(remote)
            self.say(stamp("I", f"the site's port answers again ({remote})"))
        try:
            await _both_ways(reader, writer, far_reader, far_writer)
        finally:
            far_writer.close()


async def _copy(source: _Reads, sink: _Writes) -> None:
    while data := await source.read(CHUNK):
        sink.write(data)
        await sink.drain()
    if sink.can_write_eof():
        sink.write_eof()


async def _both_ways(
    reader: _Reads, writer: _Writes, far_reader: _Reads, far_writer: _Writes
) -> None:
    """Copy both ways until both ends are done, or either fails."""
    tasks = [
        asyncio.ensure_future(_copy(reader, far_writer)),
        asyncio.ensure_future(_copy(far_reader, writer)),
    ]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
