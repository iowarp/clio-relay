"""Relay's ssh forwarder keeps its port through a dropped connection (D5).

The forwarder outlives its connection: it keeps the desktop port bound, says the
link is reconnecting in its log, and carries on once relay is signed in again.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from clio_relay.adapters.ssh import forwarder
from tests.relay_ssh.test_ssh_held import (
    CODE,
    Person,
    Site,
    _asks_through,  # pyright: ignore[reportPrivateUsage]
    _bound,  # pyright: ignore[reportPrivateUsage]
    _echo_server,  # pyright: ignore[reportPrivateUsage]
    _free_port,  # pyright: ignore[reportPrivateUsage]
    _held,  # pyright: ignore[reportPrivateUsage]
    _through,  # pyright: ignore[reportPrivateUsage]
    _until,  # pyright: ignore[reportPrivateUsage]
    serve_site,
)

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def site(tmp_path: Path) -> AsyncIterator[Site]:
    async with serve_site(tmp_path) as served:
        yield served


async def test_a_dropped_forward_keeps_its_port_and_carries_on_once_signed_in_again(
    site: Site, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    connection = _held(monkeypatch, site, signs_in=True)
    _asks_through(monkeypatch, Person(password=["pw"], code=[CODE]))
    echo, remote = await _echo_server()
    local = _free_port()
    log = tmp_path / "forward.log"
    try:
        await connection.sign_in({})
        forward = forwarder.InRelay.start(
            connection, [(local, remote)], node=None, known_hosts=None, log=log
        )
        await _until(lambda: _bound(local))
        assert await _through(local) == b"hello"

        site.drop()
        await _until(lambda: "lost the ssh connection" in log.read_text(encoding="utf-8"))
        await _until(lambda: not connection.signed_in())
        assert forward.poll() is None
        assert _bound(local)

        await connection.sign_in({})
        await _until(lambda: "the ssh connection is back" in log.read_text(encoding="utf-8"))
        assert await _through(local) == b"hello"
        forward.terminate()
        assert await asyncio.to_thread(forward.wait, 10) == -15
    finally:
        await connection.close()
        echo.close()
