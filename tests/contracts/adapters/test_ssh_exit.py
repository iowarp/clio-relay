"""An ssh call ends when its remote command exits, not when ssh lets go.

Take 1p: a command had finished on the site, but the session stayed open (idle
``sshd: notty``, keepalives answered), so relay waited on ssh for 23 minutes.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from clio_relay.adapters.ssh import SshConfig, dialer, held
from clio_relay.adapters.ssh import transport as ssh_transport
from clio_relay.adapters.ssh.process import Sink
from clio_relay.adapters.ssh.profile import Profile
from clio_relay.adapters.ssh.transport import (
    Completed,
    SshTransport,
    exit_marker,
)
from clio_relay.net import proxy as proxies

DROPPED = "client_loop: send disconnect: Broken pipe\n"


async def _pump(sink: Sink, *chunks: bytes) -> None:
    stream = asyncio.StreamReader()
    for chunk in chunks:
        stream.feed_data(chunk)
    stream.feed_eof()
    await sink.pump(stream)


@pytest.mark.asyncio
async def test_the_marker_is_read_and_left_out_of_stderr() -> None:
    marker = exit_marker()
    sink = Sink(None, marker)
    await _pump(sink, b"warning: x\n", b"\n" + marker + b"7\n", b"after\n")
    assert sink.exited.is_set()
    assert sink.exit_code == 7
    assert bytes(sink.data) == b"warning: x\nafter\n"


@pytest.mark.asyncio
async def test_a_command_that_ran_is_never_run_again(tmp_path: Path) -> None:
    transport = SshTransport(
        SshConfig(ssh_profile="fx", retries=5), site_id="s", state_dir=tmp_path
    )
    calls = 0

    async def call() -> Completed:
        nonlocal calls
        calls += 1
        return Completed(
            argv=["ssh"], exit_code=255, stdout=b"", stderr=DROPPED.encode(), remote_exit=True
        )

    result = await transport.retrying(call, "exec")
    assert calls == 1
    assert result.exit_code == 255


@pytest.mark.asyncio
async def test_the_script_goes_on_stdin_and_never_on_the_command_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = SshTransport(SshConfig(ssh_profile="fx"), site_id="s", state_dir=tmp_path)
    seen: dict[str, object] = {}

    async def holds() -> bool:
        return False

    async def fake_run(argv: list[str], **kwargs: object) -> Completed:
        seen["argv"], seen["stdin"] = argv, kwargs["stdin"]
        marker = kwargs["marker"]
        assert isinstance(marker, bytes)
        return Completed(
            argv=argv, exit_code=0, stdout=b"", stderr=b"", remote_exit=True, remote_start=True
        )

    monkeypatch.setattr(transport, "holds", holds)
    monkeypatch.setattr(ssh_transport, "run_process", fake_run)
    script = "echo long\n" * 20_000
    await transport.ssh(script, data=b"DATA", timeout_s=None, hold_stdin=True)
    argv = seen["argv"]
    stdin = seen["stdin"]
    assert isinstance(argv, list) and isinstance(stdin, bytes)
    words: list[object] = list(argv)  # pyright: ignore[reportUnknownArgumentType]
    line = " ".join(str(word) for word in words)
    assert "echo long" not in line
    assert len(line) < 1000
    assert stdin.endswith(b"DATA")
    assert b"echo long" in stdin


@pytest.mark.asyncio
async def test_proxy_connect_refusal_does_not_fall_back_or_leak_proxy_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(
            b"HTTP/1.1 102 Processing\r\nX-Clio-Wait: ask\r\n\r\n"
            b"HTTP/1.1 502 Bad Gateway\r\n"
            b"X-Clio-Error: could not reach 198.51.100.10:22: connection timed out\r\n"
            b"Content-Length: 0\r\n\r\n"
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("HTTPS_PROXY", f"http://127.0.0.1:{port}")
    monkeypatch.delenv("NO_PROXY", raising=False)
    profile = Profile(destination="demo", host="198.51.100.10", port=22, user="alice")
    try:
        with pytest.raises(proxies.ProxyError) as info:
            await dialer.dial(profile, 5, 5)
    finally:
        server.close()
        await server.wait_closed()
    exc = info.value
    assert exc.status == 502
    assert exc.detail == "could not reach 198.51.100.10:22: connection timed out"
    text = await held.failure_text(exc, profile, None, None, ())
    assert "127.0.0.1" not in text
    assert "WinError" not in text
    assert "could not reach 198.51.100.10:22: connection timed out" in text
