"""Tests for silent restart of an offline worker without a sign-in ask."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from clio_relay.adapters.base import AdapterContext
from clio_relay.adapters.worker import ownership, reconnect, shared
from clio_relay.adapters.worker.adapter import WorkerAdapter
from clio_relay.adapters.worker.config import Rendezvous, WorkerConfig, WorkerLink
from clio_relay.adapters.worker.link import relay_code
from clio_relay.control_channel import ChannelDropped
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.links import LinkFailed, LinkPath


def _make_adapter(tmp_path: Path, *, link_mode: str = "stcp") -> WorkerAdapter:
    token = tmp_path / "frps.token"
    token.write_text("secret-token", encoding="utf-8")
    context = AdapterContext(
        site_id="site",
        state_dir=tmp_path / "adapter",
        content=ContentStore(tmp_path / "content"),
    )
    return WorkerAdapter(
        WorkerConfig(
            ssh_profile="site-login",
            link_mode=link_mode,  # type: ignore[arg-type]
            rendezvous=Rendezvous(address="frps.example.test", port=7000, token_file=str(token)),
            relay_requirement="clio-relay==0.0.0",
        ),
        context,
    )


def _store_link(adapter: WorkerAdapter, *, link_mode: str = "stcp") -> WorkerLink:
    link = WorkerLink(
        cluster="worker-site",
        session_id="session_1",
        generation_id="generation_1",
        api_token="api-token",
        stcp_secret="stcp-secret",
        proxy_name="clio-worker-0",
        port=8765,
        remote_dir="~/.local/share/clio-relay/worker/site",
        session_owner_token="owner-token",
        link_mode=link_mode,  # type: ignore[arg-type]
        placed_by=relay_code(),
        owner_home=ownership.canonical_home(adapter.context.state_dir),
    )
    adapter._store_link(link)  # pyright: ignore[reportPrivateUsage]
    return link


def test_batch_argv_and_env_disable_all_prompts() -> None:
    argv = reconnect.batch_argv(
        ["ssh", "-T", "-o", "BatchMode=no", "-F", "/tmp/cfg", "ares", "bash", "-s"]
    )
    assert "BatchMode=yes" in argv
    assert "BatchMode=no" not in argv
    assert f"ConnectTimeout={reconnect.SSH_CONNECT_TIMEOUT_S}" in argv
    assert argv[-3:] == ["ares", "bash", "-s"]

    env = reconnect.batch_env(
        {
            "PATH": "/usr/bin",
            "SSH_ASKPASS": "/bin/ask",
            "SSH_ASKPASS_REQUIRE": "force",
            "CLIO_RELAY_ASKPASS_URL": "http://127.0.0.1:9999",
            "SSH_AUTH_SOCK": "/tmp/agent.sock",
        }
    )
    assert env == {"PATH": "/usr/bin", "SSH_AUTH_SOCK": "/tmp/agent.sock"}


@pytest.mark.parametrize(
    ("link_mode", "site_gone"),
    [("stcp", True), ("xtcp", True), ("ssh", False)],
)
def test_offline_worker_silently_restarts_for_every_transport(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    link_mode: str,
    site_gone: bool,
) -> None:
    adapter = _make_adapter(tmp_path, link_mode=link_mode)
    old = _store_link(adapter, link_mode=link_mode)
    restarted_link = old.model_copy(update={"generation_id": "generation_2", "port": 9999})
    connect_calls: list[bool] = []

    class DeadConnection:
        connected = False

        def connect(self) -> None:
            path = LinkPath(requested=link_mode, carrying=link_mode, state="down")  # type: ignore[arg-type]
            raise LinkFailed("worker exited idle", path, site_gone=site_gone)

        def close(self) -> None:
            pass

    class LiveConnection:
        connected = True

        def request_json(self, **_: Any) -> dict[str, Any]:
            return {"running": True}

        def close(self) -> None:
            pass

    live = LiveConnection()

    def fake_new_connection(link: WorkerLink, oldest: int | None = None) -> Any:
        del oldest
        return live if link.generation_id == "generation_2" else DeadConnection()

    async def fake_connect(env: Any = None, *, batch: bool = False) -> WorkerLink:
        del env
        connect_calls.append(batch)
        adapter._store_link(restarted_link)  # pyright: ignore[reportPrivateUsage]
        key = adapter._connection_key(restarted_link)  # pyright: ignore[reportPrivateUsage]
        with shared.lock:
            shared.connections[key] = live
        return restarted_link

    monkeypatch.setattr(adapter, "_new_connection", fake_new_connection)
    monkeypatch.setattr(adapter, "connect", fake_connect)
    try:
        need = asyncio.run(adapter.sign_in_needed())
        assert need is None
        assert connect_calls == [True]
    finally:
        with shared.lock:
            shared.connections.pop(
                adapter._connection_key(restarted_link),  # pyright: ignore[reportPrivateUsage]
                None,
            )
            shared.restart_failed.clear()


def test_expired_credential_asks_for_sign_in_and_respects_cooldown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = _make_adapter(tmp_path, link_mode="stcp")
    _store_link(adapter, link_mode="stcp")
    attempts: list[bool] = []

    class DeadConnection:
        connected = False

        def connect(self) -> None:
            path = LinkPath(requested="stcp", carrying="stcp", state="down")
            raise LinkFailed("doesn't exist", path, site_gone=True)

        def close(self) -> None:
            pass

    async def failing_connect(env: Any = None, *, batch: bool = False) -> WorkerLink:
        del env
        attempts.append(batch)
        raise Refusal(RefusalReason.UNREACHABLE, "Permission denied (publickey).")

    def fake_new_connection(link: WorkerLink, oldest: int | None = None) -> Any:
        del link, oldest
        return DeadConnection()

    monkeypatch.setattr(adapter, "_new_connection", fake_new_connection)
    monkeypatch.setattr(adapter, "connect", failing_connect)
    try:
        first = asyncio.run(adapter.sign_in_needed())
        second = asyncio.run(adapter.sign_in_needed())
        assert first is not None
        assert first.provider == "ssh"
        assert second is not None
        assert attempts == [True], "cooldown must prevent repeated SSH attempts on polling"
    finally:
        with shared.lock:
            shared.restart_failed.clear()


def test_call_recovers_from_stale_held_link_after_idle_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = _make_adapter(tmp_path, link_mode="stcp")
    old = _store_link(adapter, link_mode="stcp")
    new_link = old.model_copy(update={"generation_id": "generation_2", "port": 9999})

    class StaleConnection:
        connected = True

        def request_json(self, **_: Any) -> Any:
            raise ChannelDropped("the worker's identity challenge failed: connection reset")

        def close(self) -> None:
            pass

    class DeadConnection:
        connected = False

        def connect(self) -> None:
            path = LinkPath(requested="stcp", carrying="stcp", state="down")
            raise LinkFailed("doesn't exist", path, site_gone=True)

        def close(self) -> None:
            pass

    class FreshConnection:
        connected = True

        def request_json(self, **_: Any) -> dict[str, Any]:
            return {"ok": True, "result": {"recovered": True}}

        def close(self) -> None:
            pass

    fresh = FreshConnection()
    old_key = adapter._connection_key(old)  # pyright: ignore[reportPrivateUsage]
    new_key = adapter._connection_key(new_link)  # pyright: ignore[reportPrivateUsage]

    async def fake_connect(env: Any = None, *, batch: bool = False) -> WorkerLink:
        del env
        assert batch is True
        adapter._store_link(new_link)  # pyright: ignore[reportPrivateUsage]
        with shared.lock:
            shared.connections[new_key] = fresh
        return new_link

    def fake_new_connection(link: WorkerLink, oldest: int | None = None) -> Any:
        del link, oldest
        return DeadConnection()

    with shared.lock:
        shared.connections[old_key] = StaleConnection()
    monkeypatch.setattr(adapter, "_new_connection", fake_new_connection)
    monkeypatch.setattr(adapter, "connect", fake_connect)
    try:
        result = asyncio.run(adapter.call("/describe", {}, timeout_s=10.0))
        assert result == {"recovered": True}
    finally:
        with shared.lock:
            shared.connections.pop(old_key, None)
            shared.connections.pop(new_key, None)
            shared.restart_failed.clear()
