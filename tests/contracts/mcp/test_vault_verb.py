"""Contract tests for the ``vault`` verb across adapters, service, and worker links."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from pathlib import Path
from typing import Any, ClassVar

import pytest
from pydantic import BaseModel

from clio_relay.adapters import registry
from clio_relay.adapters.base import (
    AdapterContext,
    BaseAdapter,
    VaultOp,
    VaultStoreChoice,
    Verb,
)
from clio_relay.adapters.ssh.process import Completed
from clio_relay.adapters.worker.adapter import WorkerAdapter, WorkerConfig
from clio_relay.adapters.worker.config import WorkerLink
from clio_relay.adapters.worker.link import WorkerConnection
from clio_relay.frp_link import FrpLinkConfig, render_proxy_config
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.handles import StallReport
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.links import FrpRoute, LinkPort, LinkSpec
from clio_relay.relay_host import FrpTransportProtocol
from clio_relay.serve.frp import Common, render_visitors
from clio_relay.site.vault import run_site_vault
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths


class _RecordingShell:
    """Fake ``SiteShell`` capturing script, stdin ``data``, and returning canned outputs."""

    def __init__(self, responses: list[tuple[int, str, str]]) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, bytes | None, float | None, bool]] = []

    @property
    def who(self) -> str:
        return "recording"

    async def ssh(
        self,
        script: str,
        *,
        data: bytes | None = None,
        timeout_s: float | None,
        max_output_bytes: int | None = None,
        what: str = "the site",
        check_timeout: bool = True,
        hold_stdin: bool = False,
        on_stall: StallReport | None = None,
        retry: bool = True,
    ) -> Completed:
        self.calls.append((script, data, timeout_s, retry))
        if not self.responses:
            raise AssertionError("unexpected shell.ssh call")
        code, stdout, stderr = self.responses.pop(0)
        return Completed(
            argv=["sh"],
            exit_code=code,
            stdout=stdout.encode("utf-8"),
            stderr=stderr.encode("utf-8"),
            remote_exit=True,
            remote_start=True,
        )

    async def upload(self, sources: Sequence[Path], destination: str) -> None:
        raise AssertionError("upload not used by vault")


def _site_output(
    payload: str,
    *,
    clio_python: str = "/home/alice/clio-agent/.venv/bin/python",
    vault_dir: str = "/home/alice/.config/clio/vault",
) -> str:
    """Return what the site script prints once it finds CLIO: the framing, then the JSON."""
    return (
        "@@VAULT_STATUS ok\n"
        f"@@VAULT_PYTHON {clio_python}\n"
        f"@@VAULT_DIR {vault_dir}\n"
        "@@VAULT_JSON\n"
        f"{payload}\n"
    )


class _StubVaultConfig(BaseModel):
    pass


class _StubVaultAdapter(BaseAdapter[_StubVaultConfig]):
    """Adapter stub wired to a recording ``SiteShell`` for service-level vault tests."""

    name: ClassVar[str] = "vault_stub"
    Config: ClassVar[type[BaseModel]] = _StubVaultConfig
    implements: ClassVar[frozenset[Verb]] = frozenset({"vault"})
    shell_for_test: ClassVar[_RecordingShell] = _RecordingShell([])

    async def vault(
        self,
        op: VaultOp,
        *,
        bundle: bytes | None = None,
        delegation_id: str | None = None,
        clio_python: str | None = None,
        vault_dir: str | None = None,
        vault_store: VaultStoreChoice = "auto",
    ) -> dict[str, Any]:
        return await run_site_vault(
            self.shell_for_test,
            op,
            site_id=self.context.site_id,
            title=self.context.title,
            bundle=bundle,
            delegation_id=delegation_id,
            clio_python=clio_python,
            vault_dir=vault_dir,
            vault_store=vault_store,
        )


def _register_stub_vault_site(
    paths: RelayPaths,
    shell: _RecordingShell,
    site_id: str = "hpc",
) -> SiteEntry:
    _StubVaultAdapter.shell_for_test = shell
    registry.register(_StubVaultAdapter)
    entry = SiteEntry.model_validate(
        {
            "id": site_id,
            "adapter": "vault_stub",
            "config": {},
        }
    )
    return SiteStore(paths.sites_file).add(entry)


def test_vault_where_clio_not_installed() -> None:
    shell = _RecordingShell(
        [(0, "@@VAULT_STATUS clio_not_installed\n", "")],
    )
    result = asyncio.run(run_site_vault(shell, "where", site_id="polaris", title="Polaris"))
    assert result == {
        "site_id": "polaris",
        "site_label": "Polaris",
        "supported": False,
        "vault_dir": "",
        "store_kind": "owner_file",
        "problem_code": "clio_not_installed",
        "problem": "CLIO is not installed on Polaris.",
        "clio_python": None,
    }


def test_vault_where_clio_outdated() -> None:
    shell = _RecordingShell(
        [
            (
                0,
                "@@VAULT_STATUS clio_outdated\n"
                "@@VAULT_PYTHON /home/alice/clio-agent/.venv/bin/python\n",
                "",
            )
        ],
    )
    result = asyncio.run(run_site_vault(shell, "where", site_id="polaris", title="Polaris"))
    assert result == {
        "site_id": "polaris",
        "site_label": "Polaris",
        "supported": False,
        "vault_dir": "",
        "store_kind": "owner_file",
        "problem_code": "clio_outdated",
        "problem": "CLIO on Polaris needs updating.",
        "clio_python": "/home/alice/clio-agent/.venv/bin/python",
    }


def test_vault_where_supported_persists_site_entry_fields(relay_paths: RelayPaths) -> None:
    where_json = json.dumps(
        {
            "supported": True,
            "store_kind": "owner_file",
            "vault_dir": "/home/alice/.config/clio/vault",
        }
    )
    stdout = _site_output(
        where_json,
        clio_python="/home/alice/clio-agent/.venv/bin/python",
        vault_dir="/home/alice/.config/clio/vault",
    )
    shell = _RecordingShell([(0, stdout, "")])
    _register_stub_vault_site(relay_paths, shell, site_id="polaris")

    service = RelayService(relay_paths)
    result = asyncio.run(service.vault("polaris", "where"))

    assert result["supported"] is True
    assert result["site_id"] == "polaris"
    assert result["clio_python"] == "/home/alice/clio-agent/.venv/bin/python"
    assert result["vault_dir"] == "/home/alice/.config/clio/vault"

    stored = SiteStore(relay_paths.sites_file).get("polaris")
    assert stored.clio_python == "/home/alice/clio-agent/.venv/bin/python"
    assert stored.vault_dir == "/home/alice/.config/clio/vault"


def test_vault_receive_unlinks_handoff_and_keeps_secret_off_argv_and_logs(
    relay_paths: RelayPaths,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    canary = "sk-canary-secret-token-never-log-or-argv-9f8e7d"
    bundle_bytes = json.dumps(
        {
            "entry_schema": 1,
            "delegation_id": "del-123",
            "entries": [{"provider": "openai", "secret": canary}],
        }
    ).encode("utf-8")
    handoff = tmp_path / "handoff-bundle.json"
    handoff.write_bytes(bundle_bytes)

    report = {"delegation_id": "del-123", "entries_received": 1, "entries_rejected": 0}
    shell = _RecordingShell([(0, _site_output(json.dumps(report)), "")])
    _register_stub_vault_site(relay_paths, shell, site_id="polaris")

    service = RelayService(relay_paths)
    with caplog.at_level(logging.DEBUG):
        result = asyncio.run(service.vault("polaris", "receive", handoff_path=str(handoff)))

    assert not handoff.exists()
    assert result == report
    assert len(shell.calls) == 1
    script, data, _timeout, retry = shell.calls[0]
    assert canary not in script
    assert data == bundle_bytes
    assert retry is False
    assert canary not in caplog.text


def test_vault_receive_unsupported_schema_refuses_as_clio_outdated() -> None:
    shell = _RecordingShell(
        [(1, "", "Error: Unsupported vault bundle entry_schema: 99\n")],
    )
    with pytest.raises(Refusal) as exc_info:
        asyncio.run(
            run_site_vault(
                shell,
                "receive",
                site_id="polaris",
                title="Polaris",
                bundle=b'{"entry_schema": 99}',
            )
        )
    assert exc_info.value.reason is RefusalReason.ADAPTER_UNAVAILABLE
    assert exc_info.value.data.get("problem_code") == "clio_outdated"


def test_vault_release_and_list() -> None:
    release_shell = _RecordingShell(
        [(0, _site_output(json.dumps({"delegation_id": "del-42", "entries_released": 2})), "")],
    )
    released = asyncio.run(
        run_site_vault(
            release_shell,
            "release",
            site_id="polaris",
            title="Polaris",
            delegation_id="del-42",
        )
    )
    assert released == {"delegation_id": "del-42", "entries_released": 2}

    list_shell = _RecordingShell(
        [
            (
                0,
                _site_output(
                    json.dumps({"entries": [{"delegation_id": "del-42", "provider": "alcf"}]})
                ),
                "",
            )
        ],
    )
    listed = asyncio.run(run_site_vault(list_shell, "list", site_id="polaris", title="Polaris"))
    assert listed == {"entries": [{"delegation_id": "del-42", "provider": "alcf"}]}


@pytest.mark.parametrize(
    ("adapter_name", "config"),
    [
        ("local", {}),
        ("tapis", {"base_url": "https://tacc.tapis.io", "system_id": "stampede3"}),
    ],
)
def test_non_ssh_non_worker_adapters_refuse_vault(
    relay_paths: RelayPaths,
    adapter_name: str,
    config: dict[str, Any],
) -> None:
    entry = SiteEntry.model_validate(
        {"id": f"site-{adapter_name}", "adapter": adapter_name, "config": config}
    )
    SiteStore(relay_paths.sites_file).add(entry)
    service = RelayService(relay_paths)
    with pytest.raises(Refusal) as exc_info:
        asyncio.run(service.vault(entry.id, "where"))
    assert exc_info.value.reason is RefusalReason.VERB_NOT_IMPLEMENTED


def test_worker_frp_config_enables_encryption_and_refuses_when_off(
    relay_paths: RelayPaths,
) -> None:
    proxy_toml = render_proxy_config(
        FrpLinkConfig(
            server_addr="relay.example.org",
            server_port=7000,
            protocol=FrpTransportProtocol.TCP,
            token="tok",
            secret_key="sec",
            proxy_name="worker-alice-polaris",
        ),
        proxy_type="stcp",
        local_ip="127.0.0.1",
        local_port=18181,
    )
    assert "transport.useEncryption = true" in proxy_toml

    visitor_toml = render_visitors(
        Common(address="relay.example.org", port=7000, protocol="tcp"),
        [("worker-alice-polaris", 19191)],
        direct=False,
        use_encryption=True,
    )
    assert "transport.useEncryption = true" in visitor_toml

    class _UnencryptedWorker(WorkerAdapter):
        async def _connection(
            self,
            *,
            attempts: int = 1,
            link: WorkerLink | None = None,
            strict: bool = False,
            restart: bool = True,
        ) -> WorkerConnection:
            spec = LinkSpec(
                protocol="stcp",
                ports=(LinkPort(name="worker-alice-polaris", local=19191, remote=18181),),
                frp=FrpRoute(
                    address="relay.example.org",
                    port=7000,
                    protocol="tcp",
                    token="tok",
                    secret="sec",
                    use_encryption=False,
                ),
            )
            return WorkerConnection(
                spec=spec,
                cluster="polaris",
                session_id="sess-1",
                generation_id="gen-1",
                remote_api_port=18181,
                api_token="worker-tok",
                session_owner_token="owner-tok",
            )

    ctx = AdapterContext(
        site_id="polaris",
        title="Polaris",
        content=ContentStore(relay_paths.content_dir),
        state_dir=relay_paths.state_dir,
    )
    adapter = _UnencryptedWorker(WorkerConfig(ssh_profile="polaris"), ctx)
    with pytest.raises(Refusal) as exc_info:
        asyncio.run(adapter.vault("where"))
    assert exc_info.value.reason is RefusalReason.INVALID_CONFIG
    assert "transport.useEncryption" in exc_info.value.message
