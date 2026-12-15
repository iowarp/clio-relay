"""Boundary contract for clio-relay's Deliverable 5 secret storage layer.

Covers:
1. Chunked OS keyring wire format (> 8 KB Globus bundle, <= 960 UTF-16LE code
   units per chunk, generation garbage collection, manifest-first deletion).
2. Per-site, profile, and per-home credential isolation (two Globus sites hold
   distinct tokens without collision; two relay homes get distinct services).
3. Transparent legacy migration (default-home ``clio-relay`` keyring entry,
   ``credentials.json`` legacy bucket, and plaintext ``worker/rendezvous.token``)
   with non-default homes never touching the global ``clio-relay`` OS keyring.
4. ``CLIO_RELAY_SECRET_POLICY=os_required`` fail-closed refusal on file-only hosts
   and ``CredentialLocationInfo`` reporting ``policy_blocked``.
5. Encrypted file vault (Scrypt + AES-256-GCM) round-trip and locked-vault refusal.
6. RFC 7009 logout revocation on Globus sign-out.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from clio_relay.adapters.worker.config import (
    read_rendezvous_token,
    rendezvous_token_path,
    save_rendezvous_token,
)
from clio_relay.identity import GrantFiles, Identities, IdentityContext, TokenStore
from clio_relay.identity.globus import GlobusIdentity
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.secrets import (
    BASE_SERVICE,
    LEGACY_SERVICE,
    MAX_UTF16_UNITS,
    EncryptedFileBackend,
    SecretStoragePolicy,
    SecretVaultLockedError,
    chunking,
    resolve_home_scope,
    worker_rendezvous_key,
)


class _DictKeyring:
    """In-memory stand-in for an allowlisted OS keyring backend."""

    def __init__(self) -> None:
        self.entries: dict[tuple[str, str], str] = {}

    def get_password(self, service_name: str, username: str) -> str | None:
        return self.entries.get((service_name, username))

    def set_password(self, service_name: str, username: str, password: str) -> None:
        self.entries[(service_name, username)] = password

    def delete_password(self, service_name: str, username: str) -> None:
        self.entries.pop((service_name, username), None)


def _install_stub_os_keyring(
    monkeypatch: pytest.MonkeyPatch, raw: _DictKeyring, label: str = "OS Keyring (stub)"
) -> None:
    def _inspect(
        _service: str = BASE_SERVICE, *, keyring_module: Any | None = None
    ) -> tuple[_DictKeyring, str, None]:
        return (raw, label, None)

    monkeypatch.setattr("clio_relay.secrets.backends.inspect_os_keyring", _inspect)


def _disable_os_keyring(monkeypatch: pytest.MonkeyPatch) -> None:
    def _inspect(
        _service: str = BASE_SERVICE, *, keyring_module: Any | None = None
    ) -> tuple[None, str, str]:
        return (None, "", "the keyring has no usable backend (headless stub)")

    monkeypatch.setattr("clio_relay.secrets.backends.inspect_os_keyring", _inspect)


def test_large_globus_bundle_chunks_within_utf16_limit_and_gcs_old_generation() -> None:
    raw = _DictKeyring()
    # Construct a > 8 KB multi-resource-server Globus token bundle (including non-BMP chars).
    bundle = {
        "account": "researcher@facility.org",
        "refresh_token": True,
        "tokens": [
            {
                "resource_server": f"rs-{idx}.globus.org",
                "access_token": f"tok-{idx}-" + ("A" * 1600),
                "refresh_token": f"ref-{idx}-" + ("B" * 400),
                "scopes": [f"urn:globus:auth:scope:rs-{idx}:all"],
            }
            for idx in range(5)
        ],
    }
    payload_v1 = json.dumps(bundle, sort_keys=True)
    assert len(payload_v1.encode("utf-16-le")) > 8 * 1024

    chunking.write_entry(raw, BASE_SERVICE, "site/polaris/identity/globus", payload_v1)
    manifest_v1 = raw.get_password(BASE_SERVICE, "site/polaris/identity/globus")
    assert manifest_v1 is not None and manifest_v1.startswith("clio-chunked:v1:")
    parts_v1 = manifest_v1.split(":")
    gen_v1, count_v1 = parts_v1[2], int(parts_v1[3])
    assert count_v1 >= 6
    for idx in range(count_v1):
        chunk = raw.get_password(BASE_SERVICE, f"site/polaris/identity/globus#{gen_v1}#{idx}")
        assert chunk is not None
        assert chunking.utf16_len(chunk) <= MAX_UTF16_UNITS
    assert chunking.read_entry(raw, BASE_SERVICE, "site/polaris/identity/globus") == payload_v1

    # Overwrite with v2: old generation chunks must be garbage collected.
    bundle["account"] = "updated@facility.org"
    payload_v2 = json.dumps(bundle, sort_keys=True)
    chunking.write_entry(raw, BASE_SERVICE, "site/polaris/identity/globus", payload_v2)
    manifest_v2 = raw.get_password(BASE_SERVICE, "site/polaris/identity/globus")
    assert manifest_v2 is not None
    gen_v2 = manifest_v2.split(":")[2]
    assert gen_v2 != gen_v1
    for idx in range(count_v1):
        old_chunk_key = f"site/polaris/identity/globus#{gen_v1}#{idx}"
        assert raw.get_password(BASE_SERVICE, old_chunk_key) is None
    assert chunking.read_entry(raw, BASE_SERVICE, "site/polaris/identity/globus") == payload_v2

    # Deletion removes manifest and all current chunks.
    chunking.delete_entry(raw, BASE_SERVICE, "site/polaris/identity/globus")
    assert raw.entries == {}


@pytest.mark.asyncio
async def test_two_globus_sites_and_two_homes_are_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = _DictKeyring()
    _install_stub_os_keyring(monkeypatch, raw)
    monkeypatch.delenv("CLIO_RELAY_KEYRING", raising=False)
    monkeypatch.delenv("CLIO_RELAY_SECRET_POLICY", raising=False)

    home_a = tmp_path / "home-a"
    home_b = tmp_path / "home-b"
    scope_a = resolve_home_scope(home_a)
    scope_b = resolve_home_scope(home_b)
    assert scope_a.service != scope_b.service
    assert scope_a.service.startswith(f"{BASE_SERVICE}.home-")
    assert scope_b.service.startswith(f"{BASE_SERVICE}.home-")

    store_a = TokenStore(config_dir=home_a)
    identities_a = Identities(IdentityContext(store=store_a, grants=GrantFiles()))
    polaris = identities_a.for_site("globus", site_id="polaris")
    frontier = identities_a.for_site("globus", site_id="frontier")
    assert isinstance(polaris, GlobusIdentity) and isinstance(frontier, GlobusIdentity)

    exp = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    store_a.set(
        polaris.entry_name,
        {
            "account": "alice@alcf.anl.gov",
            "tokens": [
                {
                    "resource_server": "funcx_service",
                    "access_token": "tok-polaris",
                    "expires_at": exp,
                }
            ],
        },
    )
    store_a.set(
        frontier.entry_name,
        {
            "account": "alice@ornl.gov",
            "tokens": [
                {
                    "resource_server": "funcx_service",
                    "access_token": "tok-frontier",
                    "expires_at": exp,
                }
            ],
        },
    )

    tok_polaris = await polaris.token("funcx_service")
    tok_frontier = await frontier.token("funcx_service")
    assert tok_polaris is not None
    assert tok_polaris.access_token.get_secret_value() == "tok-polaris"
    assert tok_frontier is not None
    assert tok_frontier.access_token.get_secret_value() == "tok-frontier"

    # A separate relay home sees none of home_a's credentials.
    store_b = TokenStore(config_dir=home_b)
    identities_b = Identities(IdentityContext(store=store_b, grants=GrantFiles()))
    polaris_b = identities_b.for_site("globus", site_id="polaris")
    assert polaris_b is not None and await polaris_b.token("funcx_service") is None


def test_legacy_migration_and_rendezvous_token_move(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = _DictKeyring()
    _install_stub_os_keyring(monkeypatch, raw)
    monkeypatch.delenv("CLIO_RELAY_KEYRING", raising=False)
    monkeypatch.delenv("CLIO_RELAY_SECRET_POLICY", raising=False)

    # Seed a legacy OS keyring entry under SERVICE="clio-relay".
    raw.set_password(
        LEGACY_SERVICE,
        "identity:globus",
        json.dumps({"account": "legacy@facility.org", "tokens": [{"access_token": "old-tok"}]}),
    )

    # A non-default isolated home MUST NOT touch the global legacy OS keyring entry.
    isolated = TokenStore(config_dir=tmp_path / "isolated-home")
    assert isolated.get("shared/identity/globus", legacy_names=("identity:globus",)) is None
    assert raw.get_password(LEGACY_SERVICE, "identity:globus") is not None

    # Default home migrates legacy OS keyring entry, verifies read-back, and writes a receipt.
    default_dir = tmp_path / "default-home"
    monkeypatch.delenv("CLIO_RELAY_CONFIG_DIR", raising=False)

    def _default_dir(_env: Any = None) -> Path:
        return default_dir.resolve()

    monkeypatch.setattr("clio_relay.secrets.scoping.default_config_dir", _default_dir)
    default_store = TokenStore(config_dir=default_dir)
    migrated = default_store.get("shared/identity/globus", legacy_names=("identity:globus",))
    assert migrated == {"account": "legacy@facility.org", "tokens": [{"access_token": "old-tok"}]}
    assert raw.get_password(LEGACY_SERVICE, "identity:globus") is None
    receipt = json.loads((default_dir / "migration_receipt.json").read_text(encoding="utf-8"))
    assert receipt["total_migrated"] >= 1
    assert "old-tok" not in json.dumps(receipt)

    # Plaintext worker/rendezvous.token migrates transparently into TokenStore and is unlinked.
    adapter_dir = tmp_path / "state" / "sites" / "ares" / "worker"
    adapter_dir.mkdir(parents=True)
    legacy_token_file = rendezvous_token_path(adapter_dir)
    legacy_token_file.write_text("frps-secret-token-123\n", encoding="utf-8")

    read_back = read_rendezvous_token(adapter_dir, site_id="ares", store=isolated)
    assert read_back == "frps-secret-token-123"
    assert not legacy_token_file.exists()
    assert isolated.get_text(worker_rendezvous_key("ares")) == "frps-secret-token-123"

    # Saving a new rendezvous token keeps zero plaintext file on disk.
    save_rendezvous_token(adapter_dir, "frps-rotated-456", site_id="ares", store=isolated)
    assert not legacy_token_file.exists()
    assert read_rendezvous_token(adapter_dir, site_id="ares", store=isolated) == "frps-rotated-456"


def test_os_required_policy_fails_closed_on_file_only_hosts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _disable_os_keyring(monkeypatch)
    monkeypatch.delenv("CLIO_RELAY_KEYRING", raising=False)
    monkeypatch.setenv("CLIO_RELAY_SECRET_POLICY", "os_required")

    # Even if a legacy credentials.json exists on disk, os_required refuses to read or write it.
    config_dir = tmp_path / "cfg"
    config_dir.mkdir()
    (config_dir / "credentials.json").write_text(
        json.dumps({"clio-relay": {"identity:globus": '{"tokens":[{"access_token":"leak"}]}'}}),
        encoding="utf-8",
    )

    store = TokenStore(config_dir=config_dir)
    loc = store.credential_location()
    assert loc.backend == "policy_blocked"
    assert loc.policy_locked is True

    with pytest.raises(Refusal) as read_err:
        store.get("shared/identity/globus", legacy_names=("identity:globus",))
    assert read_err.value.reason == RefusalReason.ADAPTER_UNAVAILABLE
    assert read_err.value.data.get("code") == "secret_store_policy_blocked"

    with pytest.raises(Refusal) as write_err:
        store.set("shared/identity/globus", {"tokens": []})
    assert write_err.value.reason == RefusalReason.ADAPTER_UNAVAILABLE
    assert write_err.value.data.get("code") == "secret_store_policy_blocked"


def test_encrypted_file_vault_round_trip_and_lock(tmp_path: Path) -> None:
    vault_path = tmp_path / "vault.v2.enc"
    vault = EncryptedFileBackend(vault_path, passphrase="correct horse battery staple")
    assert not vault.locked
    vault.set(BASE_SERVICE, "shared/secret/api", '{"value":"super-secret"}')
    assert vault_path.exists()
    assert b"super-secret" not in vault_path.read_bytes()

    # Fresh instance starts locked and refuses reads until unlocked with the right passphrase.
    locked = EncryptedFileBackend(vault_path)
    assert locked.locked
    with pytest.raises(SecretVaultLockedError):
        locked.get(BASE_SERVICE, "shared/secret/api")
    with pytest.raises(ValueError, match="authentication failed"):
        locked.unlock("wrong passphrase")
    assert locked.locked
    locked.unlock("correct horse battery staple")
    assert not locked.locked
    assert locked.get(BASE_SERVICE, "shared/secret/api") == '{"value":"super-secret"}'

    # Policy check: encrypted_or_os allows encrypted_file.
    policy = SecretStoragePolicy(mode="encrypted_or_os")
    store = TokenStore(
        "encrypted_file",
        config_dir=tmp_path,
        policy=policy,
        passphrase="correct horse battery staple",
    )
    assert store.credential_location().backend == "encrypted_file"
    assert store.credential_location().policy_locked is True


@pytest.mark.asyncio
async def test_globus_sign_out_calls_rfc7009_revocation_and_purges_local(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    revoked_calls: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        revoked_calls.append({"url": str(request.url), "body": request.content.decode("utf-8")})
        return httpx.Response(200, json={"active": False})

    transport = httpx.MockTransport(handler)
    real_async_client = httpx.AsyncClient

    def _mock_client(**kwargs: Any) -> httpx.AsyncClient:
        return real_async_client(transport=transport, **kwargs)

    monkeypatch.setattr("clio_relay.secrets.revocation.httpx.AsyncClient", _mock_client)

    store = TokenStore("memory")
    store.values.clear()
    ctx = IdentityContext(
        store=store,
        grants=GrantFiles(),
        settings={"globus": {"client_id": "cid-123", "auth_url": "https://auth.globus.test"}},
    )
    globus = GlobusIdentity(ctx, site_id="polaris")
    store.set(
        globus.entry_name,
        {
            "account": "alice@example.org",
            "tokens": [
                {
                    "resource_server": "funcx_service",
                    "access_token": "acc-1",
                    "refresh_token": "ref-1",
                }
            ],
        },
    )
    await globus.sign_out()
    assert store.get(globus.entry_name) is None
    assert globus.last_revocation is not None
    assert globus.last_revocation.status == "revoked"
    assert globus.last_revocation.tokens_revoked == 2
    assert len(revoked_calls) == 2
    assert all(
        call["url"] == "https://auth.globus.test/v2/oauth2/token/revoke" for call in revoked_calls
    )
