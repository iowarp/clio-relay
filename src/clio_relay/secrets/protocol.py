"""Secret-storage contracts, posture models, and errors for clio-relay.

The wire models mirror ``clio_schemas.secret_storage`` so status payloads match
``CredentialLocationInfo``, ``SecretStorePosture``, and ``RevocationOutcome``
without adding a runtime dependency on ``clio-schemas``.
"""

from __future__ import annotations

from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field

SecretBackendKind = Literal[
    "os_keyring",
    "encrypted_file",
    "owner_file",
    "memory",
    "environment",
    "external_cli",
    "policy_blocked",
]

SecretStorageMode = Literal[
    "os_preferred",
    "encrypted_or_os",
    "os_required",
]

RevocationStatus = Literal[
    "revoked",
    "local_purged_public_client",
    "network_failed_local_purged",
]


class _SecretStorageContract(BaseModel):
    """Immutable wire record rejecting unknown keys and implicit coercion."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class SecretStoragePolicy(_SecretStorageContract):
    """Policy constraints governing how clio-relay stores credentials."""

    mode: SecretStorageMode = Field(default="os_preferred")
    forbid_plaintext_file_fallback: bool = Field(default=False)
    allow_env_credential_seeding: bool = Field(default=True)
    require_revoke_on_signout: bool = Field(default=True)


class SecretStorePosture(_SecretStorageContract):
    """Current runtime posture of relay's secret store."""

    active_backend: SecretBackendKind
    store_label: str = Field(min_length=1)
    locked: bool = Field(default=False)
    policy_mode: SecretStorageMode = Field(default="os_preferred")
    policy_locked: bool = Field(default=False)
    host_reason: str = Field(default="")
    home_scope: str = Field(default="default", min_length=1)


class CredentialLocationInfo(_SecretStorageContract):
    """Non-secret provenance describing where one credential is stored or resolved."""

    backend: SecretBackendKind
    store_label: str = Field(min_length=1)
    scope: str = Field(default="")
    locked: bool = Field(default=False)
    policy_locked: bool = Field(default=False)
    detail: str = Field(default="")


class RevocationOutcome(_SecretStorageContract):
    """Result of a sign-out attempt covering upstream revocation and local purge."""

    provider: str = Field(min_length=1)
    status: RevocationStatus
    local_purged: bool = Field(default=True)
    tokens_revoked: int = Field(default=0, ge=0)
    manage_url: str | None = Field(default=None)
    detail: str = Field(default="")


class SecretStoreBlockedError(RuntimeError):
    """Raised when policy forbids all backends available on this host."""

    def __init__(
        self,
        message: str,
        *,
        posture: SecretStorePosture,
        reason: str = "secret_store_policy_blocked",
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.posture = posture


class SecretVaultLockedError(RuntimeError):
    """Raised when an encrypted file vault is locked and needs a passphrase."""

    def __init__(self, message: str, *, posture: SecretStorePosture) -> None:
        super().__init__(message)
        self.posture = posture


class RawKeyringBackend(Protocol):
    """Minimal raw OS keyring interface consumed by the UTF-16 chunker."""

    def get_password(self, service_name: str, username: str) -> str | None: ...

    def set_password(self, service_name: str, username: str, password: str) -> None: ...

    def delete_password(self, service_name: str, username: str) -> None: ...


class SecretBackend(Protocol):
    """Uniform backend interface implemented by OS keyring, file vaults, and memory."""

    kind: SecretBackendKind
    store_label: str

    def get(self, service: str, key: str) -> str | None: ...

    def set(self, service: str, key: str, value: str) -> None: ...

    def delete(self, service: str, key: str) -> bool: ...

    def keys(self, service: str) -> list[str]: ...
