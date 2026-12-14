"""Relay's own secrets: chunked OS keyring, encrypted vault, or owner-only file (RL28).

Each entry is one JSON document under a home-scoped service name
(``ai.iowarp.clio-relay`` for the default home, ``ai.iowarp.clio-relay.home-<12hex>``
for any isolated relay home). Large payloads such as multi-resource-server Globus
token bundles are split into deterministic UTF-16LE chunks so Windows Credential
Manager's 2,560-byte blob cap is never exceeded.

Relay uses an allowlisted OS keyring backend when available (Windows Credential
Manager, macOS Keychain, unlocked Freedesktop Secret Service, KWallet). ``fail``,
``null``, ``keyrings.alt`` and unallowlisted chainer backends are rejected. On
headless hosts without an allowlisted OS store, relay uses its encrypted file
vault (when configured/unlocked) or its owner-only ``credentials.json`` (mode
0600 on POSIX, protected NTFS DACL on Windows), unless ``CLIO_RELAY_SECRET_POLICY``
forbids fallback (``os_required`` fails closed).

Legacy entries under ``SERVICE = "clio-relay"`` (OS keyring for the default home
only, and ``<config_dir>/credentials.json``) are transparently migrated on first
read with byte-for-byte verification and a non-secret ``migration_receipt.json``.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import threading
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.secrets import (
    BASE_SERVICE,
    LEGACY_SERVICE,
    CredentialLocationInfo,
    EncryptedFileBackend,
    HomeScope,
    MemorySecretBackend,
    OsKeyringBackend,
    OwnerFileBackend,
    PolicyBlockedBackend,
    SecretBackend,
    SecretStorageMode,
    SecretStoragePolicy,
    SecretStoreBlockedError,
    SecretStorePosture,
    SecretVaultLockedError,
    chunking,
    inspect_os_keyring,
    persist_home_scope,
    resolve_backend,
    resolve_home_scope,
    secret_keys,
    secret_write_key,
)
from clio_relay.secrets.backends import resolve_policy
from clio_relay.secrets.encrypted_vault import read_no_follow, write_atomic

logger = logging.getLogger(__name__)

SERVICE = LEGACY_SERVICE
FILE_NAME = "credentials.json"
MIGRATION_RECEIPT_FILE = "migration_receipt.json"

type StoreKind = Literal["keyring", "file", "memory", "policy_blocked"]

_shared_memory = MemorySecretBackend()


def keyring_usable(service: str = BASE_SERVICE) -> str | None:
    """Return why the OS keyring cannot hold relay's entries, or ``None`` when it can.

    It reads one entry that does not exist, so it writes nothing.
    """
    _, _, reason = inspect_os_keyring(service)
    return reason


def _record_migration_receipt(
    config_dir: Path,
    *,
    source: str,
    target_backend: str,
    target_service: str,
    count: int = 1,
) -> None:
    """Append a non-secret migration audit record under ``config_dir``."""
    receipt_path = config_dir / MIGRATION_RECEIPT_FILE
    existing: dict[str, Any] = {}
    with contextlib.suppress(OSError, UnicodeDecodeError, ValueError):
        raw = read_no_follow(receipt_path).decode("utf-8")
        if raw.strip():
            loaded: object = json.loads(raw)
            if isinstance(loaded, dict):
                existing = dict(loaded)  # pyright: ignore[reportUnknownArgumentType]
    events_raw = existing.get("events")
    events: list[dict[str, Any]] = list(events_raw) if isinstance(events_raw, list) else []  # pyright: ignore[reportUnknownArgumentType]
    events.append(
        {
            "migrated_at": datetime.now(UTC).isoformat(),
            "source": source,
            "target_backend": target_backend,
            "target_service": target_service,
            "entries_migrated": count,
        }
    )
    payload = {
        "schema_version": 1,
        "total_migrated": int(existing.get("total_migrated", 0)) + count,
        "events": events[-50:],
    }
    with contextlib.suppress(OSError):
        write_atomic(receipt_path, json.dumps(payload, sort_keys=True, indent=2).encode("utf-8"))


def _kind_for_posture(posture: SecretStorePosture) -> StoreKind:
    if posture.active_backend == "os_keyring":
        return "keyring"
    if posture.active_backend == "memory":
        return "memory"
    if posture.active_backend == "policy_blocked":
        return "policy_blocked"
    return "file"


class TokenStore:
    """JSON entries in the chunked OS keyring, encrypted vault, or owner-only file.

    Nothing stored here is ever logged.

    ``backend`` is ``keyring``, ``file``, ``encrypted_file``, or ``memory``.
    ``None`` reads ``CLIO_RELAY_KEYRING`` and, when unset, uses an allowlisted OS
    keyring backend or falls back according to ``CLIO_RELAY_SECRET_POLICY``.
    """

    def __init__(
        self,
        backend: str | None = None,
        *,
        service: str | None = None,
        config_dir: Path | str | None = None,
        policy: SecretStoragePolicy | SecretStorageMode | str | None = None,
        passphrase: str | None = None,
    ) -> None:
        self._config_dir = None if config_dir is None else Path(config_dir)
        self.home_scope: HomeScope = resolve_home_scope(self._config_dir)
        self.service: str = service if service is not None else self.home_scope.service
        self._choice = (backend or os.environ.get("CLIO_RELAY_KEYRING") or "auto").lower()
        self._policy: SecretStorageMode | str | None = (
            policy.mode if isinstance(policy, SecretStoragePolicy) else policy
        )
        self._passphrase = passphrase
        self._resolved: tuple[SecretStorePosture, SecretBackend] | None = None
        self._lock = threading.Lock()
        self.fallback_reason: str | None = None

    @property
    def config_dir(self) -> Path:
        """Relay's configuration directory for this store."""
        return self.home_scope.config_dir

    @property
    def path(self) -> Path:
        """Where the file store lives (encrypted vault or owner-only JSON)."""
        if self._resolved is not None and isinstance(self._resolved[1], EncryptedFileBackend):
            return self._resolved[1].path
        return self.home_scope.config_dir / FILE_NAME

    def _resolve(self) -> tuple[SecretStorePosture, SecretBackend]:
        with self._lock:
            if self._resolved is None:
                self._resolved = self._choose()
            return self._resolved

    def _choose(self) -> tuple[SecretStorePosture, SecretBackend]:
        scope = self.home_scope
        if self.service != scope.service:
            scope = HomeScope(
                config_dir=scope.config_dir,
                home_scope=scope.home_scope,
                service=self.service,
                is_default=scope.is_default,
            )
        if self._choice == "memory":
            policy_mode, policy_locked, invalid = resolve_policy(self._policy)
            if invalid is not None or policy_mode == "os_required":
                resolved = resolve_backend(
                    scope,
                    requested="memory",
                    policy=self._policy,
                    passphrase=self._passphrase,
                )
                self.fallback_reason = resolved.fallback_reason
                return resolved.posture, resolved.backend
            posture = SecretStorePosture(
                active_backend="memory",
                store_label="Memory Only",
                locked=False,
                policy_mode=policy_mode,
                policy_locked=policy_locked,
                host_reason="",
                home_scope=scope.home_scope,
            )
            return posture, _shared_memory

        resolved = resolve_backend(
            scope,
            requested=self._choice,
            policy=self._policy,
            passphrase=self._passphrase,
        )
        backend: SecretBackend = (
            _shared_memory if resolved.posture.active_backend == "memory" else resolved.backend
        )
        if resolved.fallback_reason:
            self.fallback_reason = resolved.fallback_reason
        if (
            resolved.posture.active_backend in ("owner_file", "encrypted_file")
            and resolved.fallback_reason
        ):
            logger.info(
                "clio-relay: %s; keeping sign-ins in %s",
                resolved.fallback_reason,
                resolved.file_path or self.path,
            )
        return resolved.posture, backend

    def posture(self) -> SecretStorePosture:
        """Return the resolved storage posture (live lock state included)."""
        posture, backend = self._resolve()
        if isinstance(backend, EncryptedFileBackend):
            return posture.model_copy(update={"locked": backend.locked})
        return posture

    def credential_location(self, *, scope: str = "", detail: str = "") -> CredentialLocationInfo:
        """Return the ``CredentialLocationInfo`` contract payload for MCP/CLI status."""
        current = self.posture()
        return CredentialLocationInfo(
            backend=current.active_backend,
            store_label=current.store_label,
            scope=scope or current.home_scope,
            locked=current.locked,
            policy_locked=current.policy_locked,
            detail=detail or current.host_reason,
        )

    @property
    def kind(self) -> StoreKind:
        """``keyring``, ``file``, ``memory``, or ``policy_blocked``."""
        return _kind_for_posture(self.posture())

    @property
    def source(self) -> Literal["keyring", "file"]:
        """The token source a status reports for relay's own sign-ins."""
        return "file" if self.kind == "file" else "keyring"

    def location(self) -> dict[str, Any]:
        """Where relay keeps credentials, for ``describe``. No entry is read."""
        current = self.posture()
        kind = _kind_for_posture(current)
        return {
            "stored_in": kind,
            "path": str(self.path) if kind == "file" else None,
            "why": (current.host_reason or self.fallback_reason)
            if kind in ("file", "policy_blocked")
            else None,
            "service": self.service,
            "home_scope": self.home_scope.home_scope,
            "credential_location": self.credential_location().model_dump(mode="json"),
        }

    @property
    def values(self) -> dict[str, str]:
        """This process's memory entries, for tests. Empty unless ``kind`` is ``memory``."""
        posture, backend = self._resolve()
        if posture.active_backend == "memory" and isinstance(backend, MemorySecretBackend):
            return backend.namespace(self.service)
        return {}

    def unlock(self, passphrase: str) -> None:
        """Unlock an encrypted file vault in memory with ``passphrase``."""
        _, backend = self._resolve()
        if isinstance(backend, EncryptedFileBackend):
            try:
                backend.unlock(passphrase)
            except (SecretVaultLockedError, ValueError) as exc:
                raise Refusal(
                    RefusalReason.ADAPTER_UNAVAILABLE,
                    str(exc),
                    code="secret_vault_locked",
                ) from exc

    def _translate_error(self, exc: Exception) -> Refusal:
        if isinstance(exc, Refusal):
            return exc
        if isinstance(exc, SecretStoreBlockedError):
            return Refusal(
                RefusalReason.ADAPTER_UNAVAILABLE,
                str(exc),
                code=exc.reason,
                policy_mode=exc.posture.policy_mode,
            )
        if isinstance(exc, SecretVaultLockedError):
            return Refusal(
                RefusalReason.ADAPTER_UNAVAILABLE,
                str(exc),
                code="secret_vault_locked",
            )
        return Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"Sign-in store error: {exc}",
            path=str(self.path) if self.kind == "file" else None,
        )

    def _read_raw(self, name: str, *, legacy_names: Sequence[str] = ()) -> str | None:
        posture, backend = self._resolve()
        if isinstance(backend, PolicyBlockedBackend):
            try:
                backend.get(self.service, name)
            except SecretStoreBlockedError as exc:
                raise self._translate_error(exc) from exc
        try:
            text = backend.get(self.service, name)
        except SecretStoreBlockedError as exc:
            raise self._translate_error(exc) from exc
        except SecretVaultLockedError as exc:
            raise self._translate_error(exc) from exc
        except Exception as exc:
            refusal = self._translate_error(exc)
            logger.warning("clio-relay: could not read a sign-in: %s", refusal.message)
            return None
        if text:
            return text
        if posture.active_backend in ("os_keyring", "encrypted_file", "owner_file"):
            return self._migrate_legacy(name, legacy_names, posture, backend)
        return None

    def _migrate_legacy(
        self,
        target_name: str,
        legacy_names: Sequence[str],
        posture: SecretStorePosture,
        backend: SecretBackend,
    ) -> str | None:
        """Transparently migrate a legacy ``clio-relay`` entry on first read.

        Non-default relay homes never touch the global OS keyring ``clio-relay``
        service so isolated test homes cannot clobber the user's real sign-ins.
        """
        candidates: list[str] = []
        for candidate in (target_name, *legacy_names):
            if candidate and candidate not in candidates:
                candidates.append(candidate)

        # 1. Default home + OS keyring: migrate legacy SERVICE = "clio-relay" OS keyring entries.
        if (
            self.home_scope.is_default
            and self.service != LEGACY_SERVICE
            and isinstance(backend, OsKeyringBackend)
        ):
            for candidate in candidates:
                raw: str | None = None
                with contextlib.suppress(Exception):
                    raw = chunking.read_entry(backend.raw, LEGACY_SERVICE, candidate)
                if raw is None:
                    continue
                if self._write_and_verify(backend, target_name, raw):
                    with contextlib.suppress(Exception):
                        chunking.delete_entry(backend.raw, LEGACY_SERVICE, candidate)
                    _record_migration_receipt(
                        self.home_scope.config_dir,
                        source=f"keyring:{LEGACY_SERVICE}",
                        target_backend=posture.active_backend,
                        target_service=self.service,
                    )
                    return raw

        # 2. Config-dir credentials.json: migrate legacy "clio-relay" bucket (or
        #    self.service when promoting from owner_file into os_keyring/encrypted_file).
        legacy_file = self.home_scope.config_dir / FILE_NAME
        if not legacy_file.exists():
            return None
        owner_file = OwnerFileBackend(legacy_file)
        services_to_check: list[str] = [LEGACY_SERVICE]
        if posture.active_backend != "owner_file" and self.service != LEGACY_SERVICE:
            services_to_check.append(self.service)
        for src_service in services_to_check:
            for candidate in candidates:
                if (
                    posture.active_backend == "owner_file"
                    and src_service == self.service
                    and candidate == target_name
                ):
                    continue
                raw = None
                with contextlib.suppress(Exception):
                    raw = owner_file.get(src_service, candidate)
                if raw is None:
                    continue
                if self._write_and_verify(backend, target_name, raw):
                    with contextlib.suppress(Exception):
                        owner_file.delete(src_service, candidate)
                        if not owner_file.has_entries():
                            legacy_file.unlink(missing_ok=True)
                    _record_migration_receipt(
                        self.home_scope.config_dir,
                        source=f"file:{FILE_NAME}:{src_service}",
                        target_backend=posture.active_backend,
                        target_service=self.service,
                    )
                    return raw
        return None

    def _write_and_verify(self, backend: SecretBackend, key: str, value: str) -> bool:
        try:
            persist_home_scope(self.home_scope)
            backend.set(self.service, key, value)
            verified = backend.get(self.service, key)
            return verified == value
        except Exception as exc:
            logger.warning("clio-relay: legacy secret migration write failed: %s", exc)
            return False

    def get(self, name: str, *, legacy_names: Sequence[str] = ()) -> dict[str, Any] | None:
        """Return an entry, or ``None``.

        Policy-blocked and locked-vault states fail closed with ``Refusal``.
        Other unreadable stores log a warning and read as empty.
        """
        text = self._read_raw(name, legacy_names=legacy_names)
        if not text:
            return None
        try:
            value: object = json.loads(text)
        except ValueError:
            return None
        if isinstance(value, dict):
            return value  # pyright: ignore[reportUnknownVariableType]
        return None

    def get_scoped(
        self,
        keys: Sequence[str],
        *,
        legacy_names: Sequence[str] = (),
    ) -> tuple[str | None, dict[str, Any] | None]:
        """Resolve the highest-priority key in ``keys`` and return ``(matched_key, entry)``.

        Legacy migration runs on the final (shared) key only, so an existing shared
        sign-in continues working while explicit site/profile overrides take precedence.
        """
        last_idx = len(keys) - 1
        for idx, key in enumerate(keys):
            entry = self.get(key, legacy_names=legacy_names if idx == last_idx else ())
            if entry is not None:
                return key, entry
        return None, None

    def get_text(self, name: str, *, legacy_names: Sequence[str] = ()) -> str | None:
        """Return a raw string entry, or ``None``."""
        return self._read_raw(name, legacy_names=legacy_names)

    def set_text(self, name: str, value: str) -> None:
        """Write a raw string entry. Refuses with ``adapter_unavailable`` on failure."""
        posture, backend = self._resolve()
        try:
            if posture.active_backend != "memory":
                persist_home_scope(self.home_scope)
            backend.set(self.service, name, value)
        except Exception as exc:
            raise self._translate_error(exc) from exc

    def set(self, name: str, value: dict[str, Any]) -> None:
        """Write a JSON entry. Refuses with ``adapter_unavailable`` when blocked or unavailable."""
        self.set_text(name, json.dumps(value, sort_keys=True, default=str))

    def delete(self, name: str) -> None:
        """Remove an entry. A missing one is fine; policy-blocked stores refuse."""
        _, backend = self._resolve()
        try:
            backend.delete(self.service, name)
        except Exception as exc:
            raise self._translate_error(exc) from exc

    def secret(
        self,
        name: str,
        *,
        site_id: str | None = None,
        profile: str | None = None,
    ) -> str | None:
        """Return a secret typed on relay's page (site -> profile -> shared -> legacy)."""
        _, entry = self.get_scoped(
            secret_keys(name, site_id=site_id, profile=profile),
            legacy_names=(f"secret:{name}",),
        )
        value = None if entry is None else entry.get("value")
        return value if isinstance(value, str) else None

    def set_secret(
        self,
        name: str,
        value: str,
        *,
        site_id: str | None = None,
        profile: str | None = None,
    ) -> None:
        """Keep a secret typed on relay's page under the resolved scope."""
        key = secret_write_key(name, site_id=site_id, profile=profile)
        self.set(key, {"value": value})

    def delete_secret(
        self,
        name: str,
        *,
        site_id: str | None = None,
        profile: str | None = None,
    ) -> None:
        """Forget a secret at the resolved scope."""
        key = secret_write_key(name, site_id=site_id, profile=profile)
        self.delete(key)
        if not site_id and not profile:
            self.delete(f"secret:{name}")

    def purge_namespace(self, keys: Sequence[str] = ()) -> int:
        """Delete ``keys`` (or all known entries for file/memory backends) in this service."""
        _, backend = self._resolve()
        removed = 0
        targets = list(keys)
        if not targets and isinstance(backend, (OwnerFileBackend, EncryptedFileBackend)):
            targets = backend.keys(self.service)
        elif not targets and isinstance(backend, MemorySecretBackend):
            targets = list(backend.namespace(self.service).keys())
        for key in targets:
            with contextlib.suppress(Exception):
                backend.delete(self.service, key)
                removed += 1
        return removed
