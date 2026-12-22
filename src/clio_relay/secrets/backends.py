"""OS keyring allowlist, headless file vaults, and deterministic policy selection.

Selection follows ``CLIO_RELAY_SECRET_POLICY`` with zero heuristics:
- ``os_preferred`` (default): allowlisted OS store -> ``owner_file`` (or ``encrypted_file``)
- ``encrypted_or_os``: allowlisted OS store -> ``encrypted_file`` (forbids ``owner_file``)
- ``os_required``: allowlisted OS store ONLY; fails closed with ``policy_blocked``
"""

from __future__ import annotations

import importlib
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, cast

from filelock import FileLock

from clio_relay.secrets import chunking
from clio_relay.secrets.encrypted_vault import (
    ENCRYPTED_VAULT_NAME,
    EncryptedFileBackend,
    read_no_follow,
    tighten_permissions,
    write_atomic,
)
from clio_relay.secrets.protocol import (
    RawKeyringBackend,
    SecretBackend,
    SecretBackendKind,
    SecretStorageMode,
    SecretStoreBlockedError,
    SecretStorePosture,
)
from clio_relay.secrets.scoping import HomeScope

POLICY_ENV: Final[str] = "CLIO_RELAY_SECRET_POLICY"
STORE_ENV: Final[str] = "CLIO_RELAY_SECRET_STORE"
LEGACY_KEYRING_ENV: Final[str] = "CLIO_RELAY_KEYRING"
OWNER_FILE_NAME: Final[str] = "credentials.json"
_PROBE_KEY: Final[str] = "__clio_relay_probe__"

# Allowlisted native OS keyring classes (exact module + class name -> UI store label).
ALLOWLISTED_OS_KEYRINGS: Final[dict[tuple[str, str], str]] = {
    ("keyring.backends.Windows", "WinVaultKeyring"): "Windows Credential Manager",
    ("keyring.backends.macOS", "Keyring"): "macOS Keychain",
    ("keyring.backends.SecretService", "Keyring"): "Linux Secret Service",
    ("keyring.backends.kwallet", "DBusKeyring"): "Linux KWallet",
}

_REJECTED_KEYRING_CLASSES: Final[frozenset[tuple[str, str]]] = frozenset(
    {
        ("keyring.backends.fail", "Keyring"),
        ("keyring.backends.null", "Keyring"),
    }
)

_VALID_POLICIES: Final[frozenset[str]] = frozenset(
    {"os_preferred", "encrypted_or_os", "os_required"}
)


def _class_id(obj: object) -> tuple[str, str]:
    cls = type(obj)
    return (cls.__module__, cls.__name__)


def _unwrap_chainer(backend: Any) -> tuple[Any | None, str | None]:
    """Resolve a ``ChainerBackend`` to its highest-priority allowlisted child, or reject."""
    mod, name = _class_id(backend)
    if (mod, name) != ("keyring.backends.chainer", "ChainerBackend"):
        return backend, None
    children = getattr(backend, "backends", None)
    if not children:
        return None, "chainer keyring has no active child backend"
    active = children[0]
    child_id = _class_id(active)
    if child_id in ALLOWLISTED_OS_KEYRINGS:
        return active, None
    return (
        None,
        f"chainer keyring active child {child_id[0]}.{child_id[1]} is not an allowlisted OS store",
    )


def _check_secret_service_headless(backend: Any) -> tuple[bool, str | None]:
    """Verify Linux Secret Service is reachable and unlocked without hanging on a GUI prompt."""
    has_display = bool(os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY"))
    try:
        collection = backend.get_preferred_collection()
    except Exception as exc:  # noqa: BLE001 - DBus / secretstorage errors vary by distro
        return False, f"Linux Secret Service is unavailable ({type(exc).__name__}: {exc})"
    try:
        is_locked = bool(collection.is_locked())
    except Exception as exc:  # noqa: BLE001
        return False, f"Linux Secret Service collection check failed ({type(exc).__name__})"
    if is_locked and not has_display:
        return (
            False,
            "Linux Secret Service collection is locked on a headless session "
            "(no DISPLAY/WAYLAND_DISPLAY)",
        )
    return True, None


def inspect_os_keyring(
    service: str, *, keyring_module: Any | None = None
) -> tuple[Any | None, str | None, str | None]:
    """Check whether the active ``keyring`` backend is an allowlisted, usable OS store.

    Returns ``(backend, store_label, reason_if_unusable)``.
    """
    try:
        kr = keyring_module if keyring_module is not None else importlib.import_module("keyring")
        raw = kr.get_keyring()
    except Exception as exc:  # noqa: BLE001
        return None, None, f"no usable backend ({type(exc).__name__}: {exc})"

    candidate, chainer_err = _unwrap_chainer(raw)
    if candidate is None:
        return None, None, f"no usable backend ({chainer_err})"

    mod, name = _class_id(candidate)
    if mod.startswith("keyrings.alt"):
        return None, None, f"no usable backend (rejected non-OS backend {mod}.{name})"
    if (mod, name) in _REJECTED_KEYRING_CLASSES:
        return None, None, f"no usable backend (rejected {mod}.{name})"
    label = ALLOWLISTED_OS_KEYRINGS.get((mod, name))
    if label is None:
        return None, None, f"no usable backend (backend {mod}.{name} is not allowlisted)"

    if (mod, name) == ("keyring.backends.SecretService", "Keyring"):
        ok, err = _check_secret_service_headless(candidate)
        if not ok:
            return None, None, f"no usable backend ({err})"

    try:
        candidate.get_password(service, _PROBE_KEY)
    except Exception as exc:  # noqa: BLE001
        return None, None, f"no usable backend ({type(exc).__name__}: {exc})"
    return candidate, label, None


def _is_winvault_backend(backend: Any) -> bool:
    """Return True when ``backend`` is keyring's Windows Credential Manager backend."""
    return _class_id(backend) == ("keyring.backends.Windows", "WinVaultKeyring")


class _WinVaultCompoundRaw:
    """Ensure every Windows Credential Manager entry uses ``<key>@<service>`` naming.

    Legacy bare ``<service>`` entries are transparently migrated to ``<key>@<service>``
    with read-back verification before the bare target is deleted, so existing sign-ins
    continue working without re-login and no two keys collide on the bare service target.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    def _compound_target(self, service: str, username: str) -> str:
        return f"{username}@{service}"

    def _migrate_bare_target(self, service: str, expected_key: str) -> str | None:
        bare = self._raw._read_credential(service)
        if not bare:
            return None
        username = str(bare.get("UserName") or "")
        if username != expected_key:
            return None
        value = str(bare.value)
        compound = self._compound_target(service, username)
        self._raw._set_password(compound, username, value)
        verify = self._raw._read_credential(compound)
        if not verify or str(verify.value) != value:
            raise RuntimeError(
                f"WinVault compound migration verification failed for key {username!r}"
            )
        self._raw._delete_password(service)
        return value

    def get_password(self, service: str, username: str) -> str | None:
        compound = self._compound_target(service, username)
        found = self._raw._read_credential(compound)
        if found:
            return str(found.value)
        return self._migrate_bare_target(service, username)

    def set_password(self, service: str, username: str, password: str) -> None:
        compound = self._compound_target(service, username)
        self._raw._set_password(compound, username, password)
        # Clean up any legacy bare target belonging to this exact username.
        bare = self._raw._read_credential(service)
        if bare and str(bare.get("UserName") or "") == username:
            self._raw._delete_password(service)

    def delete_password(self, service: str, username: str) -> None:
        deleted = False
        compound = self._compound_target(service, username)
        if self._raw._read_credential(compound):
            self._raw._delete_password(compound)
            deleted = True
        bare = self._raw._read_credential(service)
        if bare and str(bare.get("UserName") or "") == username:
            self._raw._delete_password(service)
            deleted = True
        if not deleted:
            self._raw.delete_password(service, username)


class OsKeyringBackend:
    """Allowlisted OS keyring backend using deterministic UTF-16 generation chunking."""

    kind: SecretBackendKind = "os_keyring"

    def __init__(self, raw: RawKeyringBackend, *, store_label: str) -> None:
        if _is_winvault_backend(raw) and all(
            callable(getattr(raw, attr, None))
            for attr in ("_read_credential", "_set_password", "_delete_password")
        ):
            self._raw: RawKeyringBackend = cast(RawKeyringBackend, _WinVaultCompoundRaw(raw))
        else:
            self._raw = raw
        self.store_label = store_label

    @property
    def raw(self) -> RawKeyringBackend:
        return self._raw

    def get(self, service: str, key: str) -> str | None:
        return chunking.read_entry(self._raw, service, key)

    def set(self, service: str, key: str, value: str) -> None:
        chunking.write_entry(self._raw, service, key, value)

    def delete(self, service: str, key: str) -> bool:
        return chunking.delete_entry(self._raw, service, key)

    def keys(self, service: str) -> list[str]:
        # Native OS keyrings do not expose portable enumeration across platforms.
        return []


class OwnerFileBackend:
    """Owner-only JSON file store with POSIX ``0600``+``O_NOFOLLOW`` and Windows user DACL."""

    kind: SecretBackendKind = "owner_file"
    store_label: str = "Owner-Only File"

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock_path = path.parent / f".{path.name}.lock"

    def _file_lock(self) -> FileLock:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        tighten_permissions(self.path.parent)
        return FileLock(str(self._lock_path))

    def _read_map(self, *, strict: bool) -> dict[str, dict[str, str]]:
        if not self.path.exists():
            return {}
        tighten_permissions(self.path)
        try:
            raw = read_no_follow(self.path).decode("utf-8")
            parsed: object = json.loads(raw)
        except Exception as exc:
            if strict:
                raise ValueError(f"could not read {self.path}: {exc}") from exc
            return {}
        if not isinstance(parsed, dict):
            if strict:
                raise ValueError(f"{self.path} must hold a JSON object")
            return {}
        out: dict[str, dict[str, str]] = {}
        for svc, bucket in cast(dict[object, object], parsed).items():
            if not isinstance(svc, str) or not isinstance(bucket, dict):
                if strict:
                    raise ValueError(f"{self.path} has a malformed service bucket")
                return {}
            out[svc] = {
                k: v
                for k, v in cast(dict[object, object], bucket).items()
                if isinstance(k, str) and isinstance(v, str)
            }
        return out

    def _write_map(self, data: dict[str, dict[str, str]]) -> None:
        encoded = json.dumps(data, indent=2, sort_keys=True).encode("utf-8")
        write_atomic(self.path, encoded)

    def get(self, service: str, key: str) -> str | None:
        if not self.path.exists():
            return None
        with self._file_lock():
            return self._read_map(strict=False).get(service, {}).get(key)

    def set(self, service: str, key: str, value: str) -> None:
        with self._file_lock():
            data = self._read_map(strict=True)
            data.setdefault(service, {})[key] = value
            self._write_map(data)

    def delete(self, service: str, key: str) -> bool:
        if not self.path.exists():
            return False
        with self._file_lock():
            data = self._read_map(strict=True)
            bucket = data.get(service)
            if not bucket or key not in bucket:
                return False
            del bucket[key]
            if not bucket:
                data.pop(service, None)
            self._write_map(data)
            return True

    def keys(self, service: str) -> list[str]:
        if not self.path.exists():
            return []
        with self._file_lock():
            return sorted(self._read_map(strict=False).get(service, {}))

    def has_entries(self) -> bool:
        if not self.path.exists():
            return False
        with self._file_lock():
            return bool(self._read_map(strict=False))


class MemorySecretBackend:
    """Process-local in-memory secret backend (used in tests and ephemeral sessions)."""

    kind: SecretBackendKind = "memory"
    store_label: str = "Memory Only"

    def __init__(self) -> None:
        self._data: dict[str, dict[str, str]] = {}

    @property
    def _values(self) -> dict[str, dict[str, str]]:
        """Process-wide backing dict, cleared by test fixtures between tests."""
        return self._data

    def namespace(self, service: str) -> dict[str, str]:
        """Return the mutable dict for ``service``."""
        return self._data.setdefault(service, {})

    def get(self, service: str, key: str) -> str | None:
        return self._data.get(service, {}).get(key)

    def set(self, service: str, key: str, value: str) -> None:
        self._data.setdefault(service, {})[key] = value

    def delete(self, service: str, key: str) -> bool:
        bucket = self._data.get(service)
        if not bucket or key not in bucket:
            return False
        del bucket[key]
        if not bucket:
            self._data.pop(service, None)
        return True

    def keys(self, service: str) -> list[str]:
        return sorted(self._data.get(service, {}))


class PolicyBlockedBackend:
    """Fail-closed backend raised when policy forbids every backend available on this host."""

    kind: SecretBackendKind = "policy_blocked"
    store_label: str = "Blocked by Policy"

    def __init__(self, posture: SecretStorePosture, reason: str) -> None:
        self.posture = posture
        self.reason = reason

    def _raise(self) -> SecretStoreBlockedError:
        return SecretStoreBlockedError(
            f"secret storage is blocked by policy ({self.posture.policy_mode}): {self.reason}",
            posture=self.posture,
        )

    def get(self, service: str, key: str) -> str | None:
        raise self._raise()

    def set(self, service: str, key: str, value: str) -> None:
        raise self._raise()

    def delete(self, service: str, key: str) -> bool:
        raise self._raise()

    def keys(self, service: str) -> list[str]:
        return []


def resolve_policy(
    policy: SecretStorageMode | str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> tuple[SecretStorageMode, bool, str | None]:
    """Return ``(mode, policy_locked, invalid_reason)`` from explicit arg or env."""
    values = os.environ if env is None else env
    raw = policy if policy is not None else values.get(POLICY_ENV)
    if raw is None or not str(raw).strip():
        return "os_preferred", False, None
    normalized = str(raw).strip().lower()
    if normalized not in _VALID_POLICIES:
        return (
            "os_required",
            True,
            f"unknown {POLICY_ENV} value {raw!r}; "
            "expected os_preferred, encrypted_or_os, or os_required",
        )
    mode = cast(SecretStorageMode, normalized)
    return mode, mode != "os_preferred", None


@dataclass(frozen=True)
class ResolvedSecretBackend:
    """Resolved backend instance alongside its posture and diagnostic metadata."""

    backend: SecretBackend
    posture: SecretStorePosture
    file_path: Path | None
    fallback_reason: str | None


def _requested_backend(explicit: str | None, *, env: Mapping[str, str]) -> str:
    if explicit is not None and explicit.strip():
        return explicit.strip().lower()
    for name in (STORE_ENV, LEGACY_KEYRING_ENV):
        val = env.get(name)
        if val and val.strip():
            return val.strip().lower()
    return "auto"


def resolve_backend(
    scope: HomeScope,
    *,
    requested: str | None = None,
    policy: SecretStorageMode | str | None = None,
    passphrase: str | bytes | None = None,
    env: Mapping[str, str] | None = None,
    keyring_module: Any | None = None,
) -> ResolvedSecretBackend:
    """Deterministically select a secret backend subject to ``CLIO_RELAY_SECRET_POLICY``."""
    values = os.environ if env is None else env
    mode, policy_locked, invalid_policy = resolve_policy(policy, env=values)
    choice = _requested_backend(requested, env=values)

    owner_path = scope.config_dir / OWNER_FILE_NAME
    encrypted_path = scope.config_dir / ENCRYPTED_VAULT_NAME

    if invalid_policy is not None:
        posture = SecretStorePosture(
            active_backend="policy_blocked",
            store_label="Blocked by Policy",
            locked=False,
            policy_mode="os_required",
            policy_locked=True,
            host_reason=invalid_policy,
            home_scope=scope.home_scope,
        )
        return ResolvedSecretBackend(
            backend=PolicyBlockedBackend(posture, invalid_policy),
            posture=posture,
            file_path=None,
            fallback_reason=invalid_policy,
        )

    if choice == "memory":
        if mode == "os_required":
            reason = "policy os_required forbids in-memory credential storage"
            posture = SecretStorePosture(
                active_backend="policy_blocked",
                store_label="Blocked by Policy",
                policy_mode=mode,
                policy_locked=True,
                host_reason=reason,
                home_scope=scope.home_scope,
            )
            return ResolvedSecretBackend(
                backend=PolicyBlockedBackend(posture, reason),
                posture=posture,
                file_path=None,
                fallback_reason=reason,
            )
        mem = MemorySecretBackend()
        return ResolvedSecretBackend(
            backend=mem,
            posture=SecretStorePosture(
                active_backend="memory",
                store_label=mem.store_label,
                policy_mode=mode,
                policy_locked=policy_locked,
                home_scope=scope.home_scope,
            ),
            file_path=None,
            fallback_reason=None,
        )

    if choice in ("file", "owner_file"):
        if mode in ("os_required", "encrypted_or_os"):
            reason = f"policy {mode} forbids unencrypted owner-only file fallback"
            posture = SecretStorePosture(
                active_backend="policy_blocked",
                store_label="Blocked by Policy",
                policy_mode=mode,
                policy_locked=True,
                host_reason=reason,
                home_scope=scope.home_scope,
            )
            return ResolvedSecretBackend(
                backend=PolicyBlockedBackend(posture, reason),
                posture=posture,
                file_path=owner_path,
                fallback_reason=reason,
            )
        owner = OwnerFileBackend(owner_path)
        return ResolvedSecretBackend(
            backend=owner,
            posture=SecretStorePosture(
                active_backend="owner_file",
                store_label=owner.store_label,
                policy_mode=mode,
                policy_locked=policy_locked,
                home_scope=scope.home_scope,
            ),
            file_path=owner_path,
            fallback_reason=None,
        )

    if choice == "encrypted_file":
        if mode == "os_required":
            reason = "policy os_required forbids file-backed vaults"
            posture = SecretStorePosture(
                active_backend="policy_blocked",
                store_label="Blocked by Policy",
                policy_mode=mode,
                policy_locked=True,
                host_reason=reason,
                home_scope=scope.home_scope,
            )
            return ResolvedSecretBackend(
                backend=PolicyBlockedBackend(posture, reason),
                posture=posture,
                file_path=encrypted_path,
                fallback_reason=reason,
            )
        enc = EncryptedFileBackend(encrypted_path, passphrase=passphrase)
        return ResolvedSecretBackend(
            backend=enc,
            posture=SecretStorePosture(
                active_backend="encrypted_file",
                store_label=enc.store_label,
                locked=enc.locked,
                policy_mode=mode,
                policy_locked=policy_locked,
                home_scope=scope.home_scope,
            ),
            file_path=encrypted_path,
            fallback_reason=None,
        )

    # Probe OS keyring for "auto", "keyring", or "os_keyring".
    raw_kr, label, kr_reason = (
        inspect_os_keyring(scope.service)
        if keyring_module is None
        else inspect_os_keyring(scope.service, keyring_module=keyring_module)
    )
    if raw_kr is not None and label is not None:
        os_backend = OsKeyringBackend(raw_kr, store_label=label)
        return ResolvedSecretBackend(
            backend=os_backend,
            posture=SecretStorePosture(
                active_backend="os_keyring",
                store_label=label,
                policy_mode=mode,
                policy_locked=policy_locked,
                home_scope=scope.home_scope,
            ),
            file_path=None,
            fallback_reason=None,
        )

    why = kr_reason or "no usable OS credential store on this host"

    if choice in ("keyring", "os_keyring") and mode != "os_required":
        # Caller explicitly demanded keyring without policy lock: expose an unavailable
        # keyring posture (TokenStore converts writes into Refusal(ADAPTER_UNAVAILABLE)).
        posture = SecretStorePosture(
            active_backend="os_keyring",
            store_label="OS Credential Store (Unavailable)",
            policy_mode=mode,
            policy_locked=policy_locked,
            host_reason=why,
            home_scope=scope.home_scope,
        )
        return ResolvedSecretBackend(
            backend=_UnavailableKeyringBackend(why),
            posture=posture,
            file_path=None,
            fallback_reason=why,
        )

    if mode == "os_required":
        posture = SecretStorePosture(
            active_backend="policy_blocked",
            store_label="Blocked by Policy",
            policy_mode=mode,
            policy_locked=True,
            host_reason=why,
            home_scope=scope.home_scope,
        )
        return ResolvedSecretBackend(
            backend=PolicyBlockedBackend(posture, why),
            posture=posture,
            file_path=None,
            fallback_reason=why,
        )

    if mode == "encrypted_or_os" or (choice == "auto" and encrypted_path.exists()):
        enc = EncryptedFileBackend(encrypted_path, passphrase=passphrase)
        return ResolvedSecretBackend(
            backend=enc,
            posture=SecretStorePosture(
                active_backend="encrypted_file",
                store_label=enc.store_label,
                locked=enc.locked,
                policy_mode=mode,
                policy_locked=policy_locked,
                host_reason=why,
                home_scope=scope.home_scope,
            ),
            file_path=encrypted_path,
            fallback_reason=why,
        )

    owner = OwnerFileBackend(owner_path)
    return ResolvedSecretBackend(
        backend=owner,
        posture=SecretStorePosture(
            active_backend="owner_file",
            store_label=owner.store_label,
            policy_mode=mode,
            policy_locked=policy_locked,
            host_reason=why,
            home_scope=scope.home_scope,
        ),
        file_path=owner_path,
        fallback_reason=why,
    )


class _UnavailableKeyringBackend:
    """Placeholder when the caller explicitly requested ``keyring`` on a host without one."""

    kind: SecretBackendKind = "os_keyring"
    store_label: str = "OS Credential Store (Unavailable)"

    def __init__(self, reason: str) -> None:
        self.reason = reason

    def get(self, service: str, key: str) -> str | None:
        return None

    def set(self, service: str, key: str, value: str) -> None:
        raise RuntimeError(self.reason)

    def delete(self, service: str, key: str) -> bool:
        raise RuntimeError(self.reason)

    def keys(self, service: str) -> list[str]:
        return []
