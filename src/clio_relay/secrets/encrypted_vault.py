"""Authenticated passphrase-encrypted file vault (Scrypt + AES-256-GCM).

Used on headless hosts when the user opts into encrypted storage or when policy
sets ``CLIO_RELAY_SECRET_POLICY=encrypted_or_os``. The derived 256-bit key lives
in process memory only and is never written to disk; every save mints a fresh
96-bit AES-GCM nonce.
"""

from __future__ import annotations

import base64
import json
import os
import secrets
import stat
from pathlib import Path
from typing import Any, Final, cast

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt
from filelock import FileLock

from clio_relay.secrets.protocol import (
    SecretBackendKind,
    SecretStorePosture,
    SecretVaultLockedError,
)
from clio_relay.secrets.windows_acl import restrict_to_current_user

ENCRYPTED_VAULT_NAME: Final[str] = "vault.v2.enc"
VAULT_PASSPHRASE_ENV: Final[str] = "CLIO_RELAY_VAULT_PASSPHRASE"
VAULT_PASSPHRASE_ALT_ENV: Final[str] = "CLIO_VAULT_PASSPHRASE"
VAULT_PASSPHRASE_FD_ENV: Final[str] = "CLIO_RELAY_VAULT_PASSPHRASE_FD"

_AAD: Final[bytes] = b"clio-relay-vault:v2"
_SCRYPT_N: Final[int] = 2**17
_SCRYPT_R: Final[int] = 8
_SCRYPT_P: Final[int] = 1
_KEY_LEN: Final[int] = 32
_SALT_LEN: Final[int] = 16
_NONCE_LEN: Final[int] = 12


def _derive_key(
    passphrase: bytes,
    salt: bytes,
    *,
    n: int = _SCRYPT_N,
    r: int = _SCRYPT_R,
    p: int = _SCRYPT_P,
) -> bytes:
    kdf = Scrypt(salt=salt, length=_KEY_LEN, n=n, r=r, p=p)
    return kdf.derive(passphrase)


def read_no_follow(path: Path) -> bytes:
    """Read ``path`` refusing symlinks on POSIX."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"{path} is not a regular file")
        chunks: list[bytes] = []
        while True:
            block = os.read(fd, 65536)
            if not block:
                break
            chunks.append(block)
        return b"".join(chunks)
    finally:
        os.close(fd)


def tighten_permissions(path: Path) -> None:
    """Apply ``0700``/``0600`` on POSIX or protected user+SYSTEM DACL on Windows."""
    if os.name == "nt":
        restrict_to_current_user(path)
        return
    try:
        current = stat.S_IMODE(path.lstat().st_mode)
    except OSError:
        return
    desired = 0o700 if path.is_dir() else 0o600
    if current != desired:
        path.chmod(desired)


def write_atomic(path: Path, data: bytes) -> None:
    """Atomically write ``data`` to ``path`` refusing symlinks and tightening ACLs."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tighten_permissions(path.parent)
    if path.is_symlink():
        raise OSError(f"refusing to write through symlink {path}")
    tmp = path.parent / f".{path.name}.{os.getpid()}.{secrets.token_hex(6)}.tmp"
    flags = (
        os.O_WRONLY
        | os.O_CREAT
        | os.O_EXCL
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_BINARY", 0)
    )
    fd = os.open(tmp, flags, 0o600)
    try:
        try:
            view = memoryview(data)
            written = 0
            while written < len(view):
                written += os.write(fd, view[written:])
            os.fsync(fd)
        finally:
            os.close(fd)
        tighten_permissions(tmp)
        os.replace(tmp, path)
        tighten_permissions(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def _env_passphrase() -> bytes | None:
    raw = os.environ.get(VAULT_PASSPHRASE_ENV) or os.environ.get(VAULT_PASSPHRASE_ALT_ENV)
    if raw:
        return raw.encode("utf-8")
    fd_raw = os.environ.get(VAULT_PASSPHRASE_FD_ENV, "").strip()
    if fd_raw.isdigit():
        fd = int(fd_raw)
        try:
            data = os.read(fd, 4096).strip()
        except OSError:
            return None
        if data:
            return data
    return None


class EncryptedFileBackend:
    """Scrypt + AES-256-GCM encrypted vault stored at ``<config_dir>/vault.v2.enc``."""

    kind: SecretBackendKind = "encrypted_file"
    store_label: str = "Encrypted Vault"

    def __init__(self, path: Path, *, passphrase: str | bytes | None = None) -> None:
        self.path = path
        self._lock_path = path.parent / f".{path.name}.lock"
        self._passphrase: bytes | None = None
        self._cached_salt: bytes | None = None
        self._cached_key: bytes | None = None
        if passphrase is not None:
            self.unlock(passphrase)
        else:
            from_env = _env_passphrase()
            if from_env is not None:
                self._passphrase = from_env

    @property
    def locked(self) -> bool:
        return self._passphrase is None and self._cached_key is None

    def unlock(self, passphrase: str | bytes) -> None:
        """Unlock this vault in memory; verifies against any existing ciphertext."""
        secret = passphrase.encode("utf-8") if isinstance(passphrase, str) else bytes(passphrase)
        if not secret:
            raise ValueError("vault passphrase must not be empty")
        self._passphrase = secret
        self._cached_salt = None
        self._cached_key = None
        if self.path.exists():
            try:
                self._read_map()
            except Exception:
                self._passphrase = None
                self._cached_salt = None
                self._cached_key = None
                raise

    def lock(self) -> None:
        """Forget in-memory passphrase and derived key."""
        self._passphrase = None
        self._cached_salt = None
        self._cached_key = None

    def _key_for(self, salt: bytes, *, n: int, r: int, p: int) -> bytes:
        if self._cached_key is not None and self._cached_salt == salt:
            return self._cached_key
        if self._passphrase is None:
            raise SecretVaultLockedError(
                f"encrypted vault {self.path} is locked; set {VAULT_PASSPHRASE_ENV} or unlock it",
                posture=SecretStorePosture(
                    active_backend="encrypted_file",
                    store_label=self.store_label,
                    locked=True,
                ),
            )
        key = _derive_key(self._passphrase, salt, n=n, r=r, p=p)
        self._cached_salt = salt
        self._cached_key = key
        return key

    def _file_lock(self) -> FileLock:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        tighten_permissions(self.path.parent)
        return FileLock(str(self._lock_path))

    def _parse_envelope(self, raw: bytes) -> dict[str, dict[str, str]]:
        try:
            doc: object = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"encrypted vault {self.path} is not valid JSON") from exc
        if not isinstance(doc, dict):
            raise ValueError(f"encrypted vault {self.path} has an unsupported envelope")
        env = cast(dict[str, Any], doc)
        if env.get("version") != 2 or env.get("kdf") != "scrypt":
            raise ValueError(f"encrypted vault {self.path} has an unsupported envelope")
        try:
            n = int(env["n"])
            r = int(env["r"])
            p = int(env["p"])
            salt = base64.b64decode(str(env["salt"]), validate=True)
            nonce = base64.b64decode(str(env["nonce"]), validate=True)
            ciphertext = base64.b64decode(str(env["ciphertext"]), validate=True)
        except Exception as exc:
            raise ValueError(f"encrypted vault {self.path} envelope fields are corrupt") from exc
        if len(salt) != _SALT_LEN or len(nonce) != _NONCE_LEN:
            raise ValueError(f"encrypted vault {self.path} has invalid salt or nonce length")
        key = self._key_for(salt, n=n, r=r, p=p)
        try:
            plaintext = AESGCM(key).decrypt(nonce, ciphertext, _AAD)
        except InvalidTag as exc:
            self._cached_key = None
            self._cached_salt = None
            raise ValueError(
                "encrypted vault authentication failed (wrong passphrase or tampered file)"
            ) from exc
        payload: object = json.loads(plaintext.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("encrypted vault payload must be a JSON object")
        out: dict[str, dict[str, str]] = {}
        for svc, bucket in cast(dict[object, object], payload).items():
            if isinstance(svc, str) and isinstance(bucket, dict):
                out[svc] = {
                    k: v
                    for k, v in cast(dict[object, object], bucket).items()
                    if isinstance(k, str) and isinstance(v, str)
                }
        return out

    def _read_map(self) -> dict[str, dict[str, str]]:
        if not self.path.exists():
            if self.locked:
                raise SecretVaultLockedError(
                    f"encrypted vault {self.path} is locked; set {VAULT_PASSPHRASE_ENV}",
                    posture=SecretStorePosture(
                        active_backend="encrypted_file",
                        store_label=self.store_label,
                        locked=True,
                    ),
                )
            return {}
        tighten_permissions(self.path)
        return self._parse_envelope(read_no_follow(self.path))

    def _write_map(self, data: dict[str, dict[str, str]]) -> None:
        salt = (
            self._cached_salt if self._cached_salt is not None else secrets.token_bytes(_SALT_LEN)
        )
        key = self._key_for(salt, n=_SCRYPT_N, r=_SCRYPT_R, p=_SCRYPT_P)
        nonce = secrets.token_bytes(_NONCE_LEN)
        plaintext = json.dumps(data, sort_keys=True).encode("utf-8")
        ciphertext = AESGCM(key).encrypt(nonce, plaintext, _AAD)
        envelope = {
            "version": 2,
            "kdf": "scrypt",
            "n": _SCRYPT_N,
            "r": _SCRYPT_R,
            "p": _SCRYPT_P,
            "salt": base64.b64encode(salt).decode("ascii"),
            "nonce": base64.b64encode(nonce).decode("ascii"),
            "ciphertext": base64.b64encode(ciphertext).decode("ascii"),
        }
        write_atomic(self.path, json.dumps(envelope, indent=2, sort_keys=True).encode("utf-8"))

    def get(self, service: str, key: str) -> str | None:
        if not self.path.exists():
            return None
        with self._file_lock():
            return self._read_map().get(service, {}).get(key)

    def set(self, service: str, key: str, value: str) -> None:
        with self._file_lock():
            data = self._read_map()
            data.setdefault(service, {})[key] = value
            self._write_map(data)

    def delete(self, service: str, key: str) -> bool:
        if not self.path.exists():
            return False
        with self._file_lock():
            data = self._read_map()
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
            return sorted(self._read_map().get(service, {}))
