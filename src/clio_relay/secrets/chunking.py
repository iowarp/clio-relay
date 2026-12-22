"""Deterministic UTF-16 code-unit generation chunking for OS keyrings.

Windows Credential Manager caps each credential blob at 2,560 bytes (1,280 UTF-16LE
code units). One identical wire format is used on Windows, macOS, and Linux so
multi-resource Globus token bundles and OIDC JWTs never exceed platform caps:

- Inline fast path (<= 960 UTF-16 units): ``clio-inline:v1:<payload>``
- Chunked path (> 960 UTF-16 units, max 64 chunks):
  1. Write ``<scope_key>#<gen>#0`` .. ``<scope_key>#<gen>#<N-1>``
  2. Write manifest ``clio-chunked:v1:<gen>:<N>`` to ``<scope_key>`` (atomic commit)
  3. Best-effort delete prior generation's chunks
"""

from __future__ import annotations

import secrets
from typing import Final

from clio_relay.secrets.protocol import RawKeyringBackend

INLINE_PREFIX: Final[str] = "clio-inline:v1:"
CHUNKED_PREFIX: Final[str] = "clio-chunked:v1:"
MAX_UTF16_UNITS: Final[int] = 960
MAX_CHUNKS: Final[int] = 64
_GEN_HEX_LEN: Final[int] = 32
_HEX_CHARS: Final[frozenset[str]] = frozenset("0123456789abcdefABCDEF")


def utf16_len(text: str) -> int:
    """Return the UTF-16LE code-unit count of ``text``."""
    return len(text.encode("utf-16-le")) // 2


def split_utf16_chunks(text: str, *, max_units: int = MAX_UTF16_UNITS) -> list[str]:
    """Split ``text`` on code-point boundaries into chunks of at most ``max_units`` UTF-16 units."""
    if max_units < 2:
        raise ValueError("max_units must be at least 2 to fit a surrogate pair")
    chunks: list[str] = []
    current: list[str] = []
    units = 0
    for ch in text:
        ch_units = 2 if ord(ch) > 0xFFFF else 1
        if units + ch_units > max_units and current:
            chunks.append("".join(current))
            if len(chunks) >= MAX_CHUNKS:
                raise ValueError(
                    f"secret payload exceeds maximum chunk count ({MAX_CHUNKS} chunks)"
                )
            current = [ch]
            units = ch_units
        else:
            current.append(ch)
            units += ch_units
    if current or not chunks:
        chunks.append("".join(current))
    if len(chunks) > MAX_CHUNKS:
        raise ValueError(f"secret payload exceeds maximum chunk count ({MAX_CHUNKS} chunks)")
    return chunks


def chunk_key(scope_key: str, generation: str, index: int) -> str:
    """Return the keyring username for chunk ``index`` of ``generation``."""
    return f"{scope_key}#{generation}#{index}"


def parse_manifest(raw: str | None) -> tuple[str, int] | None:
    """Parse ``clio-chunked:v1:<gen>:<N>`` into ``(gen, N)``, or ``None`` if not a manifest."""
    if raw is None or not raw.startswith(CHUNKED_PREFIX):
        return None
    rest = raw[len(CHUNKED_PREFIX) :]
    generation, sep, count_str = rest.partition(":")
    if not sep or len(generation) != _GEN_HEX_LEN:
        return None
    if any(ch not in _HEX_CHARS for ch in generation):
        return None
    if not count_str.isdigit():
        return None
    count = int(count_str)
    if count < 1 or count > MAX_CHUNKS:
        return None
    return generation, count


def _delete_ignoring_missing(backend: RawKeyringBackend, service: str, username: str) -> None:
    try:
        backend.delete_password(service, username)
    except Exception:  # noqa: BLE001 - best-effort cleanup of absent/stale chunks
        return


def _cleanup_generation(
    backend: RawKeyringBackend, service: str, scope_key: str, generation: str, count: int
) -> None:
    for idx in range(count):
        _delete_ignoring_missing(backend, service, chunk_key(scope_key, generation, idx))


def read_entry(backend: RawKeyringBackend, service: str, scope_key: str) -> str | None:
    """Read an inline, chunked, or legacy unprefixed entry from ``backend``."""
    raw = backend.get_password(service, scope_key)
    if raw is None:
        return None
    if raw.startswith(INLINE_PREFIX):
        return raw[len(INLINE_PREFIX) :]
    manifest = parse_manifest(raw)
    if manifest is not None:
        generation, count = manifest
        parts: list[str] = []
        for idx in range(count):
            piece = backend.get_password(service, chunk_key(scope_key, generation, idx))
            if piece is None:
                return None
            parts.append(piece)
        return "".join(parts)
    # Unprefixed entry written by an earlier clio-relay version.
    return raw


def write_entry(backend: RawKeyringBackend, service: str, scope_key: str, value: str) -> int:
    """Write ``value`` inline or chunked and garbage-collect any superseded generation."""
    existing = backend.get_password(service, scope_key)
    old_manifest = parse_manifest(existing)
    if utf16_len(value) <= MAX_UTF16_UNITS:
        backend.set_password(service, scope_key, f"{INLINE_PREFIX}{value}")
        if old_manifest is not None:
            _cleanup_generation(backend, service, scope_key, old_manifest[0], old_manifest[1])
        return 1

    chunks = split_utf16_chunks(value)
    generation = secrets.token_hex(16)
    for idx, piece in enumerate(chunks):
        backend.set_password(service, chunk_key(scope_key, generation, idx), piece)
    backend.set_password(service, scope_key, f"{CHUNKED_PREFIX}{generation}:{len(chunks)}")
    if old_manifest is not None and old_manifest[0] != generation:
        _cleanup_generation(backend, service, scope_key, old_manifest[0], old_manifest[1])
    return len(chunks)


def delete_entry(backend: RawKeyringBackend, service: str, scope_key: str) -> bool:
    """Delete ``scope_key`` first (atomic commit), then best-effort delete its chunks."""
    existing = backend.get_password(service, scope_key)
    manifest = parse_manifest(existing)
    _delete_ignoring_missing(backend, service, scope_key)
    if manifest is not None:
        _cleanup_generation(backend, service, scope_key, manifest[0], manifest[1])
    return existing is not None
