"""Deterministic relay home scoping and per-site credential key layout.

One OS user can run multiple relay homes (for example a personal default home and
isolated test homes on ``D:\\``) without overwriting one another's OS keyring
entries, and one relay home can hold distinct credentials per site or identity
profile alongside shared institutional logins:

1. ``site/<site_id>/identity/<provider>``
2. ``profile/<identity_profile>/identity/<provider>``
3. ``shared/identity/<provider>`` (transparently migrating legacy ``identity:<provider>``)
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from urllib.parse import urlparse

from clio_relay.secrets.encrypted_vault import write_atomic

BASE_SERVICE: Final[str] = "ai.iowarp.clio-relay"
LEGACY_SERVICE: Final[str] = "clio-relay"
HOME_SCOPE_FILE: Final[str] = "home_scope.json"
APP_NAME: Final[str] = "clio-relay"


def default_config_dir(env: Mapping[str, str] | None = None) -> Path:
    """Return relay's default platform config directory (matching ``RelayPaths``)."""
    values = os.environ if env is None else env
    if sys.platform == "win32" and values.get("APPDATA"):
        return Path(values["APPDATA"]) / APP_NAME
    base = values.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(base) / APP_NAME


def _canonical_path(path: Path) -> str:
    resolved = str(path.resolve())
    if os.name == "nt" or sys.platform == "darwin":
        return resolved.lower()
    return resolved


@dataclass(frozen=True)
class HomeScope:
    """Resolved OS keyring service name and isolation scope for one relay home."""

    home_scope: str
    service: str
    config_dir: Path
    is_default: bool


def resolve_home_scope(
    config_dir: Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> HomeScope:
    """Compute the deterministic home scope and OS keyring service for ``config_dir``."""
    values = os.environ if env is None else env
    default_dir = default_config_dir(values)
    env_override = values.get("CLIO_RELAY_CONFIG_DIR")
    target = (
        config_dir
        if config_dir is not None
        else (Path(env_override) if env_override else default_dir)
    )
    is_default = not env_override and _canonical_path(target) == _canonical_path(default_dir)
    if is_default:
        return HomeScope(
            home_scope="default",
            service=BASE_SERVICE,
            config_dir=target,
            is_default=True,
        )
    digest = hashlib.sha256(_canonical_path(target).encode("utf-8")).hexdigest()[:12]
    scope = f"home-{digest}"
    return HomeScope(
        home_scope=scope,
        service=f"{BASE_SERVICE}.{scope}",
        config_dir=target,
        is_default=False,
    )


def persist_home_scope(scope: HomeScope) -> Path:
    """Write ``<config_dir>/home_scope.json`` with non-secret isolation metadata."""
    path = scope.config_dir / HOME_SCOPE_FILE
    payload = {
        "home_scope": scope.home_scope,
        "service": scope.service,
        "config_dir": str(scope.config_dir.resolve()),
    }
    write_atomic(path, (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return path


def _clean_segment(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def identity_keys(
    provider: str,
    *,
    site_id: str | None = None,
    profile: str | None = None,
) -> list[str]:
    """Return the deterministic read lookup chain for an OAuth identity provider."""
    out: list[str] = []
    site = _clean_segment(site_id)
    prof = _clean_segment(profile)
    if site is not None:
        out.append(f"site/{site}/identity/{provider}")
    if prof is not None:
        out.append(f"profile/{prof}/identity/{provider}")
    out.append(f"shared/identity/{provider}")
    return out


def identity_write_key(
    provider: str,
    *,
    site_id: str | None = None,
    profile: str | None = None,
) -> str:
    """Return the write key for an OAuth identity provider."""
    site = _clean_segment(site_id)
    if site is not None:
        return f"site/{site}/identity/{provider}"
    prof = _clean_segment(profile)
    if prof is not None:
        return f"profile/{prof}/identity/{provider}"
    return f"shared/identity/{provider}"


def tacc_host_segment(base_url: str) -> str:
    """Normalize a TACC/Tapis tenant ``base_url`` into a stable host key segment."""
    parsed = urlparse(base_url.strip())
    host = (parsed.netloc or parsed.path).strip().rstrip("/").lower()
    return host or base_url.strip().rstrip("/").lower()


def tacc_keys(
    base_url: str,
    *,
    site_id: str | None = None,
    profile: str | None = None,
) -> list[str]:
    """Return the deterministic read lookup chain for a TACC/Tapis tenant."""
    host = tacc_host_segment(base_url)
    out: list[str] = []
    site = _clean_segment(site_id)
    prof = _clean_segment(profile)
    if site is not None:
        out.append(f"site/{site}/tacc/{host}")
    if prof is not None:
        out.append(f"profile/{prof}/tacc/{host}")
    out.append(f"shared/tacc/{host}")
    return out


def tacc_write_key(
    base_url: str,
    *,
    site_id: str | None = None,
    profile: str | None = None,
) -> str:
    """Return the write key for a TACC/Tapis tenant."""
    host = tacc_host_segment(base_url)
    site = _clean_segment(site_id)
    if site is not None:
        return f"site/{site}/tacc/{host}"
    prof = _clean_segment(profile)
    if prof is not None:
        return f"profile/{prof}/tacc/{host}"
    return f"shared/tacc/{host}"


def secret_keys(
    name: str,
    *,
    site_id: str | None = None,
    profile: str | None = None,
) -> list[str]:
    """Return the deterministic read lookup chain for a named adapter secret."""
    out: list[str] = []
    site = _clean_segment(site_id)
    prof = _clean_segment(profile)
    if site is not None:
        out.append(f"site/{site}/secret/{name}")
    if prof is not None:
        out.append(f"profile/{prof}/secret/{name}")
    out.append(f"shared/secret/{name}")
    return out


def secret_write_key(
    name: str,
    *,
    site_id: str | None = None,
    profile: str | None = None,
) -> str:
    """Return the write key for a named adapter secret."""
    site = _clean_segment(site_id)
    if site is not None:
        return f"site/{site}/secret/{name}"
    prof = _clean_segment(profile)
    if prof is not None:
        return f"profile/{prof}/secret/{name}"
    return f"shared/secret/{name}"


def worker_rendezvous_key(site_id: str) -> str:
    """Return the per-site key for a worker adapter's rendezvous token."""
    return f"site/{site_id.strip()}/worker/rendezvous_token"


def legacy_key_for(scoped_key: str, *, legacy_hint: str | None = None) -> str | None:
    """Map a canonical ``shared/...`` key back to its pre-Deliverable-5 key name."""
    if legacy_hint is not None:
        return legacy_hint
    if scoped_key.startswith("shared/identity/"):
        return f"identity:{scoped_key[len('shared/identity/') :]}"
    if scoped_key.startswith("shared/secret/"):
        return f"secret:{scoped_key[len('shared/secret/') :]}"
    return None
