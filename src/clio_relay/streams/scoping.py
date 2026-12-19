"""Per-home and per-site scoping for relay message streams.

Two relay homes (for example a default home and an isolated test home) or two
sites in one relay home never share a site-side Unix domain socket path.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path

from clio_relay.secrets.scoping import resolve_home_scope


@dataclass(frozen=True)
class SiteStreamScope:
    """Deterministic isolation scope for one site's message stream."""

    home_scope: str
    site_id: str
    adapter: str
    scope_key: str

    @property
    def default_socket_relpath(self) -> str:
        """Short relative path under a POSIX runtime root (always well under 104-byte sun_path)."""
        return f"clio-relay/{self.scope_key}/issuer.sock"


def _relay_root_from_state(state_dir: Path) -> Path:
    """Derive a stable relay-home anchor from an adapter or service state dir."""
    resolved = state_dir.resolve()
    parts = resolved.parts
    # Adapter state dirs live at <state_dir>/adapters/<site>/<adapter>; climb to <state_dir>.
    if len(parts) >= 4 and parts[-3] == "adapters":
        return resolved.parents[2]
    return resolved


def site_stream_scope(
    state_dir: Path,
    site_id: str,
    adapter: str,
    *,
    config_dir: Path | None = None,
) -> SiteStreamScope:
    """Compute the deterministic stream scope for ``site_id`` on ``adapter``.

    Uses relay's D5 home scoping when ``config_dir`` is known (or from
    ``CLIO_RELAY_CONFIG_DIR``), and mixes in the canonical relay state root so
    two isolated state directories never collide on the same compute host.
    """
    home = resolve_home_scope(config_dir)
    anchor = _relay_root_from_state(state_dir)
    canonical_anchor = str(anchor).lower() if os.name == "nt" else str(anchor)
    material = f"{home.home_scope}:{canonical_anchor}:{site_id}:{adapter}"
    scope_key = hashlib.sha256(material.encode("utf-8")).hexdigest()[:12]
    return SiteStreamScope(
        home_scope=home.home_scope,
        site_id=site_id,
        adapter=adapter,
        scope_key=scope_key,
    )
