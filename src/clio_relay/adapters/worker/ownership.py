"""Home ownership and same-version build-lineage guards for placed workers.

A placed worker belongs to the relay home (``state_dir``) that placed it. Copying
a home's state directory onto another path must never let the copy connect to,
replace, or stop the original home's worker. Likewise, when one home upgrades
between two builds that carry the same version label (for example two ``2.0.6``
builds), the superseded build's ``relay_code`` is recorded so an older process
cannot replace the newer worker back in a loop.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from pathlib import Path

import clio_relay
from clio_relay.jobs.refusals import Refusal, RefusalReason

WORKER_HOME_FILE = "worker-home"
_MAX_REPLACED_CODES = 16


def canonical_home(state_dir: Path) -> str:
    """Return the resolved path string identifying a relay home's site state dir."""
    return str(state_dir.resolve())


def same_home(owner: str | None, state_dir: Path) -> bool:
    """Return whether ``owner`` names ``state_dir`` (case-normalized on Windows)."""
    if not owner:
        return True
    return os.path.normcase(owner) == os.path.normcase(canonical_home(state_dir))


def read_recorded_home(state_dir: Path) -> str | None:
    """Return the home path recorded beside ``worker-key``, or ``None`` if absent."""
    try:
        raw = (state_dir / WORKER_HOME_FILE).read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    return raw or None


def record_home(state_dir: Path) -> str:
    """Record ``state_dir`` as the owner of its ``worker-key`` and return it."""
    here = canonical_home(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / WORKER_HOME_FILE).write_text(here, encoding="utf-8")
    return here


def foreign_home_refusal(owner: str | None, state_dir: Path, title: str) -> Refusal | None:
    """Refuse when ``owner`` names a different relay home than ``state_dir``."""
    if not owner or same_home(owner, state_dir):
        return None
    here = canonical_home(state_dir)
    return Refusal(
        RefusalReason.NEEDS_SIGN_IN,
        f"the worker on {title} belongs to another relay home ({owner}), not this "
        f"home ({here}), so it is left in place. Sign in from this home to place "
        "its own worker",
        provider="ssh",
        why=f"the worker there belongs to another relay home ({owner})",
        owner_home=owner,
        this_home=here,
    )


def superseded_refusal(
    my_code: str,
    replaced_codes: Sequence[str],
    title: str,
    *,
    worker_version: str | None = None,
) -> Refusal | None:
    """Refuse when ``my_code`` was already replaced by a newer build."""
    if my_code not in replaced_codes:
        return None
    version = worker_version or clio_relay.__version__
    return Refusal(
        RefusalReason.UNREACHABLE,
        f"the worker on {title} was already replaced by a newer build of version "
        f"{version}, so it is left in place. Restart this process so it runs the "
        "newer build",
        why=f"this build ({my_code[:12]}) was already replaced by a newer build",
    )


def check_remote_status(
    status: Mapping[str, object],
    *,
    state_dir: Path,
    my_code: str,
    title: str,
) -> Refusal | None:
    """Check ``/session-status`` before replacing a worker through itself."""
    their_home = status.get("owner_home")
    if isinstance(their_home, str) and their_home:
        refusal = foreign_home_refusal(their_home, state_dir, title)
        if refusal is not None:
            return refusal
    raw_replaced = status.get("replaced_codes")
    if isinstance(raw_replaced, list):
        items: list[object] = raw_replaced  # pyright: ignore[reportUnknownVariableType]
        codes = [item for item in items if isinstance(item, str)]
        their_version = status.get("relay_version")
        refusal = superseded_refusal(
            my_code,
            codes,
            title,
            worker_version=their_version if isinstance(their_version, str) else None,
        )
        if refusal is not None:
            return refusal
    return None


def next_replaced_codes(existing: Sequence[str], *superseded: object) -> tuple[str, ...]:
    """Append newly superseded ``relay_code`` values, deduplicated and bounded."""
    ordered = list(
        dict.fromkeys(
            [
                *existing,
                *(code for code in superseded if isinstance(code, str) and code),
            ]
        )
    )
    return tuple(ordered[-_MAX_REPLACED_CODES:])
