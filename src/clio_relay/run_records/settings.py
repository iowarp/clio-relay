"""Relay-wide settings and off switch for run-record memory.

Persisted in ``<config_dir>/run-records.yaml`` beside ``sites.yaml`` and
``site-defaults.yaml``, with environment variable overrides for automation,
swarms and tests. When ``enabled`` is ``False``, relay neither records finished
runs nor offers any stored records on lookup.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal

import yaml
from filelock import FileLock
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from clio_relay.jobs.records import replace_file
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.site_outputs import SITE_AREA, check_outputs_dir

DEFAULT_SITE_RECORDS_DIR = "~/clio-relay-runs/records"
"""Default site-side shared run-records directory, outside ``.clio-relay`` so ``site clean``
preserves run history and all agents sharing an account on a site see the same records."""

ENABLED_ENV = "CLIO_RELAY_RUN_RECORDS"
"""Set to ``0``/``false``/``off``/``no`` to turn run-record memory off, or ``1``/``true``/``on``."""

SHARED_DIR_ENV = "CLIO_RELAY_RUN_RECORDS_DIR"
"""Optional local/mounted shared directory for cross-machine, cross-site swarm records."""

SITE_RECORDS_DIR_ENV = "CLIO_RELAY_SITE_RECORDS_DIR"
"""Overrides the default site-side records directory for sites that do not configure one."""

SITE_SHARING_ENV = "CLIO_RELAY_RUN_RECORDS_SITE_SHARING"
"""Set to ``0``/``false``/``off``/``no`` to keep run records local without site-side sync."""

_TRUTHY = frozenset({"1", "true", "on", "yes"})
_FALSY = frozenset({"0", "false", "off", "no"})


def _parse_bool_env(raw: str | None) -> bool | None:
    if raw is None:
        return None
    normalized = raw.strip().lower()
    if normalized in _TRUTHY:
        return True
    if normalized in _FALSY:
        return False
    return None


class RunRecordSettings(BaseModel):
    """Persisted relay-wide run-record settings."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = Field(
        default=True,
        description=(
            "Whether relay records finished runs and offers past runs on runs_read. "
            "When false, nothing is recorded or offered."
        ),
    )
    site_sharing: bool = Field(
        default=True,
        description=(
            "Whether relay publishes finished run records to each site's records_dir and "
            "reads peer records from there via the adapter's files verb."
        ),
    )
    shared_dir: str | None = Field(
        default=None,
        description=(
            "Optional local or mounted shared directory (e.g. NFS or team folder) holding "
            "cross-site immutable run records shared across machines."
        ),
    )
    default_site_records_dir: str = Field(
        default=DEFAULT_SITE_RECORDS_DIR,
        min_length=1,
        description=(
            "Default site-side shared directory for sites that do not set records_dir. "
            "Must stay outside relay's .clio-relay directory."
        ),
    )


class EffectiveRunRecordSettings(BaseModel):
    """Resolved settings after applying environment overrides, with provenance."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool
    site_sharing: bool
    shared_dir: str | None
    default_site_records_dir: str
    source: Literal["env", "file", "default"]

    def shared_path(self) -> Path | None:
        """Return the expanded ``shared_dir`` path when configured."""
        if not self.shared_dir:
            return None
        return Path(os.path.expanduser(self.shared_dir))


def resolve_site_records_dir(
    site_records_dir: str | None,
    settings: EffectiveRunRecordSettings,
    *,
    own_dir: str | None = None,
) -> str:
    """Return the site-side records directory for a site, refusing paths inside relay's own dir."""
    chosen = (site_records_dir or settings.default_site_records_dir).strip()
    check_outputs_dir(chosen, own_dir or SITE_AREA, SITE_AREA)
    return chosen


def _dump_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = yaml.safe_dump(data, sort_keys=False, allow_unicode=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.stem}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        replace_file(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


class RunRecordSettingsStore:
    """Reads and writes ``<config_dir>/run-records.yaml``."""

    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def _locked(self) -> Generator[None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with FileLock(str(self.path) + ".lock", timeout=30):
            yield

    def read_file(self) -> tuple[RunRecordSettings, bool]:
        """Return ``(settings, file_existed)`` from disk."""
        try:
            text = self.path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return RunRecordSettings(), False
        loaded: object = yaml.safe_load(text)
        try:
            return RunRecordSettings.model_validate(loaded or {}), True
        except ValidationError as exc:
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                f"{self.path} is not valid run-records settings",
                path=str(self.path),
                errors=exc.errors(include_url=False, include_context=False),
            ) from exc

    def effective(self, environ: Mapping[str, str] | None = None) -> EffectiveRunRecordSettings:
        """Return effective settings after applying environment overrides."""
        env = os.environ if environ is None else environ
        stored, existed = self.read_file()
        data = stored.model_dump()
        source: Literal["env", "file", "default"] = "file" if existed else "default"

        env_enabled = _parse_bool_env(env.get(ENABLED_ENV))
        if env_enabled is not None:
            data["enabled"] = env_enabled
            source = "env"

        env_site_sharing = _parse_bool_env(env.get(SITE_SHARING_ENV))
        if env_site_sharing is not None:
            data["site_sharing"] = env_site_sharing
            source = "env"

        env_shared = env.get(SHARED_DIR_ENV)
        if env_shared is not None:
            cleaned = env_shared.strip()
            data["shared_dir"] = cleaned or None
            source = "env"

        env_site_dir = env.get(SITE_RECORDS_DIR_ENV)
        if env_site_dir is not None and env_site_dir.strip():
            data["default_site_records_dir"] = env_site_dir.strip()
            source = "env"

        return EffectiveRunRecordSettings(**data, source=source)

    def update(
        self,
        *,
        enabled: bool | None = None,
        site_sharing: bool | None = None,
        shared_dir: str | None = None,
        clear_shared_dir: bool = False,
        default_site_records_dir: str | None = None,
    ) -> RunRecordSettings:
        """Persist updated settings atomically."""
        with self._locked():
            current, _ = self.read_file()
            data = current.model_dump()
            if enabled is not None:
                data["enabled"] = enabled
            if site_sharing is not None:
                data["site_sharing"] = site_sharing
            if clear_shared_dir:
                data["shared_dir"] = None
            elif shared_dir is not None:
                data["shared_dir"] = shared_dir.strip() or None
            if default_site_records_dir is not None:
                cleaned = default_site_records_dir.strip()
                check_outputs_dir(cleaned, SITE_AREA)
                data["default_site_records_dir"] = cleaned
            try:
                updated = RunRecordSettings.model_validate(data)
            except ValidationError as exc:
                raise Refusal(
                    RefusalReason.INVALID_CONFIG,
                    "invalid run-records settings",
                    errors=exc.errors(include_url=False, include_context=False),
                ) from exc
            _dump_atomic(self.path, updated.model_dump(mode="json"))
            return updated
