"""The worker adapter's settings and the link record relay keeps for it."""

from __future__ import annotations

import contextlib
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from clio_relay import jarvis_submit, site_outputs
from clio_relay.adapters.base import ASK_WHEN_ADDED, shown_when
from clio_relay.adapters.worker.site_server import IDLE_EXIT_S
from clio_relay.links import DEFAULT_WAIT_S, LinkProtocol, protocol_of
from clio_relay.login_load import LoginLimits
from clio_relay.secrets import worker_rendezvous_key
from clio_relay.secrets.encrypted_vault import read_no_follow
from clio_relay.serve.config import DEFAULT_STUN_SERVER
from clio_relay.site.settings import SchedulerChoice

if TYPE_CHECKING:
    from clio_relay.identity.store import TokenStore

_REMOTE_DIR_PATTERN = re.compile(r"^(~/)?[A-Za-z0-9_./-]+$")
RENDEZVOUS_TOKEN_FILE = "rendezvous.token"
RELAY_FRPS_ADDR_ENV = "CLIO_RELAY_FRPS_ADDR"


def rendezvous_token_path(adapter_state_dir: Path) -> Path:
    """Return the legacy plaintext path for one worker site's pasted frps token."""
    return adapter_state_dir / RENDEZVOUS_TOKEN_FILE


def _rendezvous_site_id(adapter_state_dir: Path, site_id: str | None) -> str:
    if site_id:
        return site_id
    parent_name = adapter_state_dir.parent.name
    return parent_name or "default"


def _rendezvous_store(store: TokenStore | None) -> TokenStore:
    if store is not None:
        return store
    from clio_relay import identity

    return identity.shared().context.store


def save_rendezvous_token(
    adapter_state_dir: Path,
    token: str,
    *,
    site_id: str | None = None,
    store: TokenStore | None = None,
) -> str:
    """Store a worker site's frps token in relay's ``TokenStore`` and remove any legacy file."""
    resolved_site = _rendezvous_site_id(adapter_state_dir, site_id)
    key = worker_rendezvous_key(resolved_site)
    cleaned = token.strip()
    active = _rendezvous_store(store)
    active.set_text(key, cleaned)
    legacy = rendezvous_token_path(adapter_state_dir)
    if legacy.exists():
        with contextlib.suppress(Exception):
            if active.get_text(key) == cleaned:
                legacy.unlink(missing_ok=True)
    return key


def read_rendezvous_token(
    adapter_state_dir: Path,
    *,
    site_id: str | None = None,
    store: TokenStore | None = None,
) -> str | None:
    """Read a worker site's stored frps token from ``TokenStore``, migrating legacy plaintext."""
    resolved_site = _rendezvous_site_id(adapter_state_dir, site_id)
    key = worker_rendezvous_key(resolved_site)
    active = _rendezvous_store(store)
    found = active.get_text(key)
    if found and found.strip():
        return found.strip()
    legacy = rendezvous_token_path(adapter_state_dir)
    try:
        raw = read_no_follow(legacy).decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    # Transparent migration from plaintext rendezvous.token into TokenStore with read-back check.
    active.set_text(key, cleaned)
    verified = active.get_text(key)
    if verified == cleaned:
        with contextlib.suppress(OSError):
            legacy.unlink(missing_ok=True)
        from clio_relay.identity.store import (
            _record_migration_receipt,  # pyright: ignore[reportPrivateUsage]
        )

        _record_migration_receipt(
            active.config_dir,
            source=f"file:worker/{RENDEZVOUS_TOKEN_FILE}",
            target_backend=active.posture().active_backend,
            target_service=active.service,
        )
    return cleaned


def delete_rendezvous_token(
    adapter_state_dir: Path,
    *,
    site_id: str | None = None,
    store: TokenStore | None = None,
) -> None:
    """Remove a worker site's stored frps token from ``TokenStore`` and any legacy file."""
    resolved_site = _rendezvous_site_id(adapter_state_dir, site_id)
    key = worker_rendezvous_key(resolved_site)
    _rendezvous_store(store).delete(key)
    with contextlib.suppress(OSError):
        rendezvous_token_path(adapter_state_dir).unlink(missing_ok=True)


class Rendezvous(BaseModel):
    """The relay server that bridges this computer and the cluster worker."""

    model_config = ConfigDict(extra="forbid")

    address: str = Field(
        min_length=1,
        description="Relay server hostname or IP address as reached from this computer",
    )
    port: int = Field(
        ge=1,
        le=65_535,
        description="Relay server port as reached from this computer",
    )
    protocol: Literal["tcp", "websocket", "wss"] = Field(
        default="wss",
        description="Transport protocol used to connect to the relay server",
    )
    token: str | None = Field(
        default=None,
        description=(
            "Shared authentication token for the relay server (stored securely; "
            "leave blank to keep a saved token)"
        ),
        json_schema_extra={"format": "password", "writeOnly": True},
    )
    site_address: str | None = Field(
        default=None,
        description="Relay server hostname or IP address as reached from the cluster, if different",
    )
    site_port: int | None = Field(
        default=None,
        ge=1,
        le=65_535,
        description="Relay server port as reached from the cluster, if different",
    )
    token_env: str | None = Field(
        default=None,
        description="Environment variable containing the relay server token",
    )
    token_file: str | None = Field(
        default=None,
        description="Path to a file containing the relay server token",
    )
    stun_server: str = Field(
        default=DEFAULT_STUN_SERVER,
        min_length=1,
        description=(
            "STUN server used by xtcp to check whether a direct connection is possible "
            "(must support RFC 5780)"
        ),
    )
    direct_wait_s: float = Field(
        default=DEFAULT_WAIT_S,
        gt=0,
        le=19,
        description=(
            "How long xtcp waits for a direct connection before routing traffic through "
            "the relay server"
        ),
    )


class WorkerConfig(BaseModel):
    """Settings for the ``worker`` adapter."""

    model_config = ConfigDict(extra="forbid")

    ssh_profile: str = Field(
        min_length=1, description="The Host in ~/.ssh/config that signs in to the site"
    )
    ssh_config_file: str | None = Field(
        default=None, description="An ssh config file to use instead of ~/.ssh/config"
    )
    scheduler: SchedulerChoice = Field(
        default="auto",
        description="auto picks the scheduler whose submit command is on the site's PATH",
    )
    work_dir: str = Field(
        default=site_outputs.SITE_AREA,
        min_length=1,
        description=(
            "The working directory on the site, relative to the home directory or absolute: "
            "its JARVIS, Spack, jobs and content, the same one the ssh adapter uses, so a "
            "change of adapter or link finds the same setup. Site clean deletes it, so no "
            "run's outputs belong there"
        ),
    )
    outputs_dir: str | None = Field(default=None, description=site_outputs.HELP)
    link_mode: LinkProtocol | None = Field(
        default=None,
        description=(
            "How this computer connects to the worker on the cluster. Pick SSH tunnel for "
            "normal access over your SSH login, or a relay mode if direct SSH connections "
            "are blocked. Left unset, the site's relay server decides: stcp through it when "
            "the site or relay names one, otherwise SSH tunnel."
        ),
        json_schema_extra=ASK_WHEN_ADDED,
    )
    rendezvous: Rendezvous | None = Field(
        default=None,
        description=(
            "Relay server used to bridge this computer and the cluster when using stcp or xtcp."
        ),
        json_schema_extra={**ASK_WHEN_ADDED, **shown_when("link_mode", ("stcp", "xtcp"))},
    )
    remote_dir: str | None = Field(
        default=None,
        description="The worker's own runtime directory on the site (its program, settings "
        "and link state), apart from the working directory. Defaults to "
        "~/.local/share/clio-relay/worker/<site>",
    )
    relay_wheel: str | None = Field(
        default=None, description="A local clio-relay wheel to install on the site"
    )
    relay_requirement: str | None = Field(
        default=None, description="What uv installs on the site instead, such as clio-relay==1.7.0"
    )
    site_frpc: str | None = Field(
        default=None,
        description="frpc on the site. When unset the sign-in fetches a checked frpc on the site",
    )
    frpc_url: str | None = Field(
        default=None,
        description="Where the site fetches frpc instead of the pinned frp release "
        "(a .tar.gz, .tgz or the binary); needs frpc_sha256",
    )
    frpc_sha256: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
        description="The sha256 the file at frpc_url must have",
    )
    frpc_binary: str | None = Field(
        default=None,
        description="A local frpc built for the site, copied in instead of fetching one",
    )
    python: str = Field(default="3.12", pattern=r"^3\.\d+$")
    submit_timeout_s: float = Field(default=60, gt=0)
    jarvis: str = Field(default="", description=jarvis_submit.JARVIS_SETTING_HELP)
    jarvis_graph: str = Field(default="", description=jarvis_submit.GRAPH_SETTING_HELP)
    install_walltime_s: int | None = Field(
        default=None,
        ge=60,
        description=jarvis_submit.INSTALL_WALLTIME_HELP,
    )
    idle_exit_s: int = Field(
        default=IDLE_EXIT_S,
        ge=0,
        description=(
            "The worker on the site exits after this many seconds with no request from this "
            "computer, and the next sign-in places it again. 0 keeps it until it is stopped"
        ),
    )
    login_limits: LoginLimits = Field(
        default_factory=LoginLimits,
        description="What the worker may use on the site's login node",
    )

    @field_validator("link_mode", mode="before")
    @classmethod
    def _link_protocol(cls, value: Any) -> Any:
        return protocol_of(value) if isinstance(value, str) else value

    @field_validator("work_dir", mode="before")
    @classmethod
    def _default_work_dir(cls, value: Any) -> Any:
        # Site entries an older relay wrote may carry ``work_dir: null``.
        return site_outputs.SITE_AREA if value is None else value

    @model_validator(mode="after")
    def _outputs_outside(self) -> WorkerConfig:
        site_outputs.check_outputs_dir(self.outputs_dir, self.work_dir)
        return self

    def link_rendezvous(self) -> Rendezvous | None:
        """Return the relay server the link goes through: the site's, else relay's own.

        Relay's own is ``CLIO_RELAY_FRPS_ADDR`` (``host:port``), the one the plugin's
        launch names for every worker site that sets none.
        """
        if self.rendezvous is not None:
            return self.rendezvous
        host, _, port = os.environ.get(RELAY_FRPS_ADDR_ENV, "").rpartition(":")
        if not host or not port.isdigit() or not 1 <= int(port) <= 65_535:
            return None
        return Rendezvous(address=host, port=int(port))

    def mode(self) -> LinkProtocol:
        """Return the link mode: the one set, else what the site's facts give.

        A relay server for the link (:meth:`link_rendezvous`) means stcp through it;
        with none there is no other way than ssh. The derived mode is never written
        into the site's settings, so a relay server added later changes it.
        """
        if self.link_mode is not None:
            return self.link_mode
        return "stcp" if self.link_rendezvous() is not None else "ssh"

    def site_work_dir(self) -> str:
        """Return ``work_dir`` as the site's shell names it: absolute, or from ``~``."""
        found = self.work_dir.strip()
        if found.startswith(("/", "~")):
            return found
        return "~/" + found.removeprefix("./")

    @field_validator("remote_dir")
    @classmethod
    def _plain_remote_dir(cls, value: str | None) -> str | None:
        if value is not None and _REMOTE_DIR_PATTERN.fullmatch(value) is None:
            raise ValueError("remote_dir must be a plain path, optionally starting with ~/")
        return value

    @field_validator("ssh_profile")
    @classmethod
    def _plain_profile(cls, value: str) -> str:
        if value.startswith("-") or any(ch.isspace() for ch in value):
            raise ValueError("ssh_profile must be one ssh_config Host")
        return value

    @field_validator("jarvis")
    @classmethod
    def _jarvis_path(cls, value: str) -> str:
        return jarvis_submit.explicit_jarvis(value)

    @field_validator("jarvis_graph")
    @classmethod
    def _jarvis_graph(cls, value: str) -> str:
        return jarvis_submit.published_graph(value)


class WorkerLink(BaseModel):
    """What relay keeps to reach a placed worker without SSH."""

    model_config = ConfigDict(extra="forbid")

    cluster: str
    session_id: str
    generation_id: str
    api_token: str
    stcp_secret: str
    proxy_name: str
    port: int
    remote_dir: str
    # Links stored by an older relay lack it; their worker is placed again.
    session_owner_token: str | None = None
    # The worker's proxies follow it, so a changed link_mode places it again.
    link_mode: LinkProtocol = "stcp"
    # The relay code that placed the worker (``link.relay_code``). Another, or none from
    # a relay before it, places the worker again, so a release runs its own worker code.
    placed_by: str | None = None
    # The relay home (resolved ``state_dir``) that owns this link. A copied home sees
    # another home's path and refuses instead of taking over or replacing its worker.
    owner_home: str | None = None
    # ``relay_code`` hashes this home already replaced, so a stale process with the same
    # version label cannot replace a newer build back in a loop.
    replaced_codes: tuple[str, ...] = ()

    @field_validator("link_mode", mode="before")
    @classmethod
    def _link_protocol(cls, value: Any) -> Any:
        return protocol_of(value) if isinstance(value, str) else value


class WorkerReplacement(BaseModel):
    """The last time relay replaced the site's worker through the old one, with no sign-in.

    ``retired`` says how the old worker ends: ``stopped`` at once, ``after its
    commands`` once the commands this relay still runs on it end, or ``idle`` by its
    own idle exit, after the ``still_running`` commands another relay runs on it end.
    """

    model_config = ConfigDict(extra="forbid")

    at: str
    previous_version: str | None
    version: str
    previous_dir: str
    remote_dir: str
    previous_link_mode: LinkProtocol
    link_mode: LinkProtocol
    reason: str
    retired: Literal["stopped", "after its commands", "idle"]
    still_running: int = 0
