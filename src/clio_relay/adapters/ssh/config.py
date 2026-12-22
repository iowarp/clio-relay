"""Settings for the ``ssh`` adapter."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from clio_relay import jarvis_submit, site_outputs
from clio_relay.site.settings import SchedulerChoice, SchedulerName

__all__ = ["SchedulerChoice", "SchedulerName", "SshConfig"]


class SshConfig(BaseModel):
    """How a site is reached over ssh.

    The profile is a host from the person's own ssh configuration, so their
    agent, keys, jump hosts and options apply. This computer holds the connection itself.
    """

    model_config = ConfigDict(extra="forbid")

    ssh_profile: str = Field(
        min_length=1,
        description="The host to connect to: a Host from ~/.ssh/config, or user@host",
    )
    ssh_config: str | None = Field(
        default=None,
        description="An ssh_config file to use instead of ~/.ssh/config",
    )
    identity_file: str | None = Field(
        default=None,
        description="SSH private key file (-i) to use instead of ~/.ssh/config or agent defaults",
    )
    account: str | None = Field(
        default=None,
        description=(
            "Default scheduler allocation (Slurm account, PBS project) when site defaults "
            "leave account unset"
        ),
    )
    ssh_options: list[str] = Field(
        default_factory=list[str],
        description="Extra ssh options as Key=Value, passed with -o",
    )
    remote_dir: str = Field(
        default=site_outputs.SITE_AREA,
        description=(
            "The working directory on the site, relative to the home directory or absolute: "
            "its JARVIS, Spack, jobs and content, shared with every adapter on the account. "
            "Site clean deletes it, so no run's outputs belong there"
        ),
    )
    outputs_dir: str | None = Field(default=None, description=site_outputs.HELP)
    scheduler: SchedulerChoice = Field(
        default="auto",
        description=(
            "auto picks the scheduler whose submit command the site has, and refuses to run "
            "jobs on the login host when it finds none but the host shows a batch system. "
            "none runs them on that host"
        ),
    )
    jarvis: str = Field(default="", description=jarvis_submit.JARVIS_SETTING_HELP)
    jarvis_graph: str = Field(default="", description=jarvis_submit.GRAPH_SETTING_HELP)
    install_walltime_s: int | None = Field(
        default=None,
        ge=60,
        description=jarvis_submit.INSTALL_WALLTIME_HELP,
    )
    interactive_sign_in: bool = Field(
        default=False,
        description=(
            "The site asks for a code or password on every connection. Sign-in happens "
            "once through an ask, and that connection is reused"
        ),
    )
    askpass: str | None = Field(
        default=None,
        description="The program ssh asks for codes and passwords. Defaults to the built-in one",
    )
    ssh_command: str = Field(default="ssh", description="The ssh program")
    scp_command: str = Field(default="scp", description="The scp program")
    connect_timeout_s: int = Field(default=30, ge=1, description="ssh ConnectTimeout")
    channels: int = Field(
        default=8,
        ge=1,
        le=64,
        description=(
            "How many calls share one held connection. Fewer are used when the site "
            "refuses more (its MaxSessions)"
        ),
    )
    command_timeout_s: float = Field(
        default=300,
        gt=0,
        description=(
            "How long one describe, status or cancel call may go without finishing before "
            "it counts as stalled. The next poll tries again. Jobs and transfers have no limit"
        ),
    )
    retries: int = Field(
        default=5,
        ge=0,
        description=(
            "How many times a call or copy whose connection failed or dropped is repeated, "
            "waiting 2, 4, 8, 16, then 30 seconds. exec is repeated only when the "
            "connection never opened"
        ),
    )

    @field_validator("jarvis")
    @classmethod
    def _jarvis_path(cls, value: str) -> str:
        return jarvis_submit.explicit_jarvis(value)

    @field_validator("jarvis_graph")
    @classmethod
    def _jarvis_graph(cls, value: str) -> str:
        return jarvis_submit.published_graph(value)

    @model_validator(mode="after")
    def _outputs_outside(self) -> SshConfig:
        site_outputs.check_outputs_dir(self.outputs_dir, self.remote_dir)
        return self
