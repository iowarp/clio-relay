"""Settings for the ``tapis`` adapter."""

from __future__ import annotations

from typing import Literal, cast

from pydantic import BaseModel, ConfigDict, Field, model_validator

from clio_relay import site_outputs


class TapisConfig(BaseModel):
    """One Tapis system, reached through one tenant."""

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def _no_launcher(cls, data: object) -> object:
        if isinstance(data, dict) and "launcher" in cast(dict[str, object], data):
            raise ValueError(
                "launcher is no longer a Tapis setting: every job runs a reviewed JARVIS "
                "package from the site's JARVIS root. Remove launcher from the site's config"
            )
        return cast(object, data)

    base_url: str = Field(
        default="https://tacc.tapis.io", description="The Tapis tenant's base address"
    )
    tenant_id: str = Field(default="tacc", description="The tenant id")
    authn: Literal["pki", "tms"] = Field(
        default="pki",
        description=(
            "pki: this computer makes a key pair for a host the person can reach over SSH. "
            "tms: Tapis's trust manager makes and holds the key, for hosts with a second factor"
        ),
    )
    system_id: str | None = Field(
        default=None,
        description=(
            "The Tapis system. Defaults to clio-relay.<Tapis username>.<site id>, "
            "the system registered for the person"
        ),
    )
    work_dir: str | None = Field(
        default=None,
        description=(
            "The working directory on the system, as a Tapis path. Defaults to the system's "
            "job working directory; on a host registered for the person that is the site "
            "directory on the account, ~/.clio-relay, which the ssh and worker adapters share"
        ),
    )
    client_id: str | None = Field(
        default=None, description="The OAuth client in the tenant, when not the shipped one"
    )
    outputs_dir: str | None = Field(default=None, description=site_outputs.HELP)

    @model_validator(mode="after")
    def _outputs_outside(self) -> TapisConfig:
        site_outputs.check_outputs_dir(self.outputs_dir, site_outputs.SITE_AREA)
        return self
