"""NDP identity: supplied through the host's NDP grant file (``CLIO_RELAY_GRANT_FILE_NDP``)."""

from __future__ import annotations

from clio_relay.identity.base import (
    IdentityContext,
    SignInContext,
    SignInResult,
    SignInStep,
)
from clio_relay.identity.oauth import OAuthIdentity
from clio_relay.jobs.refusals import Refusal, RefusalReason


class NdpIdentity(OAuthIdentity):
    """National Data Platform (NDP), supplied through the host's grant file."""

    name = "ndp"
    title = "NDP"

    def __init__(
        self,
        context: IdentityContext,
        *,
        site_id: str | None = None,
        identity_profile: str | None = None,
    ) -> None:
        super().__init__(context, site_id=site_id, identity_profile=identity_profile)

    async def begin(self, ctx: SignInContext) -> SignInStep:
        del ctx
        raise Refusal(
            RefusalReason.INVALID_CONFIG,
            "Sign in to NDP in the host application so it hands over an NDP grant file "
            "(CLIO_RELAY_GRANT_FILE_NDP).",
            provider=self.name,
        )

    async def callback(self, ctx: SignInContext, params: dict[str, str]) -> SignInResult:
        del ctx, params
        return SignInResult(
            state="failed",
            message="NDP sign-in is supplied by the host grant file (CLIO_RELAY_GRANT_FILE_NDP).",
        )


def create(context: IdentityContext) -> NdpIdentity:
    """Build the NDP identity provider for ``context``."""
    return NdpIdentity(context)
