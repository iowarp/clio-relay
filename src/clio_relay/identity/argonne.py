"""Argonne ALCF identity: access-token-only grant (``CLIO_RELAY_GRANT_FILE_ARGONNE``)."""

from __future__ import annotations

from clio_relay.identity.base import (
    IdentityContext,
    SignInContext,
    SignInResult,
    SignInStep,
    Token,
)
from clio_relay.identity.oauth import OAuthIdentity
from clio_relay.jobs.refusals import Refusal, RefusalReason

ALCF_GATEWAY_RESOURCE_SERVER = "681c10cc-f684-4540-bcd7-0b4df3bc26ef"


class ArgonneIdentity(OAuthIdentity):
    """ALCF Sophia / Metis inference identity supplied strictly by host grant."""

    name = "argonne"
    title = "ALCF Sophia"

    def __init__(
        self,
        context: IdentityContext,
        *,
        site_id: str | None = None,
        identity_profile: str | None = None,
    ) -> None:
        super().__init__(context, site_id=site_id, identity_profile=identity_profile)

    async def token(self, resource_server: str | None = None) -> Token | None:
        """Return the live ALCF inference gateway access token from the host grant."""
        target_rs = resource_server or ALCF_GATEWAY_RESOURCE_SERVER
        found = self.context.grants.token(self.name, target_rs)
        if found is not None:
            return found
        return await super().token(resource_server=resource_server)

    async def begin(self, ctx: SignInContext) -> SignInStep:
        del ctx
        raise Refusal(
            RefusalReason.INVALID_CONFIG,
            "Sign in to ALCF Sophia in CLIO so it hands over a short-lived access-token grant "
            "(CLIO_RELAY_GRANT_FILE_ARGONNE or clio-relay stream).",
            provider=self.name,
        )

    async def callback(self, ctx: SignInContext, params: dict[str, str]) -> SignInResult:
        del ctx, params
        return SignInResult(
            state="failed",
            message=(
                "ALCF Sophia sign-in is owned by CLIO and supplied via a short-lived grant "
                "(CLIO_RELAY_GRANT_FILE_ARGONNE or clio-relay stream)."
            ),
        )


def create(context: IdentityContext) -> ArgonneIdentity:
    """Build the Argonne ALCF identity provider for ``context``."""
    return ArgonneIdentity(context)
