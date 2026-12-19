"""Upstream OAuth token revocation helpers (RFC 7009) with bounded 5 s timeout."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Final

import httpx

from clio_relay.secrets.protocol import RevocationOutcome

logger = logging.getLogger(__name__)

DEFAULT_REVOKE_TIMEOUT_S: Final[float] = 5.0
GLOBUS_REVOKE_PATH: Final[str] = "/v2/oauth2/token/revoke"


async def revoke_rfc7009(
    *,
    provider: str,
    revoke_url: str,
    tokens: Iterable[str],
    client_id: str,
    client_secret: str | None = None,
    http: httpx.AsyncClient | None = None,
    timeout_s: float = DEFAULT_REVOKE_TIMEOUT_S,
) -> RevocationOutcome:
    """Revoke one or more OAuth tokens via RFC 7009 without blocking local purge."""
    unique = list(dict.fromkeys(tok.strip() for tok in tokens if tok and tok.strip()))
    if not unique:
        return RevocationOutcome(
            provider=provider,
            status="revoked",
            local_purged=True,
            tokens_revoked=0,
        )

    revoked = 0
    errors: list[str] = []

    async def _run(client: httpx.AsyncClient) -> None:
        nonlocal revoked
        for token in unique:
            form: dict[str, str] = {"token": token, "client_id": client_id}
            if client_secret:
                form["client_secret"] = client_secret
            try:
                response = await client.post(revoke_url, data=form, timeout=timeout_s)
                if 200 <= response.status_code < 300:
                    revoked += 1
                else:
                    errors.append(f"HTTP {response.status_code}")
            except httpx.HTTPError as exc:
                errors.append(f"{type(exc).__name__}: {exc}")

    if http is not None:
        await _run(http)
    else:
        async with httpx.AsyncClient(timeout=httpx.Timeout(timeout_s)) as owned:
            await _run(owned)

    if errors:
        detail = "; ".join(errors[:3])
        logger.debug("upstream token revocation for %s had errors: %s", provider, detail)
        return RevocationOutcome(
            provider=provider,
            status="network_failed_local_purged",
            local_purged=True,
            tokens_revoked=revoked,
            detail=detail,
        )
    return RevocationOutcome(
        provider=provider,
        status="revoked",
        local_purged=True,
        tokens_revoked=revoked,
    )


def github_public_client_outcome(client_id: str | None) -> RevocationOutcome:
    """Return the honest revocation outcome for GitHub's public device-flow client."""
    manage_url = (
        f"https://github.com/settings/connections/applications/{client_id}"
        if client_id
        else "https://github.com/settings/applications"
    )
    return RevocationOutcome(
        provider="github",
        status="local_purged_public_client",
        local_purged=True,
        tokens_revoked=0,
        manage_url=manage_url,
        detail="GitHub public device-flow clients have no unauthenticated revoke endpoint",
    )
