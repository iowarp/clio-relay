"""What relay's own OAuth sign-ins share: PKCE, token responses and the keyring entry."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
from datetime import timedelta
from typing import Any, cast

import httpx

from clio_relay.identity.base import (
    IdentityContext,
    IdentityStatus,
    SignInContext,
    SignInResult,
    SignInStep,
    Token,
)
from clio_relay.jobs.handles import utc_now
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.secrets import (
    RevocationOutcome,
    identity_keys,
    identity_write_key,
)


def pkce_pair() -> tuple[str, str]:
    """Return a PKCE verifier and its S256 challenge."""
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def jwt_claims(token: str) -> dict[str, Any]:
    """Read an id token's claims for display only. Nothing is trusted from them."""
    parts = token.split(".")
    if len(parts) < 2:
        return {}
    padded = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        value: object = json.loads(base64.urlsafe_b64decode(padded))
    except (ValueError, TypeError):
        return {}
    return value if isinstance(value, dict) else {}  # pyright: ignore[reportUnknownVariableType]


def token_entry(document: dict[str, Any]) -> dict[str, Any]:
    """Turn one OAuth token response into a stored token entry."""
    expires_in = document.get("expires_in")
    expires_at = None
    if isinstance(expires_in, (int, float)):
        expires_at = (utc_now() + timedelta(seconds=float(expires_in))).isoformat()
    scope = document.get("scope")
    scopes: list[str] = []
    if isinstance(scope, str):
        scopes = [item for item in scope.replace(",", " ").split() if item]
    return {
        "resource_server": document.get("resource_server"),
        "access_token": str(document.get("access_token", "")),
        "token_type": str(document.get("token_type") or "Bearer"),
        "expires_at": expires_at,
        "scopes": scopes,
    }


class OAuthIdentity:
    """Status, tokens and sign-out for a provider whose own sign-in is OAuth."""

    name: str = ""
    title: str = ""

    def __init__(
        self,
        context: IdentityContext,
        *,
        site_id: str | None = None,
        identity_profile: str | None = None,
    ) -> None:
        self.context = context
        self.site_id = site_id
        self.identity_profile = identity_profile
        self.last_revocation: RevocationOutcome | None = None

    def for_site(
        self,
        *,
        site_id: str | None = None,
        profile: str | None = None,
    ) -> OAuthIdentity:
        """Return a view of this provider scoped to ``site_id`` / ``profile``."""
        return type(self)(self.context, site_id=site_id, identity_profile=profile)

    @property
    def entry_name(self) -> str:
        """Return the canonical write key for this identity's current scope."""
        return identity_write_key(self.name, site_id=self.site_id, profile=self.identity_profile)

    @property
    def legacy_entry_name(self) -> str:
        """Return the legacy unscoped keyring entry name."""
        return f"identity:{self.name}"

    @property
    def lookup_keys(self) -> list[str]:
        """Return deterministic lookup keys (site -> profile -> shared)."""
        return identity_keys(self.name, site_id=self.site_id, profile=self.identity_profile)

    def setting(self, key: str, default: str | None = None) -> str | None:
        """Return ``settings[<name>][key]``, then ``CLIO_RELAY_<NAME>_<KEY>``."""
        section = self.context.settings.get(self.name)
        if isinstance(section, dict):
            value = section.get(key)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
            if isinstance(value, str) and value:
                return value
        env = os.environ.get(f"CLIO_RELAY_{self.name.upper()}_{key.upper()}")
        return env or default

    def stored_with_scope(self) -> tuple[str | None, dict[str, Any] | None]:
        """Return ``(matched_key, entry)`` across site -> profile -> shared -> legacy."""
        return self.context.store.get_scoped(
            self.lookup_keys,
            legacy_names=(self.legacy_entry_name,),
        )

    def stored(self) -> dict[str, Any] | None:
        """Return relay's own sign-in, from the keyring or relay's private file."""
        return self.stored_with_scope()[1]

    def _stored_tokens(self) -> list[Token]:
        entry = self.stored() or {}
        found: list[Token] = []
        tokens_value: list[Any] = list(cast(list[Any], entry.get("tokens") or []))
        for item in tokens_value:
            if isinstance(item, dict) and cast(dict[str, Any], item).get("access_token"):
                found.append(
                    Token.model_validate(item).model_copy(
                        update={"source": self.context.store.source}
                    )
                )
        return found

    async def refresh(self) -> bool:
        """Refresh relay's own tokens. Providers with refresh tokens override this."""
        return False

    async def status(self) -> IdentityStatus:
        grant = self.context.grants.read(self.name)
        if grant is not None:
            live = [item.token() for item in grant.tokens if item.token().live()]
            if live:
                expiry = [token.expires_at for token in live if token.expires_at is not None]
                return IdentityStatus(
                    provider=self.name,
                    title=self.title,
                    state="signed_in",
                    source="grant",
                    expires_at=min(expiry) if expiry else None,
                    scopes=sorted({scope for token in live for scope in token.scopes}),
                    detail="from the host's grant file",
                )
        matched_scope, entry_obj = self.stored_with_scope()
        entry = entry_obj or {}
        tokens = self._stored_tokens()
        account = entry.get("account") if isinstance(entry.get("account"), str) else None
        location = self.context.store.credential_location(scope=matched_scope or self.entry_name)
        if not tokens:
            problem = self.context.grants.problem(self.name)
            return IdentityStatus(
                provider=self.name,
                title=self.title,
                state="signed_out",
                detail=problem,
                credential_location=location,
            )
        live = [token for token in tokens if token.live()]
        if not live and entry.get("refresh_token") and await self.refresh():
            live = [token for token in self._stored_tokens() if token.live()]
        expiry = [token.expires_at for token in live if token.expires_at is not None]
        return IdentityStatus(
            provider=self.name,
            title=self.title,
            state="signed_in" if live else "expired",
            source=self.context.store.source,
            account=account,
            expires_at=min(expiry) if expiry else None,
            scopes=sorted({scope for token in (live or tokens) for scope in token.scopes}),
            credential_location=location,
        )

    async def token(self, resource_server: str | None = None) -> Token | None:
        found = self.context.grants.token(self.name, resource_server)
        if found is not None:
            return found
        for attempt in range(2):
            for token in self._stored_tokens():
                if resource_server is not None and token.resource_server != resource_server:
                    continue
                if token.live():
                    return token
            if attempt == 0 and not await self.refresh():
                break
        return None

    async def poll(self, ctx: SignInContext, step: SignInStep) -> SignInResult:
        return SignInResult(state="pending")

    async def callback(self, ctx: SignInContext, params: dict[str, str]) -> SignInResult:
        return SignInResult(state="failed", message="this sign-in takes no callback")

    async def sign_out(self) -> None:
        matched_key, _ = self.stored_with_scope()
        self.context.store.delete(self.entry_name)
        if matched_key and matched_key != self.entry_name:
            self.context.store.delete(matched_key)
        if not self.site_id and not self.identity_profile:
            self.context.store.delete(self.legacy_entry_name)


async def post_form(
    http: httpx.AsyncClient,
    url: str,
    data: dict[str, str],
    *,
    auth: tuple[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    """POST a form and return the status and JSON body. The body is never logged."""
    try:
        if auth is None:
            response = await http.post(url, data=data, headers={"Accept": "application/json"})
        else:
            response = await http.post(
                url, data=data, auth=auth, headers={"Accept": "application/json"}
            )
    except httpx.HTTPError as exc:
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"could not reach {httpx.URL(url).host}: {type(exc).__name__}",
        ) from exc
    try:
        body: object = response.json()
    except ValueError:
        body = {}
    return response.status_code, body if isinstance(body, dict) else {}  # pyright: ignore[reportUnknownVariableType]
