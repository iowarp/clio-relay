"""The TACC identity (RL48): the Tapis device code grant, kept in relay's store.

The person signs in on TACC's own ``https`` page, never on relay's. Relay asks
the Tapis authenticator for a device code (``authenticator.generate_device_code``),
shows the person the verification address and the short user code, and polls
``authenticator.create_token`` until the tokens arrive. The device code and the
tokens are kept in relay's one store (the operating system's keyring, or relay's
private file when there is no usable keyring) and are never shown, logged or
returned to the model. The user code is meant to be read by the person
(RFC 8628) and is not a secret.

Relay refreshes the access token on its own with the refresh grant, which needs
the OAuth client's key. When the refresh is refused, the identity is signed
out and the next call asks again.

This module implements the provider interface in ``clio_relay.identity`` and
keeps its record in :class:`clio_relay.identity.store.TokenStore`.
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, cast

from pydantic import BaseModel, Field, SecretStr

from clio_relay.identity.base import (
    IdentityContext,
    IdentityState,
    IdentityStatus,
    SignInContext,
    SignInResult,
    SignInStep,
    Token,
)
from clio_relay.identity.store import TokenStore
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.secrets import tacc_keys, tacc_write_key

PROVIDER = "tacc"
TITLE = "TACC"
DEFAULT_BASE_URL = "https://tacc.tapis.io"
DEFAULT_TENANT = "tacc"
# Relay's OAuth client in the tacc tenant (owner blocker O4). Until it exists the
# id and key come from the settings or from CLIO_RELAY_TACC_CLIENT_ID and _KEY.
SHIPPED_CLIENT_ID: str | None = None
SHIPPED_CLIENT_KEY: str | None = None
# RFC 8628 default. The Tapis authenticator sends no interval.
DEFAULT_POLL_S = 5.0
# The authenticator keeps a device code for 600 s (DeviceCode.CODE_TTL).
DEFAULT_DEVICE_CODE_S = 600.0


class MemoryStore(TokenStore):
    """Relay's one store, held in this process's memory, for tests."""

    def __init__(self) -> None:
        super().__init__("memory")


def default_store() -> TokenStore:
    """Relay's one store: the keyring, its private file, or memory for tests (RL28)."""
    if os.environ.get("CLIO_RELAY_KEYRING") == "memory":
        return MemoryStore()
    return TokenStore()


# Settings and the stored record.


class TaccSettings(BaseModel):
    """Which tenant to sign in to, and relay's OAuth client there."""

    base_url: str = DEFAULT_BASE_URL
    tenant_id: str = DEFAULT_TENANT
    client_id: str | None = None
    client_key: SecretStr | None = None
    refresh_margin_s: float = Field(default=300.0, ge=0)

    @classmethod
    def resolve(cls, settings: Any = None, **overrides: Any) -> TaccSettings:
        """Read the ``tacc`` section of relay's settings, then the environment."""
        values: dict[str, Any] = {}
        section = _section(settings)
        values.update({key: value for key, value in section.items() if value is not None})
        env = {
            "base_url": os.environ.get("CLIO_RELAY_TACC_BASE_URL"),
            "tenant_id": os.environ.get("CLIO_RELAY_TACC_TENANT_ID"),
            "client_id": os.environ.get("CLIO_RELAY_TACC_CLIENT_ID"),
            "client_key": os.environ.get("CLIO_RELAY_TACC_CLIENT_KEY"),
        }
        values.update({key: value for key, value in env.items() if value})
        values.setdefault("client_id", SHIPPED_CLIENT_ID)
        values.setdefault("client_key", SHIPPED_CLIENT_KEY)
        values.update({key: value for key, value in overrides.items() if value is not None})
        return cls.model_validate(values)


def _section(settings: Any) -> dict[str, Any]:
    if settings is None:
        return {}
    for path in (("tacc",), ("identities", "tacc")):
        node: Any = settings
        for part in path:
            if isinstance(node, Mapping):
                node = cast(Mapping[str, Any], node).get(part)
            else:
                node = getattr(node, part, None)
            if node is None:
                break
        if isinstance(node, BaseModel):
            return node.model_dump()
        if isinstance(node, Mapping):
            return dict(cast(Mapping[str, Any], node))
    return {}


class PendingCode(BaseModel):
    """A device code the person has not finished with yet."""

    device_code: str
    user_code: str
    verification_uri: str
    expires_at: float
    interval_s: float = DEFAULT_POLL_S
    next_poll_at: float = 0.0


class TaccRecord(BaseModel):
    access_token: str | None = None
    access_expires_at: float | None = None
    refresh_token: str | None = None
    refresh_expires_at: float | None = None
    account: str | None = None
    pending: PendingCode | None = None


def jwt_claims(token: str) -> dict[str, Any]:
    """Read a JWT's claims without checking its signature. Only for ``exp`` and the user."""
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        claims: object = json.loads(base64.urlsafe_b64decode(payload))
    except (IndexError, ValueError):
        return {}
    return cast(dict[str, Any], claims) if isinstance(claims, dict) else {}


def _seconds(value: Any, default: float) -> float:
    """Tapis sends ``expires_in`` as seconds, or for a device code as a date.

    A date is turned into the seconds left from now on the wall clock.
    """
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str) and value.strip().isdigit():
        return float(value)
    if isinstance(value, str) and value.strip():
        when: datetime | None = None
        with contextlib.suppress(TypeError, ValueError, IndexError):
            when = parsedate_to_datetime(value)
        if when is None:
            with contextlib.suppress(ValueError):
                when = datetime.fromisoformat(value.strip())
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=UTC)
            return max(0.0, when.timestamp() - time.time())
    return default


class TaccIdentity:
    """The ``tacc`` identity provider."""

    name = PROVIDER
    title = TITLE

    def __init__(
        self,
        context: IdentityContext | None = None,
        *,
        settings: TaccSettings | None = None,
        store: TokenStore | None = None,
        clock: Callable[[], float] = time.time,
        site_id: str | None = None,
        identity_profile: str | None = None,
    ) -> None:
        self._context = context
        context_store: Any = getattr(context, "store", None)
        self.settings = settings or TaccSettings.resolve(getattr(context, "settings", None))
        if store is not None:
            self.store: TokenStore = store
        elif isinstance(context_store, TokenStore):
            self.store = context_store
        else:
            self.store = default_store()
        self.clock = clock
        self.site_id = site_id
        self.identity_profile = identity_profile
        self._legacy_key = f"{PROVIDER}:{self.settings.base_url.rstrip('/')}"
        self.key = tacc_write_key(
            self.settings.base_url,
            site_id=self.site_id,
            profile=self.identity_profile,
        )

    def for_site(
        self,
        *,
        site_id: str | None = None,
        profile: str | None = None,
    ) -> TaccIdentity:
        """Return a TACC identity scoped to ``site_id`` and/or ``profile``."""
        return TaccIdentity(
            self._context,
            settings=self.settings,
            store=self.store,
            clock=self.clock,
            site_id=site_id,
            identity_profile=profile,
        )

    # the stored record

    def _load_with_scope(self) -> tuple[str | None, TaccRecord]:
        matched_key, raw = self.store.get_scoped(
            tacc_keys(
                self.settings.base_url,
                site_id=self.site_id,
                profile=self.identity_profile,
            ),
            legacy_names=(self._legacy_key,),
        )
        if not raw:
            return matched_key, TaccRecord()
        try:
            return matched_key, TaccRecord.model_validate(raw)
        except ValueError:
            return matched_key, TaccRecord()

    def _load(self) -> TaccRecord:
        return self._load_with_scope()[1]

    def _save(self, record: TaccRecord, *, key: str | None = None) -> None:
        target = key or self.key
        if record == TaccRecord():
            self.store.delete(target)
        else:
            self.store.set(target, record.model_dump(mode="json"))

    def _client(self, access_token: str | None = None) -> Any:
        from clio_relay.adapters.tapis.client import make_client

        return make_client(self.settings.base_url, self.settings.tenant_id, access_token)

    def _client_id(self) -> str:
        if not self.settings.client_id:
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                "There is no OAuth client for the TACC tenant yet. Create one with your "
                "TACC account (the Tapis guide, 'your OAuth client', shows how) and "
                "set CLIO_RELAY_TACC_CLIENT_ID and CLIO_RELAY_TACC_CLIENT_KEY",
                provider=PROVIDER,
            )
        return self.settings.client_id

    def _store_tokens(self, record: TaccRecord, result: Any) -> TaccRecord:
        now = self.clock()
        data = cast(dict[str, Any], result or {})
        access = cast(dict[str, Any], data.get("access_token") or {})
        refresh = cast(dict[str, Any], data.get("refresh_token") or {})
        token = str(access.get("access_token") or "")
        claims = jwt_claims(token)
        expires = claims.get("exp")
        record.access_token = token
        record.access_expires_at = (
            float(expires)
            if isinstance(expires, int | float)
            else now + _seconds(access.get("expires_in"), 4 * 3600)
        )
        record.account = str(claims.get("tapis/username") or record.account or "") or None
        if refresh.get("refresh_token"):
            record.refresh_token = str(refresh["refresh_token"])
            refresh_exp = jwt_claims(record.refresh_token).get("exp")
            refresh_in = refresh.get("expires_in")
            if isinstance(refresh_exp, int | float):
                record.refresh_expires_at = float(refresh_exp)
            else:
                record.refresh_expires_at = (
                    now + _seconds(refresh_in, 0) if refresh_in is not None else None
                )
        record.pending = None
        return record

    # the provider interface

    async def status(self) -> IdentityStatus:
        matched_scope, record = self._load_with_scope()
        scope = matched_scope or self.key
        now = self.clock()
        if record.access_token is None:
            return IdentityStatus(provider=PROVIDER, title=TITLE, state="signed_out").with_store(
                self.store, scope=scope
            )
        expires = record.access_expires_at
        live = expires is not None and expires > now
        state: IdentityState = "signed_in" if live or self._can_refresh(record) else "expired"
        return IdentityStatus(
            provider=PROVIDER,
            title=TITLE,
            state=state,
            source=self.store.source,
            account=record.account,
            expires_at=None if expires is None else datetime.fromtimestamp(expires, UTC),
        ).with_store(self.store, scope=scope)

    def _can_refresh(self, record: TaccRecord) -> bool:
        if not record.refresh_token or self.settings.client_key is None:
            return False
        return record.refresh_expires_at is None or record.refresh_expires_at > self.clock()

    async def token(self, resource_server: str | None = None) -> Token | None:
        """Return a live access token, refreshing it first when it is close to expiry."""
        matched_key, record = self._load_with_scope()
        if record.access_token is None:
            return None
        now = self.clock()
        expires = record.access_expires_at or 0.0
        if expires - now <= self.settings.refresh_margin_s:
            if self._can_refresh(record):
                record = await self._refresh(record, target_key=matched_key)
                if record.access_token is None:
                    return None
            elif expires <= now:
                return None
        assert record.access_token is not None
        return Token(
            resource_server=resource_server,
            access_token=SecretStr(record.access_token),
            expires_at=(
                None
                if record.access_expires_at is None
                else datetime.fromtimestamp(record.access_expires_at, UTC)
            ),
        )

    async def _refresh(self, record: TaccRecord, *, target_key: str | None = None) -> TaccRecord:
        from clio_relay.adapters.tapis.client import TapisCallError, acall

        assert self.settings.client_key is not None
        try:
            result = await acall(
                self._client(),
                "authenticator",
                "create_token",
                grant_type="refresh_token",
                refresh_token=record.refresh_token,
                client_id=self._client_id(),
                client_key=self.settings.client_key.get_secret_value(),
            )
        except TapisCallError as exc:
            if exc.status is None or exc.status >= 500:
                raise exc.refusal(RefusalReason.UNREACHABLE, provider=PROVIDER) from None
            # The refresh token was refused: sign out the scope where it lived.
            self._save(TaccRecord(pending=record.pending), key=target_key)
            return TaccRecord()
        fresh = self._store_tokens(record, result)
        self._save(fresh, key=target_key)
        return fresh

    async def access_token(self) -> str | None:
        """Return the access token text, for relay's own Tapis client only."""
        found = await self.token()
        return None if found is None else found.access_token.get_secret_value()

    def lifetimes(self) -> dict[str, Any]:
        """When each stored token was issued and expires, from its claims. No token text."""
        record = self._load()

        def times(token: str | None, expires_at: float | None) -> dict[str, Any] | None:
            if token is None:
                return None
            claims = jwt_claims(token)
            issued = claims.get("iat")
            now = self.clock()
            out: dict[str, Any] = {
                "issued_at": issued,
                "expires_at": expires_at,
                "remaining_s": None if expires_at is None else round(expires_at - now),
                "lifetime_s": (
                    expires_at - issued
                    if isinstance(issued, int | float) and expires_at is not None
                    else None
                ),
            }
            return out

        return {
            "account": record.account,
            "access": times(record.access_token, record.access_expires_at),
            "refresh": times(record.refresh_token, record.refresh_expires_at),
            "can_refresh": self._can_refresh(record),
        }

    async def refresh_now(self) -> bool:
        """Refresh the access token now, whatever its expiry. True when a new one arrived."""
        matched_key, record = self._load_with_scope()
        if not self._can_refresh(record):
            return False
        before = record.access_token
        fresh = await self._refresh(record, target_key=matched_key)
        return fresh.access_token is not None and fresh.access_token != before

    def pending(self) -> PendingCode | None:
        pending = self._load().pending
        if pending is not None and pending.expires_at <= self.clock():
            return None
        return pending

    async def begin(self, ctx: SignInContext | None = None) -> SignInStep:
        """Ask the authenticator for a device code, or reuse the one still open."""
        from clio_relay.adapters.tapis.client import TapisCallError, acall

        pending = self.pending()
        if pending is None:
            client_id = self._client_id()
            try:
                result = await acall(
                    self._client(), "authenticator", "generate_device_code", client_id=client_id
                )
            except TapisCallError as exc:
                if exc.status == 400 and "invalid client" in exc.message.lower():
                    raise Refusal(
                        RefusalReason.INVALID_CONFIG,
                        f"TACC has no OAuth client {client_id}. Create one with your TACC "
                        "account (the tapis adapter page, 'your OAuth client', shows how) "
                        "and set CLIO_RELAY_TACC_CLIENT_ID and CLIO_RELAY_TACC_CLIENT_KEY",
                        provider=PROVIDER,
                        tapis_operation=exc.operation,
                        tapis_status=exc.status,
                        tapis_message=exc.message,
                    ) from None
                raise exc.refusal(RefusalReason.UNREACHABLE, provider=PROVIDER) from None
            data = cast(dict[str, Any], result or {})
            now = self.clock()
            pending = PendingCode(
                device_code=str(data["device_code"]),
                user_code=str(data["user_code"]),
                verification_uri=str(data["verification_uri"]),
                expires_at=now + _seconds(data.get("expires_in"), DEFAULT_DEVICE_CODE_S),
                interval_s=DEFAULT_POLL_S,
                next_poll_at=now + DEFAULT_POLL_S,
            )
            record = self._load()
            record.pending = pending
            self._save(record)
        return self.step(pending)

    def step(self, pending: PendingCode) -> SignInStep:
        return SignInStep(
            url=pending.verification_uri,
            relay_page=False,
            display={"user_code": pending.user_code},
            poll_interval_s=pending.interval_s,
            expires_at=datetime.fromtimestamp(pending.expires_at, UTC),
        )

    @staticmethod
    def message(step: SignInStep) -> str:
        """The ask's text. The user code is for the person to type (RFC 8628), not a secret."""
        code = step.display.get("user_code", "")
        return (
            f"Sign in to {TITLE}. Open the TACC page, enter the code {code} "
            "and sign in with your TACC account."
        )

    async def poll(
        self,
        ctx: SignInContext | None = None,
        step: SignInStep | None = None,
        *,
        force: bool = False,
    ) -> SignInResult:
        """Ask once whether the person finished.

        It never asks sooner than the interval, unless ``force``: the person
        has just said they finished, which happens once per ask.
        """
        from clio_relay.adapters.tapis.client import TapisCallError, acall

        matched_key, record = self._load_with_scope()
        pending = record.pending
        now = self.clock()
        if pending is None:
            if record.access_token is not None:
                return SignInResult(state="done", message="signed in")
            return SignInResult(state="failed", message="no sign-in is in progress")
        if pending.expires_at <= now:
            return self._expired(record, target_key=matched_key)
        if now < pending.next_poll_at and not force:
            return SignInResult(state="pending", message="waiting for the TACC sign-in")
        pending.next_poll_at = now + pending.interval_s
        self._save(record, key=matched_key)
        try:
            result = await acall(
                self._client(),
                "authenticator",
                "create_token",
                grant_type="device_code",
                device_code=pending.device_code,
                client_id=self._client_id(),
            )
        except TapisCallError as exc:
            text = exc.message.lower()
            if exc.status is None or exc.status >= 500:
                return SignInResult(state="pending", message="TACC did not answer; still waiting")
            if "slow_down" in text or "slow down" in text:
                pending.interval_s += 5.0
                pending.next_poll_at = now + pending.interval_s
                self._save(record, key=matched_key)
                return SignInResult(state="slow_down", message="waiting for the TACC sign-in")
            if "not ready" in text or "authorization_pending" in text:
                return SignInResult(state="pending", message="waiting for the TACC sign-in")
            if "expired" in text:
                return self._expired(record, target_key=matched_key)
            record.pending = None
            self._save(record, key=matched_key)
            return SignInResult(state="failed", message=f"TACC refused the sign-in: {exc.message}")
        self._save(self._store_tokens(record, result))
        return SignInResult(state="done", message="signed in to TACC")

    def _expired(self, record: TaccRecord, *, target_key: str | None = None) -> SignInResult:
        """Drop the dead code. Relay then calls ``begin`` for a new one on the same ask."""
        record.pending = None
        self._save(record, key=target_key)
        return SignInResult(state="expired", message="the TACC code expired; a new one is needed")

    async def callback(self, ctx: SignInContext | None, params: Mapping[str, str]) -> SignInResult:
        return SignInResult(state="failed", message="the TACC sign-in uses a device code")

    async def sign_out(self) -> None:
        """Revoke the tokens where Tapis allows it, then forget them."""
        from clio_relay.adapters.tapis.client import TapisCallError, acall

        matched_key, record = self._load_with_scope()
        for token in (record.access_token, record.refresh_token):
            if not token:
                continue
            with contextlib.suppress(TapisCallError):
                await acall(self._client(), "authenticator", "revoke_token", token=token)
        self.store.delete(self.key)
        if matched_key and matched_key != self.key:
            self.store.delete(matched_key)
        if not self.site_id and not self.identity_profile:
            self.store.delete(self._legacy_key)


def create(context: IdentityContext | None = None) -> TaccIdentity:
    """The factory W6's provider table calls."""
    return TaccIdentity(context)


__all__ = [
    "IdentityContext",
    "IdentityStatus",
    "MemoryStore",
    "PendingCode",
    "SignInContext",
    "SignInResult",
    "SignInStep",
    "TaccIdentity",
    "TaccSettings",
    "Token",
    "TokenStore",
    "create",
    "default_store",
    "jwt_claims",
]
