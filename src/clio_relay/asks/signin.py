"""The sign-ins behind URL asks (RL28, RL30).

A URL ask is in one of these modes, chosen when it is made and kept in its
binding:

* ``external``: the adapter gave its own address; relay only waits.
* ``identity``: a provider in the identity table signs the person in (Globus,
  GitHub, TACC). A redirect sign-in returns to ``/relay/asks/callback``; a
  device sign-in is polled here; a pasted code goes in a box on the page.
* ``askpass``: a sign-in registered by the site's adapter runs, and each ssh
  prompt it raises shows on the page.
* ``prompt``: an ssh call that was not under a sign-in raised a prompt.
* ``keyring``: the page takes a password and keeps it in the keyring.
* ``confirm``: the person signs in elsewhere and says so.

None of this sets a time limit on the person.
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from clio_relay.asks import askpass
from clio_relay.asks.askpass import AskpassSession, Prompt
from clio_relay.identity import device
from clio_relay.identity.base import SignInContext, SignInStep
from clio_relay.jobs.records import new_id
from clio_relay.jobs.refusals import Refusal

if TYPE_CHECKING:
    from clio_relay.adapters.hooks import Ask
    from clio_relay.asks.provider import RelayAskProvider

logger = logging.getLogger(__name__)

Mode = Literal["external", "identity", "keyring", "askpass", "prompt", "confirm"]
SignInState = Literal["idle", "running", "checking", "done", "failed"]
MODES: tuple[Mode, ...] = ("external", "identity", "keyring", "askpass", "prompt", "confirm")
# How often a running sign-in reads its ask, to stop once it is declined or cancelled.
_WATCH_S = 0.5


@dataclass
class SignIn:
    """One URL ask's sign-in, in this process's memory."""

    ask_id: str
    mode: Mode
    provider: str
    site: str
    operation_id: str | None
    state: SignInState = "idle"
    message: str | None = None
    step: SignInStep | None = None
    session: AskpassSession | None = None
    tasks: list[asyncio.Task[Any]] = field(default_factory=list["asyncio.Task[Any]"])


def mode_of(ask: Ask) -> Mode:
    """Return the mode a URL ask was made in."""
    value = ask.binding.get("mode")
    if value in MODES:
        return value  # pyright: ignore[reportReturnType]
    return "external" if ask.url and not ask.binding.get("relay_page") else "confirm"


class SignIns:
    """Runs the sign-ins of one provider's URL asks."""

    def __init__(self, owner: RelayAskProvider) -> None:
        self.owner = owner
        self._items: dict[str, SignIn] = {}
        self._listeners: list[Callable[[SignIn], None]] = []
        self._lock = threading.Lock()

    def add_listener(self, listener: Callable[[SignIn], None]) -> None:
        """Register a callback invoked whenever a sign-in's state or prompts change."""
        with self._lock:
            if listener not in self._listeners:
                self._listeners.append(listener)

    def remove_listener(self, listener: Callable[[SignIn], None]) -> None:
        """Unregister a sign-in listener."""
        with self._lock:
            self._listeners = [item for item in self._listeners if item is not listener]

    def _notify(self, item: SignIn) -> None:
        with self._lock:
            listeners = list(self._listeners)
        for listener in listeners:
            try:
                listener(item)
            except Exception:  # noqa: BLE001 - one listener must not block sign-in progress
                logger.debug("sign-in listener failed", exc_info=True)

    def snapshot(self, ask: Ask) -> dict[str, Any] | None:
        """Return a JSON-safe snapshot of an in-process sign-in for ``ask``, if known."""
        with self._lock:
            item = self._items.get(ask.ask_id)
        if item is None:
            return None
        prompts = item.session.open_prompts() if item.session is not None else []
        first = prompts[0] if prompts else None
        return {
            "ask_id": item.ask_id,
            "mode": item.mode,
            "state": item.state,
            "message": item.message,
            "prompt": (
                {"prompt_id": first.prompt_id, "kind": first.kind, "text": first.text}
                if first is not None
                else None
            ),
        }

    def get(self, ask: Ask) -> SignIn:
        """Return an ask's sign-in, made on first use."""
        with self._lock:
            found = self._items.get(ask.ask_id)
            if found is None:
                found = SignIn(
                    ask_id=ask.ask_id,
                    mode=mode_of(ask),
                    provider=str(ask.binding.get("provider", "")),
                    site=ask.site,
                    operation_id=ask.operation_id,
                )
                if ask.completed_at is not None:
                    found.state = "done"
                self._items[ask.ask_id] = found
            return found

    def all(self) -> list[SignIn]:
        """Return every sign-in this process holds."""
        with self._lock:
            return list(self._items.values())

    def _fail(self, item: SignIn, message: str) -> None:
        item.state = "failed"
        item.message = message
        self._notify(item)

    async def complete(self, item: SignIn, answer: dict[str, Any] | None = None) -> None:
        """Run post-sign-in checks in the ``checking`` state, then mark finished."""
        if item.session is not None:
            askpass.broker().forget(item.session)
            item.session = None
        if item.mode == "identity":
            item.state = "checking"
            item.message = None
            self._notify(item)
            try:
                self.owner.after_sign_in(item.provider)
            except Exception as exc:  # noqa: BLE001 - preserve real provider/probe error verbatim
                detail = str(exc).strip()
                self._fail(item, detail or type(exc).__name__)
                return
        item.state = "done"
        item.message = None
        self.owner.finish_url_ask(item.ask_id, answer or {"signed_in": True})
        self._notify(item)

    async def cancel(self, ask_id: str) -> None:
        """Stop an in-flight sign-in immediately and decline any waiting ssh prompts."""
        with self._lock:
            item = self._items.get(ask_id)
        if item is None:
            return
        tasks = list(item.tasks)
        item.tasks.clear()
        if item.session is not None:
            askpass.broker().forget(item.session)
            item.session = None
        if item.state == "running":
            item.state = "failed"
            item.message = "Sign-in cancelled."
        for task in tasks:
            task.cancel()
        self._notify(item)

    # Starting

    async def start(self, ask: Ask) -> None:
        """Start (or restart) an ask's sign-in. Runs on the provider's loop."""
        item = self.get(ask)
        if item.state in ("running", "checking", "done"):
            return
        for task in item.tasks:
            task.cancel()
        item.tasks.clear()
        item.state = "running"
        item.message = None
        self._notify(item)
        if item.mode == "identity":
            await self._start_identity(item)
        elif item.mode == "askpass":
            await self._start_askpass(item)

    def _context(self, item: SignIn) -> SignInContext:
        return SignInContext(
            store=self.owner.token_store(),
            http=self.owner.http(),
            redirect_uri=self.owner.callback_url(),
            step=item.step,
        )

    def _site_profile(self, site_id: str) -> str | None:
        sites = getattr(self.owner.context, "sites", None)
        if sites is None:
            return None
        getter = getattr(sites, "get", None)
        if not callable(getter):
            return None
        entry: Any = getter(site_id)
        profile = getattr(entry, "identity_profile", None)
        return profile if isinstance(profile, str) and profile else None

    def _identity_for(self, item: SignIn) -> Any:
        profile = self._site_profile(item.site)
        return self.owner.identities().for_site(item.provider, profile=profile)

    async def _start_identity(self, item: SignIn) -> None:
        identity = self._identity_for(item)
        if identity is None:
            self._fail(item, f"There is no {item.provider} sign-in set up")
            return
        ctx = self._context(item)
        try:
            step = await identity.begin(ctx)
        except Refusal as refusal:
            self._fail(item, refusal.message)
            return
        item.step = step
        ctx.step = step
        if device.polls(step):
            work = self.owner.runner.spawn(self._poll(item, ctx))
            item.tasks.append(work)
            item.tasks.append(self.owner.runner.spawn(self._watch(item, work)))

    async def _poll(self, item: SignIn, ctx: SignInContext) -> None:
        identity = self._identity_for(item)
        step = item.step
        if identity is None or step is None:
            return

        def new_step(fresh: SignInStep) -> None:
            item.step = fresh
            item.message = "The code expired, so a new one was asked for."

        def error(refusal: Refusal) -> None:
            item.message = refusal.message

        try:
            result = await device.follow(
                identity,
                ctx,
                step,
                running=lambda: item.state == "running",
                on_new_step=new_step,
                on_error=error,
            )
        except Refusal as refusal:
            self._fail(item, refusal.message)
            return
        if result is None:
            return
        if result.state == "done":
            await self.complete(item)
        else:
            self._fail(item, result.message or "the sign-in did not finish")

    async def _start_askpass(self, item: SignIn) -> None:
        start = askpass.starter(item.site)
        if start is None:
            self._fail(item, f"There is no way to start a sign-in to {item.site}")
            return
        session = askpass.broker().new_session(item.site, item.operation_id)
        session.ask_id = item.ask_id
        item.session = session
        env = askpass.environment_for(session, self.owner.context.state_dir)
        work = self.owner.runner.spawn(self._run_starter(item, start, env))
        item.tasks.append(work)
        item.tasks.append(self.owner.runner.spawn(self._watch(item, work)))

    def _ended(self, item: SignIn) -> str | None:
        """Return why the sign-in must not go on, or ``None`` while its ask is open.

        The stored ask is read, so a decline or cancel from any path counts: the
        page, the client's elicitation, ``clio-relay asks``, or the operation's
        cancel, in this process or another.
        """
        ask = self.owner.context.asks.get(item.ask_id)
        if ask is None:
            return "its ask is gone"
        if ask.state in ("declined", "cancelled"):
            return f"the sign-in was {ask.state}"
        if item.operation_id is not None:
            record = self.owner.operations().get(item.operation_id)
            if record is not None and record.state.final:
                return f"operation {item.operation_id} ended"
        return None

    async def _watch(self, item: SignIn, work: asyncio.Task[Any]) -> None:
        """Cancel the starter once the sign-in's ask or operation has ended."""
        while not work.done():
            try:
                why = await asyncio.to_thread(self._ended, item)
            except Exception:  # noqa: BLE001 - a store that can't be read now is read again
                logger.debug(
                    "reading the ask of the sign-in to %s failed", item.site, exc_info=True
                )
                why = None
            if why is not None:
                logger.info("the sign-in to %s stops: %s", item.site, why)
                item.state = "failed"
                item.message = f"The sign-in was stopped: {why}."
                work.cancel()
                return
            await asyncio.sleep(_WATCH_S)

    async def _run_starter(self, item: SignIn, start: askpass.Starter, env: dict[str, str]) -> None:
        try:
            await start(env)
        except asyncio.CancelledError:
            if item.session is not None:
                askpass.broker().forget(item.session)
                item.session = None
            raise
        except Refusal as refusal:
            self._fail(item, refusal.message)
        except Exception as exc:
            logger.exception("the sign-in to %s failed", item.site)
            detail = str(exc).strip()
            reason = f"{type(exc).__name__}: {detail}" if detail else type(exc).__name__
            self._fail(item, f"the sign-in failed: {reason}")
        else:
            await self.complete(item)
            return
        if item.session is not None:
            askpass.broker().forget(item.session)
            item.session = None

    # Answers from the page

    async def callback(self, params: dict[str, str]) -> SignIn | None:
        """Finish the redirect sign-in whose OAuth state matches."""
        wanted = params.get("state", "")
        if not wanted:
            return None
        for item in self.all():
            step = item.step
            if item.mode != "identity" or step is None or item.state != "running":
                continue
            if hmac.compare_digest(str(step.data.get("state", "")), wanted):
                await self._finish_identity(item, params)
                return item
        return None

    async def code(self, ask: Ask, code: str) -> None:
        """Finish a sign-in with a code the person pasted."""
        item = self.get(ask)
        if item.mode != "identity" or item.step is None or item.state != "running":
            return
        await self._finish_identity(item, {"code": code})

    async def _finish_identity(self, item: SignIn, params: dict[str, str]) -> None:
        identity = self._identity_for(item)
        if identity is None:
            self._fail(item, f"There is no {item.provider} sign-in set up")
            return
        try:
            result = await identity.callback(self._context(item), params)
        except Refusal as refusal:
            self._fail(item, refusal.message)
            return
        if result.state == "done":
            await self.complete(item)
        elif result.state == "failed":
            self._fail(item, result.message or "the sign-in did not finish")

    async def secret(self, ask: Ask, value: str) -> None:
        """Keep a password the person typed, for a keyring ask."""
        item = self.get(ask)
        name = item.provider.removeprefix("keyring:")
        profile = self._site_profile(item.site)
        try:
            self.owner.token_store().set_secret(name, value, profile=profile)
        except Refusal as refusal:
            self._fail(item, refusal.message)
            return
        await self.complete(item, {"stored": name})

    async def prompt(self, ask: Ask, prompt_id: str, value: str | None) -> bool:
        """Answer (or, with ``None``, refuse) one ssh prompt on an ask's page."""
        item = self.get(ask)
        session = item.session
        if session is None:
            return False
        done = session.decline(prompt_id) if value is None else session.answer(prompt_id, value)
        if item.mode == "prompt" and done and not session.open_prompts():
            item.state = "done"
            self.owner.finish_url_ask(item.ask_id, {"answered": session.answered_count})
        if done:
            self._notify(item)
        return done

    async def confirm(self, ask: Ask) -> None:
        """The person says they finished signing in elsewhere."""
        await self.complete(self.get(ask))

    # Prompts from ssh calls that were not under a sign-in

    def on_prompt(self, session: AskpassSession, prompt: Prompt) -> None:
        """Give a prompt a sign-in item and notify listeners. Called on the broker's thread."""
        if session.ask_id is not None:
            with self._lock:
                item = self._items.get(session.ask_id)
            if item is not None and item.state != "done":
                self._notify(item)
                return
        ask_id = new_id("ask")
        ask = self.owner.store_url_ask(
            ask_id=ask_id,
            site=session.site,
            operation_id=session.operation_id,
            message=f"{session.title or session.site} is asking for a sign-in.",
            binding={"provider": "ssh", "mode": "prompt", "relay_page": True},
        )
        created = SignIn(
            ask_id=ask_id,
            mode="prompt",
            provider="ssh",
            site=session.site,
            operation_id=session.operation_id,
            state="running",
            session=session,
        )
        with self._lock:
            self._items[ask_id] = created
        session.ask_id = ask.ask_id
        logger.info("an ssh prompt for %s waits on ask %s", session.site, ask.ask_id)
        self._notify(created)

    def close(self) -> None:
        """Refuse every open ssh prompt. The runner cancels the tasks."""
        for item in self.all():
            item.state = "failed" if item.state == "running" else item.state
            if item.session is not None:
                askpass.broker().forget(item.session)
