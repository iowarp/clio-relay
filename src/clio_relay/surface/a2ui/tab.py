"""The Compute page: one resource, its app-only action tools, and how they run (RL31-RL33).

CLIO reads :data:`TAB_URI` when the person opens Compute in its left bar and
renders the A2UI it returns. Each control calls one of the page's tools with the
single-use token it carries. The tools are listed only to a client that declared
A2UI, always as app-only (``_meta.ui.visibility: ["app"]``), so a host keeps them
from the model and a client without A2UI sees relay's five verbs and nothing else
(LQ1). What each action does is in :mod:`clio_relay.surface.a2ui.actions`.

Every action goes through the same site store and ``site_added`` hook the CLI
uses, so the page can do nothing the command line cannot.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import logging
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Annotated, Any, cast

import mcp_types
from fastmcp import Context, FastMCP
from fastmcp.apps import AppConfig
from fastmcp.resources import ResourceContent, ResourceResult
from fastmcp.server.dependencies import get_context
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from pydantic import Field as PydanticField

from clio_relay import catalog
from clio_relay.adapters import registry
from clio_relay.asks.pages import outcome
from clio_relay.asks.signin import mode_of
from clio_relay.identity.probe import load as load_probes
from clio_relay.identity.probe import probes_file, try_site
from clio_relay.identity.store import keyring_usable
from clio_relay.jobs.records import write_json_atomic
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.a2ui import adding, cards, i18n, protocol, surfaces, table
from clio_relay.surface.a2ui.actions import Handler, Outcome, TabActions
from clio_relay.surface.a2ui.dialog_actions import DIALOG_PATHS, TEST_TIMEOUT_S
from clio_relay.surface.a2ui.forms import Form, form
from clio_relay.surface.a2ui.protocol import (
    COMPUTE_REDESIGN,
    MIME_TYPE,
    RELAY_CATALOG_ID,
    TABLE_PICKER,
    A2UIClient,
    Message,
    a2ui_client,
    downgrade_v0911,
    embedded,
    request_locale,
)
from clio_relay.surface.a2ui.site_details import facts_file, load_site_facts
from clio_relay.surface.a2ui.surfaces import (
    ADD_DIALOG,
    ADD_SURFACE,
    SIGN_IN_DIALOG,
    SITES_SURFACE,
    SiteView,
    TabState,
)
from clio_relay.surface.a2ui.surfaces import defaults_state as _defaults_state
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.tool_meta import ANNOTATIONS, PAGE_ONLY, TITLES
from clio_relay.surface.a2ui.values import as_dict, pointer
from clio_relay.surface.changes import ServerChanges
from clio_relay.surface.describing import site_status
from clio_relay.surface.skills import skill_link

if TYPE_CHECKING:
    from clio_relay.adapters.base import BaseAdapter
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

TAB_URI = "a2ui://clio-relay/compute"
WATCH_INTERVAL_S = 0.5
TEST_CANCEL_POLL_S = 0.2
"""How often an in-flight Add site test checks shared tab state for cross-process Stop/Close."""
LIVE_INTERVAL_S = 30.0
"""How often the page reads its sites' live state again while a client hears changes."""
READ_BUDGET_S = 0.25
"""How long a read waits for the sites' live state before showing what it last knew."""
STALE_S = 2 * LIVE_INTERVAL_S
"""Past this age a site's stored view shows as last known, not as its state now."""
SITE_READ_S = 90.0
"""How long one live read of a site may take before the page says relay could not read it."""

CHECKING = {"state": "checking"}
"""The status of a site relay has never read and is reading now."""

# The parts of a site's view that are not the site entry or its last test.
_KNOWN_FIELDS = (
    "status",
    "identity",
    "skill",
    "reviewed",
    "system_id",
    "has_system_id",
    "host_sign_in",
    "seen_at",
)


TOAST_META = "io.iowarp/toast"
"""The result ``_meta`` key of the toast a host shows for an action: message, tone, undo."""


def _fingerprint(site: SiteEntry) -> str:
    """Return what identifies the entry a site's view was read from."""
    return hashlib.sha256(site.model_dump_json().encode()).hexdigest()[:16]


_LIVE_STATES = frozenset({"ready", "needs_sign_in"})
"""The states a live read and a test both report: whether relay reaches the site signed in."""
_REACH_STATES = _LIVE_STATES | {"unreachable"}
"""A test's findings about reaching the site, which a later live read answers."""


def _stale(view: SiteView) -> bool:
    """Whether a stored view is too old to show as the site's state now."""
    if view.status.get("state") == CHECKING["state"]:
        return False
    try:
        seen = datetime.fromisoformat(str(view.seen_at))
    except ValueError:  # a view stored before relay kept when it saw it
        return True
    return (datetime.now(UTC) - seen).total_seconds() > STALE_S


def _last_known_status(view: SiteView) -> dict[str, Any]:
    """Show an old stored status as last known while relay reads the site again."""
    status: dict[str, Any] = {"state": CHECKING["state"], "last_state": view.status.get("state")}
    if view.seen_at:
        status["seen_at"] = view.seen_at
    if view.status.get("provider"):
        status["provider"] = view.status["provider"]
    return status


def _last_test(
    status: dict[str, Any],
    probe: Any,
    site: SiteEntry | None = None,
    seen_at: str | None = None,
) -> dict[str, Any] | None:
    """Return the last test's result unless it belongs to another config or was superseded.

    A test recorded before an edit or protocol switch carries a different entry
    fingerprint and is dropped. A test that found the site ready is outdated once a
    live read finds it needing a sign-in. A test that found an SSH site unreachable
    stays even though SSH's local status check reports ready without touching the network.
    """
    if not isinstance(probe, dict):
        return None
    test = cast(dict[str, Any], probe)
    if site is not None:
        recorded_fp = test.get("fingerprint")
        if recorded_fp and recorded_fp != _fingerprint(site):
            return None
        recorded_adapter = test.get("adapter")
        if recorded_adapter and recorded_adapter != site.adapter:
            return None
    live = str(status.get("state", ""))
    found = str(test.get("state", ""))
    if live == "needs_sign_in" and found == "ready":
        return None
    if live in _LIVE_STATES and found in _REACH_STATES and found != live:
        if site is not None and site.adapter == "ssh":
            return test
        if seen_at and test.get("at"):
            try:
                if datetime.fromisoformat(str(test["at"])) >= datetime.fromisoformat(str(seen_at)):
                    return test
            except ValueError:
                pass
        return None
    return test


def _reconcile_probe(view: SiteView, probe: Any) -> SiteView:
    """Attach the last test if still current, and never show Ready beside a failed test."""
    kept = _last_test(view.status, probe, view.site, view.seen_at)
    status = view.status
    if kept is not None and status.get("state") == "ready":
        found = str(kept.get("state", ""))
        if found == "needs_sign_in":
            status = {
                "state": "needs_sign_in",
                "provider": str(kept.get("provider") or view.site.adapter),
                **({"detail": str(kept["detail"])} if kept.get("detail") else {}),
            }
        elif found == "unreachable":
            status = {
                "state": "unavailable",
                **({"detail": str(kept["detail"])} if kept.get("detail") else {}),
            }
    return replace(view, status=status, probe=kept)


class ComputeTab(TabActions):
    """The page's state, rendering and actions for one relay server."""

    def __init__(self, service: RelayService, changes: ServerChanges) -> None:
        self.service = service
        self.changes = changes
        home = service.paths.state_dir / "a2ui"
        self.tokens = ActionTokens(home / "tokens")
        self.state = TabState()
        self._state_file = home / "compute-tab.json"
        self._lock = asyncio.Lock()
        self._seen: str | None = None
        self._watching: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._views_file = home / "compute-views.json"
        self._forms: tuple[tuple[str, ...], dict[str, Form]] | None = None
        # Each site's last read view, by id, with the fingerprint of the entry it read.
        self._known: dict[str, tuple[str, SiteView]] | None = None
        self._reading: dict[str, tuple[str, asyncio.Task[SiteView]]] = {}
        self._shown: dict[str, SiteView] = {}
        self._announcing: asyncio.Task[None] | None = None
        self._late: set[asyncio.Task[SiteView]] = set()
        self._identity_locks: dict[str, asyncio.Lock] = {}
        self._test_gen = 0
        self._test_task: asyncio.Task[Any] | None = None
        self._testing_line = ""
        signins = getattr(service.ask_provider, "signins", None)
        add_listener = getattr(signins, "add_listener", None)
        if callable(add_listener):
            add_listener(self._on_sign_in_change)

    def _on_sign_in_change(self, item: Any) -> None:
        """Bridge in-process SSH sign-in transitions from the provider thread to the tab."""
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        site_id = str(getattr(item, "site", "") or "")
        ask_id = str(getattr(item, "ask_id", "") or "")
        state = str(getattr(item, "state", "") or "")
        if not site_id or not ask_id:
            return
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._schedule_sign_in_event, site_id, ask_id, state)

    def _schedule_sign_in_event(self, site_id: str, ask_id: str, state: str) -> None:
        asyncio.get_running_loop().create_task(self._handle_sign_in_event(site_id, ask_id, state))

    async def _handle_sign_in_event(self, site_id: str, ask_id: str, state: str) -> None:
        resume_add = False
        if state == "done":
            async with self._lock:
                await asyncio.to_thread(self._load_state)
                changed = False
                if self.state.add.get("sign_in_ask") == ask_id:
                    self.state.add.pop("sign_in_ask", None)
                    self.state.add.pop("sign_in", None)
                    draft = as_dict(self.state.add.get("draft"))
                    draft["detected_interactive"] = True
                    self.state.add["draft"] = draft
                    resume_add = self.state.dialog == ADD_DIALOG
                    changed = True
                if self.state.sign_ins.get(site_id) == ask_id:
                    self.state.sign_ins.pop(site_id, None)
                    changed = True
                if self.state.dialog == SIGN_IN_DIALOG + site_id:
                    self.state.dialog = ""
                    changed = True
                self.state.sign_in_status.pop(site_id, None)
                self.state.links.pop(site_id, None)
                if self._known is not None:
                    self._known.pop(site_id, None)
                self._reading.pop(site_id, None)
                await self._clear_probe(site_id)
                if changed:
                    if not resume_add:
                        site = self._site(site_id)
                        title = site.title if site is not None else site_id
                        self.state.notice = f"Connected to {title}."
                    await asyncio.to_thread(self._save_state)
                    self._seen = await asyncio.to_thread(self._snapshot)
            if resume_add:
                await self._resume_add_test()
                return
            await self.views(READ_BUDGET_S, again=True)
        await self.changes.resource_updated(TAB_URI)

    async def _resume_add_test(self) -> None:
        """Re-run Step 3 Test automatically once an inline SSH sign-in succeeds."""
        async with self._lock:
            await asyncio.to_thread(self._load_state)
            if self.state.dialog != ADD_DIALOG:
                return
            draft = as_dict(self.state.add.get("draft"))
        handler = await self.test_first("add", draft)
        async with self._lock:
            await asyncio.to_thread(self._load_state)
            await handler("add", draft)
            await asyncio.to_thread(self._save_state)
            self._seen = await asyncio.to_thread(self._snapshot)
        await self.changes.resource_updated(TAB_URI)

    # What the tab remembers, shared by every relay process serving it

    def _load_state(self) -> None:
        try:
            data = json.loads(self._state_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            data = None
        self.state = TabState.from_dict(data)
        try:
            defaults = self.service.sites.defaults()
        except Refusal:  # an unreadable defaults file reads as relay's own defaults
            return
        self.state.defaults = _defaults_state(defaults)

    def _save_state(self) -> None:
        write_json_atomic(self._state_file, self.state.to_dict())

    def sign_in_links(self) -> dict[str, str]:
        """Return the page of each browser sign-in Connect offered whose ask is still open.

        SSH askpass sign-ins run inside relay's dialog instead of opening a web page.
        """
        links: dict[str, str] = {}
        for site_id, ask_id in self.state.sign_ins.items():
            ask = self.service.asks.get(ask_id)
            if ask is None or ask.site != site_id or outcome(ask) is not None:
                continue
            if mode_of(ask) in ("askpass", "prompt"):
                continue
            try:
                address = self.service.ask_provider.page_address(ask)
            except Refusal as refusal:
                logger.info("no sign-in page for %s: %s", site_id, refusal.message)
                continue
            if address:
                links[site_id] = address
        return links

    def sign_in_states(self) -> dict[str, dict[str, Any]]:
        """Return live in-process SSH sign-in snapshots, by site, closing finished ones."""
        states: dict[str, dict[str, Any]] = {}
        snap_fn = getattr(self.service.ask_provider, "sign_in_snapshot", None)
        for site_id, ask_id in list(self.state.sign_ins.items()):
            ask = self.service.asks.get(ask_id)
            if ask is None or ask.site != site_id:
                continue
            if mode_of(ask) not in ("askpass", "prompt"):
                continue
            if outcome(ask) is not None:
                self.state.sign_ins.pop(site_id, None)
                if self.state.dialog == SIGN_IN_DIALOG + site_id:
                    self.state.dialog = ""
                continue
            snap_raw = snap_fn(ask) if callable(snap_fn) else None
            snap = as_dict(snap_raw)
            if snap:
                if snap.get("state") == "done":
                    self.state.sign_ins.pop(site_id, None)
                    if self.state.dialog == SIGN_IN_DIALOG + site_id:
                        self.state.dialog = ""
                    continue
                states[site_id] = snap
            else:
                states[site_id] = {
                    "ask_id": ask_id,
                    "mode": mode_of(ask),
                    "state": "failed",
                    "message": "Sign-in was interrupted by a restart. Try again.",
                    "prompt": None,
                }
        return states

    # What the tab shows

    def forms(self) -> dict[str, Form]:
        """Return a form for each installed adapter, by name, marking the test-only ones.

        The forms are built once for the adapters installed: building one imports its
        adapter and walks its settings schema.
        """
        names = tuple(registry.names())
        if self._forms is not None and self._forms[0] == names:
            return self._forms[1]
        found: dict[str, Form] = {}
        for name in names:
            try:
                cls = registry.load(name)
                found[name] = form(name, cls.Config.model_json_schema(), listed=cls.listed)
            except Refusal:
                continue
        self._forms = (names, found)
        return found

    def warm(self) -> None:
        """Do the first read's one-time work ahead of it: adapter imports, forms and keyring."""
        steps: list[Callable[[], object]] = [self.forms, keyring_usable]
        try:
            sites = self.service.sites.list()
        except Refusal:
            sites = []
        for site in sites:
            steps.append(partial(self.service.site_routes, site))
        for step in steps:
            try:
                step()
            except Exception:  # the read does the same work and reports what fails
                logger.debug("warming the Compute page", exc_info=True)

    def _identities(self) -> Any:
        provider: Any = getattr(self.service.ask_provider, "identities", None)
        if callable(provider):
            try:
                return provider()
            except Exception:  # an ask provider without identities falls back to relay's
                logger.debug("the ask provider has no identities", exc_info=True)
        from clio_relay import identity

        return identity.shared()

    async def _identity(self, identities: Any, name: str) -> dict[str, Any]:
        provider: Any = identities.get(name) if identities is not None else None
        if provider is None:
            return {"provider": name, "title": name, "state": "signed_out"}
        try:
            status: Any = await provider.status()
        except Refusal as refusal:
            return {
                "provider": name,
                "title": name,
                "state": "signed_out",
                "detail": refusal.message,
            }
        return cast(dict[str, Any], status.model_dump(mode="json"))

    async def _reviewed(self, site: SiteEntry) -> int | None:
        counter: Any = getattr(self.service.guard, "reviewed_packages", None)
        if not callable(counter):
            return None
        try:
            found: Any = counter(site)
            if inspect.isawaitable(found):
                found = await found
            return len(cast(Sequence[Any], found))
        except Exception:  # a guard that cannot say leaves the count out
            logger.debug("the guard could not count reviewed packages", exc_info=True)
            return None

    async def _system_id(self, site: SiteEntry) -> tuple[bool, str | None]:
        try:
            adapter: BaseAdapter[Any] = self.service.adapter_for(site, "describe")
        except Refusal:
            return False, None
        finder: Any = getattr(adapter, "system_id", None)
        if not callable(finder):
            return False, None
        try:
            value: Any = finder()
            if inspect.isawaitable(value):
                value = await value
        except Exception:  # not signed in yet, so the system is not known
            return True, None
        return True, str(value) if value else None

    async def view(self, site: SiteEntry, identities: Any, probes: dict[str, Any]) -> SiteView:
        """Gather what the tab shows for one site."""
        found = await self._read_site(site, identities)
        return _reconcile_probe(found, probes.get(site.id))

    async def _read_site(self, site: SiteEntry, identities: Any) -> SiteView:
        try:
            async with asyncio.timeout(SITE_READ_S):
                return await self._read_site_now(site, identities)
        except TimeoutError:
            logger.warning("reading site %s for the tab took over %gs", site.id, SITE_READ_S)
            detail = f"Could not read this site's state within {SITE_READ_S:g} s"
            return SiteView(
                site=site,
                status={"state": "unavailable", "detail": detail},
                seen_at=datetime.now(UTC).isoformat(),
            )

    async def _read_site_now(self, site: SiteEntry, identities: Any) -> SiteView:
        # Sites that share a sign-in read it in turn: two at once could each start a
        # device code, or spend the same refresh token.
        lock = self._identity_locks.setdefault(site.identity or f"site:{site.id}", asyncio.Lock())
        async with lock:
            try:
                status = await site_status(self.service, site)
                identity = (
                    await self._identity(identities, site.identity) if site.identity else None
                )
                has_system_id, system_id = await self._system_id(site)
                reviewed = await self._reviewed(site)
            except Exception as exc:  # one site that cannot be read must not hide the others
                logger.warning("reading site %s for the tab", site.id, exc_info=True)
                detail = f"Could not read this site's state ({type(exc).__name__})"
                return SiteView(
                    site=site,
                    status={"state": "unavailable", "detail": detail},
                    seen_at=datetime.now(UTC).isoformat(),
                )
        provider = str(status.get("provider") or site.identity or "").lower()
        host = provider if provider and provider in self.service.paths.grant_files else None
        return SiteView(
            site=site,
            status=status,
            identity=identity,
            skill=skill_link(site, self.service.paths.config_dir),
            reviewed=reviewed,
            system_id=system_id,
            has_system_id=has_system_id,
            host_sign_in=host,
            seen_at=datetime.now(UTC).isoformat(),
        )

    def _start(self, site: SiteEntry, identities: Any, *, again: bool) -> asyncio.Task[SiteView]:
        """Return a read of ``site``: the one in flight for this entry, unless ``again``."""
        key = _fingerprint(site)
        running = self._reading.get(site.id)
        if not again and running is not None and running[0] == key and not running[1].done():
            return running[1]
        task = asyncio.get_running_loop().create_task(self._read_site(site, identities))
        self._reading[site.id] = (key, task)
        task.add_done_callback(lambda done: self._learn(site.id, key, done))
        return task

    def _learn(self, site_id: str, key: str, done: asyncio.Task[SiteView]) -> None:
        running = self._reading.get(site_id)
        if running is None or running[1] is not done:  # a later read replaced this one
            return
        if done.cancelled() or done.exception() is not None:
            return
        self._known_views()[site_id] = (key, done.result())

    def _known_views(self) -> dict[str, tuple[str, SiteView]]:
        if self._known is None:
            self._known = {}
            try:
                data: Any = json.loads(self._views_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                data = {}
            stored = cast(dict[str, Any], data) if isinstance(data, dict) else {}
            for site in self.service.sites.list():
                entry: Any = stored.get(site.id)
                if not isinstance(entry, dict):
                    continue
                item = cast(dict[str, Any], entry)
                status: Any = item.get("status")
                if not isinstance(status, dict):
                    continue
                view = SiteView(
                    site=site,
                    status=cast(dict[str, Any], status),
                    identity=item.get("identity"),
                    skill=item.get("skill"),
                    reviewed=item.get("reviewed"),
                    system_id=item.get("system_id"),
                    has_system_id=bool(item.get("has_system_id")),
                    host_sign_in=item.get("host_sign_in"),
                    seen_at=item.get("seen_at"),
                )
                self._known[site.id] = (str(item.get("fingerprint", "")), view)
        return self._known

    def _store_known(self) -> None:
        known = self._known_views()
        data = {
            site_id: {"fingerprint": key, **{name: getattr(view, name) for name in _KNOWN_FIELDS}}
            for site_id, (key, view) in known.items()
        }
        try:
            write_json_atomic(self._views_file, data)
        except (OSError, TypeError, ValueError):  # the next process reads the sites again
            logger.debug("could not store the tab's site views", exc_info=True)

    def _held_signed_in(self, site: SiteEntry) -> bool | None:
        """Read whether a connection is currently held locally (never connects)."""
        try:
            adapter = self.service.adapter_for(site, "describe")
        except Exception:
            return None
        transport: Any = getattr(adapter, "transport", None)
        signed_in_fn: Any = getattr(transport, "signed_in", None)
        if callable(signed_in_fn):
            try:
                return bool(signed_in_fn())
            except Exception:
                return None
        adapter_signed_in: Any = getattr(adapter, "signed_in", None)
        if callable(adapter_signed_in):
            try:
                return bool(adapter_signed_in())
            except Exception:
                return None
        return None

    async def views(
        self, budget_s: float | None = None, *, again: bool | None = None
    ) -> list[SiteView]:
        """Gather every site's view, reading the sites at once.

        With a ``budget_s`` a site still being read after it shows what relay last
        knew about it, and the page is announced again when the read changes that.
        Without one, every site is read anew and waited for. ``again`` reads anew
        even within a budget (an action may change what a read finds); it defaults
        to reading anew only without one.
        """
        identities = self._identities()
        probes = load_probes(self.service.paths)
        site_facts = load_site_facts(self.service.paths)
        sites = self.service.sites.list()
        if self._known is None:
            await asyncio.to_thread(self._known_views)
        fresh = budget_s is None if again is None else again
        tasks = {site.id: self._start(site, identities, again=fresh) for site in sites}
        if not tasks:  # asyncio.wait refuses an empty set: no sites, nothing to read
            pass
        elif budget_s is None:
            await asyncio.wait(tasks.values())
        else:
            await asyncio.wait(tasks.values(), timeout=budget_s)
        known = self._known_views()
        found: list[SiteView] = []
        late: list[asyncio.Task[SiteView]] = []
        for site in sites:
            task = tasks[site.id]
            probe: dict[str, Any] | None = probes.get(site.id)
            if task.done():
                view = task.result()
            else:
                late.append(task)
                last = known.get(site.id)
                view = replace(last[1], site=site) if last is not None else None
                if view is None or last is None or last[0] != _fingerprint(site):
                    view = SiteView(site=site, status=dict(CHECKING))
                elif _stale(view):
                    view = replace(view, status=_last_known_status(view))
            reconciled = _reconcile_probe(view, probe)
            found.append(
                replace(
                    reconciled,
                    held_signed_in=self._held_signed_in(site),
                    facts=site_facts.get(site.id),
                )
            )
        self._shown = {view.site.id: view for view in found}
        if late:
            self._late.update(late)
            if self._announcing is None or self._announcing.done():
                self._announcing = asyncio.get_running_loop().create_task(self._announce())
        else:
            await asyncio.to_thread(self._store_known)
        return found

    async def _announce(self) -> None:
        """Announce the page once the sites still being read differ from what it showed.

        Reads left late by a later call join the same wait, so none goes unannounced.
        """
        while self._late:
            while pending := [task for task in self._late if not task.done()]:
                await asyncio.wait(pending)
            late, self._late = self._late, set()
            changed = False
            for task in late:
                if task.cancelled() or task.exception() is not None:
                    continue
                fresh = task.result()
                shown = self._shown.get(fresh.site.id)
                if shown is None or replace(shown, probe=None, seen_at=fresh.seen_at) != fresh:
                    changed = True
            await asyncio.to_thread(self._store_known)
            if changed:
                await self.changes.resource_updated(TAB_URI)

    def _catalog(self) -> list[SiteEntry]:
        try:
            return [
                entry for entry in catalog.sites() if entry.adapter in registry.OFFERED_PROTOCOLS
            ]
        except Refusal as refusal:
            logger.warning("reading the catalog for the tab: %s", refusal.message)
            return []

    def _refresh_add_sign_in(self) -> None:
        """Keep the inline Step 3 SSH sign-in snapshot current without writing state."""
        ask_id = str(self.state.add.get("sign_in_ask") or "")
        if not ask_id:
            self.state.add.pop("sign_in", None)
            return
        ask = self.service.asks.get(ask_id)
        if ask is None or outcome(ask) is not None:
            self.state.add.pop("sign_in_ask", None)
            self.state.add.pop("sign_in", None)
            return
        snap_fn = getattr(self.service.ask_provider, "sign_in_snapshot", None)
        snap = as_dict(snap_fn(ask)) if callable(snap_fn) else {}
        if snap:
            self.state.add["sign_in"] = snap

    async def _surfaces(
        self, views: list[SiteView], client: A2UIClient
    ) -> dict[str, tuple[list[dict[str, Any]], dict[str, Any]]]:
        """Return the surfaces: the page and its dialogs for relay's catalog, cards for Basic."""
        forms = self.forms()
        self.state.sign_in_status = await asyncio.to_thread(self.sign_in_states)
        self.state.links = await asyncio.to_thread(self.sign_in_links)
        await asyncio.to_thread(self._refresh_add_sign_in)
        self.state.testing = self.testing_status()
        if client.catalog_id == RELAY_CATALOG_ID:
            inputs = await asyncio.to_thread(self.dialog_inputs)
            inputs.rich = client.knows(TABLE_PICKER)
            components, data = table.endpoints_surface(
                views,
                self.state,
                forms,
                self.tokens,
                inputs,
                config_dir=self.service.paths.config_dir,
            )
            if not client.knows(COMPUTE_REDESIGN):
                components = downgrade_v0911(components)
            return {SITES_SURFACE: (components, data)}
        return {
            SITES_SURFACE: cards.sites_surface(views, self.state, forms, self.tokens),
            ADD_SURFACE: adding.add_surface(forms, self._catalog(), self.state, self.tokens),
        }

    async def read(self, client: A2UIClient | None, ctx: Context | None = None) -> ResourceResult:
        """Return the whole tab: A2UI for a client that renders it, text otherwise."""
        spoken = i18n.use(request_locale(ctx))
        try:
            return await self._read(client)
        finally:
            i18n.reset(spoken)

    async def _read(self, client: A2UIClient | None) -> ResourceResult:
        self._loop = asyncio.get_running_loop()
        self._watch()
        await asyncio.to_thread(self._load_state)
        views = await self.views(READ_BUDGET_S)
        if client is None:
            return ResourceResult(
                [ResourceContent(surfaces.summary(views, self.state.notice), "text/plain")]
            )
        messages: list[Message] = []
        for surface_id, (components, data) in (await self._surfaces(views, client)).items():
            messages += protocol.create(client, surface_id, components, data)
        return ResourceResult([ResourceContent(json.dumps(messages), MIME_TYPE)])

    # Watching for changes made elsewhere

    def _snapshot(self) -> str:
        digest = hashlib.sha256()
        for path in (
            self.service.paths.sites_file,
            self.service.sites.defaults_path,
            probes_file(self.service.paths),
            facts_file(self.service.paths),
            self._state_file,
        ):
            try:
                digest.update(path.read_bytes())
            except OSError:
                digest.update(b"-")
        return digest.hexdigest()

    def _watch(self) -> None:
        if self._seen is None:
            self._seen = self._snapshot()
        if self._watching is None or self._watching.done():
            self._watching = asyncio.get_running_loop().create_task(self.watch())

    async def watch(
        self, interval_s: float = WATCH_INTERVAL_S, live_s: float = LIVE_INTERVAL_S
    ) -> None:
        """Refresh the tab when a site's entry or its live state changes.

        The CLI, a sign-in probe or another relay changes the files the page reads.
        A link that drops, a worker that exits or is replaced, a sign-in that lapses
        change only what a read of the site finds, so while a client hears changes
        the sites are read again every ``live_s``.
        """
        live: asyncio.Task[None] | None = None
        live_at = time.monotonic()
        while True:
            await asyncio.sleep(interval_s)
            try:
                now = await asyncio.to_thread(self._snapshot)
            except Exception:  # read again next time
                continue
            if now != self._seen:
                self._seen = now
                await self.changes.resource_updated(TAB_URI)
            if (
                (live is None or live.done())
                and time.monotonic() - live_at >= live_s
                and self.changes.heard()
            ):
                live_at = time.monotonic()
                live = asyncio.get_running_loop().create_task(self._recheck())

    async def _recheck(self) -> None:
        """Read every site's live state again; announce the page when a status changed."""
        before = {site_id: view.status for site_id, view in self._shown.items()}
        try:
            views = await self.views(again=True)
        except Exception:  # the next round reads them again
            logger.debug("re-reading the sites for the Compute page", exc_info=True)
            return
        if any(before.get(view.site.id) != view.status for view in views):
            await self.changes.resource_updated(TAB_URI)

    # Actions

    async def act(
        self,
        ctx: Context | None,
        action: str,
        token: str,
        values: Any,
        choice: dict[str, Any] | None = None,
    ) -> ToolResult:
        """Run one action the page rendered, if ``token`` allows it.

        ``choice`` is the column and value a table row's picker sent, if any.
        """
        spoken = i18n.use(request_locale(ctx))
        try:
            return await self._act(ctx, action, token, values, choice)
        finally:
            i18n.reset(spoken)

    def _test_is_active(self, test_id: str) -> bool:
        """Return True while ``test_id`` is still the active test in shared tab state."""
        if self._test_id != test_id:
            return False
        try:
            data = json.loads(self._state_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return False
        loaded = TabState.from_dict(data)
        active = as_dict(loaded.add.get("testing"))
        return loaded.dialog == ADD_DIALOG and active.get("id") == test_id

    def _clear_testing_on_disk(self, test_id: str) -> None:
        """Best-effort cleanup if a test RPC is cancelled externally before recording."""
        try:
            data = json.loads(self._state_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        loaded = TabState.from_dict(data)
        if as_dict(loaded.add.get("testing")).get("id") != test_id:
            return
        loaded.add.pop("testing", None)
        try:
            write_json_atomic(self._state_file, loaded.to_dict())
        except OSError:
            logger.debug("could not clear cancelled test state", exc_info=True)

    async def test_first(self, _subject: str, values: dict[str, Any]) -> Handler:
        """Start an Add site test and run its network check off the tab lock."""
        async with self._lock:
            await asyncio.to_thread(self._load_state)
            started = self._start_test(values)
            await asyncio.to_thread(self._save_state)
            self._seen = await asyncio.to_thread(self._snapshot)
        if started is None:

            async def invalid(_subject: str, _values: dict[str, Any]) -> Outcome:
                return Outcome(ok=False, resend={SITES_SURFACE: DIALOG_PATHS})

            return invalid
        built, _draft, test_id, started_key = started
        assert built.entry is not None
        await self.changes.resource_updated(TAB_URI)
        started_at = time.monotonic()
        result: tuple[str, str | None, Any] | None = None
        if self._test_id == test_id:
            task: asyncio.Task[Any] = asyncio.create_task(
                try_site(built.entry, self.service.paths, once=True)
            )
            self._test_task = task

            async def watch_cancel() -> None:
                while not task.done():
                    await asyncio.sleep(TEST_CANCEL_POLL_S)
                    if not await asyncio.to_thread(self._test_is_active, test_id):
                        task.cancel()
                        return

            watcher: asyncio.Task[None] = asyncio.create_task(watch_cancel())
            try:
                result = await asyncio.wait_for(task, TEST_TIMEOUT_S)
            except asyncio.CancelledError:
                if self._test_id == test_id and await asyncio.to_thread(
                    self._test_is_active, test_id
                ):
                    self._test_id = ""
                    await asyncio.to_thread(self._clear_testing_on_disk, test_id)
                    raise
                result = None
            except TimeoutError:
                result = ("unreachable", None, None)
            finally:
                watcher.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await watcher
                if self._test_task is task:
                    self._test_task = None
        seconds = time.monotonic() - started_at

        async def record(_subject: str, _values: dict[str, Any]) -> Outcome:
            return await self._apply_test(built, test_id, started_key, result, seconds)

        return record

    async def _act(
        self,
        ctx: Context | None,
        action: str,
        token: str,
        values: Any,
        choice: dict[str, Any] | None = None,
    ) -> ToolResult:
        self._loop = asyncio.get_running_loop()
        grant = self.tokens.spend(token, action) if token else None
        if grant is None:
            if action in (surfaces.CANCEL, surfaces.CLOSE_DIALOG):
                async with self._lock:
                    await asyncio.to_thread(self._load_state)
                    if not self.state.dialog:
                        views = await self.views(READ_BUDGET_S)
                        client = a2ui_client(ctx)
                        text = surfaces.summary(views, "")
                        content: list[Any] = [mcp_types.TextContent(type="text", text=text)]
                        if client is not None:
                            messages: list[Message] = []
                            for surface_id, (components, data) in (
                                await self._surfaces(views, client)
                            ).items():
                                messages += protocol.update(client, surface_id, components, None)
                                for path in self._resend(surface_id, Outcome(ok=True), data):
                                    messages.append(
                                        {
                                            "version": client.version,
                                            "updateDataModel": {
                                                "surfaceId": surface_id,
                                                "path": path,
                                                "value": pointer(data, path),
                                            },
                                        }
                                    )
                            content.append(embedded(TAB_URI, messages))
                        return ToolResult(
                            content=content,
                            structured_content={"ok": True, "notice": ""},
                        )
            # The process that rendered the tab may not be this one: changing the
            # shared state is what makes every reader refresh it.
            async with self._lock:
                await asyncio.to_thread(self._load_state)
                self.state.notice = "That button was out of date, so the page has been refreshed."
                await asyncio.to_thread(self._save_state)
                # Announced here, so the watcher must not announce the same write again.
                self._seen = await asyncio.to_thread(self._snapshot)
            await self.changes.resource_updated(TAB_URI)
            refusal = Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                "this button is out of date or was already used; the page has been refreshed",
                action=action,
            )
            return ToolResult(
                content=[
                    mcp_types.TextContent(
                        type="text", text=f"{refusal.reason.value}: {refusal.message}"
                    )
                ],
                structured_content={"refusal": refusal.to_dict()},
                is_error=True,
            )
        handler = self._handlers()[action]
        merged = as_dict(values) | (choice or {})
        failed: Exception | None = None
        first = self._reaching().get(action)
        if first is not None:
            # Its step that reaches a site runs before the lock, so other presses
            # on the page don't wait on that site.
            try:
                handler = await first(grant.subject, merged)
            except Exception as exc:  # said under the lock, as a handler's failure is
                failed = exc
        async with self._lock:
            await asyncio.to_thread(self._load_state)
            self.state.notice = ""
            try:
                if failed is not None:
                    raise failed
                outcome = await handler(grant.subject, merged)
            except Exception as exc:  # the tab says what failed rather than going blank
                logger.exception("the Compute page's %s action failed", action)
                self.state.notice = f"That did not work: {type(exc).__name__}."
                outcome = Outcome(ok=False)
            if action in (
                surfaces.SWITCH_ADAPTER,
                surfaces.SET_VALUE,
                surfaces.SAVE_SITE,
                surfaces.CONFIRM_REMOVE,
            ):
                if self._known is not None:
                    self._known.pop(grant.subject, None)
                self._reading.pop(grant.subject, None)
            if outcome.persist:
                await asyncio.to_thread(self._save_state)
                self._seen = await asyncio.to_thread(self._snapshot)
            # Within the page's read budget: a site that is slow to answer shows what
            # relay last knew, and the page is announced again when its read ends.
            views = await self.views(READ_BUDGET_S, again=True)
            client = a2ui_client(ctx)
            text = surfaces.summary(views, self.state.notice)
            toast = outcome.toast
            if toast is None and self.state.notice:
                tone = "positive" if outcome.ok else "negative"
                toast = {"message": self.state.notice.rstrip("."), "tone": tone}
            content: list[Any] = [mcp_types.TextContent(type="text", text=text)]
            if client is not None:
                messages: list[Message] = []
                for surface_id, (components, data) in (await self._surfaces(views, client)).items():
                    messages += protocol.update(client, surface_id, components, None)
                    for path in self._resend(surface_id, outcome, data):
                        messages.append(
                            {
                                "version": client.version,
                                "updateDataModel": {
                                    "surfaceId": surface_id,
                                    "path": path,
                                    "value": pointer(data, path),
                                },
                            }
                        )
                content.append(embedded(TAB_URI, messages))
        return ToolResult(
            content=content,
            structured_content={"ok": outcome.ok, "notice": self.state.notice},
            meta={TOAST_META: toast} if toast else None,
        )


class _HideFromPlainClients(Middleware):
    """Lists the tab and its tools only to a client that declared A2UI (LQ1)."""

    async def on_list_tools(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        tools: Sequence[Any] = await call_next(context)
        if a2ui_client(context.fastmcp_context) is not None:
            return tools
        return [tool for tool in tools if getattr(tool, "name", None) not in _PAGE_TOOLS]

    async def on_list_resources(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        resources: Sequence[Any] = await call_next(context)
        if a2ui_client(context.fastmcp_context) is not None:
            return resources
        return [item for item in resources if str(getattr(item, "uri", "")) != TAB_URI]


def _action_tool(server: FastMCP[Any], compute_tab: ComputeTab, action: str) -> None:
    async def act(
        ctx: Context,
        token: Annotated[
            str, PydanticField(description="The single-use token the tab's button carries")
        ] = "",
        values: Annotated[
            dict[str, Any] | None, PydanticField(description="The form the button submits")
        ] = None,
        row: Annotated[str, PydanticField(description="The table row the action came from")] = "",
        column: Annotated[str, PydanticField(description="The table column picked in")] = "",
        value: Annotated[Any, PydanticField(description="The value picked")] = None,
        tab: Annotated[str, PydanticField(description="The tab selected in Tabs.onTabChange")] = "",
        step: Annotated[str, PydanticField(description="The step id in clio.step-list.v1")] = "",
        prompt_id: Annotated[
            str, PydanticField(description="Prompt id for inline SSH sign-in answer")
        ] = "",
        toggle_advanced: Annotated[
            bool, PydanticField(description="Toggle Advanced section inside Edit")
        ] = False,
        refresh_edit: Annotated[
            bool, PydanticField(description="Redraw Edit dialog on conditional picker change")
        ] = False,
        field: Annotated[str, PydanticField(description="Field key that triggered redraw")] = "",
        close_inspector: Annotated[
            bool, PydanticField(description="Close the right-side site inspector")
        ] = False,
        reaches: Annotated[
            Any,
            PydanticField(description="Where the button connects; for the page, not used here"),
        ] = None,
    ) -> ToolResult:
        # A table row adds row, column and value; Tabs adds tab; step-list adds value/step.
        choice_map: dict[str, Any] = {}
        if column:
            choice_map["column"] = column
        if value is not None:
            choice_map["value"] = value
        if tab:
            choice_map["tab"] = tab
        if step:
            choice_map["step"] = step
        if prompt_id:
            choice_map["prompt_id"] = prompt_id
        if toggle_advanced:
            choice_map["toggle_advanced"] = True
        if refresh_edit:
            choice_map["refresh_edit"] = True
        if field:
            choice_map["field"] = field
        if close_inspector:
            choice_map["close_inspector"] = True
        choice = choice_map or None
        del row, reaches
        return await compute_tab.act(ctx, action, token, values, choice)

    server.tool(
        name=action,
        title=TITLES[action],
        description=f"{TITLES[action]} from the Compute page. Only the page calls this.",
        app=AppConfig(visibility=["app"]),
        annotations=ANNOTATIONS[action],
    )(act)


_PAGE_TOOLS = (*surfaces.ACTIONS, surfaces.REACHES)


def _reaches_tool(server: FastMCP[Any], tab: ComputeTab) -> None:
    async def where(
        token: Annotated[str, PydanticField(description="The button's token; not spent")] = "",
        values: Annotated[
            dict[str, Any] | None, PydanticField(description="The form the button submits")
        ] = None,
        row: Annotated[str, PydanticField(description="The site a probe is for")] = "",
    ) -> ToolResult:
        del token
        async with tab._lock:  # pyright: ignore[reportPrivateUsage]
            await asyncio.to_thread(tab._load_state)  # pyright: ignore[reportPrivateUsage]
        found = await asyncio.to_thread(tab.where_tested, as_dict(values), row)
        text = ", ".join(f"{item['host']}:{item['port']}" for item in found) or "nowhere known"
        return ToolResult(
            content=[mcp_types.TextContent(type="text", text=text)],
            structured_content={"reaches": found},
        )

    server.tool(
        name=surfaces.REACHES,
        title="Say where a test connects",
        description=(
            "Where a Compute page button's test or probe connects. Only the page calls this."
        ),
        app=AppConfig(visibility=["app"]),
        annotations=PAGE_ONLY,
    )(where)


def install(server: FastMCP[Any], service: RelayService, changes: ServerChanges) -> ComputeTab:
    """Add the Compute page's resource, its app-only tools and their listing rule to ``server``."""
    tab = ComputeTab(service, changes)
    threading.Thread(target=tab.warm, name="compute-tab-warm", daemon=True).start()

    @server.resource(
        TAB_URI,
        name="compute-tab",
        title="Compute",
        description="The person's sites, for the Compute page",
        mime_type=MIME_TYPE,
        annotations=mcp_types.Annotations(audience=["user"]),
    )
    async def compute_tab() -> ResourceResult:  # pyright: ignore[reportUnusedFunction]
        ctx = get_context()
        return await tab.read(a2ui_client(ctx), ctx)

    for action in surfaces.ACTIONS:
        _action_tool(server, tab, action)
    _reaches_tool(server, tab)
    server.add_middleware(_HideFromPlainClients())
    return tab
