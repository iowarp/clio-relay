"""What the Compute page's actions do, each through the site store the CLI uses (RL32).

:class:`~clio_relay.surface.a2ui.tab.ComputeTab` checks an action's token and
hands the token's subject (an endpoint id, an adapter name, or a special subject
such as :data:`~clio_relay.surface.a2ui.surfaces.ADD_SUBJECT`) to one handler
here. A handler changes the site store or the page's own state and returns an
:class:`Outcome`; it never renders.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from pydantic import ValidationError

from clio_relay import catalog
from clio_relay.adapters import registry
from clio_relay.adapters.worker.config import save_rendezvous_token
from clio_relay.asks.pages import outcome as ask_outcome
from clio_relay.identity.probe import ProbeResult, probe_site, probes_file
from clio_relay.identity.probe import load as load_probes
from clio_relay.jobs.records import write_json_atomic
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.a2ui import surfaces
from clio_relay.surface.a2ui.dialog_actions import (
    DIALOG_PATHS,
    DialogActions,
    extract_worker_token,
)
from clio_relay.surface.a2ui.forms import FORM_ERROR, Form, FormError
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.site_details import (
    ALLOC_NONE,
    ALLOC_OTHER,
    save_site_fact,
    snapshot_from_info,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_FIELDS,
    ADD_PATH,
    ADD_SUBJECT,
    ADD_SURFACE,
    CATALOG_ERROR,
    CATALOG_ID_ERROR,
    CATALOG_PATH,
    CATALOG_SITE_ERROR,
    DEFAULTS,
    DEFAULTS_SUBJECT,
    DETAIL_DIALOG,
    EDIT_DIALOG,
    EDIT_FIELDS,
    GRAPH_DIALOG,
    REMOVE_DIALOG,
    SECURITY,
    SIGN_IN_DIALOG,
    SIGN_IN_PATH,
    SITES_SURFACE,
    SKILL_DIALOG,
    SSH_HOSTS_SECTION,
    TabState,
    defaults_state,
    protocol_name,
    spend_sentence,
)
from clio_relay.surface.a2ui.values import (
    as_dict,
    config_values,
    first,
    located,
    pointer,
    rendered_keys,
    sentence,
    site_values,
    spend_ask,
)

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)


@dataclass
class Outcome:
    """What one action did, and which data-model paths the tab sends again, by surface."""

    ok: bool
    resend: dict[str, tuple[str, ...]] = field(default_factory=dict[str, tuple[str, ...]])
    toast: dict[str, Any] | None = None
    """What a client that shows toasts says: ``message``, ``tone``, and an optional ``undo``."""
    persist: bool = True
    """Whether the action changed tab state and should write ``compute-tab.json``."""


Handler = Callable[[str, dict[str, Any]], Awaitable[Outcome]]
"""One action's handler: the token's subject and the values the page sent."""


class TabActions(DialogActions):
    """The page's actions. :class:`~clio_relay.surface.a2ui.tab.ComputeTab` supplies the rest."""

    service: RelayService
    state: TabState

    def forms(self) -> dict[str, Form]:
        """Return a form for each installed adapter, by name."""
        raise NotImplementedError

    def _handlers(self) -> dict[str, Handler]:
        return {
            surfaces.OPEN_ADD: self.open_add,
            surfaces.ADD_SITE: self.add_site,
            surfaces.ADD_FROM_CATALOG: self.add_from_catalog,
            surfaces.EDIT_SITE: self.edit_site,
            surfaces.SAVE_SITE: self.save_site,
            surfaces.CANCEL: self.cancel,
            surfaces.REMOVE_SITE: self.remove_site,
            surfaces.CONFIRM_REMOVE: self.confirm_remove,
            surfaces.PROBE_SITE: self.probe_site,
            surfaces.SWITCH_ADAPTER: self.switch_adapter,
            surfaces.SET_VALUE: self.set_value,
            surfaces.CONNECT_SITE: self.connect_site,
            surfaces.SIGN_IN_ANSWER: self.sign_in_answer,
            surfaces.OPEN_DIALOG: self.open_dialog,
            surfaces.PICK: self.pick,
            surfaces.STEP_NEXT: self.step_next,
            surfaces.TEST_ENDPOINT: self.test_endpoint,
            surfaces.TEST_ANSWER: self.test_answer,
            surfaces.STOP_TEST: self.stop_test,
            surfaces.SAVE_ENDPOINT: self.save_endpoint,
            surfaces.BACK: self.back,
            surfaces.CLOSE_DIALOG: self.close_dialog,
            surfaces.VIEW_SITE: self.view_site,
            surfaces.VIEW_SKILL: self.view_skill,
            surfaces.VIEW_GRAPH: self.view_graph,
            surfaces.UNDO: self.undo,
            surfaces.TOGGLE_SECTION: self.toggle_section,
        }

    def _reaching(self) -> dict[str, Callable[[str, dict[str, Any]], Awaitable[Handler]]]:
        """Return the actions whose first step reaches a site, and that step.

        The tab runs it before taking its lock, so a press elsewhere on the page
        never waits on a slow site; the handler it returns runs under the lock.
        """
        return {
            surfaces.PROBE_SITE: self.probe_first,
            surfaces.TEST_ENDPOINT: self.test_first,
        }

    def _resend(self, surface_id: str, outcome: Outcome, data: dict[str, Any]) -> list[str]:
        """Return the paths to send again: the action's, then every form's ``valid`` map.

        The ``valid`` maps go every time, so a field's check follows the errors the
        components were just built from, and so do the dialogs' data.
        """
        always: list[str] = []
        if surface_id == ADD_SURFACE:
            forms = [ADD_PATH, CATALOG_PATH]
        else:
            editing = set(self.state.editing)
            if self.state.dialog.startswith(EDIT_DIALOG):
                editing.add(self.state.dialog[len(EDIT_DIALOG) :])
            forms = [f"/drafts/{site_id}" for site_id in sorted(editing)]
            always = list(DIALOG_PATHS)
        paths = [*outcome.resend.get(surface_id, ()), *always, *(f"{path}/valid" for path in forms)]
        unique = list(dict.fromkeys(paths))
        return [path for path in unique if pointer(data, path) is not None]

    def _fail(self, key: str, errors: dict[str, str]) -> Outcome:
        self.state.errors[key] = errors
        return Outcome(ok=False)

    def _site(self, site_id: str) -> SiteEntry | None:
        try:
            return self.service.sites.get(site_id)
        except Refusal as refusal:
            self.state.forget(site_id)
            self.state.notice = sentence(refusal.message) + "."
            return None

    async def _saved(self, site: SiteEntry, done: str) -> None:
        """Run the adapters' set-up for a saved site, as ``relay site add`` does."""
        try:
            results = await self.service.site_added(site.id)
        except Refusal as refusal:
            self.state.notice = f"{done} Setting it up failed: {refusal.message}."
            return
        except Exception as exc:  # the site is saved; say the set-up did not finish
            logger.warning("setting up site %s", site.id, exc_info=True)
            self.state.notice = f"{done} Setting it up failed ({type(exc).__name__})."
            return
        failed: list[str] = []
        for name, result in results.items():
            if "refusal" in as_dict(result):
                message = as_dict(as_dict(result)["refusal"]).get("message", "")
                failed.append(f"{name} could not set it up ({message})")
        self.state.notice = " ".join([done, *(item + "." for item in failed)])

    async def add_site(self, adapter: str, values: dict[str, Any]) -> Outcome:
        errors: dict[str, str] = {}
        common = site_values(ADD_FIELDS, as_dict(values.get("site")), errors)
        if not common.get("id") and "site.id" not in errors:
            errors["site.id"] = "Enter a site ID"
        config = config_values(
            adapter,
            as_dict(as_dict(values.get("config")).get(adapter)),
            errors,
            f"config.{adapter}.",
        )
        if errors or config is None:
            return self._fail(ADD_SURFACE, errors)
        clean_config, pasted_token = extract_worker_token(adapter, config)
        known = rendered_keys(ADD_FIELDS, "site.")
        try:
            entry = SiteEntry.model_validate(
                {
                    "id": common["id"],
                    "name": common.get("name"),
                    "adapter": adapter,
                    "config": clean_config,
                    "policy": common.get("policy") or self.state.default("security"),
                    "spend": {"ask": common.get("spend") or spend_ask(self.state.default("spend"))},
                    "skill": common.get("skill"),
                }
            )
            added = self.service.sites.add(entry)
        except ValidationError as exc:
            return self._fail(ADD_SURFACE, located(exc.errors(include_url=False), "site.", known))
        except Refusal as refusal:
            if refusal.data.get("existing"):
                return self._fail(ADD_SURFACE, {FORM_ERROR: f"{refusal.message}: edit it"})
            if refusal.reason is RefusalReason.SITE_EXISTS:
                message = f"A site named {common['id']} exists"
                return self._fail(ADD_SURFACE, {"site.id": message})
            return self._fail(ADD_SURFACE, {FORM_ERROR: refusal.message})
        if pasted_token:
            save_rendezvous_token(
                self.service.paths.adapter_dir(added.id, "worker"),
                pasted_token,
                site_id=added.id,
            )
        self._close_add()
        await self._saved(added, f"Added {added.title}.")
        return Outcome(ok=True, resend={ADD_SURFACE: ("/drafts/add",), SITES_SURFACE: ("/switch",)})

    async def add_from_catalog(self, _subject: str, values: dict[str, Any]) -> Outcome:
        catalog_id = first(values.get("id"))
        site_id = str(values.get("site_id") or "").strip() or None
        if not catalog_id:
            return self._fail(ADD_SURFACE, {CATALOG_SITE_ERROR: "Choose a site from the catalog"})
        try:
            added = self.service.sites.add_from_catalog(catalog.site(catalog_id), site_id)
        except ValidationError:
            message = "A site ID takes lowercase letters, digits, - and _"
            return self._fail(ADD_SURFACE, {CATALOG_ID_ERROR: message})
        except Refusal as refusal:
            if refusal.reason is RefusalReason.SITE_EXISTS:
                taken = refusal.data.get("site") or site_id or catalog_id
                return self._fail(ADD_SURFACE, {CATALOG_ID_ERROR: f"A site named {taken} exists"})
            return self._fail(ADD_SURFACE, {CATALOG_ERROR: sentence(refusal.message)})
        self._close_add()
        await self._saved(added, f"Added {added.title}.")
        return Outcome(ok=True, resend={ADD_SURFACE: ("/catalog",), SITES_SURFACE: ("/switch",)})

    async def edit_site(self, site_id: str, values: dict[str, Any]) -> Outcome:
        if self._site(site_id) is None:
            return Outcome(ok=False)
        if values.get("toggle_advanced") or values.get("refresh_edit"):
            draft = as_dict(values.get("values"))
            if values.get("refresh_edit") and values.get("field") and "value" in values:
                site_part = as_dict(draft.get("site"))
                site_part[str(values["field"])] = values["value"]
                draft = draft | {"site": site_part}
            self.state.edit_drafts[site_id] = draft
            if values.get("toggle_advanced"):
                if site_id in self.state.edit_advanced:
                    self.state.edit_advanced.discard(site_id)
                else:
                    self.state.edit_advanced.add(site_id)
            self.state.dialog = EDIT_DIALOG + site_id
            return Outcome(ok=True, resend={SITES_SURFACE: (f"/drafts/{site_id}", "/dialogs")})
        self.state.editing.add(site_id)
        self.state.confirming.discard(site_id)
        self.state.errors.pop(site_id, None)
        self.state.edit_advanced.discard(site_id)
        self.state.edit_drafts.pop(site_id, None)
        site = self._site(site_id)
        if site is not None:
            init_errors: dict[str, str] = {}
            config_values(site.adapter, site.config, init_errors, f"adapters.{site.adapter}.")
            if init_errors:
                self.state.errors[site_id] = init_errors
                if site.adapter == "ssh":
                    self.state.edit_advanced.add(site_id)
        self._cancel_test()
        self.state.add = {}
        self.state.errors.pop(surfaces.ADD_DIALOG, None)
        self.state.dialog = EDIT_DIALOG + site_id
        return Outcome(ok=True, resend={SITES_SURFACE: (f"/drafts/{site_id}", "/dialogs")})

    async def save_site(self, site_id: str, values: dict[str, Any]) -> Outcome:
        site = self._site(site_id)
        if site is None:
            return Outcome(ok=False)
        errors: dict[str, str] = {}
        site_raw = as_dict(values.get("site"))
        common = site_values(EDIT_FIELDS, site_raw, errors)
        # Resolve unified Allocation picker ("__none__" -> None, "__other__" -> account_other).
        picked_alloc = first(site_raw.get("account"))
        if picked_alloc == ALLOC_NONE:
            resolved_account: str | None = None
        elif picked_alloc == ALLOC_OTHER:
            resolved_account = str(site_raw.get("account_other") or "").strip() or None
        elif picked_alloc:
            resolved_account = picked_alloc
        else:
            resolved_account = common.get("account")
        common["account"] = resolved_account
        picked_queue = first(site_raw.get("queue"))
        if picked_queue == "__none__":
            resolved_queue: str | None = None
        elif picked_queue:
            resolved_queue = picked_queue
        elif "queue" in site_raw:
            resolved_queue = common.get("queue")
        else:
            resolved_queue = site.defaults.queue

        drafts = as_dict(values.get("adapters"))
        active_proto = first(values.get("activeProtocol")) or site.adapter
        if active_proto not in drafts and active_proto != site.adapter:
            active_proto = site.adapter

        config: dict[str, Any] | None = site.config
        if active_proto in drafts:
            prefix = f"adapters.{active_proto}."
            config = config_values(active_proto, as_dict(drafts[active_proto]), errors, prefix)
        elif active_proto in site.alternatives:
            config = site.alternatives[active_proto]

        alternatives: dict[str, dict[str, Any]] = {}
        order = [
            site.adapter,
            *site.alternatives,
            *(name for name in drafts if name not in site.alternatives and name != site.adapter),
        ]
        seen_alts: set[str] = set()
        for name in order:
            if name == active_proto or name in seen_alts:
                continue
            seen_alts.add(name)
            draft = drafts.get(name)
            if draft is None:
                if name == site.adapter:
                    alternatives[name] = site.config
                elif name in site.alternatives:
                    alternatives[name] = site.alternatives[name]
                continue
            draft_dict = as_dict(draft)
            # Keep the previous active protocol as an alternative unless explicitly disabled.
            if name != site.adapter and not draft_dict.get("use"):
                continue
            if name == site.adapter and draft_dict.get("use") is False:
                continue
            parsed = config_values(name, draft_dict, errors, f"adapters.{name}.")
            if parsed is not None:
                alternatives[name] = parsed

        if errors or config is None:
            return self._fail(site_id, errors)
        clean_config, pasted_token = extract_worker_token(active_proto, config)
        if active_proto == "ssh":
            clean_config = dict(clean_config)
            if resolved_account:
                clean_config["account"] = resolved_account
            else:
                clean_config.pop("account", None)
        clean_alts: dict[str, dict[str, Any]] = {}
        for alt_name, alt_cfg in alternatives.items():
            cleaned, alt_token = extract_worker_token(alt_name, alt_cfg)
            clean_alts[alt_name] = cleaned
            if alt_token and not pasted_token:
                pasted_token = alt_token
        defaults = site.defaults.model_dump(mode="json") | {
            "account": common.get("account"),
            "queue": resolved_queue,
        }
        changes: dict[str, Any] = {
            "name": common.get("name") if "name" in site_raw else site.name,
            "address": common.get("address") if "address" in site_raw else site.address,
            "policy": common.get("policy") or site.policy,
            "spend": {"ask": common.get("spend") or site.spend.ask},
            "skill": common.get("skill") if "skill" in site_raw else site.skill,
            "defaults": defaults,
            "adapter": active_proto,
            "config": clean_config,
            "alternatives": clean_alts,
        }
        try:
            saved = self.service.sites.edit(site_id, changes)
        except Refusal as refusal:
            known = rendered_keys(EDIT_FIELDS, "site.")
            errors = located(refusal.data.get("errors"), "site.", known)
            return self._fail(site_id, errors or {FORM_ERROR: refusal.message})
        if pasted_token:
            save_rendezvous_token(
                self.service.paths.adapter_dir(saved.id, "worker"),
                pasted_token,
                site_id=saved.id,
            )
        await self._clear_probe(site_id)
        self.state.editing.discard(site_id)
        self.state.errors.pop(site_id, None)
        self.state.edit_advanced.discard(site_id)
        self.state.edit_drafts.pop(site_id, None)
        self.close_site_dialog(site_id)
        done = f"Saved {saved.title}."
        if active_proto != site.adapter:
            done += f" It now uses {protocol_name(active_proto)}."
        wanted = self.state.pending.pop(site_id, None)
        if wanted and wanted != active_proto and wanted in saved.alternatives:
            try:
                saved = self.service.sites.switch(site_id, wanted)
                done += f" It now uses {protocol_name(wanted)}."
            except Refusal as refusal:
                done += f" {sentence(refusal.message)}."
        await self._saved(saved, done)
        # Save & test: probe the updated site immediately so status and facts stay fresh.
        try:
            result = await asyncio.wait_for(
                probe_site(saved, saved.identity or "", "sites", self.service.paths),
                timeout=15.0,
            )
            await self._probed(saved, result)
        except Exception:
            logger.debug("post-save probe skipped for %s", saved.id, exc_info=True)
        return Outcome(ok=True, resend={SITES_SURFACE: ("/switch",)})

    def _close_add(self) -> None:
        self.state.adding = False
        self.state.errors.pop(ADD_SURFACE, None)

    async def open_add(self, _subject: str, _values: dict[str, Any]) -> Outcome:
        if self.state.adding:
            return Outcome(ok=True)
        self.state.adding = True
        self.state.errors.pop(ADD_SURFACE, None)
        return Outcome(ok=True, resend={ADD_SURFACE: (ADD_PATH, CATALOG_PATH)})

    async def cancel(self, site_id: str, values: dict[str, Any]) -> Outcome:
        if site_id == ADD_SUBJECT:
            self._close_add()
            return Outcome(ok=True)
        if values.get("close_inspector"):
            if self.state.selected == site_id:
                self.state.selected = ""
            if self.state.dialog == DETAIL_DIALOG + site_id:
                self.state.dialog = ""
            return Outcome(ok=True)
        ask_id = self.state.sign_ins.pop(site_id, None)
        self.state.pending.pop(site_id, None)
        self.state.editing.discard(site_id)
        self.state.confirming.discard(site_id)
        self.state.errors.pop(site_id, None)
        self.state.links.pop(site_id, None)
        self.state.sign_in_status.pop(site_id, None)
        self.state.edit_advanced.discard(site_id)
        self.state.edit_drafts.pop(site_id, None)
        self.close_site_dialog(site_id)
        if ask_id is not None:
            cancel_sign_in: Callable[[str], Awaitable[Any]] | None = getattr(
                self.service.ask_provider, "cancel_sign_in", None
            )
            if callable(cancel_sign_in):
                await cancel_sign_in(ask_id)
        return Outcome(ok=True)

    async def toggle_section(self, section: str, _values: dict[str, Any]) -> Outcome:
        """Fold a page section away whole, or open it again."""
        if section != SSH_HOSTS_SECTION:
            return Outcome(ok=False)
        if section in self.state.folded:
            self.state.folded.discard(section)
        else:
            self.state.folded.add(section)
        return Outcome(ok=True, resend={SITES_SURFACE: ("/sshConfig",)})

    async def view_site(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        if self._site(site_id) is None:
            return Outcome(ok=False)
        self.state.selected = site_id
        if self.state.dialog in (
            DETAIL_DIALOG + site_id,
            SKILL_DIALOG + site_id,
            GRAPH_DIALOG + site_id,
        ):
            self.state.dialog = ""
        return Outcome(ok=True, resend={SITES_SURFACE: ("/dialogs",)})

    async def view_skill(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        if self._site(site_id) is None:
            return Outcome(ok=False)
        self.state.selected = site_id
        self.state.dialog = SKILL_DIALOG + site_id
        return Outcome(ok=True, resend={SITES_SURFACE: ("/dialogs",)})

    async def view_graph(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        if self._site(site_id) is None:
            return Outcome(ok=False)
        self.state.selected = site_id
        self.state.dialog = GRAPH_DIALOG + site_id
        return Outcome(ok=True, resend={SITES_SURFACE: ("/dialogs",)})

    async def remove_site(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        if self._site(site_id) is None:
            return Outcome(ok=False)
        self.state.confirming.discard(site_id)
        self.state.dialog = REMOVE_DIALOG + site_id
        return Outcome(ok=True, resend={SITES_SURFACE: ("/dialogs",)})

    async def confirm_remove(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        try:
            removed = self.service.sites.remove(site_id)
        except Refusal as refusal:
            self.state.forget(site_id)
            self.close_site_dialog(site_id)
            self.state.notice = sentence(refusal.message) + "."
            return Outcome(ok=False)
        await self._clear_probe(site_id)
        self.state.forget(site_id)
        self.close_site_dialog(site_id)
        self.remember_removed(removed)
        message = _("Removed {name}", name=removed.title)
        self.state.notice = message + "."
        toast = self.toast(
            message,
            undo={"kind": "removed", "entry": removed.model_dump(mode="json", exclude_none=True)},
        )
        return Outcome(ok=True, toast=toast)

    async def _clear_probe(self, site_id: str) -> None:
        def clear() -> None:
            current = load_probes(self.service.paths)
            if site_id in current:
                current.pop(site_id, None)
                write_json_atomic(probes_file(self.service.paths), current)

        await asyncio.to_thread(clear)

    async def probe_site(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        site = self._site(site_id)
        if site is None:
            return Outcome(ok=False)
        result = await probe_site(site, site.identity or "", "sites", self.service.paths)
        return await self._probed(site, result)

    async def probe_first(self, site_id: str, _values: dict[str, Any]) -> Handler:
        """Probe the site, then return the handler that records what it found."""
        try:
            site = self.service.sites.get(site_id)
        except Refusal:
            return self.probe_site  # it says why under the lock
        result = await probe_site(site, site.identity or "", "sites", self.service.paths)

        async def record(_site_id: str, _values: dict[str, Any]) -> Outcome:
            return await self._probed(site, result)

        return record

    async def _probed(self, site: SiteEntry, result: ProbeResult) -> Outcome:
        current_site = self._site(site.id)
        if current_site is None or _entry_digest(current_site) != _entry_digest(site):
            # A switch, edit or removal happened while Test was in flight: drop the late result.
            return Outcome(ok=True)
        digest = _entry_digest(site)

        def record() -> None:
            current = load_probes(self.service.paths)
            current[site.id] = result.model_dump(mode="json") | {
                "adapter": site.adapter,
                "fingerprint": digest,
            }
            write_json_atomic(probes_file(self.service.paths), current)

        await asyncio.to_thread(record)
        info = getattr(result, "info", None)
        if result.state == "ready" and info is not None:
            now_iso = datetime.now(UTC).isoformat()
            snapshot = snapshot_from_info(
                info,
                tested_at=now_iso,
                ssh_key_used=str(site.config.get("identity_file") or "") or None,
            )
            await asyncio.to_thread(save_site_fact, self.service.paths, site.id, snapshot)
        found = surfaces.probe_text(result.state)
        self.state.notice = f"Probed {site.title}. {found}."
        return Outcome(ok=True)

    async def switch_adapter(self, site_id: str, values: dict[str, Any]) -> Outcome:
        site = self._site(site_id)
        if site is None:
            return Outcome(ok=False)
        adapter = first(values.get("adapter")) or site.adapter
        if adapter == site.adapter:
            self.state.notice = f"{site.title} already uses {protocol_name(adapter)}."
            return Outcome(ok=True, resend={SITES_SURFACE: ("/switch",)})
        try:
            switched = self.service.sites.switch(site_id, adapter)
        except Refusal as refusal:
            return self._fail(site_id, {FORM_ERROR: sentence(refusal.message)})
        await self._clear_probe(site_id)
        self.state.errors.pop(site_id, None)
        await self._saved(switched, f"{switched.title} now uses {protocol_name(adapter)}.")
        return Outcome(ok=True, resend={SITES_SURFACE: ("/switch",)})

    async def set_value(self, subject: str, values: dict[str, Any]) -> Outcome:
        """Change a default, or one site's protocol, security or spending, from a picker."""
        if subject == DEFAULTS_SUBJECT:
            return self._set_defaults(values)
        site = self._site(subject)
        if site is None:
            return Outcome(ok=False)
        column = str(values.get("column") or "")
        value = first(values.get("value"))
        if column == "security":
            return await self._set_security(site, value)
        if column == "protocol":
            return await self._set_protocol(site, value)
        if column == "spend":
            return await self._set_spend(site, value)
        return self._fail(site.id, {FORM_ERROR: f"{column or 'That'} cannot be changed here"})

    def _set_defaults(self, values: dict[str, Any]) -> Outcome:
        # A table row sends one column and its value; the Basic form sends every picker.
        if values.get("column"):
            picked = {str(values["column"]): values.get("value")}
        else:
            picked = {key: values[key] for key in DEFAULTS if key in values}
        listed = {
            name
            for name in registry.OFFERED_PROTOCOLS
            if name in self.forms() and self.forms()[name].listed
        }
        changed: dict[str, Any] = {}
        for column, raw in picked.items():
            value = first(raw)
            if (column == "protocol" and value in listed) or (
                column == "security" and value in SECURITY
            ):
                changed[column] = value
                continue
            if column == "spend":
                try:
                    changed[column] = spend_ask(value)
                except FormError:
                    pass
                else:
                    continue
            self.state.notice = "There is no such default for new sites."
            return Outcome(ok=False, resend={SITES_SURFACE: ("/defaults",)})
        try:
            saved = self.service.sites.set_defaults(
                adapter=changed.get("protocol"),
                policy=changed.get("security"),
                spend=changed.get("spend"),
            )
        except Refusal as refusal:
            self.state.notice = sentence(refusal.message)
            return Outcome(ok=False, resend={SITES_SURFACE: ("/defaults",)})
        self.state.defaults = defaults_state(saved)
        self.state.notice = _("Saved the defaults for new sites") + "."
        return Outcome(ok=True, resend={SITES_SURFACE: ("/defaults",)})

    async def _set_spend(self, site: SiteEntry, value: str) -> Outcome:
        try:
            ask = spend_ask(value)
        except FormError as exc:
            return self._fail(site.id, {FORM_ERROR: str(exc)})
        if ask == site.spend.ask:
            return Outcome(ok=True)
        try:
            saved = self.service.sites.edit(site.id, {"spend": {"ask": ask}})
        except Refusal as refusal:
            return self._fail(site.id, {FORM_ERROR: sentence(refusal.message)})
        self.state.errors.pop(site.id, None)
        await self._saved(saved, f"{saved.title} now {spend_sentence(ask)}.")
        return Outcome(ok=True)

    async def _set_security(self, site: SiteEntry, value: str) -> Outcome:
        if value not in SECURITY:
            return self._fail(site.id, {FORM_ERROR: "Choose Secure or Open"})
        if value == site.policy:
            return Outcome(ok=True)
        try:
            saved = self.service.sites.edit(site.id, {"policy": value})
        except Refusal as refusal:
            return self._fail(site.id, {FORM_ERROR: sentence(refusal.message)})
        self.state.errors.pop(site.id, None)
        await self._saved(saved, f"{saved.title} is now {SECURITY[value][0]}.")
        return Outcome(ok=True)

    async def _set_protocol(self, site: SiteEntry, value: str) -> Outcome:
        if value == site.adapter:
            return Outcome(ok=True)
        if value in site.alternatives:
            return await self.switch_adapter(site.id, {"adapter": [value]})
        if value not in registry.OFFERED_PROTOCOLS or value not in self.forms():
            return self._fail(site.id, {FORM_ERROR: f"Protocol {value} is not available here"})
        try:
            config = registry.validate_config(value, {})
        except Refusal:
            # It needs settings first: open the form, and use it once they are saved.
            self.state.pending[site.id] = value
            self.state.editing.add(site.id)
            self.state.dialog = EDIT_DIALOG + site.id
            self.state.confirming.discard(site.id)
            self.state.errors.pop(site.id, None)
            name = protocol_name(value)
            self.state.notice = f"Fill in {site.title}'s {name} settings, then save to use {name}."
            return Outcome(ok=True, resend={SITES_SURFACE: (f"/drafts/{site.id}",)})
        settings = config.model_dump(mode="json", exclude_defaults=True)
        try:
            self.service.sites.edit(
                site.id, {"alternatives": site.alternatives | {value: settings}}
            )
        except Refusal as refusal:
            return self._fail(site.id, {FORM_ERROR: sentence(refusal.message)})
        return await self.switch_adapter(site.id, {"adapter": [value]})

    async def connect_site(self, site_id: str, _values: dict[str, Any]) -> Outcome:
        site = self._site(site_id)
        if site is None:
            return Outcome(ok=False)
        provider: Any = self.service.ask_provider
        existing_id = self.state.sign_ins.get(site_id)
        if existing_id:
            existing = self.service.asks.get(existing_id)
            if existing is not None and existing.site == site_id and ask_outcome(existing) is None:
                snap_fn: Callable[[Any], Any] | None = getattr(provider, "sign_in_snapshot", None)
                snap = as_dict(snap_fn(existing)) if callable(snap_fn) else {}
                if snap.get("state") == "running":
                    self.state.dialog = SIGN_IN_DIALOG + site_id
                    return Outcome(ok=True, resend={SITES_SURFACE: (SIGN_IN_PATH,)})
            cancel_fn: Callable[[str], Awaitable[Any]] | None = getattr(
                provider, "cancel_sign_in", None
            )
            if callable(cancel_fn):
                await cancel_fn(existing_id)
        try:
            adapter = self.service.adapter_for(site, "describe")
            # The person asked to sign in: offer it without reaching the site first.
            need = await adapter.sign_in_offer()
            if need is None:
                self.state.sign_ins.pop(site_id, None)
                self.state.links.pop(site_id, None)
                self.state.sign_in_status.pop(site_id, None)
                self.state.notice = f"{site.title} needs no sign-in."
                return Outcome(ok=True)
            uses_askpass: Callable[[SiteEntry, Any], bool] | None = getattr(
                provider, "uses_askpass", None
            )
            start_sign_in: Callable[[Any], Awaitable[Any]] | None = getattr(
                provider, "start_sign_in", None
            )
            if callable(uses_askpass) and callable(start_sign_in) and uses_askpass(site, need):
                ask = await self.service.ask_provider.url(site=site, operation_id=None, need=need)
                await start_sign_in(ask)
                self.state.sign_ins[site_id] = ask.ask_id
                self.state.links.pop(site_id, None)
                self.state.dialog = SIGN_IN_DIALOG + site_id
                return Outcome(ok=True, resend={SITES_SURFACE: (SIGN_IN_PATH,)})
            ask = await self.service.ask_provider.url(site=site, operation_id=None, need=need)
            url = self.service.ask_provider.page_address(ask)
        except Refusal as refusal:
            return self._fail(site_id, {FORM_ERROR: sentence(refusal.message)})
        if not url:
            return self._fail(site_id, {FORM_ERROR: "There is no sign-in page to offer here"})
        # The tab keeps the ask, not its address: the page moves when relay restarts, and
        # an answered ask has no page to offer (:meth:ComputeTab.sign_in_links).
        self.state.sign_ins[site_id] = ask.ask_id
        self.state.links[site_id] = url
        self.state.sign_in_status.pop(site_id, None)
        self.state.dialog = SIGN_IN_DIALOG + site_id
        self.state.notice = f"Open the sign-in page for {site.title}."
        return Outcome(ok=True)

    async def sign_in_answer(self, site_id: str, values: dict[str, Any]) -> Outcome:
        """Answer an active in-CLIO SSH sign-in prompt without logging or saving the secret."""
        ask_id = self.state.sign_ins.get(site_id)
        ask = self.service.asks.get(ask_id) if ask_id else None
        if ask is None:
            return Outcome(ok=False)
        provider: Any = self.service.ask_provider
        answer_prompt: Callable[[Any, str, str], Awaitable[Any]] | None = getattr(
            provider, "answer_prompt", None
        )
        if not callable(answer_prompt):
            return Outcome(ok=False)
        prompt_id = str(values.get("prompt_id") or "")
        if not prompt_id:
            snap_fn: Callable[[Any], Any] | None = getattr(provider, "sign_in_snapshot", None)
            snap = as_dict(snap_fn(ask)) if callable(snap_fn) else {}
            prompt = as_dict(snap.get("prompt"))
            if prompt:
                prompt_id = str(prompt.get("prompt_id") or "")
        if not prompt_id:
            return Outcome(ok=True, resend={SITES_SURFACE: (SIGN_IN_PATH,)})
        answer = "" if values.get("answer") is None else str(values.get("answer"))
        await answer_prompt(ask, prompt_id, answer)
        return Outcome(ok=True, resend={SITES_SURFACE: (SIGN_IN_PATH,)})


def _entry_digest(site: SiteEntry) -> str:
    return hashlib.sha256(site.model_dump_json().encode()).hexdigest()[:16]
