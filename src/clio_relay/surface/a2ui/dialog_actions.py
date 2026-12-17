"""What the Compute page's dialogs and toasts do (RL32).

The add dialog keeps its draft in the page's state, so a re-render shows what
the person picked. Test tries the endpoint the draft stands for without saving
it; Save site adds it only when the last test passed on that same draft.
Adding and removing raise a toast with Undo, and a removed endpoint stays
offered in the Saved tab.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import TYPE_CHECKING, Any

from clio_relay import catalog
from clio_relay.adapters.worker.config import save_rendezvous_token
from clio_relay.identity.probe import try_site
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.a2ui.components import event
from clio_relay.surface.a2ui.dialog import SAVABLE, DialogInputs, passed
from clio_relay.surface.a2ui.forms import FORM_ERROR, Form
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.newsite import (
    CATALOG_TAB,
    REMOVED,
    SAVED_TAB,
    SSH_REACHED,
    Built,
    build,
    catalog_matches,
    draft_key,
    own_alias,
    reaches,
    ready_line,
    removed_record,
    saved_items,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_DIALOG,
    ADD_SUBJECT,
    EDIT_DIALOG,
    HOST_SIGN_IN,
    REMOVED_KEPT,
    SIGN_IN_DIALOG,
    SIGN_IN_PATH,
    SITES_SURFACE,
    UNDO,
    UNDO_SUBJECT,
    TabState,
    protocol_name,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict, first, sentence

if TYPE_CHECKING:
    from clio_relay.surface.a2ui.actions import Handler, Outcome
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

TEST_TIMEOUT_S = 90.0
"""How long Test waits for a site to answer before it calls it unreachable."""
_DRAFT_KEYS = (
    "tab",
    "site",
    "saved",
    "savedProtocol",
    "protocol",
    "ownProtocol",
    "own",
    "config",
)
_PICKED = {"site", "saved", "protocol", "ownProtocol"}
DIALOG_PATHS = ("/dialogs", "/add", SIGN_IN_PATH, "/sshConfig")
"""The page's dialog data, sent again after every action since a component update has none."""


def extract_worker_token(adapter: str, config: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
    """Remove a pasted rendezvous token from a worker config before storing ``sites.yaml``."""
    if adapter != "worker":
        return config, None
    rendezvous = as_dict(config.get("rendezvous"))
    if not rendezvous:
        return config, None
    raw = rendezvous.get("token")
    if not isinstance(raw, str) or not raw.strip():
        if "token" not in rendezvous:
            return config, None
        clean = {k: v for k, v in rendezvous.items() if k != "token"}
        return {**config, "rendezvous": clean}, None
    clean = {k: v for k, v in rendezvous.items() if k != "token"}
    return {**config, "rendezvous": clean}, raw.strip()


def _outcome(ok: bool, toast: dict[str, Any] | None = None) -> Outcome:
    from clio_relay.surface.a2ui.actions import Outcome

    return Outcome(ok=ok, resend={SITES_SURFACE: DIALOG_PATHS}, toast=toast)


def clean_draft(values: dict[str, Any]) -> dict[str, Any]:
    """Return the add dialog's draft as the page sent it, without the fields it adds."""
    found = {key: values[key] for key in _DRAFT_KEYS if key in values}
    found["save"] = as_dict(values.get("save"))
    return found


class DialogActions:
    """The dialogs' actions. :class:`~clio_relay.surface.a2ui.tab.ComputeTab` supplies the rest."""

    service: RelayService
    state: TabState
    tokens: ActionTokens
    _test_id: str = ""
    _test_task: asyncio.Task[Any] | None = None

    def forms(self) -> dict[str, Form]:
        raise NotImplementedError

    async def test_first(self, _subject: str, values: dict[str, Any]) -> Handler:
        raise NotImplementedError

    def testing_status(self) -> str:
        """Return the live status line for an in-flight Add site test, or ``""``."""
        active = as_dict(self.state.add.get("testing"))
        if not active or self.state.dialog != ADD_DIALOG:
            return ""
        started_at = active.get("started_at")
        if (
            isinstance(started_at, (int, float))
            and time.time() - started_at > TEST_TIMEOUT_S + 15.0
        ):
            return ""
        return str(active.get("line") or "")

    def _cancel_test(self) -> bool:
        """Cancel any in-flight Add site test (in this process or another) and drop its result."""
        active = as_dict(self.state.add.pop("testing", None))
        was_running = bool(
            active or self._test_id or (self._test_task is not None and not self._test_task.done())
        )
        self._test_id = ""
        task = self._test_task
        self._test_task = None
        if task is not None and not task.done():
            task.cancel()
        return was_running

    async def _saved(self, site: SiteEntry, done: str) -> None:
        raise NotImplementedError

    def _set_defaults(self, values: dict[str, Any]) -> Outcome:
        raise NotImplementedError

    def _saved_sites(self) -> list[SiteEntry]:
        try:
            return list(self.service.sites.list())
        except Refusal:
            return []

    def _taken(self) -> list[str]:
        return [site.id for site in self._saved_sites()]

    def dialog_inputs(self) -> DialogInputs:
        """Return what the dialogs list: the catalog's sites and the Saved tab's computers."""
        try:
            sites = catalog.grouped()
        except Refusal as refusal:
            logger.warning("reading the catalog for the add dialog: %s", refusal.message)
            sites = []
        saved_sites = self._saved_sites()
        return DialogInputs(
            sites=sites,
            saved=saved_items(self.state.removed, [site.id for site in saved_sites]),
            added=catalog_matches(sites, saved_sites),
        )

    def toast(
        self, message: str, tone: str = "positive", undo: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Return a toast; with ``undo``, it offers Undo, which reverses what ``undo`` names."""
        found: dict[str, Any] = {"message": message, "tone": tone}
        if undo is not None:
            self.state.undo = undo
            found["undo"] = {
                "label": _("Undo"),
                "action": event(UNDO, {"token": self.tokens.mint(UNDO, UNDO_SUBJECT)}),
            }
        return found

    # Opening and closing

    async def open_dialog(self, subject: str, values: dict[str, Any]) -> Outcome:
        if subject == ADD_SUBJECT:
            self._cancel_test()
            picked = first(values.get("value"))
            if picked:
                item = next(
                    (entry for entry in self.dialog_inputs().saved if entry.key == picked), None
                )
                self.state.add = {
                    "draft": {
                        "tab": SAVED_TAB,
                        "saved": picked,
                        "savedProtocol": item.adapter if item is not None else "",
                    }
                }
            elif self.state.dialog != ADD_DIALOG:
                self.state.add = {}
            self.state.dialog = ADD_DIALOG
            self.state.errors.pop(ADD_DIALOG, None)
        else:
            return _outcome(False)
        return _outcome(True)

    async def close_dialog(self, subject: str, _values: dict[str, Any]) -> Outcome:
        if subject == ADD_SUBJECT:
            self._cancel_test()
            self.state.add = {}
            self.state.errors.pop(ADD_DIALOG, None)
            if self.state.dialog == ADD_DIALOG:
                self.state.dialog = ""
        return _outcome(True)

    async def stop_test(self, subject: str, _values: dict[str, Any]) -> Outcome:
        if subject != ADD_SUBJECT:
            return _outcome(False)
        was_running = self._cancel_test()
        if was_running and self.state.dialog == ADD_DIALOG:
            draft = as_dict(self.state.add.get("draft"))
            self.state.add["test"] = {
                "state": "stopped",
                "key": draft_key(draft),
                "line": _("Test stopped"),
            }
            self.state.errors.pop(ADD_DIALOG, None)
        return _outcome(True)

    def close_site_dialog(self, site_id: str) -> None:
        """Close the edit or sign-in dialog of ``site_id``, if it is the one open."""
        if self.state.dialog in (EDIT_DIALOG + site_id, SIGN_IN_DIALOG + site_id):
            self.state.dialog = ""

    # The add dialog

    def _set_draft(self, values: dict[str, Any]) -> dict[str, Any]:
        draft = clean_draft(values)
        self.state.add["draft"] = draft
        self.state.dialog = ADD_DIALOG
        return draft

    def _forget_test(self) -> None:
        self.state.add.pop("test", None)
        self.state.add.pop("facts", None)
        self.state.add.pop("view", None)
        self.state.add.pop("duplicate", None)

    async def pick(self, _subject: str, values: dict[str, Any]) -> Outcome:
        column = str(values.get("column") or "")
        if column.startswith("config:"):
            parts = column.split(":", 2)
            if len(parts) != 3 or not parts[1] or not parts[2]:
                return _outcome(False)
            _, adapter, field_key = parts
            self._cancel_test()
            draft = self._set_draft(values)
            configs = as_dict(draft.get("config"))
            current = as_dict(configs.get(adapter))
            draft["config"] = configs | {adapter: current | {field_key: first(values.get("value"))}}
            self._forget_test()
            self.state.errors.pop(ADD_DIALOG, None)
            return _outcome(True)
        if column not in _PICKED:
            return _outcome(False)
        self._cancel_test()
        draft = self._set_draft(values)
        draft[column] = first(values.get("value"))
        if column == "site":
            draft["tab"] = CATALOG_TAB
            found = {site.id: site for site in self.dialog_inputs().sites}
            group = found.get(draft["site"])
            draft["protocol"] = group.ways[0].adapter if group is not None else ""
        elif column == "saved":
            draft["tab"] = SAVED_TAB
            item = next(
                (item for item in self.dialog_inputs().saved if item.key == draft["saved"]), None
            )
            draft["savedProtocol"] = item.adapter if item is not None else ""
        if column in ("site", "protocol"):
            self._prefill_alias(draft)
        self._forget_test()
        self.state.errors.pop(ADD_DIALOG, None)
        return _outcome(True)

    def where_tested(self, values: dict[str, Any], row: str = "") -> list[dict[str, Any]]:
        """Return where Test connects for the draft in ``values``, or a probe of ``row``.

        CLIO asks this when the person presses the button (:data:`REACHES`), so a host
        typed just before is covered. It reads ``ssh -G`` and connects nowhere.
        """
        try:
            if row:
                return reaches(self.service.sites.get(row))
            return reaches(self._build(clean_draft(values)).entry)
        except (Refusal, ValueError, OSError):
            return []

    def _prefill_alias(self, draft: dict[str, Any]) -> None:
        """Fill the chosen protocol's ssh host with a host already entered or the person's alias."""
        protocol = str(draft.get("protocol") or "")
        if protocol not in SSH_REACHED:
            return
        configs = as_dict(draft.get("config"))
        current = as_dict(configs.get(protocol))
        if current.get("ssh_profile"):
            return
        entered = next(
            (
                str(as_dict(configs.get(other)).get("ssh_profile") or "").strip()
                for other in SSH_REACHED
                if other != protocol
            ),
            "",
        )
        found = {site.id: site for site in self.dialog_inputs().sites}
        group = found.get(str(draft.get("site") or ""))
        alias = entered or own_alias(
            group.address if group is not None else None,
            names=(group.id, group.name) if group is not None else (),
        )
        if alias:
            draft["config"] = configs | {protocol: current | {"ssh_profile": alias}}

    async def back(self, _subject: str, values: dict[str, Any]) -> Outcome:
        self._cancel_test()
        self._set_draft(values)
        self._forget_test()
        self.state.errors.pop(ADD_DIALOG, None)
        return _outcome(True)

    def _build(self, draft: dict[str, Any], final: bool = False) -> Built:
        inputs = self.dialog_inputs()
        return build(
            draft,
            self.service.sites,
            self.forms(),
            self.state.removed,
            final=final,
            sites=inputs.sites,
        )

    def _start_test(self, values: dict[str, Any]) -> tuple[Built, dict[str, Any], str, str] | None:
        """Prepare an Add site test under the tab lock and mark it in progress."""
        self._cancel_test()
        draft = self._set_draft(values)
        self._forget_test()
        built = self._build(draft)
        if built.entry is None:
            self.state.errors[ADD_DIALOG] = built.errors
            return None
        self.state.errors.pop(ADD_DIALOG, None)
        test_id = uuid.uuid4().hex
        self._test_id = test_id
        protocol = protocol_name(built.entry.adapter)
        started_key = draft_key(draft)
        line = _("Testing {site} over {protocol}…", site=built.title, protocol=protocol)
        self.state.add["testing"] = {
            "id": test_id,
            "line": line,
            "key": started_key,
            "started_at": time.time(),
        }
        return built, draft, test_id, started_key

    def _apply_test(
        self,
        built: Built,
        test_id: str,
        started_key: str,
        result: tuple[str, str | None, Any] | None,
        seconds: float,
    ) -> Outcome:
        """Record a finished test under the tab lock, dropping stale or cancelled ones."""
        from clio_relay.surface.a2ui.actions import Outcome

        active = as_dict(self.state.add.get("testing"))
        if (
            result is None
            or self._test_id != test_id
            or active.get("id") != test_id
            or self.state.dialog != ADD_DIALOG
            or draft_key(as_dict(self.state.add.get("draft"))) != started_key
        ):
            if active.get("id") == test_id:
                self.state.add.pop("testing", None)
                return Outcome(ok=True, resend={SITES_SURFACE: DIALOG_PATHS})
            return Outcome(ok=True, persist=False)
        self.state.add.pop("testing", None)
        if self._test_id == test_id:
            self._test_id = ""
        entry = built.entry
        assert entry is not None
        state, detail, info = result
        protocol = protocol_name(entry.adapter)
        draft = as_dict(self.state.add.get("draft"))
        test: dict[str, Any] = {"state": state, "key": started_key}
        if state in SAVABLE:
            save = as_dict(draft.get("save"))
            # The draft holds every field, empty until the person fills it: fill the empty ones.
            filled = {"name": built.title, "policy": [self.state.default("security")]}
            from clio_relay.surface.a2ui.surfaces import spend_draft
            from clio_relay.surface.a2ui.values import spend_ask

            filled.update(spend_draft(spend_ask(self.state.default("spend"))))
            for key, value in filled.items():
                if save.get(key) in (None, "", []):
                    save[key] = value
            draft["save"] = save
            self.state.add["draft"] = draft
        if state == "ready":
            test["line"] = ready_line(built.title, entry.adapter, info, seconds)
            if detail:
                test["detail"] = detail
        elif state == "needs_sign_in":
            provider = (entry.identity or entry.adapter).lower()
            test["line"] = _(
                "{protocol} needs your {provider} sign-in first",
                protocol=protocol,
                provider=provider.upper() if len(provider) <= 4 else provider.capitalize(),
            )
            if detail:
                test["detail"] = detail
            if provider in self.service.paths.grant_files:
                test["host_sign_in"] = HOST_SIGN_IN + provider
        elif state == "missing_allocation":
            test["line"] = _("Reached {site}, but this account has no allocation", site=built.title)
        elif state == "not_configured":
            test["line"] = _("Cannot use these {protocol} settings", protocol=protocol)
            if detail:
                test["detail"] = sentence(detail)
        else:
            where = built.address or built.title
            test["line"] = _("Can't reach {address}", address=where)
            if detail:
                test["detail"] = sentence(detail)
            elif state == "unreachable":
                test["detail"] = _("No answer in {seconds} s", seconds=f"{seconds:.0f}")
        self.state.add["test"] = test
        self.state.add["facts"] = built.facts
        self.state.add["view"] = "test"
        return _outcome(state == "ready")

    async def test_endpoint(self, _subject: str, values: dict[str, Any]) -> Outcome:
        started = self._start_test(values)
        if started is None:
            return _outcome(False)
        built, _draft, test_id, started_key = started
        assert built.entry is not None
        started_at = time.monotonic()
        result: tuple[str, str | None, Any] | None = None
        if self._test_id == test_id:
            task = asyncio.create_task(try_site(built.entry, self.service.paths, once=True))
            self._test_task = task
            try:
                result = await asyncio.wait_for(task, TEST_TIMEOUT_S)
            except asyncio.CancelledError:
                if self._test_id == test_id:
                    self._test_id = ""
                    if as_dict(self.state.add.get("testing")).get("id") == test_id:
                        self.state.add.pop("testing", None)
                    raise
                result = None
            except TimeoutError:
                result = ("unreachable", None, None)
            finally:
                if self._test_task is task:
                    self._test_task = None
        seconds = time.monotonic() - started_at
        return self._apply_test(built, test_id, started_key, result, seconds)

    async def save_endpoint(self, _subject: str, values: dict[str, Any]) -> Outcome:
        self._cancel_test()
        draft = self._set_draft(values)
        if not passed(self.state):
            self.state.errors[ADD_DIALOG] = {FORM_ERROR: _("Test it again before you save it")}
            return _outcome(False)
        built = self._build(draft, final=True)
        if built.entry is None:
            self.state.errors[ADD_DIALOG] = built.errors
            return _outcome(False)
        entry = built.entry
        clean_config, pasted_token = extract_worker_token(entry.adapter, entry.config)
        clean_alts: dict[str, dict[str, Any]] = {}
        for alt_name, alt_cfg in entry.alternatives.items():
            cleaned, alt_token = extract_worker_token(alt_name, alt_cfg)
            clean_alts[alt_name] = cleaned
            if alt_token and not pasted_token:
                pasted_token = alt_token
        if pasted_token is not None or clean_config is not entry.config:
            entry = entry.model_copy(update={"config": clean_config, "alternatives": clean_alts})
        try:
            added = self.service.sites.add(entry)
        except Refusal as refusal:
            existing = str(refusal.data.get("existing") or "")
            if existing:
                try:
                    return await self._update_instead(
                        self.service.sites.get(existing), entry, pasted_token
                    )
                except Refusal:
                    pass
            if refusal.reason is RefusalReason.SITE_EXISTS:
                message = _("A site named {id} exists", id=entry.id)
            else:
                message = sentence(refusal.message)
            self.state.errors[ADD_DIALOG] = {FORM_ERROR: message}
            return _outcome(False)
        if pasted_token:
            save_rendezvous_token(
                self.service.paths.adapter_dir(added.id, "worker"),
                pasted_token,
                site_id=added.id,
            )
        picked = str(draft.get("saved") or "")
        if draft.get("tab") == SAVED_TAB and picked.startswith(REMOVED):
            self._unremember(added.id)
        self.state.add = {}
        self.state.errors.pop(ADD_DIALOG, None)
        self.state.dialog = ""
        done = _("Added {name}", name=added.title)
        self.state.notice = ""
        await self._saved(added, done + ".")
        message = self.state.notice.rstrip(".") or done
        self.state.notice = ""
        tone = "positive" if message == done else "warning"
        return _outcome(True, self.toast(message, tone, {"kind": "added", "id": added.id}))

    async def _update_instead(
        self, dup: SiteEntry, entry: SiteEntry, pasted_token: str | None = None
    ) -> Outcome:
        """Offer to update ``dup``, which ``entry`` repeats; on the second Save, update it."""
        marked = as_dict(self.state.add.get("duplicate"))
        if marked.get("id") != dup.id:
            self.state.add["duplicate"] = {"id": dup.id, "title": dup.title}
            self.state.errors.pop(ADD_DIALOG, None)
            return _outcome(False)
        # The row keeps the person's name, security and spending; only how it is reached changes.
        changes = {"adapter": entry.adapter, "config": entry.config}
        try:
            updated = self.service.sites.edit(dup.id, changes)
        except Refusal as refusal:
            self.state.errors[ADD_DIALOG] = {FORM_ERROR: sentence(refusal.message)}
            return _outcome(False)
        if pasted_token:
            save_rendezvous_token(
                self.service.paths.adapter_dir(updated.id, "worker"),
                pasted_token,
                site_id=updated.id,
            )
        self.state.add = {}
        self.state.errors.pop(ADD_DIALOG, None)
        self.state.dialog = ""
        done = _("Updated {name}", name=updated.title)
        self.state.notice = ""
        await self._saved(updated, done + ".")
        message = self.state.notice.rstrip(".") or done
        self.state.notice = ""
        return _outcome(True, self.toast(message, "positive" if message == done else "warning"))

    # Removing and Undo

    def remember_removed(self, entry: SiteEntry) -> None:
        """Offer ``entry`` back in the Saved tab, newest first."""
        kept = [
            item for item in self.state.removed if as_dict(item.get("entry")).get("id") != entry.id
        ]
        self.state.removed = [removed_record(entry), *kept][:REMOVED_KEPT]

    def _unremember(self, site_id: str) -> None:
        self.state.removed = [
            item for item in self.state.removed if as_dict(item.get("entry")).get("id") != site_id
        ]

    async def undo(self, _subject: str, _values: dict[str, Any]) -> Outcome:
        undo, self.state.undo = self.state.undo, {}
        kind = undo.get("kind")
        try:
            if kind == "added":
                gone = self.service.sites.remove(str(undo.get("id") or ""))
                self.state.forget(gone.id)
                return _outcome(True, self.toast(_("Removed {name}", name=gone.title)))
            if kind == "removed":
                entry = SiteEntry.model_validate(as_dict(undo.get("entry")))
                back = self.service.sites.add(entry)
                self._unremember(back.id)
                self.state.notice = ""
                done = _("Put {name} back", name=back.title)
                await self._saved(back, done + ".")
                message = self.state.notice.rstrip(".") or done
                self.state.notice = ""
                return _outcome(True, self.toast(message))
        except (Refusal, ValueError) as exc:
            text = exc.message if isinstance(exc, Refusal) else str(exc)
            return _outcome(False, self.toast(sentence(text), "negative"))
        return _outcome(False, self.toast(_("There is nothing to undo"), "neutral"))
