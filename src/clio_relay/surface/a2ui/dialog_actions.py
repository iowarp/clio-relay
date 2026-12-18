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
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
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
    STEP_COMPUTER,
    STEP_PROTOCOL,
    STEP_SAVE,
    STEP_TEST,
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
from clio_relay.surface.a2ui.site_details import (
    ALLOC_NONE,
    load_site_facts,
    record_live_test,
    recorded_live_tests,
    save_site_fact,
    snapshot_from_info,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_DIALOG,
    ADD_SUBJECT,
    DETAIL_DIALOG,
    EDIT_DIALOG,
    GRAPH_DIALOG,
    HOST_SIGN_IN,
    REMOVE_DIALOG,
    REMOVED_KEPT,
    SIGN_IN_DIALOG,
    SIGN_IN_PATH,
    SITES_SURFACE,
    SKILL_DIALOG,
    UNDO,
    UNDO_SUBJECT,
    TabState,
    protocol_label,
    protocol_name,
    scheduler_name,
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
    "step",
    "address",
    "tab",
    "site",
    "saved",
    "savedProtocol",
    "protocol",
    "ownProtocol",
    "own",
    "config",
    "detected_interactive",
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
        """Return what the dialogs list: catalog sites, saved SSH hosts, recorded tests, facts."""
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
            recorded_tests=recorded_live_tests(self.service.paths),
            site_facts=load_site_facts(self.service.paths),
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
            await self._cancel_add_sign_in()
            picked = first(values.get("value"))
            if picked:
                item = next(
                    (entry for entry in self.dialog_inputs().saved if entry.key == picked), None
                )
                adapter = item.adapter if item is not None else "ssh"
                address = ""
                cfg: dict[str, Any] = {}
                if item is not None and item.host is not None:
                    address = item.host.hostname or item.host.alias
                    if adapter in SSH_REACHED:
                        cfg = {adapter: {"ssh_profile": item.host.alias}}
                elif item is not None and item.removed is not None:
                    address = str(item.removed.get("address") or item.title)
                    cfg = {adapter: as_dict(item.removed.get("config"))}
                # Set up on an ~/.ssh/config host jumps straight to Step 2 (Connection protocol).
                self.state.add = {
                    "draft": {
                        "step": STEP_PROTOCOL,
                        "address": address,
                        "saved": picked,
                        "savedProtocol": adapter,
                        "protocol": adapter,
                        "config": cfg,
                    }
                }
            elif self.state.dialog != ADD_DIALOG:
                self.state.add = {"draft": {"step": STEP_COMPUTER, "protocol": "ssh"}}
            self.state.dialog = ADD_DIALOG
            self.state.errors.pop(ADD_DIALOG, None)
        else:
            return _outcome(False)
        return _outcome(True)

    async def _cancel_add_sign_in(self) -> None:
        ask_id = str(self.state.add.pop("sign_in_ask", "") or "")
        self.state.add.pop("sign_in", None)
        if ask_id:
            cancel_fn: Callable[[str], Awaitable[Any]] | None = getattr(
                self.service.ask_provider, "cancel_sign_in", None
            )
            if callable(cancel_fn):
                await cancel_fn(ask_id)

    async def close_dialog(self, subject: str, _values: dict[str, Any]) -> Outcome:
        if subject == ADD_SUBJECT:
            self._cancel_test()
            await self._cancel_add_sign_in()
            self.state.add = {}
            self.state.errors.pop(ADD_DIALOG, None)
            if self.state.dialog == ADD_DIALOG:
                self.state.dialog = ""
        return _outcome(True)

    async def stop_test(self, subject: str, _values: dict[str, Any]) -> Outcome:
        if subject != ADD_SUBJECT:
            return _outcome(False)
        was_running = self._cancel_test()
        had_sign_in = bool(self.state.add.get("sign_in_ask"))
        await self._cancel_add_sign_in()
        if (was_running or had_sign_in) and self.state.dialog == ADD_DIALOG:
            draft = as_dict(self.state.add.get("draft"))
            draft["step"] = STEP_TEST
            self.state.add["draft"] = draft
            self.state.add["test"] = {
                "state": "stopped",
                "key": draft_key(draft),
                "line": _("Test stopped"),
            }
            self.state.errors.pop(ADD_DIALOG, None)
        return _outcome(True)

    def close_site_dialog(self, site_id: str) -> None:
        """Close any site-scoped dialog for ``site_id`` if it is currently open."""
        if self.state.dialog in (
            EDIT_DIALOG + site_id,
            SIGN_IN_DIALOG + site_id,
            REMOVE_DIALOG + site_id,
            DETAIL_DIALOG + site_id,
            SKILL_DIALOG + site_id,
            GRAPH_DIALOG + site_id,
        ):
            self.state.dialog = ""

    # The add dialog

    def _set_draft(self, values: dict[str, Any]) -> dict[str, Any]:
        prev = as_dict(self.state.add.get("draft"))
        draft = clean_draft(values)
        # Preserve step and detected_interactive when a client payload omits them.
        if "step" not in draft and "step" in prev:
            draft["step"] = prev["step"]
        if "detected_interactive" not in draft and "detected_interactive" in prev:
            draft["detected_interactive"] = prev["detected_interactive"]
        self.state.add["draft"] = draft
        self.state.dialog = ADD_DIALOG
        return draft

    def _forget_test(self) -> None:
        self.state.add.pop("test", None)
        self.state.add.pop("facts", None)
        self.state.add.pop("view", None)
        self.state.add.pop("duplicate", None)
        self.state.add.pop("snapshot", None)

    def _prefill_catalog_configs(self, draft: dict[str, Any], site_id: str) -> None:
        """Pre-fill config fields for each way of a selected catalog facility."""
        found = {site.id: site for site in self.dialog_inputs().sites}
        group = found.get(site_id)
        if group is None:
            return
        if group.address:
            draft["address"] = group.address
        configs = dict(as_dict(draft.get("config")))
        alias = own_alias(group.address, names=(group.id, group.name))
        for way in group.ways:
            try:
                source = catalog.site(way.entry)
                listed = source.to_site(None, way.adapter)
            except Refusal:
                continue
            current = as_dict(configs.get(way.adapter))
            merged = dict(listed.config) | {k: v for k, v in current.items() if v not in (None, "")}
            if way.adapter in SSH_REACHED and not merged.get("ssh_profile"):
                merged["ssh_profile"] = alias or group.address or ""
            configs[way.adapter] = merged
        draft["config"] = configs

    async def pick(self, _subject: str, values: dict[str, Any]) -> Outcome:
        column = str(values.get("column") or "")
        if column == "save:account":
            draft = self._set_draft(values)
            save = as_dict(draft.get("save"))
            save["account"] = first(values.get("value")) or ALLOC_NONE
            draft["save"] = save
            self.state.errors.pop(ADD_DIALOG, None)
            return _outcome(True)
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
        await self._cancel_add_sign_in()
        draft = self._set_draft(values)
        chosen = first(values.get("tab")) or first(values.get("value"))
        draft[column] = chosen
        if column == "site":
            draft["tab"] = CATALOG_TAB
            found = {site.id: site for site in self.dialog_inputs().sites}
            group = found.get(chosen)
            draft["protocol"] = group.ways[0].adapter if group is not None else "ssh"
            self._prefill_catalog_configs(draft, chosen)
        elif column == "saved":
            draft["tab"] = SAVED_TAB
            item = next((item for item in self.dialog_inputs().saved if item.key == chosen), None)
            draft["savedProtocol"] = item.adapter if item is not None else "ssh"
            draft["protocol"] = draft["savedProtocol"]
        if column in ("site", "protocol"):
            self._prefill_alias(draft)
        self._forget_test()
        self.state.errors.pop(ADD_DIALOG, None)
        return _outcome(True)

    async def step_next(self, _subject: str, values: dict[str, Any]) -> Outcome:
        """Advance the 4-step Add site dialog: Computer -> Protocol, or Test -> Save."""
        draft = self._set_draft(values)
        current_step = draft.get("step")
        step = current_step if isinstance(current_step, int) else STEP_COMPUTER
        if step == STEP_COMPUTER:
            address = str(draft.get("address") or "").strip()
            site_id = str(draft.get("site") or "").strip()
            saved_key = str(draft.get("saved") or "").strip()
            if not address and not site_id and not saved_key:
                self.state.errors[ADD_DIALOG] = {
                    "add.address": _("Enter a cluster address or pick a facility")
                }
                return _outcome(False)
            # Match a typed address against catalog sites automatically when no site was picked.
            if not site_id and address:
                wanted = address.rpartition("@")[-1].strip().lower().rstrip(".")
                match = next(
                    (
                        item
                        for item in self.dialog_inputs().sites
                        if (item.address or "").strip().lower().rstrip(".") == wanted
                    ),
                    None,
                )
                if match is not None:
                    site_id = match.id
                    draft["site"] = site_id
            if site_id:
                self._prefill_catalog_configs(draft, site_id)
                if not draft.get("protocol"):
                    group = next(
                        (item for item in self.dialog_inputs().sites if item.id == site_id), None
                    )
                    draft["protocol"] = group.ways[0].adapter if group is not None else "ssh"
            else:
                draft.setdefault("protocol", "ssh")
            self._prefill_alias(draft)
            draft["step"] = STEP_PROTOCOL
            self.state.errors.pop(ADD_DIALOG, None)
            return _outcome(True)
        if step == STEP_TEST:
            if not passed(self.state):
                self.state.errors[ADD_DIALOG] = {
                    FORM_ERROR: _("Complete the connection test before saving")
                }
                return _outcome(False)
            draft["step"] = STEP_SAVE
            self.state.errors.pop(ADD_DIALOG, None)
            return _outcome(True)
        return _outcome(True)

    async def test_answer(self, _subject: str, values: dict[str, Any]) -> Outcome:
        """Answer an inline SSH prompt or host-key confirmation inside Step 3."""
        ask_id = str(self.state.add.get("sign_in_ask") or "")
        ask = self.service.asks.get(ask_id) if ask_id else None
        if ask is None:
            return _outcome(False)
        provider: Any = self.service.ask_provider
        answer_prompt: Callable[[Any, str, str], Awaitable[Any]] | None = getattr(
            provider, "answer_prompt", None
        )
        if not callable(answer_prompt):
            return _outcome(False)
        prompt_id = str(values.get("prompt_id") or "")
        if not prompt_id:
            snap_fn: Callable[[Any], Any] | None = getattr(provider, "sign_in_snapshot", None)
            snap = as_dict(snap_fn(ask)) if callable(snap_fn) else {}
            prompt = as_dict(snap.get("prompt"))
            if prompt:
                prompt_id = str(prompt.get("prompt_id") or "")
        if not prompt_id:
            return _outcome(True)
        raw_answer = values.get("value")
        if raw_answer is None:
            raw_answer = values.get("answer")
        answer = "" if raw_answer is None else str(raw_answer)
        await answer_prompt(ask, prompt_id, answer)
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
        """Fill the chosen protocol's ssh host with a host already entered, alias, or address."""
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
        address = str(draft.get("address") or "").strip()
        target_addr = group.address if (group is not None and group.address) else address
        alias = (
            entered
            or own_alias(
                target_addr or None,
                names=(group.id, group.name) if group is not None else (),
            )
            or address
        )
        if alias:
            draft["config"] = configs | {protocol: current | {"ssh_profile": alias}}

    async def back(self, _subject: str, values: dict[str, Any]) -> Outcome:
        self._cancel_test()
        await self._cancel_add_sign_in()
        draft = self._set_draft(values)
        raw_step = draft.get("step")
        step = raw_step if isinstance(raw_step, int) else STEP_PROTOCOL
        if step == STEP_SAVE:
            draft["step"] = STEP_TEST
        elif step == STEP_TEST:
            draft["step"] = STEP_PROTOCOL
            self._forget_test()
        else:
            draft["step"] = STEP_COMPUTER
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
        draft["step"] = STEP_TEST
        self.state.add["draft"] = draft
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

    async def _prepare_inline_sign_in(self, entry: SiteEntry, test: dict[str, Any]) -> None:
        """Attach the adapter's own SignInNeed (browser URL or inline SSH prompt) to Step 3."""
        try:
            adapter = self.service.adapter_for(entry, "describe")
            need = await adapter.sign_in_offer()
        except Exception:
            need = None
        if need is None:
            return
        provider: Any = self.service.ask_provider
        test["need_title"] = _("Sign in with {provider}", provider=need.provider)
        if need.text:
            test["need_body"] = need.text
        uses_askpass: Callable[[SiteEntry, Any], bool] | None = getattr(
            provider, "uses_askpass", None
        )
        start_sign_in: Callable[[Any], Awaitable[Any]] | None = getattr(
            provider, "start_sign_in", None
        )
        if callable(uses_askpass) and callable(start_sign_in) and uses_askpass(entry, need):
            try:
                ask = await self.service.ask_provider.url(site=entry, operation_id=None, need=need)
                await start_sign_in(ask)
                self.state.add["sign_in_ask"] = ask.ask_id
                draft = as_dict(self.state.add.get("draft"))
                draft["detected_interactive"] = True
                self.state.add["draft"] = draft
            except Refusal:
                pass
            return
        try:
            ask = await self.service.ask_provider.url(site=entry, operation_id=None, need=need)
            url = self.service.ask_provider.page_address(ask)
            if url:
                test["url"] = url
        except Refusal:
            pass

    async def _apply_test(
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
        draft["step"] = STEP_TEST
        now_iso = datetime.now(UTC).isoformat()
        test: dict[str, Any] = {
            "state": state,
            "key": started_key,
            "tested_at": now_iso,
            "seconds": round(seconds, 1),
        }
        if state in SAVABLE:
            save = as_dict(draft.get("save"))
            filled: dict[str, Any] = {
                "name": built.title,
                "policy": [self.state.default("security")],
            }
            from clio_relay.surface.a2ui.surfaces import spend_draft
            from clio_relay.surface.a2ui.values import spend_ask

            filled.update(spend_draft(spend_ask(self.state.default("spend"))))
            found_accounts = list(getattr(info, "accounts", None) or []) if info is not None else []
            filled["account"] = found_accounts[0] if found_accounts else ALLOC_NONE
            for key, value in filled.items():
                if save.get(key) in (None, "", []):
                    save[key] = value
            draft["save"] = save
            self.state.add["draft"] = draft
        if state == "ready":
            test["line"] = ready_line(built.title, entry.adapter, info, seconds)
            if detail:
                test["detail"] = detail
            if info is not None:
                test["accounts"] = list(getattr(info, "accounts", None) or [])
                test["scheduler"] = getattr(info, "scheduler", None)
                sched_parts: list[str] = []
                sched_label = scheduler_name(getattr(info, "scheduler", None))
                if sched_label:
                    sched_parts.append(sched_label)
                parts = list(getattr(info, "partitions", None) or [])
                if parts:
                    sched_parts.append(
                        _("1 partition") if len(parts) == 1 else _("{n} partitions", n=len(parts))
                    )
                accts = test["accounts"]
                if accts:
                    sched_parts.append(
                        _("1 allocation") if len(accts) == 1 else _("{n} allocations", n=len(accts))
                    )
                test["scheduler_detail"] = ", ".join(sched_parts)
                self.state.add["snapshot"] = snapshot_from_info(
                    info,
                    tested_at=now_iso,
                    interactive_sign_in_at=now_iso if draft.get("detected_interactive") else None,
                    ssh_key_used=str(entry.config.get("identity_file") or "") or None,
                )
            # Record who is signed in when already authenticated.
            if entry.adapter == "ssh":
                ssh_user = str(entry.config.get("user") or "").strip()
                if not ssh_user:
                    from clio_relay.adapters.ssh import hosts as ssh_hosts

                    ssh_host = str(
                        entry.config.get("profile") or entry.config.get("host") or ""
                    ).strip()
                    dest = (
                        ssh_hosts.resolve(ssh_host, entry.config.get("ssh_config"))
                        if ssh_host
                        else None
                    )
                    if dest and dest.user:
                        ssh_user = dest.user
                if not ssh_user and info is not None:
                    facts_map = as_dict(getattr(info, "facts", None))
                    home = str(facts_map.get("home") or "").strip()
                    if home and "/" in home:
                        ssh_user = home.rstrip("/").rsplit("/", 1)[-1]
                key_file = str(entry.config.get("identity_file") or "").strip()
                if ssh_user:
                    test["signed_in_as"] = ssh_user
                else:
                    test["signed_in_as"] = (
                        _("SSH key ({key})", key=key_file) if key_file else _("SSH session")
                    )
            elif entry.identity:
                test["signed_in_as"] = protocol_label(entry.adapter)
        elif state == "needs_sign_in":
            provider = (entry.identity or entry.adapter).lower()
            prov_label = provider.upper() if len(provider) <= 4 else provider.capitalize()
            test["provider_label"] = prov_label
            test["line"] = _(
                "{protocol} needs your {provider} sign-in first",
                protocol=protocol,
                provider=prov_label,
            )
            if detail:
                test["detail"] = detail
            if provider in self.service.paths.grant_files:
                test["host_sign_in"] = HOST_SIGN_IN + provider
            await self._prepare_inline_sign_in(entry, test)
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
        return await self._apply_test(built, test_id, started_key, result, seconds)

    async def save_endpoint(self, _subject: str, values: dict[str, Any]) -> Outcome:
        self._cancel_test()
        await self._cancel_add_sign_in()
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
        # Persist discovered facts (resource graph + allocations) and recorded live test.
        snapshot = as_dict(self.state.add.get("snapshot"))
        if snapshot:
            save_site_fact(self.service.paths, added.id, snapshot)
        test_state = str(as_dict(self.state.add.get("test")).get("state") or "")
        catalog_id = str(draft.get("site") or "").strip()
        if test_state == "ready" and catalog_id:
            record_live_test(self.service.paths, catalog_id, added.adapter)
        picked = str(draft.get("saved") or "")
        if picked.startswith(REMOVED):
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
        snapshot = as_dict(self.state.add.get("snapshot"))
        if snapshot:
            save_site_fact(self.service.paths, updated.id, snapshot)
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
