"""The Compute page's 4-step add dialog: Computer, Connection protocol, Test, Save."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, cast

from clio_relay.catalog import CatalogSite
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.a2ui.components import DIALOG, PICKER, Tree, bound, event, open_url
from clio_relay.surface.a2ui.forms import FORM_ERROR, Field, Form, draft, field_rows, valid_map
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.newsite import (
    SAVE_FIELDS,
    SSH_REACHED,
    STEP_COMPUTER,
    STEP_PROTOCOL,
    STEP_SAVE,
    STEP_TEST,
    SavedItem,
    draft_key,
    remote_protocols,
    shown_fields,
)
from clio_relay.surface.a2ui.site_details import (
    ALLOC_NONE,
    ALLOC_OTHER,
    allocation_picker_items,
    allocation_term,
    protocol_readiness,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_DIALOG,
    ADD_SUBJECT,
    BACK,
    CLOSE_DIALOG,
    DETAIL_DIALOG,
    EDIT_DIALOG,
    EDIT_SITE,
    GRAPH_DIALOG,
    OPEN_DIALOG,
    PICK,
    REMOVE_DIALOG,
    SAVE_ENDPOINT,
    SECURITY,
    SECURITY_HELP,
    SIGN_IN_DIALOG,
    SKILL_DIALOG,
    SPEND_PRESETS,
    STEP_NEXT,
    STOP_TEST,
    TEST_ANSWER,
    TEST_ENDPOINT,
    TabState,
    protocol_label,
    reach_declaration,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict, first

ADD = "/add"
ADD_ERRORS = ("site.", "config.", "own.", "add.")
_STEPS = ("Computer", "Connection protocol", "Test", "Save")


@dataclass
class DialogInputs:
    """What the dialogs show besides the endpoints: catalog, saved SSH hosts, recorded tests."""

    sites: list[CatalogSite] = field(default_factory=list[CatalogSite])
    saved: list[SavedItem] = field(default_factory=list[SavedItem])
    added: dict[str, SiteEntry] = field(default_factory=dict[str, SiteEntry])
    # Recorded live tests keyed by ``(catalog_site_id, adapter) -> ISO date``.
    recorded_tests: dict[tuple[str, str], str] = field(default_factory=dict[tuple[str, str], str])
    # Local identity provider states keyed by provider name (read without network I/O).
    identity_states: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    # Saved per-site facts from ``site-facts.json``, keyed by site id.
    site_facts: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    # The reader knows schemas 0.9.1: a table picker, groups, and a field's ``enabled``.
    rich: bool = False


def dialog_flags(state: TabState) -> dict[str, bool]:
    """Return ``/dialogs``: which dialog is open."""
    return {
        "add": state.dialog == ADD_DIALOG,
        "edit": state.dialog.startswith(EDIT_DIALOG),
        "signin": state.dialog.startswith(SIGN_IN_DIALOG),
        "remove": state.dialog.startswith(REMOVE_DIALOG),
        "detail": state.dialog.startswith(DETAIL_DIALOG),
        "skill": state.dialog.startswith(SKILL_DIALOG),
        "graph": state.dialog.startswith(GRAPH_DIALOG),
    }


def _draft(state: TabState) -> dict[str, Any]:
    return as_dict(state.add.get("draft"))


def _test(state: TabState) -> dict[str, Any]:
    return as_dict(state.add.get("test"))


def _step(state: TabState) -> int:
    raw = _draft(state).get("step")
    if isinstance(raw, int) and STEP_COMPUTER <= raw <= STEP_SAVE:
        return raw
    if state.add.get("view") == "test":
        return STEP_SAVE if passed(state) else STEP_TEST
    return STEP_COMPUTER


SAVABLE = ("ready", "needs_sign_in")
"""Test states a draft can be saved in."""


def passed(state: TabState) -> bool:
    """Return whether the last test, on the draft as it is now, lets it be saved."""
    test = _test(state)
    return test.get("state") in SAVABLE and test.get("key") == draft_key(_draft(state))


def add_data(state: TabState, forms: dict[str, Form]) -> dict[str, Any]:
    """Return ``/add``: the draft the dialog binds to, with every field it shows."""
    current = _draft(state)
    protocol = str(current.get("protocol") or "ssh")
    data: dict[str, Any] = {
        "step": _step(state),
        "address": str(current.get("address") or ""),
        "site": str(current.get("site") or ""),
        "saved": str(current.get("saved") or ""),
        "protocol": protocol,
        "testAnswer": "",
    }
    configs = as_dict(current.get("config"))
    data["config"] = {}
    for name in {*remote_protocols(forms, include_local=True), protocol, *configs}:
        if not name:
            continue
        fields = shown_fields(forms.get(name))
        data["config"][name] = draft(fields, as_dict(configs.get(name)), pickers=True)
    save_raw = as_dict(current.get("save"))
    save_draft = draft(SAVE_FIELDS, save_raw)
    save_draft["account"] = first(save_raw.get("account")) or ALLOC_NONE
    save_draft["account_other"] = str(save_raw.get("account_other") or "")
    data["save"] = save_draft
    errors = state.errors.get(ADD_DIALOG, {})
    data["valid"] = valid_map(errors, ADD_ERRORS)
    return data


# Step 1: Computer


def _pick_action(tokens: ActionTokens, column: str) -> dict[str, Any]:
    return event(
        PICK, {"token": tokens.mint(PICK, ADD_SUBJECT), "column": column, "values": bound(ADD)}
    )


def _step_computer(
    tree: Tree,
    state: TabState,
    tokens: ActionTokens,
    inputs: DialogInputs,
) -> str:
    current = _draft(state)
    errors = state.errors.get(ADD_DIALOG, {})
    address_error = errors.get("add.address")
    children: list[str] = [
        tree.add(
            "add-address",
            "TextField",
            label=_("Cluster address"),
            value=bound(f"{ADD}/address"),
            variant="shortText",
            placeholder=_("login.cluster.edu or user@host"),
            help=_("Enter a login hostname, IP address, user@host, or pick a facility below."),
            **(
                {
                    "checks": [
                        {"condition": bound(f"{ADD}/valid/add.address"), "message": address_error}
                    ]
                }
                if address_error
                else {}
            ),
        )
    ]
    chosen = next((site for site in inputs.sites if site.id == current.get("site")), None)
    if chosen is not None:
        existing = inputs.added.get(chosen.id)
        if existing is not None:
            note = tree.text(
                "add-existing-note",
                _("Already added as {name}", name=existing.title),
                "caption",
            )
            open_btn = tree.button(
                "add-existing-open",
                _("Open {name}", name=existing.title),
                event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, existing.id)}),
            )
            children.append(
                tree.row("add-existing", [note, open_btn], justify="spaceBetween", align="center")
            )

    catalog_group_title = _("Facility catalog")
    items: list[dict[str, Any]] = []
    for site in inputs.sites:
        # Badged as tested ONLY from recorded live tests, never from YAML claims.
        is_tested = any((site.id, way.adapter) in inputs.recorded_tests for way in site.ways)
        meta: str | None = None
        if site.id in inputs.added:
            meta = _("Added")
        elif is_tested:
            meta = _("Tested")
        items.append(
            {
                "value": site.id,
                "title": _(site.name),
                **({"subtitle": _(site.summary)} if site.summary else {}),
                "chips": [protocol_label(way.adapter) for way in site.ways],
                "group": catalog_group_title,
                **({"meta": meta} if meta else {}),
            }
        )
    children.append(
        tree.add(
            "add-site",
            PICKER,
            label=catalog_group_title,
            search=_("Search facilities"),
            variant="list",
            groups=[
                {
                    "title": catalog_group_title,
                    "note": _("Pre-fills connection details for known facilities"),
                    "collapsed": True,
                }
            ],
            items=items,
            value=bound(f"{ADD}/site"),
            onPick=_pick_action(tokens, "site"),
            empty=_("No facilities match"),
            error=errors.get("add.site"),
        )
    )
    return tree.column("add-step-computer", children)


# Step 2: Connection protocol


def _protocol_fields(
    tree: Tree,
    base: str,
    forms: dict[str, Form],
    adapter: str,
    errors: dict[str, str],
    current: dict[str, Any],
    tokens: ActionTokens,
    rich: bool,
) -> list[str]:
    fields = shown_fields(forms.get(adapter))
    shown = draft(fields, as_dict(as_dict(current.get("config")).get(adapter)), pickers=True)
    return field_rows(
        tree,
        base,
        fields,
        f"{ADD}/config/{adapter}",
        errors,
        f"config.{adapter}.",
        ADD,
        rich=rich,
        values=shown,
        on_pick=lambda key: _pick_action(tokens, f"config:{adapter}:{key}"),
    )


def _step_protocol(
    tree: Tree,
    state: TabState,
    forms: dict[str, Form],
    tokens: ActionTokens,
    inputs: DialogInputs,
) -> str:
    current = _draft(state)
    errors = state.errors.get(ADD_DIALOG, {})
    address = str(current.get("address") or "").strip()
    chosen = next((site for site in inputs.sites if site.id == current.get("site")), None)
    heading = chosen.name if chosen is not None else address
    subtitle = chosen.address if (chosen is not None and chosen.address) else ""
    children: list[str] = []
    if heading:
        label_text = f"{heading} ({subtitle})" if (subtitle and subtitle != heading) else heading
        children.append(tree.fact("add-target-summary", _("Computer"), label_text))

    include_local = chosen is not None and any(way.adapter == "local" for way in chosen.ways)
    listed = remote_protocols(forms, include_local=include_local)
    configs = as_dict(current.get("config"))
    tabs: list[dict[str, Any]] = []
    for adapter in listed:
        tab_base = f"add-proto-{adapter}"
        cfg = as_dict(configs.get(adapter))
        # Read only local config/agent/token state for Needs / Found / Missing; never connect here.
        id_state = inputs.identity_states.get(adapter)
        readiness = protocol_readiness(adapter, cfg, address=address, identity_state=id_state)
        tab_rows: list[str] = [
            tree.fact(f"{tab_base}-needs", _("Needs"), readiness["needs"]),
            tree.fact(f"{tab_base}-found", _("Found"), readiness["found"]),
            tree.fact(f"{tab_base}-missing", _("Missing"), readiness["missing"]),
            tree.divider(f"{tab_base}-div"),
        ]
        tab_rows += _protocol_fields(
            tree, f"{tab_base}-f", forms, adapter, errors, current, tokens, inputs.rich
        )
        tabs.append(
            {
                "id": adapter,
                "title": protocol_label(adapter),
                "child": tree.column(f"{tab_base}-col", tab_rows),
            }
        )
    # Plain tab row in exact confirmed order with no scroll caption.
    children.append(
        tree.add(
            "add-protocol-tabs",
            "Tabs",
            tabs=tabs,
            activeTab=bound(f"{ADD}/protocol"),
            onTabChange=_pick_action(tokens, "protocol"),
        )
    )
    return tree.column("add-step-protocol", children)


# Step 3: Test


def _build_test_steps(
    state: TabState,
    tokens: ActionTokens,
) -> tuple[str, list[dict[str, Any]]]:
    """Return ``(list_status, steps)`` for ``clio.step-list.v1`` in Step 3."""
    current = _draft(state)
    adapter = str(current.get("protocol") or "ssh")
    test = _test(state)
    is_ssh = adapter in SSH_REACHED
    reach_title = _("Reach login node") if is_ssh else _("Reach service")
    ssh_sign_in = as_dict(state.add.get("sign_in"))

    if state.testing:
        steps: list[dict[str, Any]] = [
            {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
            {"id": "reach", "title": reach_title, "state": "running"},
            {"id": "auth", "title": _("Authenticate"), "state": "pending"},
            {"id": "scheduler", "title": _("Check scheduler and allocations"), "state": "pending"},
        ]
        return "running", steps

    if ssh_sign_in and ssh_sign_in.get("state") == "running":
        prompt = as_dict(ssh_sign_in.get("prompt"))
        kind = str(prompt.get("kind") or "secret")
        prompt_text = str(prompt.get("text") or "")
        prompt_id = str(prompt.get("prompt_id") or "")
        is_host_key = (
            kind == "confirm"
            or "authenticity of host" in prompt_text.lower()
            or "fingerprint" in prompt_text.lower()
        )
        answer_action = event(
            TEST_ANSWER,
            {
                "token": tokens.mint(TEST_ANSWER, ADD_SUBJECT),
                "values": {"prompt_id": prompt_id, "draft": bound(ADD)},
            },
        )
        if is_host_key and prompt_text:
            reach_prompt: dict[str, Any] = {
                "title": _("Confirm host key"),
                "body": _("Verify this server fingerprint before connecting."),
                "verbatim": prompt_text,
                "actions": [
                    {
                        "label": _("Trust and continue"),
                        "action": event(
                            TEST_ANSWER,
                            {
                                "token": tokens.mint(TEST_ANSWER, ADD_SUBJECT),
                                "values": {
                                    "prompt_id": prompt_id,
                                    "value": "yes",
                                    "draft": bound(ADD),
                                },
                            },
                        ),
                        "tone": "primary",
                    },
                    {
                        "label": _("Cancel"),
                        "action": event(STOP_TEST, {"token": tokens.mint(STOP_TEST, ADD_SUBJECT)}),
                    },
                ],
            }
            return "waiting", [
                {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
                {
                    "id": "reach",
                    "title": reach_title,
                    "state": "waiting",
                    "prompt": reach_prompt,
                },
                {"id": "auth", "title": _("Authenticate"), "state": "pending"},
                {
                    "id": "scheduler",
                    "title": _("Check scheduler and allocations"),
                    "state": "pending",
                },
            ]
        auth_prompt: dict[str, Any]
        if prompt_text and kind == "notice":
            auth_prompt = {
                "title": _("Waiting for confirmation"),
                "verbatim": prompt_text,
                "note": _("Complete the prompt on your device to continue."),
            }
        elif prompt_text:
            auth_prompt = {
                "title": _("Authentication prompt"),
                "verbatim": prompt_text,
                "input": {
                    "value": bound(f"{ADD}/testAnswer"),
                    "placeholder": _("Enter response"),
                    "obscured": kind == "secret",
                    "submitLabel": _("Submit"),
                    "action": answer_action,
                    "enabled": True,
                },
            }
        else:
            auth_prompt = {
                "title": _("Connecting over SSH"),
                "body": _("Waiting for the server's authentication prompt."),
            }
        return "waiting", [
            {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
            {"id": "reach", "title": reach_title, "state": "done"},
            {"id": "auth", "title": _("Authenticate"), "state": "waiting", "prompt": auth_prompt},
            {"id": "scheduler", "title": _("Check scheduler and allocations"), "state": "pending"},
        ]

    tstate = str(test.get("state") or "")
    detail = str(test.get("detail") or "")
    signed_in_as = str(test.get("signed_in_as") or "")
    scheduler_detail = str(test.get("scheduler_detail") or "")

    if tstate == "ready":
        auth_detail = (
            _("Signed in as {who}", who=signed_in_as) if signed_in_as else _("Authenticated")
        )
        return "done", [
            {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
            {"id": "reach", "title": reach_title, "state": "done"},
            {"id": "auth", "title": _("Authenticate"), "state": "done", "detail": auth_detail},
            {
                "id": "scheduler",
                "title": _("Check scheduler and allocations"),
                "state": "done",
                **({"detail": scheduler_detail} if scheduler_detail else {}),
            },
        ]

    if tstate == "needs_sign_in":
        actions: list[dict[str, Any]] = []
        provider_label = str(test.get("provider_label") or protocol_label(adapter))
        if test.get("url"):
            actions.append(
                {
                    "label": _("Sign in with {provider}", provider=provider_label),
                    "action": open_url(str(test["url"])),
                    "tone": "primary",
                    "external": True,
                }
            )
        elif test.get("host_sign_in"):
            actions.append(
                {
                    "label": _("Sign in with {provider}", provider=provider_label),
                    "action": event(str(test["host_sign_in"]), {}),
                    "tone": "primary",
                    "external": True,
                }
            )
        actions.append(
            {
                "label": _("Resume test"),
                "action": event(
                    TEST_ENDPOINT,
                    {"token": tokens.mint(TEST_ENDPOINT, ADD_SUBJECT), "values": bound(ADD)}
                    | reach_declaration(),
                ),
            }
        )
        auth_prompt = {
            "title": str(test.get("need_title") or _("Sign-in required")),
            "body": str(test.get("need_body") or detail or test.get("line") or ""),
            "actions": actions,
            "note": _("After signing in, return here and resume the test."),
        }
        return "waiting", [
            {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
            {"id": "reach", "title": reach_title, "state": "done"},
            {"id": "auth", "title": _("Authenticate"), "state": "waiting", "prompt": auth_prompt},
            {"id": "scheduler", "title": _("Check scheduler and allocations"), "state": "pending"},
        ]

    if tstate == "stopped":
        return "stopped", [
            {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
            {"id": "reach", "title": reach_title, "state": "skipped", "detail": _("Stopped")},
            {"id": "auth", "title": _("Authenticate"), "state": "skipped"},
            {"id": "scheduler", "title": _("Check scheduler and allocations"), "state": "skipped"},
        ]

    if tstate == "not_configured":
        return "error", [
            {
                "id": "resolve",
                "title": _("Resolve configuration"),
                "state": "error",
                "detail": detail or str(test.get("line") or ""),
            },
            {"id": "reach", "title": reach_title, "state": "skipped"},
            {"id": "auth", "title": _("Authenticate"), "state": "skipped"},
            {"id": "scheduler", "title": _("Check scheduler and allocations"), "state": "skipped"},
        ]

    if tstate == "missing_allocation":
        return "error", [
            {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
            {"id": "reach", "title": reach_title, "state": "done"},
            {"id": "auth", "title": _("Authenticate"), "state": "done"},
            {
                "id": "scheduler",
                "title": _("Check scheduler and allocations"),
                "state": "error",
                "detail": detail or _("No allocation found for this account"),
            },
        ]

    # Unreachable or general connection error
    return "error", [
        {"id": "resolve", "title": _("Resolve configuration"), "state": "done"},
        {
            "id": "reach",
            "title": reach_title,
            "state": "error",
            "detail": detail or str(test.get("line") or _("Could not connect")),
        },
        {"id": "auth", "title": _("Authenticate"), "state": "skipped"},
        {"id": "scheduler", "title": _("Check scheduler and allocations"), "state": "skipped"},
    ]


def _step_test(tree: Tree, state: TabState, tokens: ActionTokens) -> str:
    list_status, steps = _build_test_steps(state, tokens)
    props: dict[str, Any] = {
        "title": _("Connection check"),
        "status": list_status,
        "numbered": True,
    }
    if state.testing or as_dict(state.add.get("sign_in")).get("state") == "running":
        props["stop"] = {
            "label": _("Stop"),
            "action": event(STOP_TEST, {"token": tokens.mint(STOP_TEST, ADD_SUBJECT)}),
            "enabled": True,
        }
    children = [tree.step_list("add-test-steps", steps, **props)]
    for index, (label, value) in enumerate(_facts(state.add.get("facts"))):
        children.append(tree.fact(f"add-fact-{index}", label, value))
    return tree.column("add-step-test", children)


# Step 4: Save


def _marked(item: Field, state: TabState) -> Field:
    """Return a Security or Spending field with its default option marked (default)."""
    from clio_relay.surface.a2ui.values import spend_ask

    if item.key == "policy":
        default = state.default("security")
    elif item.key == "spend":
        ask = spend_ask(state.default("spend"))
        default = "always" if ask == "always" else "never" if ask == "never" else "above"
    else:
        return item
    shown = item.labels or item.options
    labels = tuple(
        _("{label} (default)", label=_(label)) if value == default else label
        for value, label in zip(item.options, shown, strict=True)
    )
    return replace(item, labels=labels)


def _step_save(tree: Tree, state: TabState, tokens: ActionTokens, rich: bool) -> str:
    errors = state.errors.get(ADD_DIALOG, {})
    save_raw = as_dict(_draft(state).get("save"))
    test = _test(state)
    accounts = cast(list[str], test.get("accounts") or [])
    scheduler = cast(str | None, test.get("scheduler"))
    tested_at = cast(str | None, test.get("tested_at"))
    current_account = first(save_raw.get("account")) or ALLOC_NONE

    children: list[str] = []
    # Site name first
    name_field = SAVE_FIELDS[0]
    children += field_rows(
        tree,
        "add-s-name",
        (name_field,),
        f"{ADD}/save",
        errors,
        "site.",
        ADD,
        rich=rich,
        values=draft((name_field,), save_raw),
    )

    # Unified Allocation picker (found allocations, None, Other...)
    alloc_items, alloc_help = allocation_picker_items(
        accounts,
        scheduler=scheduler,
        tested_at=tested_at,
        current=None if current_account in (ALLOC_NONE, ALLOC_OTHER) else current_account,
    )
    children.append(
        tree.add(
            "add-s-account",
            PICKER,
            label=_(allocation_term(scheduler)),
            help=alloc_help,
            variant="select",
            items=alloc_items,
            value=bound(f"{ADD}/save/account"),
            onPick=_pick_action(tokens, "save:account"),
        )
    )
    if current_account == ALLOC_OTHER:
        children.append(
            tree.add(
                "add-s-account-other",
                "TextField",
                label=_("Custom allocation"),
                placeholder=_("Enter allocation or account name"),
                value=bound(f"{ADD}/save/account_other"),
                variant="shortText",
            )
        )

    # Security and Spending with one-line explanations and option subtexts
    rest_fields = tuple(_marked(item, state) for item in SAVE_FIELDS[1:])
    shown = draft(SAVE_FIELDS[1:], save_raw)
    children += field_rows(
        tree, "add-s", rest_fields, f"{ADD}/save", errors, "site.", ADD, rich=rich, values=shown
    )
    return tree.column("add-step-save", children)


def _status(state: TabState, tokens: ActionTokens) -> dict[str, Any] | None:
    if state.testing:
        return {
            "tone": "busy",
            "text": state.testing,
            "action": {
                "label": _("Stop"),
                "icon": "stop",
                "tooltip": _("Stop test"),
                "action": event(STOP_TEST, {"token": tokens.mint(STOP_TEST, ADD_SUBJECT)}),
            },
        }
    test = _test(state)
    errors = state.errors.get(ADD_DIALOG, {})
    message = errors.get(FORM_ERROR) or errors.get("add")
    if message:
        return {"tone": "negative", "text": message}
    step = _step(state)
    if step < STEP_TEST or not test.get("line"):
        return None
    tone = {
        "ready": "positive",
        "needs_sign_in": "warning",
        "missing_allocation": "warning",
        "stopped": "neutral",
    }.get(str(test.get("state")), "negative")
    duplicate = as_dict(state.add.get("duplicate"))
    if tone == "positive" and duplicate.get("title"):
        return {
            "tone": "warning",
            "text": _(
                "{name} already reaches the same computer the same way. "
                "Update it instead of adding a copy?",
                name=str(duplicate["title"]),
            ),
        }
    status: dict[str, Any] = {"tone": tone, "text": str(test["line"])}
    if test.get("detail") and step == STEP_SAVE:
        status["detail"] = str(test["detail"])
    return status


def _facts(raw: Any) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for item in cast(list[Any], raw) if isinstance(raw, list) else []:
        pair = cast(list[Any], item) if isinstance(item, (list, tuple)) else []
        if len(pair) == 2 and isinstance(pair[0], str) and isinstance(pair[1], str) and pair[1]:
            found.append((pair[0], pair[1]))
    return found


def add_dialog(
    tree: Tree,
    state: TabState,
    forms: dict[str, Form],
    tokens: ActionTokens,
    inputs: DialogInputs,
    trigger: str | None,
) -> str:
    """Add the 4-step add-site dialog and return its id."""
    step = _step(state)
    ok = passed(state)
    duplicate = as_dict(state.add.get("duplicate"))
    steps = [_(name) for name in _STEPS]
    back_action = event(BACK, {"token": tokens.mint(BACK, ADD_SUBJECT), "values": bound(ADD)})
    next_action = event(
        STEP_NEXT, {"token": tokens.mint(STEP_NEXT, ADD_SUBJECT), "values": bound(ADD)}
    )
    test_action = event(
        TEST_ENDPOINT,
        {"token": tokens.mint(TEST_ENDPOINT, ADD_SUBJECT), "values": bound(ADD)}
        | reach_declaration(),
    )

    props: dict[str, Any] = {
        "description": _("Choose a computer, pick a connection protocol, test it, then save it."),
        "rail": {"steps": steps, "step": step},
        "cancel": {"label": _("Cancel")},
        "status": _status(state, tokens),
    }

    if step == STEP_COMPUTER:
        props["content"] = _step_computer(tree, state, tokens, inputs)
        props["confirm"] = {"label": _("Next"), "action": next_action, "enabled": True}
    elif step == STEP_PROTOCOL:
        props["content"] = _step_protocol(tree, state, forms, tokens, inputs)
        props["back"] = {"label": _("Back"), "action": back_action}
        props["confirm"] = {
            "label": _("Test connection"),
            "action": test_action,
            "enabled": True,
        }
    elif step == STEP_TEST:
        props["content"] = _step_test(tree, state, tokens)
        props["back"] = {"label": _("Back"), "action": back_action}
        if not state.testing:
            props["test"] = {"label": _("Test again"), "action": test_action}
        props["confirm"] = {
            "label": _("Continue"),
            "action": next_action,
            "enabled": ok,
        }
    else:
        props["content"] = _step_save(tree, state, tokens, inputs.rich)
        props["back"] = {"label": _("Back"), "action": back_action}
        props["confirm"] = {
            "label": _("Update {name}", name=str(duplicate["title"]))
            if duplicate.get("title")
            else _("Save site"),
            "action": event(
                SAVE_ENDPOINT,
                {"token": tokens.mint(SAVE_ENDPOINT, ADD_SUBJECT), "values": bound(ADD)},
            ),
            "enabled": ok,
        }

    return tree.add(
        "add-dialog",
        DIALOG,
        title=_("Add site"),
        open=bound("/dialogs/add"),
        trigger=trigger,
        width="wide",
        onClose=event(CLOSE_DIALOG, {"token": tokens.mint(CLOSE_DIALOG, ADD_SUBJECT)}),
        **{key: value for key, value in props.items() if value is not None},
    )


def add_trigger(tree: Tree, tokens: ActionTokens, component_id: str = "add-open") -> str:
    """Add the Add site button that opens the add dialog."""
    child = tree.icon_label(f"{component_id}-child", "add", _("Add site"))
    action = event(OPEN_DIALOG, {"token": tokens.mint(OPEN_DIALOG, ADD_SUBJECT)})
    return tree.add(component_id, "Button", child=child, action=action, variant="primary")


__all__ = [
    "ADD",
    "SECURITY",
    "SECURITY_HELP",
    "SPEND_PRESETS",
    "DialogInputs",
    "add_data",
    "add_dialog",
    "add_trigger",
    "dialog_flags",
    "passed",
]
