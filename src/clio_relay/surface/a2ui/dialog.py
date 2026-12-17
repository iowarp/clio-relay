"""The Compute page's add dialog (RL32). Editing and signing in are in site_dialogs.

Each dialog is one ``clio.dialog.v1`` whose ``open`` is bound under ``/dialogs``.
The add dialog is a wide one with three tabs (Catalog, Saved, Your own), each
ending in Test. A
test that passes leads to the Save step: the name, Security and Spending, with
the defaults marked. Save stays off until the test passes on what is shown.
Every control calls one of the page's tools with a single-use token, as the
rest of the page does; the dialog's data lives under ``/add``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, cast

from clio_relay.catalog import CatalogSite
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.a2ui.components import DIALOG, PICKER, Tree, bound, event, open_url
from clio_relay.surface.a2ui.dialog_saved import saved_tab
from clio_relay.surface.a2ui.forms import FORM_ERROR, Field, Form, draft, field_rows, valid_map
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.newsite import (
    CATALOG_TAB,
    OWN_FIELDS,
    OWN_TAB,
    SAVE_FIELDS,
    SAVED_TAB,
    SavedItem,
    draft_key,
    shown_fields,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_DIALOG,
    ADD_SUBJECT,
    BACK,
    CLOSE_DIALOG,
    EDIT_DIALOG,
    EDIT_SITE,
    OPEN_DIALOG,
    PICK,
    PROTOCOLS,
    SAVE_ENDPOINT,
    SECURITY,
    SECURITY_HELP,
    SIGN_IN_DIALOG,
    SPEND_PRESETS,
    STOP_TEST,
    TEST_ENDPOINT,
    TabState,
    protocol_label,
    protocol_order,
    reach_declaration,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict

ADD = "/add"
ADD_ERRORS = ("site.", "config.", "own.")
_TAB_ICONS = {CATALOG_TAB: "book", SAVED_TAB: "bookmark", OWN_TAB: "link"}
_STEPS = ("Site", "Protocol", "Test", "Save")


@dataclass
class DialogInputs:
    """What the dialogs show besides the endpoints: the catalog and the Saved tab."""

    sites: list[CatalogSite] = field(default_factory=list[CatalogSite])
    saved: list[SavedItem] = field(default_factory=list[SavedItem])
    added: dict[str, SiteEntry] = field(default_factory=dict[str, SiteEntry])
    # The reader knows schemas 0.9.1: a table picker, groups, and a field's ``enabled``.
    rich: bool = False


def dialog_flags(state: TabState) -> dict[str, bool]:
    """Return ``/dialogs``: which dialog is open."""
    return {
        "add": state.dialog == ADD_DIALOG,
        "edit": state.dialog.startswith(EDIT_DIALOG),
        "signin": state.dialog.startswith(SIGN_IN_DIALOG),
    }


def _draft(state: TabState) -> dict[str, Any]:
    return as_dict(state.add.get("draft"))


def _test(state: TabState) -> dict[str, Any]:
    return as_dict(state.add.get("test"))


SAVABLE = ("ready", "needs_sign_in")
"""Test states a draft can be saved in. A site that needs a sign-in is saved first,
and its row then starts the sign-in, as ``site add`` does when signed out."""


def passed(state: TabState) -> bool:
    """Return whether the last test, on the draft as it is now, lets it be saved."""
    test = _test(state)
    return test.get("state") in SAVABLE and test.get("key") == draft_key(_draft(state))


def add_data(state: TabState, forms: dict[str, Form]) -> dict[str, Any]:
    """Return ``/add``: the draft the dialog binds to, with every field it shows."""
    current = _draft(state)
    data: dict[str, Any] = {
        "tab": str(current.get("tab") or CATALOG_TAB),
        "site": str(current.get("site") or ""),
        "saved": str(current.get("saved") or ""),
        "protocol": str(current.get("protocol") or ""),
        "ownProtocol": str(current.get("ownProtocol") or ""),
    }
    data["own"] = draft(OWN_FIELDS, as_dict(current.get("own")))
    configs = as_dict(current.get("config"))
    data["config"] = {}
    for name in {data["protocol"], data["ownProtocol"], *configs}:
        if not name:
            continue
        fields = shown_fields(forms.get(name))
        data["config"][name] = draft(fields, as_dict(configs.get(name)), pickers=True)
    data["save"] = draft(SAVE_FIELDS, as_dict(current.get("save")))
    errors = state.errors.get(ADD_DIALOG, {})
    data["valid"] = valid_map(errors, ADD_ERRORS)
    return data


# The add dialog


def _pick_action(tokens: ActionTokens, column: str) -> dict[str, Any]:
    return event(
        PICK, {"token": tokens.mint(PICK, ADD_SUBJECT), "column": column, "values": bound(ADD)}
    )


def _protocol_fields(
    tree: Tree,
    base: str,
    forms: dict[str, Form],
    adapter: str,
    errors: dict[str, str],
    current: dict[str, Any],
    tokens: ActionTokens,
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
        values=shown,
        on_pick=lambda key: _pick_action(tokens, f"config:{adapter}:{key}"),
    )


def _catalog_tab(
    tree: Tree,
    state: TabState,
    forms: dict[str, Form],
    tokens: ActionTokens,
    inputs: DialogInputs,
) -> str:
    current = _draft(state)
    errors = state.errors.get(ADD_DIALOG, {})
    items = [
        {
            "value": site.id,
            "title": _(site.name),
            **({"subtitle": _(site.summary)} if site.summary else {}),
            "chips": [protocol_label(way.adapter) for way in site.ways],
            **({"meta": _("Added")} if site.id in inputs.added else {}),
        }
        for site in inputs.sites
    ]
    children = [
        tree.add(
            "add-site",
            PICKER,
            label=_("Site"),
            search=_("Search sites"),
            items=items,
            value=bound(f"{ADD}/site"),
            onPick=_pick_action(tokens, "site"),
            empty=_("No sites match"),
            error=errors.get("add.site"),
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
                tree.row(
                    "add-existing",
                    [note, open_btn],
                    justify="spaceBetween",
                    align="center",
                )
            )
        way = chosen.way(str(current.get("protocol") or "") or None)
        if len(chosen.ways) > 1:
            ways = [
                {
                    "value": item.adapter,
                    "title": protocol_label(item.adapter),
                    "subtitle": _(item.note)
                    if item.note
                    else _(PROTOCOLS[item.adapter][1])
                    if item.adapter in PROTOCOLS
                    else "",
                    **({"meta": _("Suggested")} if index == 0 else {}),
                }
                for index, item in enumerate(chosen.ways)
            ]
            children.append(
                tree.add(
                    "add-protocol",
                    PICKER,
                    label=_("Protocol"),
                    items=ways,
                    value=bound(f"{ADD}/protocol"),
                    onPick=_pick_action(tokens, "protocol"),
                )
            )
        children += _protocol_fields(tree, "add-c", forms, way.adapter, errors, current, tokens)
    return tree.column(CATALOG_TAB, children)


def _own_tab(tree: Tree, state: TabState, forms: dict[str, Form], tokens: ActionTokens) -> str:
    current = _draft(state)
    errors = state.errors.get(ADD_DIALOG, {})
    children = field_rows(
        tree,
        "add-o",
        OWN_FIELDS,
        f"{ADD}/own",
        errors,
        "own.",
        ADD,
        values=draft(OWN_FIELDS, as_dict(current.get("own"))),
    )
    listed = protocol_order(name for name, item in forms.items() if item.listed)
    names = [protocol_label(name) for name in listed if name != "local"]
    children.append(
        tree.add(
            "add-own-protocol",
            PICKER,
            label=_("Protocol"),
            hint=_("{names} or {last}", names=", ".join(names[:-1]), last=names[-1])
            if len(names) > 1
            else None,
            variant="select",
            items=[
                {
                    "value": name,
                    "title": protocol_label(name),
                    **({"subtitle": _(PROTOCOLS[name][1])} if name in PROTOCOLS else {}),
                }
                for name in listed
            ],
            value=bound(f"{ADD}/ownProtocol"),
            onPick=_pick_action(tokens, "ownProtocol"),
            error=errors.get("add.ownProtocol"),
        )
    )
    adapter = str(current.get("ownProtocol") or "")
    if adapter:
        children += _protocol_fields(tree, "add-of", forms, adapter, errors, current, tokens)
    return tree.column(OWN_TAB, children)


def _save_fields(tree: Tree, state: TabState, rich: bool) -> list[str]:
    errors = state.errors.get(ADD_DIALOG, {})
    fields = tuple(_marked(item, state) for item in SAVE_FIELDS)
    shown = draft(SAVE_FIELDS, as_dict(_draft(state).get("save")))
    return field_rows(
        tree, "add-s", fields, f"{ADD}/save", errors, "site.", ADD, rich, values=shown
    )


def _marked(item: Field, state: TabState) -> Field:
    """Return a Security or Spending field with its default option marked (default)."""
    from dataclasses import replace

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


def _status(state: TabState, tokens: ActionTokens) -> dict[str, Any] | None:
    if state.testing:
        return {
            "tone": "busy",
            "text": state.testing,
            "action": {
                "label": _("Stop"),
                "action": event(STOP_TEST, {"token": tokens.mint(STOP_TEST, ADD_SUBJECT)}),
            },
        }
    test = _test(state)
    errors = state.errors.get(ADD_DIALOG, {})
    message = errors.get(FORM_ERROR) or errors.get("add")
    if message:
        return {"tone": "negative", "text": message}
    if not test.get("line"):
        return None
    tone = {
        "ready": "positive",
        "needs_sign_in": "warning",
        "missing_allocation": "warning",
        "stopped": "neutral",
    }.get(str(test.get("state")), "negative")
    status: dict[str, Any] = {"tone": tone, "text": str(test["line"])}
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
    if test.get("detail"):
        status["detail"] = str(test["detail"])
    if test.get("url"):
        status["action"] = {"label": _("Sign in"), "action": open_url(str(test["url"]))}
    elif test.get("host_sign_in"):
        status["action"] = {
            "label": _("Sign in"),
            "action": event(str(test["host_sign_in"]), {}),
        }
    return status


def _facts(raw: Any) -> list[tuple[str, str]]:
    """Return the test view's facts, as the state file keeps them: label and value pairs."""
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
    """Add the add-endpoint dialog and return its id."""
    test = _test(state)
    testing = state.add.get("view") == "test"
    ok = passed(state)
    duplicate = as_dict(state.add.get("duplicate"))
    steps = [_(step) for step in _STEPS]
    test_action = event(
        TEST_ENDPOINT,
        {
            "token": tokens.mint(TEST_ENDPOINT, ADD_SUBJECT),
            "values": bound(ADD),
        }
        # Where the Test connects, for what is typed when it is pressed: the click approves it.
        | reach_declaration(),
    )
    props: dict[str, Any] = {
        "description": _("Choose a computer, test the connection, then save it."),
        "test": {
            "label": _("Test again") if test.get("line") else _("Test"),
            "action": test_action,
        },
        "confirm": {
            "label": _("Update {name}", name=str(duplicate["title"]))
            if duplicate.get("title")
            else _("Save site"),
            "action": event(
                SAVE_ENDPOINT,
                {"token": tokens.mint(SAVE_ENDPOINT, ADD_SUBJECT), "values": bound(ADD)},
            ),
            "enabled": ok,
        },
        "status": _status(state, tokens),
    }
    if testing:
        facts = [
            tree.fact(f"add-fact-{index}", label, value)
            for index, (label, value) in enumerate(_facts(state.add.get("facts")))
        ]
        body = facts + (_save_fields(tree, state, inputs.rich) if ok else [])
        props["content"] = tree.column("add-test", body)
        props["rail"] = {"steps": steps, "step": 3 if ok else 2}
        props["cancel"] = {
            "label": _("Back"),
            "action": event(BACK, {"token": tokens.mint(BACK, ADD_SUBJECT), "values": bound(ADD)}),
        }
    else:
        current = _draft(state)
        step = 1 if current.get("site") else 0
        props["tabs"] = [
            {
                "id": CATALOG_TAB,
                "title": _("Catalog"),
                "icon": _TAB_ICONS[CATALOG_TAB],
                "child": _catalog_tab(tree, state, forms, tokens, inputs),
            },
            {
                "id": SAVED_TAB,
                "title": _("Saved"),
                "icon": _TAB_ICONS[SAVED_TAB],
                "child": saved_tab(
                    tree,
                    inputs.saved,
                    rich=inputs.rich,
                    value=bound(f"{ADD}/saved"),
                    on_pick=_pick_action(tokens, "saved"),
                    error=state.errors.get(ADD_DIALOG, {}).get("add.saved"),
                ),
            },
            {
                "id": OWN_TAB,
                "title": _("Your own"),
                "icon": _TAB_ICONS[OWN_TAB],
                "child": _own_tab(tree, state, forms, tokens),
            },
        ]
        props["activeTab"] = bound(f"{ADD}/tab")
        props["rail"] = {"steps": steps, "step": step, "tabs": [CATALOG_TAB]}
        props["cancel"] = {"label": _("Cancel")}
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
