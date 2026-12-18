"""The Compute page, for a client that renders relay's catalog (RL32).

Laid out like CLIO's Settings > Tools. Under the page's heading, a line says what
the page is for, with Add site beside it. Then one ``clio.choice-table.v1``
lists the person's endpoints, with its column headers even when there are none,
and above them a row of the defaults new endpoints start with, picked in place.
Each endpoint's row has inline Protocol, Security and Spending pickers, its
Status, and a menu of Connect, Test, Edit and Remove. Protocol offers only the
ways that endpoint has. A value the endpoint takes from the defaults is marked
inherited.

Everything else opens in a dialog (:mod:`clio_relay.surface.a2ui.dialog`), and
what an action did shows as a toast, with Undo when it can be undone. Nothing
opens in the page itself.

A client that renders only the Basic catalog gets the cards of
:mod:`clio_relay.surface.a2ui.cards` instead.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from clio_relay.adapters.registry import OFFERED_PROTOCOLS
from clio_relay.surface.a2ui.components import PICKER, TABLE, Tree, bound, event
from clio_relay.surface.a2ui.dialog import (
    ADD,
    DialogInputs,
    add_data,
    add_dialog,
    add_trigger,
    dialog_flags,
)
from clio_relay.surface.a2ui.dialog_saved import ssh_config_picker
from clio_relay.surface.a2ui.forms import FORM_ERROR, Form
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.newsite import SAVED_HOST
from clio_relay.surface.a2ui.site_details import (
    MergedSite,
    hidden_hosts_note,
    merge_host_views,
    split_ssh_hosts,
)
from clio_relay.surface.a2ui.site_dialogs import (
    detail_dialog,
    edit_data,
    edit_dialog,
    graph_dialog,
    remove_dialog,
    sign_in_dialog,
    skill_dialog,
    ssh_sign_in_data,
    ssh_sign_in_dialog,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_SUBJECT,
    CONNECT_SITE,
    DEFAULTS,
    DEFAULTS_SUBJECT,
    DETAIL_DIALOG,
    EDIT_DIALOG,
    EDIT_SITE,
    GRAPH_DIALOG,
    HOST_SIGN_IN,
    OPEN_DIALOG,
    PROBE_SITE,
    PROTOCOLS,
    REMOVE_DIALOG,
    REMOVE_SITE,
    SECURITY,
    SECURITY_HELP,
    SET_VALUE,
    SIGN_IN_DIALOG,
    SKILL_DIALOG,
    SPEND_HELP,
    VIEW_SITE,
    SiteView,
    TabState,
    can_connect,
    last_known_note,
    probe_text,
    protocol_label,
    protocol_order,
    reach_declaration,
    site_label,
    spend_options,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import spend_ask, spend_value

# clio-workspace/v1 caps labels at 120 characters and descriptions at 500.
_LABEL = 120
_TEXT = 500
# Names from clio-workspace/v1's Icon enum.
_PROTOCOL_ICON = {
    "ssh": "terminal",
    "worker": "memory",
    "tapis": "hub",
    "globus": "public",
    "iri": "dns",
    "sky": "cloud",
    "local": "computer",
}
_SECURITY_LOOK = {"guarded": ("lock", "positive"), "open": ("lockOpen", "warning")}
_STATUS = {
    "ready": ("Ready", "Answers and needs nothing from you", "check", "positive"),
    "needs_sign_in": ("Sign-in needed", "Connect it from the row's menu", "warning", "warning"),
    "unavailable": ("Unavailable", "Cannot reach it now", "error", "negative"),
    "reconnecting": (
        "Reconnecting",
        "Relay is bringing it back by itself; no sign-in needed",
        "refresh",
        "warning",
    ),
    "checking": ("Checking", "Checking its state now", "refresh", "neutral"),
}


def _spend_options(state: TabState, views: list[SiteView]) -> list[dict[str, str]]:
    used = [view.site.spend.ask for view in views] + [spend_ask(state.default("spend"))]
    shown: list[dict[str, str]] = []
    for option in spend_options(used):
        ask = spend_ask(option["value"])
        if isinstance(ask, str):
            words = {"label": _(option["label"]), "description": _(option["description"])}
        else:
            words = {
                "label": _("Ask above {limit}", limit=f"{ask:g}"),
                "description": _("Over {limit} node-hours, or no walltime", limit=f"{ask:g}"),
            }
        shown.append(option | words)
    return shown


def _columns(
    forms: dict[str, Form], views: list[SiteView], state: TabState
) -> list[dict[str, Any]]:
    listed = [name for name in OFFERED_PROTOCOLS if name in forms and forms[name].listed]
    used = [name for view in views for name in (view.site.adapter, *view.site.alternatives)]
    protocols: list[dict[str, Any]] = []
    for name in protocol_order([*listed, *used]):
        option: dict[str, Any] = {"value": name, "label": protocol_label(name)}
        if name in _PROTOCOL_ICON:
            option["icon"] = _PROTOCOL_ICON[name]
        if PROTOCOLS.get(name):
            option["description"] = _(PROTOCOLS[name][1])
        protocols.append(option)
    security = [
        {
            "value": value,
            "label": _(label),
            "description": _(description),
            "icon": _SECURITY_LOOK[value][0],
            "tone": _SECURITY_LOOK[value][1],
        }
        for value, (label, description) in SECURITY.items()
    ]
    status = [
        {
            "value": value,
            "label": _(label),
            "description": _(description),
            "icon": icon,
            "tone": tone,
        }
        for value, (label, description, icon, tone) in _STATUS.items()
    ]
    return [
        {
            "id": "protocol",
            "title": _("Protocol"),
            "help": _("How this computer connects to the site."),
            "options": protocols,
        },
        {"id": "security", "title": _("Security"), "help": _(SECURITY_HELP), "options": security},
        {
            "id": "spend",
            "title": _("Spending"),
            "help": _(SPEND_HELP),
            "options": _spend_options(state, views),
        },
        {"id": "status", "title": _("Status"), "editable": False, "options": status},
    ]


def _caption(view: SiteView) -> str | None:
    """Return the row's second line: what the status needs, and the last test."""
    parts: list[str] = []
    state = str(view.status.get("state", ""))
    if note := last_known_note(view):
        parts.append(note)
    elif state == "needs_sign_in" and view.status.get("provider"):
        parts.append(_("Needs your {provider} sign-in", provider=str(view.status["provider"])))
    elif state != "ready" and view.status.get("detail"):
        parts.append(str(view.status["detail"]))
    if view.probe:
        found = _(probe_text(str(view.probe.get("state", "")))).lower()
        parts.append(_("The last test found it {found}", found=found))
    return ". ".join(parts) or None


def _menu(view: SiteView, tokens: ActionTokens) -> list[dict[str, Any]]:
    site = view.site
    items: list[dict[str, Any]] = [
        {
            "id": "view",
            "label": _("View details"),
            "icon": "visibility",
            "tooltip": _("View details"),
            "action": event(VIEW_SITE, {"token": tokens.mint(VIEW_SITE, site.id)}),
        },
    ]
    if can_connect(view):
        if view.host_sign_in:
            action = event(f"{HOST_SIGN_IN}{view.host_sign_in}", {})
        else:
            action = event(CONNECT_SITE, {"token": tokens.mint(CONNECT_SITE, site.id)})
        items.append(
            {
                "id": "connect",
                "label": _("Sign in"),
                "icon": "key",
                "tooltip": _("Sign in"),
                "action": action,
            }
        )
    items += [
        {
            "id": "test",
            "label": _("Test"),
            "icon": "play",
            "tooltip": _("Test connection"),
            "action": event(
                PROBE_SITE,
                {"token": tokens.mint(PROBE_SITE, site.id)} | reach_declaration(site.id),
            ),
        },
        {
            "id": "edit",
            "label": _("Edit"),
            "icon": "edit",
            "tooltip": _("Edit site"),
            "action": event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
        },
        {
            "id": "remove",
            "label": _("Remove"),
            "icon": "delete",
            "tooltip": _("Remove site"),
            "destructive": True,
            "action": event(REMOVE_SITE, {"token": tokens.mint(REMOVE_SITE, site.id)}),
        },
    ]
    return items


def _clip(text: str, limit: int) -> str:
    """Keep a row's text within the table's bounds, so one long name can't void the table."""
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "\u2026"


def _row(merged: MergedSite, state: TabState, tokens: ActionTokens) -> dict[str, Any]:
    view = merged.primary
    site = view.site
    values = {
        "protocol": site.adapter,
        "security": site.policy,
        "spend": spend_value(site.spend.ask),
    }
    status = str(view.status.get("state", ""))
    if status in _STATUS:
        values["status"] = status
    inherited = [
        column for column in ("security", "spend") if values[column] == state.default(column)
    ]
    protocol_choices = list(dict.fromkeys([site.adapter, *site.alternatives, *merged.protocols]))
    row: dict[str, Any] = {
        "id": site.id,
        "title": _clip(site_label(site), _LABEL),
        "values": values,
        "options": {"protocol": protocol_choices},
        "context": {"token": tokens.mint(SET_VALUE, site.id)},
        "menu": _menu(view, tokens),
    }
    if inherited:
        row["inherited"] = inherited
    if site.address:
        row["subtitle"] = _clip(site.address, _LABEL)
    caption = _caption(view)
    if len(merged.members) > 1:
        extra_protos = ", ".join(protocol_label(p) for p in protocol_choices)
        merged_note = _("Protocols configured: {list}", list=extra_protos)
        caption = f"{caption}. {merged_note}" if caption else merged_note
    if caption:
        row["caption"] = _clip(caption, _LABEL)
    error = state.errors.get(site.id, {}).get(FORM_ERROR)
    if error and not state.dialog.startswith(EDIT_DIALOG):
        row["error"] = _clip(error, _TEXT)
    return row


def _open_view(views: list[SiteView], state: TabState, prefix: str) -> SiteView | None:
    if not state.dialog.startswith(prefix):
        return None
    site_id = state.dialog[len(prefix) :]
    return next((view for view in views if view.site.id == site_id), None)


def endpoints_surface(
    views: list[SiteView],
    state: TabState,
    forms: dict[str, Form],
    tokens: ActionTokens,
    inputs: DialogInputs | None = None,
    config_dir: Path | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return the page as components, and its data model."""
    tree = Tree()
    found = inputs or DialogInputs()
    # Merge entries reaching the same computer across different protocols into one row.
    merged_rows = merge_host_views(views)
    adding = add_dialog(tree, state, forms, tokens, found, add_trigger(tree, tokens))
    lead = tree.text(
        "page-lead", _("Where jobs and services run for your conversations."), "caption"
    )
    children = [tree.row("page-head", [lead, adding], align="center", justify="spaceBetween")]
    children.append(
        tree.add(
            "endpoints",
            TABLE,
            label=_("Sites"),
            rowActionsStyle="icons",
            columns=_columns(forms, views, state),
            rows=[_row(merged, state, tokens) for merged in merged_rows],
            defaults={
                "title": _("Defaults for new sites"),
                "values": {column: state.default(column) for column in DEFAULTS},
                "context": {"token": tokens.mint(SET_VALUE, DEFAULTS_SUBJECT)},
            },
            onChoose=event(SET_VALUE, {}),
            empty=_("No sites yet. Add a site or set up a host from ~/.ssh/config below."),
        )
    )
    data: dict[str, Any] = {
        "dialogs": dialog_flags(state),
        ADD.strip("/"): add_data(state, forms),
        "drafts": {},
    }
    raw_ssh_config = [item for item in found.saved if item.key.startswith(SAVED_HOST)]
    visible_ssh, hidden_ssh = split_ssh_hosts(raw_ssh_config)
    if visible_ssh or hidden_ssh:
        children.append(tree.divider("ssh-config-divider"))
        children.append(
            tree.add(
                "ssh-config-hosts",
                PICKER,
                label=_("From ~/.ssh/config"),
                value=bound("/sshConfig"),
                onPick=event(
                    OPEN_DIALOG,
                    {"token": tokens.mint(OPEN_DIALOG, ADD_SUBJECT), "value": bound("/sshConfig")},
                ),
                **ssh_config_picker(
                    visible_ssh,
                    rich=found.rich,
                    hidden_note=hidden_hosts_note(hidden_ssh),
                ),
            )
        )
        data["sshConfig"] = ""

    editing = _open_view(views, state, EDIT_DIALOG)
    if editing is not None:
        children.append(edit_dialog(tree, editing, state, forms, tokens, rich=found.rich))
        data["drafts"][editing.site.id] = edit_data(editing, state, forms)
    else:
        data["dialogs"]["edit"] = False

    removing = _open_view(views, state, REMOVE_DIALOG)
    if removing is not None:
        children.append(remove_dialog(tree, removing, tokens))
    else:
        data["dialogs"]["remove"] = False

    viewing = _open_view(views, state, DETAIL_DIALOG)
    if viewing is not None:
        merged_match = next(
            (m for m in merged_rows if any(v.site.id == viewing.site.id for v in m.members)),
            None,
        )
        children.append(
            detail_dialog(
                tree,
                viewing,
                tokens,
                protocols=list(merged_match.protocols) if merged_match is not None else None,
            )
        )
    else:
        data["dialogs"]["detail"] = False

    skill_view = _open_view(views, state, SKILL_DIALOG)
    if skill_view is not None and config_dir is not None:
        children.append(skill_dialog(tree, skill_view, config_dir, tokens))
    else:
        data["dialogs"]["skill"] = False

    graph_view = _open_view(views, state, GRAPH_DIALOG)
    if graph_view is not None:
        children.append(graph_dialog(tree, graph_view, tokens))
    else:
        data["dialogs"]["graph"] = False

    signing = _open_view(views, state, SIGN_IN_DIALOG)
    ssh_info = state.sign_in_status.get(signing.site.id) if signing is not None else None
    link = state.links.get(signing.site.id) if signing is not None else None
    if signing is not None and ssh_info is not None:
        children.append(ssh_sign_in_dialog(tree, signing, ssh_info, tokens))
        data["signin"] = ssh_sign_in_data(ssh_info)
    elif signing is not None and link:
        children.append(sign_in_dialog(tree, signing, link, tokens))
    else:
        data["dialogs"]["signin"] = False
    tree.column("root", children)
    return tree.components, data
