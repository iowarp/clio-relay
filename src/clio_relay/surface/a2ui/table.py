"""The Compute page, for a client that renders relay's catalog (RL32).

Shows connected sites as compact card rows (one row per computer, merging
protocols that reach the same host). A row leads with the site's name; its
connection facts follow as quiet captions that explain themselves on hover, and
its actions are labelled. Clicking a site opens its Site details in a right-side
inspector beside the list, with separate Site skill and Resource graph rows
opening dedicated pop-ups. Below the list, the computers found in the person's
SSH settings and not yet added sit in a sortable table, under one heading that
shows or hides the whole section.

A client that renders only the Basic catalog gets the cards of
:mod:`clio_relay.surface.a2ui.cards` instead.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from clio_relay.surface.a2ui.components import PICKER, Tree, bound, event, markdown_plain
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
from clio_relay.surface.a2ui.newsite import SAVED_HOST, SavedItem
from clio_relay.surface.a2ui.site_details import (
    MergedSite,
    format_exact_time,
    format_relative_time,
    hidden_hosts_note,
    merge_host_views,
    split_ssh_hosts,
)
from clio_relay.surface.a2ui.site_dialogs import (
    edit_data,
    edit_dialog,
    graph_dialog,
    remove_dialog,
    sign_in_dialog,
    site_inspector,
    skill_dialog,
    ssh_sign_in_data,
    ssh_sign_in_dialog,
)
from clio_relay.surface.a2ui.surfaces import (
    ADD_SUBJECT,
    CONNECT_SITE,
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
    SIGN_IN_DIALOG,
    SKILL_DIALOG,
    SSH_HOSTS_SECTION,
    TOGGLE_SECTION,
    VIEW_SITE,
    SiteView,
    TabState,
    can_connect,
    effective_status_key,
    is_config_error,
    last_known_note,
    protocol_label,
    reach_declaration,
    scheduler_name,
    site_label,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict

# Each status: its words, its icon from clio-workspace/v1's Icon enum, and what it means.
_STATUS = {
    "ready": ("Ready", "check", "The last test reached this site."),
    "not_tested": ("Not tested", "info", "Not tested yet. Test it to check the connection."),
    "needs_sign_in": ("Sign-in needed", "warning", "Sign in to use this site."),
    "unavailable": ("Unavailable", "error", "The last test could not reach this site."),
    "reconnecting": ("Reconnecting", "refresh", "Relay is reconnecting to this site."),
    "checking": ("Checking", "refresh", "Relay is checking this site."),
}


def _status_note(view: SiteView, status_key: str) -> str:
    """Return what the site's status means, from its own detail when it has one."""
    if note := last_known_note(view):
        return note
    if status_key == "needs_sign_in" and view.status.get("provider"):
        return _("Needs your {provider} sign-in", provider=str(view.status["provider"]))
    if status_key != "ready" and view.status.get("detail"):
        return str(view.status["detail"])
    return _(_STATUS.get(status_key, _STATUS["checking"])[2])


def _site_facts(tree: Tree, cid: str, merged: MergedSite, details: dict[str, Any]) -> list[str]:
    """Return a site's connection facts as quiet, spaced captions that explain themselves.

    Each fact is a plain word or two; hovering it says what it is. Queues are left
    to the site's details.
    """
    view = merged.primary
    site = view.site
    snap = as_dict(view.facts)
    facts: list[str] = []
    if site.address:
        facts.append(
            tree.fact_button(f"{cid}-address", markdown_plain(site.address), _("Address"), details)
        )
    elif site.adapter == "ssh" and site.config.get("ssh_profile"):
        facts.append(
            tree.fact_button(
                f"{cid}-address",
                markdown_plain(str(site.config["ssh_profile"])),
                _("SSH host"),
                details,
            )
        )
    for idx, proto in enumerate(dict.fromkeys(merged.protocols)):
        meaning = PROTOCOLS.get(proto, ("", ""))[1]
        facts.append(
            tree.fact_button(
                f"{cid}-proto-{idx}",
                protocol_label(proto),
                _(meaning) if meaning else protocol_label(proto),
                details,
            )
        )
    if sched := scheduler_name(cast(str | None, snap.get("scheduler"))):
        queued = any(snap.get("queues") or [])
        facts.append(
            tree.fact_button(
                f"{cid}-scheduler",
                sched,
                _("Job scheduler. Its queues are listed in the site's details.")
                if queued
                else _("Job scheduler"),
                details,
            )
        )
    tested_raw = cast(str | None, snap.get("tested_at")) or (
        cast(str | None, view.probe.get("at")) if view.probe else None
    )
    if when := format_relative_time(tested_raw):
        facts.append(
            tree.fact_button(
                f"{cid}-tested",
                _("tested {when}", when=when),
                _("Last tested {date}", date=format_exact_time(tested_raw) or when),
                details,
            )
        )
    return facts


def _site_card(
    tree: Tree,
    merged: MergedSite,
    state: TabState,
    tokens: ActionTokens,
) -> str:
    """Render one computer as a card: its name first, then quiet facts, then labelled actions."""
    view = merged.primary
    site = view.site
    cid = f"site-card-{site.id}"
    details = event(VIEW_SITE, {"token": tokens.mint(VIEW_SITE, site.id)})
    status_key = effective_status_key(view)
    status_label, status_icon, _meaning = _STATUS.get(status_key, _STATUS["checking"])

    name = tree.fact_button(
        f"{cid}-name",
        f"**{markdown_plain(site_label(site))}**",
        _("View site details"),
        details,
        variant="body",
    )
    status = tree.add(
        f"{cid}-status",
        "Button",
        child=tree.row(
            f"{cid}-status-row",
            [
                tree.add(f"{cid}-status-icon", "Icon", name=status_icon),
                tree.text(f"{cid}-status-text", _(status_label), "caption"),
            ],
            align="center",
        ),
        action=details,
        variant="borderless",
        tooltip=_status_note(view, status_key),
    )
    left_rows: list[str] = [tree.row(f"{cid}-head", [name, status], align="center")]
    if facts := _site_facts(tree, cid, merged, details):
        left_rows.append(tree.row(f"{cid}-facts", facts, align="center"))
    error = state.errors.get(site.id, {}).get(FORM_ERROR)
    if error and not state.dialog.startswith(EDIT_DIALOG):
        left_rows.append(tree.text(f"{cid}-error", error, "caption"))
    left = tree.column(f"{cid}-left", left_rows, weight=1)

    actions: list[str] = []
    if is_config_error(view):
        actions.append(
            tree.button(
                f"{cid}-fix",
                _("Fix configuration"),
                event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
                variant="default",
                tooltip=_("Fix configuration"),
            )
        )
    elif can_connect(view):
        sign_action = (
            event(f"{HOST_SIGN_IN}{view.host_sign_in}", {})
            if view.host_sign_in
            else event(CONNECT_SITE, {"token": tokens.mint(CONNECT_SITE, site.id)})
        )
        actions.append(
            tree.button(
                f"{cid}-signin", _("Sign in"), sign_action, variant="default", tooltip=_("Sign in")
            )
        )
    actions.extend(
        [
            tree.button(
                f"{cid}-test",
                _("Test"),
                event(
                    PROBE_SITE,
                    {"token": tokens.mint(PROBE_SITE, site.id)} | reach_declaration(site.id),
                ),
                variant="borderless",
                tooltip=_("Test connection"),
            ),
            tree.button(
                f"{cid}-edit",
                _("Edit"),
                event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
                variant="borderless",
                tooltip=_("Edit site"),
            ),
            tree.button(
                f"{cid}-view",
                _("Details"),
                details,
                variant="borderless",
                tooltip=_("View site details"),
            ),
            tree.icon_button(
                f"{cid}-remove",
                "delete",
                _("Remove site"),
                event(REMOVE_SITE, {"token": tokens.mint(REMOVE_SITE, site.id)}),
                tooltip=_("Remove site"),
                tone="destructive",
            ),
        ]
    )
    right = tree.row(f"{cid}-actions", actions, align="center")
    return tree.card(
        cid,
        tree.row(f"{cid}-row", [left, right], justify="spaceBetween", align="center"),
    )


def _ssh_hosts_section(
    tree: Tree,
    state: TabState,
    tokens: ActionTokens,
    found: DialogInputs,
    visible: list[SavedItem],
    hidden: list[str],
) -> list[str]:
    """Return the computers found in the person's SSH settings, all shown or all hidden.

    The heading carries the count and a Show or Hide button; hidden, nothing else
    of the section stays on the page.
    """
    folded = SSH_HOSTS_SECTION in state.folded
    count = len(visible) + len(hidden)
    heading = tree.column(
        "ssh-config-head-copy",
        [
            tree.text("ssh-config-title", f"**{_('Found on this computer')}**"),
            tree.text(
                "ssh-config-count",
                _("1 computer, from your SSH settings")
                if count == 1
                else _("{n} computers, from your SSH settings", n=count),
                "caption",
            ),
        ],
        weight=1,
    )
    toggle = tree.button(
        "ssh-config-toggle",
        _("Show") if folded else _("Hide"),
        event(TOGGLE_SECTION, {"token": tokens.mint(TOGGLE_SECTION, SSH_HOSTS_SECTION)}),
        variant="borderless",
        tooltip=_("Show the computers found in your SSH settings")
        if folded
        else _("Hide the computers found in your SSH settings"),
    )
    children = [
        tree.row("ssh-config-head", [heading, toggle], align="center", justify="spaceBetween")
    ]
    if not folded:
        children.append(
            tree.add(
                "ssh-config-hosts",
                PICKER,
                label=_("Click a computer to set it up as a site."),
                value=bound("/sshConfig"),
                onPick=event(
                    OPEN_DIALOG,
                    {"token": tokens.mint(OPEN_DIALOG, ADD_SUBJECT), "value": bound("/sshConfig")},
                ),
                **ssh_config_picker(
                    visible,
                    rich=found.rich,
                    hidden_note=hidden_hosts_note(hidden),
                ),
            )
        )
    return children


def _open_view(views: list[SiteView], state: TabState, prefix: str) -> SiteView | None:
    if not state.dialog.startswith(prefix):
        return None
    site_id = state.dialog[len(prefix) :]
    return next((view for view in views if view.site.id == site_id), None)


def _inspected_view(views: list[SiteView], state: TabState) -> SiteView | None:
    site_id = state.selected
    if not site_id and state.dialog.startswith(DETAIL_DIALOG):
        site_id = state.dialog[len(DETAIL_DIALOG) :]
    if not site_id:
        return None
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
    # Merge entries reaching the same computer across different protocols into one card row.
    merged_rows = merge_host_views(views)
    adding = add_dialog(tree, state, forms, tokens, found, add_trigger(tree, tokens))
    head_copy = tree.column(
        "page-head-copy",
        [
            tree.text("page-title", _("Connected sites"), "h4"),
            tree.text(
                "page-lead",
                _("Clusters and computers where agents can stage packages and run jobs."),
                "caption",
            ),
        ],
        weight=1,
    )
    list_children: list[str] = [
        tree.row("page-head", [head_copy, adding], align="center", justify="spaceBetween")
    ]
    if merged_rows:
        site_cards = [_site_card(tree, merged, state, tokens) for merged in merged_rows]
    else:
        site_cards = [
            tree.card(
                "endpoints-empty",
                tree.text(
                    "endpoints-empty-text",
                    _("No sites yet. Add a site, or set up one of the computers listed below."),
                    "caption",
                ),
            )
        ]
    list_children.append(tree.column("endpoints", site_cards))

    data: dict[str, Any] = {
        "dialogs": dialog_flags(state),
        ADD.strip("/"): add_data(state, forms),
        "drafts": {},
    }
    raw_ssh_config = [item for item in found.saved if item.key.startswith(SAVED_HOST)]
    visible_ssh, hidden_ssh = split_ssh_hosts(raw_ssh_config)
    if visible_ssh or hidden_ssh:
        list_children.append(tree.divider("ssh-config-divider"))
        list_children.extend(
            _ssh_hosts_section(tree, state, tokens, found, visible_ssh, hidden_ssh)
        )
        data["sshConfig"] = ""

    # Right-side inspector beside the sites list when a site is selected.
    inspected = _inspected_view(views, state)
    if inspected is not None:
        merged_match = next(
            (m for m in merged_rows if any(v.site.id == inspected.site.id for v in m.members)),
            None,
        )
        list_pane = tree.column("sites-list-pane", list_children, weight=3)
        inspector = site_inspector(
            tree,
            inspected,
            tokens,
            config_dir,
            protocols=list(merged_match.protocols) if merged_match is not None else None,
        )
        root_children: list[str] = [tree.row("sites-split", [list_pane, inspector], align="start")]
    else:
        root_children = list_children
    data["dialogs"]["detail"] = False

    editing = _open_view(views, state, EDIT_DIALOG)
    if editing is not None:
        root_children.append(edit_dialog(tree, editing, state, forms, tokens, rich=found.rich))
        data["drafts"][editing.site.id] = edit_data(editing, state, forms)
    else:
        data["dialogs"]["edit"] = False

    removing = _open_view(views, state, REMOVE_DIALOG)
    if removing is not None:
        root_children.append(remove_dialog(tree, removing, tokens))
    else:
        data["dialogs"]["remove"] = False

    skill_view = _open_view(views, state, SKILL_DIALOG)
    if skill_view is not None and config_dir is not None:
        root_children.append(skill_dialog(tree, skill_view, config_dir, tokens))
    else:
        data["dialogs"]["skill"] = False

    graph_view = _open_view(views, state, GRAPH_DIALOG)
    if graph_view is not None:
        root_children.append(graph_dialog(tree, graph_view, tokens))
    else:
        data["dialogs"]["graph"] = False

    signing = _open_view(views, state, SIGN_IN_DIALOG)
    ssh_info = state.sign_in_status.get(signing.site.id) if signing is not None else None
    link = state.links.get(signing.site.id) if signing is not None else None
    if signing is not None and ssh_info is not None:
        root_children.append(ssh_sign_in_dialog(tree, signing, ssh_info, tokens))
        data["signin"] = ssh_sign_in_data(ssh_info)
    elif signing is not None and link:
        root_children.append(sign_in_dialog(tree, signing, link, tokens))
    else:
        data["dialogs"]["signin"] = False
    tree.column("root", root_children)
    return tree.components, data
