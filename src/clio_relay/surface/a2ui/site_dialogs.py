"""Site inspector and dialogs: Details, Edit, Remove, Site skill, Resource graph, Sign-in."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from clio_relay.surface.a2ui.components import DIALOG, Tree, bound, event, open_url
from clio_relay.surface.a2ui.editform import edit_draft, edit_form, settings_rows
from clio_relay.surface.a2ui.forms import FORM_ERROR, Form, valid_map
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.site_details import (
    allocation_term,
    format_relative_time,
    last_tested_tooltip,
    resource_graph_groups,
    saved_sign_in_summary,
    sign_in_tested_at,
    site_skill_summary,
    site_skill_view,
)
from clio_relay.surface.a2ui.surfaces import (
    CANCEL,
    CONFIRM_REMOVE,
    CONNECT_SITE,
    EDIT_SITE,
    HOST_SIGN_IN,
    PROBE_SITE,
    REMOVE_SITE,
    SAVE_SITE,
    SIGN_IN_ANSWER,
    SIGN_IN_PATH,
    VIEW_GRAPH,
    VIEW_SKILL,
    SiteView,
    TabState,
    can_connect,
    effective_status_key,
    is_config_error,
    last_known_note,
    protocol_label,
    reach_declaration,
    scheduler_name,
    security_name,
    site_label,
    spend_text,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict

_PROTOCOL_ICON = {
    "ssh": "terminal",
    "worker": "memory",
    "tapis": "hub",
    "globus": "public",
    "iri": "dns",
    "sky": "cloud",
    "local": "computer",
}
_STATUS_DISPLAY = {
    "ready": ("Ready", "check"),
    "not_tested": ("Not tested", "info"),
    "needs_sign_in": ("Sign-in needed", "warning"),
    "unavailable": ("Unavailable", "error"),
    "reconnecting": ("Reconnecting", "refresh"),
    "checking": ("Checking", "refresh"),
}


def edit_dialog(
    tree: Tree,
    view: SiteView,
    state: TabState,
    forms: dict[str, Form],
    tokens: ActionTokens,
    rich: bool = False,
) -> str:
    """Add one endpoint's edit dialog: saved-only state, allocation picker, protocol switcher."""
    site = view.site
    base = f"s-{site.id}"
    facts = settings_rows(tree, base, view, fields=False)
    errors = state.errors.get(site.id, {})
    pending = state.pending.get(site.id, "")
    content = edit_form(
        tree,
        site,
        forms,
        tokens,
        errors,
        pending,
        facts,
        in_dialog=True,
        rich=rich,
        view=view,
        state=state,
    )
    path = f"/drafts/{site.id}"
    status = errors.get(FORM_ERROR)
    description = (
        _(
            "Change the connection protocol for {address} or update site defaults.",
            address=site.address,
        )
        if site.address
        else _("Change the connection protocol or update site defaults.")
    )
    return tree.add(
        "edit-dialog",
        DIALOG,
        title=_("Edit {name}", name=site_label(site)),
        description=description,
        open=bound("/dialogs/edit"),
        width="wide",
        content=content,
        cancel={"label": _("Cancel")},
        confirm={
            "label": _("Save & test"),
            "action": event(
                SAVE_SITE, {"token": tokens.mint(SAVE_SITE, site.id), "values": bound(path)}
            ),
        },
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
        **({"status": {"tone": "negative", "text": status}} if status else {}),
    )


def edit_data(view: SiteView, state: TabState, forms: dict[str, Form]) -> dict[str, Any]:
    from clio_relay.surface.a2ui.surfaces import EDIT_ERROR_PREFIXES

    site = view.site
    return {
        **edit_draft(
            site,
            forms,
            state.pending.get(site.id, ""),
            snapshot=view.facts,
            saved_draft=state.edit_drafts.get(site.id),
        ),
        "valid": valid_map(state.errors.get(site.id, {}), EDIT_ERROR_PREFIXES),
    }


def remove_dialog(tree: Tree, view: SiteView, tokens: ActionTokens) -> str:
    """Confirm removing a site in an alert pop-up rather than an inline second row."""
    site = view.site
    name = site_label(site)
    body = tree.text(
        "remove-body",
        _(
            "Remove {name} from your sites? Its past jobs and operations stay on record, "
            "and ~/.ssh/config is untouched.",
            name=name,
        ),
    )
    return tree.add(
        "remove-dialog",
        DIALOG,
        title=_("Remove {name}?", name=name),
        open=bound("/dialogs/remove"),
        width="narrow",
        alert=True,
        content=tree.column("remove-col", [body]),
        cancel={"label": _("Keep it")},
        confirm={
            "label": _("Remove site"),
            "tone": "destructive",
            "action": event(CONFIRM_REMOVE, {"token": tokens.mint(CONFIRM_REMOVE, site.id)}),
        },
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
    )


def _status_banner_copy(view: SiteView, sign_in_text: str) -> tuple[str, str]:
    """Return ``(headline, body)`` for the inspector's status banner using the app's real text."""
    site = view.site
    state = effective_status_key(view)
    detail = str(view.status.get("detail") or "")
    probe_detail = str(view.probe.get("detail") or "") if view.probe else ""
    if is_config_error(view):
        return (
            _("Configuration needed"),
            detail or probe_detail or _("Required site settings are missing."),
        )
    if state == "unavailable":
        return (
            _("Unavailable"),
            detail or probe_detail or _("Cannot reach this site right now."),
        )
    if state == "needs_sign_in":
        provider = str(view.status.get("provider") or protocol_label(site.adapter))
        headline = _("Needs your {provider} sign-in", provider=provider)
        body = detail or sign_in_text
        return headline, body
    if note := last_known_note(view):
        return _("Checking status"), note
    if state == "not_tested":
        return (
            _("Not tested yet"),
            _("Run Test to verify login, sign-in requirements, and scheduler queues."),
        )
    if view.held_signed_in:
        return _("Connected"), sign_in_text
    return _("Ready"), sign_in_text


def site_inspector(
    tree: Tree,
    view: SiteView,
    tokens: ActionTokens,
    config_dir: Path | None,
    *,
    protocols: list[str] | None = None,
) -> str:
    """Build the inline right-side Site details inspector matching v5-09a/v5-10."""
    site = view.site
    name = site_label(site)
    snap = as_dict(view.facts)
    scheduler = cast(str | None, snap.get("scheduler"))
    tested_at = cast(str | None, snap.get("tested_at"))
    tested_when = format_relative_time(tested_at)
    tested_tooltip = last_tested_tooltip(tested_at)
    account = site.defaults.account or str(site.config.get("account") or "").strip()
    proto_list = list(dict.fromkeys(protocols or [site.adapter, *site.alternatives]))
    proto_summary = ", ".join(protocol_label(p) for p in proto_list)
    sign_in_text = saved_sign_in_summary(
        site,
        held_signed_in=view.held_signed_in,
        snapshot=view.facts,
        identity_state=view.identity,
    )
    sign_in_tooltip = last_tested_tooltip(sign_in_tested_at(site, view.facts))

    # Top bar: site name, protocol badge, status pill, and icon-only Test/Edit/Remove/Close.
    status_key = effective_status_key(view)
    status_label, status_icon = _STATUS_DISPLAY.get(status_key, ("Checking", "refresh"))
    badges: list[str] = [
        tree.text("insp-name", name, "h4"),
        tree.icon_label(
            "insp-proto-badge",
            _PROTOCOL_ICON.get(site.adapter, "hub"),
            protocol_label(site.adapter),
        ),
        tree.icon_label("insp-status-pill", status_icon, _(status_label)),
    ]
    action_btns: list[str] = []
    if is_config_error(view):
        action_btns.append(
            tree.icon_button(
                "insp-fix",
                "settings",
                _("Fix configuration"),
                event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
                tooltip=_("Fix configuration"),
            )
        )
    elif can_connect(view):
        sign_action = (
            event(f"{HOST_SIGN_IN}{view.host_sign_in}", {})
            if view.host_sign_in
            else event(CONNECT_SITE, {"token": tokens.mint(CONNECT_SITE, site.id)})
        )
        action_btns.append(
            tree.icon_button(
                "insp-signin",
                "key",
                _("Sign in"),
                sign_action,
                tooltip=_("Sign in"),
            )
        )
    action_btns.extend(
        [
            tree.icon_button(
                "insp-test",
                "play",
                _("Test connection"),
                event(
                    PROBE_SITE,
                    {"token": tokens.mint(PROBE_SITE, site.id)} | reach_declaration(site.id),
                ),
                tooltip=_("Test connection"),
            ),
            tree.icon_button(
                "insp-edit",
                "edit",
                _("Edit site"),
                event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
                tooltip=_("Edit site"),
            ),
            tree.icon_button(
                "insp-remove",
                "delete",
                _("Remove site"),
                event(REMOVE_SITE, {"token": tokens.mint(REMOVE_SITE, site.id)}),
                tooltip=_("Remove site"),
                tone="destructive",
            ),
            tree.icon_button(
                "insp-close",
                "close",
                _("Close details"),
                event(CANCEL, {"token": tokens.mint(CANCEL, site.id), "close_inspector": True}),
                tooltip=_("Close details"),
            ),
        ]
    )
    header = tree.row(
        "insp-header",
        [
            tree.row("insp-title-row", badges, align="center"),
            tree.row("insp-actions", action_btns, align="center"),
        ],
        justify="spaceBetween",
        align="center",
    )

    # Status banner with the app's full status/auth text.
    banner_title, banner_body = _status_banner_copy(view, sign_in_text)
    status_banner = tree.card(
        "insp-status-banner",
        tree.column(
            "insp-status-banner-col",
            [
                tree.text("insp-banner-title", banner_title, "h5"),
                tree.text(
                    "insp-banner-body",
                    banner_body,
                    "body",
                    description=sign_in_tooltip if banner_body == sign_in_text else None,
                ),
            ],
        ),
    )

    # Connection facts with Change protocol shortcut.
    conn_head = tree.row(
        "insp-conn-head",
        [
            tree.text("insp-conn-title", _("Connection"), "h5"),
            tree.button(
                "insp-change-proto",
                _("Change protocol"),
                event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
                "borderless",
            ),
        ],
        justify="spaceBetween",
        align="center",
    )
    conn_rows: list[str] = [
        conn_head,
        tree.fact("insp-protocol", _("Connection protocol"), proto_summary),
        tree.fact("insp-signin-fact", _("Sign-in"), sign_in_text, description=sign_in_tooltip),
    ]
    if site.address:
        conn_rows.append(tree.fact("insp-address", _("Address"), site.address))
    ssh_profile = str(site.config.get("ssh_profile") or "").strip() if site.adapter == "ssh" else ""
    if ssh_profile:
        conn_rows.append(
            tree.fact("insp-ssh-host", _("SSH host"), f"{ssh_profile} (~/.ssh/config)")
        )
    if sched_name := scheduler_name(scheduler):
        conn_rows.append(tree.fact("insp-scheduler", _("Batch scheduler"), sched_name))
    site_queues = [str(q) for q in cast(list[Any], snap.get("queues") or []) if q]
    if site_queues:
        conn_rows.append(tree.fact("insp-queues", _("Queues"), ", ".join(site_queues)))
    alloc_value = account or _("None, choose per job")
    alloc_tooltip = None
    if account and tested_when:
        alloc_value = _("{account} (Test, {when})", account=account, when=tested_when)
        alloc_tooltip = tested_tooltip
    conn_rows.append(
        tree.fact(
            "insp-allocation",
            _(allocation_term(scheduler)),
            alloc_value,
            description=alloc_tooltip,
        )
    )
    conn_rows.append(tree.fact("insp-security", _("Security"), security_name(site.policy)))
    conn_rows.append(tree.fact("insp-spend", _("Spending"), spend_text(site.spend.ask)))

    # Site details: separate Site skill and Resource graph rows, each with an eye button.
    skill_summary = site_skill_summary(site, config_dir)
    skill_card = tree.card(
        "insp-skill-card",
        tree.row(
            "insp-skill-row",
            [
                tree.column(
                    "insp-skill-info",
                    [
                        tree.text("insp-skill-label", _("Site skill"), "h5"),
                        tree.text("insp-skill-sub", skill_summary, "caption"),
                    ],
                    weight=1,
                ),
                tree.icon_button(
                    "insp-skill-view",
                    "visibility",
                    _("View site skill"),
                    event(VIEW_SKILL, {"token": tokens.mint(VIEW_SKILL, site.id)}),
                    tooltip=_("View site skill"),
                ),
            ],
            justify="spaceBetween",
            align="center",
        ),
    )

    queues = [str(q) for q in cast(list[Any], snap.get("queues") or []) if q]
    if tested_when and queues:
        graph_summary = _(
            "{n} queues, checked {when}",
            n=len(queues),
            when=tested_when,
        )
    elif tested_when:
        graph_summary = _("Facts saved {when}", when=tested_when)
    else:
        graph_summary = _("Not measured yet")
    graph_card = tree.card(
        "insp-graph-card",
        tree.row(
            "insp-graph-row",
            [
                tree.column(
                    "insp-graph-info",
                    [
                        tree.text("insp-graph-label", _("Resource graph"), "h5"),
                        tree.text(
                            "insp-graph-sub",
                            graph_summary,
                            "caption",
                            description=tested_tooltip,
                        ),
                    ],
                    weight=1,
                ),
                tree.icon_button(
                    "insp-graph-view",
                    "visibility",
                    _("View resource graph"),
                    event(VIEW_GRAPH, {"token": tokens.mint(VIEW_GRAPH, site.id)}),
                    tooltip=_("View resource graph"),
                ),
            ],
            justify="spaceBetween",
            align="center",
        ),
    )

    body = tree.column(
        "site-inspector-col",
        [
            header,
            status_banner,
            tree.divider("insp-div-1"),
            *conn_rows,
            tree.divider("insp-div-2"),
            tree.text("insp-details-head", _("Site details"), "h5"),
            skill_card,
            graph_card,
        ],
    )
    return tree.card("site-inspector", body, weight=2)


def skill_dialog(tree: Tree, view: SiteView, config_dir: Path, tokens: ActionTokens) -> str:
    """Open the site's written skill Markdown in a dedicated pop-up."""
    site = view.site
    props = site_skill_view(site, config_dir)
    body_children: list[str]
    if props.get("markdown"):
        body_children = [tree.markdown("skill-viewer", **props)]
    else:
        body_children = []
        if props.get("title"):
            body_children.append(tree.text("skill-empty-title", str(props["title"]), "h5"))
        if props.get("source"):
            body_children.append(tree.text("skill-empty-source", str(props["source"]), "caption"))
        if props.get("meta"):
            body_children.append(tree.text("skill-empty-meta", str(props["meta"]), "caption"))
        if props.get("empty"):
            body_children.append(tree.text("skill-empty-body", str(props["empty"]), "body"))
    return tree.add(
        "skill-dialog",
        DIALOG,
        title=_("{name}: Site skill", name=site_label(site)),
        open=bound("/dialogs/skill"),
        width="wide",
        content=tree.column("skill-body", body_children),
        cancel={"label": _("Close")},
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
    )


def graph_dialog(tree: Tree, view: SiteView, tokens: ActionTokens) -> str:
    """Open the site's plain-language resource graph pop-up from saved facts without connecting."""
    site = view.site
    props = resource_graph_groups(view, view.facts)
    viewer = tree.fact_groups("graph-viewer", **props)
    return tree.add(
        "graph-dialog",
        DIALOG,
        title=_("{name}: Resource graph", name=site_label(site)),
        open=bound("/dialogs/graph"),
        width="wide",
        content=tree.column("graph-body", [viewer]),
        cancel={"label": _("Close")},
        confirm={
            "label": _("Refresh from site"),
            "action": event(
                PROBE_SITE,
                {"token": tokens.mint(PROBE_SITE, site.id)} | reach_declaration(site.id),
            ),
        },
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
    )


def sign_in_dialog(tree: Tree, view: SiteView, url: str, tokens: ActionTokens) -> str:
    """Add the dialog that sends the person to an endpoint's sign-in page."""
    site = view.site
    text = tree.text(
        "signin-text", _("Sign in to {name} in your browser, then come back here.", name=site.title)
    )
    button = tree.button("signin-open", _("Open the sign-in page"), open_url(url), "primary")
    return tree.add(
        "signin-dialog",
        DIALOG,
        title=_("Sign in to {name}", name=site.title),
        open=bound("/dialogs/signin"),
        content=tree.column("signin-body", [text, button]),
        width="narrow",
        cancel={"label": _("Close")},
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
    )


def ssh_sign_in_data(info: dict[str, Any]) -> dict[str, Any]:
    """Return ``/signin``: the active SSH prompt's id and empty answer buffer."""
    prompt = as_dict(info.get("prompt"))
    prompt_id = str(prompt.get("prompt_id") or "")
    return {"prompt_id": prompt_id, "answer": ""}


def ssh_sign_in_dialog(
    tree: Tree, view: SiteView, info: dict[str, Any], tokens: ActionTokens
) -> str:
    """Add the in-CLIO SSH sign-in dialog: connects directly and prompts only if SSH asks."""
    site = view.site
    state = str(info.get("state") or "running")
    message = str(info.get("message") or "")
    prompt = info.get("prompt") if isinstance(info.get("prompt"), dict) else None
    extras: dict[str, Any] = {}
    if state == "failed":
        body = [
            tree.text(
                "signin-text",
                _("Could not finish signing in to {name}.", name=site.title),
            )
        ]
        extras["status"] = {"tone": "negative", "text": message or _("Sign-in failed.")}
        extras["cancel"] = {"label": _("Close")}
        extras["confirm"] = {
            "label": _("Try again"),
            "action": event(CONNECT_SITE, {"token": tokens.mint(CONNECT_SITE, site.id)}),
        }
    elif prompt is not None:
        kind = str(prompt.get("kind") or "secret")
        prompt_text = str(prompt.get("text") or _("Enter your response"))
        prompt_id = str(prompt.get("prompt_id") or "")
        if kind == "notice":
            body = [tree.text("signin-prompt", prompt_text)]
            extras["status"] = {"tone": "busy", "text": _("Waiting for confirmation…")}
            extras["cancel"] = {"label": _("Cancel")}
        elif kind == "confirm":
            body = [tree.text("signin-prompt", prompt_text)]
            extras["cancel"] = {"label": _("Cancel")}
            extras["confirm"] = {
                "label": _("Continue"),
                "action": event(
                    SIGN_IN_ANSWER,
                    {
                        "token": tokens.mint(SIGN_IN_ANSWER, site.id),
                        "values": {"prompt_id": prompt_id, "answer": "yes"},
                    },
                ),
            }
        else:
            variant = "obscured" if kind == "secret" else "shortText"
            field_id = tree.add(
                "signin-answer",
                "TextField",
                label=prompt_text,
                value=bound(f"{SIGN_IN_PATH}/answer"),
                variant=variant,
            )
            body = [field_id]
            extras["cancel"] = {"label": _("Cancel")}
            extras["confirm"] = {
                "label": _("Continue"),
                "action": event(
                    SIGN_IN_ANSWER,
                    {
                        "token": tokens.mint(SIGN_IN_ANSWER, site.id),
                        "values": bound(SIGN_IN_PATH),
                    },
                ),
            }
    else:
        body = [
            tree.text(
                "signin-text",
                _(
                    "Connecting to {name} over SSH. If SSH asks for a password, passphrase or "
                    "one-time code, it will appear here.",
                    name=site.title,
                ),
            )
        ]
        extras["status"] = {
            "tone": "busy",
            "text": _("Connecting to {name}…", name=site.title),
        }
        extras["cancel"] = {"label": _("Cancel")}
    return tree.add(
        "signin-dialog",
        DIALOG,
        title=_("Connect to {name}", name=site.title),
        open=bound("/dialogs/signin"),
        content=tree.column("signin-body", body),
        width="narrow",
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
        **extras,
    )
