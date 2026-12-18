"""Site dialogs: Edit, Remove confirmation, Details, Site skill, Resource graph, Sign-in."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from clio_relay.surface.a2ui.components import DIALOG, Tree, bound, event, open_url
from clio_relay.surface.a2ui.editform import edit_draft, edit_form, settings_rows
from clio_relay.surface.a2ui.forms import FORM_ERROR, Form, valid_map
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.site_details import (
    allocation_term,
    format_short_date,
    resource_graph_groups,
    saved_sign_in_summary,
    site_skill_view,
)
from clio_relay.surface.a2ui.surfaces import (
    CANCEL,
    CONFIRM_REMOVE,
    CONNECT_SITE,
    EDIT_SITE,
    PROBE_SITE,
    SAVE_SITE,
    SIGN_IN_ANSWER,
    SIGN_IN_PATH,
    VIEW_GRAPH,
    VIEW_SITE,
    VIEW_SKILL,
    SiteView,
    TabState,
    protocol_label,
    reach_declaration,
    security_name,
    site_label,
    spend_text,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict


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
    )
    path = f"/drafts/{site.id}"
    status = errors.get(FORM_ERROR)
    return tree.add(
        "edit-dialog",
        DIALOG,
        title=_("Edit {name}", name=site_label(site)),
        open=bound("/dialogs/edit"),
        width="wide",
        content=content,
        cancel={"label": _("Cancel")},
        confirm={
            "label": _("Save"),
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
        **edit_draft(site, forms, state.pending.get(site.id, ""), snapshot=view.facts),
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


def detail_dialog(
    tree: Tree,
    view: SiteView,
    tokens: ActionTokens,
    *,
    protocols: list[str] | None = None,
) -> str:
    """Show saved site details with separate Site skill and Resource graph rows."""
    site = view.site
    name = site_label(site)
    snap = as_dict(view.facts)
    scheduler = cast(str | None, snap.get("scheduler"))
    tested_date = format_short_date(cast(str | None, snap.get("tested_at")))
    account = site.defaults.account or str(site.config.get("account") or "").strip()
    proto_list = protocols or [site.adapter, *site.alternatives]
    proto_summary = ", ".join(protocol_label(p) for p in dict.fromkeys(proto_list))
    sign_in_text = saved_sign_in_summary(
        site,
        held_signed_in=view.held_signed_in,
        snapshot=view.facts,
        identity_state=view.identity,
    )

    rows: list[str] = []
    if site.address:
        rows.append(tree.fact("detail-address", _("Address"), site.address))
    rows.append(tree.fact("detail-protocol", _("Connection protocols"), proto_summary))
    rows.append(
        tree.fact(
            "detail-allocation",
            _(allocation_term(scheduler)),
            account or _("None, choose per job"),
        )
    )
    rows.append(tree.fact("detail-security", _("Security"), security_name(site.policy)))
    rows.append(tree.fact("detail-spend", _("Spending"), spend_text(site.spend.ask)))
    rows.append(tree.fact("detail-signin", _("Sign-in"), sign_in_text))
    rows.append(tree.divider("detail-artifacts-div"))

    # Separate row 1: Site skill with a view icon button opening the Site skill pop-up.
    skill_summary = (
        str(view.skill.get("linked"))
        if view.skill and view.skill.get("linked")
        else _("No skill linked yet")
    )
    skill_info = tree.column(
        "detail-skill-info",
        [
            tree.text("detail-skill-label", _("Site skill"), "h5"),
            tree.text("detail-skill-sub", skill_summary, "caption"),
        ],
    )
    skill_btn = tree.icon_button(
        "detail-skill-view",
        "visibility",
        _("View site skill"),
        event(VIEW_SKILL, {"token": tokens.mint(VIEW_SKILL, site.id)}),
        tooltip=_("View site skill"),
    )
    rows.append(
        tree.row(
            "detail-skill-row",
            [skill_info, skill_btn],
            justify="spaceBetween",
            align="center",
        )
    )

    # Separate row 2: Resource graph with a view icon button opening the Resource graph pop-up.
    graph_summary = (
        _("Saved facts from {date}", date=tested_date) if tested_date else _("Not measured yet")
    )
    graph_info = tree.column(
        "detail-graph-info",
        [
            tree.text("detail-graph-label", _("Resource graph"), "h5"),
            tree.text("detail-graph-sub", graph_summary, "caption"),
        ],
    )
    graph_btn = tree.icon_button(
        "detail-graph-view",
        "visibility",
        _("View resource graph"),
        event(VIEW_GRAPH, {"token": tokens.mint(VIEW_GRAPH, site.id)}),
        tooltip=_("View resource graph"),
    )
    rows.append(
        tree.row(
            "detail-graph-row",
            [graph_info, graph_btn],
            justify="spaceBetween",
            align="center",
        )
    )

    return tree.add(
        "detail-dialog",
        DIALOG,
        title=name,
        open=bound("/dialogs/detail"),
        width="default",
        content=tree.column("detail-body", rows),
        cancel={"label": _("Close")},
        test={
            "label": _("Test connection"),
            "action": event(
                PROBE_SITE,
                {"token": tokens.mint(PROBE_SITE, site.id)} | reach_declaration(site.id),
            ),
        },
        confirm={
            "label": _("Edit"),
            "action": event(EDIT_SITE, {"token": tokens.mint(EDIT_SITE, site.id)}),
        },
        onClose=event(CANCEL, {"token": tokens.mint(CANCEL, site.id)}),
    )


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
        title=_("{name} site skill", name=site_label(site)),
        open=bound("/dialogs/skill"),
        width="wide",
        content=tree.column("skill-body", body_children),
        back={
            "label": _("Back to details"),
            "action": event(VIEW_SITE, {"token": tokens.mint(VIEW_SITE, site.id)}),
        },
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
        title=_("{name} resource graph", name=site_label(site)),
        open=bound("/dialogs/graph"),
        width="wide",
        content=tree.column("graph-body", [viewer]),
        back={
            "label": _("Back to details"),
            "action": event(VIEW_SITE, {"token": tokens.mint(VIEW_SITE, site.id)}),
        },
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
