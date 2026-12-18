"""The edit form for one endpoint, and the facts a card or the edit dialog shows about it."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, cast

from clio_relay.adapters.registry import OFFERED_PROTOCOLS
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.a2ui.components import PICKER, Tree, bound, event
from clio_relay.surface.a2ui.forms import Form, draft, field_rows, form_error
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.site_details import (
    ALLOC_NONE,
    ALLOC_OTHER,
    allocation_picker_items,
    allocation_term,
    saved_sign_in_summary,
)
from clio_relay.surface.a2ui.surfaces import (
    CANCEL,
    EDIT_FIELDS,
    SAVE_SITE,
    SIGN_IN_STATES,
    SiteView,
    duration_text,
    protocol_label,
    protocol_order,
    security_name,
    spend_draft,
    spend_text,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import as_dict

# EDIT_FIELDS without raw account text (rendered as unified Allocation picker in dialog).
_EDIT_FIELDS_NO_ACCOUNT = tuple(item for item in EDIT_FIELDS if item.key != "account")


def _common_draft(site: SiteEntry, snapshot: dict[str, Any] | None = None) -> dict[str, Any]:
    saved_account = site.defaults.account or str(site.config.get("account") or "").strip() or None
    values: dict[str, Any] = {
        "name": site.name,
        "address": site.address,
        "policy": site.policy,
        **spend_draft(site.spend.ask),
        "skill": site.skill,
        "account": saved_account,
        "queue": site.defaults.queue,
    }
    base = draft(EDIT_FIELDS, values)
    snap = snapshot or {}
    accounts = [str(item) for item in cast(list[Any], snap.get("accounts") or []) if item]
    if not saved_account:
        base["account"] = ALLOC_NONE
        base["account_other"] = ""
    elif saved_account in accounts or not accounts:
        base["account"] = saved_account
        base["account_other"] = ""
    else:
        base["account"] = saved_account
        base["account_other"] = ""
    return base


def _edit_order(site: SiteEntry, forms: dict[str, Form], pending: str = "") -> list[str]:
    """Return protocol tabs offered for Edit (plus site's saved protocol if hidden)."""
    names = [name for name in OFFERED_PROTOCOLS if name in forms and forms[name].listed]
    for extra in (site.adapter, *site.alternatives, pending):
        if extra and extra in forms and extra not in names:
            names.append(extra)
    return protocol_order(names)


def edit_draft(
    site: SiteEntry,
    forms: dict[str, Form],
    pending: str = "",
    snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return the edit form's starting draft for ``site``.

    ``activeProtocol`` tracks which protocol tab is selected; saving switches ``site.adapter``
    to ``activeProtocol``.
    """
    adapters: dict[str, Any] = {}
    for name in _edit_order(site, forms, pending):
        adapter_form = forms.get(name)
        if adapter_form is None:
            continue
        config = site.config if name == site.adapter else site.alternatives.get(name, {})
        use = name == site.adapter or name in site.alternatives or name == pending
        adapters[name] = {"use": use, **draft(adapter_form.fields, config)}
    return {
        "activeProtocol": pending or site.adapter,
        "site": _common_draft(site, snapshot),
        "adapters": adapters,
    }


def edit_form(
    tree: Tree,
    site: SiteEntry,
    forms: dict[str, Form],
    tokens: ActionTokens,
    errors: dict[str, str],
    pending: str = "",
    facts: Sequence[str] = (),
    in_dialog: bool = False,
    rich: bool = False,
    view: SiteView | None = None,
) -> str:
    """Add one endpoint's edit form and return its id; ``facts`` go under its heading.

    ``in_dialog`` leaves out the heading and the buttons, which the dialog holds.
    Edit shows only saved state and never triggers a live network check.
    """
    base = f"e-{site.id}"
    path = f"/drafts/{site.id}"
    children: list[str] = (
        [] if in_dialog else [tree.text(f"{base}-title", f"Edit {site.title}", "h4")]
    )
    children += facts
    if view is not None:
        # Saved-only sign-in status: never runs a live network check in Edit.
        summary = saved_sign_in_summary(
            site,
            held_signed_in=view.held_signed_in,
            snapshot=view.facts,
            identity_state=view.identity,
        )
        children.append(tree.fact(f"{base}-saved-signin", _("Sign-in"), summary))
    children += form_error(tree, base, errors)

    if in_dialog and rich:
        # Render fields with unified Allocation picker between Skill and Queue.
        top_fields = tuple(item for item in _EDIT_FIELDS_NO_ACCOUNT if item.key != "queue")
        queue_fields = tuple(item for item in _EDIT_FIELDS_NO_ACCOUNT if item.key == "queue")
        children += field_rows(
            tree, f"{base}-s", top_fields, f"{path}/site", errors, "site.", path, rich
        )
        snap = as_dict(view.facts) if view is not None else {}
        accounts = [str(item) for item in cast(list[Any], snap.get("accounts") or []) if item]
        scheduler = cast(str | None, snap.get("scheduler"))
        tested_at = cast(str | None, snap.get("tested_at"))
        current_account = (
            site.defaults.account or str(site.config.get("account") or "").strip() or None
        )
        alloc_items, alloc_help = allocation_picker_items(
            accounts,
            scheduler=scheduler,
            tested_at=tested_at,
            current=current_account,
        )
        children.append(
            tree.add(
                f"{base}-s-account",
                PICKER,
                label=_(allocation_term(scheduler)),
                help=alloc_help,
                variant="select",
                items=alloc_items,
                value=bound(f"{path}/site/account"),
            )
        )
        children.append(
            tree.add(
                f"{base}-s-account-other",
                "TextField",
                label=_("Custom allocation"),
                placeholder=_("Enter allocation when Other is chosen"),
                value=bound(f"{path}/site/account_other"),
                variant="shortText",
                enabled={
                    "call": "regex",
                    "args": {
                        "value": bound(f"{path}/site/account"),
                        "pattern": f"^{ALLOC_OTHER}$",
                    },
                    "returnType": "boolean",
                },
            )
        )
        children += field_rows(
            tree, f"{base}-sq", queue_fields, f"{path}/site", errors, "site.", path, rich
        )
    else:
        children += field_rows(
            tree, f"{base}-s", EDIT_FIELDS, f"{path}/site", errors, "site.", path, rich
        )

    children.append(tree.text(f"{base}-ways", _("Connection protocol"), "h5"))
    children.append(
        tree.text(
            f"{base}-ways-help",
            _("Select a protocol tab and save to switch how this site connects."),
            "caption",
        )
    )
    tabs: list[dict[str, Any]] = []
    for name in _edit_order(site, forms, pending):
        adapter_form = forms.get(name)
        if adapter_form is None:
            continue
        tab_base = f"{base}-a-{name}"
        adapter_path = f"{path}/adapters/{name}"
        rows: list[str] = []
        if name == site.adapter:
            rows.append(tree.text(f"{tab_base}-inuse", _("Current active protocol"), "caption"))
        else:
            rows.append(
                tree.add(
                    f"{tab_base}-use",
                    "CheckBox",
                    label=_("Also keep as fallback protocol"),
                    value=bound(f"{adapter_path}/use"),
                )
            )
        rows += field_rows(
            tree,
            tab_base,
            adapter_form.fields,
            adapter_path,
            errors,
            f"adapters.{name}.",
            path,
            rich,
        )
        if not adapter_form.fields:
            rows.append(tree.text(f"{tab_base}-none", _("No settings"), "caption"))
        tabs.append(
            {
                "id": name,
                "title": protocol_label(name),
                "child": tree.column(f"{tab_base}-col", rows),
            }
        )
    # Plain tab row bound to activeProtocol so switching really switches protocol on Save.
    children.append(
        tree.add(
            f"{base}-tabs",
            "Tabs",
            tabs=tabs,
            activeTab=bound(f"{path}/activeProtocol"),
        )
    )
    if in_dialog:
        return tree.column(base, children)
    save = tree.button(
        f"{base}-save",
        "Save",
        event(SAVE_SITE, {"token": tokens.mint(SAVE_SITE, site.id), "values": bound(path)}),
        "primary",
    )
    cancel = tree.button(
        f"{base}-cancel", "Cancel", event(CANCEL, {"token": tokens.mint(CANCEL, site.id)})
    )
    children.append(tree.row(f"{base}-buttons", [save, cancel], justify="start"))
    return tree.column(base, children)


def identity_rows(tree: Tree, base: str, view: SiteView) -> list[str]:
    """Add the endpoint's identity and sign-in facts."""
    identity = view.identity
    if identity is None:
        return []
    rows = [tree.fact(f"{base}-identity", "Identity", str(identity.get("title") or ""))]
    state = str(identity.get("state") or "")
    shown = SIGN_IN_STATES.get(state, state)
    if state == "signed_in" and identity.get("account"):
        shown = f"Signed in as {identity['account']}"
    rows.append(tree.fact(f"{base}-signin", "Sign-in", shown))
    return rows


def settings_rows(tree: Tree, base: str, view: SiteView, fields: bool = True) -> list[str]:
    """Add the endpoint's settings as facts.

    ``fields`` False leaves out the settings the edit form shows as fields.
    """
    site = view.site
    rows: list[str] = []
    if fields:
        rows.append(tree.fact(f"{base}-policy", "Security", security_name(site.policy)))
    if view.reviewed is not None and site.policy == "guarded":
        rows.append(tree.fact(f"{base}-reviewed", "Reviewed packages", str(view.reviewed)))
    defaults = site.defaults
    if fields:
        rows.append(tree.fact(f"{base}-spend", "Spending", spend_text(site.spend.ask)))
        account = defaults.account or str(site.config.get("account") or "").strip()
        if account:
            rows.append(tree.fact(f"{base}-account", "Allocation", account))
        if defaults.queue:
            rows.append(tree.fact(f"{base}-queue", "Default queue", defaults.queue))
    if defaults.duration is not None:
        rows.append(
            tree.fact(f"{base}-duration", "Default duration", duration_text(defaults.duration))
        )
    if view.has_system_id:
        shown = view.system_id or _("Registered automatically after you sign in")
        rows.append(tree.fact(f"{base}-system", "System ID", shown))
    if view.skill and fields:
        rows.append(tree.fact(f"{base}-skill", "Skill", str(view.skill.get("linked") or "")))
        note = view.skill.get("uri") or view.skill.get("detail")
        if note:
            rows.append(tree.text(f"{base}-skill-uri", str(note), "caption"))
    return rows
