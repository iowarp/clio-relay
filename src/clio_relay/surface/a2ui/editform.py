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
    last_tested_tooltip,
    protocol_readiness,
    saved_sign_in_summary,
    sign_in_tested_at,
)
from clio_relay.surface.a2ui.surfaces import (
    CANCEL,
    EDIT_FIELDS,
    EDIT_SITE,
    POLICY,
    SAVE_SITE,
    SECURITY_HELP,
    SIGN_IN_STATES,
    SPEND,
    SPEND_HELP,
    SPEND_LIMIT_FIELD,
    SiteView,
    TabState,
    duration_text,
    protocol_label,
    protocol_order,
    security_name,
    spend_draft,
    spend_text,
)
from clio_relay.surface.a2ui.tokens import ActionTokens
from clio_relay.surface.a2ui.values import SPEND_ABOVE, as_dict, first

_QUEUE_NONE = "__none__"
_BASIC_ADV_FIELDS = tuple(item for item in EDIT_FIELDS if item.key in ("name", "address"))


def _common_draft(site: SiteEntry, snapshot: dict[str, Any] | None = None) -> dict[str, Any]:
    saved_account = site.defaults.account or str(site.config.get("account") or "").strip() or None
    values: dict[str, Any] = {
        "name": site.name,
        "address": site.address,
        "policy": site.policy,
        **spend_draft(site.spend.ask),
        "skill": site.skill,
        "account": saved_account,
        "queue": site.defaults.queue or _QUEUE_NONE,
    }
    base = draft(EDIT_FIELDS, values)
    base["policy"] = first(base.get("policy")) or site.policy
    base["spend"] = first(base.get("spend")) or "always"
    base["account"] = saved_account if saved_account else ALLOC_NONE
    base["account_other"] = ""
    base["queue"] = site.defaults.queue or _QUEUE_NONE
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
    saved_draft: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return the edit form's starting draft for ``site``.

    ``activeProtocol`` tracks which protocol tab is selected; saving switches ``site.adapter``
    to ``activeProtocol``. ``saved_draft`` preserves in-progress edits across Advanced toggles
    and conditional picker redraws.
    """
    adapters: dict[str, Any] = {}
    for name in _edit_order(site, forms, pending):
        adapter_form = forms.get(name)
        if adapter_form is None:
            continue
        config = site.config if name == site.adapter else site.alternatives.get(name, {})
        use = name == site.adapter or name in site.alternatives or name == pending
        adapters[name] = {"use": use, **draft(adapter_form.fields, config)}
    result: dict[str, Any] = {
        "activeProtocol": pending or site.adapter,
        "site": _common_draft(site, snapshot),
        "adapters": adapters,
    }
    if saved_draft:
        if saved_draft.get("activeProtocol"):
            result["activeProtocol"] = (
                first(saved_draft.get("activeProtocol")) or result["activeProtocol"]
            )
        saved_site = as_dict(saved_draft.get("site"))
        if saved_site:
            result["site"] = result["site"] | saved_site
        saved_adapters = as_dict(saved_draft.get("adapters"))
        for proto_name, proto_vals in saved_adapters.items():
            if proto_name in result["adapters"] and isinstance(proto_vals, dict):
                result["adapters"][proto_name] = result["adapters"][proto_name] | proto_vals
    return result


def _picker_items(
    options: tuple[str, ...], labels: tuple[str, ...], subtitles: tuple[str, ...]
) -> list[dict[str, str]]:
    return [
        {"value": opt, "title": _(lbl), "subtitle": _(sub)}
        for opt, lbl, sub in zip(options, labels, subtitles, strict=True)
    ]


def _edit_dialog_form(
    tree: Tree,
    site: SiteEntry,
    forms: dict[str, Form],
    tokens: ActionTokens,
    errors: dict[str, str],
    pending: str,
    view: SiteView | None,
    state: TabState | None,
) -> str:
    """Build the v5 Edit form: protocol tabs, saved state, defaults, and collapsed Advanced."""
    base = f"e-{site.id}"
    path = f"/drafts/{site.id}"
    snap = as_dict(view.facts) if view is not None else {}
    saved_draft = state.edit_drafts.get(site.id) if state is not None else None
    current = edit_draft(site, forms, pending, snapshot=snap, saved_draft=saved_draft)
    site_draft = as_dict(current.get("site"))
    adapters_draft = as_dict(current.get("adapters"))
    advanced_open = state is not None and site.id in state.edit_advanced

    children: list[str] = []
    children += form_error(tree, base, errors)

    # 1. Connection protocol tabs first (SSH and Worker only, plus hidden saved protocol if any).
    children.append(tree.text(f"{base}-ways", _("Connection protocol"), "h5"))
    sign_in_summary = (
        saved_sign_in_summary(
            site,
            held_signed_in=view.held_signed_in,
            snapshot=view.facts,
            identity_state=view.identity,
        )
        if view is not None
        else _("Not tested yet")
    )
    sign_in_tooltip = (
        last_tested_tooltip(sign_in_tested_at(site, view.facts)) if view is not None else None
    )
    tabs: list[dict[str, Any]] = []
    for name in _edit_order(site, forms, pending):
        adapter_form = forms.get(name)
        if adapter_form is None:
            continue
        tab_base = f"{base}-a-{name}"
        adapter_path = f"{path}/adapters/{name}"
        cfg_for_check = (
            site.config if name == site.adapter else site.alternatives.get(name, {})
        ) | as_dict(adapters_draft.get(name))
        readiness = protocol_readiness(
            name,
            cfg_for_check,
            address=site.address or "",
            identity_state=view.identity if (view is not None and name == site.adapter) else None,
        )
        tab_sign_in = sign_in_summary if name == site.adapter else readiness["missing"]
        saved_card = tree.card(
            f"{tab_base}-state-card",
            tree.column(
                f"{tab_base}-state-col",
                [
                    tree.fact(f"{tab_base}-needs", _("Needs"), readiness["needs"]),
                    tree.fact(f"{tab_base}-found", _("Found"), readiness["found"]),
                    tree.fact(
                        f"{tab_base}-signin",
                        _("Sign-in"),
                        tab_sign_in,
                        description=sign_in_tooltip if name == site.adapter else None,
                    ),
                ],
            ),
        )
        rows: list[str] = [saved_card]
        # Raw SSH fields go into the collapsed Advanced group; other protocols keep essentials.
        if name != "ssh" and adapter_form.fields:
            rows += field_rows(
                tree,
                tab_base,
                adapter_form.fields,
                adapter_path,
                errors,
                f"adapters.{name}.",
                path,
                rich=True,
            )
        tabs.append(
            {
                "id": name,
                "title": protocol_label(name),
                "child": tree.column(f"{tab_base}-col", rows),
            }
        )
    children.append(
        tree.add(
            f"{base}-tabs",
            "Tabs",
            tabs=tabs,
            activeTab=bound(f"{path}/activeProtocol"),
        )
    )

    # 2. Allocation picker (found by Test, None, Other...); custom input only after picking Other.
    accounts = [str(item) for item in cast(list[Any], snap.get("accounts") or []) if item]
    scheduler = cast(str | None, snap.get("scheduler"))
    tested_at = cast(str | None, snap.get("tested_at"))
    current_account = first(site_draft.get("account")) or ALLOC_NONE
    alloc_items, alloc_help = allocation_picker_items(
        accounts,
        scheduler=scheduler,
        tested_at=tested_at,
        current=None if current_account in (ALLOC_NONE, ALLOC_OTHER) else current_account,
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
            onPick=event(
                EDIT_SITE,
                {
                    "token": tokens.mint(EDIT_SITE, site.id),
                    "refresh_edit": True,
                    "field": "account",
                    "values": bound(path),
                },
            ),
        )
    )
    if current_account == ALLOC_OTHER:
        children.append(
            tree.add(
                f"{base}-s-account-other",
                "TextField",
                label=_("Custom allocation"),
                placeholder=_("Enter allocation or account name"),
                value=bound(f"{path}/site/account_other"),
                variant="shortText",
            )
        )

    # 3. Spending picker (limit field only shown when "Ask above a limit" is selected).
    current_spend = first(site_draft.get("spend")) or "always"
    children.append(
        tree.add(
            f"{base}-s-spend",
            PICKER,
            label=_("Spending"),
            help=_(SPEND_HELP),
            variant="select",
            items=_picker_items(SPEND.options, SPEND.labels, SPEND.option_subtitles),
            value=bound(f"{path}/site/spend"),
            onPick=event(
                EDIT_SITE,
                {
                    "token": tokens.mint(EDIT_SITE, site.id),
                    "refresh_edit": True,
                    "field": "spend",
                    "values": bound(path),
                },
            ),
        )
    )
    if current_spend == SPEND_ABOVE:
        children += field_rows(
            tree,
            f"{base}-s-limit",
            (SPEND_LIMIT_FIELD,),
            f"{path}/site",
            errors,
            "site.",
            path,
            rich=True,
        )

    # 4. Security picker with explainer and option subtexts.
    children.append(
        tree.add(
            f"{base}-s-policy",
            PICKER,
            label=_("Security"),
            help=_(SECURITY_HELP),
            variant="select",
            items=_picker_items(POLICY.options, POLICY.labels, POLICY.option_subtitles),
            value=bound(f"{path}/site/policy"),
        )
    )

    # 5. One collapsed "Advanced" group for raw SSH fields, name/address, and graph queue picker.
    children.append(tree.divider(f"{base}-adv-div"))
    adv_label = _("Hide advanced") if advanced_open else _("Advanced")
    adv_icon = "close" if advanced_open else "settings"
    adv_btn = tree.add(
        f"{base}-adv-toggle",
        "Button",
        child=tree.icon_label(f"{base}-adv-toggle-lbl", adv_icon, adv_label),
        action=event(
            EDIT_SITE,
            {
                "token": tokens.mint(EDIT_SITE, site.id),
                "toggle_advanced": True,
                "values": bound(path),
            },
        ),
        variant="borderless",
    )
    children.append(adv_btn)
    if advanced_open:
        adv_rows: list[str] = []
        adv_rows += field_rows(
            tree, f"{base}-adv-site", _BASIC_ADV_FIELDS, f"{path}/site", errors, "site.", path, True
        )
        queues = [str(q) for q in cast(list[Any], snap.get("queues") or []) if q]
        if queues:
            queue_items: list[dict[str, str]] = [
                {"value": _QUEUE_NONE, "title": _("Choose per job")}
            ] + [{"value": q, "title": q} for q in queues]
            if site.defaults.queue and site.defaults.queue not in queues:
                queue_items.insert(1, {"value": site.defaults.queue, "title": site.defaults.queue})
            adv_rows.append(
                tree.add(
                    f"{base}-adv-queue",
                    PICKER,
                    label=_("Default queue"),
                    help=_("Optional default partition or queue from the resource graph."),
                    variant="select",
                    items=queue_items,
                    value=bound(f"{path}/site/queue"),
                )
            )
        ssh_form = forms.get("ssh")
        if ssh_form is not None and ssh_form.fields:
            adv_rows.append(tree.text(f"{base}-adv-ssh-head", _("SSH settings"), "h5"))
            adv_rows += field_rows(
                tree,
                f"{base}-adv-ssh",
                ssh_form.fields,
                f"{path}/adapters/ssh",
                errors,
                "adapters.ssh.",
                path,
                True,
            )
        children.append(tree.card(f"{base}-adv-card", tree.column(f"{base}-adv-col", adv_rows)))

    return tree.column(base, children)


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
    state: TabState | None = None,
) -> str:
    """Add one endpoint's edit form and return its id; ``facts`` go under its heading.

    ``in_dialog`` leaves out the heading and the buttons, which the dialog holds.
    Edit shows only saved state and never triggers a live network check.
    """
    if in_dialog and rich:
        return _edit_dialog_form(tree, site, forms, tokens, errors, pending, view, state)
    base = f"e-{site.id}"
    path = f"/drafts/{site.id}"
    children: list[str] = (
        [] if in_dialog else [tree.text(f"{base}-title", f"Edit {site.title}", "h4")]
    )
    children += facts
    if view is not None:
        summary = saved_sign_in_summary(
            site,
            held_signed_in=view.held_signed_in,
            snapshot=view.facts,
            identity_state=view.identity,
        )
        children.append(
            tree.fact(
                f"{base}-saved-signin",
                _("Sign-in"),
                summary,
                description=last_tested_tooltip(sign_in_tested_at(site, view.facts)),
            )
        )
    children += form_error(tree, base, errors)
    children += field_rows(
        tree, f"{base}-s", EDIT_FIELDS, f"{path}/site", errors, "site.", path, rich
    )
    children.append(tree.text(f"{base}-ways", _("Connection protocol"), "h5"))
    tabs: list[dict[str, Any]] = []
    for name in _edit_order(site, forms, pending):
        adapter_form = forms.get(name)
        if adapter_form is None:
            continue
        tab_base = f"{base}-a-{name}"
        adapter_path = f"{path}/adapters/{name}"
        rows = field_rows(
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
        rows.append(tree.fact(f"{base}-policy", _("Security"), security_name(site.policy)))
    if view.reviewed is not None and site.policy == "guarded":
        rows.append(tree.fact(f"{base}-reviewed", _("Reviewed packages"), str(view.reviewed)))
    defaults = site.defaults
    if fields:
        rows.append(tree.fact(f"{base}-spend", _("Spending"), spend_text(site.spend.ask)))
        account = defaults.account or str(site.config.get("account") or "").strip()
        if account:
            rows.append(tree.fact(f"{base}-account", _("Allocation"), account))
        if defaults.queue:
            rows.append(tree.fact(f"{base}-queue", _("Default queue"), defaults.queue))
    if defaults.duration is not None:
        rows.append(
            tree.fact(f"{base}-duration", _("Default duration"), duration_text(defaults.duration))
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
