"""The page's other dialogs: editing an endpoint, and signing in."""

from __future__ import annotations

from typing import Any

from clio_relay.surface.a2ui.components import DIALOG, Tree, bound, event, open_url
from clio_relay.surface.a2ui.editform import edit_draft, edit_form, identity_rows, settings_rows
from clio_relay.surface.a2ui.forms import FORM_ERROR, Form, valid_map
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.surfaces import (
    CANCEL,
    CONNECT_SITE,
    SAVE_SITE,
    SIGN_IN_ANSWER,
    SIGN_IN_PATH,
    SiteView,
    TabState,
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
    """Add one endpoint's edit dialog: its facts, settings and protocols."""
    site = view.site
    base = f"s-{site.id}"
    facts = identity_rows(tree, base, view) + settings_rows(tree, base, view, fields=False)
    errors = state.errors.get(site.id, {})
    pending = state.pending.get(site.id, "")
    content = edit_form(
        tree, site, forms, tokens, errors, pending, facts, in_dialog=True, rich=rich
    )
    path = f"/drafts/{site.id}"
    status = errors.get(FORM_ERROR)
    return tree.add(
        "edit-dialog",
        DIALOG,
        title=_("Edit {name}", name=site.title),
        open=bound("/dialogs/edit"),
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
        **edit_draft(site, forms, state.pending.get(site.id, "")),
        "valid": valid_map(state.errors.get(site.id, {}), EDIT_ERROR_PREFIXES),
    }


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
                _("Relay could not finish signing in to {name}.", name=site.title),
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
