"""The add dialog's Saved tab: computers the person can already reach (RL32).

A reader on clio-schemas 0.9.1 or newer gets them as a table picker: columns,
the CLIO and ``~/.ssh/config`` groups (the second starts collapsed), and filters.
An older reader gets the plain list it validates.
"""

from __future__ import annotations

from typing import Any

from clio_relay.surface.a2ui.components import PICKER, Tree
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.newsite import (
    CLIO_GROUP,
    CONFIG_GROUP,
    REMOVED_GROUP,
    SAVED_TAB,
    SavedItem,
)
from clio_relay.surface.a2ui.surfaces import protocol_label

# Where each group's computers are changed; CLIO never writes ~/.ssh/config.
_GROUP_NOTES = {
    CLIO_GROUP: "Change these in the saved hosts list",
    CONFIG_GROUP: "Change these in ~/.ssh/config",
}


def _saved_cells(item: SavedItem) -> dict[str, str]:
    """Return one Saved row's cells: user, address (port and jump), protocol, key file, status."""
    cells = {"protocol": protocol_label(item.adapter)}
    host = item.host
    if host is not None:
        where = host.hostname or host.alias
        if host.port and host.port != 22:
            where = f"{where}:{host.port}"
        if host.jump:
            where = _("{host} via {jump}", host=where, jump=host.jump)
        elif host.proxy:
            where = _("{host} through a proxy command", host=where)
        cells["address"] = where
        if host.user:
            cells["user"] = host.user
        if host.key:
            cells["key"] = host.key
    elif item.removed is not None and item.removed.get("address"):
        cells["address"] = str(item.removed["address"])
    if item.status:
        cells["status"] = item.status
    return cells


def _saved_table(saved: list[SavedItem]) -> dict[str, Any]:
    """Return the Saved picker's table props: columns, grouped rows, filters."""
    columns: list[dict[str, Any]] = [
        {"id": "user", "title": _("User"), "filter": True},
        {"id": "address", "title": _("Address")},
        {"id": "protocol", "title": _("Protocol"), "filter": True},
        {"id": "key", "title": _("Key"), "filter": True},
    ]
    if any(item.status for item in saved):
        columns.append({"id": "status", "title": _("Status")})
    present = {item.group for item in saved}
    groups: list[dict[str, Any]] = []
    for name in (CLIO_GROUP, REMOVED_GROUP, CONFIG_GROUP):
        title = _(name)
        if title not in present:
            continue
        group: dict[str, Any] = {"title": title}
        if name in _GROUP_NOTES:
            group["note"] = _(_GROUP_NOTES[name])
        if name == CONFIG_GROUP:
            group["collapsed"] = True
        groups.append(group)
    items = [
        {"value": item.key, "title": item.title, "group": item.group, "cells": _saved_cells(item)}
        for item in saved
    ]
    return {"variant": "table", "columns": columns, "groups": groups, "items": items}


def saved_tab(
    tree: Tree,
    saved: list[SavedItem],
    *,
    rich: bool,
    value: dict[str, Any],
    on_pick: dict[str, Any],
    error: str | None,
) -> str:
    """Add the Saved tab's column, with its picker, and return its id."""
    shown: dict[str, Any] = {
        "items": [
            {
                "value": item.key,
                "title": item.title,
                **({"subtitle": item.subtitle} if item.subtitle else {}),
                "chips": [protocol_label(item.adapter)],
                "group": item.group,
            }
            for item in saved
        ]
    }
    if rich:
        shown = _saved_table(saved)
    picker = tree.add(
        "add-saved-list",
        PICKER,
        label=_("Computer"),
        search=_("Search computers"),
        value=value,
        onPick=on_pick,
        empty=_(
            "Nothing saved yet. Saved SSH hosts, hosts in ~/.ssh/config and sites you remove "
            "show here."
        ),
        error=error,
        **shown,
    )
    return tree.column(SAVED_TAB, [picker])


def ssh_config_picker(
    saved: list[SavedItem],
    *,
    rich: bool,
    hidden_note: str | None = None,
) -> dict[str, Any]:
    """Return picker props for the Compute page's ``From ~/.ssh/config`` section."""
    shown: dict[str, Any] = {
        "items": [
            {
                "value": item.key,
                "title": item.title,
                **({"subtitle": item.subtitle} if item.subtitle else {}),
                "chips": [protocol_label(item.adapter)],
                "group": item.group,
            }
            for item in saved
        ]
    }
    if rich:
        table_props = _saved_table(saved)
        # Keep the main-page ~/.ssh/config hosts open so Set up is immediately clickable.
        for group in table_props.get("groups", []):
            group.pop("collapsed", None)
        shown = table_props
    props: dict[str, Any] = {
        "search": _("Search ~/.ssh/config"),
        "help": _("Hosts found in your ~/.ssh/config that are not yet added as sites."),
        "rowActionLabel": _("Set up"),
        **shown,
    }
    if hidden_note:
        props["hiddenNote"] = hidden_note
    return props


__all__ = ["saved_tab", "ssh_config_picker"]
