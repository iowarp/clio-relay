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
    CLIO_GROUP: "Change these on the CLIO hosts page",
    CONFIG_GROUP: "Change these in ~/.ssh/config",
}

DEFAULT_SAVED_SORT = "default"
SAVED_SORT_OPTIONS: tuple[tuple[str, str], ...] = (
    ("default", "Default order"),
    ("name", "Name (A–Z)"),
    ("name_desc", "Name (Z–A)"),
    ("address", "Address (A–Z)"),
    ("user", "User (A–Z)"),
    ("protocol", "Protocol (A–Z)"),
)


def _sorted_saved(saved: list[SavedItem], sort: str) -> list[SavedItem]:
    """Return ``saved`` ordered by ``sort`` (preserving order within each group)."""
    if sort == "name":
        return sorted(saved, key=lambda item: item.title.casefold())
    if sort == "name_desc":
        return sorted(saved, key=lambda item: item.title.casefold(), reverse=True)
    if sort == "address":
        return sorted(
            saved,
            key=lambda item: (
                not (addr := _saved_cells(item).get("address", "")),
                addr.casefold(),
                item.title.casefold(),
            ),
        )
    if sort == "user":
        return sorted(
            saved,
            key=lambda item: (
                not (user := _saved_cells(item).get("user", "")),
                user.casefold(),
                item.title.casefold(),
            ),
        )
    if sort == "protocol":
        return sorted(
            saved,
            key=lambda item: (
                protocol_label(item.adapter).casefold(),
                item.title.casefold(),
            ),
        )
    return list(saved)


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
    sort: str = DEFAULT_SAVED_SORT,
    sort_value: dict[str, Any] | None = None,
    on_sort: dict[str, Any] | None = None,
) -> str:
    """Add the Saved tab's column, with its sort control and picker, and return its id."""
    ordered = _sorted_saved(saved, sort)
    shown: dict[str, Any] = {
        "items": [
            {
                "value": item.key,
                "title": item.title,
                **({"subtitle": item.subtitle} if item.subtitle else {}),
                "chips": [protocol_label(item.adapter)],
                "group": item.group,
            }
            for item in ordered
        ]
    }
    if rich:
        shown = _saved_table(ordered)
    children: list[str] = []
    if ordered and sort_value is not None:
        children.append(
            tree.add(
                "add-saved-sort",
                PICKER,
                label=_("Sort by"),
                variant="select",
                items=[{"value": key, "title": _(title)} for key, title in SAVED_SORT_OPTIONS],
                value=sort_value,
                onPick=on_sort,
            )
        )
    picker = tree.add(
        "add-saved-list",
        PICKER,
        label=_("Computer"),
        search=_("Search computers"),
        value=value,
        onPick=on_pick,
        empty=_(
            "Nothing saved yet. SSH hosts you save in CLIO, hosts in ~/.ssh/config "
            "and endpoints you remove show here."
        ),
        error=error,
        **shown,
    )
    children.append(picker)
    return tree.column(SAVED_TAB, children)


def ssh_config_picker(saved: list[SavedItem], *, rich: bool) -> dict[str, Any]:
    """Return picker props for the Compute page's collapsed ``~/.ssh/config`` group."""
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
    return {
        "search": _("Search ~/.ssh/config"),
        "hint": _("Pick a host from ~/.ssh/config to test and add it as an endpoint."),
        **shown,
    }


__all__ = ["DEFAULT_SAVED_SORT", "SAVED_SORT_OPTIONS", "saved_tab", "ssh_config_picker"]
