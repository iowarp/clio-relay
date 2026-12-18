"""What the add dialog's draft stands for: the site it would add, and what testing it found.

The dialog has three tabs. Catalog picks a site the catalog knows and one of its
protocols. Saved picks a computer the person can already reach: an SSH host
saved in CLIO, a host in ``~/.ssh/config``, or an endpoint they removed. Your
own takes a name, an address and a protocol. Each builds one
:class:`~clio_relay.sites.models.SiteEntry` here, which the dialog tests and
then saves through the site store.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

from pydantic import ValidationError

from clio_relay import catalog
from clio_relay.adapters import registry
from clio_relay.adapters.base import SiteInfo
from clio_relay.adapters.registry import OFFERED_PROTOCOLS
from clio_relay.adapters.ssh import hosts as ssh_hosts
from clio_relay.catalog import CatalogSite
from clio_relay.jobs.refusals import Refusal
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface.a2ui import saved
from clio_relay.surface.a2ui.forms import Field, Form, FormError, parse
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.site_details import ALLOC_NONE, ALLOC_OTHER
from clio_relay.surface.a2ui.surfaces import (
    ADD_TABS,
    NAME,
    POLICY,
    SPEND,
    SPEND_LIMIT_FIELD,
    protocol_name,
    protocol_order,
    scheduler_name,
    scrub_draft_secrets,
)
from clio_relay.surface.a2ui.values import as_dict, located, site_values

CATALOG_TAB, SAVED_TAB, OWN_TAB = ADD_TABS
STEP_COMPUTER = 0
STEP_PROTOCOL = 1
STEP_TEST = 2
STEP_SAVE = 3
SAVE_FIELDS = (NAME, POLICY, SPEND, SPEND_LIMIT_FIELD)
OWN_FIELDS = (
    Field("name", "Name", "text", required=True),
    Field("address", "Address", "text", help="A host name or an IP address"),
)
SAVED_HOST = "host:"
CLIO_HOST = "clio:"
REMOVED = "removed:"

# Real credential inputs shown on Step 2 for each protocol, beyond required/asked fields.
_EXTRA_SHOWN: dict[str, tuple[str, ...]] = {
    "ssh": ("ssh_profile", "identity_file", "askpass"),
    "globus": ("endpoint", "collection"),
    "tapis": ("tenant_id", "base_url", "system_id"),
    "iri": ("base_url", "resource_id"),
    "worker": ("ssh_profile", "link_mode", "rendezvous"),
}


def remote_protocols(forms: dict[str, Form], *, include_local: bool = False) -> list[str]:
    """Return protocols offered for new sites, in the confirmed tab order."""
    names = [name for name in OFFERED_PROTOCOLS if name in forms and forms[name].listed]
    if include_local and "local" in forms and forms["local"].listed and "local" not in names:
        names.append("local")
    return protocol_order(names)


_ID = re.compile(r"[^a-z0-9_-]+")


def slug(text: str) -> str:
    """Return an endpoint id made from a name: lowercase letters, digits, - and _."""
    found = _ID.sub("-", text.strip().lower()).strip("-_")
    return found or "endpoint"


def free_id(base: str, taken: Iterable[str]) -> str:
    """Return ``base``, or ``base-2`` and so on when an endpoint already has it."""
    used = set(taken)
    if base not in used:
        return base
    number = 2
    while f"{base}-{number}" in used:
        number += 1
    return f"{base}-{number}"


def shown_fields(form: Form | None) -> tuple[Field, ...]:
    """Return the settings Step 2 asks for: required, ASK_WHEN_ADDED, and credential fields."""
    if form is None:
        return ()
    extra = set(_EXTRA_SHOWN.get(form.adapter, ()))
    return tuple(item for item in form.fields if item.required or item.asked or item.key in extra)


def draft_key(add: dict[str, Any]) -> str:
    """Return what a test was run on, so a change after it asks for a new test.

    Write-only secrets are left out: the saved draft drops them, and a key that counted
    them would never match the draft read back, so Save would stay off.
    """
    add = scrub_draft_secrets(add)
    if "step" in add or "address" in add:
        protocol = str(add.get("protocol") or "ssh")
        picked = {
            "address": str(add.get("address") or "").strip(),
            "site": add.get("site") or None,
            "saved": add.get("saved") or None,
            "protocol": protocol,
            "config": as_dict(as_dict(add.get("config")).get(protocol)),
        }
        text = json.dumps(picked, sort_keys=True, default=str)
        return hashlib.sha256(text.encode()).hexdigest()[:16]
    tab = str(add.get("tab") or CATALOG_TAB)
    protocol = _protocol(add)
    picked = {
        "tab": tab,
        "site": add.get("site") if tab == CATALOG_TAB else None,
        "saved": add.get("saved") if tab == SAVED_TAB else None,
        "protocol": protocol,
        "own": as_dict(add.get("own")) if tab == OWN_TAB else None,
        "config": as_dict(as_dict(add.get("config")).get(protocol)),
    }
    text = json.dumps(picked, sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _protocol(add: dict[str, Any]) -> str:
    tab = str(add.get("tab") or CATALOG_TAB)
    if tab == OWN_TAB:
        return str(add.get("ownProtocol") or "")
    if tab == SAVED_TAB:
        return str(add.get("savedProtocol") or "")
    return str(add.get("protocol") or "")


def _norm_place(value: str | None) -> str:
    return value.strip().lower().rstrip(".") if value else ""


def _site_places(entry: SiteEntry) -> tuple[set[str], set[str]]:
    """Return ``(places, adapters)`` a saved site reaches across its adapter and alternatives."""
    places: set[str] = set()
    adapters: set[str] = {entry.adapter, *entry.alternatives}
    for adapter, config in ((entry.adapter, entry.config), *entry.alternatives.items()):
        reach = registry.reaches(adapter, config)
        if reach is not None:
            place = _norm_place(reach.host)
            if place:
                places.add(place)
        if adapter in SSH_REACHED:
            profile = str(config.get("ssh_profile") or "").strip()
            if profile:
                places.add(_norm_place(profile))
    return places, adapters


def _catalog_places(group: CatalogSite) -> tuple[set[str], set[str], set[str]]:
    """Return ``(places, ids, adapters)`` that identify a catalog site across all its ways."""
    places: set[str] = set()
    ids: set[str] = {group.id.lower()}
    adapters: set[str] = set()
    address = _norm_place(group.address)
    if address:
        places.add(address)
    for way in group.ways:
        ids.add(way.entry.lower())
        adapters.add(way.adapter)
        try:
            entry = catalog.site(way.entry)
        except Refusal:
            continue
        entry_address = _norm_place(entry.address)
        if entry_address:
            places.add(entry_address)
        for adapter, config in ((entry.adapter, entry.config), *entry.alternatives.items()):
            reach = registry.reaches(adapter, config)
            if reach is not None:
                place = _norm_place(reach.host)
                if place:
                    places.add(place)
    return places, ids, adapters


def catalog_matches(
    sites: Iterable[CatalogSite], saved_sites: Iterable[SiteEntry]
) -> dict[str, SiteEntry]:
    """Map each catalog site id to an already-saved site that reaches it, if any.

    Matches across every adapter and protocol via ``registry.reaches``, normalized
    hostnames/addresses, ``local`` adapter identity, or catalog site ids.
    """
    saved_list = list(saved_sites)
    if not saved_list:
        return {}
    indexed = [(entry, *_site_places(entry)) for entry in saved_list]
    matched: dict[str, SiteEntry] = {}
    for group in sites:
        places, ids, adapters = _catalog_places(group)
        found = next(
            (
                entry
                for entry, entry_places, entry_adapters in indexed
                if (places and not places.isdisjoint(entry_places))
                or ("local" in adapters and "local" in entry_adapters)
                or entry.id.lower() in ids
            ),
            None,
        )
        if found is not None:
            matched[group.id] = found
    return matched


@dataclass(frozen=True)
class SavedItem:
    """One computer the Saved tab offers."""

    key: str
    title: str
    subtitle: str | None
    group: str
    adapter: str
    host: saved.SshHost | None = None
    removed: dict[str, Any] | None = None
    # When a removed endpoint was removed, in words ("removed today").
    status: str | None = None


# The Saved tab's groups, in order: what CLIO saved, the person's own file, removed endpoints.
CLIO_GROUP = "Saved here"
CONFIG_GROUP = "From ~/.ssh/config"
REMOVED_GROUP = "Removed sites"


def _when(at: str, now: datetime) -> str:
    try:
        then = datetime.fromisoformat(at)
    except ValueError:
        return _("removed earlier")
    if then.tzinfo is None:
        then = then.replace(tzinfo=UTC)
    days = (now.date() - then.astimezone(now.tzinfo).date()).days
    if days <= 0:
        return _("removed today")
    if days == 1:
        return _("removed yesterday")
    return _("removed on {date}", date=then.date().isoformat())


def saved_items(
    removed: list[dict[str, Any]],
    taken: Iterable[str],
    environ: dict[str, str] | None = None,
    now: datetime | None = None,
) -> list[SavedItem]:
    """Return the Saved tab: CLIO's SSH hosts, then ``~/.ssh/config``'s, then removed endpoints.

    A host an endpoint already reaches by its alias is left out.
    """
    used = set(taken)
    mine, others = saved.known_hosts(environ)
    items: list[SavedItem] = []
    for prefix, group, hosts in (
        (CLIO_HOST, _(CLIO_GROUP), mine),
        (SAVED_HOST, _(CONFIG_GROUP), others),
    ):
        for host in hosts:
            if host.alias in used:
                continue
            where = host.hostname
            if where and host.user:
                where = f"{host.user}@{where}"
            items.append(SavedItem(prefix + host.alias, host.alias, where, group, "ssh", host=host))
    moment = now or datetime.now(UTC)
    for index, item in enumerate(removed):
        entry = as_dict(item.get("entry"))
        site_id = str(entry.get("id") or "")
        if not site_id or site_id in used:
            continue
        adapter = str(entry.get("adapter") or "")
        title = str(entry.get("name") or site_id)
        when = _when(str(item.get("at") or ""), moment)
        subtitle = f"{protocol_name(adapter)}, {when}"
        items.append(
            SavedItem(
                f"{REMOVED}{index}",
                title,
                subtitle,
                _(REMOVED_GROUP),
                adapter,
                removed=entry,
                status=when,
            )
        )
    return items


@dataclass
class Built:
    """The site a draft would add, what to show about it, and what was wrong with it."""

    entry: SiteEntry | None
    errors: dict[str, str]
    facts: list[tuple[str, str]]
    title: str = ""
    address: str | None = None


def _config(
    form: Form | None, base: dict[str, Any], raw: dict[str, Any], errors: dict[str, str]
) -> dict[str, Any]:
    fields = shown_fields(form)
    try:
        typed = parse(fields, raw)
    except FormError as exc:
        errors[f"config.{form.adapter if form else ''}.{exc.key}"] = str(exc)
        return base
    for item in fields:
        if raw.get(item.key) in (None, "") and item.key in base:
            continue
        if item.key in typed:
            continue
        if item.required:
            errors[f"config.{form.adapter if form else ''}.{item.key}"] = _(
                "Enter {label}", label=_(item.label).lower()
            )
    return base | typed


SSH_REACHED = ("ssh", "worker")
"""Protocols that reach a site through one of the person's own ssh hosts."""


def own_alias(
    address: str | None,
    environ: dict[str, str] | None = None,
    *,
    names: Iterable[str] = (),
) -> str | None:
    """Return the person's ssh host for ``address``: an alias whose HostName it is.

    The catalog names a facility's address, never a person's alias, so an alias in
    ``~/.ssh/config`` (or CLIO's saved hosts) that connects there is used for it.
    When several do, the choice is the same every time: CLIO's saved hosts first;
    then an alias that is the site's own name (one of ``names``, such as its id,
    or the address's first label); then one ssh reaches directly over one that
    needs a ``ProxyCommand``, a local program that may not run on this computer;
    then file order.
    """
    if not address:
        return None
    wanted = address.strip().lower().rstrip(".")
    try:
        clio, others = saved.known_hosts(environ)
    except OSError:
        return None
    own = {name.strip().lower() for name in (*names, wanted.partition(".")[0]) if name.strip()}
    found = [
        (group, host)
        for group, listed in enumerate((clio, others))
        for host in listed
        if (host.hostname or host.alias).strip().lower().rstrip(".") == wanted
    ]
    if not found:
        return None
    _, best = min(
        found,
        key=lambda item: (item[0], item[1].alias.lower() not in own, item[1].proxy),
    )
    return best.alias


def with_alias(adapter: str, config: dict[str, Any], alias: str | None) -> dict[str, Any]:
    """Return ``config`` with ``alias`` as its ssh host where the protocol needs one."""
    if not alias:
        return config
    if adapter in SSH_REACHED and not config.get("ssh_profile"):
        return config | {"ssh_profile": alias}
    start = as_dict(config.get("start"))
    if start:
        inner = as_dict(start.get("config"))
        filled = with_alias(str(start.get("adapter") or ""), inner, alias)
        if filled is not inner:
            return config | {"start": start | {"config": filled}}
    return config


def reaches(entry: SiteEntry | None) -> list[dict[str, Any]]:
    """Return where testing ``entry`` connects, for its button's ``reaches`` (``host``, ``port``).

    CLIO lets these connections through without asking, because the person picked this
    computer and pressed the button. Only a site reached through the person's ssh host
    declares them; any other site's connections still ask.
    """
    if entry is None:
        return []
    adapter, config = entry.adapter, as_dict(entry.config)
    while adapter not in SSH_REACHED:
        start = as_dict(config.get("start"))
        if not start:
            return []
        adapter, config = str(start.get("adapter") or ""), as_dict(start.get("config"))
    alias = str(config.get("ssh_profile") or "").strip()
    if not alias:
        return []
    file = config.get("ssh_config")
    try:
        found = ssh_hosts.reaches(alias, str(file) if file else None)
    except (OSError, ValueError):
        return []
    return [{"host": host, "port": port} for host, port in found]


def _reach(found: ssh_hosts.Destination) -> str:
    """Return where a saved host connects, as ssh reads the config: ``me@lab, port 2222``."""
    where = f"{found.user}@{found.host}"
    if found.port != 22:
        where = _("{where}, port {port}", where=where, port=found.port)
    if found.jump:
        where = _("{where}, through {jump}", where=where, jump=", ".join(found.jump))
    elif found.proxy:
        where = _("{where}, through a proxy command", where=where)
    return where


def _detail(adapter: str, config: dict[str, Any]) -> str:
    """Return what the summary says after a protocol's name: ``SSH, host ares``."""
    name = protocol_name(adapter)
    host = config.get("ssh_profile")
    if adapter in ("ssh", "worker") and host:
        return _("{protocol}, host {host}", protocol=name, host=host)
    tenant = config.get("tenant_id")
    if adapter == "tapis" and tenant:
        return _("{protocol}, {tenant} tenant", protocol=name, tenant=str(tenant).upper())
    return name


def _chosen_account(save: dict[str, Any]) -> str | None:
    """Resolve the unified Allocation picker value (found account, none, or custom text)."""
    raw: Any = save.get("account")
    if isinstance(raw, list):
        items = cast(list[Any], raw)
        picked = str(items[0] if items else "").strip()
    else:
        picked = str(raw or "").strip()
    if not picked or picked == ALLOC_NONE:
        return None
    if picked == ALLOC_OTHER:
        other = str(save.get("account_other") or "").strip()
        return other or None
    return picked


def _changes(
    add: dict[str, Any], final: bool, errors: dict[str, str], adapter: str = ""
) -> tuple[dict[str, Any], str | None]:
    """Return ``(changes, account)`` from the Save step once a test has passed."""
    if not final:
        return {}, None
    save = as_dict(add.get("save"))
    values = site_values(SAVE_FIELDS, save, errors)
    changes: dict[str, Any] = {}
    if values.get("name"):
        changes["name"] = values["name"]
    if values.get("policy"):
        changes["policy"] = values["policy"]
    if values.get("spend") is not None:
        changes["spend"] = {"ask": values["spend"]}
    account = _chosen_account(save)
    if account:
        changes["defaults"] = {"account": account}
    del adapter
    return changes, account


def _build_unified(
    add: dict[str, Any],
    store: SiteStore,
    forms: dict[str, Form],
    removed: list[dict[str, Any]],
    *,
    final: bool,
    sites: list[CatalogSite] | None,
    environ: dict[str, str] | None,
) -> Built:
    """Build a ``SiteEntry`` for the 4-step Add site draft."""
    errors: dict[str, str] = {}
    try:
        taken = [site.id for site in store.list()]
    except Refusal:
        taken = []
    address = str(add.get("address") or "").strip()
    catalog_id = str(add.get("site") or "").strip()
    saved_key = str(add.get("saved") or "").strip()
    protocol = str(add.get("protocol") or "ssh").strip()
    config_drafts = as_dict(add.get("config"))
    changes, account = _changes(add, final, errors, protocol)

    catalog_list = sites if sites is not None else catalog.grouped()
    group = next((item for item in catalog_list if item.id == catalog_id), None)
    if group is None and address:
        wanted = _norm_place(address.rpartition("@")[-1])
        group = next(
            (item for item in catalog_list if _norm_place(item.address) == wanted),
            None,
        )

    saved_item: SavedItem | None = None
    if saved_key:
        saved_item = next(
            (item for item in saved_items(removed, taken, environ) if item.key == saved_key),
            None,
        )

    if not address and group is None and saved_item is None:
        return Built(None, {"add.address": _("Enter a cluster address or pick a facility")}, [])
    if protocol not in forms:
        return Built(None, {"add.protocol": _("Choose a connection protocol")}, [])

    # Determine base config, title, and address from catalog or ~/.ssh/config item if present.
    base_config: dict[str, Any] = {}
    alternatives: dict[str, dict[str, Any]] = {}
    title = ""
    resolved_address: str | None = address or None
    source_entry = None
    reached: ssh_hosts.Destination | None = None

    if saved_item is not None and saved_item.removed is not None and protocol == saved_item.adapter:
        raw_removed = dict(saved_item.removed)
        base_config = as_dict(raw_removed.get("config"))
        title = str(raw_removed.get("name") or saved_item.title)
        resolved_address = str(raw_removed.get("address") or "") or resolved_address
    elif group is not None:
        title = group.name
        resolved_address = resolved_address or group.address
        matching_way = next((way for way in group.ways if way.adapter == protocol), None)
        if matching_way is not None:
            source_entry = catalog.site(matching_way.entry)
            listed = source_entry.to_site(None, protocol)
            alias = own_alias(resolved_address, environ, names=(group.id, group.name))
            base_config = with_alias(protocol, listed.config, alias)
            alternatives = dict(listed.alternatives)
        elif protocol in SSH_REACHED:
            alias = own_alias(resolved_address, environ, names=(group.id, group.name))
            if alias or resolved_address:
                base_config = {"ssh_profile": alias or resolved_address}
    elif saved_item is not None and saved_item.host is not None:
        host = saved_item.host
        title = host.alias
        if protocol in SSH_REACHED:
            base_config = {"ssh_profile": host.alias}
            file = saved.saved_file(environ)
            if saved_item.key.startswith(CLIO_HOST) and file is not None:
                base_config["ssh_config"] = str(file)
            try:
                reached = ssh_hosts.resolve(host.alias, base_config.get("ssh_config"))
                resolved_address = reached.host
            except (OSError, ValueError):
                resolved_address = host.hostname or host.alias
        else:
            resolved_address = host.hostname or host.alias
    else:
        host_part = address.rpartition("@")[-1]
        title = host_part.split(".")[0] or address
        if protocol in SSH_REACHED:
            alias = own_alias(host_part, environ, names=(title,))
            base_config = {"ssh_profile": alias or address}

    config = _config(forms.get(protocol), base_config, as_dict(config_drafts.get(protocol)), errors)
    if protocol == "ssh":
        if add.get("detected_interactive"):
            config = config | {"interactive_sign_in": True}
        if account:
            config = config | {"account": account}

    facts: list[tuple[str, str]] = [
        (
            _("Computer"),
            ", ".join(dict.fromkeys(part for part in (title, resolved_address) if part)),
        ),
        (_("Protocol"), _detail(protocol, config)),
    ]
    if reached is not None:
        facts.append((_("Connects to"), _reach(reached)))
    if errors:
        return Built(None, errors, facts, title, resolved_address)

    if source_entry is not None and group is not None:
        chosen_alias = (
            str(config.get("ssh_profile") or "").strip() if protocol in SSH_REACHED else ""
        ) or own_alias(resolved_address, environ, names=(group.id, group.name))
        others = {
            name: with_alias(name, other, chosen_alias) for name, other in alternatives.items()
        }
        merged_changes: dict[str, Any] = {"config": config, "name": title}
        if others:
            merged_changes["alternatives"] = others
        merged_changes |= changes
        site_id = free_id(group.id, taken)
        try:
            entry = store.from_catalog(source_entry, site_id, protocol, merged_changes)
        except (ValidationError, Refusal) as exc:
            return Built(None, _refused(exc), facts, title, resolved_address)
        return Built(entry, {}, facts, entry.title, entry.address)

    base_id = group.id if group is not None else slug(title or resolved_address or "site")
    raw: dict[str, Any] = {
        "id": free_id(base_id, taken),
        "name": title or resolved_address or base_id,
        "address": resolved_address,
        "adapter": protocol,
        "config": config,
    } | changes
    return _validated(raw, store, facts)


def build(
    add: dict[str, Any],
    store: SiteStore,
    forms: dict[str, Form],
    removed: list[dict[str, Any]],
    *,
    final: bool = False,
    sites: list[CatalogSite] | None = None,
    environ: dict[str, str] | None = None,
) -> Built:
    """Return the site the add dialog's draft stands for.

    ``final`` reads the Save step's name, allocation, security and spending too.
    """
    if "step" in add or "address" in add:
        return _build_unified(add, store, forms, removed, final=final, sites=sites, environ=environ)
    tab = str(add.get("tab") or CATALOG_TAB)
    errors: dict[str, str] = {}
    try:
        taken = [site.id for site in store.list()]
    except Refusal:
        taken = []
    changes, account = _changes(add, final, errors)
    config_drafts = as_dict(add.get("config"))
    if tab == CATALOG_TAB:
        found = {site.id: site for site in (sites if sites is not None else catalog.grouped())}
        group = found.get(str(add.get("site") or ""))
        if group is None:
            return Built(None, {"add.site": _("Choose a site")}, [])
        way = group.way(str(add.get("protocol") or "") or None)
        source = catalog.site(way.entry)
        listed = source.to_site(None, way.adapter)
        alias = own_alias(group.address, environ, names=(group.id, group.name))
        base = with_alias(way.adapter, listed.config, alias)
        config = _config(
            forms.get(way.adapter), base, as_dict(config_drafts.get(way.adapter)), errors
        )
        if way.adapter == "ssh" and account:
            config = config | {"account": account}
        # Carry the SSH host the person actually chose (and tested) to SSH-reached alternatives,
        # not the initial ~/.ssh/config prefill guess.
        chosen_alias = (
            str(config.get("ssh_profile") or "").strip() if way.adapter in SSH_REACHED else ""
        ) or alias
        others = {
            name: with_alias(name, other, chosen_alias)
            for name, other in listed.alternatives.items()
        }
        if others != listed.alternatives:
            changes = {"alternatives": others} | changes
        facts = [
            (
                _("Site"),
                ", ".join(dict.fromkeys(part for part in (group.name, group.address) if part)),
            ),
            (_("Protocol"), _detail(way.adapter, config)),
        ]
        if errors:
            return Built(None, errors, facts, group.name, group.address)
        site_id = free_id(group.id, taken)
        try:
            entry = store.from_catalog(
                source,
                site_id,
                way.adapter,
                {"config": config, "name": group.name} | changes,
            )
        except (ValidationError, Refusal) as exc:
            return Built(None, _refused(exc), facts, group.name, group.address)
        return Built(entry, {}, facts, entry.title, entry.address)
    if tab == SAVED_TAB:
        items = {item.key: item for item in saved_items(removed, taken, environ)}
        item = items.get(str(add.get("saved") or ""))
        if item is None:
            return Built(None, {"add.saved": _("Choose a computer")}, [])
        if item.removed is not None:
            raw = item.removed | changes
            reached = None
        else:
            host = item.host
            assert host is not None
            config: dict[str, Any] = {"ssh_profile": host.alias}
            if account:
                config["account"] = account
            file = saved.saved_file(environ)
            if item.key.startswith(CLIO_HOST) and file is not None:
                config["ssh_config"] = str(file)
            reached = ssh_hosts.resolve(host.alias, config.get("ssh_config"))
            adapter = str(add.get("savedProtocol") or item.adapter or "ssh")
            raw = {
                "id": free_id(slug(host.alias), taken),
                "name": host.alias,
                "address": reached.host,
                "adapter": adapter,
                "config": config,
            } | changes
        facts = [
            (_("Computer"), item.title),
            (
                _("Protocol"),
                _detail(str(raw.get("adapter") or item.adapter), as_dict(raw.get("config"))),
            ),
        ]
        if reached is not None:
            facts.append((_("Connects to"), _reach(reached)))
        return _validated(raw, store, facts)
    own = as_dict(add.get("own"))
    name = str(own.get("name") or "").strip()
    address = str(own.get("address") or "").strip() or None
    adapter = str(add.get("ownProtocol") or "")
    if not name:
        errors["own.name"] = _("Enter a name")
    if adapter not in forms:
        errors["add.ownProtocol"] = _("Choose a protocol")
    config = _config(forms.get(adapter), {}, as_dict(config_drafts.get(adapter)), errors)
    if adapter == "ssh" and account:
        config = config | {"account": account}
    facts = [
        (_("Computer"), ", ".join(dict.fromkeys(part for part in (name, address) if part))),
        (_("Protocol"), _detail(adapter, config) if adapter else ""),
    ]
    if errors:
        return Built(None, errors, facts, name, address)
    raw = {
        "id": free_id(slug(name), taken),
        "name": name,
        "address": address,
        "adapter": adapter,
        "config": config,
    } | changes
    return _validated(raw, store, facts)


def _validated(raw: dict[str, Any], store: SiteStore, facts: list[tuple[str, str]]) -> Built:
    defaults = store.defaults()
    raw.setdefault("policy", defaults.policy)
    raw.setdefault("spend", {"ask": defaults.spend})
    try:
        entry = SiteEntry.model_validate(raw)
    except ValidationError as exc:
        return Built(None, _refused(exc), facts, str(raw.get("name") or ""))
    return Built(entry, {}, facts, entry.title, entry.address)


def _refused(exc: ValidationError | Refusal) -> dict[str, str]:
    if isinstance(exc, Refusal):
        found = located(exc.data.get("errors"), "config.", set())
        return found or {"add": exc.message}
    found = located(exc.errors(include_url=False), "config.", set())
    return found or {"add": _("Cannot use these cluster connection settings")}


def ready_line(title: str, adapter: str, info: SiteInfo | None, seconds: float) -> str:
    """Return a passed test's line: ``Reached Ares over SSH: Slurm, 4 partitions, 1.1 s``."""
    parts: list[str] = []
    scheduler = scheduler_name(info.scheduler) if info is not None else None
    if scheduler:
        parts.append(scheduler)
    if info is not None and info.partitions:
        count = len(info.partitions)
        parts.append(_("1 partition") if count == 1 else _("{n} partitions", n=count))
    parts.append(_("{seconds} s", seconds=f"{seconds:.1f}"))
    return _(
        "Reached {site} over {protocol}: {facts}",
        site=title,
        protocol=protocol_name(adapter),
        facts=", ".join(parts),
    )


def removed_record(entry: SiteEntry, now: datetime | None = None) -> dict[str, Any]:
    """Return what the Saved tab keeps of a removed endpoint."""
    moment = now or datetime.now(UTC)
    return {"entry": entry.model_dump(mode="json", exclude_none=True), "at": moment.isoformat()}
