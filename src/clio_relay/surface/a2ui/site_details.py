"""Saved site facts, plain-language resource graphs, skill views, allocations, and host merging.

Everything here works strictly from saved state and local files so Edit, Details,
Site skill, and Resource graph never block on a live network check.
"""

from __future__ import annotations

import contextlib
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from clio_relay import catalog
from clio_relay.adapters import registry
from clio_relay.adapters.base import SiteInfo
from clio_relay.adapters.ssh import hosts as ssh_hosts
from clio_relay.jobs.handles import utc_now
from clio_relay.jobs.records import write_json_atomic
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import skills as site_skills
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.i18n import current as current_locale
from clio_relay.surface.a2ui.surfaces import (
    SiteView,
    protocol_label,
    protocol_order,
    scheduler_name,
)
from clio_relay.surface.a2ui.values import as_dict
from clio_relay.surface.settings import RelayPaths

ALLOC_NONE = "__none__"
ALLOC_OTHER = "__other__"

_MONTHS_BY_LOCALE: dict[str, tuple[str, ...]] = {
    "en": ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"),
    "es": ("ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"),
    "el": ("Ιαν", "Φεβ", "Μαρ", "Απρ", "Μαΐ", "Ιουν", "Ιουλ", "Αυγ", "Σεπ", "Οκτ", "Νοε", "Δεκ"),
}

_DEFAULT_KEY_NAMES = ("id_ed25519", "id_ecdsa", "id_rsa", "id_dsa")


def _parse_moment(value: str | None) -> tuple[datetime, bool] | None:
    """Read an ISO date or timestamp; the flag says whether it carries a time of day."""
    if not value:
        return None
    text = value.strip()
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        if len(text) < 10:
            return None
        try:
            return datetime.fromisoformat(text[:10]), False
        except ValueError:
            return None
    return moment, len(text) > 10


def format_short_date(value: str | None) -> str | None:
    """Format an ISO date or timestamp in the active locale (e.g. ``Dec 18``, ``18 Δεκ``)."""
    parsed = _parse_moment(value)
    if parsed is None:
        return None
    moment = parsed[0]
    lang = current_locale()
    if lang == "ja":
        return f"{moment.month}月{moment.day}日"
    months = _MONTHS_BY_LOCALE.get(lang, _MONTHS_BY_LOCALE["en"])
    month = months[moment.month - 1]
    if lang in ("es", "el"):
        return f"{moment.day} {month}"
    return f"{month} {moment.day}"


def format_relative_time(value: str | None, now: datetime | None = None) -> str | None:
    """Say how long ago an ISO date or timestamp was, in the active locale ("1 hour ago").

    A bare date counts in days. Anything a month old or more reads as its short date.
    """
    parsed = _parse_moment(value)
    if parsed is None:
        return None
    moment, has_time = parsed
    current = now or datetime.now(UTC)
    if not has_time:
        days = (current.date() - moment.date()).days
    else:
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        seconds = max(0, int((current - moment).total_seconds()))
        if seconds < 60:
            return _("just now")
        if seconds < 3600:
            minutes = seconds // 60
            return _("1 minute ago") if minutes == 1 else _("{n} minutes ago", n=minutes)
        if seconds < 86400:
            hours = seconds // 3600
            return _("1 hour ago") if hours == 1 else _("{n} hours ago", n=hours)
        days = seconds // 86400
    if days <= 0:
        return _("today")
    if days == 1:
        return _("yesterday")
    if days < 30:
        return _("{n} days ago", n=days)
    return format_short_date(value)


def format_exact_time(value: str | None) -> str | None:
    """Format an ISO date or timestamp in full, in this computer's time zone and the locale."""
    parsed = _parse_moment(value)
    if parsed is None:
        return None
    moment, has_time = parsed
    if has_time:
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        moment = moment.astimezone()
    clock = f"{moment.hour:02d}:{moment.minute:02d}" if has_time else ""
    lang = current_locale()
    if lang == "ja":
        day = f"{moment.year}年{moment.month}月{moment.day}日"
        return f"{day} {clock}" if clock else day
    months = _MONTHS_BY_LOCALE.get(lang, _MONTHS_BY_LOCALE["en"])
    month = months[moment.month - 1]
    if lang in ("es", "el"):
        day = f"{moment.day} {month} {moment.year}"
    else:
        day = f"{month} {moment.day}, {moment.year}"
    return f"{day}, {clock}" if clock else day


def last_tested_tooltip(value: str | None) -> str | None:
    """Return the exact time behind a relative "tested ..." text, as its tooltip."""
    exact = format_exact_time(value)
    return _("Last tested {date}", date=exact) if exact else None


def sign_in_tested_at(site: SiteEntry, snapshot: dict[str, Any] | None) -> str | None:
    """Return when Test last checked how ``site`` signs in, as the saved ISO timestamp."""
    if site.adapter != "ssh":
        return None
    snap = snapshot or {}
    if site.config.get("interactive_sign_in"):
        return str(snap.get("interactive_sign_in_at") or snap.get("tested_at") or "") or None
    return str(snap.get("tested_at") or "") or None


def allocation_term(scheduler: str | None) -> str:
    """Return the scheduler-specific plain name for an allocation."""
    key = (scheduler or "").strip().lower()
    if key == "slurm":
        return _("Slurm account")
    if key == "pbs":
        return _("PBS project")
    if key == "lsf":
        return _("LSF project")
    if key == "cobalt":
        return _("Cobalt project")
    return _("Allocation")


def _inline_allocation_term(term: str) -> str:
    """Keep scheduler names capitalized inline while lowercasing generic 'Allocation'."""
    return term.lower() if term == _("Allocation") else term


def allocation_picker_items(
    accounts: Sequence[str],
    *,
    scheduler: str | None = None,
    tested_at: str | None = None,
    current: str | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """Return unified Allocation picker items and helper line for Save, Edit, and Details."""
    term = allocation_term(scheduler)
    when = format_relative_time(tested_at)
    seen: list[str] = []
    for item in accounts:
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.append(cleaned)
    items: list[dict[str, Any]] = []
    found_sub = (
        _("{term} found by Test {when}", term=term, when=when)
        if when
        else _("{term} found by Test", term=term)
    )
    for account in seen:
        items.append({"value": account, "title": account, "subtitle": found_sub})
    if current and current not in seen and current not in (ALLOC_NONE, ALLOC_OTHER):
        items.append(
            {
                "value": current,
                "title": current,
                "subtitle": _("Saved on this site"),
            }
        )
    items.append(
        {
            "value": ALLOC_NONE,
            "title": _("None, choose per job"),
            "subtitle": _("Optional; pick an allocation when submitting a job"),
        }
    )
    inline_term = _inline_allocation_term(term)
    items.append(
        {
            "value": ALLOC_OTHER,
            "title": _("Other…"),
            "subtitle": _("Type a {term} manually", term=inline_term),
        }
    )
    if seen and when:
        help_text = _("Found by Test {when}", when=when)
    elif seen:
        help_text = _("Found by Test")
    else:
        help_text = _("Optional {term}", term=inline_term)
    return items, help_text


# Recorded live-test ledger (never read from YAML claims)


def _tested_file(paths: RelayPaths) -> Path:
    return paths.state_dir / "a2ui" / "tested.json"


def recorded_live_tests(paths: RelayPaths) -> dict[tuple[str, str], str]:
    """Return ``{(catalog_site_id, adapter): tested_at}`` from recorded live tests only."""
    found: dict[tuple[str, str], str] = {}
    for entry in catalog.recorded_tests():
        found[(entry["site"].lower(), entry["adapter"].lower())] = entry.get("tested_at", "")
    path = _tested_file(paths)
    try:
        raw: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return found
    if isinstance(raw, list):
        for item in cast(list[Any], raw):
            if not isinstance(item, dict):
                continue
            item_dict = cast(dict[str, Any], item)
            site_id = item_dict.get("site")
            adapter = item_dict.get("adapter")
            if isinstance(site_id, str) and isinstance(adapter, str):
                found[(site_id.lower(), adapter.lower())] = str(item_dict.get("tested_at") or "")
    return found


def record_live_test(paths: RelayPaths, catalog_site_id: str, adapter: str) -> None:
    """Persist a verified live test for ``(catalog_site_id, adapter)``."""
    path = _tested_file(paths)
    existing: list[dict[str, str]] = []
    try:
        raw: object = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            for item in cast(list[Any], raw):
                if isinstance(item, dict):
                    item_dict = cast(dict[str, Any], item)
                    s_id = item_dict.get("site")
                    ad = item_dict.get("adapter")
                    if isinstance(s_id, str) and isinstance(ad, str):
                        existing.append(
                            {
                                "site": s_id,
                                "adapter": ad,
                                "tested_at": str(item_dict.get("tested_at") or ""),
                            }
                        )
    except (OSError, ValueError):
        existing = []
    key = (catalog_site_id.lower(), adapter.lower())
    now = utc_now().date().isoformat()
    updated = [row for row in existing if (row["site"].lower(), row["adapter"].lower()) != key]
    updated.append({"site": catalog_site_id.lower(), "adapter": adapter.lower(), "tested_at": now})
    with contextlib.suppress(OSError):
        write_json_atomic(path, updated)


# Saved per-site facts snapshot (resource graph, scheduler, allocations, 2FA detection)


def facts_file(paths: RelayPaths) -> Path:
    return paths.state_dir / "a2ui" / "site-facts.json"


def load_site_facts(paths: RelayPaths) -> dict[str, dict[str, Any]]:
    """Load saved per-site snapshots keyed by site id."""
    try:
        raw: object = json.loads(facts_file(paths).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {
        str(k): cast(dict[str, Any], v)
        for k, v in cast(dict[str, Any], raw).items()
        if isinstance(v, dict)
    }


def save_site_fact(paths: RelayPaths, site_id: str, update: dict[str, Any]) -> None:
    """Merge ``update`` into the saved snapshot for ``site_id``."""
    all_facts = load_site_facts(paths)
    current = dict(all_facts.get(site_id) or {})
    for key, value in update.items():
        if value is not None:
            current[key] = value
    all_facts[site_id] = current
    with contextlib.suppress(OSError):
        write_json_atomic(facts_file(paths), all_facts)


def snapshot_from_info(
    info: SiteInfo,
    *,
    tested_at: str | None = None,
    interactive_sign_in_at: str | None = None,
    ssh_key_used: str | None = None,
) -> dict[str, Any]:
    """Build a JSON-safe snapshot from a ``SiteInfo`` returned by Test or describe."""
    partitions: list[dict[str, Any]] = [
        {
            "name": part.name,
            "nodes": part.nodes,
            "cpus_per_node": part.cpus_per_node,
            "gpus_per_node": part.gpus_per_node,
            "memory_mb": part.memory_mb,
            "max_walltime_s": part.max_time_s,
            "default": part.default,
        }
        for part in info.partitions
    ]
    snap: dict[str, Any] = {
        "tested_at": tested_at or datetime.now(UTC).isoformat(),
        "adapter": info.adapter,
        "address": info.address,
        "scheduler": info.scheduler,
        "queues": list(info.queues),
        "partitions": partitions,
        "accounts": list(info.accounts),
        "facts": _json_safe(info.facts),
    }
    if interactive_sign_in_at:
        snap["interactive_sign_in_at"] = interactive_sign_in_at
    if ssh_key_used:
        snap["ssh_key_used"] = ssh_key_used
    return snap


def _json_safe(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value, default=str))
    except (TypeError, ValueError):
        return {}


# Plain-language Resource Graph builder (User Override #2)


def _format_partitions(partitions: list[dict[str, Any]], queues: list[str]) -> str | None:
    if partitions:
        parts: list[str] = []
        for item in partitions[:8]:
            name = str(item.get("name") or "")
            if not name:
                continue
            details: list[str] = []
            if item.get("nodes"):
                details.append(_("{n} nodes", n=item["nodes"]))
            if item.get("gpus_per_node"):
                details.append(_("{g} GPUs/node", g=item["gpus_per_node"]))
            parts.append(f"{name} ({', '.join(details)})" if details else name)
        if len(partitions) > 8:
            parts.append(_("+{more} more", more=len(partitions) - 8))
        return ", ".join(parts) if parts else None
    if queues:
        shown = ", ".join(queues[:8])
        if len(queues) > 8:
            shown += f", +{_('{more} more', more=len(queues) - 8)}"
        return shown
    return None


def _source_with_date(prefix: str, date_text: str | None) -> str:
    return f"{prefix}, {date_text}" if date_text else prefix


def resource_graph_groups(view: SiteView, snapshot: dict[str, Any] | None) -> dict[str, Any]:
    """Build ``clio.fact-groups.v1`` props with plain names first and technical terms second."""
    snap = snapshot or {}
    facts = as_dict(snap.get("facts"))
    rg = as_dict(facts.get("resource_graph"))
    date_text = format_relative_time(str(snap.get("tested_at") or ""))
    scheduler_raw = str(snap.get("scheduler") or "") or None
    sched_label = scheduler_name(scheduler_raw)
    raw_parts = snap.get("partitions")
    partitions: list[dict[str, Any]] = [
        cast(dict[str, Any], p)
        for p in (cast(list[Any], raw_parts) if isinstance(raw_parts, list) else [])
        if isinstance(p, dict)
    ]
    raw_queues = snap.get("queues")
    queues: list[str] = [
        str(q)
        for q in (cast(list[Any], raw_queues) if isinstance(raw_queues, list) else [])
        if str(q).strip()
    ]
    raw_accounts = snap.get("accounts")
    accounts: list[str] = [
        str(a)
        for a in (cast(list[Any], raw_accounts) if isinstance(raw_accounts, list) else [])
        if str(a).strip()
    ]

    # 1. Scheduler and queues
    sched_facts: list[dict[str, Any]] = []
    if sched_label:
        sched_facts.append(
            {
                "label": _("Batch scheduler"),
                "technical": _("scheduler"),
                "value": sched_label,
                "source": _source_with_date(_("Checked on the login node"), date_text),
                "sourceTone": "positive",
            }
        )
    else:
        sched_facts.append(
            {
                "label": _("Batch scheduler"),
                "technical": _("scheduler"),
                "value": _("Not measured yet. Test this site to check which scheduler it runs."),
                "source": _("Not checked yet"),
                "sourceTone": "muted",
            }
        )
    queue_summary = _format_partitions(partitions, queues)
    if queue_summary:
        sched_facts.append(
            {
                "label": _("Queues"),
                "technical": _("partitions"),
                "value": queue_summary,
                "source": _source_with_date(_("Asked the scheduler"), date_text),
                "sourceTone": "positive",
            }
        )
    else:
        sched_facts.append(
            {
                "label": _("Queues"),
                "technical": _("partitions"),
                "value": _("Not measured yet. Refresh from this site to query available queues."),
                "source": _("Not checked yet"),
                "sourceTone": "muted",
            }
        )
    term = allocation_term(scheduler_raw)
    if accounts:
        sched_facts.append(
            {
                "label": _("Allocations"),
                "technical": term,
                "value": ", ".join(accounts),
                "source": _source_with_date(_("Asked the scheduler"), date_text),
                "sourceTone": "positive",
            }
        )
    elif view.site.defaults.account:
        sched_facts.append(
            {
                "label": _("Allocations"),
                "technical": term,
                "value": view.site.defaults.account,
                "source": _("Saved site default"),
                "sourceTone": "neutral",
            }
        )
    else:
        sched_facts.append(
            {
                "label": _("Allocations"),
                "technical": term,
                "value": _(
                    "Not measured yet. Test this site to check your {term} list.",
                    term=_inline_allocation_term(term),
                ),
                "source": _("Not checked yet"),
                "sourceTone": "muted",
            }
        )

    # 2. Compute hardware & topology
    hw_facts: list[dict[str, Any]] = []
    compute_cores = as_dict(facts.get("compute_cores"))
    cpu_info = as_dict(facts.get("cpu"))
    cpu_parts: list[str] = []
    if cpu_info.get("cores"):
        cpu_parts.append(_("{n} cores per node", n=cpu_info["cores"]))
    elif compute_cores:
        per_part = [
            f"{name}: {as_dict(val).get('cores')} cores"
            for name, val in list(compute_cores.items())[:4]
            if isinstance(val, dict) and as_dict(val).get("cores")
        ]
        if per_part:
            cpu_parts.append(", ".join(per_part))
    if not cpu_parts and partitions:
        p_cpus = sorted({int(p["cpus_per_node"]) for p in partitions if p.get("cpus_per_node")})
        if p_cpus:
            cpu_parts.append(", ".join(_("{n} CPUs/node", n=c) for c in p_cpus[:4]))
    if cpu_parts:
        hw_facts.append(
            {
                "label": _("Processors per compute node"),
                "technical": _("CPU cores and topology"),
                "value": ", ".join(cpu_parts),
                "source": _source_with_date(_("Asked the scheduler"), date_text),
                "sourceTone": "positive",
            }
        )
    else:
        hw_facts.append(
            {
                "label": _("Processors per compute node"),
                "technical": _("CPU cores and topology"),
                "value": _(
                    "Not measured yet. Refresh from this site or run a compute-node hardware check."
                ),
                "source": _("Not measured yet"),
                "sourceTone": "muted",
            }
        )

    gpu_parts = [
        f"{p['name']}: {p['gpus_per_node']} GPUs/node"
        for p in partitions
        if p.get("gpus_per_node") and p.get("name")
    ]
    if gpu_parts:
        hw_facts.append(
            {
                "label": _("Graphics processors"),
                "technical": _("GPUs"),
                "value": ", ".join(gpu_parts[:6]),
                "source": _source_with_date(_("Asked the scheduler"), date_text),
                "sourceTone": "positive",
            }
        )
    else:
        hw_facts.append(
            {
                "label": _("Graphics processors"),
                "technical": _("GPUs"),
                "value": _(
                    "Not measured yet. Query GPU queues or run a compute-node check "
                    "to measure GPUs."
                ),
                "source": _("Not measured yet"),
                "sourceTone": "muted",
            }
        )

    node_facts = as_dict(rg.get("node_facts"))
    nodes_map = as_dict(node_facts.get("nodes"))
    if nodes_map:
        hw_facts.append(
            {
                "label": _("How memory and devices connect"),
                "technical": _("NUMA, PCIe"),
                "value": _("Recorded for {n} node(s) in the site resource graph", n=len(nodes_map)),
                "source": _("From site resource graph"),
                "sourceTone": "positive",
            }
        )
    else:
        hw_facts.append(
            {
                "label": _("How memory and devices connect"),
                "technical": _("NUMA, PCIe"),
                "value": _(
                    "Not measured yet. Run a compute-node hardware probe to measure memory and "
                    "device layout."
                ),
                "source": _("Not measured yet"),
                "sourceTone": "muted",
            }
        )

    # 3. Storage and high-speed networks
    io_facts: list[dict[str, Any]] = []
    net = as_dict(rg.get("net"))
    net_summary = _summarize_net(net)
    if net_summary:
        io_facts.append(
            {
                "label": _("High-speed network"),
                "technical": _("interconnect fabric"),
                "value": net_summary,
                "source": _("From site resource graph"),
                "sourceTone": "positive",
            }
        )
    else:
        io_facts.append(
            {
                "label": _("High-speed network"),
                "technical": _("interconnect fabric"),
                "value": _(
                    "Not measured yet. Run the JARVIS network collection job on compute nodes "
                    "to measure interconnects."
                ),
                "source": _("Not measured yet"),
                "sourceTone": "muted",
            }
        )

    remote_dir = facts.get("remote_dir") or view.site.config.get("remote_dir")
    home_dir = facts.get("home")
    if remote_dir or home_dir:
        dir_parts = [
            part
            for part in (
                _("Work area: {path}", path=str(remote_dir)) if remote_dir else None,
                _("Home: {path}", path=str(home_dir)) if home_dir else None,
            )
            if part
        ]
        io_facts.append(
            {
                "label": _("Storage locations"),
                "technical": _("working directory and home"),
                "value": ", ".join(dir_parts),
                "source": _source_with_date(_("Checked on the login node"), date_text)
                if home_dir
                else _("Site configuration"),
                "sourceTone": "neutral",
            }
        )
    else:
        io_facts.append(
            {
                "label": _("Storage locations"),
                "technical": _("filesystems and scratch"),
                "value": _(
                    "Not measured yet. Refresh from this site to read available filesystems."
                ),
                "source": _("Not measured yet"),
                "sourceTone": "muted",
            }
        )

    rg_path = rg.get("path")
    rg_source = str(rg.get("source") or "")
    if rg_path:
        origin = (
            _("Published by the site")
            if rg_source == "site"
            else _("Configured on this site")
            if rg_source == "setting"
            else _("Kept in your site work area")
        )
        io_facts.append(
            {
                "label": _("Saved resource graph file"),
                "technical": _("$JARVIS_RESOURCE_GRAPH"),
                "value": str(rg_path),
                "source": origin,
                "sourceTone": "neutral",
            }
        )

    # 4. Login node and access
    access_facts: list[dict[str, Any]] = []
    host_name = facts.get("host") or view.site.address
    os_name = facts.get("os")
    arch = facts.get("machine")
    if host_name:
        extra = ", ".join(str(x) for x in (os_name, arch) if x)
        access_facts.append(
            {
                "label": _("Login computer"),
                "technical": _("hostname and OS"),
                "value": f"{host_name} ({extra})" if extra else str(host_name),
                "source": _source_with_date(_("Checked on the login node"), date_text)
                if os_name
                else _("Site configuration"),
                "sourceTone": "positive" if os_name else "neutral",
            }
        )
    access_facts.append(
        {
            "label": _("Connection protocol"),
            "technical": view.site.adapter,
            "value": protocol_label(view.site.adapter),
            "source": _("Site configuration"),
            "sourceTone": "neutral",
        }
    )

    proposals_raw = rg.get("proposals")
    if isinstance(proposals_raw, list) and proposals_raw:
        proposals_list = cast(list[Any], proposals_raw)
        access_facts.append(
            {
                "label": _("Pending updates"),
                "technical": _("resource graph proposals"),
                "value": _(
                    "{n} proposed update(s) waiting for your confirmation",
                    n=len(proposals_list),
                ),
                "source": _("Waiting for confirmation"),
                "sourceTone": "warning",
            }
        )

    tested_tip = last_tested_tooltip(str(snap.get("tested_at") or ""))
    if tested_tip and date_text:
        dated_sources = {
            _source_with_date(prefix, date_text)
            for prefix in (_("Checked on the login node"), _("Asked the scheduler"))
        }
        for fact in (*sched_facts, *hw_facts, *io_facts, *access_facts):
            if fact.get("source") in dated_sources:
                fact["sourceDescription"] = tested_tip

    meta = (
        _("Showing saved facts from {date}", date=date_text)
        if date_text
        else _("No saved check yet; refresh from the site to measure live facts")
    )
    return {
        "meta": meta,
        "unknownLabel": _("Not measured yet"),
        "empty": _("No resource graph facts recorded for this site yet."),
        "groups": [
            {
                "id": "scheduler",
                "title": _("Scheduler and queues"),
                "technical": _("Batch system"),
                "facts": sched_facts,
            },
            {
                "id": "hardware",
                "title": _("Compute hardware"),
                "technical": _("Nodes, CPUs, GPUs, topology"),
                "facts": hw_facts,
            },
            {
                "id": "storage-net",
                "title": _("Storage and networks"),
                "technical": _("Filesystems and fabric"),
                "facts": io_facts,
            },
            {
                "id": "access",
                "title": _("Login and access"),
                "technical": _("Host and connection"),
                "facts": access_facts,
            },
        ],
    }


def _summarize_net(net: dict[str, Any]) -> str | None:
    if not net:
        return None
    for key in ("providers", "fabrics", "interfaces", "networks"):
        val = net.get(key)
        if isinstance(val, list) and val:
            names: list[str] = []
            for item in cast(list[Any], val)[:6]:
                if isinstance(item, dict):
                    entry = cast(dict[str, Any], item)
                    names.append(str(entry.get("name") or entry.get("provider") or entry))
                else:
                    names.append(str(item))
            cleaned = [n for n in names if n]
            if cleaned:
                return ", ".join(cleaned)
    summary = net.get("summary")
    if isinstance(summary, str) and summary.strip():
        return summary.strip()
    return None


# Site skill view for clio.markdown.v1


def resolved_site_skill(site: SiteEntry, config_dir: Path | None) -> site_skills.Skill | None:
    """Resolve the site's written skill once, shared by the inspector and the skill pop-up."""
    if config_dir is None:
        return None
    known = site_skills.skills(config_dir)
    skill = site_skills.site_skill(site, config_dir, known)
    if skill is None and not site.skill:
        # Fall back to a skill matching the site id in the user folder or built-in catalog.
        skill = known.get(site.id)
    return skill


def site_skill_summary(site: SiteEntry, config_dir: Path | None) -> str:
    """Return a concise one-line summary for the Site skill row, matching the skill pop-up."""
    skill = resolved_site_skill(site, config_dir)
    if skill is None:
        return _("No skill linked yet")
    filename = f"{skill.name}.md"
    if skill.source == "person":
        return _("{title} ({file}, local override)", title=skill.title, file=filename)
    return _("{title} ({file})", title=skill.title, file=filename)


def site_skill_view(site: SiteEntry, config_dir: Path) -> dict[str, Any]:
    """Return ``clio.markdown.v1`` props for the site's written skill guide."""
    skill = resolved_site_skill(site, config_dir)
    override_name = (
        site.skill if site.skill and "/" not in site.skill and "\\" not in site.skill else site.id
    )
    override_path = config_dir / "skills" / f"{override_name}.md"
    if skill is None:
        return {
            "title": _("No site skill linked"),
            "meta": _(
                "Agents still use this site's resource graph and scheduler facts "
                "when planning jobs."
            ),
            "markdown": "",
            "empty": _(
                "No written skill file is linked for {name}. Add a Markdown file at {path} "
                "to give agents site-specific guidance.",
                name=site.title,
                path=display_key_path(str(override_path)),
            ),
        }
    if skill.source == "catalog":
        source_text = _("Source: catalog/skills/{name}.md", name=skill.name)
        meta_text = _(
            "Read-only catalog skill. Local override: {path} (none)", path=str(override_path)
        )
    elif skill.source == "person":
        source_text = _("Source: {path}", path=str(config_dir / "skills" / f"{skill.name}.md"))
        meta_text = _("Local override active")
    else:
        source_text = _("Source: {path}", path=skill.source)
        meta_text = _("Custom skill file")
    return {
        "title": skill.title,
        "source": source_text,
        "meta": meta_text,
        "markdown": skill.text,
    }


# Same-host site merging (one row per computer)


@dataclass(frozen=True)
class MergedSite:
    """One computer shown on the Sites list, merging entries that reach the same host."""

    primary: SiteView
    members: tuple[SiteView, ...]
    protocols: tuple[str, ...]


def host_identity_key(site: SiteEntry) -> str:
    """Return a normalized key identifying the computer ``site`` reaches."""
    if site.adapter == "local":
        return "local"
    for adapter, config in ((site.adapter, site.config), *site.alternatives.items()):
        reach = registry.reaches(adapter, config)
        if reach is not None and reach.host:
            return reach.host.strip().lower().rstrip(".")
    if site.address:
        return site.address.strip().lower().rstrip(".")
    profile = str(site.config.get("ssh_profile") or "").strip()
    if profile:
        try:
            dest = ssh_hosts.resolve(profile, site.config.get("ssh_config"))
            if dest.host:
                return dest.host.strip().lower().rstrip(".")
        except (OSError, ValueError):
            pass
        return profile.lower()
    return f"id:{site.id}"


def merge_host_views(views: Sequence[SiteView]) -> list[MergedSite]:
    """Merge ``SiteView`` entries that reach the same host into one row per computer."""
    buckets: dict[str, list[SiteView]] = {}
    order: list[str] = []
    for view in views:
        key = host_identity_key(view.site)
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(view)
    merged: list[MergedSite] = []
    for key in order:
        members = buckets[key]
        primary = members[0]
        all_protocols: list[str] = []
        for member in members:
            all_protocols.append(member.site.adapter)
            all_protocols.extend(member.site.alternatives.keys())
        ordered = tuple(protocol_order(all_protocols, first=primary.site.adapter))
        merged.append(MergedSite(primary=primary, members=tuple(members), protocols=ordered))
    return merged


# Local-only protocol readiness summaries (Needs / Found / Missing) — zero network calls


def _ssh_agent_available(environ: dict[str, str] | None = None) -> bool:
    env = environ if environ is not None else os.environ
    if env.get("SSH_AUTH_SOCK"):
        return True
    if sys.platform == "win32":
        return Path(r"\\.\pipe\openssh-ssh-agent").exists()
    return False


def display_key_path(raw: str) -> str:
    """Shorten home-relative key paths to ``~/...`` so they stay readable and Markdown-safe."""
    text = raw.strip()
    if not text:
        return text
    try:
        rel = Path(text).expanduser().resolve(strict=False).relative_to(Path.home().resolve())
        return f"~/{rel.as_posix()}"
    except (OSError, ValueError):
        return text.replace("\\", "/")


def local_ssh_keys() -> list[str]:
    """Return existing default private key files under ``~/.ssh``."""
    ssh_dir = ssh_hosts.ssh_dir()
    found: list[str] = []
    for name in _DEFAULT_KEY_NAMES:
        candidate = ssh_dir / name
        if candidate.is_file():
            found.append(f"~/.ssh/{name}")
    return found


def protocol_readiness(
    adapter: str,
    config: dict[str, Any],
    *,
    address: str | None = None,
    identity_state: dict[str, Any] | None = None,
    environ: dict[str, str] | None = None,
) -> dict[str, str]:
    """Return short ``needs``, ``found``, and ``missing`` lines for one protocol tab.

    Reads only local config, ``~/.ssh/config``, key files, SSH agent presence, and cached
    identity status — never connects to the remote computer.
    """
    if adapter == "ssh":
        profile = str(config.get("ssh_profile") or address or "").strip()
        chosen_key = str(config.get("identity_file") or "").strip()
        found_parts: list[str] = []
        missing_parts: list[str] = []
        dest: ssh_hosts.Destination | None = None
        if profile:
            try:
                dest = ssh_hosts.resolve(profile, config.get("ssh_config"))
            except (OSError, ValueError):
                dest = None
        if dest is not None and dest.host:
            where = f"{dest.user}@{dest.host}" if dest.user else dest.host
            found_parts.append(_("Host {where}", where=where))
            if chosen_key:
                found_parts.append(_("Key {key}", key=display_key_path(chosen_key)))
            elif dest.keys:
                found_parts.append(
                    _("Key {key} from ~/.ssh/config", key=display_key_path(dest.keys[0]))
                )
            elif _ssh_agent_available(environ):
                found_parts.append(_("Running SSH agent"))
            elif keys := local_ssh_keys():
                found_parts.append(_("Default key {key}", key=keys[0]))
            else:
                missing_parts.append(
                    _("No SSH key found; choose a key file or Test will prompt for sign-in")
                )
        else:
            missing_parts.append(_("Enter a host name or user@host"))
        return {
            "needs": _("SSH login address and an SSH key (or interactive sign-in during Test)"),
            "found": ", ".join(found_parts) if found_parts else _("None yet"),
            "missing": ", ".join(missing_parts) if missing_parts else _("Nothing missing"),
        }

    if adapter == "globus":
        endpoint = str(config.get("endpoint") or "").strip()
        collection = str(config.get("collection") or "").strip()
        found_parts = []
        missing_parts = []
        if endpoint:
            found_parts.append(_("Endpoint {ep}", ep=endpoint))
        else:
            missing_parts.append(_("Compute endpoint UUID"))
        if collection:
            found_parts.append(_("Collection {col}", col=collection))
        if identity_state and identity_state.get("state") == "signed_in":
            who = str(identity_state.get("account") or _("your Globus account"))
            found_parts.append(_("Signed in to Globus as {who}", who=who))
        else:
            missing_parts.append(_("Globus browser sign-in (offered during Test)"))
        return {
            "needs": _("Globus Compute endpoint UUID and Globus sign-in"),
            "found": ", ".join(found_parts) if found_parts else _("None yet"),
            "missing": ", ".join(missing_parts) if missing_parts else _("Nothing missing"),
        }

    if adapter == "tapis":
        base_url = str(config.get("base_url") or "").strip()
        tenant = str(config.get("tenant_id") or "").strip()
        found_parts = []
        missing_parts = []
        if tenant:
            found_parts.append(_("Tenant {tenant}", tenant=tenant))
        elif base_url:
            found_parts.append(base_url)
        else:
            missing_parts.append(_("Tapis tenant URL and tenant ID"))
        if identity_state and identity_state.get("state") == "signed_in":
            who = str(identity_state.get("account") or _("your Tapis account"))
            found_parts.append(_("Signed in as {who}", who=who))
        else:
            missing_parts.append(_("Tapis sign-in (offered during Test)"))
        return {
            "needs": _("Tapis tenant and account sign-in"),
            "found": ", ".join(found_parts) if found_parts else _("None yet"),
            "missing": ", ".join(missing_parts) if missing_parts else _("Nothing missing"),
        }

    if adapter == "iri":
        base_url = str(config.get("base_url") or "").strip()
        resource_id = str(config.get("resource_id") or "").strip()
        found_parts = []
        missing_parts = []
        if base_url:
            found_parts.append(base_url)
        else:
            missing_parts.append(_("Facility IRI API URL"))
        if resource_id:
            found_parts.append(_("Resource {rid}", rid=resource_id))
        if identity_state and identity_state.get("state") == "signed_in":
            who = str(identity_state.get("account") or _("your facility account"))
            found_parts.append(_("Signed in as {who}", who=who))
        else:
            missing_parts.append(_("Facility sign-in (offered during Test)"))
        return {
            "needs": _("Facility IRI API URL and facility sign-in"),
            "found": ", ".join(found_parts) if found_parts else _("None yet"),
            "missing": ", ".join(missing_parts) if missing_parts else _("Nothing missing"),
        }

    if adapter == "worker":
        profile = str(config.get("ssh_profile") or address or "").strip()
        link = str(config.get("link_mode") or "auto").strip()
        found_parts = []
        missing_parts = []
        if profile:
            found_parts.append(_("Pairing via {profile} ({link})", profile=profile, link=link))
        else:
            missing_parts.append(_("Login host or pairing settings for the site worker"))
        return {
            "needs": _("A paired clio-relay worker running on the site"),
            "found": ", ".join(found_parts) if found_parts else _("None yet"),
            "missing": ", ".join(missing_parts) if missing_parts else _("Nothing missing"),
        }

    if adapter == "sky":
        return {
            "needs": _("SkyPilot CLI configured with a cloud provider"),
            "found": _("SkyPilot remote runner"),
            "missing": _("Nothing missing"),
        }

    return {
        "needs": _("Local host access"),
        "found": _("This computer"),
        "missing": _("Nothing missing"),
    }


def saved_sign_in_summary(
    site: SiteEntry,
    *,
    held_signed_in: bool,
    snapshot: dict[str, Any] | None = None,
    identity_state: dict[str, Any] | None = None,
) -> str:
    """Return Edit/Detail sign-in wording from saved state only — never runs a live check."""
    snap = snapshot or {}
    if site.adapter == "ssh":
        interactive = bool(site.config.get("interactive_sign_in"))
        found_when = format_relative_time(sign_in_tested_at(site, snap))
        if interactive:
            when_note = _(" (found by Test {when})", when=found_when) if found_when else ""
            if held_signed_in:
                return _(
                    "Needs a second factor{when_note}. Signed in, connection held in memory. "
                    "Agents reuse this SSH connection until it drops.",
                    when_note=when_note,
                )
            return _(
                "Needs a second factor{when_note}. Not signed in. "
                "Test signs you in once and keeps that connection.",
                when_note=when_note,
            )
        tested = format_relative_time(str(snap.get("tested_at") or ""))
        key_note = display_key_path(
            str(snap.get("ssh_key_used") or site.config.get("identity_file") or "")
        )
        if tested and key_note:
            return _(
                "SSH key authentication with {key} (tested {when}).",
                key=key_note,
                when=tested,
            )
        if tested:
            return _("Unattended SSH key authentication (tested {when}).", when=tested)
        return _("SSH key authentication (not tested yet).")

    if identity_state:
        state = str(identity_state.get("state") or "")
        provider = str(identity_state.get("title") or protocol_label(site.adapter))
        account = str(identity_state.get("account") or "")
        if state == "signed_in":
            if account:
                return _(
                    "Signed in to {provider} as {account}.",
                    provider=provider,
                    account=account,
                )
            return _("Signed in to {provider}.", provider=provider)
        if state == "expired":
            return _(
                "{provider} sign-in expired. Test or Sign in refreshes your session.",
                provider=provider,
            )
        return _(
            "Not signed in to {provider}. Test or Sign in opens the provider page.",
            provider=provider,
        )

    return _("No separate sign-in required.")


def split_ssh_hosts(
    hosts: Sequence[Any],
) -> tuple[list[Any], list[str]]:
    """Split ``~/.ssh/config`` hosts into login-like hosts and hidden compute-node patterns."""
    visible: list[Any] = []
    hidden_names: list[str] = []
    for item in hosts:
        alias = str(getattr(item, "title", "") or getattr(item, "alias", ""))
        lower = alias.lower()
        if (
            "*" in alias
            or "?" in alias
            or "-comp-" in lower
            or "-compute-" in lower
            or lower.startswith(("node", "compute", "gpu-node"))
        ):
            hidden_names.append(alias)
        else:
            visible.append(item)
    return visible, hidden_names


def hidden_hosts_note(hidden_names: Sequence[str]) -> str | None:
    """Return the subtle footer note when compute-node SSH entries are hidden."""
    if not hidden_names:
        return None
    shown = ", ".join(hidden_names[:4])
    extra = len(hidden_names) - 4
    if extra > 0:
        return _(
            "{count} compute-node entries hidden ({shown}, +{extra} more)",
            count=len(hidden_names),
            shown=shown,
            extra=extra,
        )
    return _(
        "{count} compute-node entries hidden ({shown})",
        count=len(hidden_names),
        shown=shown,
    )
