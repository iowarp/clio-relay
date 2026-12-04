"""The site's scheduler facts, as JARVIS reports them (``jarvis sched info +json``).

JARVIS's ``jarvis.sched-info.v1`` document has the partitions and their
limits, the MPI candidates an install would offer, the resource graph's
network, the site skills and what is missing (``issues``). It is light, so it
runs on the login host. This module turns it into
:class:`~clio_relay.adapters.base.PartitionInfo` for the guard and ``describe``.

Until relay places JARVIS on a Slurm site, ``describe`` runs the one ``sinfo``
query JARVIS's report rests on (:data:`SINFO_FORMAT`) and reads it as JARVIS
does (:func:`sinfo_partitions`), so the first describe has the real partitions.
JARVIS's report replaces it once JARVIS is there.

Partitions carry scheduler facts only. The nodes' topology (cores, threads per
core) has one source, the resource graph JARVIS places ranks from, as JARVIS
reads it (:func:`graph_topology`, :func:`compute_cores`).
"""

from __future__ import annotations

import json
import re
from typing import Any, cast

from clio_relay.adapters.base import PartitionInfo

SCHEMA = "jarvis.sched-info.v1"
TOPOLOGY_SCHEMA = "jarvis.cpu-topology.v1"
"""JARVIS's one reading of the nodes' topology (``jarvis_cd.core.cpu_topology``): the
resource graph's smallest node, or a typed unknown with its reason and the scheduler's
configuration as unconfirmed evidence."""
NO_TOPOLOGY = "this JARVIS does not report the cpu topology of the resource graph"
NOT_READ = "relay has not read the site's resource graph with JARVIS yet"

LIMIT_KEYS: tuple[str, ...] = (
    "max_time",
    "max_time_s",
    "default_time",
    "default_time_s",
    "min_nodes",
    "max_nodes",
    "max_cpus_per_node",
    "default_mem_per_cpu_mb",
    "max_mem_per_node_mb",
    "qos",
    "allow_accounts",
    "allow_qos",
    "allow_groups",
    "state",
    "total_nodes",
    "total_cpus",
    "priority_tier",
    "oversubscribe",
    "exclusive_user",
)
"""The ``limits`` keys JARVIS gives every partition on every scheduler (jarvis-cd 1.9.17+'s
``queue_limits.LIMIT_KEYS``). ``"UNLIMITED"`` is unlimited; a key listed in
``limits_unknown`` is unknown, never unlimited."""

_STATES = {"up": "UP", "down": "DOWN", "drain": "DRAIN", "inact": "INACTIVE"}
"""sinfo's ``%a`` in Slurm's state words, which JARVIS uses for every scheduler."""

NODE_KEYS: tuple[str, ...] = (
    "allocated_nodes",
    "idle_nodes",
    "other_nodes",
    "total_nodes",
    "cpus_per_node",
    "memory_mb_per_node",
    "gpus_per_node",
    "heterogeneous",
)
"""The node keys JARVIS gives every partition on every scheduler (jarvis-cd's
``queues.NODE_KEYS``). One it could not read is null and in ``nodes_unknown``, never 0.
Partitions carry scheduler facts only: the nodes' topology is the resource graph's
(:func:`compute_cores`)."""


def report(text: str) -> dict[str, Any] | None:
    """Return the ``jarvis.sched-info.v1`` document in ``text``, or None."""
    decoder = json.JSONDecoder()
    for match in reversed(list(re.finditer(r"(?m)^\s*\{", text))):
        try:
            found, _end = decoder.raw_decode(text[match.start() :].lstrip())
        except ValueError:
            continue
        if isinstance(found, dict) and cast(dict[str, Any], found).get("schema_version") == SCHEMA:
            return cast(dict[str, Any], found)
    return None


def _int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _names(value: object) -> list[str]:
    if isinstance(value, str):
        return [item for item in value.split(",") if item and item.lower() not in ("(null)", "n/a")]
    if isinstance(value, list):
        return [str(item) for item in cast(list[object], value) if item]
    return []


def partitions(document: dict[str, Any] | None) -> list[PartitionInfo]:
    """Return the partitions JARVIS reported, one entry each."""
    listed: object = (document or {}).get("partitions")
    if not isinstance(listed, list):
        return []
    found: list[PartitionInfo] = []
    for raw in cast(list[object], listed):
        if not isinstance(raw, dict):
            continue
        entry = cast(dict[str, Any], raw)
        name = entry.get("partition") or entry.get("name")
        if not isinstance(name, str) or not name:
            continue
        max_time = entry.get("max_time")
        raw_limits: object = entry.get("limits")
        limits = cast(dict[str, Any], raw_limits) if isinstance(raw_limits, dict) else {}
        raw_unknown: object = entry.get("limits_unknown")
        raw_source: object = entry.get("limits_source")
        raw_nodes_unknown: object = entry.get("nodes_unknown")
        raw_nodes_source: object = entry.get("nodes_source")
        scope: object = entry.get("nodes_scope")
        heterogeneous: object = entry.get("heterogeneous")
        state: object = limits.get("state")
        min_nodes = _int(limits.get("min_nodes"))
        found.append(
            PartitionInfo(
                name=name,
                default=bool(entry.get("default")),
                nodes=_int(entry.get("total_nodes")),
                cpus_per_node=_int(entry.get("cpus_per_node")),
                heterogeneous=heterogeneous if isinstance(heterogeneous, bool) else None,
                memory_mb=_int(entry.get("memory_mb_per_node")),
                gpus_per_node=_int(entry.get("gpus_per_node")),
                max_time=str(max_time) if max_time is not None else None,
                max_time_s=_int(entry.get("max_time_s")),
                # Slurm's MinNodes=0 means no minimum: a job still has one node.
                min_nodes=max(min_nodes, 1) if min_nodes is not None else None,
                # "UNLIMITED" is no per-job limit.
                max_nodes=_int(limits.get("max_nodes")),
                # An unread count stays None: 0 free nodes would read as a fact.
                allocated=_int(entry.get("allocated_nodes")),
                idle=_int(entry.get("idle_nodes")),
                other=_int(entry.get("other_nodes")),
                nodes_scope=scope if isinstance(scope, str) and scope else None,
                nodes_unknown=(
                    [str(key) for key in cast(list[object], raw_nodes_unknown)]
                    if isinstance(raw_nodes_unknown, list)
                    else None
                ),
                nodes_source=(
                    cast(dict[str, Any], raw_nodes_source)
                    if isinstance(raw_nodes_source, dict)
                    else None
                ),
                gres=_names(entry.get("gres")),
                state=state if isinstance(state, str) and state else None,
                limits=limits,
                limits_unknown=(
                    [str(key) for key in cast(list[object], raw_unknown)]
                    if isinstance(raw_unknown, list)
                    else None
                ),
                limits_source=(
                    cast(dict[str, Any], raw_source) if isinstance(raw_source, dict) else None
                ),
            )
        )
    return found


SINFO_FORMAT = "%P|%a|%F|%l|%c|%m|%G|%s"
"""The ``sinfo --noheader --format`` JARVIS's ``sched info`` reads the partitions with.

Scheduler facts only: the nodes' topology is the resource graph's, never sinfo's.

The last field, ``%s``, is the nodes one job may ask for (``min-max``), which
JARVIS reads from ``scontrol show partition`` into each partition's ``limits``.
"""
SINFO_COMMAND = f"sinfo --noheader --format={SINFO_FORMAT}"
SINFO_NODE_FIELDS = {
    "allocated_nodes": "%F",
    "idle_nodes": "%F",
    "other_nodes": "%F",
    "total_nodes": "%F",
    "cpus_per_node": "%c",
    "memory_mb_per_node": "%m",
    "gpus_per_node": "%G",
}
"""The sinfo field each node key comes from, as JARVIS's ``nodes_source`` names them."""


def _count(text: str) -> int | None:
    text = text.rstrip("+")
    return int(text) if text.isdigit() else None


def _gres_gpus(gres: str) -> int | None:
    """GPUs in a Slurm GRES string (``gpu:a100:4(S:0-1),nvme:1`` is 4, ``(null)`` 0), as JARVIS."""
    if gres in ("", "(null)"):
        return 0
    total = 0
    for item in re.sub(r"\([^)]*\)", "", gres).split(","):
        parts = item.strip().split(":")
        if parts[0] == "gpu":
            if len(parts) < 2 or not parts[-1].isdigit():
                return None
            total += int(parts[-1])
    return total


def _job_size(text: str) -> dict[str, Any]:
    """``limits`` of sinfo's job size (``1-infinite``, ``2-64``, ``4``), in JARVIS's shape."""
    low, _, high = text.strip().partition("-")
    if not low.isdigit():
        return {}
    high = high or low
    if high.lower() in ("infinite", "unlimited"):
        return {"min_nodes": int(low), "max_nodes": "UNLIMITED"}
    return {"min_nodes": int(low), "max_nodes": int(high)} if high.isdigit() else {}


def _seconds(text: str) -> int | None:
    """Seconds of a Slurm time limit (``[days-]hours:minutes:seconds``), None for none."""
    text = text.strip()
    if not text or text.lower() in ("infinite", "unlimited", "n/a"):
        return None
    days, _, clock = text.rpartition("-")
    parts = clock.split(":")
    if not (days == "" or days.isdigit()) or not all(part.isdigit() for part in parts):
        return None
    numbers = [int(part) for part in parts]
    if len(numbers) > 3:
        return None
    if days:
        # days-hours[:minutes[:seconds]]
        numbers += [0] * (3 - len(numbers))
    elif len(numbers) < 3:
        # minutes[:seconds]
        numbers = [0, *numbers, *([0] * (2 - len(numbers)))]
    hours, minutes, seconds = numbers
    return ((int(days or 0) * 24 + hours) * 60 + minutes) * 60 + seconds


def _sinfo_limits(fields: list[str]) -> dict[str, tuple[Any, str]]:
    """The limits one sinfo line gives, each with the sinfo field it came from."""
    known: dict[str, tuple[Any, str]] = {}
    max_time = fields[3]
    if max_time.lower() in ("infinite", "unlimited"):
        known["max_time"], known["max_time_s"] = ("UNLIMITED", "%l"), (None, "%l")
    elif (seconds := _seconds(max_time)) is not None:
        known["max_time"], known["max_time_s"] = (max_time, "%l"), (seconds, "%l")
    if state := _STATES.get(fields[1].lower()):
        known["state"] = (state, "%a")
    if len(fields) >= 8:
        for key, value in _job_size(fields[7]).items():
            known[key] = (value, "%s")
    return known


def _finish_limits(known: dict[str, tuple[Any, str]]) -> dict[str, Any]:
    """``limits``, ``limits_unknown`` and ``limits_source`` as JARVIS gives them."""
    return {
        "limits": {key: known[key][0] if key in known else None for key in LIMIT_KEYS},
        "limits_unknown": [key for key in LIMIT_KEYS if key not in known],
        "limits_source": {
            "provider": "slurm",
            "command": SINFO_COMMAND,
            "fields": {key: known[key][1] for key in LIMIT_KEYS if key in known},
        },
    }


def sinfo_partitions(text: str) -> list[dict[str, Any]]:
    """Return the partitions of ``sinfo``'s :data:`SINFO_FORMAT` lines, as JARVIS lists them.

    One entry per partition, in ``jarvis.sched-info.v1``'s shape, ``limits``
    included: what sinfo shows (time and node limits, state, total nodes) is
    known, and every other key is in ``limits_unknown``. A partition with
    several node configurations has several lines; its per-node figures are
    the smallest node's, and it is ``heterogeneous``. So is one whose figure
    ends in sinfo's ``+``, which marks the smallest of differing nodes.
    """
    merged: dict[str, dict[str, Any]] = {}
    known: dict[str, dict[str, tuple[Any, str]]] = {}
    for raw in text.splitlines():
        fields = [field.strip() for field in raw.split("|")]
        if len(fields) < 4 or not fields[0]:
            continue
        counts = fields[2].split("/")
        if len(counts) != 4 or not all(item.isdigit() for item in counts):
            continue
        name = fields[0].rstrip("*")
        seen = name in merged
        entry = merged.setdefault(
            name,
            {
                "partition": name,
                "default": fields[0].endswith("*"),
                "available": fields[1],
                "allocated_nodes": 0,
                "idle_nodes": 0,
                "other_nodes": 0,
                "total_nodes": 0,
                "max_time": fields[3],
                "max_time_s": _seconds(fields[3]),
                "cpus_per_node": None,
                "memory_mb_per_node": None,
                "gpus_per_node": None,
                "gres": None,
                "heterogeneous": False,
            },
        )
        keys = ("allocated_nodes", "idle_nodes", "other_nodes", "total_nodes")
        for key, value in zip(keys, counts, strict=True):
            entry[key] += int(value)
        if not seen:
            known[name] = _sinfo_limits(fields)
        if len(fields) < 7:
            continue
        line: dict[str, int | None] = {
            "cpus_per_node": _count(fields[4]),
            "memory_mb_per_node": _count(fields[5]),
            "gpus_per_node": _gres_gpus(fields[6]),
        }
        if any(fields[index].endswith("+") for index in range(4, 7)):
            entry["heterogeneous"] = True
        for key, value in line.items():
            current = entry[key]
            if not seen or current is None:
                entry[key] = value
            elif value is not None and value != current:
                entry["heterogeneous"] = True
                entry[key] = min(current, value)
        if entry["gres"] is None and fields[6] not in ("", "(null)"):
            entry["gres"] = fields[6]
    for name, entry in merged.items():
        entry.update(_finish_limits({**known[name], "total_nodes": (entry["total_nodes"], "%F")}))
        entry["nodes_scope"] = "partition"
        entry["nodes_unknown"] = [key for key in NODE_KEYS if entry[key] is None]
        entry["nodes_source"] = {
            "provider": "slurm",
            "command": SINFO_COMMAND,
            "fields": {
                key: field for key, field in SINFO_NODE_FIELDS.items() if entry[key] is not None
            },
        }
    return list(merged.values())


def site_facts(document: dict[str, Any] | None) -> dict[str, Any]:
    """Return what ``describe`` shows of the document besides the partitions."""
    if not document:
        return {}
    keys = (
        "provider",
        "providers_supported",
        "providers_queues_readable",
        "account",
        "in_allocation",
        "observed_at",
        "installed",
    )
    facts: dict[str, Any] = {key: document.get(key) for key in keys if key in document}
    facts["site_skills"] = document.get("site_skills") or []
    facts["issues"] = document.get("issues") or []
    return facts


def graph_cpu(document: dict[str, Any] | None) -> dict[str, Any] | None:
    """Return the resource graph's ``cpu`` section the document carries, unaltered, or None.

    The section JARVIS's one topology reader (``jarvis_cd.core.cpu_topology``) sizes
    from, taken by the same rule (any mapping), so ``compute_cores`` never reads a
    section this hides. None when the graph has none, before a collection, and from
    a JARVIS older than the section.
    """
    found: object = (document or {}).get("cpu")
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


def graph_topology(document: dict[str, Any] | None) -> dict[str, Any] | None:
    """Return JARVIS's ``jarvis.cpu-topology.v1`` the document carries, unaltered, or None.

    None from a JARVIS older than it.
    """
    found: object = (document or {}).get("cpu_topology")
    if (
        isinstance(found, dict)
        and cast(dict[str, Any], found).get("schema_version") == TOPOLOGY_SCHEMA
    ):
        return cast(dict[str, Any], found)
    return None


def compute_cores(
    found: list[PartitionInfo], topology: dict[str, Any] | None, *, why: str = NO_TOPOLOGY
) -> dict[str, dict[str, Any]]:
    """Return each partition's compute-node cores: the resource graph's, as JARVIS read it.

    ``topology`` is JARVIS's ``jarvis.cpu-topology.v1`` (:func:`graph_topology`),
    the same reading JARVIS's plan and relay's Slurm sizing use: the graph's
    smallest node, ``source`` ``resource_graph.cpu``. Without it every figure is
    None, ``source`` is None and ``unknown`` says why (JARVIS's reason, else
    ``why``). An unknown carries what the scheduler's configuration reports for
    the partition (``scheduler_reports``, ``confirmed: false``) as evidence for
    the person to confirm into the graph; it sizes nothing. The host relay
    reaches (a login node, often) is never asked: its cores are not a compute
    node's.
    """
    known = (topology or {}).get("source") == "resource_graph.cpu"
    reports_doc: object = (topology or {}).get("scheduler_reports")
    reports = cast(dict[str, Any], reports_doc) if isinstance(reports_doc, dict) else {}
    listed: object = reports.get("partitions")
    by_name: dict[str, dict[str, Any]] = {}
    if isinstance(listed, list):
        for raw in cast(list[object], listed):
            if isinstance(raw, dict):
                entry = cast(dict[str, Any], raw)
                by_name[str(entry.get("partition"))] = entry
    unknown = None if known else (topology or {}).get("unknown") or why
    cores: dict[str, dict[str, Any]] = {}
    for partition in found:

        def fact(key: str) -> int | None:
            return _int((topology or {}).get(key)) if known else None

        heterogeneous: object = (topology or {}).get("heterogeneous")
        entry: dict[str, Any] = {
            "physical_cores": fact("physical_cores_per_node"),
            "threads_per_core": fact("threads_per_core"),
            "cpus": fact("cpus_per_node"),
            "heterogeneous": heterogeneous if known and isinstance(heterogeneous, bool) else None,
            "source": "resource_graph.cpu" if known else None,
            "graph": (topology or {}).get("graph"),
            "unknown": unknown,
        }
        seen = by_name.get(partition.name)
        if not known and seen is not None:
            entry["scheduler_reports"] = {
                "what": reports.get("what"),
                "confirmed": False,
                **{key: value for key, value in seen.items() if key != "partition"},
            }
        cores[partition.name] = entry
    return cores
