"""Shared spend pricing from the site's resource graph (RL25).

Every scheduler and POSIX adapter prices jobs through this one path:
- whole nodes (``nodes * walltime``) for exclusive jobs or sites whose resource
  graph bills per node;
- claimed cores (``core-hours`` and fractional ``node-hours``) for shared jobs
  on sites whose resource graph bills per core;
- the whole-node bound marked ``upper_bound=True`` for shared partial-node jobs
  when the resource graph does not say how the site bills.
"""

from __future__ import annotations

from typing import Any, Literal, cast

from clio_relay.adapters.base import SiteInfo
from clio_relay.adapters.hooks import Charge
from clio_relay.guard import limits
from clio_relay.jobs.spec import JobSpec

BillingMode = Literal["per_node", "per_core"]

_PER_CORE = frozenset({"per_core", "core", "cores", "core_hour", "core_hours"})
_PER_NODE = frozenset({"per_node", "node", "nodes", "node_hour", "node_hours"})


def _normalize_mode(value: object) -> BillingMode | None:
    if not isinstance(value, str):
        return None
    token = value.strip().lower().replace("-", "_").replace(" ", "_")
    if token in _PER_CORE:
        return "per_core"
    if token in _PER_NODE:
        return "per_node"
    return None


def billing_mode(info: SiteInfo | None, queue: str | None = None) -> BillingMode | None:
    """Return ``per_core``, ``per_node``, or None from ``info``'s resource graph."""
    if info is None:
        return None
    graph = info.facts.get("resource_graph")
    raw: object = cast(dict[str, Any], graph).get("billing") if isinstance(graph, dict) else None
    if raw is None:
        raw = info.facts.get("billing")
    if isinstance(raw, str):
        return _normalize_mode(raw)
    if not isinstance(raw, dict):
        return None
    mapping = cast(dict[str, Any], raw)
    partition = limits.partition_for(info, queue)
    part_name = partition.name if partition is not None else queue
    for key in ("partitions", "queues"):
        scoped = mapping.get(key)
        if part_name and isinstance(scoped, dict) and part_name in scoped:
            scoped_val = cast(dict[str, Any], scoped)[part_name]
            if isinstance(scoped_val, dict):
                scoped_map = cast(dict[str, Any], scoped_val)
                for field in ("unit", "mode", "basis", "by", "charge", "default"):
                    found = _normalize_mode(scoped_map.get(field))
                    if found is not None:
                        return found
            else:
                found = _normalize_mode(scoped_val)
                if found is not None:
                    return found
    for field in ("unit", "mode", "basis", "by", "charge", "default"):
        found = _normalize_mode(mapping.get(field))
        if found is not None:
            return found
    return None


def physical_cores_per_node(info: SiteInfo | None, queue: str | None = None) -> int | None:
    """Return physical cores per node from the resource graph, or None when unknown."""
    if info is None:
        return None
    partition = limits.partition_for(info, queue)
    if partition is not None:
        found = limits.physical_cores(info, partition)
        if found is not None and found > 0:
            return found
    cpu = info.facts.get("cpu")
    smallest = cast(dict[str, Any], cpu).get("smallest") if isinstance(cpu, dict) else None
    value: object = (
        cast(dict[str, Any], smallest).get("physical_cores") if isinstance(smallest, dict) else None
    )
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def charge(site_id: str, spec: JobSpec, *, info: SiteInfo | None = None) -> Charge:
    """Return what ``spec`` may cost, following how ``info``'s resource graph bills.

    With no walltime the cost is unknown: the charge has no amount and no
    node-hours, so the spend gate asks unless the site never asks.
    """
    queue = spec.attributes.queue_name
    nodes = spec.resources.nodes()
    mode = billing_mode(info, queue)
    cores_per_node = physical_cores_per_node(info, queue)
    claimed = spec.resources.claimed_cores()
    found = Charge(
        site=site_id,
        queue=queue,
        account=spec.attributes.account,
        nodes=nodes,
        ranks_per_node=spec.resources.ranks_per_node(),
        ranks=spec.resources.process_count,
        billing=mode,
        cores_claimed=claimed,
        cores_per_node=cores_per_node,
    )
    duration = spec.attributes.duration
    whole_node_hours = spec.node_hours()
    if duration is None or whole_node_hours is None:
        return found
    walltime_s = duration.total_seconds()
    walltime_h = walltime_s / 3600.0
    whole_rounded = round(whole_node_hours, 4)

    # Exclusive jobs, jobs without a sub-node core claim, or per-node sites bill whole nodes.
    if spec.resources.exclusive_node_use or claimed is None or mode == "per_node":
        return found.model_copy(
            update={
                "walltime_s": walltime_s,
                "node_hours": whole_rounded,
                "amount": whole_rounded,
                "unit": "node-hours",
                "upper_bound": False,
                "cores_claimed": None if spec.resources.exclusive_node_use else claimed,
            }
        )

    if mode == "per_core":
        if cores_per_node is not None:
            effective = min(claimed, nodes * cores_per_node)
            core_hours = round(effective * walltime_h, 4)
            node_hours = round((effective / cores_per_node) * walltime_h, 4)
            return found.model_copy(
                update={
                    "walltime_s": walltime_s,
                    "node_hours": node_hours,
                    "amount": core_hours,
                    "unit": "core-hours",
                    "upper_bound": False,
                    "cores_claimed": effective,
                }
            )
        core_hours = round(claimed * walltime_h, 4)
        return found.model_copy(
            update={
                "walltime_s": walltime_s,
                "node_hours": whole_rounded,
                "amount": core_hours,
                "unit": "core-hours",
                "upper_bound": True,
            }
        )

    # Resource graph does not say how the site bills: if the shared job fills every core on
    # its nodes, per-core and per-node agree; otherwise show the whole-node upper bound.
    fills_nodes = cores_per_node is not None and claimed >= nodes * cores_per_node
    return found.model_copy(
        update={
            "walltime_s": walltime_s,
            "node_hours": whole_rounded,
            "amount": whole_rounded,
            "unit": "node-hours",
            "upper_bound": not fills_nodes,
        }
    )
