"""Shared spend pricing from the site's resource graph (RL25).

Every scheduler and POSIX adapter prices jobs (check, build, pilot, run, serve)
through this one path:
- whole nodes (``nodes * walltime``) for exclusive jobs or jobs without a
  sub-node core claim;
- whole nodes with provenance when the site's resource graph explicitly records
  per-node billing for shared jobs (never assumed);
- claimed cores (``core-hours`` and, when cores per node is known, the exact
  fractional ``node-hours``) for shared jobs otherwise.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from typing import Any, Literal, cast

from clio_relay.adapters.base import SiteInfo
from clio_relay.adapters.hooks import Charge
from clio_relay.guard import limits
from clio_relay.jobs.spec import JobAttributes, JobResources, JobSpec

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


def _graph_provenance(info: SiteInfo) -> str:
    """Return a concise provenance string for the site's resource graph."""
    graph = info.facts.get("resource_graph")
    if isinstance(graph, dict):
        graph_map = cast(dict[str, Any], graph)
        path = graph_map.get("path")
        source = graph_map.get("source")
        if isinstance(path, str) and path.strip():
            if isinstance(source, str) and source.strip():
                return f"{source.strip()} resource graph ({path.strip()})"
            return f"resource graph ({path.strip()})"
        if isinstance(source, str) and source.strip():
            return f"{source.strip()} resource graph"
    return "site resource graph"


def _billing_entry_provenance(entry: Mapping[str, Any]) -> str | None:
    for field in ("provenance", "source", "note"):
        val = entry.get(field)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def billing_fact(
    info: SiteInfo | None, queue: str | None = None
) -> tuple[BillingMode | None, str | None]:
    """Return ``(billing_mode, provenance)`` from ``info``'s resource graph."""
    if info is None:
        return None, None
    graph = info.facts.get("resource_graph")
    raw: object = cast(dict[str, Any], graph).get("billing") if isinstance(graph, dict) else None
    if raw is None:
        raw = info.facts.get("billing")
    default_source = _graph_provenance(info)
    if isinstance(raw, str):
        mode = _normalize_mode(raw)
        return (mode, default_source) if mode is not None else (None, None)
    if not isinstance(raw, dict):
        return None, None
    mapping = cast(dict[str, Any], raw)
    top_source = _billing_entry_provenance(mapping) or default_source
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
                        return found, _billing_entry_provenance(scoped_map) or top_source
            else:
                found = _normalize_mode(scoped_val)
                if found is not None:
                    return found, top_source
    for field in ("unit", "mode", "basis", "by", "charge", "default"):
        found = _normalize_mode(mapping.get(field))
        if found is not None:
            return found, top_source
    return None, None


def billing_mode(info: SiteInfo | None, queue: str | None = None) -> BillingMode | None:
    """Return ``per_core``, ``per_node``, or None from ``info``'s resource graph."""
    return billing_fact(info, queue)[0]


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


def threads_per_node(info: SiteInfo | None, queue: str | None = None) -> int | None:
    """Return hardware threads per node: what Slurm counts as CPUs, or None when unknown.

    The scheduler's CPUs per node for the partition first, else the resource
    graph's ``cpus`` or physical cores times threads per core.
    """
    if info is None:
        return None
    partition = limits.partition_for(info, queue)
    if partition is not None:
        found = _pos_int(partition.cpus_per_node)
        if found is not None:
            return found
    entries: list[object] = []
    cores = info.facts.get("compute_cores")
    if partition is not None and isinstance(cores, dict):
        entries.append(cast(dict[str, Any], cores).get(partition.name))
    cpu = info.facts.get("cpu")
    if isinstance(cpu, dict):
        entries.append(cast(dict[str, Any], cpu).get("smallest"))
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        fields = cast(dict[str, Any], entry)
        cpus = _pos_int(fields.get("cpus"))
        if cpus is not None:
            return cpus
        physical = _pos_int(fields.get("physical_cores"))
        per_core = _pos_int(fields.get("threads_per_core"))
        if physical is not None and per_core is not None:
            return physical * per_core
    return None


def _pos_int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def charge_plan(
    site_id: str,
    plan: Mapping[str, Any],
    *,
    info: SiteInfo | None = None,
    fallback_spec: JobSpec | None = None,
) -> Charge:
    """Return what a JARVIS ``plan`` (check, build, pilot, run, serve) may cost.

    Translates the plan's real allocation shape into a ``JobSpec`` and prices it
    through :func:`charge`, so every job kind uses the exact same pricing path.
    """
    raw_install = plan.get("install_job")
    install_job: Mapping[str, Any] = (
        cast(Mapping[str, Any], raw_install) if isinstance(raw_install, Mapping) else {}
    )
    is_install = plan.get("action") in ("install", "install_check") or bool(install_job)

    nodes = _pos_int(install_job.get("nodes")) or _pos_int(plan.get("nodes"))
    if nodes is None:
        raw_comps = plan.get("components")
        if isinstance(raw_comps, list):
            total = sum(
                n
                for item in cast(list[object], raw_comps)
                if isinstance(item, Mapping)
                and (n := _pos_int(cast(Mapping[str, Any], item).get("nodes"))) is not None
            )
            if total > 0:
                nodes = total
    if nodes is None:
        nodes = fallback_spec.resources.nodes() if fallback_spec is not None else 1

    if is_install:
        exclusive = install_job.get("exclusive") is True
        ntasks = _pos_int(install_job.get("ntasks")) or 1
        cpus_per_task = _pos_int(install_job.get("cpus_per_task")) or 1
        resources = JobResources(
            node_count=nodes,
            process_count=None if exclusive else ntasks,
            processes_per_node=None if exclusive else (ntasks if nodes == 1 else None),
            cpu_cores_per_process=None if exclusive else cpus_per_task,
            exclusive_node_use=exclusive,
        )
    elif fallback_spec is not None:
        exclusive = (
            plan.get("exclusive") is True
            if isinstance(plan.get("exclusive"), bool)
            else fallback_spec.resources.exclusive_node_use
        )
        resources = fallback_spec.resources.model_copy(
            update={"node_count": nodes, "exclusive_node_use": exclusive}
        )
    else:
        exclusive = plan.get("exclusive") is True
        resources = JobResources(node_count=nodes, exclusive_node_use=exclusive)

    raw_queue = install_job.get("partition") or plan.get("partition")
    queue = (
        raw_queue.strip()
        if isinstance(raw_queue, str) and raw_queue.strip()
        else (fallback_spec.attributes.queue_name if fallback_spec is not None else None)
    )
    raw_account = plan.get("account")
    account = (
        raw_account.strip()
        if isinstance(raw_account, str) and raw_account.strip()
        else (fallback_spec.attributes.account if fallback_spec is not None else None)
    )
    raw_limit = plan.get("time_limit_s")
    duration: timedelta | None
    if isinstance(raw_limit, (int, float)) and not isinstance(raw_limit, bool) and raw_limit > 0:
        duration = timedelta(seconds=float(raw_limit))
    elif fallback_spec is not None:
        duration = fallback_spec.attributes.duration
    else:
        duration = None

    spec = JobSpec(
        executable=(fallback_spec.executable if fallback_spec is not None else None) or "jarvis",
        resources=resources,
        attributes=JobAttributes(queue_name=queue, account=account, duration=duration),
    )
    return charge(site_id, spec, info=info)


def charge(site_id: str, spec: JobSpec, *, info: SiteInfo | None = None) -> Charge:
    """Return what ``spec`` may cost, following what it holds and ``info``'s resource graph.

    With no walltime the cost is unknown: the charge has no amount and no
    node-hours, so the spend gate asks unless the site never asks.
    """
    queue = spec.attributes.queue_name
    nodes = spec.resources.nodes()
    exclusive = bool(spec.resources.exclusive_node_use)
    mode, mode_source = billing_fact(info, queue)
    cores_per_node = physical_cores_per_node(info, queue)
    claimed = spec.resources.claimed_cores()
    found = Charge(
        site=site_id,
        queue=queue,
        account=spec.attributes.account,
        nodes=nodes,
        ranks_per_node=spec.resources.ranks_per_node(),
        ranks=spec.resources.process_count,
        exclusive=exclusive,
        billing=mode,
        billing_source=mode_source,
        cores_claimed=None if exclusive else claimed,
        cores_per_node=cores_per_node,
        threads_per_node=threads_per_node(info, queue),
    )
    duration = spec.attributes.duration
    whole_node_hours = spec.node_hours()
    if duration is None or whole_node_hours is None:
        return found
    walltime_s = duration.total_seconds()
    walltime_h = walltime_s / 3600.0
    whole_rounded = round(whole_node_hours, 4)

    # Exclusive jobs or jobs without a sub-node core claim hold whole nodes.
    if exclusive or claimed is None:
        return found.model_copy(
            update={
                "walltime_s": walltime_s,
                "node_hours": whole_rounded,
                "amount": whole_rounded,
                "unit": "node-hours",
                "upper_bound": False,
                "cores_claimed": None if exclusive else claimed,
            }
        )

    effective = min(claimed, nodes * cores_per_node) if cores_per_node is not None else claimed

    # Only charge a shared job per node when the resource graph explicitly states that fact.
    if mode == "per_node":
        return found.model_copy(
            update={
                "walltime_s": walltime_s,
                "node_hours": whole_rounded,
                "amount": whole_rounded,
                "unit": "node-hours",
                "upper_bound": False,
                "cores_claimed": effective,
            }
        )

    # Otherwise price the shared job in what it actually holds: core-hours and,
    # when physical cores per node is known, its exact node-hour fraction.
    core_hours = round(effective * walltime_h, 4)
    if cores_per_node is not None:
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
    return found.model_copy(
        update={
            "walltime_s": walltime_s,
            "node_hours": None,
            "amount": core_hours,
            "unit": "core-hours",
            "upper_bound": False,
            "cores_claimed": effective,
        }
    )
