"""Check a job's layout against the partition it would run in (RL25).

The guard reads the partitions from the adapter's ``describe`` (live from the
scheduler) and refuses a job that asks for more than its partition has: more
nodes than it holds or than one job may have (or fewer than one job must have),
more ranks times threads per node than its nodes' physical cores (the resource
graph's; Slurm's CPUs per node when it does not say), more memory per node than
its nodes have, or more walltime than its time limit. A queue the site does not
have is refused too. A site that reports no partitions is not checked.
"""

from __future__ import annotations

from typing import Any, cast

from clio_relay.adapters.base import PartitionInfo, SiteInfo
from clio_relay.jobs.refusals import RefusalReason
from clio_relay.jobs.spec import JobSpec

MEMORY_SHARE = 0.9
"""The share of a node's memory a job may ask for; the rest is the system's."""


def partition_for(info: SiteInfo, queue: str | None) -> PartitionInfo | None:
    """Return the partition ``queue`` names, or the default one when it names none."""
    if queue:
        return next((found for found in info.partitions if found.name == queue), None)
    return next((found for found in info.partitions if found.default), None)


def physical_cores(info: SiteInfo | None, partition: PartitionInfo) -> int | None:
    """The partition's physical cores per node: the resource graph's, as ``describe`` read it.

    None when the graph does not say; a partition carries no topology of its own.
    """
    cores: object = (info.facts if info else {}).get("compute_cores")
    found: object = (
        cast(dict[str, Any], cores).get(partition.name) if isinstance(cores, dict) else None
    )
    value: object = (
        cast(dict[str, Any], found).get("physical_cores") if isinstance(found, dict) else None
    )
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def facts(partition: PartitionInfo, info: SiteInfo | None = None) -> dict[str, Any]:
    """The partition's facts a job's layout is sized and checked against."""
    return {
        "partition": partition.name,
        "nodes": partition.nodes,
        "idle": partition.idle,
        "nodes_scope": partition.nodes_scope,
        "physical_cores": physical_cores(info, partition),
        "cpus_per_node": partition.cpus_per_node,
        "memory_mb": partition.memory_mb,
        "gpus_per_node": partition.gpus_per_node,
        "max_time": partition.max_time,
        "min_nodes": partition.min_nodes,
        "max_nodes": partition.max_nodes,
        "nodes_unknown": partition.nodes_unknown,
        "limits_unknown": partition.limits_unknown,
    }


def check(spec: JobSpec, info: SiteInfo) -> tuple[RefusalReason, str, dict[str, Any]] | None:
    """Return why ``spec``'s layout does not fit, or None when it fits or cannot be checked."""
    if not info.partitions:
        return None
    queue = spec.attributes.queue_name
    partition = partition_for(info, queue)
    if partition is None:
        if not queue:
            return None
        names = [found.name for found in info.partitions]
        return (
            RefusalReason.INVALID_SPEC,
            f"the site has no partition {queue!r}; it has {', '.join(names)}",
            {"field": "attributes.queue_name", "partitions": names},
        )
    resources = spec.resources
    nodes = resources.nodes()
    ranks = resources.ranks_per_node()
    threads = resources.cpu_cores_per_process or 1
    duration = spec.attributes.duration
    problems: list[str] = []
    if partition.nodes and nodes > partition.nodes:
        # A queue that maps to no node set counts every node the scheduler lists.
        holder = "the scheduler has" if partition.nodes_scope == "scheduler" else "it has"
        problems.append(f"{nodes} nodes, but {holder} {partition.nodes}")
    elif partition.max_nodes is not None and nodes > partition.max_nodes:
        problems.append(f"{nodes} nodes, but one job may have at most {partition.max_nodes}")
    if partition.min_nodes is not None and nodes < partition.min_nodes:
        problems.append(f"{nodes} nodes, but one job must have at least {partition.min_nodes}")
    cores = physical_cores(info, partition) or partition.cpus_per_node
    if cores and ranks is not None and ranks * threads > cores:
        problems.append(
            f"{ranks} ranks x {threads} cores per node, but its nodes have {cores} cores"
        )
    if partition.memory_mb and resources.memory is not None:
        wanted = -(-resources.memory // 2**20)
        allowed = int(partition.memory_mb * MEMORY_SHARE)
        if wanted > allowed:
            problems.append(
                f"{wanted} MB per node, but its nodes have {partition.memory_mb} MB "
                f"(jobs get up to {allowed})"
            )
    if (
        partition.max_time_s is not None
        and duration is not None
        and duration.total_seconds() > partition.max_time_s
    ):
        problems.append(
            f"{duration.total_seconds():g} s of walltime, but its limit is {partition.max_time}"
        )
    if not problems:
        return None
    return (
        RefusalReason.INVALID_SPEC,
        f"the job does not fit partition {partition.name}: it asks for {'; '.join(problems)}. "
        "Size it to the partition, or pick another (describe(site=) lists them)",
        {"field": "resources", "limits": facts(partition), "next_step": "resize"},
    )
