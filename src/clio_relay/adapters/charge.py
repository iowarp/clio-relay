"""What a job may cost and how it is laid out, as the spend gate shows it."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from pydantic import BaseModel, Field

from clio_relay.jobs.spec import JobSpec, Layout, PackageRef


class ChargeStep(BaseModel):
    """The allocation's nodes one step of a pipeline gets."""

    package: str
    host_slice: str | None = Field(default=None, description="None: all the nodes")
    nodes: int | None = Field(default=None, description="None when the slice depends on the size")
    ranks: int | None = Field(default=None, description="The step's processes, None when unknown")
    ranks_per_node: int | None = Field(default=None, description="None when unknown")


def charge_steps(steps: Sequence[PackageRef], allocation: int) -> list[ChargeStep]:
    """Return the nodes each step of a pipeline gets, of an ``allocation``-node job."""
    from clio_relay.packages import node_range

    shares: list[ChargeStep] = []
    for step in steps:
        host_slice = step.nodes()
        found = node_range(step)
        if host_slice is None:
            nodes: int | None = allocation
        else:
            nodes = None if found is None else found[1] - found[0]
        shares.append(ChargeStep(package=step.name, host_slice=host_slice, nodes=nodes))
    return shares


class Charge(BaseModel):
    """What a job may cost and how it is laid out, as the spend gate shows it (RL25).

    The layout (nodes, ranks per node, threads, memory, walltime, each step's
    nodes) is what the job asks the scheduler for. ``rationale`` and
    ``alternatives`` are the job's ``sizing``: why that layout, and what else
    would work. The approval binds the whole charge, so the person approves this
    layout and no other.
    """

    site: str
    queue: str | None = None
    account: str | None = None
    nodes: int
    ranks_per_node: int | None = Field(default=None, description="None when the job leaves it out")
    ranks: int | None = Field(default=None, description="All processes, None when left out")
    threads_per_rank: int | None = Field(default=None, description="None when left out")
    memory_mb: int | None = Field(default=None, description="Per node, None when left out")
    walltime_s: float | None = Field(default=None, description="None when no walltime is set")
    node_hours: float | None = Field(default=None, description="None when unknown")
    amount: float | None = None
    unit: str = "node-hours"
    billing: Literal["per_node", "per_core"] | None = Field(
        default=None,
        description="How the site bills this job, from its resource graph; None when unknown",
    )
    upper_bound: bool = Field(
        default=False,
        description="True when node_hours is a whole-node upper bound (site billing unknown)",
    )
    cores_claimed: int | None = Field(
        default=None,
        description="Total physical cores claimed by a shared job, None for whole-node jobs",
    )
    cores_per_node: int | None = Field(
        default=None,
        description="Physical cores per node from the resource graph, None when unknown",
    )
    steps: list[ChargeStep] = Field(default_factory=list[ChargeStep])
    rationale: str | None = None
    alternatives: list[Layout] = Field(default_factory=list[Layout])

    def with_layout(self, spec: JobSpec) -> Charge:
        """Return a copy with ``spec``'s threads, memory, steps and sizing filled in."""
        resources = spec.resources
        steps = spec.steps()
        sizing = spec.sizing
        return self.model_copy(
            update={
                "threads_per_rank": self.threads_per_rank or resources.cpu_cores_per_process,
                "memory_mb": self.memory_mb
                or (None if resources.memory is None else -(-resources.memory // 2**20)),
                "steps": self.steps or (charge_steps(steps, self.nodes) if len(steps) > 1 else []),
                "rationale": self.rationale or (sizing.rationale if sizing else None),
                "alternatives": self.alternatives or (sizing.alternatives if sizing else []),
            }
        )

    def with_step_ranks(self, layouts: Sequence[tuple[int | None, int | None]]) -> Charge:
        """Return a copy whose pipeline steps say their own ranks.

        ``layouts`` holds each step's ``(ranks, ranks per node)``, in step order,
        as its package contract reads them from its parameters. A pipeline's
        steps share one allocation but not one layout: a viewer may run one
        rank beside a solver's many, so the job's ranks per node alone misleads.
        """
        if len(layouts) != len(self.steps):
            return self
        steps = [
            step.model_copy(
                update={
                    "ranks": step.ranks or ranks,
                    "ranks_per_node": step.ranks_per_node or per_node,
                }
            )
            for step, (ranks, per_node) in zip(self.steps, layouts, strict=True)
        ]
        return self.model_copy(update={"steps": steps})
