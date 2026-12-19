"""The asks the guard's decision and the price add to an operation (RL24, RL25)."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, cast

from clio_relay.adapters.charge import Charge, charge_steps
from clio_relay.adapters.hooks import Ask, GuardDecision
from clio_relay.jobs.records import OperationRecord
from clio_relay.jobs.spec import Layout, PackageRef, canonical_digest
from clio_relay.sites.models import SiteEntry

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

PILOT_LINE = (
    "- A pilot: it ends when its rate settles. This yes covers ending it then, so "
    "the agent's cancel asks nothing more."
)


def _duration(seconds: float) -> str:
    """Say a walltime as a person reads it, such as ``2 h``, ``1 h 30 min`` or ``10 min``."""
    if seconds < 60:
        return f"{seconds:g} s"
    minutes = round(seconds / 60)
    if minutes < 60:
        return f"{minutes} min"
    hours, rest = divmod(minutes, 60)
    return f"{hours} h" if rest == 0 else f"{hours} h {rest} min"


def _hours_text(value: float, unit: str) -> str:
    """Say an hour count the way a person reads it: ``1 node-hour``, ``about 0.17 core-hours``."""
    if 0 < value < 0.01:
        return f"under 0.01 {unit}s"
    if value >= 10:
        shown = f"{round(value):d}"
    elif value >= 1:
        shown = f"{round(value, 1):g}"
    else:
        shown = f"{value:.2g}"
    about = "" if math.isclose(float(shown), value, rel_tol=1e-9) else "about "
    return f"{about}{shown} {unit}{'' if shown == '1' else 's'}"


def node_hours_text(value: float) -> str:
    """Say a node-hour count the way a person reads it: ``1 node-hour``, ``about 0.17 node-hours``.

    Two significant digits under one, one decimal under ten, whole numbers above;
    a rounded count says "about".
    """
    return _hours_text(value, "node-hour")


def _shared_where(charge: Charge) -> str:
    """Describe the cores a shared job holds (e.g. ``1 of 20 cores`` or ``1 core``)."""
    claimed = charge.cores_claimed
    if claimed is None:
        return _plural(charge.nodes, "node")
    if charge.cores_per_node is not None:
        total = charge.nodes * charge.cores_per_node
        where = f"{claimed} of {total} cores"
        if charge.nodes > 1:
            where += f" across {_plural(charge.nodes, 'node')}"
        return where
    where = _plural(claimed, "core")
    if charge.nodes > 1:
        where += f" on {_plural(charge.nodes, 'node')}"
    return where


def node_cores_text(charge: Charge) -> str | None:
    """Say what one node holds in the person's terms: ``20 cores`` or ``20 cores (40 threads)``.

    None when the resource graph does not say the node's physical cores.
    """
    cores = charge.cores_per_node
    if cores is None:
        return None
    threads = charge.threads_per_node
    text = _plural(cores, "core")
    if threads is not None and threads > cores:
        text += f" ({threads} threads)"
    return text


def cost_text(charge: Charge) -> str | None:
    """Say a job's most use in words, phrased in what the job actually holds."""
    if charge.walltime_s is None:
        return None
    duration = _duration(charge.walltime_s)
    if (
        charge.unit == "core-hours"
        and charge.amount is not None
        and charge.cores_claimed is not None
    ):
        where = _shared_where(charge)
        core_part = _hours_text(charge.amount, "core-hour")
        if charge.node_hours is not None:
            nh_part = node_hours_text(charge.node_hours)
            return f"up to {duration} on {where} ({core_part}, {nh_part})"
        return f"up to {duration} on {where} ({core_part})"
    if charge.node_hours is None:
        return None
    if charge.exclusive:
        nodes = "1 whole node" if charge.nodes == 1 else f"{charge.nodes} whole nodes"
        held = node_cores_text(charge)
        if held is None:
            return f"up to {duration} on {nodes} ({node_hours_text(charge.node_hours)})"
        nodes += f" of {held}" if charge.nodes == 1 else f" of {held} each"
        return f"up to {duration} on {nodes}, {node_hours_text(charge.node_hours)}"
    if charge.billing == "per_node" and charge.cores_claimed is not None:
        where = _shared_where(charge)
        source = charge.billing_source or "site resource graph"
        return (
            f"up to {duration} on {where} "
            f"({node_hours_text(charge.node_hours)}; site charges per node, per {source})"
        )
    nodes = _plural(charge.nodes, "node")
    return f"up to {duration} on {nodes} ({node_hours_text(charge.node_hours)})"


def _plural(count: int, word: str) -> str:
    return f"{count} {word}" if count == 1 else f"{count} {word}s"


def _step_lines(charge: Charge, steps: Sequence[PackageRef]) -> list[str]:
    """Say which of the allocation's nodes each step of a pipeline gets, and its ranks."""
    shares = charge.steps or (charge_steps(steps, charge.nodes) if len(steps) >= 2 else [])
    if len(shares) < 2:
        return []
    lines = ["- Pipeline, one allocation:"]
    for number, share in enumerate(shares, start=1):
        if share.host_slice is None:
            where = "all the nodes"
        else:
            count = "" if share.nodes is None else f", {_plural(share.nodes, 'node')}"
            where = f"nodes {share.host_slice}{count}"
        if share.ranks is not None:
            where += f", {_plural(share.ranks, 'rank')}"
            if share.ranks_per_node is not None and share.ranks != share.ranks_per_node:
                where += f" ({share.ranks_per_node} per node)"
        elif share.ranks_per_node is not None:
            where += f", {_plural(share.ranks_per_node, 'rank')} per node"
        lines.append(f"  {number}. {share.package} on {where}")
    return lines


def _layout(layout: Layout) -> str:
    parts = [_plural(layout.nodes, "node")]
    if layout.ranks_per_node is not None:
        parts.append(f"{_plural(layout.ranks_per_node, 'rank')} per node")
    if layout.threads_per_rank is not None:
        parts.append(f"{_plural(layout.threads_per_rank, 'thread')} per rank")
    if layout.walltime_s is not None:
        parts.append(_duration(layout.walltime_s))
    if layout.queue:
        parts.append(f"queue {layout.queue}")
    text = ", ".join(parts)
    return f"{text} ({layout.note})" if layout.note else text


def _sizing_lines(charge: Charge) -> list[str]:
    """Say why the job asks for its layout, and what else would work."""
    lines: list[str] = []
    if charge.rationale:
        lines.append(f"- Why: {charge.rationale}")
    if charge.alternatives:
        lines.append("- Alternatives:")
        lines.extend(f"  - {_layout(layout)}" for layout in charge.alternatives)
    return lines


def approval_message(
    action: str,
    site: SiteEntry,
    charge: Charge,
    steps: Sequence[PackageRef] = (),
    *,
    pilot: bool = False,
    exclusive: bool = False,
    sizing: str | None = None,
) -> str:
    """Say what the person approves when the price needs an approval.

    The first line is the question, and it names the cost, so neither the
    yes nor the evidence repeats it. Short lines follow with what the job asks
    the scheduler for (nodes, ranks per node, cores per rank, whole nodes when
    ``exclusive``, memory), then ``sizing``: how the job's Slurm CPUs per rank
    are sized (:func:`~clio_relay.site.graph.sized`), or why that is not known
    yet, so the yes sees it. A pipeline's steps share the allocation; a list
    says which nodes (``host_slice``) each gets. Walltime and node-hours and the
    queue follow. When the job says why it asks for that layout, a "Why" line
    and its alternatives follow. A pilot (``JobSpec.pilot``) says it ends when
    its rate settles, so the yes covers the agent's cancel then
    (:data:`PILOT_LINE`).
    Then why relay asks and where the person changes that. It is plain
    Markdown, kept short so a client's question card shows it without
    scrolling.
    """
    known = (cost := cost_text(charge)) is not None
    if known:
        title = f"{action} on {site.title} for {cost}?"
    else:
        title = f"{action} on {site.title}? It sets no walltime, so its cost is unknown."
    nodes = f"- Nodes: {charge.nodes}"
    if charge.ranks_per_node is not None:
        nodes += f", {_plural(charge.ranks_per_node, 'rank')} per node"
        if charge.ranks is not None and charge.ranks != charge.ranks_per_node:
            nodes += f" ({charge.ranks} in all)"
    elif charge.ranks is not None:
        nodes += f", {_plural(charge.ranks, 'rank')} in all"
    if charge.threads_per_rank is not None:
        # The charge's threads_per_rank is the spec's cpu_cores_per_process (with_layout).
        nodes += f", {_plural(charge.threads_per_rank, 'core')} per rank"
    if charge.memory_mb is not None:
        nodes += f", {charge.memory_mb:g} MB per node"
    is_exclusive = exclusive or charge.exclusive
    if is_exclusive:
        nodes += ", whole nodes (exclusive)"
        held = node_cores_text(charge)
        if held is not None:
            nodes += f" of {held} each"
    if charge.walltime_s is None:
        walltime = "- Walltime: none set, so the scheduler's default limit applies"
    else:
        walltime = f"- Walltime: {_duration(charge.walltime_s)}"
        if charge.unit == "core-hours" and charge.amount is not None:
            walltime += f", up to {_hours_text(charge.amount, 'core-hour')}"
            if charge.node_hours is not None:
                walltime += f" ({node_hours_text(charge.node_hours)}) in all"
            else:
                walltime += " in all"
        elif charge.node_hours is not None:
            walltime += f", up to {node_hours_text(charge.node_hours)} in all"
            if (
                not is_exclusive
                and charge.billing == "per_node"
                and charge.cores_claimed is not None
            ):
                source = charge.billing_source or "site resource graph"
                walltime += f" (site charges shared jobs per node, per {source})"
    if charge.amount is not None and charge.unit not in ("node-hours", "core-hours"):
        walltime += f"; up to {charge.amount:g} {charge.unit}"
    queue = f"- Queue: {charge.queue or 'the scheduler default'}"
    if charge.account:
        queue += f", account {charge.account}"
    ask = site.spend.ask
    if isinstance(ask, str) or not known:
        why = (
            "Every job here asks for your approval."
            if ask == "always"
            else "A job whose cost is unknown asks for your approval."
        )
    else:
        why = f"A job above {ask:g} node-hours here asks for your approval."
    change = "Change this under Spending on the Compute page."
    return "\n".join(
        [
            title,
            "",
            nodes,
            *([f"- {sizing}"] if sizing else []),
            *_step_lines(charge, steps),
            walltime,
            queue,
            *_sizing_lines(charge),
            *([PILOT_LINE] if pilot else []),
            "",
            f"{why} {change}",
        ]
    )


def _review_title(binding: dict[str, Any], site: SiteEntry) -> str:
    """Head a review's choice with what it reviews, such as ``Review lammps 1.2 on Ares``."""
    listed = binding.get("packages")
    if isinstance(listed, list):
        return f"Review {len(cast(list[Any], listed))} packages on {site.title}"
    named = " ".join(str(binding[key]) for key in ("package", "version") if binding.get(key))
    return f"Review {named or 'the package'} on {site.title}"


async def review_asks(
    service: RelayService, site: SiteEntry, record: OperationRecord, decision: GuardDecision
) -> list[Ask]:
    """Turn the guard's package reviews into approve asks, one in flight per package digest.

    Each review in ``decision.data["asks"]`` has a ``message`` and a ``binding``
    (``kind: "package_review"``, ``package``, ``version``, ``package_hash`` and
    ``source``, or ``packages`` for several). A yes records the digest as reviewed
    on the site, whatever job asked, so the ask is bound to the site
    (``scope: "site"``), not to one job: operations that need the same review at
    once hold one ask, and its answer moves every holder
    (:func:`~clio_relay.surface.install_share.holders`). Asking the same decision
    again would not be a decision, nor would asking again for one answered yes
    that the guard has not yet recorded: that answered ask stands for the review
    (:func:`_review_in_flight`). JARVIS is set up on the site before any review:
    the review content comes from the site's root. Each answer says what it does,
    as the spend ask's does.
    """
    reviews: list[dict[str, Any]] = decision.data.get("asks", [])
    asks: list[Ask] = []
    with service.asks.locked(review_lock_id(site.id)):
        for review in reviews:
            binding = {**review["binding"], "site": site.id, "scope": "site"}
            ask = _review_in_flight(service, binding)
            if ask is None:
                ask = await service.ask_provider.approve(
                    site=site,
                    operation_id=record.operation_id,
                    message=review["message"],
                    binding=binding,
                    title=_review_title(review["binding"], site),
                    yes="Only what was reviewed runs.",
                    no="Nothing runs and nothing is spent.",
                    plain=False,
                )
                service.asks.put(ask.ask_id, ask)
            asks.append(ask)
    return asks


def review_lock_id(site_id: str) -> str:
    """The record lock relay holds while it looks for, or puts, a package review on ``site_id``."""
    return "package-review-" + hashlib.sha256(site_id.encode()).hexdigest()[:24]


def _review_in_flight(service: RelayService, binding: dict[str, Any]) -> Ask | None:
    """Return the review of the same packages a live operation holds: answered yes, or open.

    An ask names its operation from the moment it is made, before that
    operation's record lists it, so two calls that arrive together find each
    other. A yes the guard has not recorded yet is still that review: the guard
    records it the next time it looks, while a live operation holds it, so it is
    never asked again (:func:`~clio_relay.surface.confirm.after_reviews` looks
    once more). The caller holds :func:`review_lock_id`.
    """
    live = {
        other.operation_id: other for other in service.operations.all() if not other.state.final
    }
    held = {ask_id for other in live.values() for ask_id in other.asks}
    found: Ask | None = None
    for ask in service.asks.all():
        if (
            ask.kind != "approve"
            or ask.binding != binding
            or not (ask.operation_id in live or ask.ask_id in held)
        ):
            continue
        if ask.state == "accepted" and ask.binding_digest == canonical_digest(ask.binding):
            return ask
        if ask.state == "pending":
            found = found or ask
    return found
