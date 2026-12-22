"""How JARVIS sized a planned build or check job, and the fact relay states when it did not.

JARVIS sizes the one-node job it builds (or checks) a package's software in, and
says how in the plan's ``install_job.time_estimate``: from the build time it
measured at the site, plus its startup, times its safety factor
(``jarvis_estimate``), or from the walltime the agent gave (``explicit``). With
nothing measured to estimate from, it falls back to the partition's longest
time (``partition_max_time``) or to no time limit of its own
(``scheduler_limit``). Neither is a size, so relay submits no such job and asks
nobody about it: it settles the operation with
:attr:`~clio_relay.jobs.refusals.RefusalReason.INSTALL_UNSIZED`, which names
what is unmeasured and what the job would hold, so the agent sizes it the way it
sizes a run, or asks the person.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

from clio_relay.adapters.charge import Charge
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.surface.guarding import cost_text

UNSIZED_SOURCES = frozenset({"partition_max_time", "scheduler_limit"})
"""JARVIS's ``time_estimate.source`` values that give the job no size of its own."""


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


def install_job(plan: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return the plan's ``install_job``: the build or check job's shape and sizing."""
    return _dict(plan.get("install_job")) if plan else {}


def time_estimate(plan: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return how JARVIS sized the planned job (``install_job.time_estimate``)."""
    return _dict(install_job(plan).get("time_estimate"))


def unsized(plan: Mapping[str, Any] | None) -> bool:
    """Say whether JARVIS gave the planned job no size of its own."""
    return time_estimate(plan).get("source") in UNSIZED_SOURCES


def unmeasured(plan: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """Return each package whose build time JARVIS has not measured, with JARVIS's basis."""
    estimate = _dict(time_estimate(plan).get("estimate"))
    found: list[dict[str, Any]] = []
    for item in cast(list[object], estimate.get("packages") or []):
        package = _dict(item)
        if package and package.get("seconds") is None:
            found.append(
                {
                    "package": package.get("pkg_id"),
                    "method": package.get("method"),
                    "basis": package.get("basis"),
                }
            )
    return found


def sizing_text(plan: Mapping[str, Any] | None, *, site: str) -> str | None:
    """Say how the planned job's time limit was sized, for its approval question."""
    estimate = time_estimate(plan)
    source = estimate.get("source")
    formula = estimate.get("formula")
    if source == "jarvis_estimate" and isinstance(formula, str) and formula:
        return f"JARVIS sized its time limit from the build time it measured on {site}: {formula}."
    if source == "explicit":
        return (
            "Its time limit is the duration the agent gave; if the build outgrows it, the job "
            "stops and installing again builds only the rest, as each job keeps what it built."
        )
    return None


def _shape(plan: Mapping[str, Any] | None, charge: Charge | None) -> str:
    job = install_job(plan)
    held = cost_text(charge) if charge is not None else None
    if held:
        return held
    nodes = job.get("nodes") or (plan.get("nodes") if plan else None) or 1
    whole = " whole" if job.get("exclusive") else ""
    partition = job.get("partition") or (plan.get("partition") if plan else None)
    where = f" on {partition}" if partition else ""
    time = job.get("time") or (plan.get("time") if plan else None)
    limit = f" for up to {time}" if time else " with no time limit of its own"
    return f"{nodes}{whole} node{'s' if nodes != 1 else ''}{where}{limit}"


def unsized_refusal(
    plan: Mapping[str, Any],
    charge: Charge | None,
    *,
    site_id: str,
    site: str,
    package: str,
    check: bool,
    run: bool,
) -> Refusal:
    """Return the fact that the planned build or check job has no size, and what to do."""
    estimate = time_estimate(plan)
    source = str(estimate.get("source") or "")
    what = "dependency check" if check else "build"
    missing = unmeasured(plan)
    named = "; ".join(
        str(item.get("basis") or f"{item.get('package')} ({item.get('method')})")
        for item in missing
    )
    why = named or str(estimate.get("why") or "nothing measured to estimate from")
    limit = _dict(estimate.get("partition_limit"))
    if source == "partition_max_time":
        longest = limit.get("max_time") or install_job(plan).get("time")
        bound = f"the partition's longest time ({longest})"
    else:
        bound = "no time limit of its own, only what the scheduler allows"
    then = ", then run again" if run else ""
    message = (
        f"JARVIS has no measured {what} time for {package} on {site} ({why}), so its {what} "
        f"job would take {bound}: {_shape(plan, charge)}. Relay submitted nothing and asked "
        f"nobody. Size the {what} as you size a run, a projection times a margin, and install "
        f"it with attributes.duration set to that many seconds, so the person approves a "
        f"sized job{then}; or ask the person how long to allow"
    )
    job = install_job(plan)
    return Refusal(
        RefusalReason.INSTALL_UNSIZED,
        message,
        site=site_id,
        size="unknown",
        job={
            "kind": "check" if check else "build",
            "nodes": job.get("nodes") or plan.get("nodes"),
            "exclusive": job.get("exclusive"),
            "partition": job.get("partition") or plan.get("partition"),
            "would_take_s": plan.get("time_limit_s"),
            "would_take_node_hours": charge.node_hours if charge is not None else None,
            "source": source,
            "partition_limit": limit or None,
        },
        unmeasured=missing,
        next_step="install_with_duration",
    )
