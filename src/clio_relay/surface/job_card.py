"""A job as one typed snapshot: what a host draws as the job's card.

The snapshot is plain JSON at :data:`JOB_META`. Relay sends the whole of it each
time, never a patch, and ``revision`` rises with every change of the operation,
so a host keeps the newest one per ``operation_id``. It rides as optional data:

- on the ask that confirms a submit, with phase ``planned``: in the
  elicitation's ``params._meta`` on an older connection, and on the
  ``input_required`` result's own ``_meta`` on a ``2026-07-28`` one, whose
  embedded requests carry no ``_meta``. The ask a guarded site raises for a
  command that submits a job carries one too (:func:`command_snapshot`), with
  kind ``exec_plan`` and no operation yet;
- in the result of ``run``, ``serve`` and ``describe(job=...)`` as
  ``structuredContent.job``, and ``describe(site=...)`` lists the site's jobs
  as ``jobs``;
- in each task status a task-shaped ``run`` or ``serve`` reports, in its ``_meta``;
- as the resource :data:`JOB_URI`. A ``serve`` task ends at readiness, so a
  host that keeps a service's card follows it there. Relay announces the
  resource updated (``notifications/resources/updated``, or the
  ``subscriptions/listen`` stream) on every write that changes the operation,
  whoever made it: a host's ``tasks/get``, relay's own look at open jobs, an
  answer, a cancel. A ``serve`` task's last status carries the card as it was
  then; the job's end, outcome and ``ended_at`` arrive on the resource.

An operation that ended before the scheduler got any job of it (relay refused
it, the person declined it, or its submit failed) is not a job: its card's
outcome is ``not_submitted`` (``declined`` when the person declined), with no
``job_id`` and no ``jobs``, and ``describe(site=...)`` leaves it out. Why it
ended is in the call's result, in relay's own words.

The text of each message stays the same, so a host that ignores the snapshot
loses nothing. ``checkpoint`` and ``health`` are typed so a host can wake on a
change without reading prose: ``checkpoint`` counts the outputs JARVIS recorded
with role ``checkpoint`` and names the newest (``revision``, ``written_at``),
and ``health`` says whether a live job is ``ok``, ``unobserved`` (relay's looks
fail) or ``failing`` (a step or component failed), with a ``reason`` code and
``since``. ``source`` says where the plan came from:

- ``jarvis`` for a package job JARVIS planned (:mod:`clio_relay.jarvis_plan`):
  the directives, components, couplings and script are JARVIS's plan, and each
  component's state and hosts are the latest line JARVIS wrote for it in
  ``components.jsonl``, or follow the job's state until JARVIS writes one;
- ``relay`` otherwise, from the job as relay records it, with no couplings and
  no script.

:data:`CONFIRM_META` is the org-level key for a tool that confirms its own side
effects with one typed ask. A tool's ``_meta`` declares it; a host that skipped
its own ask for the call says so in the request's ``params._meta`` with
:data:`CONFIRM_SERVER`.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, cast

from fastmcp import Context
from fastmcp_tasks.models import GetTaskResult
from pydantic import Field

from clio_relay import jarvis_graph, jarvis_plan, jarvis_submit
from clio_relay.adapters.hooks import Charge
from clio_relay.jobs import declines, endings
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.spec import JobSpec, PackageRef, ServiceSpec, flow_order, step_id
from clio_relay.packages import person_name, step_software
from clio_relay.surface import last_known, steps_view, submitted_jobs
from clio_relay.surface.card_clocks import clock_of, clocks, ended_on, started_on
from clio_relay.surface.endpoints import service_ready
from clio_relay.surface.guarding import cost_text
from clio_relay.surface.view_frames import card_views

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

JOB_META = "io.iowarp.clio-relay/job"
CONFIRM_META = "io.iowarp/confirm"
CONFIRM_TOOL: dict[str, Any] = {"version": 1}
CONFIRM_SERVER = "server"
CONFIRM_NOT_NEEDED = "not_needed"
"""On a result: the call acted only on answers given before it, or only observed."""
VERSION = 1
LISTED_ENDED = 20
"""How many ended jobs of a site ``describe(site=...)`` lists, newest first."""
JOB_URI = "relay://jobs/{operation_id}"
"""A resource holding one job's newest card; relay announces it updated on each change."""
NOT_SUBMITTED = "not_submitted"
"""The outcome of an operation that ended before the scheduler got any job of it."""


def job_uri(operation_id: str) -> str:
    """Return the resource URI of one job's card."""
    return JOB_URI.format(operation_id=operation_id)


class JobTaskResult(GetTaskResult):
    """A task status with relay's job snapshot in its ``_meta``."""

    meta: dict[str, Any] | None = Field(default=None, alias="_meta")


def flagged(ctx: Context) -> bool:
    """Say whether the host left this call's confirm to relay."""
    rc = ctx.request_context
    meta = getattr(rc, "meta", None) if rc is not None else None
    if not isinstance(meta, dict):
        return False
    return cast(dict[str, Any], meta).get(CONFIRM_META) == CONFIRM_SERVER


def not_needed(meta: dict[str, Any] | None) -> dict[str, Any]:
    """Return a result's ``_meta`` saying this call raised no confirm and needed none."""
    return {**(meta or {}), CONFIRM_META: CONFIRM_NOT_NEEDED}


def _phase(record: OperationRecord) -> str:
    return {
        OperationState.AWAITING_INPUT: "planned",
        OperationState.SUBMITTING: "submitted",
        OperationState.QUEUED: "queued",
        OperationState.RUNNING: "running",
    }.get(record.state, "ended")


def never_submitted(record: OperationRecord) -> bool:
    """Say whether the operation ended before the scheduler got any job of it.

    Such an operation is not a job: relay refused it, the person declined it, or
    its submit failed, and its call's result says which. Its card's outcome is
    :data:`NOT_SUBMITTED` (or ``declined``), and a site's job list leaves it out.
    """
    return record.state.final and not record.jobs and _job_id(record) is None


def _job_id(record: OperationRecord) -> str | None:
    if record.handle is not None:
        return record.handle.native_id
    install = _install_handle_dict(record)
    if install and install.get("native_id"):
        return str(install["native_id"])
    queue = cast(dict[str, Any], (record.result or {}).get("queue") or {})
    return str(queue["native_id"]) if queue.get("native_id") else None


def _outcome(record: OperationRecord) -> str | None:
    if record.state.final:
        end = (record.result or {}).get("end")
        if isinstance(end, dict) and cast(dict[str, Any], end).get("how") == "time_limit":
            return "time_limit"
    if record.state == OperationState.COMPLETED:
        return "succeeded" if record.exit_code in (0, None) else "failed"
    if record.state == OperationState.FAILED:
        return "failed"
    if record.state == OperationState.CANCELLED:
        return "declined" if declines.outcome(record) is not None else "cancelled"
    return None


def _end(record: OperationRecord) -> dict[str, Any] | None:
    """How the job ended (``how``, ``headline``, ``sentence``), once it has.

    ``sentence`` says what ended and why (``end.card_sentence``); where the output
    is lives only in ``output``: the start and end of the job's own stdout and
    stderr, each with its whole file's path, from the windows under ``result.logs``.
    """
    result = record.result or {}
    end = cast(dict[str, Any], result.get("end") or {})
    if not record.state.final or not end:
        return None
    found = {key: end.get(key) for key in ("how", "headline", "sentence")}
    found["sentence"] = end.get("card_sentence") or found["sentence"]
    logs = cast(dict[str, Any], result.get("logs") or {})
    keys = ("path", "size", "head", "head_to", "from", "text")
    found["output"] = {
        stream: {key: logs[stream][key] for key in keys if key in logs[stream]}
        for stream in cast(dict[str, Any], end.get("output") or {})
        if isinstance(logs.get(stream), dict)
    } or None
    return found


def _state(record: OperationRecord, outcome: str | None, *, service: bool) -> str:
    phase = _phase(record)
    if phase == "planned":
        return "planned"
    if phase in ("submitted", "queued"):
        return "waiting"
    if phase == "running":
        return "starting" if service and not service_ready(record) else "running"
    return {
        "succeeded": "done",
        "failed": "failed",
        "time_limit": "time_limit",
        NOT_SUBMITTED: "planned",
    }.get(outcome or "", "cancelled")


def _job(record: OperationRecord) -> JobSpec | None:
    try:
        if record.kind == "serve":
            return ServiceSpec.model_validate(record.spec).job
        if record.kind == "run":
            return JobSpec.model_validate(record.spec)
    except ValueError:
        return None
    return None


def _in_install_phase(record: OperationRecord) -> bool:
    if record.kind == "install":
        return True
    install = (record.result or {}).get("install")
    return isinstance(install, dict) and cast(dict[str, Any], install).get("stage") in (
        "asking",
        "installing",
    )


def _charge(record: OperationRecord) -> Charge | None:
    result = record.result or {}
    found = result.get("charge")
    if not isinstance(found, dict) and _in_install_phase(record):
        install = result.get("install")
        if isinstance(install, dict):
            found = cast(dict[str, Any], install).get("charge")
    try:
        return Charge.model_validate(found) if isinstance(found, dict) else None
    except ValueError:
        return None


def _pos_int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def _shape(
    plan: dict[str, Any],
    job: JobSpec | None,
    charge: Charge | None,
    components: list[dict[str, Any]],
) -> tuple[int | None, int | None, bool | None]:
    """Return ``(nodes, cores, exclusive)`` for the card header from one shared source."""
    install_job = (
        cast(dict[str, Any], plan.get("install_job"))
        if isinstance(plan.get("install_job"), dict)
        else {}
    )
    is_install = plan.get("action") in ("install", "install_check") or bool(install_job)
    if is_install:
        exclusive: bool | None = install_job.get("exclusive") is True
    elif charge is not None:
        exclusive = charge.exclusive
    elif isinstance(plan.get("exclusive"), bool):
        exclusive = bool(plan.get("exclusive"))
    elif job is not None:
        exclusive = bool(job.resources.exclusive_node_use)
    else:
        exclusive = None

    nodes: int | None = None
    if charge is not None and charge.nodes > 0:
        nodes = charge.nodes
    else:
        nodes = _pos_int(install_job.get("nodes")) or _pos_int(plan.get("nodes"))
        if nodes is None:
            comp_nodes = sum(n for item in components if (n := _pos_int(item.get("nodes"))))
            if comp_nodes > 0:
                nodes = comp_nodes
            elif job is not None:
                nodes = job.resources.nodes()

    if exclusive is True:
        cores: int | None = None
    elif charge is not None and charge.cores_claimed is not None:
        cores = charge.cores_claimed
    elif is_install:
        ntasks = _pos_int(install_job.get("ntasks")) or 1
        cpus = _pos_int(install_job.get("cpus_per_task"))
        cores = ntasks * cpus if cpus is not None else ntasks
    else:
        comp_cores = sum(c for item in components if (c := _pos_int(item.get("cores"))))
        if comp_cores > 0:
            cores = comp_cores
        elif job is not None:
            cores = job.resources.claimed_cores()
        else:
            cores = None
    return nodes, cores, exclusive


def _charge_card(charge: Charge | None) -> dict[str, Any] | None:
    """Return the structured spend summary for ``JobSnapshot``, or None when unpriced."""
    if charge is None:
        return None
    return {
        "nodes": charge.nodes,
        "exclusive": charge.exclusive,
        "ranks": charge.ranks,
        "ranks_per_node": charge.ranks_per_node,
        "threads_per_rank": charge.threads_per_rank,
        "steps": [
            {
                "package": step.package,
                "host_slice": step.host_slice,
                "nodes": step.nodes,
                "ranks": step.ranks,
                "ranks_per_node": step.ranks_per_node,
            }
            for step in charge.steps
        ],
        "cores_claimed": charge.cores_claimed,
        "cores_per_node": charge.cores_per_node,
        "threads_per_node": charge.threads_per_node,
        "walltime_s": charge.walltime_s,
        "amount": charge.amount,
        "unit": charge.unit,
        "node_hours": charge.node_hours,
        "billing": charge.billing,
        "billing_source": charge.billing_source,
        "summary": cost_text(charge),
    }


def _step_nodes(charge: Charge | None, steps: list[PackageRef], index: int) -> int | None:
    if charge is None:
        return None
    if len(steps) == 1 or not charge.steps:
        return charge.nodes
    shares = charge.steps
    return shares[index].nodes if index < len(shares) else None


def _components(
    record: OperationRecord,
    job: JobSpec | None,
    charge: Charge | None,
    state: str,
    titles: dict[str, str],
) -> list[dict[str, Any]]:
    held = state in ("running", "starting")
    serve = record.kind == "serve"

    def component(
        id_: str, label: str, package: str | None, role: str, nodes: int | None, **extra: Any
    ) -> dict[str, Any]:
        running = state == "running"
        return {
            "id": id_,
            "label": label,
            "package": package,
            "role": role,
            "nodes": nodes,
            "state": state,
            "nodes_allocated": (nodes or 0) if held else 0,
            "nodes_running": (nodes or 0) if held and running else 0,
            "hosts": [],
            **extra,
        }

    if record.kind == "install":
        # An install's own job shows in JARVIS's plan once it is submitted; before
        # that there is nothing to draw, and a lone "install" tile says nothing.
        return []
    if job is None:
        return []
    steps = job.steps()
    if not steps:
        name = PurePosixPath(job.executable or "job").name or "job"
        ranks = charge.ranks if charge else None
        role = "service" if serve else "compute"
        return [component("job", name, None, role, charge.nodes if charge else None, ranks=ranks)]
    names = jarvis_submit.step_names(steps)
    found: list[dict[str, Any]] = []
    for index, (step, name) in enumerate(zip(steps, names, strict=True)):
        role = "service" if step.service or (serve and len(steps) == 1) else "compute"
        found.append(
            component(
                name,
                person_name(step.name, titles),
                step.name,
                role,
                _step_nodes(charge, steps, index),
                ranks=charge.ranks if charge and len(steps) == 1 else None,
                host_slice=step.nodes(),
            )
        )
    return _reported(record, found, state)


def _lines(record: OperationRecord, state: str) -> dict[str, dict[str, Any]]:
    """The latest line JARVIS wrote for each component, as of the scheduler's live state.

    JARVIS writes every component ``waiting`` with reason ``queued`` and no hosts
    at submit, from the login node, and its next lines only from inside the
    allocation. Once the scheduler runs the job, that submit line is the queue's
    past, not the component's state: the component follows the job's state
    until JARVIS writes from the allocation.
    """
    lines = {
        str(line.get("component")): line
        for line in cast(list[dict[str, Any]], (record.result or {}).get("components") or [])
    }
    if state in ("planned", "waiting"):
        return lines
    return {
        key: line
        for key, line in lines.items()
        if not (line.get("state") == "waiting" and line.get("reason") == "queued")
        or line.get("hosts")
    }


def _reported(
    record: OperationRecord, found: list[dict[str, Any]], state: str
) -> list[dict[str, Any]]:
    """Each step in the state JARVIS last wrote for it, so a crashed service shows apart."""
    lines = _lines(record, state)
    if not lines or state == "planned":
        return found
    for item in found:
        line = lines.get(str(item["id"]))
        if line is None:
            continue
        current = str(line.get("state") or state)
        if state in jarvis_plan.TERMINAL and current not in jarvis_plan.TERMINAL:
            current = state
        hosts = cast(list[str], line.get("hosts") or [])
        if hosts:
            item["hosts"] = hosts
            item["nodes_allocated"] = len(hosts) if state in ("running", "starting") else 0
        item["state"] = current
        item["nodes_running"] = item["nodes_allocated"] if current == "running" else 0
        item["reason"] = line.get("reason")
    return found


def _handle_plan_data(data: Any) -> dict[str, Any] | None:
    """Read the JARVIS plan from a handle's ``data`` dict, including a worker-wrapped handle."""
    if not isinstance(data, dict):
        return None
    mapping = cast(dict[str, Any], data)
    found = mapping.get(jarvis_plan.KEY)
    if not isinstance(found, dict):
        remote = mapping.get("remote")
        if isinstance(remote, dict):
            remote_data = cast(dict[str, Any], remote).get("data")
            if isinstance(remote_data, dict):
                found = cast(dict[str, Any], remote_data).get(jarvis_plan.KEY)
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


def _install_handle_dict(record: OperationRecord) -> dict[str, Any] | None:
    """Return the serialized active install handle from ``record.result``, if any."""
    install = (record.result or {}).get("install")
    if not isinstance(install, dict):
        return None
    install_map = cast(dict[str, Any], install)
    if install_map.get("stage") != "installing":
        return None
    handle = install_map.get("handle")
    return cast(dict[str, Any], handle) if isinstance(handle, dict) else None


def _plan(record: OperationRecord) -> dict[str, Any] | None:
    """The plan JARVIS submitted the job with, else the one its card showed."""
    if record.handle and (found := _handle_plan_data(record.handle.data)) is not None:
        return found
    if (ih := _install_handle_dict(record)) is not None and (
        found := _handle_plan_data(ih.get("data"))
    ) is not None:
        return found
    found = (record.result or {}).get(jarvis_plan.KEY)
    if not isinstance(found, dict) and _in_install_phase(record):
        install = (record.result or {}).get("install")
        if isinstance(install, dict):
            found = cast(dict[str, Any], install).get("plan")
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


def _planned(
    record: OperationRecord, plan: dict[str, Any], state: str, titles: dict[str, str]
) -> list[dict[str, Any]]:
    """The components of JARVIS's plan, each in the state JARVIS last wrote for it.

    A component JARVIS gives no label of its own (none, or its default: the
    package's short name or the step id) is named as the person knows its
    package (:func:`~clio_relay.packages.person_name`): its contract's title,
    else its short name.
    """
    held = state in ("running", "starting")
    lines = _lines(record, state)
    found: list[dict[str, Any]] = []
    install_job = (
        cast(dict[str, Any], plan.get("install_job"))
        if isinstance(plan.get("install_job"), dict)
        else {}
    )
    is_install_action = plan.get("action") in ("install", "install_check")
    install_exclusive = install_job.get("exclusive") is True
    install_cores = (
        None
        if install_exclusive
        else (install_job.get("cpus_per_task") or install_job.get("ntasks"))
    )
    install_label = (
        "Dependency check"
        if plan.get("action") == "install_check"
        else ("Build" if install_exclusive else "Install")
    )
    for item in cast(list[dict[str, Any]], plan.get("components") or []):
        nodes = item.get("nodes")
        line = lines.get(str(item.get("id"))) if state != "planned" else None
        current = str(line.get("state") or state) if line else state
        if (
            line
            and state in ("done", "failed", "cancelled", "time_limit")
            and current not in (*jarvis_plan.TERMINAL, "time_limit")
        ):
            current = state
        hosts = cast(list[str], (line or {}).get("hosts") or [])
        allocated = len(hosts) if hosts else (nodes or 0) if held else 0
        is_jarvis_install = is_install_action and item.get("package") == "jarvis.install"
        label = install_label if is_jarvis_install else _component_label(item, titles)
        entry: dict[str, Any] = {
            "id": item.get("id"),
            "label": label,
            "package": item.get("package"),
            "role": jarvis_plan.role(plan, item),
            "nodes": nodes,
            "ranks": item.get("ranks"),
            "host_slice": item.get("host_slice"),
            "node_range": item.get("node_range"),
            "state": current,
            "nodes_allocated": allocated,
            "nodes_running": allocated if current == "running" else 0,
            "hosts": hosts,
            "reason": (line or {}).get("reason"),
        }
        if is_jarvis_install:
            if install_cores is not None:
                entry["cores"] = install_cores
            if install_exclusive:
                entry["exclusive"] = True
        found.append(entry)
    if is_install_action and not any(item.get("nodes") for item in found):
        nodes = install_job.get("nodes") or plan.get("nodes") or 1
        allocated = nodes if held else 0
        fallback: dict[str, Any] = {
            "id": "install",
            "label": install_label,
            "package": None,
            "role": "install",
            "nodes": nodes,
            "ranks": install_job.get("ntasks") or 1,
            "host_slice": None,
            "node_range": None,
            "state": state,
            "nodes_allocated": allocated,
            "nodes_running": allocated if state == "running" else 0,
            "hosts": [],
            "reason": None,
        }
        if install_cores is not None:
            fallback["cores"] = install_cores
        if install_exclusive:
            fallback["exclusive"] = True
        found = [fallback]
    return found


def _component_label(item: dict[str, Any], titles: dict[str, str]) -> Any:
    """A planned component's name for the person.

    JARVIS writes its default label, the package's short name or the step id,
    when nobody set one; relay names that component by its contract title
    instead, as the run approval does. A label set on purpose is kept.
    """
    package = item.get("package")
    label = item.get("label")
    if not package:
        return label or item.get("id")
    defaults = {str(package).rsplit(".", 1)[-1], str(item.get("id"))}
    if label and str(label) not in defaults:
        return label
    return person_name(str(package), titles)


def _couplings(plan: dict[str, Any], job: JobSpec | None) -> list[dict[str, Any]]:
    """JARVIS's couplings, else the job's own: producer to consumer, by component id."""
    keys = ("from", "to", "kind", "label", "source")
    couplings = cast(list[dict[str, Any]], plan.get("couplings") or [])
    if couplings:
        return [{key: edge.get(key) for key in keys} for edge in couplings]
    if job is None or not job.couplings:
        return []
    steps = job.steps()
    return [
        {
            "from": step_id(steps, edge.producer),
            "to": step_id(steps, edge.consumer),
            "kind": edge.kind,
            "label": edge.label or edge.kind,
            "source": "relay",
        }
        for edge in job.couplings
    ]


def _in_flow_order(
    components: list[dict[str, Any]], couplings: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Order ``components`` producer before consumer; each keeps its ``launch_order``."""
    ids = [str(item.get("id")) for item in components]
    for index, item in enumerate(components, start=1):
        item["launch_order"] = index
    edges = [(str(edge.get("from")), str(edge.get("to"))) for edge in couplings]
    if not edges or len(set(ids)) < len(ids):
        return components
    by_id = dict(zip(ids, components, strict=True))
    return [by_id[id_] for id_ in flow_order(ids, edges)]


def _scheduler(service: RelayService, record: OperationRecord) -> str | None:
    try:
        config = service.site(record.site).config
    except Exception:  # noqa: BLE001 - a removed site still has its records
        return None
    found = config.get("scheduler")
    return found if isinstance(found, str) and found not in ("auto", "none", "") else None


def _site(service: RelayService, site_id: str) -> dict[str, Any]:
    try:
        return {"id": site_id, "label": service.site(site_id).title}
    except Exception:  # noqa: BLE001 - a removed site still has its records
        return {"id": site_id, "label": site_id}


def started(record: OperationRecord) -> datetime | None:
    """When the job itself started, not the operation (:func:`card_clocks.started_on`)."""
    return started_on(record)[0]


def held_for(record: OperationRecord) -> tuple[float | None, int | None]:
    """How long a running job has held its nodes, in seconds, and how many nodes.

    The nodes are the job's charge (JARVIS's sizing), else its own request.
    """
    since = started(record) if record.state == OperationState.RUNNING else None
    elapsed = max(0.0, (datetime.now(UTC) - since).total_seconds()) if since else None
    charge = _charge(record)
    nodes = charge.nodes if charge is not None and charge.nodes else None
    if nodes is None and (job := _job(record)) is not None:
        nodes = job.resources.nodes()
    return elapsed, nodes


def charged(record: OperationRecord) -> float | None:
    """The node-hours the person was shown for the job at its submit, None when unknown."""
    charge = _charge(record)
    return charge.node_hours if charge is not None else None


def pilot(record: OperationRecord) -> bool:
    """Whether the operation's job is a pilot (``JobSpec.pilot``): a run's spec, or a
    serve's ``spec.job``. The one place that decides it, for every job kind."""
    job = _job(record)
    return job is not None and job.pilot


def _titles(service: RelayService, site: str, job: JobSpec | None) -> dict[str, str]:
    """The job's packages' contract titles, by package name, for the components' labels."""
    return service.packages.titles(site) if job is not None and job.steps() else {}


def _software(
    service: RelayService, site: str, job: JobSpec | None
) -> dict[str, list[dict[str, str]]]:
    """Each package's typed software entries, honoring step ``install_query`` overrides."""
    if job is None or not job.steps():
        return {}
    catalog = service.packages.software(site)
    resolved: dict[str, list[dict[str, str]]] = {
        pkg: [dict(item) for item in items] for pkg, items in catalog.items()
    }
    for step in job.steps():
        items = step_software(step, catalog)
        if items:
            resolved[step.name] = items
    return resolved


def _attach_software(
    components: list[dict[str, Any]], software_by_pkg: dict[str, list[dict[str, str]]]
) -> list[dict[str, str]]:
    """Attach typed ``software`` to matching components and return the card's deduplicated list."""
    if not software_by_pkg:
        return []
    card_software: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for item in components:
        pkg = item.get("package")
        entries = software_by_pkg.get(str(pkg)) if pkg else None
        if not entries:
            continue
        item["software"] = [dict(sw) for sw in entries]
        for sw in entries:
            name = sw.get("name", "")
            ver = sw.get("version", "")
            key = (name.lower(), ver)
            if name and ver and key not in seen:
                seen.add(key)
                card_software.append({"name": name, "version": ver})
    return card_software


_SPACK_SPEC_END = re.compile(r"[\s+~^%]")


def _installed_what(item: dict[str, Any], titles: dict[str, str]) -> str:
    """One thing an install builds: JARVIS's spec (for Spack, its root), else the package."""
    spec = str(item.get("spec") or "").strip()
    if spec and item.get("method") in (None, "", "spack"):
        spec = _SPACK_SPEC_END.split(spec, maxsplit=1)[0]
    return spec or person_name(str(item.get("package") or ""), titles)


def job_label(service: RelayService, record: OperationRecord, *, check: bool = False) -> str | None:
    """What the job is called, in the words its ask used.

    A run reads "Run" and what it runs, a service "Serve" and what it serves
    (:func:`~clio_relay.surface.steps_view.what`), so a host lists the job by the
    name the person approved. An install reads "Install" and what it installs:
    once JARVIS's check has reported, that is the spec of each package it builds
    (a Spack spec's root, such as ``lammps@20240829.1``); before, or when the site
    already has every one, the packages the install names. A check job
    (``check``, or a plan whose action is the check) reads "Check" instead.
    """
    if record.kind in ("run", "serve"):
        ran = _job(record)
        what = steps_view.what(ran, _titles(service, record.site, ran)) if ran else None
        return f"{'Serve' if record.kind == 'serve' else 'Run'} {what}" if what else None
    if record.kind != "install":
        return None
    install = cast(dict[str, Any], (record.result or {}).get("install") or {})
    summary = cast(dict[str, Any], install.get("summary") or {})
    builds = cast(list[Any], summary.get("build") or [])
    built = [cast(dict[str, Any], item) for item in builds if isinstance(item, dict)]
    try:
        job: JobSpec | None = JobSpec.model_validate(record.spec)
    except ValueError:
        job = None
    titles = _titles(service, record.site, job)
    if built:
        names = [_installed_what(item, titles) for item in built]
    else:
        names = [person_name(step.name, titles) for step in job.steps()] if job else []
    names = list(dict.fromkeys(name for name in names if name))
    if not names:
        return None
    plan = _plan(record) or {}
    verb = "Check" if check or plan.get("action") == "install_check" else "Install"
    return f"{verb} {', '.join(names)}"


def _checkpoint(record: OperationRecord) -> dict[str, Any] | None:
    """The checkpoints the job's packages reported: their count and the newest one.

    A checkpoint is an output JARVIS recorded with role ``checkpoint``; one written
    again in place raises its ``revision``. ``None`` when no package reported one.
    """
    written = [item for item in record.outputs if item.metadata.get("role") == "checkpoint"]
    if not written:
        return None
    latest = max(
        written,
        key=lambda item: (
            str(item.metadata.get("observed_at") or ""),
            int(item.metadata.get("revision") or 0),
        ),
    )
    return {
        "count": len(written),
        "latest": {
            "name": latest.name,
            "path": latest.path,
            "state": latest.metadata.get("state"),
            "revision": latest.metadata.get("revision"),
            "written_at": latest.metadata.get("observed_at"),
        },
    }


HEALTH_STATES = ("ok", "unobserved", "failing")
"""A live job's ``health.state``, worst last; an ended or planned job has no health."""


def _health(
    record: OperationRecord, phase: str, components: list[dict[str, Any]]
) -> dict[str, Any] | None:
    """Whether a live job is well, as relay last saw it.

    ``failing``: JARVIS's records say a step or a component failed while the job is
    still up (``reason`` ``step_failed`` or ``component_failed``). ``unobserved``:
    relay's latest looks at the job failed (``observation_failed``), so its state is
    not known now. ``ok`` otherwise. ``since`` is when relay first saw the state, so
    it holds while the state does.
    """
    if phase not in ("submitted", "queued", "running"):
        return None
    result = record.result or {}
    step = cast(dict[str, Any], result.get("failed_step") or {})
    if step:
        return {
            "state": "failing",
            "reason": "step_failed",
            "message": endings.step_failed_line(step),
            "since": step.get("at"),
            "clock": clock_of(record.site, ("here", None)),
        }
    failed = [item for item in components if item.get("state") == "failed"]
    if failed:
        lines = {
            str(line.get("component")): line
            for line in cast(list[dict[str, Any]], result.get("components") or [])
        }
        first = failed[0]
        said = first.get("reason")
        line = lines.get(str(first.get("id"))) or {}
        return {
            "state": "failing",
            "reason": "component_failed",
            "message": f"{first.get('label') or first.get('id')} failed"
            + (f": {said}" if said else ""),
            "since": line.get("at"),
            "clock": clock_of(record.site, ("compute_node", line.get("clock")))
            if line.get("at")
            else None,
        }
    block = last_known.last_known(result)
    if block is not None:
        return {
            "state": "unobserved",
            "reason": "observation_failed",
            "message": last_known.status_line(record.state.value, block, record.updated_at),
            "since": block["unseen_since"],
            "seen_at": block["seen_at"],
            "clock": clock_of(record.site, ("here", None)),
        }
    return {"state": "ok", "reason": None, "message": None, "since": None, "clock": None}


_LINK_KEYS = ("requested", "carrying", "state", "since", "note", "event")


def _link(record: OperationRecord) -> dict[str, Any] | None:
    """A live job's link: which protocol carries it, whether it is ``up``,
    ``reconnecting`` or ``down``, and since when.

    A service's is its forward's, as the forward last saw it, with the service's own
    line (``endpoint_note``), how often its desktop port was bound again
    (``rebinds``) and how often its program was started again in its job
    (``relaunches``). Any other job's is the link that carries relay's calls to its site,
    as of relay's last look at the job (``result.site_link``); it has no endpoint, so
    those two are None. A site with no held link (ssh's connection per call) has none.
    """
    if record.state.final:
        return None
    result = record.result or {}
    if record.kind == "serve":
        endpoint = result.get("endpoint")
        if not isinstance(endpoint, dict):
            return None
        held = cast(dict[str, Any], endpoint)
        link = held.get("link")
        if not isinstance(link, dict):
            return None
        shown = {key: cast(dict[str, Any], link).get(key) for key in _LINK_KEYS}
        return {
            **shown,
            "endpoint_note": held.get("note"),
            "rebinds": held.get("rebinds") or 0,
            "relaunches": held.get("relaunches") or 0,
        }
    link = result.get(last_known.SITE_LINK)
    if not isinstance(link, dict):
        return None
    shown = {key: cast(dict[str, Any], link).get(key) for key in _LINK_KEYS}
    return {**shown, "endpoint_note": None, "rebinds": None, "relaunches": None}


def snapshot(service: RelayService, record: OperationRecord) -> dict[str, Any] | None:
    """Return the operation's job card, or ``None`` for an operation that is not a job."""
    if record.kind not in ("run", "serve", "install"):
        return None
    job = _job(record)
    charge = _charge(record)
    phase = _phase(record)
    queue = cast(dict[str, Any], (record.result or {}).get("queue") or {})
    job_id = _job_id(record)
    outcome = _outcome(record)
    if outcome != "declined" and never_submitted(record):
        outcome = NOT_SUBMITTED
    state = _state(record, outcome, service=record.kind == "serve")
    began, began_on = started_on(record)
    ended, ended_clock = ended_on(record)
    bound = (record.result or {}).get("bound_ended_at") if record.kind == "serve" else None
    site = _site(service, record.site)
    walltime = charge.walltime_s if charge else None
    if walltime is None and job is not None and job.attributes.duration is not None:
        walltime = job.attributes.duration.total_seconds()
    plan = _plan(record) or {}
    walltime = plan.get("time_limit_s") or queue.get("time_limit_s") or walltime
    facts = cast(dict[str, Any] | None, (record.result or {}).get("site_facts"))
    couplings = _couplings(plan, job)
    titles = _titles(service, record.site, job)
    software_by_pkg = _software(service, record.site, job)
    components = (
        _planned(record, plan, state, titles)
        if plan
        else _components(record, job, charge, state, titles)
    )
    software = _attach_software(components, software_by_pkg)
    ordered = _in_flow_order(components, couplings)
    nodes, cores, exclusive = _shape(plan, job, charge, ordered)
    card: dict[str, Any] = {
        "version": VERSION,
        "operation_id": record.operation_id,
        "resource": job_uri(record.operation_id),
        "kind": record.kind,
        "label": job_label(service, record),
        "software": software,
        "job_id": job_id,
        "revision": int(record.last_change.timestamp() * 1000),
        "updated_at": record.last_change.isoformat(),
        "source": "jarvis" if plan else "relay",
        "site": site,
        "scheduler": plan.get("scheduler") or queue.get("provider") or _scheduler(service, record),
        "phase": phase,
        "outcome": outcome,
        "end": _end(record),
        "partition": plan.get("partition")
        or (charge.queue if charge else None)
        or queue.get("partition"),
        "account": plan.get("account") or (charge.account if charge else None),
        "qos": plan.get("qos"),
        "nodes": nodes,
        "cores": cores,
        "exclusive": exclusive,
        "charge": _charge_card(charge),
        "time_limit_s": None if walltime is None else int(walltime),
        "started_at": began.isoformat() if began else None,
        "ended_at": ended.isoformat() if ended else None,
        "bound_ended_at": bound,
        "clocks": clocks(
            str(site.get("label") or record.site),
            {
                "started_at": (began, began_on),
                "ended_at": (ended, ended_clock),
                "bound_ended_at": (bound, ("here", None)),
            },
        ),
        "link": _link(record),
        "queue": (
            {
                "reason": queue.get("reason"),
                "position": None,
                "estimated_start": queue.get("estimated_start"),
            }
            if phase == "queued" and queue
            else None
        ),
        "components": ordered,
        "couplings": couplings,
        "checkpoint": _checkpoint(record),
        "views": card_views(record),
        "health": _health(record, phase, components),
        "advisories": jarvis_plan.advisories(plan, facts),
        "settled_at_launch": jarvis_plan.advisories(plan, facts, settled=True),
        "script": plan.get("script"),
    }
    card["jobs"] = submitted_jobs.cards(record, str(site.get("label") or record.site), card)
    return card


def _seconds(value: object) -> int | None:
    """Return a ``HH:MM:SS`` (or ``D-HH:MM:SS``) wall time in seconds."""
    if not isinstance(value, str) or not value:
        return None
    days, _, clock = value.rpartition("-")
    try:
        hours, minutes, seconds = (int(part) for part in clock.split(":"))
        return int(days or 0) * 86400 + hours * 3600 + minutes * 60 + seconds
    except ValueError:
        return None


def command_snapshot(
    service: RelayService,
    site_id: str,
    *,
    plan_kind: str,
    summary: str,
    argv_sha256: str,
    offer: dict[str, Any] | None,
) -> dict[str, Any]:
    """Return the planned card of a guarded command that submits a job.

    The command is not an operation yet, so the card has no ``operation_id`` and no
    ``resource``; ``kind`` is ``exec_plan`` and ``argv_sha256`` binds it to the command.
    ``offer`` is the pipeline relay itself offered for this exact command in
    ``describe`` (the resource graph's collect): its packages are the components,
    producer first when its ``couplings`` say so. Without one, the card is the plan
    as one component.
    """
    pipeline = cast(dict[str, Any], (offer or {}).get("pipeline") or {})
    directives = cast(dict[str, Any], pipeline.get("scheduler") or {})
    pkgs = cast(list[dict[str, Any]], pipeline.get("pkgs") or [])
    nodes = directives.get("nodes")
    nodes = nodes if isinstance(nodes, int) else None
    components: list[dict[str, Any]] = []
    titles = service.packages.titles(site_id) if pkgs else {}
    for pkg in pkgs:
        pkg_type = str(pkg.get("pkg_type") or "")
        id_ = str(pkg.get("pkg_name") or pkg_type.rpartition(".")[2] or pkg_type)
        if pkg_type == jarvis_graph.PKG_TYPE:
            label = jarvis_graph.LABEL
        else:
            label = titles.get(pkg_type) or id_
        components.append(_command_component(id_, label, pkg_type or None, nodes, len(pkgs)))
    if not components:
        components.append(_command_component(plan_kind, plan_kind, None, nodes, 1))
    keys = ("from", "to", "kind", "label")
    couplings = [
        {**{key: edge.get(key) for key in keys}, "source": "relay"}
        for edge in cast(list[dict[str, Any]], pipeline.get("couplings") or [])
    ]
    for edge in couplings:
        edge["label"] = edge["label"] or edge["kind"]
    now = datetime.now(UTC)
    return {
        "version": VERSION,
        "operation_id": None,
        "resource": None,
        "kind": "exec_plan",
        "label": None,
        "plan_kind": plan_kind,
        "summary": summary,
        "argv_sha256": argv_sha256,
        "job_id": None,
        "revision": int(now.timestamp() * 1000),
        "updated_at": now.isoformat(),
        "source": "relay",
        "site": _site(service, site_id),
        "scheduler": (offer or {}).get("scheduler"),
        "phase": "planned",
        "outcome": None,
        "end": None,
        "partition": (offer or {}).get("queue"),
        "account": None,
        "qos": None,
        "time_limit_s": _seconds(directives.get("time")),
        "started_at": None,
        "ended_at": None,
        "bound_ended_at": None,
        "clocks": {},
        "link": None,
        "queue": None,
        "components": _in_flow_order(components, couplings),
        "couplings": couplings,
        "checkpoint": None,
        "views": [],
        "health": None,
        "advisories": [],
        "settled_at_launch": [],
        "script": None,
        "jobs": [],
    }


def _command_component(
    id_: str, label: str, package: str | None, nodes: int | None, count: int
) -> dict[str, Any]:
    return {
        "id": id_,
        "label": label,
        "package": package,
        "role": "compute",
        "nodes": nodes if count == 1 else None,
        "ranks": None,
        "host_slice": None,
        "node_range": None,
        "state": "planned",
        "nodes_allocated": 0,
        "nodes_running": 0,
        "hosts": [],
        "reason": None,
    }


def site_jobs(service: RelayService, site_id: str) -> list[dict[str, Any]]:
    """Return the site's open jobs and its latest ended ones, newest first.

    An operation that ended before the scheduler got any job of it is not a job,
    so it is not listed.
    """
    records = sorted(
        (r for r in service.operations.all() if r.site == site_id),
        key=lambda r: r.created_at,
        reverse=True,
    )
    ended = [r for r in records if r.state.final and not never_submitted(r)]
    shown = [r for r in records if not r.state.final]
    shown += ended[:LISTED_ENDED]
    shown.sort(key=lambda r: r.created_at, reverse=True)
    return [card for r in shown if (card := snapshot(service, r)) is not None]
