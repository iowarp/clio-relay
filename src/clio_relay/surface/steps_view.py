"""How a package job's steps read: its label in a question, and its steps and couplings."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from clio_relay.jobs.records import OperationRecord
from clio_relay.jobs.spec import JobSpec, flow_order, step_id, step_ids
from clio_relay.packages import person_name


def label(spec: JobSpec, titles: Mapping[str, str] | None = None) -> str | None:
    """Name a package job: its package, or its pipeline by the way data flows.

    Each package is named as a person knows it (:func:`person_name`), so the
    question reads "Run LAMMPS", not "Run clio_jarvis.lammps". With couplings,
    each producer is named feeding its consumer, and when JARVIS starts the
    steps in another order the label says which starts first, so no one reads
    the launch order as the data's direction. Without couplings the steps are
    named in launch order.
    """
    steps = spec.steps()
    names = [person_name(step.name, titles) for step in steps]
    if len(names) <= 1:
        return names[0] if names else None
    if not spec.couplings:
        return "the pipeline " + " then ".join(names)
    ids = step_ids(steps)
    package = dict(zip(ids, names, strict=True))
    if len(set(names)) < len(names):
        package = {id_: id_ for id_ in ids}
    edges = [(step_id(steps, e.producer), step_id(steps, e.consumer)) for e in spec.couplings]
    parts = [f"{package[producer]} feeding {package[consumer]}" for producer, consumer in edges]
    joined = {end for edge in edges for end in edge}
    parts += [f"{package[id_]} beside them" for id_ in ids if id_ not in joined]
    label = "the pipeline " + ", ".join(parts)
    if flow_order(ids, edges)[0] != ids[0]:
        label += f" ({package[ids[0]]} starts first)"
    return label


def what(spec: JobSpec, titles: Mapping[str, str] | None = None) -> str | None:
    """What a job runs, as its ask names it: its executable, else its packages."""
    return spec.executable or label(spec, titles)


def record_job(record: OperationRecord) -> JobSpec | None:
    """Return the package job a run or serve record holds, or ``None``."""
    raw = record.spec.get("job") if record.kind == "serve" else record.spec
    if not isinstance(raw, dict):
        return None
    try:
        return JobSpec.model_validate(raw)
    except ValueError:
        return None


def steps(record: OperationRecord) -> list[dict[str, Any]]:
    """Return a package job's pipeline steps, in launch order, with the nodes each gets."""
    job = record_job(record)
    if job is None:
        return []
    steps = job.steps()
    return [
        {
            "id": id_,
            "package": step.name,
            "version": step.version,
            "sha256": step.sha256,
            "nodes": step.nodes(),
            "service": step.service,
        }
        for id_, step in zip(step_ids(steps), steps, strict=True)
    ]


def couplings(record: OperationRecord) -> list[dict[str, Any]]:
    """Return the pipeline's couplings, producer to consumer, each end a step's id."""
    job = record_job(record)
    if job is None or not job.couplings:
        return []
    steps = job.steps()
    return [
        {
            "from": step_id(steps, edge.producer),
            "to": step_id(steps, edge.consumer),
            "kind": edge.kind,
            "label": edge.label or edge.kind,
        }
        for edge in job.couplings
    ]
