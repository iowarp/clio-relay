"""How an approval names the text JARVIS seals, quoted from that text itself.

On a PSI/J site the sealed text is the job description JARVIS hands PSI/J
(``jarvis.submit.jobspec.v1``), from which PSI/J writes the batch script at
submit; elsewhere it is a batch script. The card quotes what it asks the
scheduler for (:func:`script_request`) and names it in plain words
(:func:`sealed_line`, :func:`script_kind`).
"""

from __future__ import annotations

import json
from typing import Any, cast

from clio_relay.site.graph import SIZED_KEY

_DIRECTIVES = ("#SBATCH", "#PBS", "#BSUB", "#FLUX:", "#COBALT", "#$ ")
_JOBSPEC = "jarvis.submit.jobspec.v1"
_ASKED = (
    ("resources", "node_count"),
    ("resources", "processes_per_node"),
    ("resources", "process_count"),
    ("resources", "cpu_cores_per_process"),
    ("resources", "gpu_cores_per_process"),
    ("resources", "exclusive_node_use"),
    ("resources", "memory"),
    ("attributes", "queue_name"),
    ("attributes", "account"),
    ("attributes", "duration_seconds"),
)


def _script_text(plan: dict[str, Any]) -> str | None:
    script: object = plan.get("script")
    text = cast(dict[str, Any], script).get("text") if isinstance(script, dict) else None
    return text if isinstance(text, str) else None


def _jobspec(plan: dict[str, Any]) -> dict[str, Any] | None:
    """The sealed text as JARVIS's PSI/J job description, when that is what it is."""
    text = _script_text(plan)
    if text is None or _JOBSPEC not in text:
        return None
    try:
        found: object = json.loads(text)
    except ValueError:
        return None
    if not isinstance(found, dict):
        return None
    document = cast(dict[str, Any], found)
    return document if document.get("schema_version") == _JOBSPEC else None


def sealed_line(plan: dict[str, Any], *, scripted: bool) -> str:
    """Say in plain words what JARVIS sealed; the sha256s stay in the ask's binding.

    ``scripted`` is whether the plan seals a text it submits: a batch script, or
    the job description JARVIS hands PSI/J, which writes the batch script at submit.
    """
    done = "sealed by JARVIS; CLIO submits exactly what you approve."
    if not scripted:
        return f"Plan: {done}"
    if _jobspec(plan) is None:
        return f"Plan and batch script: {done}"
    return f"Plan and job description (PSI/J writes the batch script from it at submit): {done}"


def directives(text: str) -> list[str]:
    """A batch script's scheduler directive lines, as written (``#SBATCH ...``, ``#PBS ...``)."""
    return [line.strip() for line in text.splitlines() if line.lstrip().startswith(_DIRECTIVES)]


def script_request(plan: dict[str, Any]) -> str:
    """What the sealed job asks the scheduler for, quoted from the sealed text itself.

    A batch script's directive lines, as written; or, for JARVIS's PSI/J job
    description, its resources, attributes and custom attributes, which are
    all PSI/J writes the directives from.
    """
    document = _jobspec(plan)
    if document is None:
        found = directives(_script_text(plan) or "")
        return "Batch script directives: " + "; ".join(found) if found else ""
    asked: list[str] = []
    for group, field in _ASKED:
        section: object = document.get(group)
        value = cast(dict[str, Any], section).get(field) if isinstance(section, dict) else None
        if value is not None:
            asked.append(f"{field} {json.dumps(value)}{_unit(field, value, plan)}")
    custom: object = document.get("custom_attributes")
    if isinstance(custom, dict):
        for key, value in sorted(cast(dict[str, Any], custom).items()):
            if value is not None:
                asked.append(f"{key} {json.dumps(value)}{_unit(key, value, plan)}")
    return "Job description asks the scheduler for: " + ", ".join(asked) if asked else ""


def _unit(field: str, value: object, plan: dict[str, Any]) -> str:
    """The unit a quoted number is in, when its name alone would mislead.

    PSI/J's ``cpu_cores_per_process`` is what the scheduler counts as CPUs: on
    Slurm, hardware threads, sized from the cores per rank and the resource
    graph's threads per core (the plan's ``clio-relay.cores.v1`` record), so a
    person reading "cores" sees the same count the card's cores per rank give.
    """
    if field == "memory" and isinstance(value, int):
        return " bytes"
    if field.endswith("ntasks-per-core"):
        return " (ranks per core)"
    if field != "cpu_cores_per_process":
        return ""
    record: object = plan.get(SIZED_KEY)
    if not isinstance(record, dict):
        return ""
    sized = cast(dict[str, Any], record)
    if sized.get("unit") == "cores" or sized.get("cpus_per_task") != value:
        return ""
    cores, tpc = sized.get("cores_per_rank"), sized.get("threads_per_core")
    if isinstance(tpc, int) and cores is not None:
        return f" (Slurm CPUs per rank, hardware threads: {cores} cores x {tpc} threads per core)"
    return " (Slurm CPUs per rank, one per core: the threads per core are unknown)"


def script_kind(plan: dict[str, Any] | None) -> str | None:
    """``job_description`` (what JARVIS hands PSI/J), ``batch_script``, or None without a plan."""
    if not plan:
        return None
    return "job_description" if _jobspec(plan) else "batch_script"
