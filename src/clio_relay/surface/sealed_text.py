"""How an approval names the text JARVIS seals, quoted from that text itself.

On a PSI/J site the sealed text is the job description JARVIS hands PSI/J
(``jarvis.submit.jobspec.v1``), from which PSI/J writes the batch script at
submit; elsewhere it is a batch script. The card quotes what it asks the
scheduler for (:func:`script_request`) and names it in plain words
(:func:`script_line`, :func:`script_kind`).
"""

from __future__ import annotations

import json
from typing import Any, cast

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


_PREFIX = {"slurm": "#SBATCH", "pbs": "#PBS", "lsf": "#BSUB", "flux": "#FLUX"}


def script_line(plan: dict[str, Any], sha: str) -> str:
    """Name the sealed text in plain words: a batch script, or what JARVIS hands PSI/J."""
    document = _jobspec(plan)
    if document is None:
        return f"Sealed batch script sha256 {sha}."
    prefix = _PREFIX.get(str(document.get("executor") or ""), "batch")
    return (
        f"Sealed job description sha256 {sha}: what JARVIS hands PSI/J. PSI/J writes the "
        f"{prefix} script from it at submit; describe(job) then shows that script and its sha256."
    )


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
            asked.append(f"{field} {json.dumps(value)}")
    custom: object = document.get("custom_attributes")
    if isinstance(custom, dict):
        for key, value in sorted(cast(dict[str, Any], custom).items()):
            if value is not None:
                asked.append(f"{key} {json.dumps(value)}")
    return "Job description asks the scheduler for: " + ", ".join(asked) if asked else ""


def script_kind(plan: dict[str, Any] | None) -> str | None:
    """``job_description`` (what JARVIS hands PSI/J), ``batch_script``, or None without a plan."""
    if not plan:
        return None
    return "job_description" if _jobspec(plan) else "batch_script"
