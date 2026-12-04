"""The batch script PSI/J wrote at submit, read back from the site.

The approval seals JARVIS's plan and the text JARVIS submits: on a PSI/J site,
the job description JARVIS hands PSI/J. PSI/J writes the batch script from it
inside the submit, under a name it picks then, so the script cannot be shown
before the yes. Right after the submit the site script reads that file back and
prints it as a :data:`SCHEMA` line, kept in the job directory as :data:`FILE`
(:data:`~clio_relay.jarvis_site_script.SITE_SCRIPT`). Relay keeps it on the
job's handle under :data:`KEY`, with the sha256 relay computes from its bytes,
so ``describe(job)`` shows the very file the scheduler was given.
"""

from __future__ import annotations

import base64
import hashlib
from pathlib import Path
from typing import Any

from clio_relay import jarvis_plan
from clio_relay.jarvis_submit import parse_document

FILE = "relay.batch.json"
SCHEMA = "clio-relay.batch-script.v1"
"""``path`` and ``base64``: the batch script the scheduler was given, as the site holds it."""
KEY = "batch_script"
"""Where a job's handle keeps :func:`parse`'s ``{path, sha256, text}``."""


def parse(text: str) -> dict[str, Any] | None:
    """``{path, sha256, text}`` from the site script's :data:`SCHEMA` line, or None."""
    found = parse_document(text, SCHEMA)
    if found is None or not isinstance(found.get("base64"), str):
        return None
    try:
        raw = base64.b64decode(str(found["base64"]), validate=True)
    except ValueError:
        return None
    return {
        "path": str(found.get("path") or ""),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "text": raw.decode("utf-8", errors="replace"),
    }


def job_records(job_dir: Path) -> dict[str, Any]:
    """The sealed plan and the submitted batch script a local job directory holds, by handle key."""
    records: dict[str, Any] = {}
    if (planned := jarvis_plan.read_job(job_dir)) is not None:
        records[jarvis_plan.KEY] = planned
    try:
        written = parse((job_dir / FILE).read_text("utf-8"))
    except OSError:
        written = None
    if written is not None:
        records[KEY] = written
    return records
