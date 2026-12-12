"""What relay adds to a job's outputs before it stores them (RL43).

Each output gets relay's provenance block under ``metadata["provenance"]``
unless it brought its own. A view descriptor under ``metadata["view"]`` is
checked against the shared schema; one that does not match is taken off the
output, and the reasons go under ``metadata["view_problems"]`` so a client
can tell why the output has no view. :func:`log_windows` is the start and end
of an ended job's stdout and stderr, each with where its whole file is, which
relay keeps with the operation: the application's own words, as it wrote them.
"""

from __future__ import annotations

import logging
from typing import Any

from clio_relay.adapters.base import BaseAdapter
from clio_relay.jobs.handles import VIEW_METADATA, JobProgress, JobStatus, OutputRef
from clio_relay.jobs.records import OperationRecord
from clio_relay.serve.descriptor import problems
from clio_relay.serve.provenance import with_provenance

logger = logging.getLogger(__name__)

VIEW_PROBLEMS_METADATA = "view_problems"
OUTPUT_HEAD_BYTES = 4 * 1024
OUTPUT_TAIL_BYTES = 8 * 1024


def checked_views(outputs: list[OutputRef]) -> list[OutputRef]:
    """Return the outputs with every view descriptor that fails the schema removed."""
    checked: list[OutputRef] = []
    for output in outputs:
        if VIEW_METADATA not in output.metadata:
            checked.append(output)
            continue
        found = problems(output.metadata[VIEW_METADATA])
        if not found:
            checked.append(output)
            continue
        logger.warning("dropping the view descriptor of %s: %s", output.name, "; ".join(found))
        metadata: dict[str, Any] = {
            key: value for key, value in output.metadata.items() if key != VIEW_METADATA
        }
        metadata[VIEW_PROBLEMS_METADATA] = found
        checked.append(output.model_copy(update={"metadata": metadata}))
    return checked


def marked_outputs(record: OperationRecord, outputs: list[OutputRef]) -> list[OutputRef]:
    """Return outputs with checked views and relay's provenance block."""
    return with_provenance(record, checked_views(outputs))


RUN_PROVENANCE_ROLE = "provenance"
RUN_PROVENANCE_SCHEMA = "jarvis.provenance.v1"


def run_provenance(outputs: list[OutputRef]) -> dict[str, Any] | None:
    """Return where the run's own provenance record is, if its package runner wrote one.

    JARVIS writes ``jarvis.provenance.v1`` as the core artifact with role
    ``provenance``: the Spack it loaded, its config scopes, the MPI launchers, the
    binaries and the nodes. It is the run's, not one output's.
    """
    for output in outputs:
        if output.metadata.get("role") == RUN_PROVENANCE_ROLE:
            return {"schema": RUN_PROVENANCE_SCHEMA, "name": output.name, "path": output.path}
    return None


def marked_status(record: OperationRecord, status: JobStatus) -> JobStatus:
    """Return the status with its outputs and its progress outputs marked."""
    update: dict[str, Any] = {"outputs": marked_outputs(record, status.outputs)}
    if status.progress is not None:
        progress: JobProgress = status.progress
        update["progress"] = progress.model_copy(
            update={"outputs": marked_outputs(record, progress.outputs)}
        )
    return status.model_copy(update=update)


def _stream(status: JobStatus, name: str, suffix: str) -> OutputRef | None:
    """Return the job's own ``stdout`` or ``stderr`` output.

    It is ``stdout``/``stderr`` on every adapter that writes the job's own (a PSI/J
    job, a run with no scheduler, a JARVIS execution's artifact), else a ``.out``
    or ``.err`` file (such as a Tapis job's).
    """
    found = next((item for item in status.outputs if item.name.startswith(name)), None)
    return found or next((item for item in status.outputs if item.name.endswith(suffix)), None)


async def log_windows(adapter: BaseAdapter[Any], status: JobStatus) -> dict[str, dict[str, Any]]:
    """Return the start and end of an ended job's stdout and stderr, and where each file is.

    Each is a :func:`window`. A stream the job did not write, or one the
    adapter cannot read, is left out.
    """
    windows: dict[str, dict[str, Any]] = {}
    for stream, suffix in (("stdout", ".out"), ("stderr", ".err")):
        output = _stream(status, stream, suffix)
        if output is None:
            continue
        found = await window(adapter, output.path, output.size)
        if found is not None:
            windows[stream] = found
    return windows


async def window(
    adapter: BaseAdapter[Any], path: str, size: int | None = None
) -> dict[str, Any] | None:
    """Return the first and last part of a file on the site, and where the whole file is.

    ``{"path", "size", "from", "text"}``: ``text`` is the file from byte ``from``
    to its end, at most :data:`OUTPUT_TAIL_BYTES`. A file longer than
    :data:`OUTPUT_HEAD_BYTES` plus that also has ``head``, its start up to byte
    ``head_to``. Both are cut at line ends and taken by place in the file alone,
    never by what a line says. Nothing is cut away: the part between is the same
    path, read with ``files_read`` by offset. None when the adapter cannot read
    files or the file is not there.
    """
    if "files" not in type(adapter).implements:
        return None
    try:
        files = await adapter.files()
        size = (await files.stat(path)).size or size or 0
        if size <= OUTPUT_HEAD_BYTES + OUTPUT_TAIL_BYTES:
            head = b""
            start = 0
            data = await files.read(path, offset=0, limit=OUTPUT_HEAD_BYTES + OUTPUT_TAIL_BYTES)
        else:
            head = await files.read(path, offset=0, limit=OUTPUT_HEAD_BYTES)
            start = size - OUTPUT_TAIL_BYTES
            data = await files.read(path, offset=start, limit=OUTPUT_TAIL_BYTES)
    except Exception:
        # The job has ended either way; a window it cannot read must not hold that back.
        logger.warning("reading the ends of %s", path, exc_info=True)
        return None
    found: dict[str, Any] = {"path": path}
    if head:
        ends = head.rfind(b"\n")
        head = head[: ends + 1] if ends > 0 else head
        begins = data.find(b"\n")
        if 0 <= begins < len(data) - 1:
            data, start = data[begins + 1 :], start + begins + 1
        found["head"] = head.decode("utf-8", "replace")
        found["head_to"] = len(head)
    whole = max(size, start + len(data))
    return {**found, "size": whole, "from": start, "text": data.decode("utf-8", "replace")}
