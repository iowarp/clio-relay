"""A package job's live step and outputs, from its JARVIS execution records (RL40, RL43).

Each package job runs in its site's JARVIS root (see :mod:`clio_relay.jarvis_submit`),
and JARVIS keeps each execution's records under
``<pipeline dir>/executions/<execution id>/``, where the site script names the
``<pipeline dir>`` in the job directory's ``relay.shared``: ``progress/*.jsonl``, one
``jarvis.progress.v1`` line per step, and ``artifacts/*.jsonl``, one
``jarvis.artifact.v1`` line per change to an output. A package that follows the
clio step contract puts the step, the output it wrote and that output's view
descriptor under ``metadata.clio`` of both.

When an adapter's ``status`` reports no progress for a package job, relay reads
the tails of those files through the adapter's ``files`` verb. So every adapter
with ``files`` and a job directory reports the same step and outputs, with their
paths on the site and their view descriptors, while the job runs and after it ends.
"""

from __future__ import annotations

import asyncio
import json
import logging
import posixpath
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from clio_relay import jarvis_submit
from clio_relay.adapters.base import BaseAdapter
from clio_relay.jobs.handles import (
    VIEW_METADATA,
    FileAccess,
    JobHandle,
    JobProgress,
    JobStatus,
    OutputRef,
)
from clio_relay.jobs.records import OperationRecord
from clio_relay.jobs.spec import JobSpec
from clio_relay.surface.view_frames import measure_view_frames

logger = logging.getLogger(__name__)

TAIL_BYTES = 64 * 1024
"""How much of each record file relay reads: the latest lines are enough."""

EXECUTION = "execution"
"""The key in ``JobProgress.data`` naming the execution directory relay found."""

PACE = "pace"
"""The key in ``JobProgress.data`` holding the run's measured pace (:func:`step_pace`)."""

PROGRESS_SCHEMA = "jarvis.progress.v1"
ARTIFACT_SCHEMA = "jarvis.artifact.v1"


def job_dir(adapter: BaseAdapter[Any], handle: JobHandle) -> str | None:
    """Return the job's directory: the adapter's ``job_dir`` hook, or ``handle.data``."""
    hook = getattr(adapter, "job_dir", None)
    found: object = hook(handle) if callable(hook) else handle.data.get("job_dir")
    return found if isinstance(found, str) and found else None


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


def _int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return int(value)


def _name(path: str) -> str:
    return posixpath.basename(path.rstrip("/"))


async def _shared(files: FileAccess, directory: str) -> str | None:
    """Return the job's pipeline directory in JARVIS's shared one: what the site script wrote."""
    try:
        said = (
            (await files.read(posixpath.join(directory, jarvis_submit.SHARED_FILE), limit=4096))
            .decode("utf-8", errors="replace")
            .strip()
        )
    except Exception:
        said = ""
    return said.rstrip("/") if said.startswith("/") else None


async def _execution(files: FileAccess, directory: str) -> str | None:
    """Return the newest execution directory under the job's JARVIS root, if any."""
    shared = await _shared(files, directory)
    if shared is None:
        return None
    newest: tuple[float, str] | None = None
    executions = posixpath.join(shared, "executions")
    try:
        runs = await files.list(executions)
    except Exception:
        return None
    for run in runs:
        if run.kind != "dir":
            continue
        key = (run.modified.timestamp() if run.modified else 0.0, run.path)
        if newest is None or key > newest:
            newest = (key[0], posixpath.join(executions, _name(run.path)))
    return newest[1] if newest else None


async def _tail(files: FileAccess, path: str, size: int) -> list[dict[str, Any]]:
    offset = max(0, size - TAIL_BYTES)
    data = await files.read(path, offset=offset, limit=size - offset)
    lines = data.decode("utf-8", errors="replace").splitlines()
    if offset:
        lines = lines[1:]
    found: list[dict[str, Any]] = []
    for line in lines:
        try:
            item: object = json.loads(line)
        except ValueError:
            continue  # a line still being written
        if isinstance(item, dict):
            found.append(cast(dict[str, Any], item))
    return found


async def _records(files: FileAccess, directory: str) -> list[dict[str, Any]]:
    """Return the latest lines of every ``*.jsonl`` record file in ``directory``."""
    try:
        entries = await files.list(directory)
    except Exception:
        return []
    chosen = [
        entry for entry in entries if entry.kind == "file" and _name(entry.path).endswith(".jsonl")
    ]
    tails = await asyncio.gather(
        *(
            _tail(files, posixpath.join(directory, _name(entry.path)), entry.size or 0)
            for entry in chosen
        )
    )
    return [line for tail in tails for line in tail]


def _view_output(name: object, view: object, execution: str | None = None) -> OutputRef | None:
    shown = _dict(view)
    path = shown.get("path")
    if not isinstance(path, str) or not path:
        return None
    resolved = jarvis_submit.resolve_view_path(shown, execution)
    resolved_path = str(resolved.get("path") or path)
    return OutputRef(
        name=str(name or resolved.get("name") or _name(resolved_path)),
        path=resolved_path,
        metadata={VIEW_METADATA: resolved},
    )


def _step_of(line: dict[str, Any]) -> int | None:
    return _int(_dict(_dict(line.get("metadata")).get("clio")).get("step", line.get("current")))


def _at(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat(timespec="seconds")


def step_pace(lines: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return the run's own measured pace from the times its steps were reported.

    Steps are counted within one series, a package's lines in one ``unit``, so a
    package's other records (an output it publishes as step 1 of 1, say) never mix
    with its timesteps; the pace is the newest series' that holds two steps or more,
    and its ``unit`` and ``total`` name it. Each step counts at the first time a
    record named it. The pace runs from the earliest step the records still hold to
    the latest, so it leaves out the startup before the first step;
    ``latest_seconds_per_step`` is the last interval alone. With the series' total
    known, ``projected_end_at`` is when its last step would be reported at that pace.
    """
    series: dict[tuple[object, object], dict[int, float]] = {}
    totals: dict[tuple[object, object], tuple[float, int | None]] = {}
    for line in lines:
        if line.get("schema_version") != PROGRESS_SCHEMA:
            continue
        step, epoch = _step_of(line), line.get("observed_at_epoch")
        if step is None or isinstance(epoch, bool) or not isinstance(epoch, int | float):
            continue
        key = (line.get("package_name"), line.get("unit"))
        first = series.setdefault(key, {})
        first[step] = min(first.get(step, float(epoch)), float(epoch))
        if key not in totals or float(epoch) >= totals[key][0]:
            totals[key] = (float(epoch), _int(line.get("total")))
    measured = [(max(first.values()), key) for key, first in series.items() if len(first) >= 2]
    if not measured:
        return None
    key = max(measured, key=lambda item: item[0])[1]
    total = totals[key][1]
    ordered = sorted(series[key].items())
    (from_step, from_at), (before_step, before_at), (to_step, to_at) = (
        ordered[0],
        ordered[-2],
        ordered[-1],
    )
    if to_at <= from_at:
        return None
    per_step = (to_at - from_at) / (to_step - from_step)
    pace: dict[str, Any] = {
        "unit": key[1],
        "from_step": from_step,
        "from_at": _at(from_at),
        "to_step": to_step,
        "to_at": _at(to_at),
        "seconds_per_step": per_step,
        "latest_seconds_per_step": (to_at - before_at) / (to_step - before_step),
    }
    if total is not None:
        pace["total"] = total
    if total is not None and total > to_step:
        pace["remaining_steps"] = total - to_step
        pace["projected_end_at"] = _at(to_at + (total - to_step) * per_step)
    return pace


def package_job(record: OperationRecord) -> dict[str, Any] | None:
    """Return the package job an operation runs: a run's spec, or a serve's ``spec.job``.

    It is a package job when it names a ``package`` or a pipeline of ``packages``;
    anything else is ``None``.
    """
    if record.kind == "run":
        spec = record.spec
    elif record.kind == "serve":
        spec = _dict(record.spec.get("job"))
    else:
        return None
    if isinstance(spec.get("package"), dict) or spec.get("packages"):
        return spec
    return None


def _time_limit_s(spec: dict[str, Any]) -> float | None:
    try:
        duration = JobSpec.model_validate(spec).attributes.duration
    except ValueError:
        return None
    return duration.total_seconds() if duration is not None else None


def with_limit(
    pace: dict[str, Any], started: datetime | None, limit_s: float | None
) -> dict[str, Any]:
    """Set the projection beside the job's own time limit, when both are known.

    ``limit_margin_s`` is the time limit's end minus the projected end: negative
    when, at the measured pace, the scheduler ends the job before its last step.
    """
    if started is None or limit_s is None:
        return pace
    ends = started + timedelta(seconds=limit_s)
    found = {**pace, "time_limit_s": int(limit_s), "time_limit_ends_at": ends.isoformat()}
    projected = pace.get("projected_end_at")
    if isinstance(projected, str):
        margin = ends - datetime.fromisoformat(projected)
        found["limit_margin_s"] = int(margin.total_seconds())
    return found


def latest_step(
    lines: list[dict[str, Any]], execution: str, viewed: list[OutputRef] | None = None
) -> JobProgress | None:
    """Return the latest step the progress records name.

    In a pipeline it is the latest line of the package that last named a step, so
    a service beside it (a ``service`` unit with no steps) never hides the run's steps.
    Its outputs are those with a view descriptor: the one its step line names
    (``metadata.clio.view``), then ``viewed``, each artifact the packages
    published with one (``metadata.clio.view`` of a ``jarvis.artifact.v1``), so a
    package that names its views only in its artifact stream shows them too. With
    no step line, the published views alone make the progress.
    """
    steps = [line for line in lines if line.get("schema_version") == PROGRESS_SCHEMA]
    published = [output for output in viewed or [] if output.metadata.get(VIEW_METADATA)]
    if not steps:
        if not published:
            return None
        return JobProgress(outputs=published, data={EXECUTION: execution})

    def newest(found: list[dict[str, Any]]) -> dict[str, Any]:
        return max(
            found, key=lambda line: (line.get("observed_at_epoch") or 0, line.get("sequence") or 0)
        )

    counted = [line for line in steps if _step_of(line) is not None]
    stepping = newest(counted).get("package_name") if counted else None
    latest = newest(
        [line for line in steps if line.get("package_name") == stepping] if counted else steps
    )
    clio = _dict(_dict(latest.get("metadata")).get("clio"))
    output = _view_output(clio.get("output"), clio.get("view"), execution)
    data: dict[str, Any] = {
        EXECUTION: execution,
        "state": latest.get("state"),
        "unit": latest.get("unit"),
        "package": latest.get("package_name"),
    }
    if clio.get("visible_steps") is not None:
        data["visible_steps"] = clio["visible_steps"]
    total = _int(latest.get("total"))
    pace = step_pace(steps)
    if pace is not None:
        data[PACE] = pace
    message = latest.get("message")
    named = [output] if output is not None else []
    outputs = named + [item for item in published if item.name not in {o.name for o in named}]
    return JobProgress(
        step=_step_of(latest),
        total=total,
        message=message if isinstance(message, str) else None,
        outputs=outputs,
        data={key: value for key, value in data.items() if value is not None},
    )


def artifact_outputs(lines: list[dict[str, Any]], execution: str) -> list[OutputRef]:
    """Return each artifact's latest state as an output, with its view descriptor."""
    latest: dict[str, dict[str, Any]] = {}
    for line in lines:
        if line.get("schema_version") == ARTIFACT_SCHEMA and line.get("artifact_id"):
            latest[str(line["artifact_id"])] = line
    outputs = [
        output
        for output in (jarvis_submit.artifact_output(item, execution) for item in latest.values())
        if output is not None
    ]
    return sorted(outputs, key=lambda output: output.name)


def _started(record: OperationRecord) -> datetime | None:
    """The scheduler's start the operation recorded, as its adapter reported it."""
    found = _dict(record.result).get("started_at")
    if not isinstance(found, str):
        return None
    try:
        when = datetime.fromisoformat(found)
    except ValueError:
        return None
    return when if when.tzinfo else when.replace(tzinfo=UTC)


def _known_execution(record: OperationRecord) -> str | None:
    found = _dict(_dict(_dict(record.result).get("progress")).get("data")).get(EXECUTION)
    return found if isinstance(found, str) and found else None


def _handle_execution(handle: JobHandle) -> str | None:
    """The execution directory an adapter that submitted through JARVIS keeps in the handle.

    A worker keeps its site's handle under ``data.remote``, so the nested ones count too.
    """
    data = handle.data
    while data:
        found = data.get("execution_dir")
        if isinstance(found, str) and found:
            return found
        data = _dict(_dict(data.get("remote")).get("data"))
    return None


async def _with_measured_views(
    adapter: BaseAdapter[Any],
    record: OperationRecord,
    status: JobStatus,
    files: FileAccess | None = None,
) -> JobStatus:
    """Measure frame progress for any viewable outputs already on ``status``."""
    has_views = any(isinstance(o.metadata.get(VIEW_METADATA), dict) for o in status.outputs)
    if not has_views:
        return status
    if files is None and "files" in type(adapter).implements:
        try:
            files = await adapter.files()
        except Exception as exc:
            logger.debug("opening files for view frames of %s: %s", record.operation_id, exc)
            files = None
    measured = await measure_view_frames(files, status.outputs, previous=record.outputs)
    update: dict[str, Any] = {"outputs": measured}
    if status.progress is not None and status.progress.outputs:
        by_name = {item.name: item for item in measured}
        progress_outputs = [by_name.get(item.name, item) for item in status.progress.outputs]
        update["progress"] = status.progress.model_copy(update={"outputs": progress_outputs})
    return status.model_copy(update=update)


async def with_package_progress(
    adapter: BaseAdapter[Any], record: OperationRecord, status: JobStatus
) -> JobStatus:
    """Add a package job's latest step, outputs and view frame progress to ``status``.

    A run and a served job (a serve's ``spec.job``) are read the same way, and the
    pace is set beside that job's own time limit. Reading is best effort: a site
    that cannot be read now leaves ``status`` as the adapter reported it.
    """
    if status.progress is not None or record.handle is None:
        return await _with_measured_views(adapter, record, status)
    spec = package_job(record)
    if spec is None or "files" not in type(adapter).implements:
        return await _with_measured_views(adapter, record, status)
    directory = job_dir(adapter, record.handle)
    if directory is None:
        return await _with_measured_views(adapter, record, status)
    try:
        files = await adapter.files()
        execution = (
            _known_execution(record)
            or _handle_execution(record.handle)
            or await _execution(files, directory)
        )
        if execution is None:
            return await _with_measured_views(adapter, record, status, files=files)
        steps, artifacts = await asyncio.gather(
            _records(files, posixpath.join(execution, "progress")),
            _records(files, posixpath.join(execution, "artifacts")),
        )
    except Exception as exc:
        logger.debug("reading the package records of %s: %s", record.operation_id, exc)
        return status
    taken = {output.name for output in status.outputs}
    taken_paths = {output.path for output in status.outputs}
    published = artifact_outputs(artifacts, execution)
    added = [
        output
        for output in published
        if output.name not in taken and output.path not in taken_paths
    ]
    measured = await measure_view_frames(files, [*status.outputs, *added], previous=record.outputs)
    by_name = {item.name: item for item in measured}
    update: dict[str, Any] = {"outputs": measured}
    progress = latest_step(steps, execution, [by_name.get(item.name, item) for item in published])
    if progress is not None:
        pace = progress.data.get(PACE)
        if isinstance(pace, dict):
            started = status.started_at or _started(record)
            progress.data[PACE] = with_limit(
                cast(dict[str, Any], pace), started, _time_limit_s(spec)
            )
        if progress.outputs:
            progress = progress.model_copy(
                update={"outputs": [by_name.get(item.name, item) for item in progress.outputs]}
            )
        update["progress"] = progress
    return status.model_copy(update=update)
