"""How a job ended, from facts: the scheduler's own end, relay's request, JARVIS's record.

A job's end has one of five ``how`` values:

- ``stopped``: a request ended it (relay's, or one relay did not send);
- ``time_limit``: the scheduler says it ran out of time;
- ``cancelled``: the scheduler cancelled it with no request on record;
- ``failed``: it failed, with the scheduler's cause when it names one;
- ``completed``: it ran to its end.

A requested stop that was not clean (JARVIS's ``ppl stop`` timed out or failed,
or the job was cancelled before JARVIS recorded the stop's end) is ``failed``,
with ``stop_fault`` saying why; it never reads as a clean stop.

The scheduler's end state decides first, relay's and JARVIS's records of a
request next, then the job's state and exit code. Nothing is read from log
text; the scheduler's and JARVIS's own words pass through as they said them.

Three clocks meet here: relay's, the login node's (where a stop request is
written) and the compute node's (where the job records what it saw). They can
be minutes apart, so a sentence never sets a time from one clock against a
time from another. Relay's own request carries relay's time, said as "on this
computer's clock" (:data:`LOCAL_CLOCK`), and JARVIS's carries the host it was
written on; the job card names the clock of each time it shows (``clocks``). What
the job did is told in its order of events, with a duration only between two times
the job itself recorded. A relay cancel reads as a cancel, and the application's own
exit code is said beside JARVIS's.
"""

from __future__ import annotations

import re
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Literal, cast

from clio_relay.jobs.handles import JobState, JobStatus

_SLURM_TIME_LIMIT_RE = re.compile(
    r"CANCELLED AT (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[+-]\d{2}:?\d{2}|Z)?)"
    r"\s+DUE TO TIME LIMIT",
    re.IGNORECASE,
)
_TIME_LIMIT_TEXT_RE = re.compile(
    r"DUE TO TIME LIMIT|walltime\b.*exceeded limit|\bTERM_RUNLIMIT\b",
    re.IGNORECASE,
)


def _log_texts(logs: Mapping[str, Mapping[str, Any]] | None) -> list[str]:
    texts: list[str] = []
    for stream in ("stderr", "stdout"):
        found = (logs or {}).get(stream)
        if not isinstance(found, Mapping):
            continue
        for key in ("text", "head"):
            part = found.get(key)
            if isinstance(part, str) and part:
                texts.append(part)
    return texts


def slurm_cancelled_at(logs: Mapping[str, Mapping[str, Any]] | None) -> datetime | None:
    """Extract the timestamp Slurm wrote in ``CANCELLED AT <ts> DUE TO TIME LIMIT``."""
    for text in _log_texts(logs):
        match = _SLURM_TIME_LIMIT_RE.search(text)
        if match is None:
            continue
        raw = match.group(1)
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            continue
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


def _hit_time_limit(
    status: JobStatus,
    termination: Mapping[str, Any],
    logs: Mapping[str, Mapping[str, Any]] | None,
    time_limit_s: float | None,
) -> bool:
    """Return whether site evidence shows the scheduler ended the job at its time limit."""
    if status.state == JobState.COMPLETED and status.exit_code in (0, None):
        return False
    for text in (*_log_texts(logs), status.message or ""):
        if _TIME_LIMIT_TEXT_RE.search(text):
            return True
    if (
        termination.get("reason") == "scheduler"
        and time_limit_s is not None
        and time_limit_s > 0
        and status.started_at is not None
        and status.ended_at is not None
    ):
        elapsed = (status.ended_at - status.started_at).total_seconds()
        if elapsed >= max(0.0, time_limit_s - 5.0):
            return True
    return False


END_SCHEMA = "jarvis.scheduler.end.v1"

LOCAL_CLOCK = "this computer's clock"
"""The clock relay's own times are read on, as a sentence names it."""

How = Literal["stopped", "time_limit", "cancelled", "failed", "completed"]

#: Slurm's compact end states (squeue's StateCompact) that are final
_SLURM_FINAL = frozenset({"BF", "CA", "CD", "DL", "F", "NF", "OOM", "PR", "TO"})
_SLURM_CAUSES = {
    "TO": "time_limit",
    "CA": "cancelled",
    "OOM": "out_of_memory",
    "NF": "node_failure",
    "PR": "preempted",
    "DL": "deadline",
    "BF": "boot_failure",
}
#: Slurm accounting's end states (sacct's State)
_ACCOUNTED_CAUSES = {
    "TIMEOUT": "time_limit",
    "CANCELLED": "cancelled",
    "OUT_OF_MEMORY": "out_of_memory",
    "NODE_FAIL": "node_failure",
    "PREEMPTED": "preempted",
    "DEADLINE": "deadline",
    "BOOT_FAIL": "boot_failure",
}
_PSIJ_FINAL = frozenset({"COMPLETED", "FAILED", "CANCELED"})
_CAUSE_WORDS = {
    "time_limit": "its time limit",
    "cancelled": "a cancel",
    "out_of_memory": "running out of memory",
    "node_failure": "a node failure",
    "preempted": "preemption",
    "deadline": "its deadline",
    "boot_failure": "a node that failed to boot",
}
_PROVIDERS = {"slurm": "Slurm", "pbs": "PBS", "lsf": "LSF", "flux": "Flux", "tapis": "Tapis"}
#: A scheduler's end state in words: Slurm's compact codes, its accounting names, PSI/J's
_STATE_WORDS = {
    "CD": "completed",
    "COMPLETED": "completed",
    "CA": "was cancelled",
    "CANCELLED": "was cancelled",
    "CANCELED": "was cancelled",
    "F": "failed",
    "FAILED": "failed",
    "TO": "ran out of time",
    "TIMEOUT": "ran out of time",
    "OOM": "ran out of memory",
    "OUT_OF_MEMORY": "ran out of memory",
    "NF": "ended when a node failed",
    "NODE_FAIL": "ended when a node failed",
    "PR": "was preempted",
    "PREEMPTED": "was preempted",
    "DL": "passed its deadline",
    "DEADLINE": "passed its deadline",
    "BF": "ended when a node failed to boot",
    "BOOT_FAIL": "ended when a node failed to boot",
}
#: Slurm's reasons for an ended job, in words
_REASON_WORDS = {
    "NonZeroExitCode": "a nonzero exit code",
    "TimeLimit": "its time limit",
    "JobLaunchFailure": "a failure to launch it",
    "Prolog": "the node's prolog failing",
    "OutOfMemory": "running out of memory",
    "NodeDown": "a node going down",
    "RaisedSignal": "a signal",
    "SystemFailure": "a system failure",
}


def state_words(native_state: str | None) -> str | None:
    """A scheduler's end state as a person reads it ("completed", "ran out of time"),
    or None when relay does not know the code. ``CANCELLED by 1234`` reads as its first word.
    """
    if not native_state:
        return None
    return _STATE_WORDS.get(str(native_state).split()[0].upper())


def scheduler_state_said(provider: str | None, native_state: str | None) -> str | None:
    """``Slurm says the job completed``: a scheduler's end state in words, never its code.

    An unknown code is named as the scheduler's own code, so it never reads as a word.
    """
    if not native_state:
        return None
    name = _PROVIDERS.get(str(provider or ""), str(provider or "the scheduler"))
    words = state_words(native_state)
    if words:
        return f"{name} says the job {words}"
    return f"{name} gives the job the end state {str(native_state).split()[0]!r}"


HEADLINES: dict[str, str] = {
    "stopped": "stopped on request, ended cleanly",
    "time_limit": "ended at its time limit",
    "cancelled": "was cancelled from outside",
    "failed": "failed",
    "completed": "completed",
}


def scheduler_end(
    provider: str,
    native_id: str | None,
    native_state: str | None,
    *,
    native_reason: str | None = None,
    cause: str | None = None,
    said: str | None = None,
    basis: str = "queue",
) -> dict[str, Any]:
    """A scheduler's own end of a job, in JARVIS's ``jarvis.scheduler.end.v1`` shape."""
    return {
        "schema_version": END_SCHEMA,
        "provider": provider,
        "native_id": native_id,
        "native_state": native_state,
        "native_reason": None if native_reason in (None, "", "None") else native_reason,
        "cause": cause,
        "said": said[:2048] if said else None,
        "basis": basis,
    }


def queue_end(
    provider: str, native_id: str, output: str, psij_state: str, said: str | None
) -> dict[str, Any] | None:
    """The end the scheduler's queue shows, from PSI/J's status output; None while it runs.

    For Slurm, the job's row in ``squeue -O JobArrayID,StateCompact,Reason``;
    for any other scheduler, PSI/J's own final state.
    """
    if provider == "slurm":
        for line in output.splitlines()[1:]:
            columns = line.split()
            if len(columns) >= 2 and columns[0] == native_id and columns[1] in _SLURM_FINAL:
                return scheduler_end(
                    provider,
                    native_id,
                    columns[1],
                    native_reason=" ".join(columns[2:]) or None,
                    cause=_SLURM_CAUSES.get(columns[1]),
                    said=said,
                )
        return None
    if psij_state not in _PSIJ_FINAL:
        return None
    return scheduler_end(
        provider,
        native_id,
        psij_state,
        cause="cancelled" if psij_state == "CANCELED" else None,
        said=said,
    )


def accounted_end(native_id: str | None, state: str) -> dict[str, Any]:
    """The end Slurm accounting gives (sacct's ``State``, such as ``TIMEOUT``)."""
    native = state.split()[0]
    return scheduler_end(
        "slurm",
        native_id,
        native,
        native_reason=state[len(native) :].strip() or None,
        cause=_ACCOUNTED_CAUSES.get(native),
        basis="accounting",
    )


def unfinished_application(
    status: JobStatus, recorded: Mapping[str, Any] | None = None
) -> dict[str, Any] | None:
    """Typed evidence when an application exited 0 without printing its declared completion line."""
    application = _dict((status.outcomes or {}).get("application"))
    evidence = _dict(application.get("evidence"))
    nested = _dict(evidence.get("unfinished"))
    if (
        application.get("state") == "unfinished"
        or evidence.get("completion_signal") == "missing_done_pattern"
    ):
        last_step = nested.get("last_step")
        if last_step is None:
            last_step = evidence.get("current")
        total = nested.get("total")
        if total is None:
            total = evidence.get("total")
        raw_tail: Any = evidence.get("log_tail") or nested.get("log_tail") or []
        tail = [str(line).strip() for line in cast(list[Any], raw_tail) if str(line).strip()]
        rc = evidence.get("return_code")
        if rc is None:
            rc = nested.get("return_code", 0)
        return {
            "package": str(
                evidence.get("package_name")
                or application.get("failed_package")
                or evidence.get("package_id")
                or ""
            )
            or None,
            "return_code": _code(rc) if _code(rc) is not None else 0,
            "last_step": last_step,
            "total": total,
            "unit": nested.get("unit") or evidence.get("unit"),
            "done_pattern_declared": True,
            "done_matched": False,
            "log_tail": tail,
            "said": evidence.get("message") if isinstance(evidence.get("message"), str) else None,
        }
    progress = status.progress.model_dump(mode="json") if status.progress else dict(recorded or {})
    data = _dict(progress.get("data"))
    meta = _dict(data.get("metadata"))
    if data.get("state") == "failed" and meta.get("completion_signal") == "missing_done_pattern":
        nested = _dict(meta.get("unfinished"))
        raw_tail: Any = nested.get("log_tail") or []
        tail = [str(line).strip() for line in cast(list[Any], raw_tail) if str(line).strip()]
        rc = meta.get("return_code", nested.get("return_code", 0))
        return {
            "package": str(data.get("package") or "") or None,
            "return_code": _code(rc) if _code(rc) is not None else 0,
            "last_step": nested.get("last_step", data.get("current")),
            "total": nested.get("total", data.get("total")),
            "unit": nested.get("unit") or data.get("unit"),
            "done_pattern_declared": True,
            "done_matched": False,
            "log_tail": tail,
            "said": progress.get("message") if isinstance(progress.get("message"), str) else None,
        }
    return None


def failed_step(
    status: JobStatus, recorded: Mapping[str, Any] | None = None
) -> dict[str, Any] | None:
    """The pipeline step JARVIS's own records say failed, or None. One reader for every
    run and serve, while the job still runs and after it ends.

    ``package`` is the execution's ``outcomes.application.failed_package``, else the
    package of the step's latest ``jarvis.progress.v1`` record when that record's state
    is ``failed``; ``said`` is that record's own words, such as "semba_apps.fdtd exited
    with status 78". ``recorded`` is the progress relay kept from an earlier look,
    for a look that brings none (a cancel's).
    """
    progress = status.progress.model_dump(mode="json") if status.progress else dict(recorded or {})
    data = _dict(progress.get("data"))
    application = _dict((status.outcomes or {}).get("application"))
    package = (
        application.get("failed_package")
        if application.get("state") in ("failed", "unfinished")
        else None
    )
    said: str | None = None
    if data.get("state") == "failed":
        package = package or data.get("package")
        message = progress.get("message")
        said = message if isinstance(message, str) and message else None
    elif application.get("state") == "unfinished":
        ev_msg = _dict(application.get("evidence")).get("message")
        said = ev_msg if isinstance(ev_msg, str) and ev_msg else None
    if not package and not said:
        return None
    return {"package": str(package) if package else None, "said": said}


def step_failed_line(step: Mapping[str, Any]) -> str:
    """Say that a step failed, in JARVIS's words, for a job that has not ended yet."""
    said = f": {step['said']}" if step.get("said") else ""
    return (
        f"a pipeline step failed, {step.get('package') or 'a step'}{said}; "
        "JARVIS stops the pipeline when a step fails, and the job ends when it has"
    )


def ending(
    status: JobStatus,
    requested: Mapping[str, Any] | None = None,
    recorded_progress: Mapping[str, Any] | None = None,
    logs: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    time_limit_s: float | None = None,
) -> dict[str, Any]:
    """How a final job ended: ``how``, ``sentence`` and the facts that decided it.

    ``requested`` is relay's own request to end it (the operation's
    ``end_request``, else ``status.end_request``). ``scheduler`` is
    ``status.scheduler_end``; ``jarvis`` is the execution record's cancel and
    stop requests and termination, as JARVIS wrote them. A stopped job says how
    far it got and whether it wrote a checkpoint in JARVIS's own sentence
    (``metadata.stopped``), when JARVIS wrote one. A failed job says how it
    ended, then which pipeline step failed (:func:`failed_step`), then where the
    application's own words are: ``logs``, the start and end of its stdout and
    stderr (:func:`clio_relay.surface.outputs.log_windows`), named under
    ``output`` by path and size. Nothing is picked out of them. JARVIS's record of
    the failure comes last, labelled as JARVIS's. ``card_sentence`` is the same
    without where the output is, for the job card, which carries it as typed
    ``output``. ``recorded_progress`` is the progress relay kept.
    """
    requested = dict(requested or status.end_request or {}) or None
    scheduler = dict(status.scheduler_end or {}) or None
    control: dict[str, Any] = status.control or {}
    termination = _dict(control.get("termination"))
    asked = _jarvis_request(control)
    cause = (scheduler or {}).get("cause")
    by_request = termination.get("reason") in ("stop_request", "cancel_request")
    cancelled = status.state == JobState.CANCELLED or cause == "cancelled"
    fault: str | None = None
    how: How
    unfinished = unfinished_application(status, recorded_progress)
    if cause == "time_limit" or (
        not (requested or asked) and _hit_time_limit(status, termination, logs, time_limit_s)
    ):
        how = "time_limit"
    elif (requested or asked) and (cancelled or by_request):
        fault = stop_fault(control)
        how = "failed" if fault else "stopped"
    elif cancelled:
        how = "cancelled"
    elif unfinished is not None:
        how = "failed"
    elif status.state == JobState.COMPLETED and not cause:
        how = "completed"
    else:
        how = "failed"
    stopped = _dict(control.get("stopped")) if how == "stopped" or fault else {}
    sentence = _sentence(
        how, status, requested, asked, scheduler, termination, stopped, fault, unfinished
    )
    step = (
        failed_step(status, recorded_progress)
        if how in ("failed", "stopped") and not fault
        else None
    )
    output = _streams(logs) if how == "failed" else {}
    if step is not None and how == "failed" and unfinished is None:
        sentence += f" {_step_said(step)}"
    elif step is not None and how == "stopped":
        sentence += f" {_step_said(step).replace('Its step', 'As it stopped, its step', 1)}"
    card = sentence
    if output:
        sentence += f" {_output_said(output)}"
    if (
        how == "failed"
        and unfinished is None
        and status.message
        and status.message not in sentence
    ):
        said = status.message
        record = f" JARVIS's record of it: {said}{'' if said.endswith(_ENDS) else '.'}"
        sentence += record
        card += record
    if fault:
        headline = "did not stop cleanly"
    elif unfinished is not None and how == "failed":
        headline = "stopped early without finishing"
    else:
        headline = HEADLINES[how]
    if how == "stopped" and _code(termination.get("child_return_code")) not in (None, 0):
        headline = "stopped on request"
    app_exit = (
        unfinished["return_code"]
        if unfinished is not None and how == "failed"
        else _code(termination.get("child_return_code"))
    )
    return {
        "how": how,
        "headline": headline,
        "sentence": sentence,
        "card_sentence": card,
        "requested": requested,
        "scheduler": scheduler,
        "jarvis": {key: control[key] for key in control} or None,
        "exit_code": None if how == "time_limit" else status.exit_code,
        "application_exit_code": app_exit,
        "failed_step": step,
        "unfinished": unfinished if how == "failed" else None,
        "stop_fault": fault,
        "output": output or None,
    }


_ENDS = (".", "!", "?", ")")


def _streams(logs: Mapping[str, Mapping[str, Any]] | None) -> dict[str, dict[str, Any]]:
    """Where the job's own stdout and stderr are, and their sizes; their text stays in logs."""
    return {
        stream: {"path": found["path"], "size": found.get("size")}
        for stream in ("stdout", "stderr")
        if (found := (logs or {}).get(stream)) and found.get("path")
    }


def _output_said(output: Mapping[str, Mapping[str, Any]]) -> str:
    """Say where the application's own words are, without picking any line from them."""
    named = [
        f"{stream} {found['path']}" + ("" if found.get("size") else " (empty)")
        for stream, found in output.items()
    ]
    return (
        "The application's own output is shown with this job, the start and end of "
        f"each stream; the whole files are {' and '.join(named)}."
    )


def _cancelled_by_relay(requested: Mapping[str, Any] | None) -> bool:
    return bool(requested) and (requested or {}).get("why") == "cancel"


def stop_fault(control: Mapping[str, Any]) -> str | None:
    """Why a requested stop was not clean, from JARVIS's records, or None.

    It is not clean when ``ppl stop`` timed out or exited nonzero (JARVIS's
    ``termination``, or its ``stopped.fault``), or when the job was cancelled
    before JARVIS recorded the stop's end at all (relay's cancel escalated past
    a stop that never finished).
    """
    termination = _dict(control.get("termination"))
    stopped = _dict(control.get("stopped"))
    if stopped.get("clean") is False and stopped.get("fault"):
        return str(stopped["fault"])
    rc = termination.get("stop_return_code")
    if termination.get("stop_timed_out"):
        limit = termination.get("stop_timeout")
        within = f" within {_seconds(limit)} s" if isinstance(limit, int | float) else ""
        return f"JARVIS's ppl stop did not finish{within} (exit {rc if rc is not None else 124})"
    if isinstance(rc, int) and not isinstance(rc, bool) and rc != 0:
        return f"JARVIS's ppl stop exited with status {rc}"
    cancel = _dict(control.get("cancel_request"))
    ended = (
        rc is not None
        or termination.get("stopped_at")
        or termination.get("stop_ended_at")
        or termination.get("stop_window")
    )
    if termination.get("reason") == "stop_request" and not ended and cancel:
        at = f" at {_asked_at(cancel)}" if cancel.get("requested_at") else ""
        return f"the job was cancelled{at} before JARVIS recorded an end to its ppl stop"
    return None


def _asked_at(request: Mapping[str, Any]) -> str | None:
    """A JARVIS request's time with its clock's host, as JARVIS recorded it (``requested_on``)."""
    when = request.get("requested_at")
    if not when:
        return None
    host = request.get("requested_on")
    return f"{when} on {host}'s clock" if host else str(when)


def _our_at(requested: Mapping[str, Any]) -> str:
    """Relay's own request time, read on this computer's clock, and so labelled."""
    return f"{requested.get('at')} on {LOCAL_CLOCK}"


def _step_said(step: Mapping[str, Any]) -> str:
    """The failed step, and its own exit as JARVIS's progress record says it."""
    line = f"Its step {step.get('package') or 'in the pipeline'} failed"
    return line + (f": {str(step['said']).rstrip('.')}." if step.get("said") else ".")


def _unfinished_said(unfinished: Mapping[str, Any]) -> str:
    """Describe an exit-0 unfinished run in plain words, quoting the program's last lines."""
    who = unfinished.get("package") or "the application"
    rc = unfinished.get("return_code", 0)
    last_step = unfinished.get("last_step")
    total = unfinished.get("total")
    unit = unfinished.get("unit")
    reached = ""
    if last_step is not None:
        of_total = f" of {_amount(total)}" if total is not None else ""
        count_for_unit = total if total is not None else last_step
        unit_str = str(unit) if unit else ""
        if unit_str and count_for_unit != 1 and not unit_str.endswith("s"):
            unit_str = f"{unit_str}s"
        unit_text = f" {unit_str}" if unit_str else ""
        reached = f" after reaching {_amount(last_step)}{of_total}{unit_text}"
    line = (
        f"It stopped early without finishing: {who} exited with status {rc}{reached}, "
        "and its declared completion line never printed."
    )
    raw_tail: Any = unfinished.get("log_tail") or []
    tail = [str(item).strip() for item in cast(list[Any], raw_tail) if str(item).strip()]
    if tail:
        quoted = "; ".join(f'"{entry}"' for entry in tail[-3:])
        line += f" Last lines from the program: {quoted}."
    return line


def _sentence(
    how: How,
    status: JobStatus,
    requested: Mapping[str, Any] | None,
    asked: tuple[str, Mapping[str, Any]] | None,
    scheduler: Mapping[str, Any] | None,
    termination: Mapping[str, Any],
    stopped: Mapping[str, Any] | None = None,
    fault: str | None = None,
    unfinished: Mapping[str, Any] | None = None,
) -> str:
    said = _scheduler_said(scheduler)
    code = status.exit_code
    parts: list[str] = []
    if fault:
        parts.append(f"It did not stop cleanly: {fault}.")
        if requested:
            why = f" ({requested['why']})" if requested.get("why") else ""
            parts.append(f"It had been asked to end at {_our_at(requested)}{why}.")
        elif asked:
            kind, request = asked
            when = _asked_at(request)
            parts.append(f"JARVIS recorded a {kind}" + (f" at {when}." if when else "."))
        if said:
            parts.append(f"{said}.")
    elif how == "time_limit":
        parts.append(
            f"It ended at its time limit: {said}." if said else "It ended at its time limit."
        )
        if requested:
            parts.append(f"It had also been asked to end at {_our_at(requested)}.")
    elif how == "stopped":
        own = _code(termination.get("child_return_code"))
        cleanly = " and ended cleanly" if own in (None, 0) else ""
        if requested and _cancelled_by_relay(requested):
            parts.append(
                f"It stopped on request{cleanly}: it was cancelled at "
                f"{_our_at(requested)}, and it ended through JARVIS's clean stop."
            )
        elif requested:
            why = f" ({requested['why']})" if requested.get("why") else ""
            parts.append(
                f"It stopped on request{cleanly}: it was asked to end at {_our_at(requested)}{why}."
            )
        elif asked:
            kind, request = asked
            when = _asked_at(request)
            at = f" at {when}" if when else ""
            parts.append(
                f"It stopped on a request not sent from here{cleanly}: JARVIS "
                f"recorded a {kind}{at}."
            )
        if said:
            parts.append(f"{said}.")
        if cleanly and code == 0 and status.state == JobState.COMPLETED:
            name = _PROVIDERS.get(str((scheduler or {}).get("provider")), "the scheduler")
            parts.append(
                f"Because the application ended itself, {name} records a normal end "
                "(exit 0), not a cancel."
            )
    elif how == "cancelled":
        parts.append(f"It was cancelled from outside: {said or 'the scheduler cancelled it'}.")
    elif how == "failed":
        if unfinished is not None:
            parts.append(_unfinished_said(unfinished))
            if said:
                parts.append(f"{said}.")
        elif said and scheduler and scheduler.get("cause"):
            parts.append(f"It failed: {said}.")
        else:
            parts.append(f"It failed with exit code {code}." if code is not None else "It failed.")
            if said:
                parts.append(f"{said}.")
            if code and state_words((scheduler or {}).get("native_state")) == "completed":
                name = _PROVIDERS.get(str((scheduler or {}).get("provider")), "the scheduler")
                parts.append(
                    f"{name} counts the job's script, which ended normally; "
                    f"exit code {code} is the application's own."
                )
        if requested:
            parts.append(f"It had been asked to end at {_our_at(requested)}.")
    else:
        parts.append(f"It completed with exit code {code if code is not None else 0}.")
        if requested:
            parts.append(
                f"It had been asked to end at {_our_at(requested)}; "
                "nothing on record shows that request ended it."
            )
    if jarvis := _jarvis_said(termination):
        parts.append(jarvis)
    if stopped:
        parts.extend(_stop_reached(stopped, termination))
    return " ".join(parts)


def _scheduler_said(scheduler: Mapping[str, Any] | None) -> str | None:
    if not scheduler or not scheduler.get("native_state"):
        return None
    line = scheduler_state_said(scheduler.get("provider"), scheduler["native_state"]) or ""
    reason = scheduler.get("native_reason")
    cause = _CAUSE_WORDS.get(str(scheduler.get("cause") or ""))
    if reason and not (cause and state_words(scheduler["native_state"])):
        word = _REASON_WORDS.get(str(reason))
        line += f", because of {word}" if word else f" (its reason: {reason})"
    if cause and not state_words(scheduler["native_state"]):
        line += f", ended by {cause}"
    if scheduler.get("said"):
        line += f": {str(scheduler['said']).rstrip('.')}"
    return line


def _jarvis_said(termination: Mapping[str, Any]) -> str | None:
    """Say what JARVIS recorded about the job's termination, from its own fields."""
    reason = termination.get("reason")
    if not reason:
        return None
    signal = termination.get("signal")
    got = {
        "stop_request": "the stop request",
        "cancel_request": "the cancel request",
        "scheduler": "a signal from the scheduler",
    }.get(str(reason), str(reason))
    line = f"JARVIS received {got}" + (f" (SIG{signal})" if signal else "")
    if (rc := termination.get("stop_return_code")) is not None:
        if termination.get("stop_timed_out"):
            limit = termination.get("stop_timeout")
            after = f" after {_seconds(limit)} s" if isinstance(limit, int | float) else ""
            line += f", ran ppl stop (exit {rc}, timed out{after})"
        else:
            line += f", ran ppl stop (exit {rc})"
        reached = termination.get("stop_reached")
        if isinstance(reached, list) and (rc or termination.get("stop_timed_out")):
            line += (
                " after the stop() of " + ", ".join(map(str, cast(list[Any], reached)))
                if reached
                else " before any package's stop() finished"
            )
    ended = termination.get("child_ended")
    child_rc = termination.get("child_return_code")
    if ended:
        line += {
            "on_its_own": ", and the application then ended without a signal from JARVIS",
            "after_term": ", and the application ended after JARVIS sent it TERM",
            "after_kill": ", and JARVIS killed the application",
        }.get(str(ended), f", and the application ended ({ended})")
        if child_rc is not None:
            line += f" with code {child_rc}"
        took = _between(termination.get("received_at"), termination.get("stopped_at"))
        if took is not None:
            line += f", {_seconds(round(took))} s after the job saw the request"
        if termination.get("child_reaped") is False:
            line += ", though it was still running after KILL when JARVIS last looked"
    elif termination.get("stop_return_code") is None:
        line += ", and recorded nothing after it"
    else:
        line += ", and recorded nothing after that"
    if termination.get("cancelled_during_stop"):
        line += "; a cancel arrived while it was stopping"
    return line + "."


def stop_window(control: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """The stop window JARVIS recorded, while the job ends on its own, else None.

    A package's ``stop()`` may say how long its application needs to end cleanly
    (``Pkg.stopping_within``); JARVIS's job entry records the latest deadline as
    ``termination.stop_window`` and waits for it, capped by the job's own limit,
    before it signals the application. Until then the job is ending, and a caller
    does not cancel it.
    """
    termination = _dict((control or {}).get("termination"))
    window = _dict(termination.get("stop_window"))
    until = window.get("until_epoch")
    if not isinstance(until, int | float) or isinstance(until, bool):
        return None
    if termination.get("stopped_at") or termination.get("cancelled_during_stop"):
        return None
    return window


def ending_window(status: JobStatus, grace_s: float, asked_at: float) -> dict[str, Any] | None:
    """The job's live stop window, while its deadline plus ``grace_s`` has not passed.

    ``asked_at`` is relay's own time (epoch seconds) of the stop request. The
    window's length is measured on the job's clock alone (from when the job saw
    the request to the end its packages declared), then laid on relay's clock
    from ``asked_at``: a compute node's clock is never compared with relay's.
    Past that, JARVIS's own escalation has not ended the job, and a caller's
    usual cancel applies again.
    """
    window = stop_window(status.control)
    if window is None:
        return None
    span = window_span(window, _dict(_dict(status.control).get("termination")))
    if span is None or time.time() > asked_at + span + grace_s:
        return None
    return window


def window_span(window: Mapping[str, Any], termination: Mapping[str, Any]) -> float | None:
    """Seconds from the job seeing the stop request to the end its packages declared.

    Both ends are the job's own times, so the span holds whatever the job's clock
    says against relay's. Without the job's receipt time, the longest window a
    package declared stands in.
    """
    until = window.get("until_epoch")
    seen = _epoch(termination.get("received_at"))
    if isinstance(until, int | float) and not isinstance(until, bool) and seen is not None:
        return max(0.0, float(until) - seen)
    spans = [
        float(within)
        for declared in _dict(window.get("packages")).values()
        if isinstance(within := _dict(declared).get("within_s"), int | float)
        and not isinstance(within, bool)
    ]
    return max(spans) if spans else None


def stopping_line(window: Mapping[str, Any], control: Mapping[str, Any] | None) -> str:
    """Say that the application is ending and within how long, in the package's own reasons."""
    termination = _dict(_dict(control).get("termination"))
    named: list[str] = []
    for package, declared in sorted(_dict(window.get("packages")).items()):
        reason = _dict(declared).get("reason")
        named.append(f"{package}" + (f" ({reason})" if reason else ""))
    who = ", ".join(named) or "the application"
    span = window_span(window, termination)
    within = f"within {_seconds(round(span))} s of seeing the request" if span is not None else ""
    return f"stopping: {who} said it ends {within or 'after a clean stop'}; JARVIS waits for it"


def _jarvis_request(control: Mapping[str, Any]) -> tuple[str, Mapping[str, Any]] | None:
    for key, kind in (("stop_request", "stop request"), ("cancel_request", "cancel request")):
        request = _dict(control.get(key))
        if request and request.get("status") != "failed":
            return kind, request
    return None


def _seconds(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else f"{value:g}"


def _epoch(value: object) -> float | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        found = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (found if found.tzinfo else found.replace(tzinfo=UTC)).timestamp()


def _between(start: object, end: object) -> float | None:
    """Seconds between two times one clock wrote, or None."""
    first, last = _epoch(start), _epoch(end)
    return None if first is None or last is None or last < first else last - first


def _code(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _amount(value: object) -> str:
    if isinstance(value, int | float) and not isinstance(value, bool):
        return _seconds(value)
    return str(value)


def _stop_reached(stopped: Mapping[str, Any], termination: Mapping[str, Any]) -> list[str]:
    """How far the application got through its stop, from JARVIS's structured record.

    JARVIS's own sentence sets the login node's request time against the job's
    clock; this one compares the job's times only with each other.
    """
    parts: list[str] = []
    window = _dict(stopped.get("stop_window"))
    for package, declared in sorted(_dict(window.get("packages")).items()):
        within = _dict(declared).get("within_s")
        if isinstance(within, int | float) and not isinstance(within, bool):
            reason = _dict(declared).get("reason")
            parts.append(
                f"{package} said it would end within {_seconds(round(within, 1))} s"
                + (f" ({reason})." if reason else ".")
            )
    if stopped.get("ended") == "cancelled":
        parts.append("It was cancelled before it ended through its own stop.")
    for got in cast(list[Any], stopped.get("progress") or []):
        got = _dict(got)
        if not got.get("package_id") or got.get("current") is None:
            continue
        line = f"{got['package_id']} reached {_amount(got['current'])}"
        if got.get("total") is not None:
            line += f" of {_amount(got['total'])}"
        parts.append(line + (f" {got['unit']}." if got.get("unit") else "."))
    checkpoint = _dict(stopped.get("checkpoint"))
    if checkpoint.get("reported") is False:
        parts.append("No package reports checkpoints, so nothing says a final one was written.")
    elif checkpoint.get("reported"):
        last = _dict(checkpoint.get("last"))
        where = last.get("location") or last.get("logical_name") or "a checkpoint"
        after = _between(termination.get("received_at"), last.get("at"))
        if after is not None:
            parts.append(
                f"It wrote a checkpoint after it saw the request: {where} at {last['at']}."
            )
        elif _epoch(termination.get("received_at")) is not None and _epoch(last.get("at")):
            parts.append(
                f"It wrote no checkpoint after it saw the request; the last is {where} "
                f"at {last.get('at')}."
            )
        else:
            parts.append(f"Its last checkpoint is {where} at {last.get('at')}.")
    return parts


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}
