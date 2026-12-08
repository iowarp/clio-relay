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
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any, Literal, cast

from clio_relay.jobs.handles import JobState, JobStatus

END_SCHEMA = "jarvis.scheduler.end.v1"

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
#: A stop request the job saw this many seconds after it was written is worth saying
SEEN_LAG_S = 10.0
HEADLINES: dict[str, str] = {
    "stopped": "stopped on request",
    "time_limit": "ended at its time limit",
    "cancelled": "was cancelled outside relay",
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
    package = application.get("failed_package") if application.get("state") == "failed" else None
    said: str | None = None
    if data.get("state") == "failed":
        package = package or data.get("package")
        message = progress.get("message")
        said = message if isinstance(message, str) and message else None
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
) -> dict[str, Any]:
    """How a final job ended: ``how``, ``sentence`` and the facts that decided it.

    ``requested`` is relay's own request to end it (the operation's
    ``end_request``, else ``status.end_request``). ``scheduler`` is
    ``status.scheduler_end``; ``jarvis`` is the execution record's cancel and
    stop requests and termination, as JARVIS wrote them. A stopped job says how
    far it got and whether it wrote a checkpoint in JARVIS's own sentence
    (``metadata.stopped``), when JARVIS wrote one. A failed job whose
    pipeline step failed (:func:`failed_step`) says so first, in JARVIS's words:
    its record's error and the step's own exit, then the exit code and the
    scheduler's end. ``recorded_progress`` is the progress relay kept.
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
    if cause == "time_limit":
        how = "time_limit"
    elif (requested or asked) and (cancelled or by_request):
        fault = stop_fault(control)
        how = "failed" if fault else "stopped"
    elif cancelled:
        how = "cancelled"
    elif status.state == JobState.COMPLETED and not cause:
        how = "completed"
    else:
        how = "failed"
    stopped = _dict(control.get("stopped")) if how == "stopped" or fault else {}
    sentence = _sentence(how, status, requested, asked, scheduler, termination, stopped, fault)
    step = failed_step(status, recorded_progress) if how == "failed" and not fault else None
    if step is not None:
        sentence = f"{_step_said(step, status.message)} {sentence}"
    return {
        "how": how,
        "headline": "did not stop cleanly" if fault else HEADLINES[how],
        "sentence": sentence,
        "requested": requested,
        "scheduler": scheduler,
        "jarvis": {key: control[key] for key in control} or None,
        "exit_code": status.exit_code,
        "failed_step": step,
        "stop_fault": fault,
    }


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
        at = f" at {cancel['requested_at']}" if cancel.get("requested_at") else ""
        return f"the job was cancelled{at} before JARVIS recorded an end to its ppl stop"
    return None


def _step_said(step: Mapping[str, Any], error: str | None) -> str:
    """The failed step first, in JARVIS's words: the step's own exit, then its record's error."""
    line = f"Its step {step.get('package') or 'in the pipeline'} failed"
    line += f": {str(step['said']).rstrip('.')}." if step.get("said") else "."
    if error:
        line += f" JARVIS says: {error.rstrip('.')}."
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
) -> str:
    said = _scheduler_said(scheduler)
    code = status.exit_code
    parts: list[str] = []
    if fault:
        own = bool(stopped and stopped.get("sentence"))
        parts.append("It did not stop cleanly." if own else f"It did not stop cleanly: {fault}.")
        if requested:
            why = f" ({requested['why']})" if requested.get("why") else ""
            parts.append(f"Relay had asked it to end at {requested.get('at')}{why}.")
        elif asked:
            kind, request = asked
            when = request.get("requested_at")
            parts.append(f"JARVIS recorded a {kind}" + (f" at {when}." if when else "."))
        if said:
            parts.append(f"{said}.")
    elif how == "time_limit":
        parts.append(f"It ended at its time limit: {said}.")
        if requested:
            parts.append(f"Relay had also asked it to end at {requested.get('at')}.")
    elif how == "stopped":
        if requested:
            why = f" ({requested['why']})" if requested.get("why") else ""
            parts.append(
                f"It stopped on request: relay asked it to end at {requested.get('at')}{why}."
            )
        elif asked:
            kind, request = asked
            when = request.get("requested_at")
            at = f" at {when}" if when else ""
            parts.append(
                f"It stopped on a request relay did not send: JARVIS recorded a {kind}{at}."
            )
        if said:
            parts.append(f"{said}.")
    elif how == "cancelled":
        parts.append(f"It was cancelled outside relay: {said or 'the scheduler cancelled it'}.")
    elif how == "failed":
        if said and scheduler and scheduler.get("cause"):
            parts.append(f"It failed: {said}.")
        else:
            parts.append(f"It failed with exit code {code}." if code is not None else "It failed.")
            if said:
                parts.append(f"{said}.")
        if requested:
            parts.append(f"Relay had asked it to end at {requested.get('at')}.")
    else:
        parts.append(f"It completed with exit code {code if code is not None else 0}.")
        if requested:
            parts.append(
                f"Relay had asked it to end at {requested.get('at')}; "
                "nothing on record shows that request ended it."
            )
    if stopped and stopped.get("sentence"):
        parts.append(f"JARVIS says: {str(stopped['sentence']).rstrip('.')}.")
    elif jarvis := _jarvis_said(termination):
        parts.append(jarvis)
    return " ".join(parts)


def _scheduler_said(scheduler: Mapping[str, Any] | None) -> str | None:
    if not scheduler or not scheduler.get("native_state"):
        return None
    provider = str(scheduler.get("provider") or "the scheduler")
    name = _PROVIDERS.get(provider, provider)
    line = f"{name} says {scheduler['native_state']}"
    if scheduler.get("native_reason"):
        line += f" ({scheduler['native_reason']})"
    cause = _CAUSE_WORDS.get(str(scheduler.get("cause") or ""))
    if cause:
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
    lag = termination.get("seen_lag_s")
    if isinstance(lag, int | float) and not isinstance(lag, bool) and lag >= SEEN_LAG_S:
        line += f" {_seconds(lag)} s after it was written"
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
            "on_its_own": ", and the application ended on its own",
            "after_term": ", and the application ended after TERM",
            "after_kill": ", and the application was killed",
        }.get(str(ended), f", and the application ended ({ended})")
        if child_rc is not None:
            line += f" with code {child_rc}"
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


def ending_window(status: JobStatus, grace_s: float) -> dict[str, Any] | None:
    """The job's live stop window, while its deadline plus ``grace_s`` has not passed.

    Past that, JARVIS's own escalation has not ended the job, and a caller's
    usual cancel applies again.
    """
    window = stop_window(status.control)
    if window is None or time.time() > float(window["until_epoch"]) + grace_s:
        return None
    return window


def stopping_line(window: Mapping[str, Any]) -> str:
    """Say that the application is ending and by when, in the package's own reasons."""
    named: list[str] = []
    for package, declared in sorted(_dict(window.get("packages")).items()):
        reason = _dict(declared).get("reason")
        named.append(f"{package}" + (f" ({reason})" if reason else ""))
    who = ", ".join(named) or "the application"
    return f"stopping: {who} said it ends by {window.get('until')}; JARVIS waits for it"


def _jarvis_request(control: Mapping[str, Any]) -> tuple[str, Mapping[str, Any]] | None:
    for key, kind in (("stop_request", "stop request"), ("cancel_request", "cancel request")):
        request = _dict(control.get(key))
        if request and request.get("status") != "failed":
            return kind, request
    return None


def _seconds(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else f"{value:g}"


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}
