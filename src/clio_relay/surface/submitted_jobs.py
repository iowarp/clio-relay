"""Each scheduler job an operation submits keeps its own record.

An install, or a run that needs software first, submits JARVIS's check job,
then perhaps a build job, and then its own job. The operation follows one at a
time, and its card names the newest, so the ones before it are kept on the
record's ``jobs`` (:class:`~clio_relay.jobs.records.SubmittedJob`): each is
appended when relay submits it and changed only by what relay sees of that
job, so the operation's next phase never rewrites it. The card lists every one
of them, and the operation's own job after them, as its ``jobs``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

from clio_relay import jarvis_submit
from clio_relay.jobs.handles import JobHandle, JobState, JobStatus, utc_now
from clio_relay.jobs.records import OperationRecord, SubmittedJob, SubmittedKind
from clio_relay.surface import install_logs
from clio_relay.surface.card_clocks import clocks, one_clock

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

_ENDED: dict[JobState, Literal["completed", "failed", "cancelled"]] = {
    JobState.COMPLETED: "completed",
    JobState.FAILED: "failed",
    JobState.CANCELLED: "cancelled",
}


def submitted(record: OperationRecord, handle: JobHandle, kind: SubmittedKind) -> None:
    """Add the job relay just submitted for ``record``. The caller holds its lock."""
    if handle.native_id is not None and _entry(record, handle) is not None:
        return
    record.jobs.append(
        SubmittedJob(job_id=handle.native_id, kind=kind, log=install_logs.log_path(handle))
    )


def label(record: OperationRecord, handle: JobHandle, text: str | None) -> None:
    """Name the job ``handle`` is, as its card calls it."""
    entry = _entry(record, handle)
    if entry is not None and text:
        entry.label = text


def seen(record: OperationRecord, handle: JobHandle, status: JobStatus) -> None:
    """Record what a look at the open job found: queued or running, and when it started.

    A running job starts at the scheduler's start when the site gives one, else when
    relay first saw it running.
    """
    entry = _entry(record, handle)
    if entry is None or status.state.final:
        return
    entry.state = "running" if status.state == JobState.RUNNING else "queued"
    entry.native_state = status.native_state or entry.native_state
    entry.jarvis_state = status.jarvis_state or entry.jarvis_state
    if status.state == JobState.RUNNING and entry.running_seen_at is None:
        entry.running_seen_at = utc_now()
    if status.started_at is not None:
        entry.started_at, entry.clock = status.started_at, "scheduler"
    elif entry.clock != "scheduler" and entry.running_seen_at is not None:
        entry.started_at, entry.clock = entry.running_seen_at, "here"


def ended(record: OperationRecord, handle: JobHandle, status: JobStatus) -> None:
    """Record the job's end: its state, exit code, outcome, and when it started and ended.

    Both times come from one clock: the scheduler's when the site recorded both, else
    this computer's, when relay first saw the job running and when it saw the end.
    """
    entry = _entry(record, handle)
    if entry is None or not status.state.final:
        return
    entry.outcome = _outcome(status)
    # A check that ends needing a decision did its job, whatever the site calls it.
    entry.state = "completed" if entry.outcome == "needs_decision" else _ENDED[status.state]
    entry.exit_code = status.exit_code
    # The scheduler's own end word, or None: never a live word or JARVIS's state.
    entry.native_state = status.native_state
    entry.jarvis_state = status.jarvis_state
    began = status.started_at or (entry.started_at if entry.clock == "scheduler" else None)
    if began is not None and status.ended_at is not None:
        entry.started_at, entry.ended_at, entry.clock = began, status.ended_at, "scheduler"
    else:
        entry.started_at, entry.ended_at, entry.clock = entry.running_seen_at, utc_now(), "here"


def keep_end(
    service: RelayService, operation_id: str, handle: JobHandle, status: JobStatus
) -> None:
    """Record an ended job's end on its operation, before the operation moves on."""
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        ended(record, handle, status)
        service.operations.put(operation_id, record)


def cards(record: OperationRecord, site_label: str, own: dict[str, Any]) -> list[dict[str, Any]]:
    """Every job the operation submitted, oldest first, as its card lists them.

    ``own`` is the card's own fields: they make the operation's own job, last,
    once it has one. A job still open when its operation ended reads ``ended``
    with no outcome. ``current`` marks the job the card's ``job_id`` names.
    """
    found = [_card(entry, site_label, ended=record.state.final) for entry in record.jobs]
    known = {entry.job_id for entry in record.jobs if entry.job_id}
    if record.handle is not None and record.handle.native_id not in known:
        began, finished, clock = one_clock(record)
        found.append(
            {
                "job_id": record.handle.native_id,
                "kind": "service" if record.kind == "serve" else "run",
                "label": own.get("label"),
                "phase": own.get("phase"),
                "outcome": own.get("outcome"),
                "exit_code": record.exit_code,
                "jarvis_state": (record.result or {}).get("jarvis_state"),
                "native_state": (record.result or {}).get("native_state"),
                "submitted_at": _submitted_at(record),
                "started_at": began.isoformat() if began else None,
                "ended_at": finished.isoformat() if finished else None,
                "clocks": clocks(
                    site_label, {"started_at": (began, clock), "ended_at": (finished, clock)}
                ),
                "log": None,
            }
        )
    for card in found:
        card["current"] = bool(card["job_id"]) and card["job_id"] == own.get("job_id")
    return found


def _card(entry: SubmittedJob, site_label: str, *, ended: bool) -> dict[str, Any]:
    final = entry.state in ("completed", "failed", "cancelled")
    return {
        "job_id": entry.job_id,
        "kind": entry.kind,
        "label": entry.label,
        "phase": "ended" if final or ended else entry.state,
        "outcome": entry.outcome,
        "exit_code": entry.exit_code,
        "jarvis_state": entry.jarvis_state,
        "native_state": entry.native_state,
        "submitted_at": entry.submitted_at.isoformat(),
        "started_at": entry.started_at.isoformat() if entry.started_at else None,
        "ended_at": entry.ended_at.isoformat() if entry.ended_at else None,
        "clocks": clocks(
            site_label,
            {
                "submitted_at": (entry.submitted_at, ("here", None)),
                "started_at": (entry.started_at, (entry.clock, None)),
                "ended_at": (entry.ended_at, (entry.clock, None)),
            },
        ),
        "log": entry.log,
    }


def _submitted_at(record: OperationRecord) -> str | None:
    """When the operation's own job was submitted, here: the move that named its id."""
    native = record.handle.native_id if record.handle else None
    named = [change.at for change in record.history if change.note == f"native id {native}"]
    return named[-1].isoformat() if named else None


def _entry(record: OperationRecord, handle: JobHandle) -> SubmittedJob | None:
    for entry in reversed(record.jobs):
        if entry.job_id == handle.native_id:
            return entry
    return None


def _outcome(status: JobStatus) -> str:
    if status.state == JobState.COMPLETED:
        return "succeeded"
    if status.state == JobState.CANCELLED:
        return "cancelled"
    if status.exit_code == jarvis_submit.EXIT_DECISION:
        return "needs_decision"
    return "failed"
