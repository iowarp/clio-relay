"""A service bound to a job: the job's end starts its hold, never its stop.

The service stays up after that job, so a view can show the job's last output:
until it is closed, its idle release passes, its own walltime ends, or the
``hold_after_bound`` the caller chose passes. Relay sets no hold of its own.
"""

from __future__ import annotations

from datetime import timedelta

from clio_relay.jobs.handles import JobStatus, utc_now
from clio_relay.jobs.records import OperationRecord
from clio_relay.serve.plan import ServePlan


def ended(plan: ServePlan, bound: OperationRecord | None) -> bool:
    """Record when the bound job ended; True when this call recorded it."""
    if plan.bound_ended_at is not None or bound is None or not bound.state.final:
        return False
    plan.bound_ended_at = bound.history[-1].at if bound.history else utc_now()
    return True


def hold(plan: ServePlan) -> tuple[str, bool]:
    """The service's note once its bound job ended, and whether its hold has passed."""
    assert plan.bound_ended_at is not None
    held = f"the job it is bound to ({plan.bound_to}) ended at {plan.bound_ended_at:%H:%M:%S} UTC"
    seconds = plan.hold_after_bound_s
    if seconds is None or (utc_now() - plan.bound_ended_at).total_seconds() < seconds:
        until = plan.bound_ended_at + timedelta(seconds=seconds or 0)
        return f"{held}; the service stays up for viewing" + (
            f"; held until {until:%H:%M:%S} UTC" if seconds else ""
        ), False
    return f"stopping: {held} and its hold of {int(seconds)} s passed", True


def marked(plan: ServePlan, status: JobStatus) -> JobStatus:
    """Carry ``bound_ended_at`` on every status, so the record and the card show it."""
    if plan.bound_ended_at is None or status.bound_ended_at is not None:
        return status
    return status.model_copy(update={"bound_ended_at": plan.bound_ended_at})
