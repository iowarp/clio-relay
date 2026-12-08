"""Starting again a step that an ended relay process left in ``submitting``.

A process that submits holds the operation's submit lease
(:meth:`~clio_relay.jobs.records.RecordStore.submitting`) from before the record
reads ``submitting`` until the step returns. The operating system drops the
lease when the process dies, and a cancelled call (a host that closed relay
while it worked) drops it too. So a ``submitting`` record with a free lease is
a step that nobody is doing. :meth:`RelayService.refresh` hands those here,
whoever calls it: the job watcher, a ``tasks/get``, a ``describe`` or a fresh
relay's first look. What happens depends on the step:

- the light install check (an ``install`` operation's submit) runs no Spack and
  starts no job, so relay runs it again at once;
- for a run's submit, relay first looks for the job by its operation (``find``)
  and follows a job it finds. A submit cut short may still reach the scheduler,
  so relay waits ``GRACE``. If the adapter can find jobs and still finds none,
  relay submits again. An adapter that cannot find jobs fails the run instead;
- for an install job's start (``ppl install +submit``, or installing
  jarvis-cd), when the adapter lists the site's jobs and no job named for the
  operation (``relay-<operation>``) is listed after the grace, relay starts it again from the
  person's answers. While one is listed, relay waits. An adapter that cannot
  list jobs waits ``START_GRACE`` and then fails the operation.

An operation restarts at most ``MAX_RESTARTS`` times. After that it fails with
the reason, so it can't loop. Each restart is a note in the operation's history.

A live process that loses the answer to its submit (the link timed out or
dropped while the site acted) does not fail the operation either: a job may
have reached the scheduler. It leaves the record in ``submitting`` with the
reason (:func:`answer_lost`), and the next look reconciles it the same way
(:func:`reconcile`), for jobs and services on every adapter. A cancel waits
for that answer too, so it reaches a job the submit started.
"""

from __future__ import annotations

import logging
from contextlib import ExitStack
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

from filelock import Timeout

from clio_relay.adapters.base import BaseAdapter, ListsLiveJobs
from clio_relay.jobs.handles import utc_now
from clio_relay.jobs.records import OperationRecord, OperationState, StateChange
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.surface import installing

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

GRACE = timedelta(minutes=2)
"""How long a submit cut short may still take to reach the site's scheduler."""

MAX_RESTARTS = 3
"""How many times one operation's interrupted steps start again before it fails."""

RESTARTS_KEY = "restarts"

Step = Literal["check", "submit", "start"]

_WHAT: dict[Step, str] = {
    "check": "the install check",
    "submit": "the submission",
    "start": "the install's start",
}


def step_of(record: OperationRecord) -> Step:
    """Name the step a ``submitting`` record is in."""
    if installing.state_of(record).get("stage") == "starting":
        return "start"
    return "check" if record.kind == "install" else "submit"


def can_find(adapter: BaseAdapter[Any]) -> bool:
    """Say whether the adapter finds a job by its operation, so a submit can be redone."""
    return getattr(type(adapter), "find", None) is not BaseAdapter.__dict__["find"]


def _claim(service: RelayService, operation_id: str) -> ExitStack | None:
    """Take the submit lease that nobody holds, or return None while a live process holds it."""
    if service.operations.submit_in_hand(operation_id):
        return None
    stack = ExitStack()
    try:
        stack.enter_context(service.operations.submitting(operation_id, timeout=0))
    except Timeout:
        return None
    return stack


async def restart(service: RelayService, operation_id: str, note: str) -> OperationRecord:
    """Start the operation's interrupted step again, holding its submit lease."""
    stack = _claim(service, operation_id)
    if stack is None:
        return service.operation(operation_id)
    with stack:
        with service.operations.locked(operation_id):
            record = service.operation(operation_id)
            if record.state != OperationState.SUBMITTING:
                return record
            step = step_of(record)
            done = int((record.result or {}).get(RESTARTS_KEY) or 0)
            spent = done >= MAX_RESTARTS
            last = cast(dict[str, Any], (record.result or {}).get(LOST_KEY) or {}).get("why")
            if not spent:
                result: dict[str, Any] = {**(record.result or {}), RESTARTS_KEY: done + 1}
                if result.pop(LOST_KEY, None) is not None:
                    result.pop("message", None)
                if step == "start":
                    state = {**installing.state_of(record), "stage": "asking"}
                    result[installing.INSTALL_KEY] = state
                record.result = result
                record.move(OperationState.AWAITING_INPUT, note)
                service.operations.put(operation_id, record)
        if spent:
            return service.finish(
                operation_id,
                OperationState.FAILED,
                Refusal(
                    RefusalReason.SUBMIT_FAILED,
                    f"{_WHAT[step]} was cut short {done + 1} times; ask for it again"
                    + (f" (the last time: {last})" if last else ""),
                ),
            )
        logger.info("%s: %s", operation_id, note)
        if step == "start":
            return await service.advance(operation_id)
        return await service.submit(operation_id)


async def check_cut_short(service: RelayService, operation_id: str) -> OperationRecord:
    """Run an interrupted light install check again. It holds no job to look for."""
    return await restart(
        service, operation_id, "the install check was cut short; JARVIS checks again"
    )


async def submit_cut_short(service: RelayService, operation_id: str) -> OperationRecord:
    """Submit again a run whose submission was cut short and whose job ``find`` did not find."""
    return await restart(
        service,
        operation_id,
        "the submission was cut short and no job of it was found; relay submits it again",
    )


LOST_KEY = "submit_answer_lost"
"""Result key: when and why the answer to the operation's submit was lost."""


def lost(record: OperationRecord) -> bool:
    """Say whether ``record`` waits to learn whether its submit reached the site."""
    return (
        record.state == OperationState.SUBMITTING
        and record.handle is None
        and LOST_KEY in (record.result or {})
    )


def _lost_at(record: OperationRecord) -> datetime:
    lost_info = cast(dict[str, Any], (record.result or {}).get(LOST_KEY) or {})
    try:
        return datetime.fromisoformat(str(lost_info.get("at")))
    except ValueError:
        return record.updated_at


def _say(service: RelayService, operation_id: str, message: str) -> OperationRecord:
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if not record.state.final and (record.result or {}).get("message") != message:
            record.result = {**(record.result or {}), "message": message}
            service.operations.put(operation_id, record)
    return record


def answer_lost(service: RelayService, operation_id: str, exc: BaseException) -> OperationRecord:
    """Keep a submit whose answer was lost in ``submitting``: its outcome is unknown.

    A link that dropped or timed out while the site submitted may still have
    left a job on the scheduler, so relay records no failure. Its next look
    (:func:`reconcile`) finds the job by its operation and follows it, or after
    ``GRACE`` submits again: the site keeps one job per operation, so a second
    submit answers with the first one's job when it landed.
    """
    why = exc.message if isinstance(exc, Refusal) else f"{type(exc).__name__}: {exc}"
    note = (
        f"relay lost the answer to the submit ({why}); it looks for the job on the site "
        "before it does anything else"
    )
    logger.warning("%s: %s", operation_id, note)
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state != OperationState.SUBMITTING or record.handle is not None:
            return record
        now = utc_now()
        record.result = {
            **(record.result or {}),
            LOST_KEY: {"at": now.isoformat(), "why": why},
            "message": note,
        }
        record.updated_at = now
        record.history.append(StateChange(state=record.state, at=now, note=note))
        service.operations.put(operation_id, record)
    return record


async def reconcile(
    service: RelayService, operation_id: str, adapter: BaseAdapter[Any], record: OperationRecord
) -> OperationRecord:
    """Learn whether a submit whose answer was lost reached the site, and act on it.

    A job found is followed (and ended when the operation was cancelled meanwhile).
    None found after ``GRACE``: a cancelled operation ends, any other submits again.
    """
    try:
        found = await adapter.find(operation_id)
    except Refusal as refusal:
        return service.observation_failed(operation_id, refusal.message, "submission")
    ending = "end_request" in (record.result or {})
    if found is None:
        if utc_now() - _lost_at(record) <= GRACE:
            if ending:
                return _say(
                    service,
                    operation_id,
                    "cancelling: relay ends it once it knows whether its submit reached the site",
                )
            return record
        if ending:
            return service.finish(operation_id, OperationState.CANCELLED, None)
        if not can_find(adapter):
            return service.observation_failed(
                operation_id,
                "the answer to its submit was lost and this site cannot say whether the job "
                "started; cancel it to stop waiting",
                "submission",
            )
        return await submit_cut_short(service, operation_id)
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state.final or record.handle is not None:
            return record
        result = dict(record.result or {})
        result.pop(LOST_KEY, None)
        result.pop("message", None)
        record.result = result
        record.handle = found
        record.move(
            OperationState.QUEUED,
            f"found the job the submit started, native id {found.native_id}",
        )
        service.operations.put(operation_id, record)
    return record


async def start_cut_short(
    service: RelayService,
    operation_id: str,
    adapter: BaseAdapter[Any],
    record: OperationRecord,
) -> OperationRecord:
    """Start an interrupted install again, once the site lists no job of it.

    Relay's jobs carry the operation in their scheduler name (``relay-<operation>``).
    """
    age = utc_now() - record.updated_at
    if installing.state_of(record).get("kind") == "jarvis":
        return await restart(
            service, operation_id, "installing jarvis-cd was cut short; relay installs it again"
        )
    if not isinstance(adapter, ListsLiveJobs):
        return _wait_or_fail(service, operation_id, record, age)
    if age <= GRACE:
        return record
    try:
        listed = await adapter.live_jobs([])
    except Refusal as refusal:
        return service.observation_failed(operation_id, refusal.message, "install")
    if any(operation_id in job.get("name", "") for job in listed):
        return _wait_or_fail(service, operation_id, record, age)
    return await restart(
        service,
        operation_id,
        "the install job's start was cut short and the site lists no job of it; "
        "relay starts it again",
    )


def _wait_or_fail(
    service: RelayService, operation_id: str, record: OperationRecord, age: timedelta
) -> OperationRecord:
    if age <= installing.START_GRACE:
        return record
    return service.finish(
        operation_id,
        OperationState.FAILED,
        Refusal(
            RefusalReason.INSTALL_FAILED,
            "the install was interrupted before its job started; run the job again",
        ),
    )
