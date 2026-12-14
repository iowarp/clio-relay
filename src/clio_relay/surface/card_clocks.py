"""Whose clock each of a job card's times was read on.

The site's clocks and this computer's can be seconds or minutes apart, so a
card never sets two times side by side without saying whose each is: the
scheduler's (``scheduler``), a compute node's (``compute_node``, from the
``clock`` JARVIS writes on each ``components.jsonl`` line) or this computer's
(``here``, relay's own times).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

from clio_relay.jobs import endings
from clio_relay.jobs.records import OperationRecord, OperationState

Clock = tuple[str | None, str | None]
"""A time's clock: its kind (``scheduler``, ``compute_node``, ``here``) and its host."""


def when(value: object) -> datetime | None:
    """Read an ISO time, taking one without a zone as UTC."""
    if not isinstance(value, str) or not value:
        return None
    try:
        found = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return found if found.tzinfo else found.replace(tzinfo=UTC)


def started_on(record: OperationRecord) -> tuple[datetime | None, Clock]:
    """When the job itself started, and the clock that time was read on.

    The scheduler's start for this job, as its adapter reported it (``started_at``
    in the result, set only for the handle's own job id), comes first, on the
    scheduler's clock (``scheduler``); then the first state JARVIS wrote from
    inside the allocation (a component line with hosts), on the clock of the host
    that wrote it (``compute_node``, the line's ``clock``); then the start of
    relay's latest running stretch, after any install job or requeue before it,
    on this computer's (``here``).
    """
    result = record.result or {}
    found = when(result.get("started_at"))
    if found is not None:
        return found, ("scheduler", None)
    lines = cast(list[dict[str, Any]], result.get("components") or [])
    inside = [
        (at, line.get("clock"))
        for line in lines
        if line.get("hosts") and (at := when(line.get("at")))
    ]
    if inside:
        at, host = min(inside, key=lambda item: item[0])
        return at, ("compute_node", host if isinstance(host, str) and host else None)
    running = _running_here(record)
    return running, ("here" if running else None, None)


def _running_here(record: OperationRecord) -> datetime | None:
    """The start of relay's latest running stretch, after any install job or requeue."""
    if record.handle is None:
        return None
    running: datetime | None = None
    for change in record.history:
        if change.state == OperationState.RUNNING:
            running = running or change.at
        elif not change.state.final:
            # Waiting again (an install job before it, a requeue): a later stretch counts.
            running = None
    return running


def ended_on(record: OperationRecord) -> tuple[datetime | None, Clock]:
    """When a final job ended, and the clock that time was read on.

    Prefers the site-recorded ``ended_at`` on the operation result (from the
    scheduler, JARVIS, or supervisor), then the latest terminal ``components.jsonl``
    entry written inside the allocation, and falls back to when relay recorded the
    final state (``here``) only when the site gave no end time.
    """
    if not record.state.final:
        return None, (None, None)
    result = record.result or {}
    found = when(result.get("ended_at"))
    if found is not None:
        return found, ("scheduler", None)
    lines = cast(list[dict[str, Any]], result.get("components") or [])
    terminal = [
        (at, line.get("clock"))
        for line in lines
        if line.get("state") in ("done", "failed", "cancelled", "time_limit")
        and (at := when(line.get("at")))
    ]
    if terminal:
        at, host = max(terminal, key=lambda item: item[0])
        return at, ("compute_node", host if isinstance(host, str) and host else None)
    fallback = _ended_here(record)
    return fallback, ("here" if fallback else None, None)


def _ended_here(record: OperationRecord) -> datetime | None:
    """When relay recorded the final state."""
    return record.history[-1].at if record.history and record.state.final else None


def one_clock(record: OperationRecord) -> tuple[datetime | None, datetime | None, Clock]:
    """When the job started and ended, both read on one clock, and that clock.

    The site's two times when one clock wrote both (:func:`started_on`,
    :func:`ended_on`), else relay's own for both (``here``), so their difference is
    the job's duration.
    """
    began, began_on = started_on(record)
    ended, ended_clock = ended_on(record)
    if began is None or ended is None or began_on == ended_clock:
        return began, ended, began_on if ended is None else ended_clock
    return _running_here(record), _ended_here(record), ("here", None)


def clock_of(site_label: str, clock: Clock) -> dict[str, str] | None:
    """Name a time's clock for the person: whose clock wrote it."""
    kind, host = clock
    if kind is None:
        return None
    if kind == "scheduler":
        label = f"{site_label}'s scheduler clock"
    elif kind == "compute_node":
        label = f"{host}'s clock" if host else "the compute node's clock"
    else:
        label = endings.LOCAL_CLOCK
    return {"clock": kind, "label": label} | ({"host": host} if host else {})


def clocks(site_label: str, times: dict[str, tuple[object, Clock]]) -> dict[str, dict[str, str]]:
    """Name the clock each of the card's times was read on, for the times it has."""
    named = {key: clock_of(site_label, clock) for key, (value, clock) in times.items() if value}
    return {key: found for key, found in named.items() if found}
