"""JARVIS stop-sequence budgets and phase tracking for relay's cancel escalation.

When relay stops a JARVIS job, JARVIS runs a recorded sequence on the compute
node: ``received`` (saw ``stop-request``, running ``ppl stop`` up to
``stop_timeout``), ``stop_ended`` (``ppl stop`` returned; waiting ``stop_wait``
for the child to exit on its own when exit 0, then ``SIGTERM`` for
``stop_grace`` and ``SIGKILL`` for ``stop_grace``), ``stopping`` (waiting on a
package's declared ``stop_window``), and ``stopped`` (``child_ended`` recorded,
finalizing the execution).

Relay escalates to a hard scheduler cancel only when the current recorded phase
has overrun its declared budget, or when JARVIS never records seeing the
request within a bounded fallback derived from the budget relay passed. All
elapsed phase checks use relay's own monotonic clock; spans between two job
timestamps (such as ``stop_window``) use the job's own clock alone.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, cast

from clio_relay.jobs.endings import stop_window, stopping_line, window_span
from clio_relay.jobs.handles import JobStatus

#: Default JARVIS stop-sequence budgets (seconds), matching ``jarvis_cd.submit.entry``.
DEFAULT_STOP_TIMEOUT_S = 60.0
DEFAULT_STOP_WAIT_S = 120.0
DEFAULT_STOP_GRACE_S = 20.0

StopPhase = Literal["unseen", "received", "stop_ended", "stopping", "stopped"]

_PHASE_RANK: dict[StopPhase, int] = {
    "unseen": 0,
    "received": 1,
    "stop_ended": 2,
    "stopping": 3,
    "stopped": 4,
}
_CHILD_ENDED_WORDS = {
    "on_its_own": "application ended on its own",
    "after_term": "application ended after TERM",
    "after_kill": "application was killed",
}


@dataclass(frozen=True)
class StopBudget:
    """The stop-sequence budget relay gave JARVIS, in seconds."""

    stop_timeout: float = DEFAULT_STOP_TIMEOUT_S
    stop_wait: float = DEFAULT_STOP_WAIT_S
    stop_grace: float = DEFAULT_STOP_GRACE_S

    @property
    def unseen_fallback_s(self) -> float:
        """Bounded fallback when JARVIS never records seeing the stop request."""
        return self.stop_timeout + self.stop_grace

    @property
    def signal_s(self) -> float:
        """Time JARVIS spends signalling a child: TERM grace plus KILL grace."""
        return 2.0 * self.stop_grace

    def to_dict(self) -> dict[str, int]:
        return {
            "stop_timeout": int(self.stop_timeout),
            "stop_wait": int(self.stop_wait),
            "stop_grace": int(self.stop_grace),
        }


DEFAULT_STOP_BUDGET = StopBudget()


def stop_budget_from(
    handle_data: Mapping[str, Any] | None = None,
    termination: Mapping[str, Any] | None = None,
) -> StopBudget:
    """Read a job's stop budget from its handle data and JARVIS's termination record."""
    saved = _dict(_dict(handle_data).get("stop_budget"))
    term = _dict(termination)
    timeout = _nonneg(
        term.get("stop_timeout"),
        _nonneg(saved.get("stop_timeout"), DEFAULT_STOP_TIMEOUT_S),
    )
    wait = _nonneg(
        term.get("stop_wait"),
        _nonneg(saved.get("stop_wait"), DEFAULT_STOP_WAIT_S),
    )
    grace = _nonneg(saved.get("stop_grace"), DEFAULT_STOP_GRACE_S)
    return StopBudget(stop_timeout=timeout, stop_wait=wait, stop_grace=grace)


def stop_phase(control: Mapping[str, Any] | None) -> StopPhase:
    """The latest stop-sequence phase JARVIS recorded in ``control.termination``."""
    termination = _dict(_dict(control).get("termination"))
    if termination.get("stopped_at") or termination.get("child_ended"):
        return "stopped"
    if stop_window(control) is not None:
        return "stopping"
    if termination.get("stop_ended_at") or termination.get("stop_return_code") is not None:
        return "stop_ended"
    if termination.get("received_at") or termination.get("reason"):
        return "received"
    return "unseen"


def remaining_window_span(
    window: Mapping[str, Any], termination: Mapping[str, Any]
) -> float | None:
    """Seconds remaining in ``window`` on the job's own clock from ``stop_ended_at``.

    Falls back to :func:`window_span` (from ``received_at``, or the longest
    declared package window) when ``stop_ended_at`` is absent. Never compares
    the job's clock with relay's.
    """
    until = window.get("until_epoch")
    ended = _epoch(termination.get("stop_ended_at"))
    if isinstance(until, int | float) and not isinstance(until, bool) and ended is not None:
        return max(0.0, float(until) - ended)
    return window_span(window, termination)


def stop_phase_line(control: Mapping[str, Any] | None) -> str:
    """Describe an in-progress JARVIS stop in JARVIS's own words for the current phase."""
    phase = stop_phase(control)
    if phase == "stopping" and (window := stop_window(control)) is not None:
        return stopping_line(window, control)
    termination = _dict(_dict(control).get("termination"))
    if phase == "stopped":
        ended = _CHILD_ENDED_WORDS.get(str(termination.get("child_ended") or ""))
        detail = f" ({ended})" if ended else ""
        return (
            f"stopping: JARVIS finished stopping the pipeline{detail}; waiting for the job to exit"
        )
    if phase == "stop_ended":
        rc = _code(termination.get("stop_return_code"))
        if termination.get("stop_timed_out"):
            limit = termination.get("stop_timeout")
            after = (
                f" after {_seconds(limit)} s"
                if isinstance(limit, int | float) and not isinstance(limit, bool)
                else ""
            )
            return (
                f"stopping: JARVIS's ppl stop timed out{after} "
                f"(exit {rc if rc is not None else 124}); JARVIS is ending the application"
            )
        if rc not in (None, 0):
            return (
                f"stopping: JARVIS's ppl stop exited with status {rc}; "
                "JARVIS is ending the application"
            )
        return "stopping: JARVIS finished ppl stop (exit 0); waiting for the application to exit"
    if phase == "received":
        if termination.get("reason") == "stop_request":
            return "stopping: JARVIS received the stop request and is running ppl stop"
        return "stopping: JARVIS received a termination signal and is ending the pipeline"
    return "stopping: stop request written; waiting for JARVIS to see it"


class StopTracker:
    """Track JARVIS's recorded stop phases on relay's monotonic clock.

    Each forward phase transition resets the phase timer so relay never cuts
    short a stop sequence that is still advancing within its declared budget.
    Stale reads that report an earlier phase never regress the tracker, nor
    the record its phase budget is read from.
    """

    def __init__(self, budget: StopBudget, *, started_at: float | None = None) -> None:
        self.budget = budget
        self.phase: StopPhase = "unseen"
        self.phase_since: float = time.monotonic() if started_at is None else started_at
        self.control: dict[str, Any] = {}

    def observe(self, status: JobStatus, now: float | None = None) -> StopPhase:
        """Advance to any newer recorded phase and return the tracked phase."""
        clock = time.monotonic() if now is None else now
        seen = stop_phase(status.control)
        if _PHASE_RANK[seen] > _PHASE_RANK[self.phase]:
            self.phase = seen
            self.phase_since = clock
        if _PHASE_RANK[seen] >= _PHASE_RANK[self.phase]:
            self.control = _dict(status.control)
        return self.phase

    def effective_budget(self, control: Mapping[str, Any] | None) -> StopBudget:
        """Merge the job's submitted budget with any limits JARVIS recorded."""
        termination = _dict(_dict(control).get("termination"))
        return StopBudget(
            stop_timeout=_nonneg(termination.get("stop_timeout"), self.budget.stop_timeout),
            stop_wait=_nonneg(termination.get("stop_wait"), self.budget.stop_wait),
            stop_grace=self.budget.stop_grace,
        )

    def phase_budget_s(self, control: Mapping[str, Any] | None) -> float:
        """Maximum seconds allowed in ``self.phase`` before relay escalates."""
        b = self.effective_budget(control)
        termination = _dict(_dict(control).get("termination"))
        if self.phase == "unseen":
            return b.unseen_fallback_s
        if self.phase == "received":
            if termination.get("reason") == "stop_request":
                return b.stop_timeout + b.stop_grace
            return b.signal_s + b.stop_grace
        if self.phase == "stop_ended":
            rc = _code(termination.get("stop_return_code"))
            if rc in (None, 0) and not termination.get("stop_timed_out"):
                return b.stop_wait + b.signal_s + b.stop_grace
            return b.signal_s + b.stop_grace
        if self.phase == "stopping":
            window = stop_window(control)
            span = remaining_window_span(window, termination) if window is not None else None
            return max(b.stop_wait, span or 0.0) + b.signal_s + b.stop_grace
        return b.stop_grace

    def window_grace_s(self, control: Mapping[str, Any] | None) -> float:
        """Grace beyond a package's ``stop_window`` before ``ending_window`` expires."""
        b = self.effective_budget(control)
        termination = _dict(_dict(control).get("termination"))
        lag = termination.get("seen_lag_s")
        seen_lag = (
            max(0.0, float(lag))
            if isinstance(lag, int | float) and not isinstance(lag, bool)
            else 0.0
        )
        return seen_lag + b.signal_s + b.stop_grace

    def overrun(self, status: JobStatus, now: float | None = None) -> bool:
        """Whether the stop has failed or overrun the current phase's declared budget."""
        clock = time.monotonic() if now is None else now
        control = _dict(status.control)
        if _dict(control.get("stop_request")).get("status") == "failed":
            return True
        self.observe(status, clock)
        return (clock - self.phase_since) >= self.phase_budget_s(self.control)


def _nonneg(value: object, default: float) -> float:
    if isinstance(value, int | float) and not isinstance(value, bool) and value >= 0:
        return float(value)
    return default


def _code(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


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


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}
