"""What relay says of a job, service or site it can't see now: its last known state.

A look that fails leaves the operation as relay last saw it, and the Compute page shows
a site's stored view while its live read is under way. Neither may pass for current.
Every reader (a tool's text, the structured view, a task's status, the job card and the
page) says the state is last known, when relay saw it, and why it can't see it now, in
these words whatever the adapter or transport.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from clio_relay.jobs.records import OBSERVATION_FAILING_SINCE
from clio_relay.jobs.refusals import Refusal

FAILED_AT = "observation_failed_at"
"""Result key: when relay's latest look failed."""
REASON = "observation_failed_reason"
"""Result key: the refusal reason of the latest failed look, ``observation_failed`` if none."""
WHY = "observation_failed_why"
"""Result key: the plain reason relay can't see the job now."""
KEYS = (FAILED_AT, OBSERVATION_FAILING_SINCE, REASON, WHY)
"""The result keys a look that works clears."""

_OLD_PREFIXES = ("relay could not observe the ", "CLIO could not observe the ")
_UNOBSERVED = " could not be observed: "


def failure(error: Exception | str) -> tuple[str, str]:
    """Return a failed look's reason code and plain reason."""
    if isinstance(error, Refusal):
        return error.reason.value, error.message
    if isinstance(error, Exception):
        return "observation_failed", f"{type(error).__name__}: {error}"
    return "observation_failed", error


def when(value: object) -> str:
    """Say an ISO time as UTC to the second, e.g. ``2026-12-08 15:56:32Z``."""
    try:
        moment = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return str(value)
    if moment.tzinfo is not None:
        moment = moment.astimezone(UTC)
    return f"{moment:%Y-%m-%d %H:%M:%S}Z"


def last_known(result: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """Return what relay last saw of an open operation whose latest look failed, or ``None``.

    ``seen_at`` is relay's last look that worked (``None`` if none did); everything the
    record holds about the job is as of then. ``unseen_since`` is the first failed look
    in a row and ``checked_at`` the latest; ``why`` says why relay can't see it now.
    """
    found = result or {}
    failed_at = str(found.get(FAILED_AT) or "")
    seen_at = str(found.get("observed_at") or "")
    if not failed_at or failed_at <= seen_at:
        return None
    why = found.get(WHY)
    if not isinstance(why, str) or not why:
        # A record a relay before this one wrote kept only the message.
        said = found.get("message")
        why = said if isinstance(said, str) else ""
        if why.startswith(_OLD_PREFIXES):
            why = why.split(": ", 1)[-1]
        elif _UNOBSERVED in why:
            why = why.split(_UNOBSERVED, 1)[-1]
    return {
        "current": False,
        "seen_at": seen_at or None,
        "unseen_since": found.get(OBSERVATION_FAILING_SINCE) or failed_at,
        "checked_at": failed_at,
        "reason": found.get(REASON) or "observation_failed",
        "why": why or None,
    }


def as_of(block: Mapping[str, Any], recorded_at: object = None) -> str:
    """Say when the last known state is from: ``relay last saw it at T``."""
    if block.get("seen_at"):
        return f"last seen at {when(block['seen_at'])}"
    if recorded_at:
        return f"recorded at {when(recorded_at)} and not seen since"
    return "not seen yet"


def cannot_see(block: Mapping[str, Any]) -> str:
    """Say why relay can't see it now and since when."""
    why = f": {block['why']}" if block.get("why") else ""
    return f"it can't be reached now (since {when(block['unseen_since'])}){why}"


def lead(state: str, block: Mapping[str, Any], recorded_at: object = None) -> str:
    """The sentence a tool's text leads with for a last known state."""
    return (
        f"was {state} when {as_of(block, recorded_at)}. It may not be {state} now: "
        f"{cannot_see(block)}. Its state, progress and endpoint here are last known, "
        "not current; describe(job=...) looks again."
    )


def status_line(state: str, block: Mapping[str, Any], recorded_at: object = None) -> str:
    """The short line a task's status says for a last known state."""
    return f"last known: {state}, as {as_of(block, recorded_at)}; {cannot_see(block)}"
