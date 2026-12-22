"""What one ``exec`` command may use on a site's login side, and how its end is read.

``exec`` is for looking and preparing: listing, probing what is installed, making an
environment, converting input data. Every such command runs through
:func:`clio_relay.login_load.light_argv` with the site's ``exec_limits``
(:class:`clio_relay.guard.config.SiteGuard`): low CPU and I/O priority, a memory cap
and a cap on processor seconds. There is no wall-clock limit.

A command that ends the way a process ends when it meets one of those caps is reported
as such (:func:`over`), with the package route: work that needs more than the login
side allows is a job, and a job is a package run.
"""

from __future__ import annotations

from typing import Any, cast

from clio_relay.guard.config import SiteGuard
from clio_relay.guard.submission import PACKAGE_ROUTE
from clio_relay.jobs.refusals import Refusal
from clio_relay.login_load import LoginLimits
from clio_relay.sites.models import SiteEntry

SIGKILL_EXIT = 137
"""128 + SIGKILL: the kernel ended the process, as it does past a memory cap."""
SIGXCPU_EXIT = 152
"""128 + SIGXCPU: the process used its processor seconds."""
MEMORY_WORDS = ("MemoryError", "Cannot allocate memory", "std::bad_alloc", "Out of memory")


def shown(limits: LoginLimits) -> dict[str, Any]:
    """The allowance as an exec result states it."""
    return {
        "memory_mb": limits.memory_mb,
        "cpu_seconds": limits.cpu_s,
        "wall_clock": "no limit",
        "for": "looking and preparing on the login side; results are package runs",
    }


def over(exit_code: int | None, stderr: str, limits: LoginLimits) -> dict[str, Any] | None:
    """What an exec result says when the command ended as one past its allowance does.

    It reads the exit code and the error text only; a command can end this way for
    another reason, so this is worded as what was observed, with what to do if the
    work is larger than the login side allows.
    """
    if exit_code == SIGXCPU_EXIT:
        observed = f"it was stopped after about {limits.cpu_s} processor seconds (SIGXCPU)"
    elif exit_code == SIGKILL_EXIT:
        observed = (
            f"it was killed (SIGKILL), which is how a process past {limits.memory_mb} MB ends"
        )
    elif exit_code not in (0, None) and any(word in stderr for word in MEMORY_WORDS):
        observed = f"it ran out of memory under the {limits.memory_mb} MB allowance"
    else:
        return None
    return {
        "observed": observed,
        "meaning": (
            "exec ran this under the login-side allowance, which is sized for looking and "
            "preparing. Work that needs more is a job on a compute node."
        ),
        "next_step": "package",
        "how": PACKAGE_ROUTE,
    }


def limits_for(guard: object, site: SiteEntry) -> LoginLimits:
    """The site's login allowance for exec; the default when it has no guard settings."""
    settings = getattr(guard, "settings", None)
    if callable(settings):
        try:
            found = settings(site)
        except Refusal:
            found = None  # no guard.yaml entry that reads: the default allowance applies
        if isinstance(found, SiteGuard):
            return found.exec_limits
    return SiteGuard().exec_limits


def annotate(shown_result: dict[str, Any], limits: LoginLimits) -> None:
    """Add the allowance, and an end that looks like one past it, to an exec result."""
    shown_result["login_allowance"] = shown(limits)
    exceeded = over(shown_result.get("exit_code"), str(shown_result.get("stderr") or ""), limits)
    if exceeded:
        shown_result["over_allowance"] = exceeded


def said(shown_result: dict[str, Any]) -> str:
    """The line an exec's text result ends with when the command ended past its allowance."""
    exceeded = shown_result.get("over_allowance")
    if not isinstance(exceeded, dict):
        return ""
    allowance = shown_result.get("login_allowance")
    limits = cast("dict[str, Any]", allowance) if isinstance(allowance, dict) else {}
    return (
        f"\n[login allowance: {limits.get('memory_mb')} MB, {limits.get('cpu_seconds')} "
        f"processor seconds] {exceeded['observed']}. {exceeded['meaning']} {exceeded['how']}"
    )
