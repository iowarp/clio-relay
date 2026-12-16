"""The login allowance: every exec that may change something runs under it."""

from __future__ import annotations

import pytest

from clio_relay.guard import allowance
from clio_relay.guard.config import SiteGuard
from clio_relay.login_load import LoginLimits

LIMITS = LoginLimits(memory_mb=4096, cpu_s=600)


def test_the_default_allowance_has_no_wall_clock_limit() -> None:
    shown = allowance.shown(SiteGuard().exec_limits)
    assert shown["memory_mb"] == 4096 and shown["cpu_seconds"] == 600
    assert shown["wall_clock"] == "no limit"


@pytest.mark.parametrize(
    ("exit_code", "stderr", "word"),
    [
        (137, "", "killed"),
        (152, "", "processor seconds"),
        (1, "numpy.core._exceptions._ArrayMemoryError: MemoryError", "ran out of memory"),
        (134, "terminate called after throwing std::bad_alloc", "ran out of memory"),
    ],
)
def test_an_end_that_looks_like_the_allowance_is_reported_with_the_package_route(
    exit_code: int, stderr: str, word: str
) -> None:
    said = allowance.over(exit_code, stderr, LIMITS)
    assert said is not None
    assert word in said["observed"]
    assert said["next_step"] == "package"
    assert "packages(op='new'" in said["how"]


@pytest.mark.parametrize(
    ("exit_code", "stderr"),
    [(0, ""), (0, "MemoryError mentioned in a log"), (2, "no such file"), (None, "")],
)
def test_an_ordinary_end_says_nothing(exit_code: int | None, stderr: str) -> None:
    assert allowance.over(exit_code, stderr, LIMITS) is None


def test_the_text_result_says_so_only_when_the_command_ended_past_the_allowance() -> None:
    result: dict[str, object] = {"exit_code": 137, "stderr": "Killed"}
    allowance.annotate(result, LIMITS)
    line = allowance.said(result)
    assert line.startswith("\n[login allowance: 4096 MB, 600 processor seconds] it was killed")
    assert "packages(op='new'" in line

    fine: dict[str, object] = {"exit_code": 0, "stderr": ""}
    allowance.annotate(fine, LIMITS)
    assert allowance.said(fine) == "" and fine["login_allowance"]["memory_mb"] == 4096  # type: ignore[index]
