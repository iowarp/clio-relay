"""The package a journey runs: work on a site is a JARVIS package run, so journeys add one.

Relay runs a JARVIS package on a site, never a bare command. A journey does what a
person does the first time: it asks relay to set up JARVIS on the site and says yes,
copies a small JARVIS repository there with ``files`` (``tests/fixtures/jarvis/relay_e2e``)
and adds it with ``packages(op="add")``. Its packages have nothing to install, so they
run on any site, scheduler or not. Each parameter of :data:`STEP` says what one run
does: copy a file in upper case, leave its process id in a file, print a line, or wait.
:data:`WEB` is a service: a page that answers a token, on the port relay forwards.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from tests.e2e._helpers_local_ssh import FINAL, Called, Seen, answer, tool

STEP = "relay_e2e.step"
"""The package a journey runs, as ``<repo>.<package>``."""
WEB = "relay_e2e.web"
"""The package a journey serves: a page that answers its ``token`` on the port ``web``."""

REPOSITORY = Path(__file__).resolve().parents[1] / "fixtures" / "jarvis" / "relay_e2e"
"""The JARVIS repository :data:`STEP` is in, as a person keeps it on their machine."""
PARAMETERS: dict[str, Any] = {
    "say": "none",
    "source": "none",
    "target": "none",
    "marker": "none",
    "sleep_s": 0,
}
"""Each parameter with its default, which sets its type."""


def step_spec(duration: int = 600, **parameters: Any) -> dict[str, Any]:
    """A run of :data:`STEP` with ``parameters``, as CLIO sends it."""
    unknown = set(parameters) - set(PARAMETERS)
    assert not unknown, f"the step has no parameter {sorted(unknown)}"
    return {
        "package": {"name": STEP, "parameters": dict(parameters)},
        "attributes": {"duration": duration},
    }


def web_spec(token: str, duration: int = 1800) -> dict[str, Any]:
    """A service of :data:`WEB` answering ``token`` on the port relay names ``web``."""
    return {
        "job": {
            "package": {"name": WEB, "parameters": {"token": token}},
            "attributes": {"duration": duration},
        },
        "ports": [{"name": "web", "protocol": "tcp"}],
    }


def _asks(called: Called) -> tuple[str | None, list[dict[str, Any]]]:
    refusal = called.refusal
    if refusal is None or refusal["reason"] not in ("needs_approval", "needs_sign_in"):
        return None, []
    data = cast(dict[str, Any], refusal.get("data") or {})
    asks = [cast(dict[str, Any], ask) for ask in cast(list[Any], data.get("asks") or [])]
    found = data.get("operation_id")
    return (str(found) if found else None), asks


async def settle(
    client: Any,
    verb: str,
    arguments: Mapping[str, Any],
    seen: Seen,
    *,
    approved: list[str] | None = None,
    limit_s: float = 900,
) -> Called:
    """Call ``verb`` and say yes on each approval page relay names, resuming until it stops.

    Each approval's message is kept in ``approved``. Returns the first call that no
    longer asks: the started operation, or a refusal of another kind.
    """
    deadline = time.monotonic() + limit_s
    called = await tool(client, verb, arguments, seen)
    while True:
        operation_id, asks = _asks(called)
        if operation_id is None or not asks:
            return called
        for ask in asks:
            assert ask.get("kind") == "approve", f"only approvals are said yes to here: {ask}"
            if approved is not None:
                approved.append(str(ask.get("message")))
            await asyncio.to_thread(answer, str(ask["page"]), "accept", seen)
        assert time.monotonic() < deadline, f"{verb} {operation_id} still asks: {called}"
        called = await tool(client, verb, {"resume": operation_id, "wait_s": 20}, seen)


async def run_step(client: Any, site: str, spec: Mapping[str, Any], seen: Seen) -> str:
    """Start ``spec`` as a run, saying yes to anything relay asks first; its operation id."""
    started = await settle(client, "run", {"site": site, "spec": dict(spec), "wait_s": 1}, seen)
    assert started.refusal is None, started
    return str(started.data["operation_id"])


async def set_up_jarvis(client: Any, site: str, seen: Seen, *, resume: str | None = None) -> None:
    """Have relay set up its JARVIS on ``site``: the person says yes to the one ask.

    ``resume`` is an install already asked for, one that waited on the person's sign-in.
    """
    approved: list[str] = []
    arguments: dict[str, Any] = (
        {"resume": resume, "wait_s": 20} if resume else {"site": site, "package": {"name": STEP}}
    )
    called = await settle(client, "install", arguments, seen, approved=approved)
    assert called.refusal is None, called
    operation_id = str(called.data["operation_id"])
    deadline = time.monotonic() + 900
    view = called.data
    while view.get("state") not in FINAL:
        assert time.monotonic() < deadline, view
        await asyncio.sleep(2)
        view = (await tool(client, "describe", {"job": operation_id}, seen)).data
    assert view["state"] == "completed", view
    assert any("Set up JARVIS" in message for message in approved), approved
    assert "JARVIS is set up on" in str(view["result"]["message"]), view


async def add_step(client: Any, site: str, seen: Seen, *, remote_dir: str) -> None:
    """Copy :data:`REPOSITORY` to ``remote_dir`` on ``site`` and add it to the site's JARVIS.

    ``remote_dir`` is an absolute directory on the site.
    """
    repo = f"{remote_dir.rstrip('/')}/relay_e2e"
    for path in sorted(REPOSITORY.rglob("*")):
        if not path.is_file() or "__pycache__" in path.parts:
            continue
        remote = f"{repo}/{path.relative_to(REPOSITORY).as_posix()}"
        sent = await tool(
            client,
            "files",
            {"site": site, "op": "upload", "local_path": str(path), "path": remote},
            seen,
        )
        assert sent.refusal is None, sent
    added = await tool(client, "packages", {"op": "add", "site": site, "path": repo}, seen)
    assert added.refusal is None, added
    listed = cast(list[dict[str, Any]], added.data["packages"])
    assert {STEP, WEB} <= {str(item.get("name")) for item in listed}, added


async def make_step(client: Any, site: str, seen: Seen, *, remote_dir: str) -> None:
    """Set up JARVIS on ``site`` and add :data:`REPOSITORY`: :data:`STEP` and :data:`WEB`.

    ``remote_dir`` is an absolute directory on the site the repository is copied to.
    """
    await set_up_jarvis(client, site, seen)
    await add_step(client, site, seen, remote_dir=remote_dir)
