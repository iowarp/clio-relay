"""J5: a person's own JARVIS package, installed on a Slurm site, then run.

On the fixture Slurm site (``scripts/ares/fixtures.sh up``) the person adds an
ssh site and asks relay to install a package. The site has no JARVIS, so relay
asks to set up its pinned jarvis-cd there; the person says yes. They copy their
repository (``tests/fixtures/jarvis/clio_fx``, its package ``fx_marker`` and the
wheel it installs) onto the site with ``files`` and register it with
``packages``. Installing it again, JARVIS finds two install methods that fit and
asks which one to use; relay shows that question as a page, and the person picks
pip there. Relay then shows the install plan and asks to run the install job;
the person says yes, the job installs the wheel into a JARVIS venv on a compute
node, and the operation records what is installed. A run of the package uses
that venv and writes its output, which the person reads back; the run's list
and map parameters (per-rank grids and a decomposition) reach the package whole.

The package needs no compiler and downloads nothing: pip installs the local
wheel with no index. The site needs github.com once, for relay's setup of
jarvis-cd. The journey fails when the fixture sites are missing.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import html
import json
import re
import time
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import pytest

from tests.e2e._helpers_link import site_shell
from tests.e2e._helpers_local_ssh import (
    FINAL,
    Called,
    Seen,
    answer,
    open_page,
    post_page,
    run_dir,
    ssh_config,
    tool,
    until_final,
)
from tests.e2e.conftest import RelayHome, fixtures_env, relay_session

SITE = "slurm"
PROFILE = "fx-slurm"
PACKAGE = "clio_fx.fx_marker"
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "jarvis"
WHEEL_NAME = "clio_fx_marker-0.1.0-py3-none-any.whl"
SCHEMA = "clio-fx-marker.v1"
# The pip venv JARVIS makes for the package's env (its install_methods name clio_fx).
VENV_PART = "/install-envs/pip/clio_fx"
# Where JARVIS looks for the Miniforge it installs, under relay's site home.
CONDA_PART = "jarvis-cd/site/miniforge3/bin/conda"
_OPTION = re.compile(r"name='value' value='([^']*)'")
_WAIT_S = 20


def _fixtures() -> dict[str, str]:
    fx = fixtures_env()
    if SITE not in fx.get("FX_SITES", "").split():
        pytest.fail(f"the fixture site {SITE} is not up: FX_SITES is {fx.get('FX_SITES')!r}")
    return fx


def _home(tmp_path: Path) -> RelayHome:
    home = RelayHome(tmp_path / "relay", extra_env={"CLIO_RELAY_KEYRING": "memory"})
    home.config_dir.mkdir(parents=True)
    home.state_dir.mkdir(parents=True)
    return home


def _record_line(name: str, data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
    return f"{name},sha256={digest},{len(data)}"


def build_wheel(into: Path) -> Path:
    """Build the clio-fx-marker wheel from the fixture's source, with zipfile alone."""
    dist = "clio_fx_marker-0.1.0.dist-info"
    module = (FIXTURE / "wheel" / "clio_fx_marker" / "__init__.py").read_bytes()
    members: list[tuple[str, bytes]] = [
        ("clio_fx_marker/__init__.py", module),
        (f"{dist}/METADATA", b"Metadata-Version: 2.1\nName: clio-fx-marker\nVersion: 0.1.0\n"),
        (
            f"{dist}/WHEEL",
            b"Wheel-Version: 1.0\nGenerator: clio-relay-tests\n"
            b"Root-Is-Purelib: true\nTag: py3-none-any\n",
        ),
        (
            f"{dist}/entry_points.txt",
            b"[console_scripts]\nclio-fx-marker = clio_fx_marker:main\n",
        ),
    ]
    record = "\n".join([*(_record_line(n, d) for n, d in members), f"{dist}/RECORD,,", ""])
    members.append((f"{dist}/RECORD", record.encode()))
    wheel = into / WHEEL_NAME
    with zipfile.ZipFile(wheel, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data in members:
            # A fixed time keeps the wheel, and so the package's digest, the same each run.
            archive.writestr(zipfile.ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0)), data)
    return wheel


def _repository_files() -> list[tuple[Path, str]]:
    """Return each file of the fixture repository and its path relative to the repository."""
    root = FIXTURE / "clio_fx"
    return [
        (path, path.relative_to(root).as_posix())
        for path in sorted(root.rglob("*"))
        if path.is_file() and "__pycache__" not in path.parts
    ]


@dataclass
class Asked:
    """One ask the person answered: its kind, what it said, and what they could pick."""

    kind: str
    message: str
    options: list[str]
    result: dict[str, Any] = field(default_factory=dict[str, Any])


def _asks(called: Called) -> tuple[str, list[dict[str, Any]]]:
    refusal = called.refusal
    assert refusal is not None and refusal["reason"] == "needs_approval", called
    data = cast(dict[str, Any], refusal["data"])
    asks = cast(list[dict[str, Any]], data["asks"])
    assert asks, refusal
    return str(data["operation_id"]), asks


def _queue() -> str:
    """Return every job the fixture Slurm site holds, to say what kept one waiting."""
    fx = fixtures_env()
    script = (
        "scontrol show job -o; squeue -h -o '%i %j %Z' | while read -r i n d; do "
        'echo "--- job $i $n in $d"; cat "$d/states" 2>/dev/null; tail -n 20 "$d/submit.sh" '
        "2>/dev/null; done"
    )
    return site_shell(fx, PROFILE, script, check=False)


async def settle(
    client: Any,
    verb: str,
    arguments: dict[str, Any],
    seen: Seen,
    asked: list[Asked],
    *,
    limit_s: float = 900,
) -> dict[str, Any]:
    """Call ``verb`` and see it through as a person does: answer each page, then resume.

    A choose ask is answered with pip; an approval is said yes to, after reading
    the operation as ``describe`` shows it then. Returns the operation's final view.
    """
    deadline = time.monotonic() + limit_s
    called = await tool(client, verb, arguments, seen)
    while True:
        assert called.declined is None, called
        if called.refusal is not None:
            operation_id, asks = _asks(called)
            for ask in asks:
                url = str(ask["page"])
                assert url.startswith("http"), ask
                kind = str(ask["kind"])
                if kind == "choose":
                    page = open_page(url, seen)
                    options = [html.unescape(value) for value in _OPTION.findall(page)]
                    asked.append(Asked(kind, str(ask["message"]), options))
                    assert "pip" in options, (ask, options)
                    status, body = post_page(url, "accept", seen, value="pip")
                    assert status == 200, body
                else:
                    assert kind == "approve", ask
                    now = await tool(client, "describe", {"job": operation_id}, seen)
                    result = now.data.get("result")
                    asked.append(
                        Asked(
                            kind,
                            str(ask["message"]),
                            [],
                            cast(dict[str, Any], result) if isinstance(result, dict) else {},
                        )
                    )
                    answer(url, "accept", seen)
        else:
            view = called.data
            assert "operation_id" in view, view
            operation_id = str(view["operation_id"])
            if view["state"] in FINAL:
                return view
        if time.monotonic() >= deadline:
            pytest.fail(f"{verb} {operation_id} did not end: {called}\nthe queue:\n{_queue()}")
        called = await tool(client, verb, {"resume": operation_id, "wait_s": _WAIT_S}, seen)


async def _upload(client: Any, local: Path, remote: str, seen: Seen) -> None:
    sent = await tool(
        client,
        "files",
        {"site": SITE, "op": "upload", "local_path": str(local), "path": remote},
        seen,
    )
    assert sent.refusal is None, sent
    assert sent.data["size"] == local.stat().st_size, sent


async def _site_home(client: Any, remote_dir: str, seen: Seen) -> str:
    shown = await tool(client, "exec_read", {"site": SITE, "command": ["pwd"]}, seen)
    assert shown.data.get("exit_code") == 0, shown
    home = str(shown.data["stdout"]).strip()
    assert home.startswith("/"), shown
    return f"{home}/{remote_dir}"


def _plan_of(result: dict[str, Any]) -> dict[str, Any] | None:
    found = result.get("plan")
    if not isinstance(found, dict):
        install = result.get("install")
        found = cast(dict[str, Any], install).get("plan") if isinstance(install, dict) else None
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


@pytest.mark.asyncio
@pytest.mark.timeout(1800)
async def test_person_installs_and_runs_their_jarvis_package(tmp_path: Path) -> None:
    """Set up JARVIS, add a repository, answer JARVIS's question, install, run, read."""
    fx = _fixtures()
    home = _home(tmp_path)
    remote_dir = run_dir()
    home.add_site(SITE, "ssh", ssh_config(fx, PROFILE, remote_dir, scheduler="slurm"))
    wheel = build_wheel(tmp_path)
    stand_in = tmp_path / "conda"
    stand_in.write_bytes(b"#!/bin/sh\nexit 1\n")
    seen = Seen()

    async with relay_session(home) as client:
        where = await _site_home(client, remote_dir, seen)
        # Outputs belong outside relay's own directory on the site.
        site_home = where.removesuffix(remote_dir).rstrip("/")
        outputs = f"{site_home}/clio-relay-e2e-out/{where.rsplit('/', 1)[-1]}"
        output = f"{outputs}/marker.json"
        package = {"name": PACKAGE, "parameters": {"output": output}}
        try:
            # The site has no JARVIS: relay asks to set up its own, and the person says yes.
            setup: list[Asked] = []
            set_up = await settle(
                client, "install", {"site": SITE, "package": package}, seen, setup
            )
            assert [item.kind for item in setup] == ["approve"], setup
            assert "Set up JARVIS" in setup[0].message, setup
            assert set_up["state"] == "completed", set_up
            assert "JARVIS is set up on" in str(set_up["result"]["message"]), set_up

            # The person copies their repository and its wheel over, and registers it.
            repo = f"{where}/clio_fx"
            for local, relative in _repository_files():
                await _upload(client, local, f"{repo}/{relative}", seen)
            await _upload(client, wheel, f"{repo}/clio_fx/fx_marker/wheels/{WHEEL_NAME}", seen)
            # A conda where JARVIS looks for its Miniforge: JARVIS only sees that it is
            # executable, so pip and conda both fit and JARVIS asks. It never runs.
            conda = f"{where}/{CONDA_PART}"
            await _upload(client, stand_in, conda, seen)
            made = await tool(
                client, "exec", {"site": SITE, "command": ["chmod", "0755", conda]}, seen
            )
            assert made.data.get("exit_code") == 0, made
            added = await tool(client, "packages", {"op": "add", "site": SITE, "path": repo}, seen)
            assert added.refusal is None, added
            listed = cast(list[dict[str, Any]], added.data["packages"])
            assert PACKAGE in [str(item.get("name")) for item in listed], added

            # JARVIS asks how to install it; the person picks pip, then approves the job.
            asked: list[Asked] = []
            installed = await settle(
                client, "install", {"site": SITE, "package": package}, seen, asked
            )
            chosen = [item for item in asked if item.kind == "choose"]
            assert chosen, asked
            assert {"pip", "conda"} <= set(chosen[0].options), chosen
            approvals = [item for item in asked if item.kind == "approve"]
            assert approvals, asked
            assert asked.index(chosen[0]) < asked.index(approvals[-1]), asked
            planned = [_plan_of(item.result) for item in approvals]
            assert any(plan is not None for plan in planned), approvals
            install_state = cast(dict[str, Any], approvals[-1].result.get("install") or {})
            assert install_state.get("missing_keys"), approvals[-1]
            assert installed["state"] == "completed", installed
            result = cast(dict[str, Any], installed["result"])
            assert result.get("installed"), result
            assert "is installed on" in str(result.get("message")), result

            # A run of the package uses what the install put in place, with a list and a
            # map parameter as JARVIS's menu types them.
            grids = [[64, 64], [128, 32]]
            decomposition = {"x": 2, "y": 1, "periodic": [True, False]}
            run_package = {
                **package,
                "parameters": {"output": output, "grids": grids, "decomposition": decomposition},
            }
            ran: list[Asked] = []
            spec = {"package": run_package, "attributes": {"duration": 600}}
            settled = await settle(client, "run", {"site": SITE, "spec": spec}, seen, ran)
            view = await until_final(client, str(settled["operation_id"]), seen)
            assert view["state"] == "completed", view
            assert view["exit_code"] == 0, view
            read = await tool(client, "files", {"site": SITE, "op": "read", "path": output}, seen)
            assert read.refusal is None, read
            marker = cast(dict[str, Any], json.loads(str(read.data["text"])))
            assert marker["schema"] == SCHEMA, marker
            assert VENV_PART in str(marker["prefix"]), marker
            assert marker["grids"] == grids, marker
            assert marker["decomposition"] == decomposition, marker
        finally:
            # Best effort: a failed clean-up must not hide why the journey failed.
            for path in (where, outputs):
                with contextlib.suppress(Exception):
                    await tool(
                        client,
                        "files",
                        {"site": SITE, "op": "delete", "path": path, "recursive": True},
                        seen,
                    )
