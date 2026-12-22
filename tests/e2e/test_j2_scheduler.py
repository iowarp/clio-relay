"""J2: a person's jobs on the fixture sites, through the installed ``clio-relay serve``.

Each fixture site (``scripts/ares/fixtures.sh up``) is a real sshd, with no
scheduler, with Slurm, or with PBS. On each, the person adds the ssh site,
puts a file in, runs a job that reads it and writes another, watches it to its
end, takes the file back, runs a read and a command, sees ``site_clean`` leave
a live job alone, and cancels it. On Slurm, relay is also stopped mid-job and a
new relay picks the job up and reads how it ended.

The journeys assert what the person sees: the card's phase and outcome, the
scheduler's own word for the job, and the bytes that came back. They fail when
the fixture sites are missing.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from pathlib import Path
from typing import Any

import pytest

from tests.e2e._helpers_local_ssh import (
    FINAL,
    Seen,
    card,
    run_dir,
    ssh_config,
    stdout_text,
    tool,
    until_final,
    until_state,
)
from tests.e2e._helpers_package import make_step, run_step, step_spec
from tests.e2e.conftest import RelayHome, fixtures_env, relay_session

SITES = [
    pytest.param("fx-ssh", "ssh", "none", id="ssh"),
    pytest.param("fx-slurm", "slurm", "slurm", id="slurm"),
    pytest.param("fx-pbs", "pbs", "pbs", id="pbs"),
]


def _fixtures(name: str) -> dict[str, str]:
    fx = fixtures_env()
    if name not in fx.get("FX_SITES", "").split():
        pytest.fail(f"the fixture site {name} is not up: FX_SITES is {fx.get('FX_SITES')!r}")
    return fx


def _home(tmp_path: Path) -> RelayHome:
    home = RelayHome(tmp_path / "relay", extra_env={"CLIO_RELAY_KEYRING": "memory"})
    home.config_dir.mkdir(parents=True)
    home.state_dir.mkdir(parents=True)
    return home


async def _site_home(client: Any, site: str, remote_dir: str, seen: Seen) -> str:
    """Return the journey's directory on the site as an absolute path."""
    shown = await tool(client, "exec_read", {"site": site, "command": ["pwd"]}, seen)
    assert shown.data.get("exit_code") == 0, shown
    home = str(shown.data["stdout"]).strip()
    assert home.startswith("/"), shown
    return f"{home}/{remote_dir}"


def _outside(where: str, remote_dir: str) -> str:
    """The journey's files on the site: a job's inputs and outputs live outside relay's own
    directory, so beside it, under the site home."""
    site_home = where.removesuffix(remote_dir).rstrip("/")
    return f"{site_home}/clio-relay-e2e-out/{where.rsplit('/', 1)[-1]}"


async def _scheduler_says(client: Any, site: str, scheduler: str, job_id: str, seen: Seen) -> str:
    """Return what the site's scheduler says of an ended job, waiting for its accounting."""
    command = {
        "slurm": ["sacct", "-j", job_id, "-n", "-X", "-P", "-o", "State"],
        "pbs": ["qstat", "-x", "-f", job_id],
    }[scheduler]
    deadline = time.monotonic() + 120
    while True:
        said = await tool(client, "exec_read", {"site": site, "command": command}, seen)
        text = str(said.data.get("stdout") or "")
        if said.data.get("exit_code") == 0 and text.strip():
            if scheduler == "pbs" and "job_state = F" in text:
                return text
            if scheduler == "slurm" and text.strip().upper() != "RUNNING":
                return text
        assert time.monotonic() < deadline, said
        await asyncio.sleep(2)


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
@pytest.mark.parametrize(("profile", "name", "scheduler"), SITES)
async def test_fixture_site_journey(
    tmp_path: Path, profile: str, name: str, scheduler: str
) -> None:
    """Run, files both ways, exec, site_clean beside a live job, and cancel on one site."""
    fx = _fixtures(name)
    home = _home(tmp_path)
    remote_dir = run_dir()
    home.add_site(name, "ssh", ssh_config(fx, profile, remote_dir, scheduler=scheduler))
    source = tmp_path / "input.txt"
    payload = f"relay carried this to {profile}\n"
    source.write_text(payload, encoding="utf-8")
    seen = Seen()

    async with relay_session(home) as client:
        described = await tool(client, "describe", {"site": name}, seen)
        assert described.refusal is None, described
        where = await _site_home(client, name, remote_dir, seen)
        files = _outside(where, remote_dir)
        try:
            # A file goes in.
            upload = await tool(
                client,
                "files",
                {
                    "site": name,
                    "op": "upload",
                    "local_path": str(source),
                    "path": f"{files}/input.txt",
                },
                seen,
            )
            assert upload.refusal is None, upload
            assert upload.data["size"] == len(source.read_bytes()), upload
            assert upload.data["sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()

            # The person's step, a package around their script, reads it and writes a file.
            await make_step(client, name, seen, remote_dir=where)
            spec = step_spec(source=f"{files}/input.txt", target=f"{files}/result.txt")
            operation_id = await run_step(client, name, spec, seen)
            view = await until_final(client, operation_id, seen)
            shown = card(view)
            assert view["state"] == "completed", view
            assert view["exit_code"] == 0, view
            assert view.get("last_known") is None, view
            assert shown["operation_id"] == operation_id, shown
            assert shown["phase"] == "ended" and shown["outcome"] == "succeeded", shown
            assert shown["job_id"] == view["native_id"], (shown, view)
            if scheduler != "none":
                assert scheduler in str(shown.get("scheduler")).lower(), shown
            assert f"wrote {len(payload)} bytes" in stdout_text(view).splitlines(), view["result"]

            # The file it wrote comes back.
            back = tmp_path / "result.txt"
            download = await tool(
                client,
                "files",
                {
                    "site": name,
                    "op": "download",
                    "path": f"{files}/result.txt",
                    "local_path": str(back),
                },
                seen,
            )
            assert download.refusal is None, download
            assert back.read_text(encoding="utf-8") == payload.upper()

            # A read and a command on the login node.
            named = await tool(client, "exec_read", {"site": name, "command": ["hostname"]}, seen)
            assert named.data.get("exit_code") == 0 and str(named.data["stdout"]).strip(), named
            ran = await tool(
                client,
                "exec",
                {"site": name, "command": ["sh", "-c", f'cat "{files}/result.txt"']},
                seen,
            )
            assert ran.data.get("exit_code") == 0, ran
            assert ran.data["stdout"] == payload.upper(), ran

            # A long job: site_clean leaves it alone, and cancel stops it.
            marker = f"{files}/long.pid"
            long_spec = step_spec(duration=900, marker=marker, sleep_s=600)
            long_id = await run_step(client, name, long_spec, seen)
            running = await until_state(client, long_id, ("running",), seen)
            job_id = str(card(running)["job_id"])

            cleaned = await tool(client, "site_clean", {"site": name}, seen)
            refusal = cleaned.refusal
            assert refusal is not None and refusal["reason"] == "policy_refused", cleaned
            assert long_id in refusal["message"], refusal
            assert "cancel" in refusal["message"], refusal
            still = await tool(client, "describe", {"job": long_id}, seen)
            assert still.data["state"] == "running", still
            listed = await tool(
                client, "files_read", {"site": name, "op": "list", "path": files}, seen
            )
            assert "long.pid" in json.dumps(listed.data), listed

            pid = ""
            deadline = time.monotonic() + 60
            while not pid:
                read = await tool(
                    client, "files_read", {"site": name, "op": "read", "path": marker}, seen
                )
                pid = str(read.data.get("text") or "").strip()
                assert time.monotonic() < deadline, read
                if not pid:
                    await asyncio.sleep(1)

            stopped = await tool(client, "cancel", {"operation": long_id}, seen)
            assert stopped.refusal is None, stopped
            ended = await until_final(client, long_id, seen)
            assert ended["state"] == "cancelled", ended
            assert card(ended)["outcome"] == "cancelled", ended
            assert card(ended)["phase"] == "ended", ended
            assert card(ended)["job_id"] == job_id, ended

            if scheduler == "none":
                deadline = time.monotonic() + 30
                while True:
                    proc = await tool(
                        client,
                        "exec_read",
                        {"site": name, "command": ["cat", f"/proc/{pid}/stat"]},
                        seen,
                    )
                    gone = proc.data.get("exit_code") != 0 or ") Z " in str(proc.data["stdout"])
                    if gone:
                        break
                    assert time.monotonic() < deadline, f"process {pid} still runs: {proc}"
                    await asyncio.sleep(1)
            else:
                said = await _scheduler_says(client, name, scheduler, job_id, seen)
                if scheduler == "slurm":
                    assert "CANCELLED" in said.upper(), said
                else:
                    assert "job_state = F" in said, said
        finally:
            await tool(client, "exec", {"site": name, "command": ["rm", "-rf", where, files]}, seen)


@pytest.mark.asyncio
@pytest.mark.timeout(900)
async def test_slurm_relay_restart_adopts_job(tmp_path: Path) -> None:
    """Relay stops mid-job; a new relay on the same home picks the job up and reads its end."""
    fx = _fixtures("slurm")
    home = _home(tmp_path)
    remote_dir = run_dir()
    home.add_site("slurm", "ssh", ssh_config(fx, "fx-slurm", remote_dir, scheduler="slurm"))
    seen = Seen()
    spec = step_spec(say="outlived relay", sleep_s=25)

    async with relay_session(home) as client:
        where = await _site_home(client, "slurm", remote_dir, seen)
        await make_step(client, "slurm", seen, remote_dir=where)
        operation_id = await run_step(client, "slurm", spec, seen)
        running = await until_state(client, operation_id, ("queued", "running"), seen)
        job_id = str(card(running)["job_id"])
        assert job_id, running

    async with relay_session(home) as client:
        view = await until_final(client, operation_id, seen)
        assert view["state"] == "completed", view
        assert view["exit_code"] == 0, view
        assert view["state"] in FINAL and view.get("last_known") is None, view
        shown = card(view)
        assert shown["operation_id"] == operation_id, shown
        assert shown["job_id"] == job_id, shown
        assert shown["phase"] == "ended" and shown["outcome"] == "succeeded", shown
        assert "outlived relay" in stdout_text(view), view["result"]
        await tool(client, "exec", {"site": "slurm", "command": ["rm", "-rf", where]}, seen)
