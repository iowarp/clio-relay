"""J4: the person's gates and secrets, through the installed ``clio-relay serve``.

Relay asks the person before a command changes a guarded site, before a job
spends on a site set to ask every time, and for a site's password or one-time
code. These journeys meet each ask as CLIO does (a refusal that names a page)
and answer it as a person does: they open the page and post its form. Then they
check what the person sees, and that the password and the code the person typed
never reach relay's home, its logs, or anything relay showed.

They run on the fixture sites (fx-ssh and fx-otp) and fail when those are missing.
"""

from __future__ import annotations

import asyncio
import shutil
import subprocess
import uuid
from pathlib import Path
from typing import Any

import pytest

from tests.e2e._helpers_local_ssh import (
    Called,
    Seen,
    answer,
    assert_never_shown,
    card,
    only_ask,
    run_dir,
    sign_in,
    ssh_config,
    stdout_text,
    tool,
    totp,
    until_final,
)
from tests.e2e.conftest import RelayHome, fixtures_env, relay_session


def _fixtures(*names: str) -> dict[str, str]:
    fx = fixtures_env()
    up = fx.get("FX_SITES", "").split()
    missing = [name for name in names if name not in up]
    if missing:
        pytest.fail(f"the fixture sites {missing} are not up: FX_SITES is {fx.get('FX_SITES')!r}")
    return fx


def _home(tmp_path: Path) -> RelayHome:
    home = RelayHome(tmp_path / "relay", extra_env={"CLIO_RELAY_KEYRING": "memory"})
    home.config_dir.mkdir(parents=True)
    home.state_dir.mkdir(parents=True)
    return home


def _shell(text: str, duration: int = 60) -> dict[str, Any]:
    return {
        "executable": "/bin/sh",
        "arguments": ["-c", text],
        "attributes": {"duration": duration},
    }


async def _resume_until_signed_in(
    client: Any, operation_id: str, seen: Seen, *, limit_s: float = 120
) -> Called:
    """Resume a run until it no longer waits on a sign-in, as CLIO does after the page."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + limit_s
    while True:
        resumed = await tool(client, "run", {"resume": operation_id, "wait_s": 1}, seen)
        refusal = resumed.refusal
        if refusal is None or refusal["reason"] != "needs_sign_in":
            return resumed
        assert loop.time() < deadline, resumed
        await asyncio.sleep(2)


@pytest.mark.asyncio
@pytest.mark.timeout(600)
async def test_guarded_command_is_declined_then_approved_once(tmp_path: Path) -> None:
    """A command that changes a guarded site asks; no stops it, yes runs it once."""
    fx = _fixtures("ssh")
    home = _home(tmp_path)
    remote_dir = run_dir()
    home.add_site("guarded", "ssh", ssh_config(fx, "fx-ssh", remote_dir), policy="guarded")
    seen = Seen()

    async with relay_session(home) as client:
        # Reads never ask, even here.
        pwd = await tool(client, "exec_read", {"site": "guarded", "command": ["pwd"]}, seen)
        assert pwd.refusal is None and pwd.data["exit_code"] == 0, pwd
        made = f"{str(pwd.data['stdout']).strip()}/{remote_dir}/made"
        command = ["mkdir", "-p", made]
        exists = {"site": "guarded", "command": ["ls", "-d", made]}

        # A command that writes needs a reason the person can read.
        bare = await tool(client, "exec", {"site": "guarded", "command": command}, seen)
        assert bare.refusal is not None and bare.refusal["reason"] == "policy_refused", bare

        plan = {"kind": "shell", "summary": "Make a folder for the e2e journey."}
        call = {"site": "guarded", "command": command, "plan": plan}
        first = only_ask(await tool(client, "exec", call, seen), "needs_approval")
        assert first["kind"] == "approve", first
        message = str(first["message"])
        assert "login node?" in message, message
        assert plan["summary"] in message, message
        assert f"- Command: mkdir -p {made}" in message, message

        # No: the command does not run, and CLIO is told so.
        await asyncio.to_thread(answer, str(first["page"]), "decline", seen)
        declined = await tool(client, "exec", call, seen)
        assert declined.declined is not None, declined
        assert not declined.is_error, declined
        assert declined.declined["not_done"] == "The command did not run.", declined
        absent = await tool(client, "exec_read", exists, seen)
        assert absent.data["exit_code"] != 0, absent

        # Asked again: a new question. Yes runs it.
        second = only_ask(await tool(client, "exec", call, seen), "needs_approval")
        assert second["ask_id"] != first["ask_id"], (first, second)
        await asyncio.to_thread(answer, str(second["page"]), "accept", seen)
        ran = await tool(client, "exec", call, seen)
        assert ran.refusal is None and ran.data["exit_code"] == 0, ran
        assert ran.data.get("ask_id") == second["ask_id"], ran
        present = await tool(client, "exec_read", exists, seen)
        assert present.data["exit_code"] == 0, present

        # A yes is spent on the one run it allowed.
        again = only_ask(await tool(client, "exec", call, seen), "needs_approval")
        assert again["ask_id"] not in (first["ask_id"], second["ask_id"]), again


@pytest.mark.asyncio
@pytest.mark.timeout(600)
async def test_spend_ask_approves_and_declines_jobs(tmp_path: Path) -> None:
    """A site set to ask before every job shows the cost; yes runs it and no ends it."""
    fx = _fixtures("ssh")
    home = _home(tmp_path)
    remote_dir = run_dir()
    home.add_site(
        "spend", "ssh", ssh_config(fx, "fx-ssh", remote_dir, scheduler="none"), spend="always"
    )
    seen = Seen()

    async with relay_session(home) as client:
        asked = await tool(
            client, "run", {"site": "spend", "spec": _shell("echo paid"), "wait_s": 1}, seen
        )
        ask = only_ask(asked, "needs_approval")
        assert asked.refusal is not None
        operation_id = str(asked.refusal["operation_id"])
        assert ask["kind"] == "approve", ask
        assert "node-hour" in ask["message"], ask
        assert "Every job here asks for your approval" in ask["message"], ask
        waiting = await tool(client, "describe", {"job": operation_id}, seen)
        assert waiting.data["state"] == "awaiting_input", waiting
        assert card(waiting.data)["phase"] == "planned", waiting

        await asyncio.to_thread(answer, str(ask["page"]), "accept", seen)
        resumed = await tool(client, "run", {"resume": operation_id, "wait_s": 1}, seen)
        assert resumed.refusal is None, resumed
        view = await until_final(client, operation_id, seen)
        assert view["state"] == "completed", view
        assert card(view)["outcome"] == "succeeded", view
        assert stdout_text(view).strip() == "paid", view["result"]

        refused = await tool(
            client, "run", {"site": "spend", "spec": _shell("echo unpaid"), "wait_s": 1}, seen
        )
        no = only_ask(refused, "needs_approval")
        assert refused.refusal is not None
        refused_id = str(refused.refusal["operation_id"])
        await asyncio.to_thread(answer, str(no["page"]), "decline", seen)
        await tool(client, "run", {"resume": refused_id, "wait_s": 1}, seen)
        ended = await until_final(client, refused_id, seen, limit_s=120)
        assert ended["state"] == "cancelled", ended
        assert card(ended)["outcome"] == "declined", ended
        assert ended.get("exit_code") is None, ended


@pytest.mark.asyncio
@pytest.mark.timeout(600)
async def test_one_time_code_sign_in_keeps_the_code(tmp_path: Path) -> None:
    """A site that asks for a one-time code signs in once through relay's page."""
    fx = _fixtures("otp")
    seed = Path(fx["FX_OTP_SECRET_FILE"]).read_text(encoding="utf-8").strip()
    home = _home(tmp_path)
    remote_dir = run_dir()
    home.add_site(
        "otp",
        "ssh",
        ssh_config(fx, "fx-otp", remote_dir, scheduler="none", interactive_sign_in=True),
    )
    seen = Seen()
    codes: list[str] = []

    def code() -> str:
        codes.append(totp(seed))
        return codes[-1]

    async with relay_session(home) as client:
        asked = await tool(
            client, "run", {"site": "otp", "spec": _shell("echo signed in"), "wait_s": 1}, seen
        )
        ask = only_ask(asked, "needs_sign_in")
        assert asked.refusal is not None
        operation_id = str(asked.refusal["operation_id"])
        assert ask["kind"] == "url", ask
        shown = await asyncio.to_thread(sign_in, str(ask["page"]), code, "verification code", seen)
        assert "verification code" in shown.lower()

        await _resume_until_signed_in(client, operation_id, seen)
        view = await until_final(client, operation_id, seen)
        assert view["state"] == "completed", view
        assert card(view)["outcome"] == "succeeded", view
        assert stdout_text(view).strip() == "signed in", view["result"]

        # The held connection serves the next call with no second code.
        named = await tool(client, "exec_read", {"site": "otp", "command": ["hostname"]}, seen)
        assert named.refusal is None and named.data["exit_code"] == 0, named

    assert codes, "the page never asked for a code"
    assert_never_shown({"one-time code seed": seed}, home.root, seen)
    assert_never_shown(
        {f"one-time code {index}": value for index, value in enumerate(codes)},
        home.root,
        seen,
        whole_tokens=True,
    )


@pytest.mark.asyncio
@pytest.mark.timeout(600)
async def test_password_sign_in_keeps_the_password(tmp_path: Path) -> None:
    """A site whose key has a passphrase signs in through relay's page, and keeps it secret."""
    fx = _fixtures("ssh")
    keygen = shutil.which("ssh-keygen")
    assert keygen, "ssh-keygen is not on PATH"
    password = f"canary-{uuid.uuid4().hex}"
    keys = tmp_path / "keys"
    keys.mkdir()
    key = keys / "locked_ed25519"
    shutil.copyfile(fx["FX_SSH_KEY"], key)
    key.chmod(0o600)
    subprocess.run(
        [keygen, "-q", "-p", "-P", "", "-N", password, "-f", str(key)],
        check=True,
        capture_output=True,
        timeout=60,
    )
    config = keys / "ssh_config"
    config.write_text(
        "\n".join(
            [
                "Host fx-locked",
                f"    HostName {fx['FX_CONNECT_ADDR']}",
                f"    Port {fx['FX_SSH_PORT']}",
                f"    User {fx.get('FX_USER', 'relay')}",
                f"    IdentityFile {key}",
                "    IdentitiesOnly yes",
                "    IdentityAgent none",
                f"    UserKnownHostsFile {fx['FX_KNOWN_HOSTS']}",
                "    StrictHostKeyChecking yes",
                "    ConnectTimeout 10",
                "",
            ]
        ),
        encoding="utf-8",
    )
    home = _home(tmp_path)
    home.add_site(
        "locked",
        "ssh",
        {
            "ssh_profile": "fx-locked",
            "ssh_config": str(config),
            "remote_dir": run_dir(),
            "scheduler": "none",
            "interactive_sign_in": True,
        },
    )
    seen = Seen()

    async with relay_session(home) as client:
        asked = await tool(
            client, "run", {"site": "locked", "spec": _shell("echo unlocked"), "wait_s": 1}, seen
        )
        ask = only_ask(asked, "needs_sign_in")
        assert asked.refusal is not None
        operation_id = str(asked.refusal["operation_id"])
        shown = await asyncio.to_thread(
            sign_in, str(ask["page"]), lambda: password, "passphrase", seen
        )
        assert "passphrase" in shown.lower()

        await _resume_until_signed_in(client, operation_id, seen)
        view = await until_final(client, operation_id, seen)
        assert view["state"] == "completed", view
        assert card(view)["outcome"] == "succeeded", view
        assert stdout_text(view).strip() == "unlocked", view["result"]

    assert_never_shown({"password": password}, home.root, seen)
