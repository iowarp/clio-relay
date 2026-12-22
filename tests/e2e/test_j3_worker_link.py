"""J3: a worker site over an frp stcp link, through the installed relay.

The worker runs on the fixtures' Slurm site (fx-slurm) and reaches this computer
through the fixtures' rendezvous host (fx-frps), as the adapter-conformance job
set it up. Each test drives relay's verbs over MCP stdio, as a host does, and
checks what the person sees: the results, the job card and describe.

Needs ``CLIO_RELAY_FIXTURES_ENV`` (``scripts/ares/fixtures.sh up`` with
``FX_SITES`` holding ``slurm`` and ``frps``), ``RELAY_TEST_WORKER_CONFIG`` (the
config ``scripts/ares/fixtures_worker_config.py`` writes for the built wheel),
the ``docker`` CLI for the fixture containers, and Linux's ``/proc``.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest

from tests.e2e import _helpers_link as h
from tests.e2e._helpers_package import step_spec
from tests.e2e.conftest import RelayHome, call, fixtures_env

SITE = "fx-worker"
HOST = "fx-slurm"


@pytest.fixture
def worker(relay_home: RelayHome) -> Iterator[dict[str, str]]:
    """A worker site on fx-slurm, linked over stcp; everything it left is gone afterwards."""
    fx = fixtures_env()
    remote_dir = f".clio-relay-e2e-{uuid.uuid4().hex[:10]}"
    work_dir = f"{remote_dir}-work"
    config = {**h.worker_config(fx, remote_dir), "work_dir": work_dir}
    relay_home.add_site(SITE, "worker", config)
    try:
        yield {**fx, "REMOTE_DIR": remote_dir, "WORK_DIR": work_dir}
    finally:
        relay_home.cli("shutdown", "--site", SITE, check=False, timeout=300)
        # Every job a test started was cancelled or ended: one still in the queue leaked.
        left = h.site_shell(
            fx,
            HOST,
            "squeue -h -o '%i %j %Z' | while read -r i n d; do "
            f'case "$d" in "$HOME/{work_dir}"/*) '
            'echo "--- job $i $n"; cat "$d/states" 2>/dev/null; tail -n 20 "$d/submit.sh"; '
            'scancel "$i";; esac; done',
            check=False,
        )
        h.site_shell(
            fx,
            HOST,
            f"pkill -f '{remote_dir}/' ; "
            f"rm -rf ~/'{remote_dir}' ~/'{remote_dir}-files' ~/'{work_dir}'",
            check=False,
        )
        assert not left.strip(), f"the worker site left jobs in the queue:\n{left}"


def _link_of_site(view: dict[str, Any]) -> dict[str, Any]:
    facts = cast(dict[str, Any], view.get("facts") or {})
    link = h.find_link(facts.get("link") or view)
    assert link is not None, f"describe(site) shows no link: {view}"
    return link


def _forward_logs(home: RelayHome, worker: dict[str, str]) -> str:
    """Return the end of each forward's log on both sides, to say why a link never came up."""
    desktop = [
        f"--- {path}\n{path.read_text(encoding='utf-8', errors='replace')[-4000:]}"
        for path in sorted(home.state_dir.rglob("forward.log"))
    ]
    script = (
        f"find ~/'{worker['REMOTE_DIR']}' ~/'{worker['WORK_DIR']}' -path '*serve*' -name '*.log' | "
        'while read -r f; do echo "--- $f"; tail -c 3000 "$f"; done'
    )
    return "\n".join([*desktop, h.site_shell(worker, HOST, script, check=False)])


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_verbs_through_the_link(
    relay_home: RelayHome, worker: dict[str, str], tmp_path: Path
) -> None:
    """Submit, query, files both ways, exec and cancel all go through the stcp link."""
    scratch = f"~/{worker['REMOTE_DIR']}-files"
    async with h.crashable_session(relay_home) as session:
        client = session.client
        await h.sign_in(client, SITE)

        link = _link_of_site(h.accepted(await call(client, "describe", {"site": SITE}), "describe"))
        assert link["requested"] == "stcp", link
        assert link["state"] == "up", link
        assert h.visitors_of(session.pid), "the stcp link runs no visitor on this computer"
        files_dir = await h.add_packages(client, SITE, f"{worker['REMOTE_DIR']}-files")

        # Files, both ways.
        text = f"through the link {uuid.uuid4().hex}\n"
        written = await call(
            client,
            "files",
            {"site": SITE, "op": "write", "path": f"{scratch}/note.txt", "content": text},
        )
        h.accepted(written, "files write")
        read = h.accepted(
            await call(
                client, "files", {"site": SITE, "op": "read", "path": f"{scratch}/note.txt"}
            ),
            "files read",
        )
        assert read["text"] == text
        listed = h.accepted(
            await call(client, "files", {"site": SITE, "op": "list", "path": scratch}),
            "files list",
        )
        assert "note.txt" in str(listed["entries"])

        payload = bytes(range(256)) * 512
        local = tmp_path / "payload.bin"
        local.write_bytes(payload)
        digest = hashlib.sha256(payload).hexdigest()
        up = h.accepted(
            await call(
                client,
                "files",
                {
                    "site": SITE,
                    "op": "upload",
                    "path": f"{scratch}/payload.bin",
                    "local_path": str(local),
                },
            ),
            "files upload",
        )
        assert up["sha256"] == digest and up["verified"], up
        stat = h.accepted(
            await call(
                client, "files", {"site": SITE, "op": "stat", "path": f"{scratch}/payload.bin"}
            ),
            "files stat",
        )
        assert f'"size": {len(payload)}' in json.dumps(stat), stat
        back = tmp_path / "back.bin"
        down = h.accepted(
            await call(
                client,
                "files",
                {
                    "site": SITE,
                    "op": "download",
                    "path": f"{scratch}/payload.bin",
                    "local_path": str(back),
                },
            ),
            "files download",
        )
        assert down["sha256"] == digest and back.read_bytes() == payload, down

        # Submit with a staged input, then query until it ends.
        staged = h.accepted(
            await call(
                client,
                "files",
                {
                    "site": SITE,
                    "op": "stage",
                    "content_base64": base64.b64encode(b"hello worker\n").decode(),
                },
            ),
            "files stage",
        )
        spec = {
            **step_spec(source="in.txt", target=f"{files_dir}/out.txt"),
            "inputs": [{"name": "in.txt", "sha256": staged["sha256"]}],
        }
        started = await h.settle(client, await call(client, "run", {"site": SITE, "spec": spec}))
        operation = h.operation_of(h.accepted(started, "run"))
        assert operation is not None, started
        ended = await h.wait_state(client, operation, h.FINAL_STATES)
        assert ended["state"] == "completed", ended
        out = h.accepted(
            await call(client, "files", {"site": SITE, "op": "read", "path": f"{scratch}/out.txt"}),
            "read the job's output",
        )
        assert out["text"] == "HELLO WORKER\n"

        # Exec: one short command, its output and exit code.
        ran = await call(
            client, "exec", {"site": SITE, "command": ["sh", "-c", "echo linked; exit 3"]}
        )
        assert ran["stdout"].strip() == "linked" and ran["exit_code"] == 3, ran

        # Cancel a job that would run for ten minutes.
        long = step_spec(sleep_s=600)
        started = await h.settle(client, await call(client, "run", {"site": SITE, "spec": long}))
        operation = h.operation_of(h.accepted(started, "the long run"))
        assert operation is not None, started
        await h.wait_state(client, operation, ("queued", "running", "submitted"))
        h.accepted(await call(client, "run", {"cancel": operation}), "cancel")
        cancelled = await h.wait_state(client, operation, h.FINAL_STATES, timeout_s=300)
        assert cancelled["state"] == "cancelled", cancelled


@pytest.mark.asyncio
@pytest.mark.timeout(2400)
async def test_link_drop_is_last_known_then_recovers(
    relay_home: RelayHome, worker: dict[str, str]
) -> None:
    """With the rendezvous host down, describe says last known and the card says the link
    is not up; with it back, both are current again."""
    async with h.crashable_session(relay_home) as session:
        client = session.client
        # A failed run must not leave its job holding the shared Slurm node.
        left: list[tuple[str, str, str]] = []
        try:
            await h.sign_in(client, SITE)
            await h.add_packages(client, SITE, f"{worker['REMOTE_DIR']}-files")
            queued = set(h.site_shell(worker, HOST, "squeue -h -o %i", check=False).split())
            long = step_spec(sleep_s=1800, duration=1900)
            started = await h.settle(
                client, await call(client, "run", {"site": SITE, "spec": long})
            )
            run = h.operation_of(h.accepted(started, "the long run"))
            assert run is not None, started
            left.append(("run", "cancel", run))
            await h.wait_state(client, run, ("running",))

            # A run's card carries the link its site's calls go through, not only a serve's.
            async def run_link() -> dict[str, Any] | None:
                link = cast(dict[str, Any] | None, (await h.card(client, run)).get("link"))
                return link if link and link.get("state") == "up" else None

            linked = await h.until(run_link, what="the run card to carry its link", timeout_s=120)
            assert linked["requested"] == "stcp", linked
            assert linked["endpoint_note"] is None and linked["rebinds"] is None, linked
            token = h.new_token("j3")
            service, port = await h.serve_ready(client, SITE, h.service_spec(token))
            left.append(("serve", "stop", service))
            assert h.fetch(port) == token
            served = await h.card(client, service)
            assert served["link"]["state"] == "up", served["link"]
            assert served["link"]["rebinds"] == 0, served["link"]
            assert "endpoint_note" in served["link"], served["link"]

            with h.rendezvous_down() as bring_back:
                # The card the host follows says the link is not up, without being asked.
                async def link_lost() -> dict[str, Any] | None:
                    link = cast(dict[str, Any] | None, (await h.card(client, service)).get("link"))
                    return link if link and link.get("state") in ("reconnecting", "down") else None

                lost = await h.until(
                    link_lost, what="the service card to show the link lost", timeout_s=300
                )
                assert lost["note"], lost
                assert h.fetch(port) is None, "the desktop port still answers with the link down"

                # describe says the run's state is last known: when relay saw it, and why not now.
                async def unseen() -> dict[str, Any] | None:
                    view = await call(client, "describe", {"job": run})
                    return view if view.get("last_known") else None

                view = await h.until(
                    unseen, what="describe to say the run is last known", timeout_s=900
                )
                known = cast(dict[str, Any], view["last_known"])
                assert known["current"] is False, known
                assert known["seen_at"] and known["why"], known
                assert view["state"] == "running", view
                text = await h.call_text(client, "describe", {"job": run})
                assert "last seen at" in text and "not current" in text, text
                ran = cast(dict[str, Any], (await h.card(client, run))["health"])
                assert ran["state"] == "unobserved" and ran["seen_at"], ran

                bring_back()

                # Back: relay reaches the worker again (signing in if the person must).
                async def reached() -> bool | None:
                    probe = await call(client, "files", {"site": SITE, "op": "list", "path": "."})
                    if h.reason(probe) == "needs_sign_in":
                        await h.sign_in(client, SITE)
                        return None
                    return True if h.refusal(probe) is None else None

                await h.until(
                    reached, what="relay to reach the worker again", timeout_s=900, every_s=10
                )

            async def current() -> dict[str, Any] | None:
                view = await call(client, "describe", {"job": run})
                return view if view.get("last_known") is None and h.refusal(view) is None else None

            view = await h.until(current, what="describe to be current again", timeout_s=600)
            assert view["state"] == "running", view
            ran = cast(dict[str, Any], (await h.card(client, run))["health"])
            assert ran["state"] == "ok", ran

            async def link_up() -> dict[str, Any] | None:
                link = cast(dict[str, Any] | None, (await h.card(client, service)).get("link"))
                return link if link and link.get("state") == "up" else None

            try:
                await h.until(link_up, what="the service card to show the link up", timeout_s=600)
            except pytest.fail.Exception:
                card = await h.card(client, service)
                pytest.fail(
                    f"the service card never showed the link up: {card.get('link')}\n"
                    + _forward_logs(relay_home, worker)
                )
            assert (
                await h.until(
                    lambda: _fetched(port), what="the page through the restored link", timeout_s=300
                )
                == token
            )

            h.accepted(await call(client, "run", {"cancel": run}), "cancel")
            h.accepted(await call(client, "serve", {"stop": service}), "stop")
            left.clear()
            # Both end on the site, not only on this computer.
            await h.wait_state(client, run, h.FINAL_STATES, timeout_s=300)
            await h.wait_state(client, service, h.FINAL_STATES, timeout_s=300)

            def gone() -> bool:
                jobs = set(h.site_shell(worker, HOST, "squeue -h -o %i", check=False).split())
                return not jobs - queued

            h.eventually(gone, what=f"Slurm to drop {run} and {service}", timeout_s=120)
        finally:
            for verb, key, operation in left:
                with contextlib.suppress(Exception):
                    await call(client, verb, {key: operation})


async def _fetched(port: int) -> str | None:
    return h.fetch(port)


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_crashed_relay_leaves_one_visitor(
    relay_home: RelayHome, worker: dict[str, str]
) -> None:
    """A relay killed hard may leave its link's visitor; the next relay on the home reaps
    it, so one visitor serves the site, never two."""
    async with h.crashable_session(relay_home) as session:
        await h.sign_in(session.client, SITE)
        left = h.visitors_of(session.pid)
        assert left, "the stcp link runs no visitor on this computer"
        session.crash()

    async with h.crashable_session(relay_home) as session:
        h.accepted(
            await call(session.client, "files", {"site": SITE, "op": "list", "path": "."}),
            "a look after the crash",
        )

        async def reaped() -> bool | None:
            return True if not any(h.alive(pid) for pid in left) else None

        await h.until(
            reaped, what=f"the crashed relay's visitors {left} to be reaped", timeout_s=120
        )
        assert len(h.visitors_of(session.pid)) == 1, h.visitors_of(session.pid)


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_recorded_forward_pid_reused_is_not_killed(
    relay_home: RelayHome, worker: dict[str, str]
) -> None:
    """A recorded forward pid that now names another process is left alone when relay stops."""
    async with h.crashable_session(relay_home) as session:
        await h.sign_in(session.client, SITE)
        await h.add_packages(session.client, SITE, f"{worker['REMOTE_DIR']}-files")
        service, port = await h.serve_ready(
            session.client, SITE, h.service_spec(h.new_token("j3r"))
        )
        mode = h.plan_mode(relay_home, service)
        session.crash()
    marker = h.forward_marker(relay_home, service, port, mode)
    with h.sleeper() as stranger:
        real = h.record_forward_pid(relay_home, service, stranger.pid)
        assert real is not None and real in h.forwards_with(marker), real
        try:
            relay_home.cli("shutdown", "--site", SITE, timeout=300)
            assert stranger.poll() is None, "relay killed a process that was not its forward"
        finally:
            if real in h.forwards_with(marker):
                h.hard_kill(real)
    # The service outlives relay and its worker, as a person's does; this test ends it.
    async with h.crashable_session(relay_home) as session:
        await h.sign_in(session.client, SITE)
        h.accepted(await call(session.client, "serve", {"stop": service}), "stop")
        await h.wait_state(session.client, service, h.FINAL_STATES, timeout_s=300)
