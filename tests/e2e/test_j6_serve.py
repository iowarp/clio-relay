"""J6: serve a tiny web page from a Slurm site and reach it through relay's forward.

The page runs as a Slurm job on the fixtures' Slurm site (fx-slurm), behind an ssh
site; relay holds the desktop forward in its detached forwarder. The journeys drive
the serve verb over MCP stdio and check what the person sees: the page, the job
card and describe.

The fixture journeys need ``CLIO_RELAY_FIXTURES_ENV`` (``scripts/ares/fixtures.sh
up`` with ``slurm`` in ``FX_SITES``). The two pid-reuse checks at the end need no
fixtures and run on every OS: a pid relay recorded that now names another process
must never be judged relay's.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any, cast

import pytest

from tests.e2e import _helpers_link as h
from tests.e2e.conftest import RelayHome, call, fixtures_env

SITE = "fx-slurm-serve"
HOST = "fx-slurm"


@pytest.fixture
def slurm(relay_home: RelayHome) -> Iterator[dict[str, str]]:
    """An ssh site on fx-slurm with its own remote dir; everything it left is gone afterwards."""
    fx = fixtures_env()
    remote_dir = f".clio-relay-e2e/{uuid.uuid4().hex[:12]}"
    config = {
        "ssh_profile": HOST,
        "ssh_config": fx["FX_SSH_CONFIG"],
        "remote_dir": remote_dir,
        "scheduler": "slurm",
    }
    relay_home.add_site(SITE, "ssh", config)
    try:
        yield {**fx, "REMOTE_DIR": remote_dir}
    finally:
        relay_home.cli("shutdown", "--site", SITE, check=False, timeout=300)
        h.site_shell(fx, HOST, f"rm -rf ~/'{remote_dir}'", check=False)


def _running_on_site(fx: dict[str, str], token: str) -> list[str]:
    """The service's own program on the site: a ``python3`` holding ``token``."""
    script = (
        f"for p in $(pgrep -f '{token}'); do "
        '[ "$(cat /proc/$p/comm 2>/dev/null)" = python3 ] && echo $p; done; true'
    )
    return h.site_shell(fx, HOST, script).split()


def _allocations(fx: dict[str, str], token: str) -> list[str]:
    """The Slurm jobs the service's program runs in, from each program's environment.

    JARVIS names the batch job it submits, so the job is found from the program.
    """
    script = (
        f"for p in $(pgrep -f '{token}'); do "
        '[ "$(cat /proc/$p/comm 2>/dev/null)" = python3 ] && '
        "tr '\\0' '\\n' < /proc/$p/environ | sed -n 's/^SLURM_JOB_ID=//p'; done; true"
    )
    return sorted(set(h.site_shell(fx, HOST, script).split()))


def _note(view: dict[str, Any]) -> str:
    result = cast(dict[str, Any], view.get("result") or {})
    endpoint = cast(dict[str, Any], result.get("endpoint") or {})
    return str(endpoint.get("note") or "")


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_serve_forward_comes_back_and_stop_ends_it(
    relay_home: RelayHome, slurm: dict[str, str]
) -> None:
    """The page answers through the forward; a dead forward is bound again on the same
    port and relay says so; stop leaves no forward, no port and no program behind."""
    token = h.new_token("j6")
    async with h.crashable_session(relay_home) as session:
        client = session.client
        await h.sign_in(client, SITE)
        await h.add_packages(client, SITE, slurm["REMOTE_DIR"])
        service, port = await h.serve_ready(client, SITE, h.service_spec(token))
        assert h.fetch(port) == token
        assert _running_on_site(slurm, token), "the page runs nowhere on the site"
        marker = h.forward_marker(relay_home, service, port, h.plan_mode(relay_home, service))
        held = h.forwards_with(marker)
        assert len(held) == 1, f"expected one forward holding {marker}, found {held}"

        h.hard_kill(held[0])

        async def bound_again() -> dict[str, Any] | None:
            view = h.accepted(await call(client, "describe", {"job": service}), "describe")
            again = h.forwards_with(marker)
            if h.fetch(port) != token or len(again) != 1 or again == held:
                return None
            return view if "bound again" in _note(view) else None

        view = await h.until(
            bound_again, what="the forward bound again on the same port", timeout_s=300
        )
        assert h.endpoint_port(view) == port, view
        text = await h.call_text(client, "describe", {"job": service})
        assert "bound again" in text, text
        link = (await h.card(client, service))["link"]
        assert link["rebinds"] >= 1 and "bound again" in link["endpoint_note"], link

        h.accepted(await call(client, "serve", {"stop": service, "wait_s": 60}), "stop")
        ended = await h.wait_state(client, service, h.FINAL_STATES, timeout_s=300)
        assert ended["state"] in ("completed", "cancelled"), ended
        h.eventually(lambda: not h.forwards_with(marker), what="the forward to end", timeout_s=60)
        h.eventually(
            lambda: h.port_free(port), what=f"desktop port {port} to be free", timeout_s=60
        )
        assert h.fetch(port) is None
        assert not _running_on_site(slurm, token), "the page still runs on the site"


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_service_program_killed_is_relaunched_in_its_job(
    relay_home: RelayHome, slurm: dict[str, str]
) -> None:
    """The service's program dies on the site: its package starts it again within the same
    allocation, and the page answers again on the same desktop port."""
    token = h.new_token("j6k")
    async with h.crashable_session(relay_home) as session:
        client = session.client
        await h.sign_in(client, SITE)
        await h.add_packages(client, SITE, slurm["REMOTE_DIR"])
        service, port = await h.serve_ready(client, SITE, h.service_spec(token))
        marker = h.forward_marker(relay_home, service, port, h.plan_mode(relay_home, service))
        jobs = _allocations(slurm, token)
        assert len(jobs) == 1, jobs
        pids = _running_on_site(slurm, token)
        assert pids, "the page runs nowhere on the site"
        h.site_shell(slurm, HOST, f"kill {' '.join(pids)}")

        async def relaunched() -> list[str] | None:
            again = _running_on_site(slurm, token)
            return again if again and not set(again) & set(pids) else None

        await h.until(relaunched, what="the package to start the page again", timeout_s=300)
        h.eventually(
            lambda: h.fetch(port) == token, what="the page on the same port", timeout_s=120
        )
        assert _allocations(slurm, token) == jobs, "the program moved to a new allocation"
        view = h.accepted(await call(client, "describe", {"job": service}), "describe")
        assert view["state"] == "running" and h.endpoint_port(view) == port, view

        h.accepted(await call(client, "serve", {"stop": service, "wait_s": 60}), "stop")
        ended = await h.wait_state(client, service, h.FINAL_STATES, timeout_s=300)
        assert ended["state"] in ("completed", "cancelled"), ended
        card = await h.card(client, service)
        assert card["link"] is None, card
        h.eventually(lambda: not h.forwards_with(marker), what="the forward to end", timeout_s=120)
        h.eventually(
            lambda: h.port_free(port), what=f"desktop port {port} to be free", timeout_s=60
        )
        assert not _running_on_site(slurm, token), "the page still runs on the site"


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_crashed_relay_forward_is_adopted_not_doubled(
    relay_home: RelayHome, slurm: dict[str, str]
) -> None:
    """A relay killed hard leaves its detached forward serving; the next relay on the
    home takes that forward over on the same port, and never runs a second one."""
    token = h.new_token("j6c")
    async with h.crashable_session(relay_home) as session:
        await h.sign_in(session.client, SITE)
        await h.add_packages(session.client, SITE, slurm["REMOTE_DIR"])
        service, port = await h.serve_ready(session.client, SITE, h.service_spec(token))
        marker = h.forward_marker(relay_home, service, port, h.plan_mode(relay_home, service))
        before = h.forwards_with(marker)
        assert len(before) == 1, before
        session.crash()
    assert h.fetch(port) == token, "the forward ended with the relay that started it"

    async with h.crashable_session(relay_home) as session:
        client = session.client
        view = h.accepted(await call(client, "describe", {"job": service}), "describe")
        assert view.get("last_known") is None, view
        assert view["state"] == "running" and h.endpoint_port(view) == port, view
        assert len(h.forwards_with(marker)) == 1, "the new relay doubled the forward"
        assert h.fetch(port) == token

        h.accepted(await call(client, "serve", {"stop": service, "wait_s": 60}), "stop")
        await h.wait_state(client, service, h.FINAL_STATES, timeout_s=300)
        h.eventually(lambda: not h.forwards_with(marker), what="the forward to end", timeout_s=60)
        assert not _running_on_site(slurm, token)


@pytest.mark.asyncio
@pytest.mark.timeout(1200)
async def test_recorded_forward_pid_reused_is_not_killed(
    relay_home: RelayHome, slurm: dict[str, str]
) -> None:
    """``clio-relay shutdown`` stops the forward a crashed relay recorded only while that
    pid is still the forward: a reused pid names another process, which lives on."""
    async with h.crashable_session(relay_home) as session:
        await h.sign_in(session.client, SITE)
        await h.add_packages(session.client, SITE, slurm["REMOTE_DIR"])
        service, port = await h.serve_ready(
            session.client, SITE, h.service_spec(h.new_token("j6r"))
        )
        marker = h.forward_marker(relay_home, service, port, h.plan_mode(relay_home, service))
        session.crash()
    with h.sleeper() as stranger:
        real = h.record_forward_pid(relay_home, service, stranger.pid)
        assert real is not None and real in h.forwards_with(marker), real
        try:
            relay_home.cli("shutdown", "--site", SITE, timeout=300)
            assert stranger.poll() is None, "relay killed a process that was not its forward"
        finally:
            if real in h.forwards_with(marker):
                h.hard_kill(real)
