"""What the link and serve journeys share: sign-in pages, waits, processes and the fixtures.

A journey answers an ask the way a person does: it opens the ask's page and
presses its button. It finds relay's processes the way an operator would, by
their command lines, and it drops a link the way a network does, by stopping
the rendezvous host's container. Nothing here reaches into relay's objects.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from fastmcp import Client

from tests.e2e._helpers_local_ssh import Seen
from tests.e2e._helpers_package import STEP, make_step, web_spec
from tests.e2e.conftest import RelayHome, call, relay_session

FINAL_STATES = ("completed", "failed", "cancelled")
ASKING = ("needs_approval", "needs_sign_in")
FIXTURE_PREFIX = "clio-relay-rework-fx"
"""``scripts/ares/fixtures.sh`` names each site's container ``<prefix>-<site>``."""
VISITOR_MODULE = "clio_relay.frp_visitor"
FORWARDER_MODULE = "clio_relay.adapters.ssh.forwarder"


def new_token(tag: str) -> str:
    """Return a name no other run of the journey shares."""
    return f"e2e-{tag}-{uuid.uuid4().hex[:10]}"


def service_spec(token: str) -> dict[str, Any]:
    """The journeys' page, a JARVIS package, on the port relay names ``web``; it answers
    ``token``, and the token in its command line lets ``pgrep -f`` find it."""
    return web_spec(token)


async def add_packages(client: Client[Any], site: str, remote_dir: str) -> str:
    """Set up JARVIS on ``site`` and add the journeys' packages, as a person does first.

    ``remote_dir`` is the journey's directory on the site, under the login's home;
    returns it as an absolute path.
    """
    home = await call(client, "exec", {"site": site, "command": ["sh", "-c", "echo $HOME"]})
    where = str(home.get("stdout") or "").strip()
    assert where.startswith("/") and home.get("exit_code") == 0, home
    await make_step(client, site, Seen(), remote_dir=f"{where}/{remote_dir}")
    return f"{where}/{remote_dir}"


def refusal(shown: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return a refused call's ``{reason, message, data}``, or None when it was not refused."""
    found = shown.get("refusal")
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


def reason(shown: Mapping[str, Any]) -> str | None:
    found = refusal(shown)
    return None if found is None else str(found.get("reason"))


def asks_of(shown: Mapping[str, Any]) -> list[dict[str, Any]]:
    found = refusal(shown) or {}
    data = cast(dict[str, Any], found.get("data") or {})
    return [cast(dict[str, Any], ask) for ask in cast(list[Any], data.get("asks") or [])]


def operation_of(shown: Mapping[str, Any]) -> str | None:
    found = refusal(shown)
    if found is not None:
        data = cast(dict[str, Any], found.get("data") or {})
        value = data.get("operation_id")
    else:
        value = shown.get("operation_id")
    return str(value) if value else None


def accepted(shown: Mapping[str, Any], what: str) -> dict[str, Any]:
    """Return ``shown`` when relay did what was asked; fail with what it said otherwise."""
    assert refusal(shown) is None, f"{what} was refused: {json.dumps(dict(shown), default=str)}"
    return dict(shown)


def find_link(value: Any) -> dict[str, Any] | None:
    """Return the first link path (``{requested, state, ...}``) anywhere in ``value``."""
    if isinstance(value, dict):
        mapping = cast(dict[str, Any], value)
        if "requested" in mapping and "state" in mapping and "since" in mapping:
            return mapping
        for item in mapping.values():
            found = find_link(item)
            if found is not None:
                return found
    elif isinstance(value, list):
        for item in cast(list[Any], value):
            found = find_link(item)
            if found is not None:
                return found
    return None


def endpoint_port(view: Mapping[str, Any]) -> int | None:
    """Return a ready service's desktop port, as its endpoint names it."""
    result = cast(dict[str, Any], view.get("result") or {})
    endpoint = cast(dict[str, Any], result.get("endpoint") or view.get("endpoint") or {})
    ports = cast(list[dict[str, Any]], endpoint.get("ports") or [])
    return int(ports[0]["port"]) if ports and ports[0].get("port") else None


async def call_text(client: Client[Any], tool: str, arguments: Mapping[str, Any]) -> str:
    """Return the text a tool call shows the person."""
    result = await client.call_tool(tool, dict(arguments), raise_on_error=False)
    return "\n".join(str(getattr(part, "text", "")) for part in result.content)


async def card(client: Client[Any], operation_id: str) -> dict[str, Any]:
    """Read a job's card as the resource the host follows, without a new look at the site."""
    contents = await client.read_resource(f"relay://jobs/{operation_id}")
    text = "".join(str(getattr(part, "text", "")) for part in contents)
    return cast(dict[str, Any], json.loads(text))


# --- waiting --------------------------------------------------------------------------


async def until[T](
    probe: Callable[[], Awaitable[T | None]], *, what: str, timeout_s: float, every_s: float = 3.0
) -> T:
    """Call ``probe`` until it returns a value; fail with ``what`` when ``timeout_s`` passes."""
    deadline = time.monotonic() + timeout_s
    while True:
        found = await probe()
        if found is not None:
            return found
        if time.monotonic() > deadline:
            pytest.fail(f"after {timeout_s:g} s, still waiting for {what}")
        await asyncio.sleep(every_s)


def eventually(check: Callable[[], bool], *, what: str, timeout_s: float = 30.0) -> None:
    """Wait for ``check`` from plain code; fail with ``what`` when it never holds."""
    deadline = time.monotonic() + timeout_s
    while not check():
        if time.monotonic() > deadline:
            pytest.fail(f"after {timeout_s:g} s, still waiting for {what}")
        time.sleep(0.5)


async def wait_state(
    client: Client[Any], operation_id: str, states: tuple[str, ...], *, timeout_s: float = 600
) -> dict[str, Any]:
    """Look at a job until its state is one of ``states``; return the view that said so."""

    async def look() -> dict[str, Any] | None:
        view = await call(client, "describe", {"job": operation_id})
        assert refusal(view) is None, view
        return view if view.get("state") in states else None

    return await until(
        look, what=f"{operation_id} to be {' or '.join(states)}", timeout_s=timeout_s
    )


# --- asks, answered on their pages ---------------------------------------------------


def _page(url: str, action: str | None = None) -> str:
    """GET an ask's page and, with an action, post its form the way a browser does."""
    with httpx.Client(timeout=30) as http:
        got = http.get(url)
        if action is None or got.status_code != 200 or "name='csrf'" not in got.text:
            return got.text
        fields = dict(re.findall(r"type='hidden' name='([^']+)' value='([^']*)'", got.text))
        # A browser sends the checked radio: the recommended choice.
        fields.update(re.findall(r"type='radio' name='([^']+)' value='([^']*)' checked", got.text))
        token = re.search(r"name='t' value='([^']+)'", got.text)
        csrf = re.search(r"name='csrf' value='([^']+)'", got.text)
        assert token is not None and csrf is not None, got.text
        form = {**fields, "t": token.group(1), "csrf": csrf.group(1), "action": action}
        posted = http.post(url.split("?", 1)[0], data=form)
        assert posted.status_code < 400, posted.text
        return posted.text


async def answer(asks: list[dict[str, Any]]) -> None:
    """Answer each ask on its page as a person would: start a sign-in, accept an approval."""
    for ask in asks:
        url = ask.get("page")
        if not url:
            continue
        if ask.get("kind") != "url":
            await asyncio.to_thread(_page, str(url), "accept")
            continue
        await asyncio.to_thread(_page, str(url), "start")

        async def settled(page: str = str(url)) -> bool | None:
            text = await asyncio.to_thread(_page, page)
            return True if "Waiting for the site" not in text else None

        await until(settled, what=f"the sign-in on {url} to end", timeout_s=600, every_s=2)


async def settle(client: Client[Any], started: dict[str, Any]) -> dict[str, Any]:
    """Answer a run's asks and resume it until relay stops asking."""
    for _ in range(6):
        operation = operation_of(started)
        if reason(started) not in ASKING or not asks_of(started) or operation is None:
            return started
        await answer(asks_of(started))
        started = await call(client, "run", {"resume": operation, "wait_s": 5})
    return started


SIGN_IN_RUN: dict[str, Any] = {
    "package": {
        "name": STEP,
        "version": "0",
        "sha256": "0" * 64,
        "parameters": {"say": "signed in"},
    },
    "attributes": {"duration": 60},
}
"""The run that brings the sign-in page: a package pinned as a person pins one.

A run asks for the person's sign-in on its page. One whose package is pinned asks
before relay lists the site's packages, which needs the sign-in first; it is
cancelled once the person has signed in, since it only led to the page. When relay
already knows the site's packages it names the pin to use instead.
"""


async def sign_in(client: Client[Any], site: str) -> None:
    """Sign in to ``site`` on the page a run asks on, unless relay already reaches it."""
    look = {"site": site, "command": ["hostname"]}
    # exec_read needs no directory on the site, which a fresh run directory lacks.
    probe = await call(client, "exec_read", look)
    if reason(probe) != "needs_sign_in":
        accepted(probe, "the first look at the site")
        return
    started = await call(client, "run", {"site": site, "spec": SIGN_IN_RUN, "wait_s": 1})
    refusal = cast(dict[str, Any], started.get("refusal") or {})
    data = cast(dict[str, Any], refusal.get("data") or {})
    candidates = cast(list[dict[str, Any]], data.get("candidates") or [])
    if reason(started) == "invalid_spec" and candidates:
        # Relay remembers the site's packages from an earlier session: pin the one it names.
        pinned = {**SIGN_IN_RUN["package"], **candidates[0]}
        spec = {**SIGN_IN_RUN, "package": pinned}
        started = await call(client, "run", {"site": site, "spec": spec, "wait_s": 1})
    operation = operation_of(started)
    assert operation is not None and reason(started) == "needs_sign_in", started
    pages: list[str] = []
    try:
        for _ in range(6):
            asks = [ask for ask in asks_of(started) if ask.get("kind") == "url"]
            if not asks:
                break
            await answer(asks)
            pages += [await asyncio.to_thread(_page, str(ask["page"])) for ask in asks]
            probe = await call(client, "exec_read", look)
            if reason(probe) != "needs_sign_in":
                break
            started = await call(client, "run", {"resume": operation, "wait_s": 5})
    finally:
        with contextlib.suppress(Exception):
            await call(client, "run", {"cancel": operation})
    probe = await call(client, "exec_read", look)
    if reason(probe) == "needs_sign_in":
        shown = "\n---\n".join(re.sub(r"<[^>]+>", " ", page)[-1500:] for page in pages)
        pytest.fail(f"still not signed in to {site}: {probe}\nits sign-in pages:\n{shown}")
    accepted(probe, "a look after the sign-in")


async def serve_ready(
    client: Client[Any], site: str, spec: Mapping[str, Any], *, timeout_s: float = 600
) -> tuple[str, int]:
    """Start a service and wait until it serves; return its operation and desktop port."""
    started = await call(client, "serve", {"site": site, "spec": dict(spec), "wait_s": 30})
    for _ in range(6):
        if reason(started) not in ASKING or not asks_of(started):
            break
        await answer(asks_of(started))
        operation = operation_of(started)
        assert operation is not None, started
        started = await call(client, "serve", {"service": operation, "wait_s": 30})
    accepted(started, "the serve")
    operation = operation_of(started)
    assert operation is not None, started

    async def serving() -> tuple[str, int] | None:
        view = accepted(await call(client, "describe", {"job": operation}), "describe")
        assert view.get("state") not in FINAL_STATES, view
        port = endpoint_port(view)
        return (operation, port) if port is not None and fetch(port) is not None else None

    return await until(serving, what=f"service {operation} to serve", timeout_s=timeout_s)


def fetch(port: int) -> str | None:
    """Return the page the desktop port serves, or None when nothing answers there."""
    try:
        with httpx.Client(timeout=10) as http:
            got = http.get(f"http://127.0.0.1:{port}/")
    except httpx.HTTPError:
        return None
    return got.text if got.status_code == 200 else None


def port_free(port: int) -> bool:
    """Return whether nothing listens on loopback ``port``, read as relay reads it.

    A plain bind is no such check on Linux: it is refused for about a minute while
    a connection the forward closed first (it passes the page's close on) sits in
    TIME_WAIT on the port, though nothing listens there and relay binds it again at once.
    """
    from clio_relay.serve.forward_exit import port_bound

    return not port_bound(port)


# --- processes on this computer ------------------------------------------------------


@dataclass(frozen=True)
class Row:
    pid: int
    parent: int | None
    cmdline: str


def table() -> list[Row]:
    """Read this computer's process table: ``/proc`` on Linux, relay's reader elsewhere."""
    if not sys.platform.startswith("linux"):
        from clio_relay import processes

        snap = processes.snapshot()
        assert snap.skipped_reason is None, snap.skipped_reason
        return [Row(rec.pid, rec.parent_pid, rec.cmdline) for rec in snap.records]
    rows: list[Row] = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
            stat = (entry / "stat").read_text()
        except OSError:
            continue
        parent = int(stat.rsplit(")", 1)[1].split()[1])
        rows.append(Row(int(entry.name), parent, raw.replace(b"\0", b" ").decode(errors="replace")))
    return rows


def alive(pid: int) -> bool:
    """Whether ``pid`` still runs and is not a zombie."""
    if sys.platform.startswith("linux"):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
        except OSError:
            return False
        return stat.rsplit(")", 1)[1].split()[0] != "Z"
    return any(row.pid == pid for row in table())


def hard_kill(pid: int) -> None:
    """Kill ``pid`` the way a crash ends a process: no handler runs."""
    with contextlib.suppress(ProcessLookupError):
        os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))


def visitors_of(parent: int) -> list[int]:
    """Return the frp visitors ``parent`` started: the worker link's desktop end."""
    return [row.pid for row in table() if row.parent == parent and VISITOR_MODULE in row.cmdline]


def forward_marker(home: RelayHome, operation_id: str, port: int, mode: str) -> str:
    """What a service's desktop forward holds in its command line, as relay tells it."""
    if mode == "frp":
        return str(home.state_dir / "serve" / "forwards" / operation_id)
    return f"127.0.0.1:{port}:127.0.0.1"


def forwards_with(marker: str) -> list[int]:
    """Return relay's forward processes (frp visitor or ssh forwarder) holding ``marker``."""
    return [
        row.pid
        for row in table()
        if marker in row.cmdline
        and (VISITOR_MODULE in row.cmdline or FORWARDER_MODULE in row.cmdline)
    ]


def serve_pid(home: RelayHome) -> int:
    """Return the pid of the ``clio-relay serve`` this test started in ``home``."""
    mine = os.getpid()
    found: list[int] = []
    for row in table():
        words = row.cmdline.split()
        if row.parent != mine or not words or words[-1] != "serve":
            continue
        if sys.platform.startswith("linux"):
            try:
                environ = Path(f"/proc/{row.pid}/environ").read_bytes().split(b"\0")
            except OSError:
                continue
            if f"CLIO_RELAY_STATE_DIR={home.state_dir}".encode() not in environ:
                continue
        found.append(row.pid)
    assert len(found) == 1, f"expected one relay serve for {home.root}, found {found}"
    return found[0]


@contextlib.contextmanager
def sleeper() -> Generator[subprocess.Popen[bytes]]:
    """A harmless process of this test's own: the stranger a reused pid would name."""
    process = subprocess.Popen(  # noqa: S603 - this interpreter, a fixed script
        [sys.executable, "-c", "import time; time.sleep(600)"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        yield process
    finally:
        process.kill()
        process.wait(timeout=30)


def record_forward_pid(home: RelayHome, operation_id: str, pid: int) -> int | None:
    """Put ``pid`` where relay records a service's forward; return the pid it replaced.

    That is the plan relay keeps for the service, ``<state>/serve/plans/<op>.json``:
    the record a relay that crashed leaves for the next one to stop.
    """
    path = home.state_dir / "serve" / "plans" / f"{operation_id}.json"
    plan = cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))
    before = plan.get("forward_pid")
    plan["forward_pid"] = pid
    path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
    return int(before) if isinstance(before, int) else None


def plan_mode(home: RelayHome, operation_id: str) -> str:
    path = home.state_dir / "serve" / "plans" / f"{operation_id}.json"
    return str(json.loads(path.read_text(encoding="utf-8"))["mode"])


@dataclass
class Crashable:
    """A relay session the test can end the way a crash does."""

    client: Client[Any]
    pid: int
    crashed: bool = False

    def crash(self) -> None:
        hard_kill(self.pid)
        eventually(lambda: not alive(self.pid), what=f"relay {self.pid} to die")
        self.crashed = True


@asynccontextmanager
async def crashable_session(home: RelayHome) -> AsyncGenerator[Crashable]:
    """:func:`relay_session`, with the serve process's pid so the test can kill it hard."""
    stack = AsyncExitStack()
    client = await stack.enter_async_context(relay_session(home))
    session: Crashable | None = None
    try:
        await client.list_tools()
        session = Crashable(client, serve_pid(home))
        yield session
    finally:
        if session is not None and session.crashed:
            # The server is gone; closing its transport may only complain about that.
            with contextlib.suppress(Exception):
                await stack.aclose()
        else:
            await stack.aclose()


# --- the fixture sites ---------------------------------------------------------------


def site_shell(fx: Mapping[str, str], host: str, script: str, *, check: bool = True) -> str:
    """Run ``script`` on a fixture site over its ssh config; return what it printed."""
    done = subprocess.run(  # noqa: S603 - the fixtures' own ssh config
        ["ssh", "-F", fx["FX_SSH_CONFIG"], "-o", "BatchMode=yes", host, script],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if check and done.returncode != 0:
        raise AssertionError(f"{host}: {script!r} exited {done.returncode}:\n{done.stderr}")
    return done.stdout


def fixture_container(site: str) -> str:
    return f"{FIXTURE_PREFIX}-{site}"


def docker(*args: str) -> str:
    """Run ``docker`` on the fixture containers."""
    done = subprocess.run(  # noqa: S603 - docker, on the fixtures' own containers
        ["docker", *args], capture_output=True, text=True, timeout=180, check=False
    )
    assert done.returncode == 0, f"docker {' '.join(args)}: {done.stderr}"
    return done.stdout


@contextlib.contextmanager
def rendezvous_down() -> Generator[Callable[[], None]]:
    """Stop the rendezvous host's container; yield a function that starts it again.

    It is started again on the way out whatever happens, so one test never
    leaves the next one without its rendezvous host.
    """
    name = fixture_container("frps")
    docker("stop", "--time", "2", name)
    started = False

    def bring_back() -> None:
        nonlocal started
        if not started:
            docker("start", name)
            started = True

    try:
        yield bring_back
    finally:
        bring_back()


def worker_config(fx: Mapping[str, str], remote_dir: str) -> dict[str, Any]:
    """The worker site's config: the CI job's, on its own remote dir.

    It sets no ``link_mode``: the config names the fixtures' rendezvous host, so the
    link is stcp by the site's own facts, and J3 checks the link it got.

    ``RELAY_TEST_WORKER_CONFIG`` is what ``scripts/ares/fixtures_worker_config.py``
    wrote for the wheel CI built; a journey without it fails, as one without the
    fixture sites does.
    """
    named = os.environ.get("RELAY_TEST_WORKER_CONFIG")
    if not named or not Path(named).is_file():
        pytest.fail(
            "no worker config: build the wheel, then run scripts/ares/fixtures_worker_config.py "
            "FIXTURES_ENV WHEEL OUT and set RELAY_TEST_WORKER_CONFIG=OUT"
        )
    config = cast(dict[str, Any], json.loads(Path(named).read_text(encoding="utf-8")))
    assert config.get("ssh_config_file") == fx["FX_SSH_CONFIG"], "worker config is for other sites"
    return {**config, "remote_dir": remote_dir, "idle_exit_s": 3600}
