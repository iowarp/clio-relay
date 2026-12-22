"""A canary secret goes through each secret path relay has, then shows up nowhere.

Each test puts a fresh, recognisable canary through one path, using relay's own
code, and then sweeps everything relay showed or wrote:

- every file under relay's configuration and state directories, names included;
- every log record relay emitted, at DEBUG;
- every MCP result, both structured and content, and every elicitation;
- every ask page's HTML and every response to a form post;
- the output of every relay process the test started.

The canary may appear only where relay stores it by design. Each such place is
named in the test, and the sweep checks that it holds the canary and is private
(0600).

- **The keyring entry.** With ``CLIO_RELAY_KEYRING=file`` this is
  ``<config_dir>/credentials.json``. It holds a cloud key the person typed (the
  sky path).
- **The worker's ``run/settings.json``.** This lives on the site and holds the
  bearer token placement gave it.
- **The grant file.** The host writes it, outside relay's home, and relay only
  reads it (the identity path).

Some places receive the secret on purpose, and the sweep doesn't scan them:

- ssh, through the askpass helper's stdout;
- Tapis's token endpoint, which receives the client key;
- SkyPilot's process environment, which receives the cloud key.

Two parts can run only against the Docker fixture sites:

- A real sshd asking for a password (fx-pass) or a one-time code (fx-otp). Here,
  the askpass helper's stdout stands in for ssh. The prompts, the page and the
  helper are relay's real code.
- Relay's side of a worker link: ``worker-link.json`` and ``WorkerConnection``
  over ssh or frp (the fx-worker site). Here, the site's worker runs for real
  with its bearer token, and the test calls it the way relay does.
"""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import secrets
import stat
import subprocess
import sys
import time
from base64 import b64decode
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

import httpx
import pytest
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult
from typer.testing import CliRunner

from clio_relay import cli, identity
from clio_relay.adapters.base import SignInNeed
from clio_relay.adapters.hooks import Ask
from clio_relay.adapters.sky import FAKE_SKY_PATH
from clio_relay.asks import askpass
from clio_relay.asks.provider import RelayAskProvider
from clio_relay.identity.store import FILE_NAME, TokenStore
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.session_api import OWNER_SESSION_ID_HEADER, SESSION_GENERATION_ID_HEADER
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface.server import RelayServer, create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths
from clio_relay.testing.packages import PACKAGE_JOB
from tests.fixtures.tapis_stub import TapisStub
from tests.fixtures.tapis_stub.support import CLIENT_ID, USERNAME, seed_host, tapis_config

pytestmark = pytest.mark.release_platform("posix")

_HIDDEN = re.compile(r"<input type='hidden' name='([a-z_]+)' value='([^']*)'>")
_TACC_CODE = re.compile(r"enter the code ([A-Z0-9-]+)")
SKY_KEY = "aws-access-key-id"


def _canary(path: str) -> str:
    return f"canary-{path}-{secrets.token_hex(16)}"


def _eventually[T](check: Callable[[], T | None], what: str, limit_s: float = 60.0) -> T:
    deadline = time.monotonic() + limit_s
    while True:
        found = check()
        if found is not None and found is not False:
            return found
        if time.monotonic() > deadline:
            raise AssertionError(f"never saw {what}")
        time.sleep(0.05)


def _text(value: object) -> str:
    return value if isinstance(value, str) else json.dumps(value, default=str)


class Sweep:
    """Everything relay showed or wrote, by where it was seen."""

    def __init__(self) -> None:
        self.places: dict[str, str] = {}

    def add(self, where: str, value: object) -> None:
        self.places[f"{where} [{len(self.places)}]"] = _text(value)

    def result(self, where: str, result: Any) -> None:
        """An MCP tool result: what the model reads and what a client reads."""
        self.add(f"{where} structured", result.structured_content)
        self.add(f"{where} content", [str(item) for item in result.content])
        self.add(f"{where} meta", getattr(result, "meta", None))

    def files(self, root: Path, designed: Mapping[Path, str] | None = None) -> None:
        """Every file under ``root``, its name too, except the designed stores."""
        kept = designed or {}
        for path in sorted(root.rglob("*")):
            self.add(f"a file name under {root}", str(path.relative_to(root)))
            if path.is_file() and path not in kept:
                self.add(f"file {path}", path.read_bytes().decode("utf-8", errors="replace"))

    def clean(self, canary: str) -> None:
        assert self.places, "the sweep saw nothing"
        for where, text in self.places.items():
            assert canary not in text, f"the canary reached {where}"


def _designed_store(path: Path, canary: str, why: str) -> None:
    """The one place the canary may be: it is there, and only its owner can read it."""
    assert path.is_file(), f"{why}: {path} is missing"
    assert canary in path.read_text(encoding="utf-8"), f"{why}: {path} lacks the canary"
    mode = stat.S_IMODE(path.stat().st_mode)
    assert mode & 0o077 == 0, f"{why}: {path} is mode {oct(mode)}, not private"


class Browser:
    """Relay's ask page, as a browser sees it; every page and response goes in the sweep."""

    def __init__(self, sweep: Sweep) -> None:
        self.sweep = sweep
        self.http = httpx.Client(timeout=30)

    def get(self, url: str) -> str:
        page = self.http.get(url)
        self.sweep.add(f"the page {page.status_code}", page.text)
        return page.text

    def submit(
        self, url: str, action: str, value: str | None = None, extra: dict[str, str] | None = None
    ) -> int:
        """Post the page's form the way a browser does: every hidden field, and an Origin."""
        page = self.get(url)
        form = {name: html.unescape(found) for name, found in _HIDDEN.findall(page)}
        assert "t" in form and "csrf" in form, page
        form["action"] = action
        if value is not None:
            form["value"] = value
        form.update(extra or {})
        parts = urlsplit(url)
        posted = self.http.post(
            url.split("?", 1)[0],
            data=form,
            headers={
                "Origin": f"{parts.scheme}://{parts.netloc}",
                "Sec-Fetch-Site": "same-origin",
            },
        )
        self.sweep.add(f"the page's answer {posted.status_code}", posted.text)
        self.get(url)
        return posted.status_code

    def close(self) -> None:
        self.http.close()


@pytest.fixture
def canary_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[RelayPaths]:
    """A fresh relay home, with relay's secrets kept in its private file, not the keyring."""
    home = tmp_path / "home"
    paths = RelayPaths(config_dir=home / "config", state_dir=home / "state")
    for key in list(os.environ):
        if key.startswith(
            (
                "CLIO_RELAY_GRANT_FILE_",
                "CLIO_RELAY_GLOBUS_",
                "CLIO_RELAY_GITHUB_",
                "CLIO_RELAY_TACC_",
            )
        ):
            monkeypatch.delenv(key)
    for key in ("CLIO_RELAY_PUBLIC_URL", "CLIO_RELAY_OPERATOR_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("CLIO_RELAY_KEYRING", "file")
    monkeypatch.setenv("CLIO_RELAY_CONFIG_DIR", str(paths.config_dir))
    monkeypatch.setenv("CLIO_RELAY_STATE_DIR", str(paths.state_dir))
    broker = askpass.broker()
    listeners = list(broker._listeners)  # pyright: ignore[reportPrivateUsage]
    identity.use(None)
    yield paths
    identity.use(None)
    broker._listeners[:] = listeners  # pyright: ignore[reportPrivateUsage]


def _add_site(paths: RelayPaths, values: dict[str, Any]) -> None:
    SiteStore(paths.sites_file).add(SiteEntry.model_validate(values))


def _fixture_site(paths: RelayPaths, site_id: str) -> None:
    _add_site(
        paths,
        {
            "id": site_id,
            "adapter": "fixture",
            "config": {"queue_s": 0.2, "run_s": 0.3},
            "policy": "open",
            "spend": {"ask": "never"},
        },
    )


def _provider(service: RelayService) -> RelayAskProvider:
    provider = service.ask_provider
    assert isinstance(provider, RelayAskProvider)
    return provider


def _helper(env: dict[str, str], prompt: str) -> subprocess.CompletedProcess[str]:
    """Relay's ``SSH_ASKPASS`` program, run the way ssh runs it."""
    return subprocess.run(
        [sys.executable, "-m", "clio_relay.asks.askpass", prompt],
        env={**os.environ, **env},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


def _asks(service: RelayService) -> list[dict[str, Any]]:
    return [ask.model_dump(mode="json") for ask in service.asks.all()]


def _structured(result: Any) -> dict[str, Any]:
    structured = result.structured_content
    assert isinstance(structured, dict), result
    return cast(dict[str, Any], structured)


# The askpass password


@pytest.mark.asyncio
async def test_an_askpass_password(
    canary_home: RelayPaths, caplog: pytest.LogCaptureFixture
) -> None:
    """ssh asks for a password; the person types it on relay's page; only ssh gets it."""
    caplog.set_level(logging.DEBUG)
    canary = _canary("password")
    sweep = Sweep()
    browser = Browser(sweep)
    _fixture_site(canary_home, "pw")
    service = RelayService(canary_home)
    try:
        provider = _provider(service)
        provider.start_background()
        env = askpass.environment(
            site="pw", operation_id="op-canary", state_dir=canary_home.state_dir
        )
        running = asyncio.create_task(asyncio.to_thread(_helper, env, "Password: "))

        def prompt_ask() -> Ask | None:
            for ask in service.asks.all():
                if ask.site == "pw" and ask.binding.get("mode") == "prompt":
                    return ask if ask.state == "pending" else None
            return None

        ask = await asyncio.to_thread(_eventually, prompt_ask, "the password's ask")
        url = provider.page_address(ask)
        assert url is not None
        page = await asyncio.to_thread(browser.get, url)
        prompt_id = {name: html.unescape(v) for name, v in _HIDDEN.findall(page)}["prompt_id"]
        await asyncio.to_thread(browser.submit, url, "prompt", canary, {"prompt_id": prompt_id})
        done = await running
        # The helper's stdout is ssh's stdin for the password: its one designed recipient.
        assert done.returncode == 0 and done.stdout == f"{canary}\n", done.stderr
        sweep.add("the askpass helper's stderr", done.stderr)
        sweep.add("the asks", _asks(service))
    finally:
        browser.close()
        await service.close()
    sweep.files(canary_home.config_dir)
    sweep.files(canary_home.state_dir)
    sweep.add("relay's log", caplog.text)
    sweep.clean(canary)


# A one-time code


@pytest.mark.asyncio
async def test_a_one_time_code(canary_home: RelayPaths, caplog: pytest.LogCaptureFixture) -> None:
    """A sign-in started on relay's page asks for a code; only the sign-in gets it.

    The sign-in stands in for ssh against fx-otp, which needs the Docker fixture:
    it runs relay's askpass helper exactly as ssh would and keeps what it prints.
    """
    caplog.set_level(logging.DEBUG)
    canary = _canary("otp")
    sweep = Sweep()
    browser = Browser(sweep)
    _fixture_site(canary_home, "otp")
    handed: list[str] = []

    async def sign_in(env: dict[str, str]) -> None:
        done = await asyncio.to_thread(_helper, env, "Verification code: ")
        sweep.add("the askpass helper's stderr", done.stderr)
        if done.returncode != 0:
            raise Refusal(RefusalReason.NEEDS_SIGN_IN, "the code was refused")
        handed.append(done.stdout.strip())

    askpass.register_sign_in("otp", sign_in)
    service = RelayService(canary_home)
    try:
        provider = _provider(service)
        need = SignInNeed(provider="otp-ssh", message="Sign in to otp")
        ask = await provider.url(site=service.site("otp"), operation_id=None, need=need)
        assert ask.binding["mode"] == "askpass"
        url = provider.page_address(ask)
        assert url is not None
        assert await asyncio.to_thread(browser.submit, url, "start") == 303

        def prompt_page() -> str | None:
            text = browser.get(url)
            return text if "prompt_id" in text else None

        page = await asyncio.to_thread(_eventually, prompt_page, "the code's prompt")
        prompt_id = {name: html.unescape(v) for name, v in _HIDDEN.findall(page)}["prompt_id"]
        await asyncio.to_thread(browser.submit, url, "prompt", canary, {"prompt_id": prompt_id})

        def finished() -> Ask | None:
            found = service.asks.get(ask.ask_id)
            return found if found is not None and found.completed_at is not None else None

        await asyncio.to_thread(_eventually, finished, "the sign-in")
        assert handed == [canary]
        sweep.add("the asks", _asks(service))
    finally:
        askpass.register_sign_in("otp", None)
        browser.close()
        await service.close()
    sweep.files(canary_home.config_dir)
    sweep.files(canary_home.state_dir)
    sweep.add("relay's log", caplog.text)
    sweep.clean(canary)


# The Tapis client key


def _sent_key(item: dict[str, Any]) -> str | None:
    """The client key one token request carried, in its body or its Basic auth."""
    auth = str(cast(dict[str, Any], item["headers"]).get("authorization", ""))
    if auth.lower().startswith("basic "):
        return b64decode(auth.split(" ", 1)[1]).decode().partition(":")[2]
    body = json.loads(item["body"] or "{}")
    key = body.get("client_key")
    return key if isinstance(key, str) else None


def test_the_tapis_client_key(
    canary_home: RelayPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Relay sends TACC's client key to the token endpoint to refresh, and nowhere else."""
    caplog.set_level(logging.DEBUG)
    canary = _canary("tapis")
    sweep = Sweep()
    monkeypatch.setenv("CLIO_RELAY_TACC_CLIENT_ID", CLIENT_ID)
    monkeypatch.setenv("CLIO_RELAY_TACC_CLIENT_KEY", canary)
    with TapisStub() as stub:
        # An access token shorter than relay's refresh margin: each use refreshes it.
        monkeypatch.setattr(stub.state, "access_ttl_s", 60)
        seed_host(stub, "tp", tmp_path / "tapis-site")
        _add_site(
            canary_home,
            {
                "id": "tp",
                "adapter": "tapis",
                "identity": "tacc",
                "config": tapis_config(stub),
                "policy": "open",
                "spend": {"ask": "never"},
            },
        )

        async def person(message: str, response_type: Any, params: Any, context: Any) -> Any:
            sweep.add("an elicitation", [message, params.model_dump(mode="json", by_alias=True)])
            code = _TACC_CODE.search(message)
            if code is None:
                # The signed-in run reached the site and asks to set up JARVIS there: not
                # this test's business, so the person says no.
                assert "Set up JARVIS" in message, message
                return ElicitResult(action="decline", content=None)
            assert stub.state.approve(code.group(1), USERNAME)
            return ElicitResult(action="accept", content=None)

        async def scenario() -> None:
            async with Client(
                create_server(canary_home), mode="legacy", elicitation_handler=person
            ) as client:
                for _ in range(2):
                    ran = await client.call_tool(
                        "run",
                        {"site": "tp", "spec": PACKAGE_JOB, "wait_s": 300},
                        raise_on_error=False,
                    )
                    sweep.result("run", ran)
                    # Signed in, the run reached the site, which asks to set up JARVIS.
                    assert "Set up JARVIS" in json.dumps(ran.structured_content), ran
                sweep.result("describe", await client.call_tool("describe", {"site": "tp"}))

        asyncio.run(scenario())
        refreshes = [
            item
            for item in stub.state.requests_to("/v3/oauth2/tokens", "POST")
            if json.loads(item["body"] or "{}").get("grant_type") == "refresh_token"
        ]
    assert refreshes, "relay never refreshed, so the client key never left it"
    assert all(_sent_key(item) == canary for item in refreshes), "Tapis got another key"
    sweep.add("the asks", _asks(RelayService(canary_home)))
    sweep.files(canary_home.config_dir)
    sweep.files(canary_home.state_dir)
    sweep.add("relay's log", caplog.text)
    sweep.clean(canary)


# The Sky token


@pytest.mark.asyncio
async def test_a_cloud_key_typed_for_sky(
    canary_home: RelayPaths, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A cloud key typed on relay's page is kept in relay's store, and SkyPilot is given it.

    Designed store: ``credentials.json`` (0600), since this home keeps its secrets
    in the file and not the keyring.
    """
    caplog.set_level(logging.DEBUG)
    canary = _canary("sky")
    sweep = Sweep()
    browser = Browser(sweep)
    cloud = tmp_path / "fake-sky"
    _add_site(
        canary_home,
        {
            "id": "cloud",
            "adapter": "sky",
            "config": {
                "python": sys.executable,
                "infra": "aws",
                "cpus": "2+",
                "env": {"PYTHONPATH": str(FAKE_SKY_PATH), "FAKE_SKY_ROOT": str(cloud)},
                "credentials": {"provider": "aws", "env": {"AWS_ACCESS_KEY_ID": SKY_KEY}},
            },
            "policy": "open",
            "spend": {"ask": "never"},
        },
    )
    service = RelayService(canary_home)
    try:
        async with Client(RelayServer(service).build(), mode="legacy") as client:
            before = await client.call_tool("describe", {"site": "cloud"})
            sweep.result("describe", before)
            assert "skypilot_version" not in _structured(before)["info"]["facts"], before
            # The person asks to sign in to the site (Compute → Connect) and types the key.
            site = service.site("cloud")
            need = await service.adapter_for(site, "describe").sign_in_offer()
            assert need is not None
            ask = await service.ask_provider.url(site=site, operation_id=None, need=need)
            page = service.ask_provider.page_address(ask)
            assert page is not None, ask
            assert await asyncio.to_thread(browser.submit, page, "secret", canary) in (200, 303)
            after = await client.call_tool("describe", {"site": "cloud"})
            sweep.result("describe", after)
            # SkyPilot answered: relay gave its process the key, which it does only once stored.
            facts = _structured(after)["info"]["facts"]
            assert facts.get("skypilot_version") and "skypilot_error" not in facts, facts
    finally:
        browser.close()
        await service.close()
    assert TokenStore(config_dir=canary_home.config_dir).secret(SKY_KEY) == canary
    store = canary_home.config_dir / FILE_NAME
    _designed_store(store, canary, "the keyring's file")
    sweep.files(canary_home.config_dir, {store: "the keyring's file"})
    sweep.files(canary_home.state_dir)
    # What relay handed the cloud for the job itself: the key is SkyPilot's, not the job's.
    sweep.files(cloud)
    sweep.add("relay's log", caplog.text)
    sweep.clean(canary)


# A worker's bearer token


def test_a_workers_bearer_token(canary_home: RelayPaths, tmp_path: Path) -> None:
    """The site's worker checks the bearer token placement gave it, and never says it.

    Designed store: the worker's ``run/settings.json`` (0600). Relay's own copy,
    ``worker-link.json``, and the call over a real link need the fx-worker fixture.
    """
    canary = _canary("bearer")
    owner = _canary("owner")
    sweep = Sweep()
    site = tmp_path / "site-worker"
    run = site / "run"
    run.mkdir(parents=True)
    settings = run / "settings.json"
    fd = os.open(settings, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(
            {
                "cluster": "canary-site",
                "session_id": "session-canary",
                "generation_id": "generation-1",
                "api_token": canary,
                "session_owner_token": owner,
                "link_mode": "ssh",
            },
            handle,
        )
    out, err = tmp_path / "worker.out", tmp_path / "worker.err"
    with out.open("wb") as stdout, err.open("wb") as stderr:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "clio_relay",
                "worker",
                "site-serve",
                "--state-dir",
                str(site),
                "--idle-exit-s",
                "0",
            ],
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
        )

    def ready() -> str | None:
        found = run / "ready.json"
        return found.read_text(encoding="utf-8") if found.is_file() else None

    try:
        base = f"http://127.0.0.1:{json.loads(_eventually(ready, 'the worker ready'))['port']}"
        session = {
            OWNER_SESSION_ID_HEADER: "session-canary",
            SESSION_GENERATION_ID_HEADER: "generation-1",
        }
        right = {"Authorization": f"Bearer {canary}", **session}
        with httpx.Client(base_url=base, timeout=30) as http:
            calls = {
                "healthz": http.get("/healthz"),
                "status": http.get("/session-status", headers=right),
                "wrong token": http.get(
                    "/session-status", headers={**right, "Authorization": "Bearer wrong"}
                ),
                "wrong session": http.get(
                    "/session-status", headers={**right, OWNER_SESSION_ID_HEADER: "another"}
                ),
                "identity": http.get("/session-identity", params={"nonce": "0" * 64}),
            }
            assert calls["status"].status_code == 200
            assert calls["wrong token"].status_code == 401
            assert calls["wrong session"].status_code == 409
            assert calls["identity"].status_code == 200
            calls["shutdown"] = http.post("/shutdown", headers=right)
            assert calls["shutdown"].status_code == 200
        for name, response in calls.items():
            sweep.add(f"the worker's {name} answer", [dict(response.headers), response.text])
        process.wait(timeout=60)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=30)
    assert json.loads((run / "stopped.json").read_text())["reason"] == "shutdown"
    _designed_store(settings, canary, "the worker's settings")
    sweep.files(site, {settings: "the worker's settings"})
    for root in (canary_home.config_dir, canary_home.state_dir):
        if root.exists():
            sweep.files(root)
    sweep.add("the worker's stdout", out.read_text(errors="replace"))
    sweep.add("the worker's stderr", err.read_text(errors="replace"))
    sweep.clean(canary)
    sweep.clean(owner)


# The identity credential


def _grant(path: Path, token: str) -> None:
    """A Globus grant file, as the host writes it."""
    now = datetime.now(UTC)
    document = {
        "version": 1,
        "provider": "globus",
        "written_at": now.isoformat(),
        "tokens": [
            {
                "resource_server": "transfer.api.globus.org",
                "access_token": token,
                "expires_at": (now + timedelta(hours=1)).isoformat(),
                "scopes": ["urn:globus:auth:scope:transfer.api.globus.org:all"],
            }
        ],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document), encoding="utf-8")
    path.chmod(0o600)


@pytest.mark.asyncio
async def test_an_identity_credential(
    canary_home: RelayPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Relay reads a Globus token from the host's grant file, and never copies it in.

    Designed store: the grant file itself, which the host keeps outside relay's home.
    """
    caplog.set_level(logging.DEBUG)
    canary = _canary("identity")
    sweep = Sweep()
    grant = tmp_path / "host" / "globus.json"
    _grant(grant, canary)
    monkeypatch.setenv("CLIO_RELAY_GRANT_FILE_GLOBUS", str(grant))
    paths = replace(canary_home, grant_files={"globus": grant})
    _fixture_site(paths, "fx")
    _add_site(
        paths,
        {
            "id": "gl",
            "adapter": "fixture",
            "identity": "globus",
            "config": {"queue_s": 0.2, "run_s": 0.3},
            "policy": "open",
            "spend": {"ask": "never"},
        },
    )

    service = RelayService(paths)
    try:
        globus = _provider(service).identities().get("globus")
        assert globus is not None
        token = await globus.token("transfer.api.globus.org")
        assert token is not None and token.access_token.get_secret_value() == canary
        status = await globus.status()
        assert status.state == "signed_in" and status.source == "grant"
        sweep.add("the identity's status", status.model_dump(mode="json"))
        sweep.add("the token's repr", [repr(token), str(token)])
    finally:
        await service.close()

    async with Client(create_server(paths), mode="legacy") as client:
        asked: tuple[dict[str, Any], ...] = ({}, {"site": "gl"})
        for arguments in asked:
            described = await client.call_tool("describe", arguments, raise_on_error=False)
            sweep.result("describe", described)
        ran = await client.call_tool(
            "run",
            {"site": "gl", "spec": PACKAGE_JOB, "wait_s": 60},
            raise_on_error=False,
        )
        sweep.result("run", ran)

    # The CLI runs its own event loop, so it can't be called from this test's loop.
    shown = await asyncio.to_thread(
        CliRunner().invoke,
        cli.app,
        ["asks", "identities"],
        env={
            "CLIO_RELAY_CONFIG_DIR": str(paths.config_dir),
            "CLIO_RELAY_STATE_DIR": str(paths.state_dir),
            "CLIO_RELAY_KEYRING": "file",
            "CLIO_RELAY_GRANT_FILE_GLOBUS": str(grant),
        },
    )
    assert shown.exit_code == 0, shown.output
    listed = cast(list[dict[str, Any]], json.loads(shown.stdout))
    assert any(row.get("provider") == "globus" and row.get("source") == "grant" for row in listed)
    sweep.add("clio-relay asks identities", shown.output)
    # The grant file is the host's and is never copied in: relay's home holds no exception.
    sweep.files(paths.config_dir)
    sweep.files(paths.state_dir)
    sweep.add("relay's log", caplog.text)
    sweep.clean(canary)
