"""Relay's page: what GET shows, what POST accepts, and what it refuses (RL25a, RL28)."""

from __future__ import annotations

import json
import logging
from typing import Any

import httpx
import pytest

from clio_relay.adapters.base import SignInNeed
from clio_relay.adapters.hooks import (
    Ask,
    ask_detail,
    ask_text,
    choice_ask,
    short_ask,
    split_question,
    with_choice_context,
)
from clio_relay.asks.core import origin_ok
from clio_relay.asks.pages import SECURITY_HEADERS, binding_table, choice_context
from clio_relay.asks.provider import base_file, read_base
from clio_relay.jobs.records import OperationState
from clio_relay.jobs.spec import JobSpec
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths

from .conftest import add_site, hidden_fields, origin_of, provider_of, submit

pytestmark = [pytest.mark.release_platform("posix"), pytest.mark.asyncio]

ECHO = JobSpec(executable="echo", arguments=["hello-relay"])


async def _approval(paths: RelayPaths) -> tuple[RelayService, Ask, str]:
    add_site(paths, spend="always")
    service = RelayService(paths)
    record = await service.start_run("fx", ECHO)
    (ask,) = service.outstanding(record)
    url = provider_of(service).page_address(ask)
    assert url is not None
    return service, ask, url


def _state(service: RelayService, ask_id: str) -> Ask:
    found = service.asks.get(ask_id)
    assert found is not None
    return found


async def test_get_shows_the_binding_and_changes_nothing(relay_paths: RelayPaths) -> None:
    service, ask, url = await _approval(relay_paths)
    assert url.startswith("http://127.0.0.1:")
    assert read_base(relay_paths.state_dir) == origin_of(url)
    assert base_file(relay_paths.state_dir).is_file()
    pages = [httpx.get(url, timeout=30) for _ in range(3)]
    assert [item.status_code for item in pages] == [200, 200, 200]
    page = pages[-1]
    for key, value in SECURITY_HEADERS.items():
        assert page.headers[key] == value
    assert ask.binding["spec_digest"] in page.text
    assert ask.operation_id is not None and ask.operation_id in page.text
    assert "Approve" in page.text and "Decline" in page.text
    assert _state(service, ask.ask_id).state == "pending"
    await service.close()


async def test_approve_on_the_page_once(relay_paths: RelayPaths) -> None:
    service, ask, url = await _approval(relay_paths)
    posted = submit(url, "accept")
    assert posted.status_code == 200, posted.text
    stored = _state(service, ask.ask_id)
    assert stored.state == "accepted"
    assert stored.answered_by == "page"
    assert stored.answer == {"action": "accept", "content": {"approve": True}}
    assert ask.operation_id is not None
    advanced = await service.advance(ask.operation_id)
    assert advanced.state == OperationState.QUEUED
    # The address is spent with the answer: it shows what happened, and a replayed form
    # (a refresh after the answer) acts on nothing.
    reopened = httpx.get(url, timeout=30)
    assert reopened.status_code == 200
    assert "Approved" in reopened.text and "<form" not in reopened.text
    replay = httpx.post(
        url.split("?", 1)[0],
        data={"t": url.split("t=", 1)[1], "csrf": "x", "action": "decline"},
        timeout=30,
    )
    assert replay.status_code == 200
    assert "Approved" in replay.text and "<form" not in replay.text
    assert _state(service, ask.ask_id).state == "accepted"
    done = await service.wait(ask.operation_id, 60, poll_s=0.1)
    assert done.state == OperationState.COMPLETED
    await service.close()


async def test_post_needs_the_form_token(relay_paths: RelayPaths) -> None:
    service, ask, url = await _approval(relay_paths)
    target = url.split("?", 1)[0]
    token = url.split("t=", 1)[1]
    origin = {"Origin": origin_of(url)}
    for form in (
        {"t": token, "action": "accept"},
        {"t": token, "csrf": "0" * 64, "action": "accept"},
        {"t": "wrong", "csrf": "0" * 64, "action": "accept"},
    ):
        assert httpx.post(target, data=form, headers=origin, timeout=30).status_code == 404
    assert _state(service, ask.ask_id).state == "pending"
    await service.close()


@pytest.mark.parametrize(
    "headers",
    [
        {"Origin": "http://evil.example"},
        {"Origin": "null"},
        {"Sec-Fetch-Site": "cross-site"},
        {"Origin": "", "Referer": "http://evil.example/page"},
    ],
)
async def test_cross_site_posts_are_refused(
    relay_paths: RelayPaths, headers: dict[str, str]
) -> None:
    service, ask, url = await _approval(relay_paths)
    posted = submit(url, "accept", headers=headers)
    assert posted.status_code == 403
    assert _state(service, ask.ask_id).state == "pending"
    await service.close()


@pytest.mark.parametrize(
    ("host", "origin", "status"),
    [
        ("127.0.0.1:60076", "http://127.0.0.1:60076", 200),
        ("localhost:60076", "http://localhost:60076", 200),
        ("[::1]:60076", "http://[::1]:60076", 200),
        ("127.0.0.1:60076", "http://127.0.0.1:60077", 403),
        ("evil.example:60076", "http://evil.example:60076", 403),
    ],
)
async def test_a_page_served_on_another_loopback_port_accepts_its_own_origin(
    relay_paths: RelayPaths, host: str, origin: str, status: int
) -> None:
    # A fence or a port forward serves the page on a host port relay did not bind.
    service, ask, url = await _approval(relay_paths)
    posted = submit(url, "accept", headers={"Host": host, "Origin": origin})
    assert posted.status_code == status, posted.text
    assert _state(service, ask.ask_id).state == ("accepted" if status == 200 else "pending")
    await service.close()


async def test_origin_rule() -> None:
    allowed = {"http://127.0.0.1:5000"}
    assert origin_ok({"origin": "http://127.0.0.1:5000"}, allowed)
    assert origin_ok({"referer": "http://127.0.0.1:5000/relay/asks/x"}, allowed)
    assert origin_ok({"sec-fetch-site": "same-origin"}, allowed)
    # No browser headers at all: a script holding the page's tokens, not a forged form.
    assert origin_ok({}, allowed)
    assert not origin_ok({"origin": "http://127.0.0.1:5001"}, allowed)
    assert not origin_ok({"origin": "null"}, allowed)
    assert not origin_ok({"sec-fetch-site": "same-site"}, allowed)


async def test_expired_address_keeps_the_ask(relay_paths: RelayPaths) -> None:
    add_site(relay_paths, spend="always")
    service = RelayService(relay_paths)
    record = await service.start_run("fx", ECHO)
    (ask,) = service.outstanding(record)
    provider = provider_of(service)
    provider.tokens.ttl_s = -1.0
    old = provider.page_address(ask)
    assert old is not None
    page = httpx.get(old, timeout=30)
    assert page.status_code == 410
    assert f"clio-relay asks page {ask.ask_id}" in page.text
    provider.tokens.ttl_s = 3600.0
    fresh = provider.page_address(ask)
    assert fresh is not None and fresh != old
    assert submit(fresh, "accept").status_code == 200
    assert _state(service, ask.ask_id).state == "accepted"
    await service.close()


@pytest.mark.parametrize("field", ["op", "bd"])
async def test_a_form_for_something_else_is_refused(relay_paths: RelayPaths, field: str) -> None:
    service, ask, url = await _approval(relay_paths)
    posted = submit(url, "accept", extra={field: "something-else"})
    assert posted.status_code == 409
    assert _state(service, ask.ask_id).state == "pending"
    await service.close()


@pytest.mark.parametrize("change", ["spec_digest", "charge", "state"])
async def test_approval_is_bound_to_the_job_and_charge(
    relay_paths: RelayPaths, change: str
) -> None:
    service, ask, url = await _approval(relay_paths)
    assert ask.operation_id is not None
    page = httpx.get(url, timeout=30)
    with service.operations.locked(ask.operation_id):
        record = service.operation(ask.operation_id)
        if change == "spec_digest":
            record.spec_digest = "0" * 64
        elif change == "charge":
            charge: dict[str, Any] = dict((record.result or {}).get("charge") or {})
            charge["node_hours"] = 9999
            record.result = {**(record.result or {}), "charge": charge}
        else:
            record.move(OperationState.CANCELLED)
        service.operations.put(ask.operation_id, record)
    form = hidden_fields(page.text) | {"action": "accept"}
    posted = httpx.post(
        url.split("?", 1)[0], data=form, headers={"Origin": origin_of(url)}, timeout=30
    )
    assert posted.status_code == 409
    assert "Nothing was approved" in posted.text
    assert _state(service, ask.ask_id).state == "pending"
    await service.close()


async def test_tampered_ask_binding_is_refused(relay_paths: RelayPaths) -> None:
    service, ask, url = await _approval(relay_paths)
    page = httpx.get(url, timeout=30)
    with service.asks.locked(ask.ask_id):
        stored = _state(service, ask.ask_id)
        stored.binding = {**stored.binding, "site": "elsewhere"}
        service.asks.put(ask.ask_id, stored)
    form = hidden_fields(page.text) | {"action": "accept"}
    form.pop("bd")
    posted = httpx.post(
        url.split("?", 1)[0], data=form, headers={"Origin": origin_of(url)}, timeout=30
    )
    assert posted.status_code == 409
    assert _state(service, ask.ask_id).state == "pending"
    await service.close()


async def test_decline_on_the_page_cancels(relay_paths: RelayPaths) -> None:
    service, ask, url = await _approval(relay_paths)
    assert submit(url, "decline").status_code == 200
    assert _state(service, ask.ask_id).state == "declined"
    reopened = httpx.get(url, timeout=30)
    assert reopened.status_code == 200
    assert "Declined. The work will not go ahead." in reopened.text and "<form" not in reopened.text
    assert ask.operation_id is not None
    final = await service.advance(ask.operation_id)
    assert final.state == OperationState.CANCELLED
    assert final.handle is None
    await service.close()


async def test_choose_on_the_page(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)
    service = RelayService(relay_paths)
    provider = provider_of(service)
    ask = await provider.choose(
        site=service.site("fx"),
        operation_id=None,
        message="Which queue?",
        field_name="queue",
        options=["debug", "batch"],
    )
    url = provider.page_address(ask)
    assert url is not None
    page = httpx.get(url, timeout=30)
    assert "value='debug'" in page.text and "value='batch'" in page.text
    assert submit(url, "accept", "gpu").status_code == 400
    assert _state(service, ask.ask_id).state == "pending"
    assert submit(url, "accept", "batch").status_code == 200
    stored = _state(service, ask.ask_id)
    assert stored.answer == {"action": "accept", "content": {"queue": "batch"}}
    await service.close()


async def test_an_external_sign_in_points_at_the_site(relay_paths: RelayPaths) -> None:
    site = add_site(relay_paths)
    service = RelayService(relay_paths)
    provider = provider_of(service)
    need = SignInNeed(provider="site-sso", message="Sign in", url="https://sso.example/login")
    ask = await provider.url(site=site, operation_id=None, need=need)
    assert ask.url == "https://sso.example/login"
    assert ask.listen_url is None
    assert ask.binding["mode"] == "external"
    assert provider.page_address(ask) == "https://sso.example/login"
    await service.close()


async def test_relays_own_page_is_stored_as_its_listen_address(relay_paths: RelayPaths) -> None:
    site = add_site(relay_paths)
    service = RelayService(relay_paths)
    provider = provider_of(service)
    need = SignInNeed(provider="keyring:cloud-key", message="Relay needs the cloud key")
    ask = await provider.url(site=site, operation_id=None, need=need)
    stored = json.loads(
        (relay_paths.state_dir / "asks" / f"{ask.ask_id}.json").read_text(encoding="utf-8")
    )
    assert stored["url"] is None and stored["listen_url"] == ask.listen_url
    assert ask.listen_url is not None and provider.page_address(ask) == ask.listen_url
    pages = json.loads(base_file(relay_paths.state_dir).read_text(encoding="utf-8"))
    assert "base" not in pages and ask.listen_url.startswith(f"{pages['listen_url']}/")
    old = Ask.model_validate({**stored, "url": stored["listen_url"], "listen_url": None})
    assert old.url is None and old.listen_url == stored["listen_url"]
    await service.close()


async def test_a_typed_secret_goes_to_the_keyring_only(
    relay_paths: RelayPaths, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    site = add_site(relay_paths)
    service = RelayService(relay_paths)
    provider = provider_of(service)
    need = SignInNeed(provider="keyring:cloud-key", message="Relay needs the cloud key")
    ask = await provider.url(site=site, operation_id=None, need=need)
    assert ask.binding["mode"] == "keyring"
    assert ask.listen_url is not None
    page = httpx.get(ask.listen_url, timeout=30)
    assert "type='password'" in page.text
    secret = "s3cret-value-for-the-test"
    posted = submit(ask.listen_url, "secret", secret)
    assert posted.status_code == 200
    assert provider.token_store().secret("cloud-key") == secret
    assert _state(service, ask.ask_id).completed_at is not None
    assert secret not in caplog.text
    for path in relay_paths.state_dir.rglob("*"):
        if path.is_file():
            assert secret.encode() not in path.read_bytes(), path
    await service.close()


async def test_a_bad_ask_id_is_not_found(relay_paths: RelayPaths) -> None:
    service, _, url = await _approval(relay_paths)
    base = origin_of(url)
    assert httpx.get(f"{base}/relay/asks/..%2Fetc?t=x", timeout=30).status_code == 404
    assert httpx.get(f"{base}/elsewhere", timeout=30).status_code == 404
    await service.close()


def test_a_package_review_shows_the_package() -> None:
    ask = Ask(ask_id="ask_pkg", kind="approve", site="fx", operation_id="op_pkg", message="Review")
    ask.bind(
        {
            "kind": "package_review",
            "site": "fx",
            "package": "numpy<b>",
            "version": "2.1.0",
            "source": "pypi",
            "package_hash": "sha256:abc",
        }
    )
    table = binding_table(ask)
    for row in ("<th>Package</th><td>numpy&lt;b&gt;</td>", "<th>Version</th><td>2.1.0</td>"):
        assert row in table
    assert "<th>Source</th><td>pypi</td>" in table
    assert "<th>Package hash</th><td>sha256:abc</td>" in table
    plain = Ask(ask_id="ask_job", kind="approve", site="fx", message="Run")
    plain.bind({"site": "fx", "spec_digest": "d"})
    assert "Package" not in binding_table(plain) and "Source" not in binding_table(plain)


def test_a_choice_folds_its_evidence_away() -> None:
    ask = choice_ask(
        ask_id="ask_c",
        site="fx",
        operation_id="op",
        message="Which?",
        field_name="x",
        options=["y"],
    )
    assert choice_context(ask) == ""
    with_choice_context(ask, "x", note="For <site>.", detail="More.", evidence=["load 4<5"])
    html = choice_context(ask)
    assert html.startswith("<p class='note'>For &lt;site&gt;.</p><details>")
    folded = "<p class='detail'>More.</p><ul><li>load 4&lt;5</li></ul>"
    assert "<summary>Details</summary>" + folded in html
    assert "<details open" not in html


def test_every_ask_is_its_question_with_the_rest_folded_away() -> None:
    text = (
        "Compiler gcc@12.3.0 cannot run on the build host n1 (cc: cannot create "
        "executables). Which compiler should builds use?\n\nspack -e x install\nlog: /op_1/log"
    )
    assert split_question("Where at this site: pkg (~60 s)? Recommended: a.") == (
        "Where at this site: pkg (~60 s)?",
        "Recommended: a.",
    )
    assert split_question("Review pvserver.") == ("Review pvserver.", "")
    ask = Ask(ask_id="ask_a", kind="approve", site="fx", message=text)
    short_ask(ask)
    assert ask.message == "Which compiler should builds use?"
    detail = ask_detail(ask) or ""
    assert detail.startswith("Compiler gcc@12.3.0") and "log: /op_1/log" in detail
    assert ask_text(ask).startswith("Which compiler should builds use?\n\nCompiler gcc@12.3.0")
    html = choice_context(ask, opened=True)
    assert html.startswith("<details open><summary>Details</summary>")
    assert "spack -e x install" in html
    with_choice_context(ask, "x", detail="ignored")  # no such field: the ask's own detail stays
    assert ask_detail(ask) == detail
