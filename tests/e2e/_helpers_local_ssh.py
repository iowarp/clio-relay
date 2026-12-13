"""What the fixture-site journeys share: tool calls that keep what came back, ask pages, TOTP.

A journey answers an ask the way a person does: it opens the page relay names,
reads the form, and posts it with the page's own hidden fields and Origin. Every
tool result and page a journey sees is kept, so a journey can show that a secret
the person typed never came back. Standard library only, beside the harness.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import html
import json
import re
import struct
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

FINAL = ("completed", "failed", "cancelled")
_HIDDEN = re.compile(r"<input type='hidden' name='([a-z_]+)' value='([^']*)'>")
# Ask pages are on 127.0.0.1; a runner's proxy settings must not carry them away.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


@dataclass
class Seen:
    """Everything relay showed in one journey: each tool result and each page."""

    texts: list[str] = field(default_factory=list[str])

    def add(self, text: str) -> None:
        self.texts.append(text)


@dataclass(frozen=True)
class Called:
    """One tool result as CLIO reads it: the structured content, the text, and the error flag."""

    data: dict[str, Any]
    text: str
    is_error: bool

    @property
    def refusal(self) -> dict[str, Any] | None:
        found = self.data.get("refusal")
        return cast(dict[str, Any], found) if isinstance(found, dict) else None

    @property
    def declined(self) -> dict[str, Any] | None:
        found = self.data.get("declined")
        return cast(dict[str, Any], found) if isinstance(found, dict) else None


async def tool(client: Any, name: str, arguments: Mapping[str, Any], seen: Seen) -> Called:
    """Call ``name`` and keep what came back."""
    result = await client.call_tool(name, dict(arguments), raise_on_error=False)
    data = result.structured_content
    assert isinstance(data, dict), result
    texts = [str(getattr(item, "text", "")) for item in result.content]
    text = "\n".join(texts)
    seen.add(text)
    seen.add(json.dumps(data, default=str))
    return Called(cast(dict[str, Any], data), text, bool(result.is_error))


async def until_final(
    client: Any, operation_id: str, seen: Seen, *, limit_s: float = 600
) -> dict[str, Any]:
    """Describe an operation until it ends, as a person refreshing its card does."""
    deadline = time.monotonic() + limit_s
    while True:
        view = (await tool(client, "describe", {"job": operation_id}, seen)).data
        assert "refusal" not in view, view
        if view["state"] in FINAL:
            return view
        assert time.monotonic() < deadline, f"{operation_id} still {view['state']}: {view}"
        await asyncio.sleep(2)


async def until_state(
    client: Any, operation_id: str, states: tuple[str, ...], seen: Seen, *, limit_s: float = 600
) -> dict[str, Any]:
    """Describe an operation until it reaches one of ``states``."""
    deadline = time.monotonic() + limit_s
    while True:
        view = (await tool(client, "describe", {"job": operation_id}, seen)).data
        assert "refusal" not in view, view
        if view["state"] in states:
            return view
        assert view["state"] not in FINAL, f"{operation_id} ended early: {view}"
        assert time.monotonic() < deadline, f"{operation_id} still {view['state']}: {view}"
        await asyncio.sleep(1)


def stdout_text(view: Mapping[str, Any]) -> str:
    """Return the job's stdout as the card shows it."""
    return str(view["result"]["logs"]["stdout"]["text"])


def card(view: Mapping[str, Any]) -> dict[str, Any]:
    """Return the job card the person sees beside the operation."""
    found = view.get("job")
    assert isinstance(found, dict), view
    return cast(dict[str, Any], found)


def only_ask(called: Called, reason: str) -> dict[str, Any]:
    """Return the one ask a ``reason`` refusal names, with its page."""
    refusal = called.refusal
    assert refusal is not None and refusal["reason"] == reason, called
    asks = cast(list[dict[str, Any]], refusal["data"]["asks"])
    assert len(asks) == 1, refusal
    assert str(asks[0]["page"]).startswith("http"), asks[0]
    return asks[0]


# Pages


def hidden_fields(text: str) -> dict[str, str]:
    """Return the first value of each hidden field on a page."""
    found: dict[str, str] = {}
    for name, value in _HIDDEN.findall(text):
        found.setdefault(name, html.unescape(value))
    return found


def _origin(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


def open_page(url: str, seen: Seen) -> str:
    """Load an ask page as a browser does and keep what it shows."""
    with _OPENER.open(url, timeout=30) as response:
        status = cast(int, response.status)
        body = cast(bytes, response.read()).decode("utf-8", "replace")
    assert status == 200, body
    seen.add(body)
    return body


def post_page(
    url: str,
    action: str,
    seen: Seen,
    *,
    value: str | None = None,
    extra: Mapping[str, str] | None = None,
) -> tuple[int, str]:
    """Post a page's form the way a browser does: every hidden field and the page's Origin."""
    form = hidden_fields(open_page(url, seen))
    assert "t" in form and "csrf" in form, form
    form["action"] = action
    if value is not None:
        form["value"] = value
    form.update(extra or {})
    request = urllib.request.Request(
        url.split("?", 1)[0],
        data=urllib.parse.urlencode(form).encode("utf-8"),
        headers={
            "Origin": _origin(url),
            "Sec-Fetch-Site": "same-origin",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )
    try:
        with _OPENER.open(request, timeout=60) as response:
            status = cast(int, response.status)
            body = cast(bytes, response.read()).decode("utf-8", "replace")
    except urllib.error.HTTPError as error:
        status, body = error.code, error.read().decode("utf-8", "replace")
    seen.add(body)
    return status, body


def answer(url: str, action: str, seen: Seen) -> None:
    """Say yes (``accept``) or no (``decline``) on an approval page."""
    status, body = post_page(url, action, seen)
    assert status == 200, body


def sign_in(
    url: str, reply: Callable[[], str], expect: str, seen: Seen, *, limit_s: float = 180
) -> str:
    """Sign in on a sign-in page: start it, wait for the site's prompt, and answer it.

    Returns the prompt the person saw. ``reply`` is called only once the prompt
    shows, so a one-time code is fresh.
    """
    deadline = time.monotonic() + limit_s
    started = False
    while True:
        body = open_page(url, seen)
        fields = hidden_fields(body)
        if "prompt_id" in fields:
            shown = html.unescape(re.sub(r"<[^>]+>", " ", body))
            assert expect.lower() in shown.lower(), shown
            status, after = post_page(
                url, "prompt", seen, value=reply(), extra={"prompt_id": fields["prompt_id"]}
            )
            assert status == 200, after
            return shown
        if not started and "value='start'" in body:
            status, after = post_page(url, "start", seen)
            assert status == 200, after
            started = True
        assert time.monotonic() < deadline, f"the sign-in page never asked: {body}"
        time.sleep(0.5)


def totp(secret_b32: str) -> str:
    """Return the current six-digit TOTP code (SHA-1, 30 s), away from a window's edge."""
    if time.time() % 30 > 24:
        time.sleep(31 - time.time() % 30)
    padded = secret_b32 + "=" * (-len(secret_b32) % 8)
    key = base64.b32decode(padded, casefold=True)
    step = int(time.time()) // 30
    digest = hmac.new(key, struct.pack(">Q", step), hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    return f"{code % 1_000_000:06d}"


# Fixture sites


def run_dir() -> str:
    """Return a fresh directory under the site user's home for one journey."""
    return f".clio-relay-e2e/{uuid.uuid4().hex[:12]}"


def ssh_config(
    fx: Mapping[str, str], profile: str, remote_dir: str, **extra: Any
) -> dict[str, Any]:
    """Return an ssh site's config for a fixture profile."""
    return {
        "ssh_profile": profile,
        "ssh_config": fx["FX_SSH_CONFIG"],
        "remote_dir": remote_dir,
        **extra,
    }


def assert_never_shown(
    secrets: Mapping[str, str], home: Path, seen: Seen, *, whole_tokens: bool = False
) -> None:
    """Fail when any secret appears in relay's home, its logs, or anything relay showed.

    ``whole_tokens`` matches a secret only where nothing of a number, an id or a
    timestamp borders it, so a six-digit code is not found inside a time's
    microseconds or an unrelated id.
    """
    edge = rb"0-9A-Za-z.:+\-"
    for label, secret in secrets.items():
        assert secret, label
        needle = re.escape(secret.encode("utf-8"))
        pattern = re.compile(
            rb"(?<![" + edge + rb"])" + needle + rb"(?![" + edge + rb"])"
            if whole_tokens
            else needle
        )
        for path in sorted(home.rglob("*")):
            if not path.is_file():
                continue
            try:
                data = path.read_bytes()
            except OSError:
                continue
            assert pattern.search(data) is None, f"the {label} is in {path}"
        for index, text in enumerate(seen.texts):
            assert pattern.search(text.encode("utf-8")) is None, (
                f"the {label} came back in result {index}"
            )
