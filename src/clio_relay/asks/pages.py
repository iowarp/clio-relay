"""Relay's page: single-use, expiring addresses and the HTML behind them (RL28).

An address carries a random token. Only its SHA-256 is written down, under
``<state>/pages/``, so a second relay process (``clio-relay asks page``) can
mint an address the serving process accepts, and nothing on disk opens a page.
An address acts once: when its ask is finished it is spent, and from then on it
only shows what happened to the ask (signed in, declined, stopped) until it
expires. The ask itself never expires: a fresh address is one call away.

The form token that guards each POST is an HMAC of the page token under a key
kept in the same private directory.
"""

from __future__ import annotations

import hashlib
import hmac
import html
import json
import os
import re
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, cast

from filelock import FileLock

from clio_relay.adapters.hooks import ASK_META, CHOICE_META, Ask, schema_options
from clio_relay.jobs.records import replace_file

DEFAULT_PAGE_TTL_S = 24 * 3600.0
MAX_LIVE_TOKENS = 8
_ID = re.compile(r"^[A-Za-z0-9_-]{1,128}$")

TokenCheck = Literal["ok", "spent", "expired", "unknown"]


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class PageTokens:
    """Page tokens, stored as hashes with their expiry."""

    def __init__(self, root: Path, ttl_s: float = DEFAULT_PAGE_TTL_S) -> None:
        self.root = root
        self.ttl_s = ttl_s
        self._key: bytes | None = None

    def _ensure(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        (self.root / ".locks").mkdir(exist_ok=True, mode=0o700)

    def _path(self, ask_id: str) -> Path:
        if not _ID.match(ask_id):
            raise ValueError(f"not an ask id: {ask_id!r}")
        return self.root / f"{ask_id}.json"

    def _lock(self, ask_id: str) -> FileLock:
        self._ensure()
        return FileLock(str(self.root / ".locks" / f"{ask_id}.lock"), timeout=30)

    def _read(self, ask_id: str) -> list[dict[str, Any]]:
        try:
            value: object = json.loads(self._path(ask_id).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return []
        if not isinstance(value, dict):
            return []
        tokens = value.get("tokens")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        if not isinstance(tokens, list):
            return []
        return [item for item in tokens if isinstance(item, dict)]  # pyright: ignore[reportUnknownVariableType]

    def _write(self, ask_id: str, tokens: list[dict[str, Any]]) -> None:
        path = self._path(ask_id)
        tmp = path.with_name(f".{path.name}.{secrets.token_hex(4)}")
        tmp.write_text(json.dumps({"tokens": tokens}), encoding="utf-8")
        os.chmod(tmp, 0o600)
        replace_file(tmp, path)

    def mint(self, ask_id: str) -> str:
        """Return a fresh token for ``ask_id``."""
        token = secrets.token_urlsafe(24)
        now = time.time()
        with self._lock(ask_id):
            tokens = [item for item in self._read(ask_id) if float(item.get("exp", 0)) > now]
            tokens.append({"h": _hash(token), "exp": now + self.ttl_s})
            self._write(ask_id, tokens[-MAX_LIVE_TOKENS:])
        return token

    def check(self, ask_id: str, token: str) -> TokenCheck:
        """Return whether ``token`` opens ``ask_id``'s page, and whether it can still act."""
        if not token or not _ID.match(ask_id):
            return "unknown"
        wanted = _hash(token)
        for item in self._read(ask_id):
            if hmac.compare_digest(str(item.get("h", "")), wanted):
                if float(item.get("exp", 0)) <= time.time():
                    return "expired"
                return "spent" if item.get("spent") else "ok"
        return "unknown"

    def spend(self, ask_id: str) -> None:
        """Spend every address of ``ask_id``: each only shows the outcome from now on."""
        if not _ID.match(ask_id):
            return
        now = time.time()
        with self._lock(ask_id):
            tokens = [
                item | {"spent": True}
                for item in self._read(ask_id)
                if float(item.get("exp", 0)) > now
            ]
            if tokens:
                self._write(ask_id, tokens)
            else:
                self._path(ask_id).unlink(missing_ok=True)

    def _secret(self) -> bytes:
        if self._key is None:
            self._ensure()
            path = self.root / ".key"
            try:
                self._key = bytes.fromhex(path.read_text(encoding="ascii").strip())
            except (OSError, ValueError):
                key = secrets.token_bytes(32)
                with FileLock(str(self.root / ".locks" / "key.lock"), timeout=30):
                    if not path.exists():
                        tmp = path.with_name(f".key.{secrets.token_hex(4)}")
                        tmp.write_text(key.hex(), encoding="ascii")
                        os.chmod(tmp, 0o600)
                        replace_file(tmp, path)
                    self._key = bytes.fromhex(path.read_text(encoding="ascii").strip())
        return self._key

    def form_token(self, ask_id: str, token: str) -> str:
        """Return the form token a POST from ``token``'s page must carry."""
        message = f"{ask_id}:{token}".encode()
        return hmac.new(self._secret(), message, hashlib.sha256).hexdigest()

    def check_form(self, ask_id: str, token: str, form: str) -> bool:
        """Return whether ``form`` is the form token for that page."""
        return bool(form) and hmac.compare_digest(self.form_token(ask_id, token), form)


@dataclass
class PageResponse:
    """What a page handler answers, for either server."""

    status: int
    body: str
    headers: dict[str, str] = field(default_factory=dict[str, str])


SECURITY_HEADERS: dict[str, str] = {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-store",
    "Pragma": "no-cache",
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; "
        "frame-ancestors 'none'; base-uri 'none'"
    ),
    "Referrer-Policy": "same-origin",
}

_STYLE = (
    ":root{color-scheme:light dark;--bg:#f6f7f9;--card:#ffffff;--fg:#18181b;--muted:#52525b;"
    "--border:#e4e4e7;--accent:#2563eb;--accent-fg:#ffffff;--btn-bg:#f4f4f5;--btn-fg:#18181b}"
    "@media(prefers-color-scheme:dark){:root{--bg:#0f1115;--card:#181a20;--fg:#f4f4f5;"
    "--muted:#a1a1aa;--border:#27272a;--accent:#3b82f6;--accent-fg:#ffffff;"
    "--btn-bg:#27272a;--btn-fg:#f4f4f5}}"
    "*{box-sizing:border-box}"
    "body{font:15px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);"
    "color:var(--fg);margin:0;padding:2.5rem 1rem;display:flex;justify-content:center}"
    "main{width:100%;max-width:34rem;background:var(--card);border:1px solid var(--border);"
    "border-radius:12px;padding:1.75rem 2rem;box-shadow:0 4px 20px rgba(0,0,0,.06)}"
    "h1{font-size:1.25rem;font-weight:600;margin:0 0 1rem;letter-spacing:-.01em}"
    "p{margin:.75rem 0}a{color:var(--accent);font-weight:500}"
    "table{border-collapse:collapse;width:100%;margin:1rem 0;font-size:.92rem}"
    "th,td{text-align:left;padding:.4rem .75rem .4rem 0;border-bottom:1px solid var(--border);"
    "vertical-align:top}th{font-weight:600;color:var(--muted);width:36%}"
    "button{font:inherit;font-weight:500;padding:.5rem 1rem;margin:.5rem .5rem 0 0;"
    "border-radius:8px;border:1px solid var(--border);background:var(--btn-bg);color:var(--btn-fg);"
    "cursor:pointer}form button:first-of-type{background:var(--accent);color:var(--accent-fg);"
    "border-color:var(--accent)}"
    "input[type=password],input[type=text]{font:inherit;padding:.5rem .65rem;width:100%;"
    "border:1px solid var(--border);border-radius:8px;background:transparent;color:var(--fg);"
    "margin:.35rem 0 .5rem}"
    ".note{color:var(--muted);font-size:.92rem}"
    ".code{font:600 1.6rem ui-monospace,SFMono-Regular,Menlo,monospace;letter-spacing:.15rem;"
    "padding:.5rem .75rem;border:1px solid var(--border);border-radius:8px;display:inline-block}"
    ".detail{white-space:pre-wrap}"
)


def e(value: object) -> str:
    """Escape for HTML text and attributes."""
    return html.escape(str(value), quote=True)


def page(title: str, body: str, *, refresh_s: int | None = None) -> str:
    """Return a whole page."""
    meta = f'<meta http-equiv="refresh" content="{refresh_s}">' if refresh_s else ""
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        f"{meta}<title>{e(title)}</title><style>{_STYLE}</style></head><body>"
        f"<main><h1>{e(title)}</h1>{body}</main></body></html>"
    )


def response(status: int, title: str, body: str, *, refresh_s: int | None = None) -> PageResponse:
    """Return a page response with relay's headers."""
    headers = dict(SECURITY_HEADERS)
    if refresh_s:
        headers["Refresh"] = str(refresh_s)
    return PageResponse(status, page(title, body, refresh_s=refresh_s), headers)


def outcome(ask: Ask, ended: str | None = None) -> tuple[str, str] | None:
    """Return what happened to an ask, as a page title and a sentence, or ``None`` if open.

    A used or reopened address shows this instead of an error. ``ended`` is the
    final state of the operation the ask was for, when it ended with the ask
    still open: relay no longer waits on that ask.
    """
    if ask.state == "declined":
        return "Declined", "Declined. The work will not go ahead."
    if ask.state == "cancelled":
        return "Stopped", "Stopped before it was answered. The work will not go ahead."
    if ask.kind == "url" and ask.completed_at is not None:
        return "Signed in", "Signed in. You can close this page."
    if ask.state == "accepted" and ask.kind != "url":
        if ask.kind == "approve":
            return "Approved", "Approved. You can close this page."
        content = (ask.answer or {}).get("content")
        values = (
            list(cast("dict[str, object]", content).values()) if isinstance(content, dict) else []
        )
        said = f"You chose {values[0]}. " if values else ""
        return "Answered", f"Answered. {said}You can close this page."
    if ended is not None:
        return (
            "Stopped",
            f"Stopped. The operation this was for is {ended}, so it is no longer needed.",
        )
    return None


def hidden(ask: Ask, token: str, form: str) -> str:
    """Return the hidden fields every form on a page carries."""
    return (
        f"<input type='hidden' name='t' value='{e(token)}'>"
        f"<input type='hidden' name='csrf' value='{e(form)}'>"
        f"<input type='hidden' name='op' value='{e(ask.operation_id or '')}'>"
        f"<input type='hidden' name='bd' value='{e(ask.binding_digest)}'>"
    )


def _charge_rows(binding: dict[str, Any]) -> list[tuple[str, str]]:
    rows: list[tuple[str, str]] = []
    charge = binding.get("charge")
    if isinstance(charge, dict):
        labels = {
            "queue": "Queue",
            "account": "Account",
            "nodes": "Nodes",
            "walltime_s": "Walltime",
            "node_hours": "Most it may use",
            "amount": "Most it may cost",
        }
        for key, label in labels.items():
            value = charge.get(key)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
            if value is None:
                continue
            if key == "walltime_s" and isinstance(value, (int, float)):
                text = f"{float(value) / 60:g} min"
            elif key == "node_hours":
                text = f"{value} {charge.get('unit', 'node-hours')}"  # pyright: ignore[reportUnknownMemberType]
            else:
                text = str(value)  # pyright: ignore[reportUnknownArgumentType]
            rows.append((label, text))
    return rows


def _requires_rows(value: Any) -> list[tuple[str, str]]:
    """A package's declared Python requirements, which a yes installs in JARVIS's Python."""
    if not isinstance(value, list) or not value:
        return []
    return [("Python requirements", ", ".join(str(item) for item in cast(list[Any], value)))]


def binding_table(ask: Ask) -> str:
    """Return what an approval approves, as a table."""
    rows: list[tuple[str, str]] = []
    if ask.operation_id:
        rows.append(("Operation", ask.operation_id))
    rows.append(("Site", str(ask.binding.get("site", ask.site))))
    digest = ask.binding.get("spec_digest")
    if digest:
        rows.append(("Job hash", str(digest)))
    for key, label in (("package", "Package"), ("version", "Version"), ("source", "Source")):
        value = ask.binding.get(key)
        if value not in (None, ""):
            rows.append((label, str(value)))
    package = ask.binding.get("package_hash")
    if package:
        rows.append(("Package hash", str(package)))
    rows.extend(_requires_rows(ask.binding.get("requires")))
    listed = ask.binding.get("packages")
    for item in cast(list[Any], listed) if isinstance(listed, list) else []:
        if isinstance(item, dict):
            entry = cast(dict[str, Any], item)
            name = f"{entry.get('package', '?')} {entry.get('version', '')}".strip()
            rows.append(("Package", f"{name}, hash {entry.get('package_hash', '?')}"))
            rows.extend(_requires_rows(entry.get("requires")))
    rows.extend(_charge_rows(ask.binding))
    cells = "".join(f"<tr><th>{e(key)}</th><td>{e(value)}</td></tr>" for key, value in rows)
    return f"<table>{cells}</table>"


def options(ask: Ask) -> list[str]:
    """Return a choose ask's option values."""
    return [item.value for item in schema_options(ask.requested_schema)]


def option_rows(ask: Ask) -> str:
    """Return a choose ask's options as radio rows: label, meaning, the recommended one checked."""
    typed = schema_options(ask.requested_schema)
    picked = next((item.value for item in typed if item.recommended), None)
    rows: list[str] = []
    for index, item in enumerate(typed):
        checked = item.value == picked if picked is not None else index == 0
        mark = " (recommended)" if item.recommended else ""
        meaning = f"<br><small>{e(item.description)}</small>" if item.description else ""
        rows.append(
            f"<label><input type='radio' name='value' value='{e(item.value)}'"
            f"{' checked' if checked else ''}> {e(item.label)}{mark}{meaning}</label><br>"
        )
    return "".join(rows)


def field_name(ask: Ask) -> str:
    """Return a choose ask's field name."""
    properties = (ask.requested_schema or {}).get("properties")
    if isinstance(properties, dict) and properties:
        return str(next(iter(properties)))  # pyright: ignore[reportUnknownArgumentType]
    return "value"


def choice_context(ask: Ask, *, opened: bool = False) -> str:
    """Return an ask's note, then the producer's detail and evidence, folded away.

    The detail is the ask's own (:data:`ASK_META`), else its typed choice's.
    ``opened`` unfolds it, for an approval whose detail says what a yes does.
    """
    by_ask = cast(dict[str, Any], (ask.meta or {}).get(CHOICE_META) or {})
    entry = cast(
        dict[str, Any],
        cast(dict[str, Any], by_ask.get(ask.ask_id) or {}).get(field_name(ask)) or {},
    )
    own = cast(dict[str, Any], (ask.meta or {}).get(ASK_META) or {}).get(ask.ask_id)
    known = cast(dict[str, Any], own) if isinstance(own, dict) else {}
    found = known if known.get("detail") or known.get("evidence") else entry
    note, detail = entry.get("note"), found.get("detail")
    evidence = [str(item) for item in cast(list[object], found.get("evidence") or [])]
    parts = [f"<p class='note'>{e(note)}</p>"] if isinstance(note, str) and note else []
    folded = [f"<p class='detail'>{e(detail)}</p>"] if isinstance(detail, str) and detail else []
    if evidence:
        folded.append("<ul>" + "".join(f"<li>{e(item)}</li>" for item in evidence) + "</ul>")
    if folded:
        tag = "<details open>" if opened else "<details>"
        parts.append(f"{tag}<summary>Details</summary>{''.join(folded)}</details>")
    return "".join(parts)
