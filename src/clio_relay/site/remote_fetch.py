"""Direct site-side remote file pull (no bytes transit the relay host).

Used by ``SshFileAccess``, ``LocalFileAccess`` and ``WorkerFileAccess`` so a
compute site pulls an HTTPS/NDP/Globus-HTTPS resource straight onto its own
filesystem. Short-lived authorization headers travel only on stdin or over the
authenticated worker link, never in argv, environment variables, or files on
disk, and are stripped on any cross-host redirect. If the grant is revoked
mid-transfer, the pull aborts and unlinks its ``.relay-part`` file immediately.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import ipaddress
import os
import stat
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import urlparse

import httpx

from clio_relay.jobs.file_rules import PART_SUFFIX, check_relative
from clio_relay.jobs.refusals import Refusal, RefusalReason

GRANT_POLL_S = 0.5
_PULL_CHUNK_BYTES = 65536
_CONNECT_TIMEOUT_S = 30.0
_READ_TIMEOUT_S = 300.0
_MAX_REDIRECTS = 10


@runtime_checkable
class RemoteFilePull(Protocol):
    """File access that pulls a remote URL directly onto the site."""

    async def pull_remote(
        self,
        *,
        url: str,
        path: str,
        overwrite: bool,
        auth_header: str | None = None,
        auth_host: str | None = None,
        grant_alive: Callable[[], bool] | None = None,
        grant_provider: str | None = None,
    ) -> dict[str, Any]:
        """Pull ``url`` directly to ``path`` on the site and return metadata."""
        ...


def validate_remote_url(url: str) -> str:
    """Validate an HTTP(S) remote URL and reject local/metadata addresses."""
    cleaned = url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            "remote source url must be an http:// or https:// URL with a host",
            url=url,
        )
    host = parsed.hostname.lower().strip("[]")
    if host in {"localhost", "localhost.localdomain"} or host.endswith(".localhost"):
        raise Refusal(
            RefusalReason.POLICY_REFUSED,
            f"remote source host {host!r} is local and not allowed",
            url=cleaned,
        )
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return cleaned
    if address.is_loopback or address.is_link_local or address.is_unspecified:
        raise Refusal(
            RefusalReason.POLICY_REFUSED,
            f"remote source address {host!r} is not allowed",
            url=cleaned,
        )
    return cleaned


def revoked_refusal(provider: str | None, *, task_id: str | None = None) -> Refusal:
    """Typed fail-closed refusal when a host grant is revoked before or during a pull."""
    label = (provider or "remote").upper() if provider == "ndp" else (provider or "remote").title()
    extra: dict[str, Any] = {"revoked": True}
    if provider:
        extra["provider"] = provider
    if task_id:
        extra["task_id"] = task_id
    return Refusal(
        RefusalReason.NEEDS_SIGN_IN,
        f"{label} grant was revoked during the transfer; transfer aborted and partial data removed",
        **extra,
    )


def _keep_target_mode(target: Path, part: Path) -> None:
    try:
        info = target.stat()
    except FileNotFoundError:
        return
    with contextlib.suppress(OSError):
        os.chmod(part, stat.S_IMODE(info.st_mode))


def _resolve_local_target(root: Path, path: str) -> Path:
    if not path:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, "give a destination path")
    if path.startswith("~") and path != "~" and not path.startswith("~/"):
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            "only your own home is reachable as ~/; give another user's path in full",
            path=path,
        )
    check_relative(path)
    if path == "~" or path.startswith("~/"):
        expanded = Path(os.path.expanduser(path))
    elif Path(path).is_absolute():
        expanded = Path(path)
    else:
        expanded = root / path
    return Path(os.path.realpath(expanded)) if expanded.is_symlink() else expanded


def _headers_for_url(url: str, *, auth_header: str | None, auth_host: str | None) -> dict[str, str]:
    headers = {"User-Agent": "clio-relay/files-fetch"}
    if auth_header and auth_host:
        parsed = urlparse(url)
        if (parsed.hostname or "").lower() == auth_host.lower():
            headers["Authorization"] = auth_header
    return headers


async def pull_local(
    root: Path,
    *,
    url: str,
    path: str,
    overwrite: bool,
    auth_header: str | None = None,
    auth_host: str | None = None,
    grant_alive: Callable[[], bool] | None = None,
    grant_provider: str | None = None,
) -> dict[str, Any]:
    """Stream ``url`` straight to ``path`` under ``root`` (local or site worker)."""
    target_url = validate_remote_url(url)
    if grant_alive is not None and not grant_alive():
        raise revoked_refusal(grant_provider)
    dest = _resolve_local_target(root, path)
    if dest.is_dir():
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            f"{dest} is a directory; give the file's own path",
            path=path,
        )
    if dest.exists() and not overwrite:
        raise Refusal(
            RefusalReason.PATH_EXISTS,
            f"{dest} already exists; pass overwrite to replace it",
            path=str(dest),
        )
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = Path(f"{dest}{PART_SUFFIX}")
    digest = hashlib.sha256()
    written = 0
    final_url = target_url
    status_code = 0
    content_type = ""
    timeout = httpx.Timeout(connect=_CONNECT_TIMEOUT_S, read=_READ_TIMEOUT_S, write=30.0, pool=30.0)

    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=False) as client:
            current_url = target_url
            for _ in range(_MAX_REDIRECTS + 1):
                if grant_alive is not None and not grant_alive():
                    raise revoked_refusal(grant_provider)
                headers = _headers_for_url(
                    current_url, auth_header=auth_header, auth_host=auth_host
                )
                async with client.stream("GET", current_url, headers=headers) as response:
                    status_code = response.status_code
                    if status_code in {301, 302, 303, 307, 308}:
                        location = response.headers.get("location")
                        if not location:
                            break
                        current_url = validate_remote_url(str(response.url.join(location)))
                        continue
                    if status_code in {401, 403}:
                        raise Refusal(
                            RefusalReason.NEEDS_SIGN_IN,
                            f"remote source refused credentials (HTTP {status_code}) "
                            f"for {current_url}",
                            provider=grant_provider or "https",
                            status=status_code,
                        )
                    if status_code == 404:
                        raise Refusal(
                            RefusalReason.PATH_NOT_FOUND,
                            f"remote source returned HTTP 404 for {current_url}",
                            url=current_url,
                        )
                    if status_code >= 400:
                        raise Refusal(
                            RefusalReason.UNREACHABLE,
                            f"remote source returned HTTP {status_code} for {current_url}",
                            url=current_url,
                            status=status_code,
                        )
                    final_url = str(response.url)
                    content_type = response.headers.get("content-type", "")
                    with part.open("wb") as handle:
                        async for chunk in response.aiter_bytes(_PULL_CHUNK_BYTES):
                            if grant_alive is not None and not grant_alive():
                                raise revoked_refusal(grant_provider)
                            if not chunk:
                                continue
                            await asyncio.to_thread(handle.write, chunk)
                            digest.update(chunk)
                            written += len(chunk)
                    break
            else:
                raise Refusal(
                    RefusalReason.UNREACHABLE,
                    f"remote source exceeded {_MAX_REDIRECTS} redirects for {target_url}",
                    url=target_url,
                )
        if dest.exists() and not overwrite:
            raise Refusal(
                RefusalReason.PATH_EXISTS,
                f"{dest} already exists; pass overwrite to replace it",
                path=str(dest),
            )
        _keep_target_mode(dest, part)
        os.replace(part, dest)
    except BaseException:
        with contextlib.suppress(OSError):
            part.unlink()
        raise

    return {
        "path": str(dest),
        "size": written,
        "sha256": digest.hexdigest(),
        "verified": "site",
        "status": status_code,
        "final_url": final_url,
        "content_type": content_type,
    }


#: Self-contained stdlib Python 3 script run on an SSH site.
#: Reads one JSON line from stdin (never argv/env/disk) and watches stdin EOF so
#: cancelling the SSH channel on grant revocation aborts and unlinks ``.relay-part``.
REMOTE_PULL_PYTHON = r"""
import hashlib
import json
import os
import signal
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request

abort = threading.Event()

def _on_signal(_signum, _frame):
    abort.set()

for _sig_name in ("SIGTERM", "SIGHUP", "SIGINT"):
    _sig = getattr(signal, _sig_name, None)
    if _sig is not None:
        try:
            signal.signal(_sig, _on_signal)
        except OSError:
            pass

spec_line = sys.stdin.readline()
if not spec_line:
    print("@@error 0 missing pull specification")
    sys.exit(2)
spec = json.loads(spec_line)

def _watch_stdin():
    try:
        while True:
            chunk = sys.stdin.read(1)
            if not chunk:
                abort.set()
                return
    except Exception:
        abort.set()

watcher = threading.Thread(target=_watch_stdin, daemon=True)
watcher.start()

url = spec["url"]
dest = spec.get("dest") or os.environ.get("CLIO_FETCH_DEST", "")
overwrite = bool(spec.get("overwrite"))
auth_header = spec.get("auth_header") or ""
auth_host = (spec.get("auth_host") or "").lower()
part = dest + ".relay-part"

if os.path.isdir(dest):
    print("@@isdir")
    sys.exit(0)
if os.path.exists(dest) and not overwrite:
    print("@@exists")
    sys.exit(0)

parent = os.path.dirname(dest)
if parent:
    os.makedirs(parent, exist_ok=True)


class _ScopedRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        next_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if next_req is None:
            return None
        next_host = (urllib.parse.urlparse(next_req.full_url).hostname or "").lower()
        if not auth_host or next_host != auth_host:
            for key in list(next_req.headers):
                if key.lower() == "authorization":
                    del next_req.headers[key]
            for key in list(next_req.unredirected_hdrs):
                if key.lower() == "authorization":
                    del next_req.unredirected_hdrs[key]
        return next_req


opener = urllib.request.build_opener(_ScopedRedirect)
req = urllib.request.Request(url, headers={"User-Agent": "clio-relay/files-fetch"})
target_host = (urllib.parse.urlparse(url).hostname or "").lower()
if auth_header and auth_host and target_host == auth_host:
    req.add_unredirected_header("Authorization", auth_header)

digest = hashlib.sha256()
size = 0
try:
    if abort.is_set():
        raise InterruptedError("aborted")
    with opener.open(req, timeout=300) as resp:
        status = getattr(resp, "status", 200)
        final_url = resp.geturl()
        content_type = resp.headers.get("Content-Type", "")
        with open(part, "wb") as out:
            while True:
                if abort.is_set():
                    raise InterruptedError("aborted")
                chunk = resp.read(65536)
                if not chunk:
                    break
                out.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    if abort.is_set():
        raise InterruptedError("aborted")
    if os.path.exists(dest) and not overwrite:
        try:
            os.unlink(part)
        except OSError:
            pass
        print("@@exists")
        sys.exit(0)
    try:
        st = os.stat(dest)
        os.chmod(part, st.st_mode & 0o7777)
    except OSError:
        pass
    os.replace(part, dest)
    print(
        "@@fetch "
        + json.dumps(
            {
                "path": dest,
                "size": size,
                "sha256": digest.hexdigest(),
                "verified": "site",
                "status": status,
                "final_url": final_url,
                "content_type": content_type,
            },
            sort_keys=True,
        )
    )
except InterruptedError:
    try:
        os.unlink(part)
    except OSError:
        pass
    print("@@aborted")
    sys.exit(130)
except urllib.error.HTTPError as exc:
    try:
        os.unlink(part)
    except OSError:
        pass
    print(f"@@http {exc.code} {exc.reason}")
    sys.exit(1)
except Exception as exc:
    try:
        os.unlink(part)
    except OSError:
        pass
    print(f"@@error 0 {exc}")
    sys.exit(1)
"""
