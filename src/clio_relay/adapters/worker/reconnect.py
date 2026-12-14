"""Silent restart of an offline worker without a sign-in ask.

A placed worker on a login node exits after ``idle_exit_s`` with no request
from relay, and goes with the node when it reboots. When the next call finds it
offline, relay tries to place it again through the same placement script,
wheel/pin and link factory using a non-interactive ``ssh`` (``BatchMode=yes``)
that never prompts for a secret. Only when that cannot authenticate without a
person (missing or expired credential, passphrase, 2FA, an unchecked host key)
does relay fall back to the sign-in refusal. A host it cannot reach now (down,
rebooting, behind a proxy that could not open it) is no reason to sign in: the
call is refused as :func:`reconnecting`, and relay tries again by itself.

Concurrent callers share one restart attempt, and a failed attempt is not
retried for :data:`RECONNECT_RETRY_S`, or :data:`RESTART_RETRY_S` when it needs a
person, so periodic status checks (such as Compute polling every 30 s) never
hammer SSH or lock an account.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING

from clio_relay.adapters.worker import shared
from clio_relay.jobs.refusals import Refusal, RefusalReason

if TYPE_CHECKING:
    from clio_relay.adapters.worker.adapter import WorkerAdapter
    from clio_relay.adapters.worker.config import WorkerLink
    from clio_relay.adapters.worker.link import WorkerConnection

RESTART_RETRY_S = 300.0
RECONNECT_RETRY_S = 30.0
SILENT_CONNECT_TIMEOUT_S = 180.0
SSH_CONNECT_TIMEOUT_S = 15

# What OpenSSH and relay say when only a person can let the non-prompting ssh in.
_NEEDS_PERSON = (
    "permission denied",
    "host key verification failed",
    "identification has changed",
    "too many authentication failures",
    "no more authentication methods",
    "authentication failed",
    "passphrase",
)

_ASKPASS_ENV_KEYS = frozenset({"SSH_ASKPASS", "SSH_ASKPASS_REQUIRE"})
_ASKPASS_ENV_PREFIX = "CLIO_RELAY_ASKPASS"

log = logging.getLogger(__name__)


def site_key(adapter: WorkerAdapter) -> str:
    """Identify one site's SSH placement target for restart coalescing and cooldown."""
    return (
        f"{adapter.context.state_dir}|{adapter.config.ssh_profile}|"
        f"{adapter.config.ssh_config_file or ''}"
    )


def batch_argv(sign_in_argv: list[str]) -> list[str]:
    """Turn an interactive sign-in ``ssh`` argv into a non-prompting ``BatchMode=yes`` argv."""
    argv = list(sign_in_argv)
    idx = argv.index("BatchMode=no")
    argv[idx] = "BatchMode=yes"
    argv[idx + 1 : idx + 1] = ["-o", f"ConnectTimeout={SSH_CONNECT_TIMEOUT_S}"]
    return argv


def batch_env(base: Mapping[str, str]) -> dict[str, str]:
    """Return an environment with askpass hooks removed so ``ssh`` never prompts."""
    return {
        key: value
        for key, value in base.items()
        if key not in _ASKPASS_ENV_KEYS and not key.startswith(_ASKPASS_ENV_PREFIX)
    }


def clear_failure(key: str) -> None:
    """Forget a prior silent-restart failure after a successful placement."""
    with shared.lock:
        shared.restart_failed.pop(key, None)


def _with_failure(refusal: Refusal, why: str) -> Refusal:
    return Refusal(
        refusal.reason,
        refusal.message,
        **{**refusal.data, "restart_failed": why},
    )


def needs_person(why: str) -> bool:
    """Say whether a failed silent restart can only be put right by a person signing in.

    Only a credential the non-prompting ``ssh`` could not use, a host key it could not
    check, or a missing ``ssh`` need one. A host that is down or rebooting, a proxy that
    could not reach it, a timeout, or a placement that failed on the site all pass, and
    relay tries again by itself.
    """
    text = why.lower()
    return any(sign in text for sign in _NEEDS_PERSON)


def reconnecting(adapter: WorkerAdapter, why: str, retry_in_s: float | None = None) -> Refusal:
    """The refusal while relay is bringing the worker back by itself: no sign-in is needed."""
    title = adapter.context.title
    when = (
        f"; it tries again by itself in about {max(1, round(retry_in_s))} s"
        if retry_in_s is not None
        else ""
    )
    return Refusal(
        RefusalReason.UNREACHABLE,
        f"relay is reconnecting to the worker on {title}, with no sign-in needed: {why}{when}",
        why="relay is reconnecting to the worker there by itself",
        reconnecting=True,
        restart_failed=why,
        **({} if retry_in_s is None else {"retry_in_s": round(retry_in_s)}),
    )


def under_way(adapter: WorkerAdapter) -> bool:
    """Say whether this process is placing the site's worker again now."""
    key = site_key(adapter)
    with shared.lock:
        return any(
            not task.done()
            for tasks in shared.restarting.values()
            if (task := tasks.get(key)) is not None
        )


def _failed(adapter: WorkerAdapter, refusal: Refusal, why: str, person: bool) -> Refusal:
    if person:
        return _with_failure(refusal, why)
    return reconnecting(adapter, f"its last try did not reach it ({why})", RECONNECT_RETRY_S)


async def restart(
    adapter: WorkerAdapter, refusal: Refusal, link: WorkerLink | None = None
) -> WorkerConnection:
    """Silently re-place an offline worker via non-interactive SSH, or raise ``refusal``.

    Shares one in-flight restart per site on each event loop and respects a
    cooldown after failure so periodic polling never spams SSH. A failure only a
    person can put right raises ``refusal``, the sign-in; any other raises
    :func:`reconnecting`.
    """
    key = site_key(adapter)
    with shared.lock:
        failed = shared.restart_failed.get(key)
    if failed is not None:
        at, why, person = failed
        wait = (RESTART_RETRY_S if person else RECONNECT_RETRY_S) - (time.monotonic() - at)
        if wait > 0:
            if person:
                raise _with_failure(refusal, why)
            raise reconnecting(adapter, f"its last try did not reach it ({why})", wait)

    loop = asyncio.get_running_loop()
    with shared.lock:
        under_way = shared.restarting.setdefault(loop, {})
        task = under_way.get(key)
        if task is None or task.done():
            task = loop.create_task(_run(adapter, refusal, key, link))
            under_way[key] = task

            def _done(done: asyncio.Task[WorkerConnection]) -> None:
                with shared.lock:
                    current = shared.restarting.get(loop, {})
                    if current.get(key) is done:
                        del current[key]
                if not done.cancelled():
                    done.exception()

            task.add_done_callback(_done)
    return await asyncio.shield(task)


async def _run(
    adapter: WorkerAdapter, refusal: Refusal, key: str, gone: WorkerLink | None
) -> WorkerConnection:
    try:
        # Another relay sharing this state may have placed one already; that one is kept.
        link = await adapter.connect(batch=True, instead_of=gone)
        connection = await adapter._connection(  # pyright: ignore[reportPrivateUsage]
            link=link, attempts=1, strict=True, restart=False
        )
    except Refusal as exc:
        why = exc.message
        person = needs_person(why) or exc.data.get("command") == "ssh"
        with shared.lock:
            shared.restart_failed[key] = (time.monotonic(), why, person)
        log.info(
            "could not silently restart offline worker on %s; %s: %s",
            adapter.context.title,
            "sign-in needed" if person else "trying again by itself",
            why,
        )
        raise _failed(adapter, refusal, why, person) from exc
    except Exception as exc:  # noqa: BLE001 - becomes the sign-in or reconnecting refusal
        why = str(exc) or type(exc).__name__
        person = needs_person(why)
        with shared.lock:
            shared.restart_failed[key] = (time.monotonic(), why, person)
        log.info(
            "could not silently restart offline worker on %s; %s: %s",
            adapter.context.title,
            "sign-in needed" if person else "trying again by itself",
            why,
        )
        raise _failed(adapter, refusal, why, person) from exc

    clear_failure(key)
    log.info(
        "restarted offline worker on %s without a sign-in (link_mode=%s)",
        adapter.context.title,
        link.link_mode,
    )
    return connection
