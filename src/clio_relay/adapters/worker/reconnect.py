"""Silent restart of an offline worker without a sign-in ask.

A placed worker on a login node exits after ``idle_exit_s`` with no request
from relay. When the next call finds it offline, relay tries to place it again
through the same placement script, wheel/pin and link factory using a
non-interactive ``ssh`` (``BatchMode=yes``) that never prompts for a secret.
Only when that cannot authenticate without a person (missing or expired
credential, passphrase, 2FA, or unreachable host) does relay fall back to the
sign-in refusal.

Concurrent callers share one restart attempt, and a failed attempt is not
retried for :data:`RESTART_RETRY_S` so periodic status checks (such as Compute
polling every 30 s) never hammer SSH or lock an account.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING

from clio_relay.adapters.worker import shared
from clio_relay.jobs.refusals import Refusal

if TYPE_CHECKING:
    from clio_relay.adapters.worker.adapter import WorkerAdapter
    from clio_relay.adapters.worker.link import WorkerConnection

RESTART_RETRY_S = 300.0
SILENT_CONNECT_TIMEOUT_S = 180.0
SSH_CONNECT_TIMEOUT_S = 15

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


async def restart(adapter: WorkerAdapter, refusal: Refusal) -> WorkerConnection:
    """Silently re-place an offline worker via non-interactive SSH, or raise ``refusal``.

    Shares one in-flight restart per site on each event loop and respects a
    cooldown after failure so periodic polling never spams SSH.
    """
    key = site_key(adapter)
    with shared.lock:
        failed = shared.restart_failed.get(key)
    if failed is not None and time.monotonic() - failed[0] < RESTART_RETRY_S:
        raise _with_failure(refusal, failed[1])

    loop = asyncio.get_running_loop()
    with shared.lock:
        under_way = shared.restarting.setdefault(loop, {})
        task = under_way.get(key)
        if task is None or task.done():
            task = loop.create_task(_run(adapter, refusal, key))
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


async def _run(adapter: WorkerAdapter, refusal: Refusal, key: str) -> WorkerConnection:
    try:
        link = await adapter.connect(batch=True)
        connection = await adapter._connection(  # pyright: ignore[reportPrivateUsage]
            link=link, attempts=1, strict=True, restart=False
        )
    except Refusal as exc:
        why = exc.message
        with shared.lock:
            shared.restart_failed[key] = (time.monotonic(), why)
        log.info(
            "could not silently restart offline worker on %s; sign-in needed: %s",
            adapter.context.title,
            why,
        )
        raise _with_failure(refusal, why) from exc
    except Exception as exc:  # noqa: BLE001 - fall back to the sign-in refusal
        why = str(exc) or type(exc).__name__
        with shared.lock:
            shared.restart_failed[key] = (time.monotonic(), why)
        log.info(
            "could not silently restart offline worker on %s; sign-in needed: %s",
            adapter.context.title,
            why,
        )
        raise _with_failure(refusal, why) from exc

    clear_failure(key)
    log.info(
        "restarted offline worker on %s without a sign-in (link_mode=%s)",
        adapter.context.title,
        link.link_mode,
    )
    return connection
