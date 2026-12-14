"""The worker links held in this process, shared by every worker adapter instance.

``connections`` maps a link's key to its held
:class:`~clio_relay.adapters.worker.link.WorkerConnection`; ``bring_ups`` the
bring-up under way for a key on each event loop, which every caller that wants
that link awaits (:class:`BringUp`). ``replacing`` holds the replacement of a
worker under way on each event loop, which every call that found the worker
outdated awaits. ``pins`` counts the commands running on each link's worker, which
keep polling that worker after a replacement; ``retiring`` the replaced workers
that are stopped once their last command ends. All of it is under ``lock``.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import threading
import weakref
from collections.abc import Callable
from typing import Any, cast

connections: dict[str, Any] = {}
lock = threading.Lock()


class BringUp:
    """One bring-up of a link under way, which every call that wants that link awaits.

    A call that is cancelled stops waiting; the bring-up stops when its last
    waiter does, so a declined sign-in leaves nothing starting.
    """

    def __init__(self, task: asyncio.Task[Any], attempts: int) -> None:
        self.task = task
        self.attempts = attempts
        self.waiters = 0

    async def share(self) -> Any:
        self.waiters += 1
        try:
            return await asyncio.shield(self.task)
        except asyncio.CancelledError:
            if self.waiters == 1 and not self.task.done():
                self.task.cancel()
            raise
        finally:
            self.waiters -= 1


bring_ups: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, BringUp]] = (
    weakref.WeakKeyDictionary()
)
replacing: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, asyncio.Task[Any]]] = (
    weakref.WeakKeyDictionary()
)
restarting: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, asyncio.Task[Any]]] = (
    weakref.WeakKeyDictionary()
)
pins: dict[str, int] = {}
retiring: dict[str, Callable[[], Any]] = {}
# A replacement that failed, by the old link's key: when, and the refusal it ended in.
replace_failed: dict[str, tuple[float, Any]] = {}
# A silent restart that failed, by site key: when, why, and whether only a person can fix it.
restart_failed: dict[str, tuple[float, str, bool]] = {}


def bring_up_done(loop: asyncio.AbstractEventLoop, key: str, task: asyncio.Task[Any]) -> None:
    """Forget a finished bring-up, and mark its error seen."""
    with lock:
        under_way = bring_ups.get(loop, {})
        if key in under_way and under_way[key].task is task:
            del under_way[key]
    if not task.cancelled():
        task.exception()  # its waiters have it; a bring-up no one awaited any more is not lost


def close_all_connections() -> None:
    """Close every held link at exit, so no frp visitor outlives relay."""
    with lock:
        held = list(connections.values())
        connections.clear()
    for connection in held:
        try:
            connection.close(at_exit=True)
        except Exception:  # noqa: BLE001, S112 - best effort at exit
            continue


atexit.register(close_all_connections)


async def in_daemon_thread[T](function: Callable[[], T]) -> T:
    """Run ``function`` in a daemon thread; a cancelled caller leaves it to finish alone."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[T] = loop.create_future()

    def settle(result: T | None, error: BaseException | None) -> None:
        if future.done():
            return
        if error is not None:
            future.set_exception(error)
        else:
            future.set_result(cast(T, result))

    def run() -> None:
        try:
            result = function()
        except BaseException as exc:  # noqa: BLE001 - handed to the caller
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(settle, None, exc)
            return
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(settle, result, None)

    threading.Thread(target=run, name="clio-relay-worker", daemon=True).start()
    return await future
