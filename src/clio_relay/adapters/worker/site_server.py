"""The worker's site process: its API plus the frpc proxy that exposes it.

``clio-relay worker site-serve --state-dir D`` is what the ``worker`` adapter's
placement starts on the site, detached, after its one ssh pass. It reads what
placement wrote under ``D/run``, binds the worker's API on loopback,
holds the frpc proxies the link's protocol needs (:func:`clio_relay.links.site_proxies`:
``stcp``, plus ``xtcp`` beside it for a direct link, none for an ``ssh`` link),
and writes ``D/run/ready.json`` once both are up: the API serving and every
proxy taken by the rendezvous host, so a placed worker is reachable as soon as
relay hears it is ready. It needs no systemd user
manager, so it runs on hosts that have none.

Files placement writes (all 0600):

- ``run/settings.json``: cluster, session and generation ids, the API token,
  the session owner token and the link's protocol.
- ``run/registry.json``: a one-cluster registry, for the frp settings (frp links only).
- ``run/frp.env``: the rendezvous token and the stcp secret, ``NAME=value`` lines
  (frp links only).

It runs on a login node, so it stays light (:mod:`clio_relay.login_load`):
placement starts it through ``clio_light``. One runs per user and site: it
holds an ``flock`` on ``run/site.lock`` for its life and writes its pid to
``run/site.pid``. A second refuses with the holder's pid. It exits once no
request from relay has come for ``--idle-exit-s`` seconds and none is running,
and writes ``run/stopped.json`` with why. The next sign-in places it again.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

import typer

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Receive, Scope, Send

SETTINGS_FILE = "settings.json"
REGISTRY_FILE = "registry.json"
FRP_ENV_FILE = "frp.env"
READY_FILE = "ready.json"
PID_FILE = "site.pid"
LOCK_FILE = "site.lock"
STOPPED_FILE = "stopped.json"
STOPPED_PREV_FILE = "stopped.prev.json"
FRPC_TOML = "frpc.toml"
FRPC_LOG = "frpc.log"
IDLE_EXIT_S = 1800
"""How long site-serve waits with no request from relay before it exits."""
REGISTER_WAIT_S = 60.0
"""How long site-serve waits for the rendezvous host to take its proxies before it gives up."""
_PR_SET_PDEATHSIG = 1


def _write_private(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.replace(tmp, path)


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        name, _, value = line.partition("=")
        values[name.strip()] = value
    return values


def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _die_with_parent() -> None:
    """In the child: take a SIGTERM when site-serve dies, however it dies (Linux)."""
    with contextlib.suppress(Exception):
        import ctypes

        ctypes.CDLL(None, use_errno=True).prctl(_PR_SET_PDEATHSIG, signal.SIGTERM)


class _Activity:
    """Count relay's requests, so that site-serve knows how long it has been idle.

    A status probe (and a stream's identity challenge) is not work: relay's Compute
    page checks that the worker answers, and that must not keep it from exiting idle.
    """

    _QUIET = frozenset({"/session-status", "/session-identity"})

    def __init__(self, app: ASGIApp) -> None:
        self._app = app
        self._running = 0
        self._last = time.monotonic()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("path") in self._QUIET:
            await self._app(scope, receive, send)
            return
        self._running += 1
        self._last = time.monotonic()
        try:
            await self._app(scope, receive, send)
        finally:
            self._running -= 1
            self._last = time.monotonic()

    def idle_s(self) -> float:
        return 0.0 if self._running else time.monotonic() - self._last


def _hold_lock(run: Path) -> int:
    """Hold ``run/site.lock`` for this process's life, or refuse when another holds it."""
    import fcntl

    fd = os.open(run / LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        holder = ""
        with contextlib.suppress(OSError):
            holder = (run / PID_FILE).read_text(encoding="utf-8").strip()
        raise SystemExit(
            f"another site-serve already runs for this site (pid {holder or 'unknown'})"
        ) from None
    os.set_inheritable(fd, False)
    return fd


class _FrpcKeeper:
    """Keep one frpc proxy running for the life of the site process."""

    def __init__(
        self, argv: list[str], env: dict[str, str], log_path: Path, names: tuple[str, ...]
    ) -> None:
        self._argv = argv
        self._env = env
        self._log_path = log_path
        self._names = names
        self._offset = 0
        self._stop = threading.Event()
        self._process: subprocess.Popen[bytes] | None = None
        self._thread = threading.Thread(target=self._loop, name="frpc-keeper", daemon=True)

    def start(self) -> None:
        with contextlib.suppress(OSError):
            self._offset = self._log_path.stat().st_size
        self._thread.start()

    def said(self) -> str:
        """What frpc logged since :meth:`start`."""
        try:
            with self._log_path.open("rb") as log:
                log.seek(self._offset)
                return log.read().decode("utf-8", "replace")
        except OSError:
            return ""

    def registered(self, timeout_s: float) -> bool:
        """Wait until frpc's log says the rendezvous host took every proxy it holds."""
        deadline = time.monotonic() + timeout_s
        while True:
            said = self.said()
            if all(f"[{name}] start proxy success" in said for name in self._names):
                return True
            if self._stop.is_set() or time.monotonic() >= deadline:
                return False
            time.sleep(0.2)

    def _loop(self) -> None:
        delay = 1.0
        while not self._stop.is_set():
            with self._log_path.open("ab") as log:
                self._process = subprocess.Popen(  # noqa: S603
                    self._argv,
                    env=self._env,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    preexec_fn=_die_with_parent,  # noqa: PLW1509 - the child only calls prctl
                )
            self._process.wait()
            if self._stop.wait(delay):
                return
            delay = min(delay * 2, 30.0)

    def stop(self) -> None:
        self._stop.set()
        process = self._process
        if process is not None and process.poll() is None:
            process.terminate()
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=10)
            if process.poll() is None:
                process.kill()


def _keep_last_stop(run: Path) -> None:
    """Keep how the last site-serve ended in ``run/stopped.prev.json``.

    One that wrote no ``stopped.json`` was killed, by a signal or the kernel's
    out of memory killer, before it could say why.
    """
    stopped, last = run / STOPPED_FILE, run / STOPPED_PREV_FILE
    if stopped.exists():
        with contextlib.suppress(OSError):
            os.replace(stopped, last)
        return
    try:
        pid = int((run / PID_FILE).read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return
    said = f"site-serve pid {pid} wrote no {STOPPED_FILE}: it was killed (a signal, or memory)"
    print(said, file=sys.stderr, flush=True)
    with contextlib.suppress(OSError):
        _write_private(last, json.dumps({"reason": "killed", "pid": pid, "note": said}))


def serve_site(state_dir: Path, *, idle_exit_s: float = IDLE_EXIT_S) -> None:
    """Run the site process until it is stopped or has been idle ``idle_exit_s`` seconds.

    ``idle_exit_s`` of 0 keeps it running until it is stopped.
    """
    import uvicorn

    from clio_relay.adapters.worker.frpc_unit import render_frpc_proxy_toml
    from clio_relay.adapters.worker.site_app import SiteSettings, site_app
    from clio_relay.cluster_config import ClusterRegistry
    from clio_relay.frp_proxy_naming import canonical_proxy_name
    from clio_relay.links import protocol_of, site_proxies

    run = state_dir / "run"
    lock = _hold_lock(run)
    settings: dict[str, Any] = json.loads((run / SETTINGS_FILE).read_text(encoding="utf-8"))
    cluster = str(settings["cluster"])
    port = _free_loopback_port()
    try:
        protocol = protocol_of(str(settings.get("link_mode") or "stcp"))
    except ValueError as exc:
        raise SystemExit(f"{exc} in {run / SETTINGS_FILE}") from exc
    stopped = {"reason": "stopped"}
    server: uvicorn.Server | None = None

    def request_shutdown() -> None:
        stopped["reason"] = "shutdown"
        if server is not None:
            server.should_exit = True

    raw_replaced: object = settings.get("replaced_codes")
    replaced_codes: tuple[str, ...] = ()
    if isinstance(raw_replaced, list):
        items: list[object] = raw_replaced  # pyright: ignore[reportUnknownVariableType]
        replaced_codes = tuple(item for item in items if isinstance(item, str))
    activity = _Activity(
        site_app(
            SiteSettings(
                cluster=cluster,
                session_id=str(settings["session_id"]),
                generation_id=str(settings["generation_id"]),
                api_token=str(settings["api_token"]),
                session_owner_token=str(settings["session_owner_token"]),
                state_dir=state_dir,
                port=port,
                on_shutdown=request_shutdown,
                owner_home=str(settings.get("owner_home") or ""),
                replaced_codes=replaced_codes,
            )
        )
    )

    keeper: _FrpcKeeper | None = None
    if protocol != "ssh":
        registry = ClusterRegistry.model_validate_json((run / REGISTRY_FILE).read_bytes())
        definition = registry.require(cluster)
        frpc_toml = run / FRPC_TOML
        _write_private(
            frpc_toml,
            render_frpc_proxy_toml(definition, cluster=cluster, local_port=port, protocol=protocol),
        )
        base = canonical_proxy_name(definition, cluster=cluster)
        keeper = _FrpcKeeper(
            [str(settings.get("frpc") or "frpc"), "-c", str(frpc_toml)],
            {**os.environ, **_read_env_file(run / FRP_ENV_FILE)},
            run / FRPC_LOG,
            tuple(name for _, name in site_proxies(protocol, base)),
        )
    # Relay keeps idle streams for 60 s, so the site must keep them longer.
    server = uvicorn.Server(
        uvicorn.Config(
            activity,
            host="127.0.0.1",
            port=port,
            access_log=False,
            timeout_keep_alive=300,
            ws_ping_interval=10.0,
            ws_ping_timeout=20.0,
        )
    )
    serving = server

    async def announce() -> None:
        while not serving.started:
            if serving.should_exit:
                return
            await asyncio.sleep(0.1)
        if keeper is not None:
            keeper.start()
            # Ready means reachable: until the rendezvous host takes the proxies, a
            # call from relay hears that no worker is registered for this site.
            if not await asyncio.to_thread(keeper.registered, REGISTER_WAIT_S):
                said = keeper.said().strip().splitlines()[-20:]
                print(
                    f"the rendezvous host did not take the worker's proxies in "
                    f"{REGISTER_WAIT_S:g} s; frpc said:",
                    *(said or ["nothing"]),
                    sep="\n",
                    file=sys.stderr,
                    flush=True,
                )
                stopped["reason"] = "not registered"
                serving.should_exit = True
                return
        _write_private(
            run / READY_FILE,
            json.dumps({"port": port, "pid": os.getpid(), "session_id": settings["session_id"]}),
        )

    async def idle_watch() -> None:
        if idle_exit_s <= 0:
            return
        while not serving.should_exit:
            await asyncio.sleep(min(30.0, max(idle_exit_s / 10, 0.5)))
            if activity.idle_s() >= idle_exit_s:
                stopped["reason"] = "idle"
                serving.should_exit = True

    async def main() -> None:
        tasks = [asyncio.create_task(announce()), asyncio.create_task(idle_watch())]
        try:
            await serving.serve()
        finally:
            for task in tasks:
                task.cancel()
            if keeper is not None:
                keeper.stop()

    _keep_last_stop(run)
    _write_private(run / PID_FILE, str(os.getpid()))
    try:
        asyncio.run(main())
    finally:
        with contextlib.suppress(OSError):
            (run / READY_FILE).unlink()
        _write_private(
            run / STOPPED_FILE,
            json.dumps({"reason": stopped["reason"], "pid": os.getpid(), "at": time.time()}),
        )
        os.close(lock)


def site_serve_command(
    state_dir: Annotated[
        Path, typer.Option("--state-dir", help="The worker's directory on this site.")
    ],
    idle_exit_s: Annotated[
        float,
        typer.Option(
            "--idle-exit-s",
            min=0,
            help="Exit after this long with no request from relay. 0 never exits idle.",
        ),
    ] = IDLE_EXIT_S,
) -> None:
    """Serve this site's worker: its API and its frpc proxy."""
    serve_site(state_dir.expanduser().resolve(), idle_exit_s=idle_exit_s)
