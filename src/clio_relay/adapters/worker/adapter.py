"""The ``worker`` adapter (RL11): relay's own worker, placed on a site once.

The person signs in to the site once. In that one ssh pass relay installs
itself in a private directory on the site, writes the worker's identity and
starts ``clio-relay worker site-serve`` detached. That process serves the
worker's API on loopback and, for an frp link, holds the frpc proxies the
link needs at the rendezvous server. It runs on the login node, so it starts
light and exits after ``idle_exit_s`` with no request from relay; the next
sign-in places it again (:mod:`clio_relay.login_load`). Relay then reaches it
over one held :class:`~clio_relay.links.Link` whose protocol ``link_mode``
names (``ssh``, ``stcp`` or ``xtcp``); over frp nothing uses SSH after that.

On the site the verbs run through the shared site layer (:mod:`clio_relay.site`),
the same one the ``ssh`` adapter runs over ssh, so scheduler coverage is psij's
(RL18). Every verb crosses the link as one POST to the worker's
``/adapter`` routes; a refusal on the site comes back as the same typed refusal
here. They work in relay's directory on the account (``work_dir``, by default
:data:`~clio_relay.site_outputs.SITE_AREA`, the ``ssh`` adapter's too), so the
site's JARVIS, Spack, packages and jobs are the same whatever adapter or link
reaches it. Only the worker's own runtime (``remote_dir``: its program, settings,
pid and frpc) is apart.

What relay keeps between restarts is ``worker-link.json`` in the adapter's
state directory (0600): ids, the API token, the session owner token, the stcp
secret and the port. A restarted relay reconnects from it over the same link.

An update needs no new sign-in. A worker built from other relay code, or placed
for another ``link_mode``, is replaced through itself over the link it still
answers on: relay writes the placement script into the old worker's private run
directory, runs it there as a command, and the new worker starts beside the old
one in the other of two directories (``remote_dir`` and ``remote_dir/next``).
Once the new worker answers, relay stores its link and retires the old worker:
at once, or after the commands still running on it. Jobs, forwards and the
login hop keep running, as they live in ``work_dir`` and their own processes.
``worker-replaced.json`` records the last replacement, and ``describe`` reports
it. Only a worker relay can no longer reach, or a link an older relay stored,
asks for the sign-in, which places a current one
(:mod:`clio_relay.adapters.worker.link`).
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import importlib
import json
import logging
import os
import posixpath
import re
import secrets
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, cast

from packaging.version import InvalidVersion, Version
from pydantic import BaseModel, ValidationError

import clio_relay
from clio_relay import jarvis_batch, jarvis_plan, programs
from clio_relay.adapters.base import (
    BaseAdapter,
    Reach,
    SignInNeed,
    SiteInfo,
    VaultOp,
    VaultStoreChoice,
    Verb,
)
from clio_relay.adapters.ssh import errors as ssh_errors
from clio_relay.adapters.ssh import hosts as ssh_hosts
from clio_relay.adapters.worker import ownership, placement, reconnect, shared
from clio_relay.adapters.worker.batch_ssh import batch_ssh
from clio_relay.adapters.worker.config import (
    Rendezvous,
    WorkerConfig,
    WorkerLink,
    WorkerReplacement,
    read_rendezvous_token,
)
from clio_relay.adapters.worker.files import WorkerFileAccess
from clio_relay.adapters.worker.own_wheel import RelayInstall, relay_install
from clio_relay.adapters.worker.placement import READY_MARKER as READY_MARKER
from clio_relay.jobs.handles import (
    Endpoint,
    ExecResult,
    FileAccess,
    JobHandle,
    JobStatus,
    StallReport,
)
from clio_relay.jobs.records import new_id
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, ServiceSpec
from clio_relay.quoting import quoted
from clio_relay.serve.config import Rendezvous as ServeRendezvous
from clio_relay.serve.config import ServeLink
from clio_relay.site_prune import (
    jobs_script,
    parse_live,
    parse_report,
    prune_script,
    site_keeps,
)

if TYPE_CHECKING:
    from filelock import BaseFileLock

    from clio_relay.adapters.worker.link import WorkerConnection
    from clio_relay.links import LinkPath

WORKER_LINK_FILE = "worker-link.json"
WORKER_KEY_FILE = "worker-key"
WORKER_REPLACED_FILE = "worker-replaced.json"
ADAPTER_ROUTE_PREFIX = "/adapter"
# The worker's API answers at most 8 MiB per response; base64 adds a third.
_MAX_EXEC_OUTPUT_BYTES = 2 * 1024 * 1024
_CONNECT_ATTEMPTS = 20
_CALL_S = 120.0
_PROBE_S = 15.0
# How long one exec poll waits on the site for output news before answering.
_EXEC_POLL_WAIT_S = 20.0
# A replacement places the new worker in the other of two directories, the site's
# worker directory and this one under it, so the old one runs on while it does.
_NEXT_SLOT = "next"
# Installing relay and fetching frpc on the site, through the old worker.
_REPLACE_S = 900.0
# How often a relay waiting on another's placement looks whether it finished.
_PLACEMENT_POLL_S = 0.5
_UPLOAD_CHUNK_BYTES = 1024 * 1024
# A replacement that failed is not tried again for this long; the calls get the sign-in.
_REPLACE_RETRY_S = 300.0
_background: set[asyncio.Task[Any]] = set()

log = logging.getLogger(__name__)
# --- the askpass seam (W6) -------------------------------------------------


def _askpass() -> Any | None:
    try:
        return importlib.import_module("clio_relay.asks.askpass")
    except ModuleNotFoundError as exc:
        if exc.name not in ("clio_relay.asks", "clio_relay.asks.askpass"):
            raise
        return None


def register_ssh_sign_in(
    site_id: str, starter: Callable[[Mapping[str, str]], Awaitable[None]]
) -> bool:
    """Offer the sign-in to relay's sign-in page. Returns whether asks is there."""
    module = _askpass()
    if module is None:
        return False
    module.register_sign_in(site_id, starter)
    return True


def _why(refusal: Refusal) -> str | None:
    """Return a refusal's plain reason, for the sign-in ask."""
    why = refusal.data.get("why")
    return why if isinstance(why, str) else None


def _env_key(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12].upper()


def _base_dir(remote_dir: str) -> str:
    """Return the site's worker directory, for a worker in it or in its ``next`` slot."""
    trimmed = remote_dir.rstrip("/")
    head, _, tail = trimmed.rpartition("/")
    return head if tail == _NEXT_SLOT and head else trimmed


def _newer(version: str, than: str) -> bool:
    try:
        return Version(version) > Version(than)
    except InvalidVersion:
        return False


class WorkerAdapter(BaseAdapter[WorkerConfig]):
    """A site reached through relay's own placed worker."""

    name: ClassVar[str] = "worker"
    Config: ClassVar[type[BaseModel]] = WorkerConfig
    implements: ClassVar[frozenset[Verb]] = frozenset(
        {"describe", "run", "exec", "files", "serve", "vault"}
    )
    # The site's local adapter hands a package job to jarvis ppl submit.
    runs_packages: ClassVar[bool] = True
    # and reads the port the package bound from JARVIS, so relay forwards that one.
    reads_service_runtimes: ClassVar[bool] = True

    @classmethod
    def reaches(cls, config: BaseModel) -> Reach | None:
        assert isinstance(config, WorkerConfig)
        host, user = ssh_hosts.destination(config.ssh_profile, config.ssh_config_file)
        # Each link protocol is its own placed worker, so it is its own endpoint.
        return Reach(host, user, config.mode())

    # --- link state -----------------------------------------------------

    @property
    def link_path(self) -> Path:
        return self.context.state_dir / WORKER_LINK_FILE

    def load_link(self) -> WorkerLink | None:
        """Return the stored link, or ``None`` before the first sign-in."""
        try:
            raw = self.link_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        try:
            return WorkerLink.model_validate_json(raw)
        except ValidationError:
            return None

    def _store_link(self, link: WorkerLink) -> None:
        self.context.state_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.link_path.with_name(f".{WORKER_LINK_FILE}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(link.model_dump_json())
        os.replace(tmp, self.link_path)

    def _site_key(self) -> str:
        """Return the name of this site's worker on the site, kept in relay's state for it.

        A site id is a name in one relay's ``sites.yaml``, so two relays (two CLIO homes)
        can both name an account's site ``ares``. A key made from the id put both workers
        in one directory, and placing one stopped the other. A site with a link placed
        before the key was kept goes on with the id's key, so its worker keeps its place.
        """
        path = self.context.state_dir / WORKER_KEY_FILE
        try:
            key = path.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            key = ""
        link = self.load_link()
        foreign = not ownership.same_home(
            ownership.read_recorded_home(self.context.state_dir), self.context.state_dir
        ) or (link is not None and not ownership.same_home(link.owner_home, self.context.state_dir))
        if not foreign and re.fullmatch(r"[0-9a-f]{12}", key):
            ownership.record_home(self.context.state_dir)
            return key
        key = (
            _env_key(self.context.site_id).lower()
            if (not foreign and self.link_path.exists())
            else secrets.token_hex(6)
        )
        self.context.state_dir.mkdir(parents=True, exist_ok=True)
        path.write_text(key, encoding="utf-8")
        ownership.record_home(self.context.state_dir)
        return key

    @property
    def _who(self) -> str:
        return ssh_errors.who(self.context.title, self.config.ssh_profile)

    def _remote_dir(self) -> str:
        return self.config.remote_dir or f"~/.local/share/clio-relay/worker/{self._site_key()}"

    def _link_rendezvous(self) -> Rendezvous:
        rendezvous = self.config.link_rendezvous()
        if rendezvous is None:
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                "this link mode needs a rendezvous server in the site's settings, or switch "
                "Link mode to ssh",
            )
        return rendezvous

    def _rendezvous(self) -> tuple[Rendezvous, str]:
        rendezvous = self._link_rendezvous()
        token: str | None = None
        if rendezvous.token:
            token = rendezvous.token.strip()
        if not token:
            token = read_rendezvous_token(self.context.state_dir, site_id=self.context.site_id)
        if not token and rendezvous.token_file:
            token = Path(rendezvous.token_file).expanduser().read_text(encoding="utf-8").strip()
        if not token and rendezvous.token_env:
            token = os.environ.get(rendezvous.token_env)
        if not token:
            token = os.environ.get("CLIO_RELAY_FRP_TOKEN")
        if not token:
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                "the rendezvous server needs an authentication token in the site's settings",
            )
        return rendezvous, token

    def _site_definition(self, link: WorkerLink) -> Any:
        """Return the frp settings the site's frpc proxies log in with."""
        from clio_relay.cluster_config import ClusterDefinition, FrpTransportConfig

        rendezvous, _ = self._rendezvous()
        return ClusterDefinition(
            name=link.cluster,
            ssh_host=self.config.ssh_profile,
            frp_transport=FrpTransportConfig(
                protocol=rendezvous.protocol,
                server_addr=rendezvous.site_address or rendezvous.address,
                server_port=rendezvous.site_port or rendezvous.port,
                token_env="CLIO_RELAY_FRP_TOKEN",
                stcp_secret_env="CLIO_RELAY_STCP_SECRET",
                proxy_name=link.proxy_name,
                identity_anchor="preshared_link_secret",
                stun_server=rendezvous.stun_server,
            ),
        )

    # --- placement: the one ssh pass ------------------------------------

    def _relay_install(self) -> RelayInstall:
        """Return the relay the site installs: the settings' own, else this computer's."""
        if self.config.relay_wheel:
            return RelayInstall(wheel=Path(self.config.relay_wheel).expanduser())
        if self.config.relay_requirement:
            return RelayInstall(requirement=self.config.relay_requirement)
        return relay_install(self.context.state_dir / "relay-wheel")

    def placement_script(
        self,
        link: WorkerLink,
        *,
        session_owner_token: str,
        remote_dir: str | None = None,
        also_stop: tuple[str, ...] = (),
    ) -> str:
        """Return the bash script that places the worker in ``remote_dir``.

        The sign-in's one ssh pass runs it, or the old worker for a replacement.
        """
        frp = link.link_mode != "ssh"
        return placement.script(
            self.config,
            link,
            session_owner_token=session_owner_token,
            token=self._rendezvous()[1] if frp else "",
            remote_dir=remote_dir or self._remote_dir(),
            definition=self._site_definition(link) if frp else None,
            relay=self._relay_install(),
            also_stop=also_stop,
        )

    def sign_in_argv(self) -> list[str]:
        """Return the sign-in ssh command. It asks through askpass, never a terminal."""
        argv = ["ssh", "-T", "-o", "BatchMode=no"]
        if self.config.ssh_config_file:
            argv += ["-F", str(Path(self.config.ssh_config_file).expanduser())]
        return [*argv, self.config.ssh_profile, "bash", "-s"]

    def ssh_argv(self) -> list[str]:
        """Return the base ``ssh`` argv (program, options, host) for ``serve``.

        It never prompts; ``serve`` adds its own flags (``-N -L``) before the host.
        """
        argv = ["ssh", "-o", "BatchMode=yes"]
        if self.config.ssh_config_file:
            argv += ["-F", str(Path(self.config.ssh_config_file).expanduser())]
        return [*argv, self.config.ssh_profile]

    def held_link_path(self) -> LinkPath | None:
        """Return the held link's path as it stands now, asking the site nothing.

        None before the first sign-in, or while this relay holds no link to the worker.
        """
        link = self.load_link()
        if link is None:
            return None
        with shared.lock:
            held = shared.connections.get(self._connection_key(link))
        return held.path() if held is not None else None

    def serve_link(self) -> ServeLink | None:
        """Return the worker link's rendezvous and site frpc, for a service here.

        A service on this site then meets the desktop through the same frps the
        worker's link uses, with the frpc the sign-in placed, and tries the
        direct path when the link does (``xtcp``). Before the first sign-in,
        for an ``ssh`` link, or with no rendezvous for the link, there is none,
        and the serve settings choose.
        """
        link = self.load_link()
        if link is None or link.link_mode == "ssh":
            return None
        try:
            rendezvous = self._link_rendezvous()
        except Refusal:
            return None
        token_file = rendezvous.token_file
        token_env = rendezvous.token_env
        token_store_key: str | None = None
        if token_file is None and token_env is None:
            if read_rendezvous_token(self.context.state_dir, site_id=self.context.site_id):
                from clio_relay.secrets import worker_rendezvous_key

                token_store_key = worker_rendezvous_key(self.context.site_id)
            else:
                token_env = "CLIO_RELAY_FRP_TOKEN"
        return ServeLink(
            rendezvous=ServeRendezvous(
                address=rendezvous.address,
                port=rendezvous.port,
                protocol=rendezvous.protocol,
                token_file=token_file,
                token_env=token_env,
                token_store_key=token_store_key,
                direct=link.link_mode == "xtcp",
                stun_server=rendezvous.stun_server,
            ),
            frpc=self.config.site_frpc or f"{link.remote_dir.rstrip('/')}/bin/frpc",
            address=rendezvous.site_address,
            port=rendezvous.site_port,
        )

    async def connect(
        self,
        env: Mapping[str, str] | None = None,
        *,
        batch: bool = False,
        instead_of: WorkerLink | None = None,
    ) -> WorkerLink:
        """Place the worker in one ssh pass, then hold the link to it.

        ``env`` is the askpass environment the sign-in page hands over. When
        ``batch`` is true, placement uses ``BatchMode=yes`` with no askpass and
        a bounded timeout so an offline worker can restart without prompting.

        Every relay on this computer that shares the site's state places it one at a
        time (:meth:`_placement_lock`). ``instead_of`` is the link that stopped
        answering: when another relay placed a worker meanwhile and it answers, that
        one is kept and nothing is placed again.
        """
        lock = await self._placement_lock(
            Refusal(
                RefusalReason.UNREACHABLE,
                f"could not place the worker on {self.context.title}: another placement "
                "of it under way did not finish",
                why="another placement of it under way did not finish",
            )
        )
        try:
            if instead_of is not None:
                current = self.load_link()
                if (
                    current is not None
                    and current.generation_id != instead_of.generation_id
                    and await self._unusable(current) is None
                ):
                    try:
                        await self._connection(link=current, strict=True, restart=False)
                    except Refusal:
                        pass
                    else:
                        log.info(
                            "kept the worker another relay placed on %s meanwhile",
                            self.context.title,
                        )
                        return current
            return await self._place(env, batch=batch)
        finally:
            lock.release()

    async def _placement_lock(self, busy: Refusal) -> BaseFileLock:
        """Take the one lock under which relays on this computer place the site's worker.

        Relays that share a state directory (a host runs one per conversation) find a
        stopped worker together. Placed together, each one's placement stopped the
        others' workers and reinstalled relay under a worker another had just started.
        ``busy`` is the refusal when the lock stays held too long. The caller releases
        the lock it returns.
        """
        from filelock import FileLock, Timeout

        self.context.state_dir.mkdir(parents=True, exist_ok=True)
        lock = FileLock(
            str(self.context.state_dir / f".{WORKER_LINK_FILE}.replace.lock"), thread_local=False
        )
        deadline = time.monotonic() + _REPLACE_S
        # Tried without blocking, so a caller that stops waiting leaves no lock behind.
        while True:
            try:
                lock.acquire(timeout=0)
            except Timeout:
                if time.monotonic() >= deadline:
                    raise busy from None
                await asyncio.sleep(_PLACEMENT_POLL_S)
            else:
                return lock

    async def _place(self, env: Mapping[str, str] | None, *, batch: bool) -> WorkerLink:
        from clio_relay.adapters.worker.link import relay_code

        key = self._site_key()
        remote_dir = self.config.remote_dir or f"~/.local/share/clio-relay/worker/{key}"
        link = WorkerLink(
            cluster=f"worker-{key}",
            session_id=new_id("session"),
            generation_id=new_id("generation"),
            api_token=secrets.token_urlsafe(32),
            stcp_secret=secrets.token_urlsafe(32),
            proxy_name=f"clio-worker-{secrets.token_hex(8)}",
            port=0,
            remote_dir=remote_dir,
            session_owner_token=secrets.token_urlsafe(48),
            link_mode=self.config.mode(),
            placed_by=await asyncio.to_thread(relay_code),
            owner_home=ownership.canonical_home(self.context.state_dir),
        )
        assert link.session_owner_token is not None
        # It may fetch relay's own wheel, so off the event loop. A sign-in leaves one
        # worker on the site: one a replacement placed in the next slot stops too.
        script = await asyncio.to_thread(
            lambda: self.placement_script(
                link,
                session_owner_token=cast(str, link.session_owner_token),
                also_stop=(f'"$D/{_NEXT_SLOT}"',),
            )
        )
        self._drop_connection()
        run_env = reconnect.batch_env(os.environ) if batch else {**os.environ, **(env or {})}
        raw_argv = reconnect.batch_argv(self.sign_in_argv()) if batch else self.sign_in_argv()
        argv = programs.resolved(raw_argv, run_env)
        if argv is None:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                programs.missing("ssh"),
                command="ssh",
            )
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=run_env,
            start_new_session=os.name == "posix",
        )
        try:
            comm = process.communicate(script.encode("utf-8"))
            out, err = (
                await asyncio.wait_for(comm, reconnect.SILENT_CONNECT_TIMEOUT_S)
                if batch
                else await comm
            )
        except TimeoutError as exc:
            with contextlib.suppress(ProcessLookupError, OSError):
                process.kill()
            raise Refusal(
                RefusalReason.TIMEOUT,
                f"restarting the worker on {self.context.title} took over "
                f"{reconnect.SILENT_CONNECT_TIMEOUT_S:g} s",
            ) from exc
        except asyncio.CancelledError:
            # A declined or cancelled sign-in: the placement ssh must not go on.
            with contextlib.suppress(ProcessLookupError, OSError):
                process.kill()
            raise
        stdout = out.decode("utf-8", "replace")
        ready = next((line for line in stdout.splitlines() if line.startswith(READY_MARKER)), None)
        if process.returncode != 0 or ready is None:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"placing the worker on {self.context.title} failed "
                f"(exit {process.returncode}): {quoted(err, 'no output')}",
            )
        remote_dir, _, document = ready[len(READY_MARKER) :].partition(" ")
        report = json.loads(document)
        link = link.model_copy(update={"port": int(report["port"]), "remote_dir": remote_dir})
        self._store_link(link)
        await self._connection(link=link, attempts=_CONNECT_ATTEMPTS, strict=True, restart=False)
        reconnect.clear_failure(reconnect.site_key(self))
        return link

    # --- the held link ----------------------------------------------------

    @staticmethod
    def _connection_key(link: WorkerLink) -> str:
        return f"{link.cluster}/{link.generation_id}"

    def _drop_connection(self, link: WorkerLink | None = None) -> None:
        link = link or self.load_link()
        if link is None:
            return
        with shared.lock:
            held = shared.connections.pop(self._connection_key(link), None)
        if held is not None:
            held.close()

    async def _usable_link(self) -> WorkerLink:
        """Return the stored link; an outdated worker is replaced through itself first."""
        from clio_relay.adapters.worker.link import relay_code

        link = self.load_link()
        if link is None:
            raise Refusal(
                RefusalReason.NEEDS_SIGN_IN,
                f"sign in to {self._who} to place the worker there",
                provider="ssh",
            )
        foreign = ownership.foreign_home_refusal(
            link.owner_home, self.context.state_dir, self.context.title
        )
        if foreign is not None:
            raise foreign
        superseded = ownership.superseded_refusal(
            await asyncio.to_thread(relay_code), link.replaced_codes, self.context.title
        )
        if superseded is not None:
            raise superseded
        unusable = await self._unusable(link)
        if unusable is None:
            return link
        return await self._replaced(link, unusable)

    async def _connection(
        self,
        *,
        attempts: int = 1,
        link: WorkerLink | None = None,
        strict: bool = False,
        restart: bool = True,
    ) -> WorkerConnection:
        """Return the held link to the worker, brought up when it is not.

        With no ``link``, the stored one, after replacing an outdated worker. A given
        ``link`` is used as it is, as a replacement and the commands still running on
        a replaced worker do, so that worker may speak an older protocol unless
        ``strict``.
        """
        from clio_relay.adapters.worker.link import REPLACE_FROM_PROTOCOL, WORKER_PROTOCOL

        allow_restart = restart and (link is None or strict)
        oldest = WORKER_PROTOCOL if link is None or strict else REPLACE_FROM_PROTOCOL
        if link is None:
            link = await self._usable_link()
        key = self._connection_key(link)
        with shared.lock:
            held = shared.connections.get(key)
        if held is not None and held.connected:
            return held
        # Calls that arrive together share one bring-up: a call that finds one under
        # way waits for its result rather than starting another after it.
        loop = asyncio.get_running_loop()
        while True:
            with shared.lock:
                under_way = shared.bring_ups.setdefault(loop, {}).get(key)
                if under_way is None or under_way.task.done():
                    task = loop.create_task(
                        self._connect(link, key, attempts, oldest, allow_restart)
                    )
                    under_way = shared.BringUp(task, attempts)
                    shared.bring_ups[loop][key] = under_way
                    task.add_done_callback(lambda done: shared.bring_up_done(loop, key, done))
            if under_way.attempts >= attempts:
                return await under_way.share()
            # A placement tries longer than a read: let the read's finish, then try.
            with contextlib.suppress(Exception):
                return await under_way.share()

    async def _unusable(self, link: WorkerLink) -> Refusal | None:
        """Return why the stored link can't be used, from what relay holds, or ``None``."""
        from clio_relay.adapters.worker.link import relay_code

        if link.session_owner_token is None:
            return self._outdated(
                "its link was stored by an older version", "was placed by an older release"
            )
        if link.placed_by != await asyncio.to_thread(relay_code):
            # Two builds can share a version string yet still differ in code.
            return Refusal(
                RefusalReason.NEEDS_SIGN_IN,
                f"the worker on {self.context.title} runs different code than this relay; "
                "sign in again to replace it",
                provider="ssh",
                why="the worker there runs different code than this relay, so it is replaced",
            )
        if link.link_mode != self.config.mode():
            return Refusal(
                RefusalReason.NEEDS_SIGN_IN,
                f"the worker on {self.context.title} was placed for {link.link_mode}, and "
                f"the site now asks for {self.config.mode()}; sign in again to "
                "place it for the new link",
                provider="ssh",
                why=f"the worker there was placed for the {link.link_mode} link, and the site "
                f"now uses {self.config.mode()}",
            )
        return None

    async def _connect(
        self,
        link: WorkerLink,
        key: str,
        attempts: int,
        oldest: int,
        allow_restart: bool = False,
    ) -> WorkerConnection:
        from clio_relay.adapters.worker.link import WorkerOutdated
        from clio_relay.links import LinkFailed

        with shared.lock:
            held = shared.connections.get(key)
        if held is not None and held.connected:
            return held
        if held is not None:
            self._drop_connection(link)
        last: Exception | None = None
        for attempt in range(attempts):
            connection = self._new_connection(link, oldest)
            try:
                await asyncio.to_thread(connection.connect)
            except asyncio.CancelledError:
                # The connect goes on in its thread; closing stops the link it is
                # starting, so nothing it started keeps listening.
                connection.close()
                raise
            except WorkerOutdated as exc:
                raise self._outdated(str(exc), "was placed by an older release") from exc
            except Exception as exc:  # noqa: BLE001 - every failure is the same refusal
                last = exc
                if attempt + 1 < attempts:
                    await asyncio.sleep(1.0)
                continue
            with shared.lock:
                displaced = shared.connections.get(key)
                if displaced is not None and displaced.connected:
                    # Another event loop brought the link up meanwhile; keep that one.
                    keep, extra = displaced, connection
                else:
                    shared.connections[key] = connection
                    keep, extra = connection, displaced
            if extra is not None:
                extra.close()
            return keep
        failed = last if isinstance(last, LinkFailed) else None
        facts: dict[str, Any] = {"link_mode": link.link_mode}
        if failed is not None:
            facts["link"] = failed.path.model_dump(mode="json")
        idle = (
            f" It exits after {self.config.idle_exit_s} s with no request from this computer."
            if self.config.idle_exit_s
            else ""
        )
        if failed is not None and failed.site_gone:
            # No worker is registered on the site's end: no protocol, fallback or punch
            # can carry the link, whichever link_mode asked for it, until it is placed.
            refusal = Refusal(
                RefusalReason.NEEDS_SIGN_IN,
                f"the worker on {self.context.title} is not running: the rendezvous host "
                f"has no worker registered for it.{idle} Sign in again to place it",
                provider="ssh",
                why="the worker there is not running any more",
                **facts,
            )
            if allow_restart:
                return await reconnect.restart(self, refusal, link)
            raise refusal
        if failed is not None and failed.path.requested == "xtcp" and failed.path.fallback:
            raise Refusal(
                RefusalReason.PUNCH_FAILED,
                f"could not reach the worker on {self.context.title}: the hole punch "
                f"failed and its {failed.path.fallback.to} fallback did not answer either "
                f"({last})",
                why=f"could not reach the worker there: the hole punch failed and its "
                f"{failed.path.fallback.to} fallback did not answer either",
                **facts,
            )
        refusal = Refusal(
            RefusalReason.NEEDS_SIGN_IN,
            f"the worker on {self.context.title} did not answer over its {link.link_mode} "
            f"link ({last}).{idle} Sign in again to place it",
            provider="ssh",
            why=f"the worker there did not answer over its {link.link_mode} link",
            **facts,
        )
        if allow_restart:
            return await reconnect.restart(self, refusal, link)
        raise refusal

    def _outdated(self, why: str, plain: str) -> Refusal:
        """Refuse a worker another relay placed; ``plain`` finishes "the worker there …"."""
        return Refusal(
            RefusalReason.NEEDS_SIGN_IN,
            f"the worker on {self.context.title} was placed by another release ({why}); "
            "sign in again to replace it",
            provider="ssh",
            why=f"the worker there {plain}, so it is replaced",
        )

    def _new_connection(self, link: WorkerLink, oldest: int | None = None) -> WorkerConnection:
        """Return an unconnected link to the placed worker."""
        from clio_relay.adapters.worker.link import WORKER_PROTOCOL, connection_for

        label = f"link to the worker on {self.context.title}"
        return connection_for(
            link,
            label,
            ssh_argv=self.ssh_argv,
            rendezvous=self._rendezvous,
            oldest_protocol=WORKER_PROTOCOL if oldest is None else oldest,
        )

    # --- replacing an outdated worker, with no sign-in --------------------

    async def _replaced(self, old: WorkerLink, refusal: Refusal) -> WorkerLink:
        """Replace the outdated worker through itself, once for every call that found it.

        The site is signed in already: the old worker still answers over its link, so
        relay places the new one through it and needs no ssh. Only a worker relay can
        no longer reach, or a replacement that fails, ends in the sign-in ``refusal``.
        """
        if old.session_owner_token is None:
            raise refusal
        key = self._connection_key(old)
        failed = shared.replace_failed.get(key)
        if failed is not None and time.monotonic() - failed[0] < _REPLACE_RETRY_S:
            raise failed[1]
        loop = asyncio.get_running_loop()
        with shared.lock:
            under_way = shared.replacing.setdefault(loop, {})
            task = under_way.get(key)
            if task is None or task.done():
                task = loop.create_task(self._replace(old, refusal))
                under_way[key] = task

                def forget(done: asyncio.Task[Any]) -> None:
                    with shared.lock:
                        if under_way.get(key) is done:
                            del under_way[key]
                    if done.cancelled():
                        return
                    error = done.exception()
                    if isinstance(error, Refusal):
                        shared.replace_failed[key] = (time.monotonic(), error)

                task.add_done_callback(forget)
        # A call that stops waiting leaves it to finish: half a replacement would leave
        # a new worker placed and no link to it.
        return await asyncio.shield(task)

    async def _replace(self, old: WorkerLink, refusal: Refusal) -> WorkerLink:
        """Replace the worker once among the relays on this computer that share its link."""
        busy = self._not_replaced(refusal, "another placement of it under way did not finish")
        lock = await self._placement_lock(busy)
        try:
            current = self.load_link()
            if current is None:
                raise refusal
            if current != old:
                # Another relay on this computer replaced it meanwhile.
                if await self._unusable(current) is None:
                    return current
                old = current
            return await self._place_through(old, refusal)
        finally:
            lock.release()

    async def _place_through(self, old: WorkerLink, refusal: Refusal) -> WorkerLink:
        """Place the new worker beside the old one, by a command the old one runs."""
        from clio_relay.adapters.worker.link import relay_code

        try:
            previous = await self._connection(link=old)
        except Refusal as exc:
            raise self._not_replaced(refusal, _why(exc) or exc.message) from exc
        my_code = await asyncio.to_thread(relay_code)
        blocked = ownership.check_remote_status(
            previous.status,
            state_dir=self.context.state_dir,
            my_code=my_code,
            title=self.context.title,
        )
        if blocked is not None:
            raise blocked
        theirs = previous.status.get("relay_version")
        theirs = theirs if isinstance(theirs, str) else None
        if theirs is not None and _newer(theirs, clio_relay.__version__):
            # Replacing it would place older code, and that relay would replace it back.
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"the worker on {self.context.title} runs version {theirs}, newer than this "
                f"release ({clio_relay.__version__}), so it is left in place. Restart "
                "the app so that it runs the newer release too",
                why=f"the worker there runs a newer version ({theirs}) than this release",
            )
        base = _base_dir(old.remote_dir)
        target = posixpath.join(base, _NEXT_SLOT) if old.remote_dir.rstrip("/") == base else base
        link = WorkerLink(
            cluster=old.cluster,
            session_id=new_id("session"),
            generation_id=new_id("generation"),
            api_token=secrets.token_urlsafe(32),
            stcp_secret=secrets.token_urlsafe(32),
            proxy_name=f"clio-worker-{secrets.token_hex(8)}",
            port=0,
            remote_dir=target,
            session_owner_token=secrets.token_urlsafe(48),
            link_mode=self.config.mode(),
            placed_by=my_code,
            owner_home=ownership.canonical_home(self.context.state_dir),
            replaced_codes=ownership.next_replaced_codes(
                old.replaced_codes, old.placed_by, previous.status.get("relay_code")
            ),
        )
        script = await asyncio.to_thread(
            lambda: self.placement_script(
                link, session_owner_token=cast(str, link.session_owner_token), remote_dir=target
            )
        )
        # In the old worker's own run directory, which only the account reads.
        path = posixpath.join(old.remote_dir.rstrip("/"), "run", f"place-{link.generation_id}.sh")
        try:
            await self._upload(old, path, script.encode("utf-8"))
            result = await self._exec_on(
                old,
                ["bash", path],
                timeout_s=_REPLACE_S,
                max_output_bytes=256 * 1024,
                on_stall=None,
            )
        except Refusal as exc:
            raise self._not_replaced(
                refusal, f"placing the new worker failed: {exc.message}"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                await self.call("/files/delete", {"path": path}, timeout_s=_CALL_S, link=old)
        ready = next(
            (line for line in result.stdout.splitlines() if line.startswith(READY_MARKER)), None
        )
        if result.exit_code != 0 or ready is None:
            said = result.stderr.strip().splitlines()[-20:]
            raise self._not_replaced(
                refusal,
                f"placing the new worker failed (exit {result.exit_code}): "
                + quoted("\n".join(said), "no output"),
            )
        remote_dir, _, document = ready[len(READY_MARKER) :].partition(" ")
        link = link.model_copy(
            update={"port": int(json.loads(document)["port"]), "remote_dir": remote_dir}
        )
        try:
            await self._connection(link=link, attempts=_CONNECT_ATTEMPTS)
        except Refusal as exc:
            # The old worker and its link stay; the next call tries again, after a while.
            raise self._not_replaced(
                refusal, f"the new worker did not answer: {_why(exc) or exc.message}"
            ) from exc
        self._store_link(link)
        retired, still = await self._retire(old, previous)
        record = WorkerReplacement(
            at=datetime.now(UTC).isoformat(timespec="seconds"),
            previous_version=theirs,
            version=clio_relay.__version__,
            previous_dir=old.remote_dir,
            remote_dir=link.remote_dir,
            previous_link_mode=old.link_mode,
            link_mode=link.link_mode,
            reason=_why(refusal) or refusal.message,
            retired=retired,
            still_running=still,
        )
        self._store_replacement(record)
        log.info(
            "replaced the worker on %s through the old one, with no sign-in: %s",
            self.context.title,
            record.model_dump_json(),
        )
        return link

    def _not_replaced(self, refusal: Refusal, why: str) -> Refusal:
        """The sign-in, when relay could not replace the worker through the old one."""
        return Refusal(
            RefusalReason.NEEDS_SIGN_IN,
            f"{refusal.message}. It could not be replaced through the running worker: {why}",
            **{**refusal.data, "replace_failed": why},
        )

    async def _upload(self, link: WorkerLink, path: str, data: bytes) -> None:
        """Write ``data`` to ``path`` on the site, through ``link``'s worker, in chunks."""
        offset = 0
        while True:
            chunk = data[offset : offset + _UPLOAD_CHUNK_BYTES]
            final = offset + len(chunk) >= len(data)
            await self.call(
                "/files/write-chunk",
                {
                    "path": path,
                    "data": base64.b64encode(chunk).decode("ascii"),
                    "overwrite": True,
                    "offset": offset,
                    "final": final,
                },
                timeout_s=300,
                link=link,
            )
            offset += len(chunk)
            if final:
                return

    async def _retire(self, old: WorkerLink, previous: WorkerConnection) -> tuple[Any, int]:
        """Stop the replaced worker, unless commands still run on it.

        This relay's commands on it keep polling it, and it stops after the last
        (:meth:`_unpin`). Another relay's go on too: then it exits idle after them.
        """
        key = self._connection_key(old)
        with shared.lock:
            pinned = shared.pins.get(key, 0)
            if pinned:
                shared.retiring[key] = lambda: self._stop_replaced(old)
        if pinned:
            return "after its commands", pinned
        try:
            status = await asyncio.to_thread(
                previous.request_json,
                method="GET",
                path="/session-status",
                response_timeout_seconds=30.0,
            )
        except Exception:  # noqa: BLE001 - then it reports no commands
            status = {}
        running = (
            cast(dict[str, Any], status).get("execs_running") if isinstance(status, dict) else None
        )
        if isinstance(running, int) and running > 0:
            self._drop_connection(old)
            return "idle", running
        await self._stop_replaced(old)
        return "stopped", 0

    async def _stop_replaced(self, old: WorkerLink) -> None:
        """Stop a replaced worker over its held link, and let the link go."""
        with shared.lock:
            held = shared.connections.pop(self._connection_key(old), None)
        if held is None:
            return
        try:
            await shared.in_daemon_thread(
                lambda: held.request_json(
                    method="POST", path="/shutdown", body={}, response_timeout_seconds=10.0
                )
            )
        except Exception as exc:  # noqa: BLE001 - it exits idle then
            log.warning(
                "the replaced worker in %s did not take the shutdown: %s", old.remote_dir, exc
            )
        finally:
            held.close()

    def _pin(self, link: WorkerLink) -> None:
        key = self._connection_key(link)
        with shared.lock:
            shared.pins[key] = shared.pins.get(key, 0) + 1

    def _unpin(self, link: WorkerLink) -> None:
        key = self._connection_key(link)
        with shared.lock:
            left = shared.pins.get(key, 0) - 1
            if left > 0:
                shared.pins[key] = left
                retire = None
            else:
                shared.pins.pop(key, None)
                retire = shared.retiring.pop(key, None)
        if retire is not None:
            task = asyncio.get_running_loop().create_task(retire())
            _background.add(task)
            task.add_done_callback(_background.discard)

    @property
    def _replacement_path(self) -> Path:
        return self.context.state_dir / WORKER_REPLACED_FILE

    def _store_replacement(self, record: WorkerReplacement) -> None:
        tmp = self._replacement_path.with_name(f".{WORKER_REPLACED_FILE}.tmp")
        tmp.write_text(record.model_dump_json(), encoding="utf-8")
        os.replace(tmp, self._replacement_path)

    def last_replacement(self) -> WorkerReplacement | None:
        """Return the last replacement of the site's worker with no sign-in, if any."""
        try:
            return WorkerReplacement.model_validate_json(
                self._replacement_path.read_text(encoding="utf-8")
            )
        except (OSError, ValidationError):
            return None

    async def shutdown(self) -> list[dict[str, Any]]:
        """Stop the placed worker and relay's link to it. Jobs keep running.

        Bring-up and the request run in daemon threads, so that a caller's timeout
        never leaves a thread that holds the interpreter open.
        """
        link = self.load_link()
        if link is None or link.session_owner_token is None:
            return []
        with shared.lock:
            held = shared.connections.pop(self._connection_key(link), None)
        connection = held if held is not None and held.connected else None
        if connection is None:
            if held is not None:
                held.close()
            connection = self._new_connection(link)
            try:
                await shared.in_daemon_thread(connection.connect)
            except Exception as exc:
                connection.close()
                raise Refusal(
                    RefusalReason.UNREACHABLE,
                    f"the worker on {self.context.title} did not answer ({exc}). It may "
                    "have exited idle already",
                ) from exc
        try:
            answer = await shared.in_daemon_thread(
                lambda: connection.request_json(
                    method="POST", path="/shutdown", body={}, response_timeout_seconds=10.0
                )
            )
        except Exception as exc:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"the worker on {self.context.title} did not take the shutdown ({exc})",
            ) from exc
        finally:
            connection.close()
        # The worker is gone, so is its link: the next use signs in at once, and a
        # second shutdown (site clean runs one) has nothing to wait on.
        self.link_path.unlink(missing_ok=True)
        answered = cast(dict[str, Any], answer) if isinstance(answer, dict) else {}
        pid = answered.get("pid")
        stopped: dict[str, Any] = {
            "kind": "site_serve",
            "detail": f"worker site-serve in {link.remote_dir}"
            + (" and its frpc proxies" if link.link_mode != "ssh" else ""),
        }
        if isinstance(pid, int):
            stopped["pid"] = pid
        if held is None:
            return [stopped]
        return [
            stopped,
            {"kind": f"{link.link_mode} link", "detail": "The link to the worker"},
        ]

    def clean_targets(self) -> tuple[list[str], list[str]]:
        """The worker's runtime directory and relay's directory on the account, as the ssh
        adapter cleans it; the Spack store and JARVIS answers stay, and so does a published
        resource graph. Homes an older worker kept under its runtime directory keep theirs."""
        link = self.load_link()
        remote_dir = _base_dir(
            link.remote_dir if link is not None and link.remote_dir else self._remote_dir()
        )
        area = self.config.site_work_dir()
        graph = self.config.jarvis_graph
        keep = site_keeps(area, graph)
        for slot in (remote_dir, posixpath.join(remote_dir, _NEXT_SLOT)):
            keep += site_keeps(posixpath.join(slot, "adapter", "*"), graph)
        return [remote_dir, area], list(dict.fromkeys(keep))

    async def clean(self, targets: list[str], keep: list[str]) -> dict[str, Any]:
        """Prune over a plain ``ssh``: the worker is stopped by then, so its link is gone."""
        self._drop_connection()
        return parse_report(await self._plain_ssh(prune_script(targets, keep), "cleaning"))

    async def live_jobs(self, known: list[str], *roots: str) -> list[dict[str, str]]:
        """Ask the site's scheduler, over a plain ``ssh``, which of relay's jobs still run."""
        return parse_live(await self._plain_ssh(jobs_script(known, roots), "listing jobs on"))

    async def _plain_ssh(self, script: str, what: str) -> str:
        """Run ``script`` over a plain ``ssh`` that signs in without a prompt."""
        argv = self.sign_in_argv()
        argv[argv.index("BatchMode=no")] = "BatchMode=yes"
        return await batch_ssh(argv, script, f"{what} {self._who}")

    def _site_config(self) -> dict[str, Any]:
        config: dict[str, Any] = {
            "scheduler": self.config.scheduler,
            "submit_timeout_s": self.config.submit_timeout_s,
            "jarvis": self.config.jarvis,
            "outputs_dir": self.config.outputs_dir,
            "work_dir": self.config.site_work_dir(),
        }
        if self.config.jarvis_graph:
            config["jarvis_graph"] = self.config.jarvis_graph
        if self.config.install_walltime_s is not None:
            config["install_walltime_s"] = self.config.install_walltime_s
        return config

    async def call(
        self, path: str, body: dict[str, Any], *, timeout_s: float, link: WorkerLink | None = None
    ) -> Any:
        """Call one of the worker's adapter routes over the held link.

        ``link`` names the worker when it is not the stored one: a replaced worker that a
        command still runs on, or the old worker a replacement goes through. A call on
        the stored worker holds it, so a replacement retires it only after the call.
        """
        if link is not None:
            return await self._call(path, body, timeout_s=timeout_s, link=link, strict=False)
        from clio_relay.control_channel import ChannelDropped

        link = await self._usable_link()
        self._pin(link)
        try:
            return await self._call(
                path, body, timeout_s=timeout_s, link=link, strict=True, propagate_drop=True
            )
        except ChannelDropped:
            pass
        finally:
            self._unpin(link)
        # The held link outlived an idled-out worker; reconnect or silently restart once.
        await self._connection()
        link = await self._usable_link()
        self._pin(link)
        try:
            return await self._call(path, body, timeout_s=timeout_s, link=link, strict=True)
        finally:
            self._unpin(link)

    async def _call(
        self,
        path: str,
        body: dict[str, Any],
        *,
        timeout_s: float,
        link: WorkerLink,
        strict: bool,
        propagate_drop: bool = False,
    ) -> Any:
        from clio_relay.adapters.worker.link import CallDeadline
        from clio_relay.control_channel import ChannelDropped

        connection = await self._connection(link=link, strict=strict)
        payload: dict[str, object] = {"config": self._site_config(), **body}
        try:
            document = await asyncio.to_thread(
                connection.request_json,
                method="POST",
                path=f"{ADAPTER_ROUTE_PREFIX}{path}",
                body=payload,
                response_timeout_seconds=timeout_s,
            )
        except ChannelDropped as exc:
            self._drop_connection(link)
            if propagate_drop:
                raise
            raise Refusal(
                RefusalReason.UNREACHABLE, f"the link to the worker dropped: {exc}"
            ) from exc
        except CallDeadline as exc:
            # The call's own stream is closed; the link and the calls beside it stay.
            raise Refusal(RefusalReason.UNREACHABLE, str(exc), route=path) from exc
        except Exception as exc:
            self._drop_connection(link)
            raise Refusal(
                RefusalReason.UNREACHABLE, f"the worker did not answer {path}: {exc}"
            ) from exc
        if not isinstance(document, dict):
            raise Refusal(RefusalReason.UNREACHABLE, f"the worker answered {path} with no object")
        answer: dict[str, Any] = document  # pyright: ignore[reportUnknownVariableType]
        refusal = answer.get("refusal")
        if isinstance(refusal, dict):
            refused: dict[str, Any] = refusal  # pyright: ignore[reportUnknownVariableType]
            try:
                reason = RefusalReason(refused.get("reason"))
            except ValueError:
                reason = RefusalReason.SUBMIT_FAILED
            data = refused.get("data")
            raise Refusal(
                reason, str(refused.get("message", "")), **(data if isinstance(data, dict) else {})
            )
        return answer.get("ok")

    # --- verbs --------------------------------------------------------------

    async def describe(self) -> SiteInfo:
        return await self._described({})

    async def look(self) -> SiteInfo:
        """Look at the site; a worker from before ``look`` describes it in full."""
        return await self._described({"look": True})

    async def _described(self, body: dict[str, Any]) -> SiteInfo:
        reported = await self.call("/describe", body, timeout_s=30)
        info = SiteInfo.model_validate(reported)
        facts = dict(info.facts)
        facts["ssh_profile"] = self.config.ssh_profile
        connection = await self._connection()
        path = connection.path()
        if path is not None:
            facts["link"] = path.model_dump(mode="json")
        replaced = self.last_replacement()
        if replaced is not None:
            facts["worker_replaced"] = replaced.model_dump(mode="json")
        return info.model_copy(
            update={
                "adapter": self.name,
                "address": self.config.ssh_profile,
                "facts": facts,
                "verbs": sorted(self.implements),
            }
        )

    def _wrap(self, remote: JobHandle) -> JobHandle:
        data: dict[str, Any] = {"remote": remote.model_dump(mode="json")}
        for key in (jarvis_plan.KEY, jarvis_batch.KEY):
            if key in remote.data:
                data[key] = remote.data[key]
        return JobHandle(
            adapter=self.name,
            native_id=remote.native_id,
            data=data,
        )

    def _unwrap(self, handle: JobHandle) -> dict[str, Any]:
        remote = handle.data.get("remote")
        if handle.adapter != self.name or not isinstance(remote, dict):
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS, "the handle was not made by the worker adapter"
            )
        return remote  # pyright: ignore[reportUnknownVariableType]

    def job_dir(self, handle: JobHandle) -> str | None:
        """The job's directory on the site, from the site's own handle."""
        remote = handle.data.get("remote")
        if not isinstance(remote, dict):
            return None
        data = cast(dict[str, Any], remote).get("data")
        found = cast(dict[str, Any], data).get("job_dir") if isinstance(data, dict) else None
        return found if isinstance(found, str) and found else None

    async def run(self, spec: JobSpec, *, operation_id: str) -> JobHandle:
        return self._wrap(JobHandle.model_validate(await self._submit("/run", spec, operation_id)))

    async def install_check(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], await self._submit("/install-check", spec, operation_id))

    async def plan_job(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any] | None:
        return cast(dict[str, Any] | None, await self._submit("/plan", spec, operation_id))

    async def plan_install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any] | None:
        try:
            found = await self._submit(
                "/plan-install", spec, operation_id, stage=False, answers=answers
            )
        except Refusal as exc:
            if exc.data.get("status") == 404:
                return None
            raise
        return cast(dict[str, Any] | None, found)

    async def _submit(
        self, route: str, spec: JobSpec, operation_id: str, *, stage: bool = True, **extra: Any
    ) -> Any:
        if stage:
            await self._stage(spec)
        body = {"spec": spec.model_dump(mode="json"), "operation_id": operation_id, **extra}
        return await self.call(route, body, timeout_s=self.config.submit_timeout_s + 120)

    async def _stage(self, spec: JobSpec) -> None:
        for item in spec.inputs:
            if not await self.call("/files/has", {"digest": item.sha256}, timeout_s=120):
                if not self.context.content.has(item.sha256):
                    raise Refusal(
                        RefusalReason.INPUT_MISSING,
                        f"input {item.name} ({item.sha256}) is not staged",
                        name=item.name,
                        sha256=item.sha256,
                    )
                data = self.context.content.get(item.sha256)
                await self.call(
                    "/files/stage",
                    {"data": base64.b64encode(data).decode("ascii")},
                    timeout_s=600,
                )

    async def status(self, handle: JobHandle) -> JobStatus:
        reported = await self.call("/status", {"handle": self._unwrap(handle)}, timeout_s=30)
        return JobStatus.model_validate(reported)

    async def cancel(self, handle: JobHandle) -> JobStatus:
        reported = await self.call(
            "/cancel",
            {"handle": self._unwrap(handle)},
            timeout_s=self.config.submit_timeout_s + 120,
        )
        return JobStatus.model_validate(reported)

    async def stop(self, handle: JobHandle) -> JobStatus:
        reported = await self.call(
            "/stop",
            {"handle": self._unwrap(handle)},
            timeout_s=self.config.submit_timeout_s + 120,
        )
        return JobStatus.model_validate(reported)

    async def move_queue(self, handle: JobHandle, queue_name: str) -> None:
        await self.call(
            "/move-queue",
            {"handle": self._unwrap(handle), "queue_name": queue_name},
            timeout_s=120,
        )

    async def service_runtimes(self, handle: JobHandle) -> dict[str, Any] | None:
        """The site's ``jarvis execution service-runtimes +json`` for a JARVIS job."""
        reported = await self.call(
            "/service-runtimes", {"handle": self._unwrap(handle)}, timeout_s=120
        )
        return cast(dict[str, Any], reported) if isinstance(reported, dict) else None

    async def install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        reported = await self._submit("/install", spec, operation_id, stage=False, answers=answers)
        return self._wrap(JobHandle.model_validate(reported))

    async def jarvis_home(self) -> str:
        """Relay's directory on the account, which holds the site's JARVIS root."""
        return self.config.work_dir

    async def install_jarvis(self) -> str:
        # Installing jarvis-cd and cloning clio-jarvis takes minutes.
        return str(await self.call("/install-jarvis", {}, timeout_s=3600))

    async def site_packages(self, add: str = "", *, force: bool = False) -> str:
        return str(
            await self.call(
                "/packages",
                {"add": add, "force": force},
                timeout_s=900 if (add or force) else 45,
            )
        )

    async def find(self, operation_id: str) -> JobHandle | None:
        if self.load_link() is None:
            return None
        reported = await self.call("/find", {"operation_id": operation_id}, timeout_s=120)
        return None if reported is None else self._wrap(JobHandle.model_validate(reported))

    async def exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        # A command stays on the worker it started on, through a replacement of it.
        link = await self._usable_link()
        self._pin(link)
        try:
            return await self._exec_on(
                link,
                command,
                timeout_s=timeout_s,
                max_output_bytes=max_output_bytes,
                on_stall=on_stall,
            )
        finally:
            self._unpin(link)

    async def _exec_on(
        self,
        link: WorkerLink,
        command: list[str],
        *,
        timeout_s: float | None,
        max_output_bytes: int,
        on_stall: StallReport | None,
    ) -> ExecResult:
        started = await self.call(
            "/exec/start",
            {
                "command": command,
                "timeout_s": timeout_s,
                "max_output_bytes": min(max_output_bytes, _MAX_EXEC_OUTPUT_BYTES),
            },
            timeout_s=_CALL_S,
            link=link,
        )
        exec_id = str(started["exec_id"])
        seen = 0
        try:
            while True:
                reply = await self.call(
                    "/exec/poll",
                    {"exec_id": exec_id, "after": seen, "wait_s": _EXEC_POLL_WAIT_S},
                    timeout_s=_EXEC_POLL_WAIT_S + _CALL_S,
                    link=link,
                )
                stalls: list[list[float]] = reply.get("stalls") or []
                seen += len(stalls)
                if on_stall is not None:
                    for idle_s, next_s in stalls:
                        await on_stall(float(idle_s), float(next_s))
                if reply.get("done"):
                    return ExecResult.model_validate(reply["result"])
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.shield(
                    self.call("/exec/cancel", {"exec_id": exec_id}, timeout_s=_CALL_S, link=link)
                )
            raise

    async def files(self) -> FileAccess:
        await self._connection()
        return WorkerFileAccess(self)

    async def hop_exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        """Run a command on the worker's host. The serve hook uses it for its hop."""
        return await self.exec(
            command, timeout_s=timeout_s, max_output_bytes=max_output_bytes, on_stall=on_stall
        )

    async def serve(self, spec: ServiceSpec, *, operation_id: str) -> Endpoint:
        try:
            runtime: Any = importlib.import_module("clio_relay.serve")
        except ModuleNotFoundError as exc:
            if exc.name not in ("clio_relay.serve", "clio_relay"):
                raise
            raise Refusal(
                RefusalReason.VERB_NOT_IMPLEMENTED,
                "serve needs the service runtime, and it is not installed",
                verb="serve",
            ) from exc
        endpoint: Endpoint = await runtime.start_for(self, spec, operation_id=operation_id)
        return endpoint

    async def vault(
        self,
        op: VaultOp,
        *,
        bundle: bytes | None = None,
        delegation_id: str | None = None,
        clio_python: str | None = None,
        vault_dir: str | None = None,
        vault_store: VaultStoreChoice = "auto",
    ) -> dict[str, Any]:
        """Deliver, inspect, list, or release site vault credentials over the worker link."""
        connection = await self._connection()
        spec = connection.spec
        if spec.protocol != "ssh" and (spec.frp is None or not spec.frp.use_encryption):
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                "the worker's frp link has transport.useEncryption off; "
                "enable transport.useEncryption before sending credentials",
            )
        body: dict[str, Any] = {
            "op": op,
            "vault_store": vault_store,
        }
        if bundle is not None:
            body["bundle"] = base64.b64encode(bundle).decode("ascii")
        if delegation_id is not None:
            body["delegation_id"] = delegation_id
        if clio_python is not None:
            body["clio_python"] = clio_python
        if vault_dir is not None:
            body["vault_dir"] = vault_dir
        result = await self.call("/vault", body, timeout_s=_CALL_S)
        if not isinstance(result, dict):
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"the worker on {self.context.title} returned an unexpected vault payload",
            )
        return cast(dict[str, Any], result)

    async def open_stream(
        self,
        *,
        socket_path: str | None = None,
        command: Any = None,
        timeout_s: float = 30.0,
    ) -> Any:
        """Open a bidirectional message stream over the worker's active link (ssh/stcp/xtcp)."""
        from clio_relay.streams.scoping import site_stream_scope

        if command is not None:
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                "worker adapter streams attach to the site's 0600 Unix socket, not a raw command",
                site=self.context.site_id,
            )
        connection = await self._connection(attempts=1)
        scope = site_stream_scope(self.context.state_dir, self.context.site_id, self.name)
        return await connection.open_stream(scope, socket_path=socket_path, timeout_s=timeout_s)

    # --- sign-in ----------------------------------------------------------

    async def sign_in_needed(self) -> SignInNeed | None:
        reason: str | None = None
        if self.load_link() is not None:
            if reconnect.under_way(self) or await asyncio.to_thread(self._placing_elsewhere):
                raise reconnect.reconnecting(self, "the worker is being placed again now")
            try:
                await self._answering()
            except Refusal as refusal:
                if refusal.data.get("reconnecting"):
                    raise
                reason = _why(refusal)
            else:
                return None
        return self._placement_sign_in(reason)

    def _placing_elsewhere(self) -> bool:
        """Say whether a relay holds the placement lock (:meth:`_placement_lock`) now."""
        from filelock import FileLock, Timeout

        path = self.context.state_dir / f".{WORKER_LINK_FILE}.replace.lock"
        if not path.exists():
            return False
        lock = FileLock(str(path), thread_local=False)
        try:
            lock.acquire(timeout=0)
        except Timeout:
            return True
        lock.release()
        return False

    async def _answering(self) -> None:
        """Check that the worker answers now, not only that relay's end of its link runs.

        A held link outlives a worker that exited idle or was stopped. One that does
        not answer is brought up again, which places nothing and refuses with why.
        """
        connection = await self._connection()
        try:
            await asyncio.to_thread(
                connection.request_json,
                method="GET",
                path="/session-status",
                response_timeout_seconds=_PROBE_S,
            )
        except Exception:  # noqa: BLE001 - the bring-up says why
            self._drop_connection()
            await self._connection()

    async def sign_in_offer(self) -> SignInNeed | None:
        # The placement sign-in, always: a worker that exited idle, a link that
        # lapsed and a first use all end in it. The reason comes from what relay
        # holds; reaching a worker that does not answer would take a full bring-up.
        link = self.load_link()
        reason: str | None = None
        if link is not None:
            unusable = await self._unusable(link)
            reason = _why(unusable) if unusable is not None else None
        return self._placement_sign_in(reason)

    def _placement_sign_in(self, reason: str | None) -> SignInNeed:
        async def starter(env: Mapping[str, str]) -> None:
            await self.connect(env)

        register_ssh_sign_in(self.context.site_id, starter)
        return SignInNeed(
            provider="ssh",
            message=f"Sign in to {self._who} to place the worker there",
            url=None,
            reason=reason,
        )

    async def sign_in_done(self, answer: dict[str, Any]) -> None:
        await self._connection()
