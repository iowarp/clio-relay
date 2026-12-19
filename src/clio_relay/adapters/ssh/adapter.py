"""The ``ssh`` adapter (RL10): a site reached with the person's own ``ssh``.

It only reaches the site's login node: a held ssh connection, scp, sign-in, the
files verb and serve's tunnels. Everything relay does on the cluster (scheduler,
job record, status, cancel, describe, install, exec) is the site layer's
(:mod:`clio_relay.site.jobs`), which the worker runs the same way on the login
node. No ``ssh`` process is kept between calls unless the site needs a sign-in.
"""

from __future__ import annotations

import importlib
import shlex
import time
from collections.abc import Sequence
from typing import Any, ClassVar, cast

from pydantic import BaseModel

from clio_relay.adapters.base import (
    AdapterContext,
    BaseAdapter,
    Reach,
    SignInNeed,
    SiteInfo,
    VaultOp,
    VaultStoreChoice,
    Verb,
)
from clio_relay.adapters.ssh import hosts as ssh_hosts
from clio_relay.adapters.ssh.config import SshConfig
from clio_relay.adapters.ssh.files import SshFileAccess
from clio_relay.adapters.ssh.transport import SshTransport
from clio_relay.jobs.handles import (
    Endpoint,
    ExecResult,
    FileAccess,
    JobHandle,
    JobStatus,
    StallReport,
)
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, ServiceSpec
from clio_relay.quoting import quoted
from clio_relay.site.jobs import SiteJobs
from clio_relay.site.settings import SiteSettings
from clio_relay.site.vault import run_site_vault
from clio_relay.site_prune import (
    jobs_script,
    parse_live,
    parse_report,
    prune_script,
    site_keeps,
)
from clio_relay.streams.channel import MessageStream, PipeMessageStream
from clio_relay.streams.scoping import site_stream_scope
from clio_relay.streams.site_socket import parse_ready_line, remote_bridge_command

_ASKPASS_RETRY_S = 300.0
# When each site's askpass program last failed to sign in, and why, by site and program.
_askpass_failed: dict[tuple[str, str], tuple[float, str]] = {}


def site_settings(config: SshConfig) -> SiteSettings:
    """The site layer's settings from an ``ssh`` site's config."""
    return SiteSettings(
        remote_dir=config.remote_dir,
        scheduler=config.scheduler,
        jarvis=config.jarvis,
        jarvis_graph=config.jarvis_graph,
        outputs_dir=config.outputs_dir,
        install_walltime_s=config.install_walltime_s,
        command_timeout_s=config.command_timeout_s,
    )


class SshAdapter(BaseAdapter[SshConfig]):
    """A site reached with the person's own ``ssh``."""

    name: ClassVar[str] = "ssh"
    Config: ClassVar[type[BaseModel]] = SshConfig
    implements: ClassVar[frozenset[Verb]] = frozenset(
        {"describe", "run", "exec", "files", "serve", "vault"}
    )
    runs_packages: ClassVar[bool] = True
    reads_service_runtimes: ClassVar[bool] = True
    clean_over_connection: ClassVar[bool] = True

    @classmethod
    def reaches(cls, config: BaseModel) -> Reach | None:
        assert isinstance(config, SshConfig)
        host, user = ssh_hosts.destination(
            config.ssh_profile,
            config.ssh_config,
            ssh_command=config.ssh_command,
            options=config.ssh_options,
        )
        return Reach(host, user)

    def __init__(self, config: SshConfig, context: AdapterContext) -> None:
        super().__init__(config, context)
        self.transport = SshTransport(
            config, site_id=context.site_id, title=context.title, state_dir=context.state_dir
        )
        self.site = SiteJobs(
            self.transport,
            site_settings(config),
            adapter=self.name,
            title=context.title,
            content=context.content,
            render_dir=context.state_dir / "ssh-psij",
            outbox=context.state_dir / "ssh-outbox",
        )

    # helpers

    async def shutdown(self) -> list[dict[str, Any]]:
        """Close relay's held ssh connections to the site. Jobs keep running."""
        if not await self.transport.close():
            return []
        return [{"kind": "tunnel", "detail": f"ssh connection to {self.transport.who}"}]

    async def release(self) -> None:
        """Close this adapter's own held connections, as after a Test."""
        await self.transport.close()

    def clean_targets(self) -> tuple[list[str], list[str]]:
        """Relay's directory on the site; Spack, JARVIS's recorded answers and a published
        resource graph stay."""
        return [self.config.remote_dir], site_keeps(
            self.config.remote_dir, self.config.jarvis_graph
        )

    async def clean(self, targets: list[str], keep: list[str]) -> dict[str, Any]:
        """Prune over this adapter's own ``ssh``; a prune that fails is refused, never empty."""
        result = await self.transport.ssh(
            prune_script(targets, keep),
            timeout_s=self.config.command_timeout_s,
            what="cleaning the site",
        )
        if result.exit_code != 0:
            raise Refusal(
                RefusalReason.ADAPTER_UNAVAILABLE,
                f"cleaning {self.context.title} failed (exit {result.exit_code}): "
                f"{quoted(result.error_text(), 'no output')}",
                exit_code=result.exit_code,
            )
        return parse_report(result.text())

    async def live_jobs(self, known: list[str], *roots: str) -> list[dict[str, str]]:
        """Ask the site's scheduler which of relay's jobs still run."""
        result = await self.transport.ssh(
            jobs_script(known, roots),
            timeout_s=self.config.command_timeout_s,
            what="listing the jobs started from here",
        )
        if result.exit_code != 0:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"listing the jobs started from here on {self.context.title} failed "
                f"(exit {result.exit_code}): {quoted(result.error_text(), 'no output')}",
            )
        return parse_live(result.text())

    def ssh_argv(self) -> list[str]:
        """Return the base ``ssh`` argv (program, options, host) for ``serve``."""
        return self.transport.ssh_argv()

    # the site layer's verbs

    async def describe(self) -> SiteInfo:
        return await self.site.describe(address=self.config.ssh_profile, verbs=self.implements)

    async def look(self) -> SiteInfo:
        return await self.site.look(address=self.config.ssh_profile, verbs=self.implements)

    async def run(self, spec: JobSpec, *, operation_id: str) -> JobHandle:
        return cast(JobHandle, await self.site.submit(spec, operation_id, mode="submit"))

    async def install_check(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], await self.site.submit(spec, operation_id, mode="check"))

    async def plan_job(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any] | None:
        found = await self.site.submit(spec, operation_id, mode="plan")
        return cast(dict[str, Any] | None, found)

    async def find(self, operation_id: str) -> JobHandle | None:
        return await self.site.find(operation_id)

    async def status(self, handle: JobHandle) -> JobStatus:
        return await self.site.status(handle)

    async def cancel(self, handle: JobHandle) -> JobStatus:
        return await self.site.cancel(handle)

    async def stop(self, handle: JobHandle) -> JobStatus:
        return await self.site.stop(handle)

    async def move_queue(self, handle: JobHandle, queue_name: str) -> None:
        await self.site.move_queue(handle, queue_name)

    async def service_runtimes(self, handle: JobHandle) -> dict[str, Any] | None:
        return await self.site.service_runtimes(handle)

    async def install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        return await self.site.install(spec, operation_id=operation_id, answers=answers)

    async def plan_install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any] | None:
        return await self.site.plan_install(spec, operation_id=operation_id, answers=answers)

    async def jarvis_home(self) -> str:
        return self.config.remote_dir

    async def exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        return await self.site.exec(
            command, timeout_s=timeout_s, max_output_bytes=max_output_bytes, on_stall=on_stall
        )

    # files

    async def files(self) -> FileAccess:
        return SshFileAccess(
            self.transport,
            remote_dir=self.config.remote_dir,
            timeout_s=self.config.command_timeout_s,
        )

    # serve

    async def serve(self, spec: ServiceSpec, *, operation_id: str) -> Endpoint:
        try:
            serve_module: Any = importlib.import_module("clio_relay.serve")
        except ModuleNotFoundError as exc:
            if exc.name not in ("clio_relay.serve", "clio_relay"):
                raise
            raise Refusal(
                RefusalReason.VERB_NOT_IMPLEMENTED,
                "serve needs the service runtime, and it is not installed",
                verb="serve",
            ) from exc
        return cast(Endpoint, await serve_module.start_for(self, spec, operation_id=operation_id))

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
        """Deliver, inspect, list, or release site vault credentials over SSH."""
        return await run_site_vault(
            self.transport,
            op,
            site_id=self.context.site_id,
            title=self.context.title,
            timeout_s=self.config.command_timeout_s,
            bundle=bundle,
            delegation_id=delegation_id,
            clio_python=clio_python,
            vault_dir=vault_dir,
            vault_store=vault_store,
        )

    # stream

    async def open_stream(
        self,
        *,
        socket_path: str | None = None,
        command: Sequence[str] | None = None,
        timeout_s: float = 30.0,
    ) -> MessageStream:
        """Open a bidirectional NDJSON message stream over this site's held SSH link.

        When ``command`` is omitted, starts relay's stdlib-only ``0600``
        ``SO_PEERCRED`` Unix domain socket bridge on the site and populates
        ``stream.remote_socket_path``. When ``command`` is given, attaches
        directly to that command's stdin/stdout NDJSON framing.
        """
        scope = site_stream_scope(self.context.state_dir, self.context.site_id, self.name)
        if command is not None:
            if not command:
                raise Refusal(
                    RefusalReason.INVALID_ARGUMENTS,
                    "open_stream command must not be empty",
                    site=self.context.site_id,
                )
            remote_cmd = " ".join(shlex.quote(arg) for arg in command)
            channel = await self.transport.open_stream_channel(
                remote_cmd, wait_ready=None, timeout_s=timeout_s
            )
            return PipeMessageStream(
                scope,
                read_line=channel.read_line,
                write_bytes=channel.write,
                is_alive=channel.alive,
                on_close=channel.close,
                remote_socket_path=None,
                stderr_tail=channel.stderr_tail,
            )

        from clio_relay.streams.wire import HEARTBEAT_INTERVAL_S, HEARTBEAT_TIMEOUT_S

        bridge_cmd = remote_bridge_command(
            scope, socket_path=socket_path, heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S
        )
        channel = await self.transport.open_stream_channel(
            bridge_cmd, wait_ready=parse_ready_line, timeout_s=timeout_s
        )
        return PipeMessageStream(
            scope,
            read_line=channel.read_line,
            write_bytes=channel.write,
            is_alive=channel.alive,
            on_close=channel.close,
            remote_socket_path=channel.ready_value,
            stderr_tail=channel.stderr_tail,
            heartbeat_interval_s=HEARTBEAT_INTERVAL_S,
            heartbeat_timeout_s=HEARTBEAT_TIMEOUT_S,
        )

    # sign-in

    async def sign_in_needed(self) -> SignInNeed | None:
        if not self.config.interactive_sign_in:
            return None
        await self.transport.holds()
        if self.transport.signed_in():
            return None
        failed: str | None = None
        if self.config.askpass:
            # A configured program answers the prompts, so try it before asking anyone.
            # One that failed is not tried again for a while: the Compute page asks
            # every 30 s, and repeated failed sign-ins can lock the account.
            key = (self.context.site_id, str(self.config.askpass))
            last = _askpass_failed.get(key)
            if last is not None and time.monotonic() - last[0] < _ASKPASS_RETRY_S:
                failed = last[1]
            else:
                try:
                    await self.transport.starter()(self.transport.environment() or {})
                except RuntimeError as exc:
                    failed = f"the askpass program could not sign in: {exc}"
                    _askpass_failed[key] = (time.monotonic(), failed)
                else:
                    _askpass_failed.pop(key, None)
            if not failed and self.transport.signed_in():
                return None
        self.transport.register_sign_in()
        return self._sign_in(failed)

    async def sign_in_offer(self) -> SignInNeed | None:
        # Whether or not a connection is held; signing in where one is up keeps it.
        # A configured askpass answers the page's prompts, so it is not tried here.
        if not self.config.interactive_sign_in:
            return None
        await self.transport.holds()
        self.transport.register_sign_in()
        return self._sign_in(None)

    def _sign_in(self, reason: str | None) -> SignInNeed:
        return SignInNeed(
            provider="ssh",
            message=(
                f"Sign in to {self.transport.who}. That connection is kept "
                "and reused, so you sign in once"
            ),
            url=None,
            reason=reason,
        )

    async def sign_in_done(self, answer: dict[str, Any]) -> None:
        if self.config.interactive_sign_in and not self.transport.signed_in():
            raise Refusal(
                RefusalReason.NEEDS_SIGN_IN,
                f"the sign-in to {self.transport.who} did not leave a connection open",
            )
