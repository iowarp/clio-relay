"""The worker's half of the ``worker`` adapter on the login node: the site layer, run there.

The worker runs every cluster action through :class:`clio_relay.site.jobs.SiteJobs`,
the same code the ``ssh`` adapter runs over its ssh connection, with
:class:`clio_relay.site.shell.LocalShell` as its shell. So a site means the same
under either adapter: the same scheduler rules, job record, status, describe,
install and exec. Only the way to the login node differs.
"""

from __future__ import annotations

import asyncio
import socket
from typing import Any, ClassVar, cast

from pydantic import BaseModel

from clio_relay.adapters.base import (
    AdapterContext,
    BaseAdapter,
    SiteInfo,
    VaultOp,
    VaultStoreChoice,
    Verb,
)
from clio_relay.adapters.local import LocalConfig, LocalFileAccess
from clio_relay.jobs.handles import ExecResult, FileAccess, JobHandle, JobStatus, StallReport
from clio_relay.jobs.spec import JobSpec
from clio_relay.site.jobs import SiteJobs
from clio_relay.site.settings import SiteSettings
from clio_relay.site.shell import LocalShell
from clio_relay.site.vault import run_site_vault

# Within the 120 s the relay that holds the link waits for describe.
COMMAND_TIMEOUT_S = 110.0


class SiteAdapter(BaseAdapter[LocalConfig]):
    """The site layer on the login node the worker runs on."""

    name: ClassVar[str] = "site"
    Config: ClassVar[type[BaseModel]] = LocalConfig
    implements: ClassVar[frozenset[Verb]] = frozenset({"describe", "run", "exec", "files", "vault"})
    runs_packages: ClassVar[bool] = True
    reads_service_runtimes: ClassVar[bool] = True

    def __init__(self, config: LocalConfig, context: AdapterContext) -> None:
        super().__init__(config, context)
        self.work_dir = context.state_dir
        self.site = SiteJobs(
            LocalShell(context.title),
            SiteSettings(
                remote_dir=self.work_dir.as_posix(),
                scheduler=config.scheduler,
                jarvis=config.jarvis,
                jarvis_graph=config.jarvis_graph,
                outputs_dir=config.outputs_dir,
                install_walltime_s=config.install_walltime_s,
                command_timeout_s=COMMAND_TIMEOUT_S,
            ),
            adapter=self.name,
            title=context.title,
            content=context.content,
            render_dir=self.work_dir / "psij-render",
            outbox=self.work_dir / "outbox",
        )

    async def describe(self) -> SiteInfo:
        return await self.site.describe(address=socket.gethostname(), verbs=self.implements)

    async def look(self) -> SiteInfo:
        return await self.site.look(address=socket.gethostname(), verbs=self.implements)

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
        return self.work_dir.as_posix()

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

    async def files(self) -> FileAccess:
        await asyncio.to_thread(self.work_dir.mkdir, parents=True, exist_ok=True)
        return LocalFileAccess(self.work_dir, self.context.content)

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
        """Deliver, inspect, list, or release site vault credentials locally on the site."""
        return await run_site_vault(
            LocalShell(self.context.title),
            op,
            site_id=self.context.site_id,
            title=self.context.title,
            timeout_s=COMMAND_TIMEOUT_S,
            bundle=bundle,
            delegation_id=delegation_id,
            clio_python=clio_python,
            vault_dir=vault_dir,
            vault_store=vault_store,
        )
