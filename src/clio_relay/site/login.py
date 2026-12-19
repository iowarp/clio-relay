"""What relay runs on a site's login node itself: describe, install and exec.

:class:`clio_relay.site.jobs.SiteJobs` adds the jobs. Both run over whatever
shell reaches the site (:mod:`clio_relay.site.shell`), the same under every
adapter.
"""

from __future__ import annotations

import asyncio
import weakref
from collections.abc import Iterable
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from clio_relay import jarvis_remote, jarvis_submit, site_outputs
from clio_relay.adapters.base import SiteInfo, Verb
from clio_relay.jarvis_remote import parse_sections
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.handles import ExecResult, JobHandle, StallReport
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec
from clio_relay.site import describing, scripts
from clio_relay.site.settings import SiteSettings
from clio_relay.site.statuses import one

if TYPE_CHECKING:
    from clio_relay.site.shell import SiteShell

SCHEDULERS: frozenset[str] = frozenset({"slurm", "pbs", "lsf", "cobalt"})
"""The batch schedulers relay submits to; anything else runs detached."""


def job_name(operation_id: str) -> str:
    """Return the scheduler job name relay gives an operation, for reconciling."""
    return f"relay-{operation_id}"


class SiteLogin:
    """One site's login node: describe, install and exec, over whatever shell reaches it.

    ``adapter`` names the handles it makes; ``content`` is where relay holds the
    inputs it may copy to the site; ``render_dir`` and ``outbox`` are scratch
    space where relay runs.
    """

    def __init__(
        self,
        shell: SiteShell,
        settings: SiteSettings,
        *,
        adapter: str,
        title: str,
        content: ContentStore,
        render_dir: Path,
        outbox: Path,
    ) -> None:
        self.shell = shell
        self.settings = settings
        self.adapter = adapter
        self.title = title
        self.content = content
        self.render_dir = render_dir
        self.outbox = outbox
        self.operation_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        """One lock per operation a call is submitting, planning or checking now."""

    async def sh(self, script: str, what: str, *, data: bytes | None = None) -> str:
        """Run ``script`` on the login node within the command timeout; return its output."""
        result = await self.shell.ssh(
            script, data=data, timeout_s=self.settings.command_timeout_s, what=what
        )
        return result.text()

    # describe

    async def describe(self, *, address: str, verbs: Iterable[Verb]) -> SiteInfo:
        """Describe the site: its scheduler, partitions, resource graph, JARVIS and MPI."""
        return await self._described(address, verbs, scheduler_only=False)

    async def look(self, *, address: str, verbs: Iterable[Verb]) -> SiteInfo:
        """Look at the site: it answers, and JARVIS's scheduler facts (its partitions).

        What the Compute page's Test needs. JARVIS reads the scheduler alone
        (``sched info +scheduler_only``), with no Spack, modules or resource graph.
        """
        info = await self._described(address, verbs, scheduler_only=True)
        facts = {key: info.facts.get(key) for key in ("host", "os", "machine", "home")}
        facts["look"] = "The scheduler's facts only; describe reads the rest"
        return info.model_copy(update={"facts": facts})

    async def _described(
        self, address: str, verbs: Iterable[Verb], *, scheduler_only: bool
    ) -> SiteInfo:
        config = self.settings
        text = await self.sh(
            scripts.describe_script(
                config.scheduler,
                config.remote_dir,
                config.jarvis,
                config.jarvis_graph,
                scheduler_only=scheduler_only,
            ),
            "look" if scheduler_only else "describe",
        )
        described = describing.site_info(
            text,
            adapter=self.adapter,
            address=address,
            verbs=frozenset(verbs),
            remote_dir=config.remote_dir,
            jarvis=config.jarvis,
            graph_setting=config.jarvis_graph,
            outputs_dir=config.outputs_dir,
        )
        return described.info

    # install

    async def _install_run(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any], plan: bool = False
    ) -> tuple[PurePosixPath, PurePosixPath, str]:
        """Run the site script's ``install`` or ``install_plan`` in the job directory."""
        config = self.settings
        sections = parse_sections(
            await self.sh(
                scripts.find_script(config.remote_dir, operation_id, config.scheduler),
                "finding the job",
            )
        )
        root = PurePosixPath(one(sections, "root") or "")
        if not root.is_absolute():
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"{self.title} did not report the site directory",
            )
        job_dir = root / "jobs" / operation_id
        detected = one(sections, "scheduler") or "none"
        document = jarvis_remote.document(
            spec,
            operation_id,
            str(job_dir),
            job_name=job_name(operation_id),
            scheduler=detected if detected in SCHEDULERS else "local",
        )
        command = jarvis_submit.install_command(
            site_outputs.with_outputs(spec, config.outputs_dir),
            operation_id=operation_id,
            jarvis=config.jarvis,
            answers=answers,
            pipeline=jarvis_submit.install_pipeline(document, config.install_walltime_s, answers),
            home=config.remote_dir,
            graph=config.jarvis_graph,
            plan=plan,
        )
        result = await self.shell.ssh(
            jarvis_remote.install_script(str(job_dir), command, site_script=True),
            timeout_s=None,
            what="planning the install" if plan else "submitting the install",
        )
        return root, job_dir, result.text()

    async def plan_install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Plan ``ppl install +submit +plan`` from the job directory, submitting nothing."""
        _, _, text = await self._install_run(
            spec, operation_id=operation_id, answers=answers, plan=True
        )
        return jarvis_remote.install_planned(
            text,
            spec=spec,
            site=self.title,
            install_walltime_s=self.settings.install_walltime_s,
        )

    async def install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        """Submit ``ppl install +submit`` from the job directory, which it makes."""
        root, job_dir, text = await self._install_run(
            spec, operation_id=operation_id, answers=answers
        )
        return jarvis_remote.installed(
            self.adapter,
            text,
            spec=spec,
            site=self.title,
            install_walltime_s=self.settings.install_walltime_s,
            login_mode="detached",
            data={"root": str(root), "job_dir": str(job_dir), "job_name": job_name(operation_id)},
        )

    # exec

    async def exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        """Run ``command`` on the login node with the site's JARVIS on its path."""
        if not command:
            raise Refusal(RefusalReason.INVALID_ARGUMENTS, "give a command")
        config = self.settings
        result = await self.shell.ssh(
            scripts.exec_script(command, config.remote_dir, config.jarvis, config.jarvis_graph),
            timeout_s=timeout_s,
            max_output_bytes=max_output_bytes,
            what="exec",
            check_timeout=False,
            hold_stdin=True,
            on_stall=on_stall,
            retry=False,  # the command may have run before the connection dropped
        )
        exec_result = result.to_exec_result()
        exec_result.argv = list(command)
        return exec_result
