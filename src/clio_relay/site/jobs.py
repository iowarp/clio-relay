"""The site layer: everything about a cluster, run the same under every adapter.

An adapter only reaches a site's login node (:mod:`clio_relay.site.shell`). What
relay does there is this package's: which scheduler the site has, rendering and
submitting a job with PSI/J or JARVIS, the job record in the job directory
(RL17), status, cancel and its signals, Slurm's path patterns, the content
store (RL16), describe, install and exec. The ``ssh`` adapter runs it over its
ssh transport; the worker runs it on the login node with a local shell. So a
site means the same under either, and they differ only in how they get there.

Jobs go to the site's batch scheduler through ``psij-python``. Relay renders
the submit script with PSI/J, copies it and any missing inputs, and submits it
with one shell call. Status, cancel and the job id parser are PSI/J's too, run
on the site. With no scheduler, a small ``sh`` supervisor runs the job detached
and writes its exit code to the job directory.

A JARVIS package job is JARVIS's (RL40, RL45) on every scheduler. Relay writes
the pipeline with the run's resources in its ``scheduler:`` block (the site's
scheduler, or ``local`` with none) and runs ``jarvis ppl submit`` on the login
host; status and outputs come from ``jarvis execution get`` and ``jarvis
execution artifacts``, and relay never calls ``sbatch`` or ``scancel`` for it.
See :mod:`clio_relay.jarvis_submit` and :mod:`clio_relay.jarvis_remote`.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import secrets
import shlex
import shutil
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, cast

from clio_relay import jarvis_remote, jarvis_submit
from clio_relay.adapters.base import not_implemented
from clio_relay.jarvis_remote import parse_sections
from clio_relay.jobs.handles import (
    JobHandle,
    JobState,
    JobStatus,
    OutputRef,
)
from clio_relay.jobs.psij_executors import batch_executor as _executor
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec
from clio_relay.login_load import direct_refused
from clio_relay.site import render, scripts, store
from clio_relay.site.login import SCHEDULERS as _SCHEDULERS
from clio_relay.site.login import SiteLogin, job_name
from clio_relay.site.settings import SchedulerName
from clio_relay.site.statuses import (
    detached_status,
    listed_outputs,
    one,
    scheduler_status,
    stored_final,
)

if TYPE_CHECKING:
    from psij.executors.batch.batch_scheduler_executor import BatchSchedulerExecutor


class SiteJobs(SiteLogin):
    """One site's jobs: run, find, status, cancel and stop, over whatever shell reaches it."""

    # run

    async def submit(
        self, spec: JobSpec, operation_id: str, *, mode: jarvis_submit.SiteMode
    ) -> JobHandle | dict[str, Any] | None:
        """``run`` (``submit``), ``install_check`` (``check``) or ``plan_job`` (``plan``).

        Calls for one operation go one at a time in this process, as they share its
        job directory on the site: a retried submit then finds the first one's job.
        Each call uploads into its own directory, so calls from other processes
        never remove what this one is copying in.
        """
        lock = self.operation_locks.get(operation_id)
        if lock is None:
            lock = self.operation_locks[operation_id] = asyncio.Lock()
        async with lock:
            return await self._submit(spec, operation_id, mode=mode)

    async def _submit(
        self, spec: JobSpec, operation_id: str, *, mode: jarvis_submit.SiteMode
    ) -> JobHandle | dict[str, Any] | None:
        if not spec.steps() and spec.executable is None:
            raise Refusal(RefusalReason.INVALID_SPEC, "give an executable or a package")
        name = job_name(operation_id)
        upload = f"{operation_id}.{secrets.token_hex(6)}"
        digests = {item.sha256 for item in spec.inputs}
        check = parse_sections(
            await self.sh(
                scripts.check_script(
                    self.settings.remote_dir,
                    operation_id,
                    self.settings.scheduler,
                    digests,
                    upload=upload,
                ),
                "checking the site",
            )
        )
        root = PurePosixPath(one(check, "root") or "")
        if not root.is_absolute():
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"{self.title} did not report the site directory",
            )
        job_dir = root / "jobs" / operation_id
        existing = None if mode != "submit" else self._existing(check, root, job_dir, name)
        if existing is not None:
            return existing
        if "ready" not in check:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"cannot create {root}/incoming on {self.title}",
            )
        detected = one(check, "scheduler")
        if detected is None:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"{self.title} did not say which scheduler it has, so the job is not run there",
            )
        scheduler = cast(SchedulerName, detected) if detected in _SCHEDULERS else None
        if scheduler is None and detected != "none":
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                f"{self.title} reported scheduler {detected!r}, which is not a known scheduler",
            )
        hints = (one(check, "batch_hint") or "").split()
        if scheduler is None and hints:
            raise direct_refused(hints, site=self.title)
        jarvis_mode = bool(spec.steps())
        if mode == "plan" and not jarvis_mode:
            return None
        have = set(check.get("have", []))
        missing = sorted(digests - have)
        blobs: list[Path] = []
        for digest in missing:
            if not self.content.has(digest):
                raise Refusal(
                    RefusalReason.INPUT_MISSING,
                    f"content {digest} is staged neither here nor on {self.title}",
                    digest=digest,
                )
            blobs.append(self.content.path_for(digest))

        if jarvis_mode:
            rendered = self._render_jarvis(
                spec, operation_id, job_dir, name, mode, scheduler=scheduler or "local"
            )
        else:
            if scheduler is not None:
                _executor(scheduler, self.render_dir)  # import PSI/J on this thread
            rendered = await asyncio.to_thread(self._render, spec, scheduler, root, job_dir, name)
        rendered.files["spec.json"] = spec.model_dump_json(indent=2)
        rendered.files["inputs.json"] = json.dumps(
            [store.entry(item) for item in spec.inputs], indent=2
        )
        used = "jarvis" if jarvis_mode else scheduler or "none"
        rendered.files["scheduler"] = used + "\n"

        # Each call writes its own outbox, made here: two calls for one operation
        # (a plan and its submit, or a retried plan) never share or remove each other's.
        outbox = await asyncio.to_thread(
            render.write_outbox, self.outbox, operation_id, rendered.files
        )
        try:
            incoming = f"{root}/incoming/{upload}"
            sources = [outbox / file for file in sorted(rendered.files)]
            await self.shell.upload([*sources, *rendered.launcher_files, *blobs], incoming)
            script = scripts.submit_script(
                self.settings.remote_dir,
                operation_id,
                blobs=missing,
                inputs=[(item.name, item.sha256) for item in spec.inputs],
                job_files=sorted(rendered.files),
                launcher_dir=rendered.launcher_dir,
                launcher_files=[path.name for path in rendered.launcher_files],
                submit_command=rendered.submit_command,
                upload=upload,
                mode=mode if jarvis_mode else "submit",
            )
            result = await self.shell.ssh(script, timeout_s=None, what="submitting")
        finally:
            await asyncio.to_thread(shutil.rmtree, outbox, True)
        sections = parse_sections(result.text())
        if "corrupt" in sections or "missing" in sections:
            bad = (sections.get("corrupt") or sections.get("missing") or ["?"])[0]
            raise Refusal(
                RefusalReason.INPUT_MISSING,
                f"content {bad} did not arrive intact on {self.title}",
                digest=bad,
            )
        if jarvis_mode:
            return jarvis_remote.submitted(
                self.adapter,
                sections,
                mode=mode,
                spec=spec,
                site=self.title,
                install_walltime_s=self.settings.install_walltime_s,
                data={"root": str(root), "job_dir": str(job_dir), "job_name": name},
            )
        rc = one(sections, "rc")
        output = "\n".join(sections.get("out", [])).strip()
        if rc != "0":
            error = "\n".join(sections.get("err", [])).strip() or output
            raise Refusal(
                RefusalReason.SUBMIT_FAILED,
                f"{self.title} refused the job: {error or 'no output'}",
                scheduler=used,
                exit_code=int(rc) if rc and rc.lstrip("-").isdigit() else None,
            )
        return self._handle(used, output, root, job_dir, name)

    def _existing(
        self, sections: dict[str, list[str]], root: PurePosixPath, job_dir: PurePosixPath, name: str
    ) -> JobHandle | None:
        if one(sections, "rc") != "0":
            return None
        used = one(sections, "used") or "none"
        output = "\n".join(sections.get("out", [])).strip()
        return self._handle(used, output, root, job_dir, name)

    def _handle(
        self,
        used: str,
        submit_output: str,
        root: PurePosixPath,
        job_dir: PurePosixPath,
        name: str,
    ) -> JobHandle:
        data: dict[str, Any] = {
            "root": str(root),
            "job_dir": str(job_dir),
            "job_name": name,
        }
        if used == "jarvis":
            return jarvis_remote.handle(self.adapter, submit_output, data)
        scheduler = cast(SchedulerName, used) if used in _SCHEDULERS else None
        if scheduler is None:
            native = submit_output.strip().splitlines()[-1] if submit_output.strip() else ""
            if not native.startswith("pid:"):
                raise Refusal(
                    RefusalReason.SUBMIT_FAILED,
                    f"the job did not start on {self.title}",
                )
            data["mode"] = "detached"
            return JobHandle(adapter=self.adapter, native_id=native, data=data)
        executor = _executor(scheduler, self.render_dir)
        try:
            native = executor.job_id_from_submit_output(submit_output)
        except Exception as exc:
            raise Refusal(
                RefusalReason.SUBMIT_FAILED,
                f"cannot read the job id from the scheduler's answer: {submit_output!r}",
                scheduler=scheduler,
            ) from exc
        data["mode"] = "scheduler"
        data["scheduler"] = scheduler
        return JobHandle(adapter=self.adapter, native_id=native, data=data)

    def _render_jarvis(
        self,
        spec: JobSpec,
        operation_id: str,
        job_dir: PurePosixPath,
        name: str,
        mode: jarvis_submit.SiteMode,
        *,
        scheduler: str,
    ) -> render.Rendered:
        return render.jarvis(
            self.settings, spec, operation_id, job_dir, name, mode, scheduler=scheduler
        )

    def _render(
        self,
        spec: JobSpec,
        scheduler: SchedulerName | None,
        root: PurePosixPath,
        job_dir: PurePosixPath,
        name: str,
    ) -> render.Rendered:
        return render.psij(self.render_dir, spec, scheduler, root, job_dir, name)

    async def find(self, operation_id: str) -> JobHandle | None:
        """Find the job relay submitted for ``operation_id``, from its job record."""
        sections = parse_sections(
            await self.sh(
                scripts.find_script(self.settings.remote_dir, operation_id), "finding the job"
            )
        )
        root = PurePosixPath(one(sections, "root") or "")
        job_dir = root / "jobs" / operation_id
        return self._existing(sections, root, job_dir, job_name(operation_id))

    # status

    async def status(self, handle: JobHandle) -> JobStatus:
        job_dir = str(handle.data["job_dir"])
        mode = str(handle.data.get("mode", "scheduler"))
        if mode == "jarvis":
            status, sections = await jarvis_remote.status(self.sh, handle, site=self.title)
            inputs = store.input_entries(sections.get("inputs", []))
            if status.state.final and inputs and "dropped" not in sections:
                with contextlib.suppress(Refusal):
                    await self.sh(
                        scripts.drop_inputs_script(job_dir, str(handle.data["root"]), inputs),
                        "dropping spent inputs",
                    )
            return status
        executor: BatchSchedulerExecutor | None = None
        status_command: str | None = None
        accounting_command: str | None = None
        if mode == "scheduler":
            scheduler = cast(SchedulerName, handle.data["scheduler"])
            executor = _executor(scheduler, self.render_dir)
            assert handle.native_id is not None
            status_command = shlex.join(executor.get_status_command([handle.native_id]))
            if scheduler == "slurm":
                accounting_command = shlex.join(
                    [
                        "env",
                        "TZ=UTC",
                        "sacct",
                        "-X",
                        "-n",
                        "-P",
                        "-j",
                        handle.native_id,
                        "-o",
                        "State,ExitCode,End",
                    ]
                )
        text = await self.sh(
            scripts.status_script(
                job_dir,
                mode=mode,
                status_command=status_command,
                native_id=handle.native_id,
                accounting_command=accounting_command,
            ),
            "status",
        )
        sections = parse_sections(text)
        if "nodir" in sections:
            return JobStatus(
                state=JobState.FAILED,
                native_state="lost",
                message=f"the job directory {job_dir} is gone from {self.title}",
            )
        if "final" in sections:
            status = stored_final(sections["final"])
            status.outputs = self._outputs(handle, sections.get("outputs", []))
            return status
        last = (sections.get("last") or [""])[0].split()
        recorded = last[1] if len(last) > 1 else None
        if executor is not None:
            status = self._scheduler_status(executor, handle, sections, recorded)
        else:
            status = detached_status(sections)
        if status.state.final:
            payload = status.model_dump_json(exclude={"outputs"}).encode()
            line = f"{status.state.value} exit {status.exit_code}"
            result = await self.shell.ssh(
                scripts.record_script(
                    job_dir,
                    line,
                    final=True,
                    root=str(handle.data["root"]),
                    inputs=store.input_entries(sections.get("inputs", [])),
                ),
                data=payload,
                timeout_s=self.settings.command_timeout_s,
                what="recording the job's end",
            )
            status.outputs = self._outputs(handle, parse_sections(result.text()).get("outputs", []))
        elif recorded != status.state.value:
            line = status.state.value
            if recorded is None or recorded == "submitted":
                line = f"{line} {handle.native_id}"
            with contextlib.suppress(Refusal):
                await self.shell.ssh(
                    scripts.record_script(job_dir, line, final=False),
                    timeout_s=self.settings.command_timeout_s,
                    what="recording the job's state",
                )
        return status

    def _scheduler_status(
        self,
        executor: BatchSchedulerExecutor,
        handle: JobHandle,
        sections: dict[str, list[str]],
        recorded: str | None = None,
    ) -> JobStatus:
        assert handle.native_id is not None
        provider = str(handle.data.get("scheduler") or "slurm")
        return scheduler_status(executor, handle.native_id, sections, recorded, provider)

    def _outputs(self, handle: JobHandle, lines: list[str]) -> list[OutputRef]:
        return listed_outputs(str(handle.data["job_dir"]), handle.native_id or "", lines)

    # cancel

    async def cancel(self, handle: JobHandle) -> JobStatus:
        if handle.data.get("mode") == "jarvis":
            return await jarvis_remote.control(self.sh, handle, "cancel", self.status)
        job_dir = str(handle.data["job_dir"])
        cancel_command: str | None = None
        if handle.data.get("mode", "scheduler") == "scheduler":
            scheduler = cast(SchedulerName, handle.data["scheduler"])
            executor = _executor(scheduler, self.render_dir)
            assert handle.native_id is not None
            cancel_command = shlex.join(executor.get_cancel_command(handle.native_id))
        sections = parse_sections(
            await self.sh(scripts.cancel_script(job_dir, cancel_command=cancel_command), "cancel")
        )
        if "final" in sections or "nodir" in sections:
            return await self.status(handle)
        rc = one(sections, "rc")
        if rc != "0":
            current = await self.status(handle)
            if current.state.final:
                return current
            detail = "\n".join(sections.get("rc", [])[1:]).strip()
            raise Refusal(
                RefusalReason.NOT_CANCELLABLE,
                f"the scheduler did not cancel the job: {detail or 'exit ' + str(rc)}",
            )
        current = await self.status(handle)
        for _ in range(10):
            if current.state.final:
                return current
            await asyncio.sleep(1)
            current = await self.status(handle)
        return current

    async def stop(self, handle: JobHandle) -> JobStatus:
        """``jarvis execution stop`` for a JARVIS job; any other job is cancelled."""
        if handle.data.get("mode") == "jarvis":
            return await jarvis_remote.control(self.sh, handle, "stop", self.status)
        return await self.cancel(handle)

    async def move_queue(self, handle: JobHandle, queue_name: str) -> None:
        """Move a pending JARVIS job to ``queue_name`` (:func:`jarvis_remote.move`)."""
        if handle.data.get("mode") != "jarvis":
            raise not_implemented(self.adapter, "move_queue")
        await jarvis_remote.move(self.sh, handle, queue_name, site=self.title)

    async def service_runtimes(self, handle: JobHandle) -> dict[str, Any] | None:
        """``jarvis execution service-runtimes +json`` for a JARVIS job, read on the site."""
        return await jarvis_remote.service_runtimes(self.sh, handle)
