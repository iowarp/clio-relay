"""The ``local`` adapter (RL9): the machine relay runs on.

Jobs go to the local batch scheduler through ``psij-python`` when one exists.
Relay renders the submit script with PSI/J, submits it, and polls with PSI/J's
own status command, so no PSI/J thread owns the job and any relay process can
observe it. With no scheduler, a job runs under a detached supervisor that
writes its state to the job directory.

A package job is JARVIS's (:mod:`clio_relay.jarvis_submit`) on every scheduler:
relay writes the pipeline with its ``scheduler:`` block (the local scheduler, or
JARVIS's ``local`` with none) and runs ``jarvis ppl submit``;
status and outputs come from ``jarvis execution get`` and ``artifacts``, and
cancel and stop are ``jarvis execution cancel`` and ``stop``. A submit that
finds software to install becomes the install ask, and ``install`` submits the
install job. The CLIO site home, where relay installs jarvis-cd and keeps the
install answers, is the work directory.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import io
import json
import os
import platform
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
from collections import deque
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar, cast

from pydantic import BaseModel, ConfigDict, Field, field_validator

from clio_relay import (
    jarvis_exits,
    jarvis_plan,
    jarvis_remote,
    jarvis_submit,
    processes,
    site_outputs,
)
from clio_relay.adapters._files import LocalFileAccess
from clio_relay.adapters._process import POSIX, run_bounded
from clio_relay.adapters.base import AdapterContext, BaseAdapter, SiteInfo, Verb
from clio_relay.jarvis_batch import job_records as jarvis_records
from clio_relay.jarvis_installs import ROOT_FILE, recorded
from clio_relay.jobs.endings import queue_end
from clio_relay.jobs.handles import (
    Endpoint,
    ExecResult,
    FileAccess,
    JobHandle,
    JobState,
    JobStatus,
    OutputRef,
    StallReport,
)
from clio_relay.jobs.psij_executors import batch_executor as _executor
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, ServiceSpec
from clio_relay.login_load import batch_hints, direct_refused
from clio_relay.site.settings import SchedulerChoice, SchedulerName

# Within the worker's own 120 s describe call; the script bounds JARVIS's reads itself.
DESCRIBE_TIMEOUT_S = 110.0

_SUBMIT_COMMANDS: dict[SchedulerName, str] = {
    "slurm": "sbatch",
    "pbs": "qsub",
    "lsf": "bsub",
    "cobalt": "cqsub",
}

_INTERNAL_FILES = frozenset(
    {
        "job.json",
        "spec.json",
        "state.json",
        "exit_code",
        "submit.sh",
        "native_id",
        "scheduler_id",
        "cancel",
        *jarvis_submit.SITE_FILES,
    }
)

# The variable each scheduler sets to the job's own id, inside the job.
_JOB_ID_VARIABLES: dict[SchedulerName, str] = {
    "slurm": "SLURM_JOB_ID",
    "pbs": "PBS_JOBID",
    "lsf": "LSB_JOBID",
    "cobalt": "COBALT_JOBID",
}


def name_submit(scheduler: SchedulerName, argv: list[str], name: str) -> list[str]:
    """Add the job name to the submit command, so ``find`` can reconcile by name.

    psij 0.9.11's templates read a ``job.name`` its ``Job`` does not have, so a
    Slurm job is named after its script; relay names the job on the command line.
    """
    flags = {"slurm": [f"--job-name={name}"], "pbs": ["-N", name], "lsf": ["-J", name]}
    return [argv[0], *flags.get(scheduler, []), *argv[1:]]


def mark_script(script: str, scheduler: SchedulerName, job_dir: Path) -> str:
    """Have the job write its scheduler id into its own directory when it starts.

    That record survives the scheduler forgetting the job, and links the job
    directory to psij's exit-code file when relay died before keeping the id.
    """
    variable = _JOB_ID_VARIABLES[scheduler]
    target = shlex.quote(str(job_dir / "scheduler_id"))
    line = f'printf "%s\\n" "${{{variable}:-}}" > {target}'
    lines = script.split("\n")
    at = 1
    while at < len(lines) and (not lines[at].strip() or lines[at].startswith("#")):
        at += 1
    return "\n".join([*lines[:at], line, *lines[at:]])


def detect_scheduler() -> SchedulerName | None:
    """Return the batch scheduler whose submit command is on ``PATH``."""
    for name, command in _SUBMIT_COMMANDS.items():
        if shutil.which(command):
            return name
    return None


class LocalConfig(BaseModel):
    """Settings for the ``local`` adapter."""

    model_config = ConfigDict(extra="forbid")

    scheduler: SchedulerChoice = Field(
        default="auto",
        description=(
            "auto picks the scheduler whose submit command is on PATH, and refuses to run jobs "
            "here when it finds none but the host shows a batch system. none runs them here"
        ),
    )
    work_dir: str | None = Field(
        default=None, description="Where job directories go. Defaults to the state directory"
    )
    outputs_dir: str | None = Field(default=None, description=site_outputs.HELP)
    submit_timeout_s: float = Field(default=60, gt=0)
    jarvis: str = Field(default="", description=jarvis_submit.JARVIS_SETTING_HELP)
    jarvis_graph: str = Field(default="", description=jarvis_submit.GRAPH_SETTING_HELP)
    install_walltime_s: int | None = Field(
        default=None,
        ge=60,
        description=jarvis_submit.INSTALL_WALLTIME_HELP,
    )

    @field_validator("jarvis")
    @classmethod
    def _jarvis_path(cls, value: str) -> str:
        return jarvis_submit.explicit_jarvis(value)

    @field_validator("jarvis_graph")
    @classmethod
    def _jarvis_graph(cls, value: str) -> str:
        return jarvis_submit.published_graph(value)


_PSIJ_STATES = {
    "NEW": JobState.QUEUED,
    "QUEUED": JobState.QUEUED,
    "ACTIVE": JobState.RUNNING,
    "COMPLETED": JobState.COMPLETED,
    "FAILED": JobState.FAILED,
    "CANCELED": JobState.CANCELLED,
}


class LocalAdapter(BaseAdapter[LocalConfig]):
    """The machine relay runs on."""

    name: ClassVar[str] = "local"
    Config: ClassVar[type[BaseModel]] = LocalConfig
    implements: ClassVar[frozenset[Verb]] = frozenset({"describe", "run", "exec", "files", "serve"})
    runs_packages: ClassVar[bool] = True
    reads_service_runtimes: ClassVar[bool] = True

    def __init__(self, config: LocalConfig, context: AdapterContext) -> None:
        super().__init__(config, context)
        base = Path(os.path.expanduser(config.work_dir)) if config.work_dir else context.state_dir
        self.work_dir = base
        self.jobs_root = base / "jobs"
        self.psij_dir = base / "psij"

    def scheduler(self) -> SchedulerName | None:
        """Return the scheduler jobs go to, or ``None`` for supervised processes."""
        choice = self.config.scheduler
        if choice == "none":
            return None
        if choice == "auto":
            return detect_scheduler()
        return choice

    async def describe(self) -> SiteInfo:
        scheduler = self.scheduler()
        if POSIX:
            found = await self._describe_posix()
            if found is not None:
                return found
        return await self._plain(scheduler)

    async def look(self) -> SiteInfo:
        """Look at this host: JARVIS's scheduler facts alone on POSIX, as ``ssh`` does."""
        if POSIX:
            found = await self._describe_posix(scheduler_only=True)
            if found is not None:
                facts = {key: found.facts.get(key) for key in ("host", "os", "machine", "home")}
                facts["look"] = "The scheduler's facts only; describe reads the rest"
                return found.model_copy(update={"facts": facts})
        return await self._plain(self.scheduler())

    async def _plain(self, scheduler: SchedulerName | None) -> SiteInfo:
        queues: list[str] = []
        if scheduler == "slurm":
            result = await run_bounded(
                ["sinfo", "-h", "-o", "%R"], timeout_s=15, max_output_bytes=65536
            )
            if result.exit_code == 0:
                queues = sorted({line.strip() for line in result.stdout.splitlines() if line})
        return SiteInfo(
            adapter=self.name,
            address=socket.gethostname(),
            scheduler=scheduler,
            queues=queues,
            facts={
                "os": platform.system(),
                "machine": platform.machine(),
                "cpus": os.cpu_count(),
                "python": platform.python_version(),
                "work_dir": str(self.work_dir),
                "outputs_dir": self.config.outputs_dir,
            },
            verbs=sorted(self.implements),
        )

    async def _describe_posix(self, *, scheduler_only: bool = False) -> SiteInfo | None:
        """Describe this host with the ``ssh`` adapter's script, as a worker site does.

        It reads JARVIS's ``sched info`` (else ``sinfo``), the resource graph
        and the MPI, so a site relay's worker reaches has the same facts as one
        reached over ``ssh``; ``scheduler_only`` reads the scheduler's facts
        alone. ``None`` when the script cannot run here.
        """
        from clio_relay.site import describing, scripts  # noqa: PLC0415

        script = scripts.describe_script(
            self.config.scheduler,
            self._home(),
            self.config.jarvis,
            self.config.jarvis_graph,
            scheduler_only=scheduler_only,
        )
        result = await run_bounded(
            ["sh", "-c", script], timeout_s=DESCRIBE_TIMEOUT_S, max_output_bytes=1 << 20
        )
        if result.timed_out or result.exit_code != 0 or "@@scheduler" not in result.stdout:
            return None
        described = describing.site_info(
            result.stdout,
            adapter=self.name,
            address=socket.gethostname(),
            verbs=self.implements,
            remote_dir=self._home(),
            jarvis=self.config.jarvis,
            graph_setting=self.config.jarvis_graph,
            outputs_dir=self.config.outputs_dir,
        )
        facts = {
            **described.info.facts,
            "cpus": os.cpu_count(),
            "python": platform.python_version(),
            "work_dir": str(self.work_dir),
        }
        return described.info.model_copy(update={"facts": facts})

    def _job_dir(self, operation_id: str) -> Path:
        return self.jobs_root / operation_id

    @staticmethod
    def job_name(operation_id: str) -> str:
        """Return the scheduler job name relay gives an operation, for reconciling."""
        return f"relay-{operation_id}"

    async def run(self, spec: JobSpec, *, operation_id: str) -> JobHandle:
        return cast(JobHandle, await self._start(spec, operation_id, mode="submit"))

    async def install_check(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], await self._start(spec, operation_id, mode="check"))

    async def plan_job(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any] | None:
        found = await self._start(spec, operation_id, mode="plan")
        return cast(dict[str, Any] | None, found)

    async def _start(
        self, spec: JobSpec, operation_id: str, *, mode: jarvis_submit.SiteMode
    ) -> JobHandle | dict[str, Any] | None:
        job_dir = self._job_dir(operation_id)
        scheduler = self.scheduler()
        if scheduler is None and self.config.scheduler == "auto":
            hints = await asyncio.to_thread(batch_hints)
            if hints:
                raise direct_refused(hints, site=self.context.title)
        jarvis_mode = bool(spec.steps())
        if not jarvis_mode and spec.executable is None:
            raise Refusal(RefusalReason.INVALID_SPEC, "give an executable or a package")
        if mode == "plan" and not jarvis_mode:
            return None
        if jarvis_mode and mode == "submit":
            existing = await asyncio.to_thread(self._jarvis_found, job_dir)
            if existing is not None:
                return existing
        if mode == "check" and jarvis_mode:
            result = await self._site_script(spec, job_dir, operation_id, mode)
            return jarvis_exits.checked(result.stdout)
        await asyncio.to_thread(job_dir.mkdir, parents=True, exist_ok=True)
        for item in spec.inputs:
            await asyncio.to_thread(
                self.context.content.materialize, item.sha256, job_dir / item.name
            )
        await asyncio.to_thread(
            (job_dir / "spec.json").write_text, spec.model_dump_json(indent=2), "utf-8"
        )
        if jarvis_mode:
            result = await self._site_script(spec, job_dir, operation_id, mode)
            if mode == "plan":
                r, site, w = result, self.context.title, self.config.install_walltime_s
                return jarvis_exits.planned(
                    r.exit_code, r.stdout, r.stderr, spec=spec, site=site, install_walltime_s=w
                )
            found = jarvis_submit.parse_handle(result.stdout)
            if found is None:
                raise Refusal(
                    RefusalReason.SUBMIT_FAILED,
                    "jarvis ppl submit printed no execution handle: "
                    f"{jarvis_exits.quoted(result.stdout) or 'no output'}",
                    scheduler="jarvis",
                )
            return self._jarvis_handle(found, job_dir, operation_id)
        if scheduler is None:
            return await self._start_supervised(spec, job_dir)
        return await self._submit_batch(scheduler, spec, job_dir, operation_id)

    def _home(self) -> str:
        return self.work_dir.as_posix()

    def _jarvis_document(
        self, spec: JobSpec, job_dir: Path, operation_id: str
    ) -> dict[str, object]:
        return jarvis_remote.document(
            spec,
            operation_id,
            job_dir.as_posix(),
            scheduler=self.scheduler() or "local",
            job_name=self.job_name(operation_id),
        )

    async def _site_script(
        self, spec: JobSpec, job_dir: Path, operation_id: str, mode: jarvis_submit.SiteMode
    ) -> ExecResult:
        """Run the site script's ``mode`` in the job directory, a check in ``checks/<op>``."""
        document = self._jarvis_document(spec, job_dir, operation_id)
        run_dir = self.work_dir / "checks" / operation_id if mode == "check" else job_dir

        def _write() -> None:
            run_dir.mkdir(parents=True, exist_ok=True)
            pipeline = jarvis_submit.render_pipeline(document)
            (run_dir / jarvis_submit.PIPELINE_FILE).write_text(pipeline, "utf-8")
            (run_dir / jarvis_submit.SCRIPT_FILE).write_text(jarvis_submit.SITE_SCRIPT, "utf-8")

        await asyncio.to_thread(_write)
        out = site_outputs.with_outputs(spec, self.config.outputs_dir)
        command = jarvis_submit.submit_command(
            out,
            operation_id=operation_id,
            jarvis=self.config.jarvis,
            home=self._home(),
            mode=mode,
            graph=self.config.jarvis_graph,
        )
        try:
            result = await run_bounded(
                shlex.split(command),
                timeout_s=self.config.submit_timeout_s,
                max_output_bytes=1 << 20,
                cwd=run_dir,
            )
        finally:
            if mode == "check":
                await asyncio.to_thread(shutil.rmtree, run_dir, True)
        if mode == "plan":
            # The plan's typed exits are raised where it is read (jarvis_exits.planned).
            return result
        self._refuse_jarvis_exit(result, spec)
        if result.exit_code != 0:
            raise jarvis_exits.step_failed(
                result.exit_code,
                result.stdout,
                jarvis_exits.failure_text(result.stdout, result.stderr),
                site=self.context.title,
                install=mode == "check",
            )
        return result

    def _refuse_jarvis_exit(self, result: ExecResult, spec: JobSpec) -> None:
        """Raise the refusal for the site script's typed exits (69, 3, 4, 5 and 6)."""
        r, site, w = result, self.context.title, self.config.install_walltime_s
        jarvis_exits.refuse(
            r.exit_code, r.stdout, r.stderr, spec=spec, site=site, install_walltime_s=w
        )

    async def plan_install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Plan ``ppl install +submit +plan`` from the job directory, submitting nothing."""
        job_dir = self._job_dir(operation_id)

        def _ready() -> None:
            job_dir.mkdir(parents=True, exist_ok=True)
            (job_dir / jarvis_submit.SCRIPT_FILE).write_text(jarvis_submit.SITE_SCRIPT, "utf-8")

        await asyncio.to_thread(_ready)
        document = self._jarvis_document(spec, job_dir, operation_id)
        argv = shlex.split(
            jarvis_submit.install_command(
                site_outputs.with_outputs(spec, self.config.outputs_dir),
                operation_id=operation_id,
                jarvis=self.config.jarvis,
                answers=answers,
                pipeline=jarvis_submit.install_pipeline(
                    document, self.config.install_walltime_s, answers
                ),
                home=self._home(),
                graph=self.config.jarvis_graph,
                plan=True,
            )
        )
        result = await run_bounded(
            argv, timeout_s=self.config.submit_timeout_s, max_output_bytes=1 << 20, cwd=job_dir
        )
        return jarvis_exits.planned(
            result.exit_code,
            result.stdout,
            result.stderr,
            spec=spec,
            site=self.context.title,
            install_walltime_s=self.config.install_walltime_s,
        )

    async def install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        """Submit ``ppl install +submit`` from the job directory, which it makes."""
        job_dir = self._job_dir(operation_id)

        def _ready() -> None:
            job_dir.mkdir(parents=True, exist_ok=True)
            (job_dir / jarvis_submit.SCRIPT_FILE).write_text(jarvis_submit.SITE_SCRIPT, "utf-8")

        await asyncio.to_thread(_ready)
        document = self._jarvis_document(spec, job_dir, operation_id)
        argv = shlex.split(
            jarvis_submit.install_command(
                site_outputs.with_outputs(spec, self.config.outputs_dir),
                operation_id=operation_id,
                jarvis=self.config.jarvis,
                answers=answers,
                pipeline=jarvis_submit.install_pipeline(
                    document, self.config.install_walltime_s, answers
                ),
                home=self._home(),
                graph=self.config.jarvis_graph,
            )
        )
        result = await run_bounded(
            argv, timeout_s=self.config.submit_timeout_s, max_output_bytes=1 << 20, cwd=job_dir
        )
        self._refuse_jarvis_exit(result, spec)
        found, out = jarvis_submit.parse_handle(result.stdout), result.stdout
        if here := jarvis_exits.without_job(self.name, result.exit_code, out, found, "supervised"):
            return here
        if result.exit_code != 0:
            raise jarvis_exits.step_failed(
                result.exit_code,
                out,
                result.stderr.strip() or out,
                site=self.context.title,
                install=True,
            )
        if found is None:
            raise Refusal(
                RefusalReason.SUBMIT_FAILED,
                "jarvis ppl install +submit printed no install job handle: "
                f"{jarvis_exits.quoted(out) or 'no output'}",
                scheduler="jarvis",
            )
        handle = self._jarvis_handle(found, job_dir, operation_id)
        handle.data["install"] = True
        return handle

    async def jarvis_home(self) -> str:
        return self._home()

    def _jarvis_handle(self, found: dict[str, Any], job_dir: Path, operation_id: str) -> JobHandle:
        try:
            said = (job_dir / jarvis_submit.SHARED_FILE).read_text("utf-8").strip()
        except OSError:
            said = ""
        native, data = jarvis_submit.handle_data(
            found,
            job_dir=job_dir.as_posix(),
            root=jarvis_submit.site_root(self._home()),
            shared=Path(said).as_posix() if said and Path(said).is_absolute() else None,
        )
        data["job_name"] = self.job_name(operation_id)
        data.update(jarvis_records(job_dir))
        return JobHandle(adapter=self.name, native_id=native, data=data)

    def _jarvis_found(self, job_dir: Path) -> JobHandle | None:
        """Return the handle of a package job JARVIS already accepted, if there is one."""
        try:
            text = (job_dir / jarvis_submit.SUBMISSION_FILE).read_text("utf-8")
        except FileNotFoundError:
            return None
        found = jarvis_submit.parse_handle(text)
        if found is None:
            return None
        return self._jarvis_handle(found, job_dir, job_dir.name)

    async def _submit_batch(
        self, scheduler: SchedulerName, spec: JobSpec, job_dir: Path, operation_id: str
    ) -> JobHandle:
        from psij import Job

        executor = _executor(scheduler, self.psij_dir)
        name = self.job_name(operation_id)
        job = Job(
            spec.to_psij(
                directory=str(job_dir),
                stdout_path=str(job_dir / "stdout"),
                stderr_path=str(job_dir / "stderr"),
                name=name,
            )
        )
        script = job_dir / "submit.sh"

        def _render() -> list[str]:
            context = executor._create_script_context(job)  # pyright: ignore[reportPrivateUsage]
            rendered = io.StringIO()
            executor.generate_submit_script(job, context, rendered)
            script.write_text(mark_script(rendered.getvalue(), scheduler, job_dir), "utf-8")
            return name_submit(scheduler, executor.get_submit_command(job, script), name)

        argv = await asyncio.to_thread(_render)
        result = await run_bounded(
            argv, timeout_s=self.config.submit_timeout_s, max_output_bytes=65536, cwd=job_dir
        )
        if result.exit_code != 0:
            raise Refusal(
                RefusalReason.SUBMIT_FAILED,
                f"{argv[0]} refused the job: {result.stderr.strip() or result.stdout.strip()}",
                scheduler=scheduler,
                exit_code=result.exit_code,
            )
        native_id = executor.job_id_from_submit_output(result.stdout)
        await asyncio.to_thread((job_dir / "native_id").write_text, native_id, "utf-8")
        return self._batch_handle(scheduler, native_id, job_dir, name)

    def _batch_handle(
        self, scheduler: SchedulerName, native_id: str, job_dir: Path, name: str
    ) -> JobHandle:
        return JobHandle(
            adapter=self.name,
            native_id=native_id,
            data={
                "mode": "scheduler",
                "scheduler": scheduler,
                "job_dir": str(job_dir),
                "job_name": name,
                "script_dir": str(self.psij_dir / scheduler),
            },
        )

    async def _start_supervised(self, spec: JobSpec, job_dir: Path) -> JobHandle:
        assert spec.executable is not None
        job = {
            "executable": spec.executable,
            "arguments": spec.arguments,
            "directory": spec.directory or str(job_dir),
            "environment": spec.environment,
            "inherit_environment": spec.inherit_environment,
            "stdin_path": spec.stdin_path,
            "stdout_path": spec.stdout_path or str(job_dir / "stdout"),
            "stderr_path": spec.stderr_path or str(job_dir / "stderr"),
        }

        def _launch() -> int:
            (job_dir / "job.json").write_text(json.dumps(job, indent=2), encoding="utf-8")
            log = (job_dir / "supervisor.log").open("ab")
            flags = 0
            if not POSIX:
                flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
                    subprocess, "CREATE_NEW_PROCESS_GROUP", 0
                )
            with log:
                process = subprocess.Popen(
                    [sys.executable, "-m", "clio_relay.adapters._supervise", str(job_dir)],
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    close_fds=True,
                    start_new_session=POSIX,
                    creationflags=flags,
                )
            threading.Thread(target=process.wait, name="relay-reap", daemon=True).start()
            return process.pid

        pid = await asyncio.to_thread(_launch)
        return JobHandle(
            adapter=self.name,
            native_id=f"pid:{pid}",
            data={"mode": "supervised", "job_dir": str(job_dir), "supervisor_pid": pid},
        )

    async def find(self, operation_id: str) -> JobHandle | None:
        job_dir = self._job_dir(operation_id)
        submitted = await asyncio.to_thread(self._jarvis_found, job_dir)
        if submitted is not None:
            return submitted
        scheduler = self.scheduler()
        for kept in ("native_id", "scheduler_id"):
            native_file = job_dir / kept
            if scheduler is None or not native_file.is_file():
                continue
            native_id = native_file.read_text(encoding="utf-8").strip()
            if native_id:
                name = self.job_name(operation_id)
                return self._batch_handle(scheduler, native_id, job_dir, name)
        state_file = job_dir / "state.json"
        if state_file.is_file():
            state: dict[str, Any] = json.loads(state_file.read_text(encoding="utf-8"))
            pid = state.get("supervisor_pid")
            return JobHandle(
                adapter=self.name,
                native_id=f"pid:{pid}",
                data={"mode": "supervised", "job_dir": str(job_dir), "supervisor_pid": pid},
            )
        if (job_dir / "job.json").is_file():
            return JobHandle(
                adapter=self.name,
                native_id=None,
                data={"mode": "supervised", "job_dir": str(job_dir)},
            )
        if scheduler == "slurm":
            name = self.job_name(operation_id)
            for argv in (
                ["squeue", "--me", "-h", "-t", "all", "-n", name, "-o", "%i"],
                ["sacct", "-n", "-X", "-P", "--name", name, "-o", "JobID"],
            ):
                result = await run_bounded(argv, timeout_s=15, max_output_bytes=4096)
                ids = [line.strip() for line in result.stdout.splitlines() if line.strip()]
                if result.exit_code == 0 and ids:
                    return self._batch_handle(scheduler, ids[0], job_dir, name)
        return None

    async def status(self, handle: JobHandle) -> JobStatus:
        if handle.data.get("mode") == "jarvis":
            return await self._jarvis_status(handle)
        if handle.data.get("mode") == "scheduler":
            status = await self._batch_status(handle)
        else:
            status = await asyncio.to_thread(self._supervised_status, handle)
        if status.state.final:
            await asyncio.to_thread(self._drop_transient, handle)
            status.outputs = await asyncio.to_thread(self._outputs, handle)
        return status

    async def _execution(self, handle: JobHandle, verb: jarvis_submit.ExecutionVerb) -> str:
        """Run ``jarvis execution <verb>`` for the job, with the JARVIS that submitted it."""
        result = await self._run_execution(handle, verb)
        if result.exit_code != 0:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"jarvis execution {verb} did not answer: "
                f"{jarvis_exits.quoted(result.stderr.strip() or result.stdout) or 'no output'}",
            )
        return result.stdout

    async def service_runtimes(self, handle: JobHandle) -> dict[str, Any] | None:
        """``jarvis execution service-runtimes +json`` for a JARVIS job."""
        if handle.data.get("mode") != "jarvis" or not handle.data.get("job_dir"):
            return None
        result = await self._run_execution(handle, "service-runtimes")
        if result.exit_code != 0:
            return None
        return jarvis_submit.parse_document(result.stdout, jarvis_submit.SERVICE_RUNTIMES_SCHEMA)

    async def _run_execution(
        self, handle: JobHandle, verb: jarvis_submit.ExecutionVerb
    ) -> ExecResult:
        job_dir = Path(handle.data["job_dir"])
        jarvis = recorded(job_dir, jarvis_submit.JARVIS_FILE)
        if not jarvis:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"the job directory {job_dir} does not say which JARVIS submitted the job",
            )
        execution_id, pipeline = jarvis_submit.handle_pipeline(handle.data)
        argv = jarvis_submit.execution_argv(
            verb,
            execution_id,
            root=recorded(job_dir, ROOT_FILE) or jarvis_submit.site_root(self._home()),
            jarvis=jarvis,
            pipeline=pipeline,
        )
        # stop waits for nothing here: JARVIS signals the job and returns its record.
        return await run_bounded(argv, timeout_s=120, max_output_bytes=1 << 20, cwd=job_dir)

    async def _jarvis_status(self, handle: JobHandle) -> JobStatus:
        """Read the job from JARVIS's execution record; relay keeps no state of its own."""
        job_dir = Path(handle.data["job_dir"])
        if not await asyncio.to_thread(job_dir.is_dir):
            return JobStatus(
                state=JobState.FAILED,
                native_state="lost",
                message=f"the job directory {job_dir} is gone",
            )
        answer = await self._execution(handle, "get")
        record = jarvis_submit.parse_document(answer, jarvis_submit.RECORD_SCHEMA)
        if record is None:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                "jarvis execution get printed no record: "
                f"{jarvis_exits.quoted(answer) or 'no output'}",
            )
        status = jarvis_submit.record_status(record, job_id=handle.native_id)
        execution_id, pipeline = jarvis_submit.handle_pipeline(handle.data)
        execution = str(handle.data.get("execution_dir") or "") or (
            jarvis_submit.execution_dir(
                jarvis_submit.site_root(self._home()), execution_id, pipeline=pipeline
            )
        )
        if not handle.data.get("install"):
            states = Path(execution) / jarvis_plan.STATES_FILE
            found = await asyncio.to_thread(jarvis_plan.read, states, jarvis_plan.component_states)
            status.components = found or []
            if status.state.final and status.ended_at is None:
                status.ended_at = jarvis_submit.scheduler_end_time(record, status.components)
        if not status.state.final or handle.data.get("install"):
            return status
        snapshot = jarvis_submit.parse_document(
            await self._execution(handle, "artifacts"), jarvis_submit.ARTIFACTS_SCHEMA
        )
        published = (
            jarvis_submit.artifact_outputs(snapshot, execution=execution)
            if snapshot is not None
            else []
        )
        shared = await asyncio.to_thread(jarvis_submit.scan_local_shared_outputs, Path(execution))
        status.outputs = jarvis_submit.merge_discovered_outputs(
            published, shared, execution=execution
        )
        await asyncio.to_thread(self._drop_transient, handle)
        return status

    @staticmethod
    def _drop_transient(handle: JobHandle) -> None:
        """Remove the job directory's copies of inputs marked transient (RL16)."""
        job_dir = Path(handle.data["job_dir"])
        try:
            spec = JobSpec.model_validate_json((job_dir / "spec.json").read_text("utf-8"))
        except (FileNotFoundError, ValueError):
            return
        for item in spec.inputs:
            if item.transient:
                (job_dir / item.name).unlink(missing_ok=True)

    async def _batch_status(self, handle: JobHandle) -> JobStatus:
        scheduler = cast(SchedulerName, handle.data["scheduler"])
        native_id = handle.native_id
        assert native_id is not None
        executor = _executor(scheduler, self.psij_dir)
        argv = executor.get_status_command([native_id])
        result = await run_bounded(argv, timeout_s=30, max_output_bytes=1 << 20)
        if result.timed_out or result.exit_code is None:
            raise Refusal(RefusalReason.TIMEOUT, f"{argv[0]} did not answer", scheduler=scheduler)
        try:
            found = executor.parse_status_output(result.exit_code, result.stdout)
        except Exception as exc:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"cannot read {argv[0]} output: {exc}",
                scheduler=scheduler,
            ) from exc
        observed = found.get(native_id)
        exit_code, ended_at = self._batch_exit_info(handle)
        cancelled = Path(handle.data["job_dir"], "cancel").exists()
        if observed is None:
            if exit_code is not None:
                state = JobState.COMPLETED if exit_code == 0 else JobState.FAILED
                return JobStatus(
                    state=state, exit_code=exit_code, native_state="gone", ended_at=ended_at
                )
            if cancelled:
                return JobStatus(state=JobState.CANCELLED, native_state="gone")
            # The scheduler forgot the job and it left no exit code: there is
            # no evidence it failed, so it stays open until someone cancels it.
            return JobStatus(
                state=JobState.RUNNING,
                native_state="unknown",
                message=(
                    f"{argv[0]} no longer lists job {native_id} and it wrote no exit code, "
                    "so there is no telling how it ended; cancel ends the operation"
                ),
            )
        state = _PSIJ_STATES.get(observed.state.name, JobState.RUNNING)
        if state == JobState.COMPLETED and exit_code not in (None, 0):
            state = JobState.FAILED
        if state == JobState.FAILED and cancelled:
            state = JobState.CANCELLED
        return JobStatus(
            state=state,
            exit_code=exit_code if state.final else None,
            native_state=observed.state.name,
            message=observed.message,
            ended_at=ended_at if state.final else None,
            scheduler_end=queue_end(
                scheduler, native_id, result.stdout, observed.state.name, observed.message
            )
            if state.final
            else None,
        )

    @staticmethod
    def _batch_exit_info(handle: JobHandle) -> tuple[int | None, datetime | None]:
        path = Path(handle.data["script_dir"], f"{handle.native_id}.ec")
        with contextlib.suppress(FileNotFoundError, ValueError, OSError):
            code = int(path.read_text(encoding="utf-8").strip())
            return code, datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        return None, None

    @staticmethod
    def _iso_time(value: object) -> datetime | None:
        if not isinstance(value, str) or not value:
            return None
        with contextlib.suppress(ValueError):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
        return None

    def _supervised_status(self, handle: JobHandle) -> JobStatus:
        job_dir = Path(handle.data["job_dir"])
        try:
            state: dict[str, Any] = json.loads((job_dir / "state.json").read_text("utf-8"))
        except FileNotFoundError:
            if processes.alive(handle.data.get("supervisor_pid")):
                return JobStatus(state=JobState.QUEUED, native_state="starting")
            return JobStatus(
                state=JobState.FAILED,
                native_state="lost",
                message="the supervisor ended before it recorded the job",
            )
        except json.JSONDecodeError:
            return JobStatus(state=JobState.QUEUED, native_state="starting")
        name = str(state.get("state", "queued"))
        exit_code = state.get("exit_code")
        try:
            job_state = JobState(name)
        except ValueError:
            job_state = JobState.RUNNING
        if not job_state.final and not processes.alive(state.get("supervisor_pid")):
            return JobStatus(
                state=JobState.FAILED,
                native_state="lost",
                message="the supervisor is gone; the machine may have restarted",
            )
        return JobStatus(
            state=job_state,
            exit_code=exit_code if isinstance(exit_code, int) else None,
            native_state=name,
            started_at=self._iso_time(state.get("started_at")),
            ended_at=self._iso_time(state.get("ended_at")) if job_state.final else None,
        )

    def _outputs(self, handle: JobHandle) -> list[OutputRef]:
        job_dir = Path(handle.data["job_dir"])
        found: list[OutputRef] = []
        if not job_dir.is_dir():
            return found
        for path in sorted(job_dir.rglob("*")):
            relative = path.relative_to(job_dir).as_posix()
            if not path.is_file() or relative in _INTERNAL_FILES or relative.startswith("."):
                continue
            if relative == "supervisor.log":
                continue
            found.append(OutputRef(name=relative, path=str(path), size=path.stat().st_size))
        return found

    async def cancel(self, handle: JobHandle) -> JobStatus:
        if handle.data.get("mode") == "jarvis":
            return await self._jarvis_control(handle, "cancel")
        job_dir = Path(handle.data["job_dir"])
        await asyncio.to_thread(job_dir.mkdir, parents=True, exist_ok=True)
        await asyncio.to_thread((job_dir / "cancel").write_text, "cancel", "utf-8")
        if handle.data.get("mode") == "scheduler":
            scheduler = cast(SchedulerName, handle.data["scheduler"])
            executor = _executor(scheduler, self.psij_dir)
            assert handle.native_id is not None
            argv = executor.get_cancel_command(handle.native_id)
            result = await run_bounded(argv, timeout_s=30, max_output_bytes=65536)
            if result.exit_code != 0:
                current = await self.status(handle)
                if current.state.final:
                    return current
                raise Refusal(
                    RefusalReason.NOT_CANCELLABLE,
                    f"{argv[0]} failed: {result.stderr.strip() or result.stdout.strip()}",
                )
            for _ in range(20):
                current = await self.status(handle)
                if current.state.final:
                    return current
                await asyncio.sleep(0.5)
            return JobStatus(state=JobState.CANCELLED, native_state="cancel requested")
        await asyncio.to_thread(self._signal_supervised, job_dir)
        for _ in range(20):
            current = await self.status(handle)
            if current.state.final:
                return current
            await asyncio.sleep(0.25)
        return await self.status(handle)

    async def stop(self, handle: JobHandle) -> JobStatus:
        """``jarvis execution stop`` for a JARVIS job; any other job is cancelled."""
        if handle.data.get("mode") == "jarvis":
            return await self._jarvis_control(handle, "stop")
        return await self.cancel(handle)

    async def _jarvis_control(
        self, handle: JobHandle, verb: jarvis_submit.ExecutionVerb
    ) -> JobStatus:
        current = await self.status(handle)
        if current.state.final:
            return current
        result = await self._run_execution(handle, verb)
        if result.exit_code != 0:
            current = await self.status(handle)
            if current.state.final:
                return current
            raise jarvis_submit.execution_failed(verb, result.stderr + "\n" + result.stdout)
        return await self.status(handle)

    @staticmethod
    def _signal_supervised(job_dir: Path) -> None:
        # On Windows the supervisor sees the cancel file and stops the child's tree itself.
        if not POSIX:
            return
        try:
            state: dict[str, Any] = json.loads((job_dir / "state.json").read_text("utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            return
        child = state.get("child_pid")
        if not isinstance(child, int):
            return
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(child, signal.SIGTERM)

    async def exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        return await run_bounded(
            command,
            timeout_s=timeout_s,
            max_output_bytes=max_output_bytes,
            cwd=self.work_dir if self.work_dir.is_dir() else None,
            on_stall=on_stall,
        )

    async def files(self) -> FileAccess:
        await asyncio.to_thread(self.work_dir.mkdir, parents=True, exist_ok=True)
        return LocalFileAccess(self.work_dir, self.context.content)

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

    async def open_stream(
        self,
        *,
        socket_path: str | None = None,
        command: Sequence[str] | None = None,
        timeout_s: float = 30.0,
    ) -> Any:
        """Open a local bidirectional NDJSON message stream (subprocess or ``0600`` Unix socket)."""
        from clio_relay.streams.channel import LocalSocketMessageStream, PipeMessageStream
        from clio_relay.streams.errors import StreamLinkDownError
        from clio_relay.streams.scoping import site_stream_scope
        from clio_relay.streams.site_socket import resolve_site_socket_path
        from clio_relay.streams.wire import MAX_FRAME_BYTES

        del timeout_s
        scope = site_stream_scope(self.context.state_dir, self.context.site_id, self.name)
        if command is not None:
            if not command:
                raise Refusal(
                    RefusalReason.INVALID_ARGUMENTS,
                    "open_stream command must not be empty",
                    site=self.context.site_id,
                )
            try:
                proc = await asyncio.create_subprocess_exec(
                    *command,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    limit=MAX_FRAME_BYTES,
                )
            except OSError as exc:
                raise StreamLinkDownError(
                    f"could not start local stream command {command[0]!r}: {exc}",
                    site_id=self.context.site_id,
                ) from exc
            assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
            stdin_pipe, stdout_pipe, stderr_pipe = proc.stdin, proc.stdout, proc.stderr
            stderr_lines: deque[str] = deque(maxlen=64)

            async def _drain_stderr() -> None:
                try:
                    while True:
                        raw = await stderr_pipe.readline()
                        if not raw:
                            break
                        stderr_lines.append(raw.decode("utf-8", errors="replace").rstrip("\r\n"))
                except (OSError, asyncio.CancelledError):
                    pass

            stderr_task = asyncio.create_task(_drain_stderr())

            async def _write(data: bytes) -> None:
                stdin_pipe.write(data)
                await stdin_pipe.drain()

            async def _close() -> None:
                with contextlib.suppress(OSError):
                    stdin_pipe.close()
                if proc.returncode is None:
                    with contextlib.suppress(OSError):
                        proc.terminate()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=3.0)
                    except TimeoutError:
                        with contextlib.suppress(OSError):
                            proc.kill()
                        with contextlib.suppress(OSError):
                            await proc.wait()
                if not stderr_task.done():
                    stderr_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await stderr_task

            return PipeMessageStream(
                scope,
                read_line=stdout_pipe.readline,
                write_bytes=_write,
                is_alive=lambda: proc.returncode is None,
                on_close=_close,
                remote_socket_path=None,
                stderr_tail=lambda: "\n".join(stderr_lines),
            )

        target = resolve_site_socket_path(scope, socket_path)
        stream = LocalSocketMessageStream(scope, target)
        return await stream.start()
