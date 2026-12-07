"""Rendering a job for the site: PSI/J's submit script, or JARVIS's pipeline and site script.

Run where relay runs, under every adapter; :class:`clio_relay.site.jobs.SiteJobs`
copies what it renders to the site and submits it there.
"""

from __future__ import annotations

import io
import shlex
import tempfile
from datetime import timedelta
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, cast

from clio_relay import jarvis_remote, jarvis_submit, site_outputs
from clio_relay.jobs.psij_executors import batch_executor as _executor
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec
from clio_relay.site import scripts, signals, slurm_paths
from clio_relay.site.settings import SchedulerName, SiteSettings

if TYPE_CHECKING:
    from psij import Job
    from psij.executors.batch.batch_scheduler_executor import BatchSchedulerExecutor


class SitePath(PurePosixPath):
    """A path on the site. PSI/J calls ``absolute()``, which must not touch this machine."""

    def absolute(self) -> SitePath:
        return self


def remote_path(base: PurePosixPath, value: str | None) -> PurePosixPath | None:
    if value is None:
        return None
    path = PurePosixPath(value.replace("\\", "/"))
    return path if path.is_absolute() else base / path


def walltime(spec: JobSpec) -> timedelta | None:
    """Return the walltime the spec asks for, or None when it gives none.

    The duration comes from the caller or from the site's ``defaults.duration``.
    With none, no walltime is rendered and the scheduler's default applies.
    """
    return spec.attributes.duration


class Rendered:
    """What a submit needs: files to copy, and the command that submits."""

    def __init__(self) -> None:
        self.files: dict[str, str] = {}
        self.launcher_dir: str | None = None
        self.launcher_files: list[Path] = []
        self.submit_command = ""


def jarvis(
    settings: SiteSettings,
    spec: JobSpec,
    operation_id: str,
    job_dir: PurePosixPath,
    name: str,
    mode: jarvis_submit.SiteMode,
    *,
    scheduler: str,
) -> Rendered:
    document = jarvis_remote.document(
        spec, operation_id, str(job_dir), scheduler=scheduler, job_name=name
    )
    rendered = Rendered()
    rendered.files[jarvis_submit.PIPELINE_FILE] = jarvis_submit.render_pipeline(document)
    rendered.files[jarvis_submit.SCRIPT_FILE] = jarvis_submit.SITE_SCRIPT
    rendered.submit_command = jarvis_submit.submit_command(
        site_outputs.with_outputs(spec, settings.outputs_dir),
        operation_id=operation_id,
        jarvis=settings.jarvis,
        home=settings.remote_dir,
        mode=mode,
        graph=settings.jarvis_graph,
    )
    return rendered


def psij(
    render_dir: Path,
    spec: JobSpec,
    scheduler: SchedulerName | None,
    root: PurePosixPath,
    job_dir: PurePosixPath,
    name: str,
) -> Rendered:
    workdir = remote_path(job_dir, spec.directory) or job_dir
    stdout = remote_path(workdir, spec.stdout_path) or job_dir / "stdout"
    stderr = remote_path(workdir, spec.stderr_path) or job_dir / "stderr"
    stdin = remote_path(workdir, spec.stdin_path)
    rendered = Rendered()
    if scheduler is None:
        assert spec.executable is not None
        rendered.files["supervise.sh"] = scripts.supervise_script(job_dir)
        rendered.files["child.sh"] = scripts.child_script(
            directory=workdir,
            executable=spec.executable,
            arguments=spec.arguments,
            environment=spec.environment,
            inherit_environment=spec.inherit_environment,
            stdin_path=stdin,
            stdout_path=stdout,
            stderr_path=stderr,
        )
        rendered.submit_command = scripts.DETACHED_SUBMIT
        return rendered
    from psij import Job

    executor = _executor(scheduler, render_dir)
    psij_spec = spec.to_psij(name=name)
    # Relay never sets a walltime of its own (RL18). With none in the spec, PSI/J
    # gets None and writes no directive, so the scheduler's default applies.
    psij_attributes: Any = psij_spec.attributes
    psij_attributes.duration = walltime(spec)
    # PSI/J would make these absolute against this machine. They are the site's paths.
    psij_spec._directory = workdir  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    psij_spec._stdout_path = stdout  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    psij_spec._stderr_path = stderr  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    psij_spec._stdin_path = stdin  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    job = Job(psij_spec)
    # PSI/J's templates name the job from ``job.name``, which its Job lacks.
    job.name = name  # pyright: ignore[reportAttributeAccessIssue]
    launcher_dir, launcher_files = _launcher(executor, job)
    context: dict[str, Any] = executor._create_script_context(job)  # pyright: ignore[reportPrivateUsage]
    psij_context = cast(dict[str, Any], context["psij"])
    command = [str(part) for part in psij_context["launch_command"]]
    command[1] = str(root / "psij" / launcher_dir / Path(command[1]).name)
    command[3] = ""
    # PSI/J's launcher takes the stdin, stdout and stderr paths as arguments 6 to 8.
    marks = slurm_paths.mark(command, range(6, 9)) if scheduler == "slurm" else {}
    psij_context["launch_command"] = command
    psij_context["script_dir"] = str(job_dir)
    buffer = io.StringIO()
    executor.generate_submit_script(job, context, buffer)
    script = buffer.getvalue()
    if scheduler == "pbs":
        # PSI/J 0.9.11's pbspro template writes -N="name", which qsub refuses.
        script = script.replace(f'#PBS -N="{name}"', f"#PBS -N {name}")
    elif scheduler == "slurm":
        script = slurm_paths.expand(script, marks)
        script = signals.forward_signals(script, command[1], str(job_dir))
    rendered.files["submit.sh"] = script
    script_path = cast(Path, SitePath(job_dir / "submit.sh"))
    rendered.submit_command = shlex.join(executor.get_submit_command(job, script_path))
    rendered.launcher_dir = launcher_dir
    rendered.launcher_files = launcher_files
    return rendered


def write_outbox(base: Path, operation_id: str, files: dict[str, str]) -> Path:
    """Write ``files`` to a new directory of this call's own under ``base``, and return it.

    ``base`` and the directory are made here, so a removed or never-made base is
    no failure, and no other call writes to or removes this one's directory.
    """
    base.mkdir(parents=True, exist_ok=True)
    outbox = Path(tempfile.mkdtemp(prefix=f"{operation_id}.", dir=base))
    for name, content in files.items():
        (outbox / name).write_bytes(content.replace("\r\n", "\n").encode("utf-8"))
    return outbox


def _launcher(executor: BatchSchedulerExecutor, job: Job) -> tuple[str, list[Path]]:
    """Deploy PSI/J's launcher scripts here, and return their directory name and files."""
    launcher = executor._get_launcher_from_job(job)  # pyright: ignore[reportPrivateUsage]
    ensure = getattr(launcher, "_ensure_launcher_deployed", None)
    if ensure is None:
        raise Refusal(
            RefusalReason.INVALID_SPEC,
            f"the {type(launcher).__name__} launcher is not script based",
        )
    ensure()
    deployed = Path(launcher._deployed_script_path)  # pyright: ignore
    deploy = cast(list[Path], launcher._files_to_deploy())  # pyright: ignore
    files = [deployed.parent / path.name for path in deploy]
    return deployed.parent.name, files
