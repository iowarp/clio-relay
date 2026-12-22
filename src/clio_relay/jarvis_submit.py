"""A package job handed to JARVIS: the pipeline, the site script, the records (RL40, RL45).

JARVIS owns a package job from end to end. Relay renders one pipeline YAML
from the job, with the run's resources in its ``scheduler:`` block, and a site
script hands it to JARVIS:

- ``submit`` runs ``jarvis ppl submit <pipeline> --execution-id <op> +json`` on
  the login host. JARVIS seals the execution directory, writes the typed
  ``.jarvis-execution.json`` record and the allocation hostfile, binds the
  interpreter and ``JARVIS_ROOT``, and submits through PSI/J to the site's
  scheduler (slurm, pbs, lsf, flux or cobalt), or as JARVIS's ``local`` job on a
  site with none. Every adapter submits this one way: ssh with its own ``ssh``,
  Tapis through its ``exec``, local in place (:mod:`clio_relay.jarvis_remote`).
- ``install`` runs ``jarvis ppl install yaml <pipeline> --answers <file>
  +submit --execution-id <op>-install +json``: JARVIS installs what the
  pipeline's packages need, as a job of its own; a later round is <op>-install-2 on.
  ``recheck`` adds ``+check``: JARVIS only checks in that job.

The login host runs no Spack: for a pipeline with a ``scheduler:`` block,
JARVIS's ``ppl install +check`` there reads the ``install-check.json`` record
a job's check wrote. A submit asks that light check first. When software is
missing, needs a decision, or has no matching record (``install_unchecked``),
the script prints JARVIS's ``jarvis.install-report.v1`` and exits 3, before
any ``sbatch``. Relay asks
the person to approve the install and answer each question
(:func:`install_needed`), or asks nothing and runs ``recheck`` for
``install_unchecked``, follows that job, and then submits the run again.

Every JARVIS call runs in the site's one JARVIS root, ``<CLIO site home>/jarvis``
(:func:`site_root`), each operation in a pipeline of its own, so the person's
own ``~/.ppi-jarvis`` is never read or changed. Status, outputs,
services, cancel and stop all go through JARVIS's ``execution`` commands and its
record, never through relay's own tracking of the batch job or the scheduler.

Relay always runs its own pinned JARVIS, by absolute path, never a ``jarvis``
found on the site's ``PATH``: an older one would reject the service reports and
skip JARVIS's refusal to build on the login node. :data:`SETUP_SCRIPT` puts
jarvis-cd at :data:`JARVIS_PIN` under the CLIO site home with a root and
clio-jarvis, each pin in a directory of its own so a job keeps the one it was
submitted with, after the person approves it, and the site script refuses when
the current root is not set up at the pin (:func:`missing_jarvis`).
A site that needs another JARVIS names its path in the adapter's ``jarvis``
setting (:func:`explicit_jarvis`).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import posixpath
import re
import shlex
import stat
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

import yaml

from clio_relay.jarvis_graph import NO_BUILTIN_ENV
from clio_relay.jarvis_graph import PKG_TYPE as GRAPH_PKG_TYPE
from clio_relay.jarvis_installs import SETUP_SCRIPT
from clio_relay.jarvis_record import install_progress, scheduler_end_time, scheduler_start
from clio_relay.jarvis_site import (
    CLIO_JARVIS_REF,
    CLIO_JARVIS_URL,
    JARVIS_SOURCE,
    PACKAGES_SCRIPT,
    SITE_ROOT_DIR,
    Unset,
    root_sentence,
    site_pin,
)
from clio_relay.jarvis_site import JARVIS_PIN as JARVIS_PIN
from clio_relay.jarvis_site_script import GRAPH_LOOKUP as GRAPH_LOOKUP
from clio_relay.jarvis_site_script import SITE_SCRIPT as SITE_SCRIPT
from clio_relay.jobs.handles import VIEW_METADATA, JobState, JobStatus, OutputRef
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, PackageRef, ParamValue, step_id, step_ids
from clio_relay.jobs.stopping import DEFAULT_STOP_BUDGET, stop_phase_line
from clio_relay.quoting import quoted

PIPELINE_FILE = "relay.pipeline.yaml"
SCRIPT_FILE = "relay-jarvis.sh"
SUBMISSION_FILE = "relay.submission.json"
"""The ``jarvis.execution.handle.v1`` line ``ppl submit`` printed."""
REFUSAL_FILE = "relay.refusal.json"
"""Written when the site has no JARVIS, or no Spack for it: ``{"reason", "missing", "tried"}``."""
JARVIS_FILE = "relay.jarvis"
"""The JARVIS program the site script found, for the ``execution`` commands later."""
ANSWERS_FILE = "relay.answers.json"
"""The person's answers to JARVIS's install questions, ``{issue_id: {constraint, ...}}``."""
INSTALL_FILE = "relay.install.json"
"""The ``jarvis.execution.handle.v1`` line ``ppl install +submit`` printed."""
SHARED_FILE = "relay.shared"
"""The job's pipeline directory in JARVIS's shared one (the outputs directory, or the root's)."""
SHARED_SCHEMA = "clio-relay.shared.v1"
"""The line the site script prints with ``path``, the same as :data:`SHARED_FILE`."""
SIZED_FILE = "relay.cores.json"
"""The site script's :data:`SIZED_SCHEMA` record of the job's Slurm CPUs per rank."""
SIZED_SCHEMA = "clio-relay.cores.v1"
"""How the site script turned the cores per rank into the scheduler's ``cpus_per_task``.

``cores_per_rank`` (asked), ``scheduler``, ``unit`` (``hardware threads`` on
Slurm, else ``cores``), ``threads_per_core`` (the resource graph's, or null),
``cpus_per_task`` (what the pipeline asks), ``graph`` and ``graph_source`` (the
graph it read: ``setting``, ``site`` or ``relay``), ``heterogeneous`` (the
graph's) and ``unknown``: why the threads per core are unknown, when they are,
in which case a Slurm rank asks one CPU per core."""
CORES_ENV = "CLIO_RELAY_CORES_PER_RANK"
"""The cores per rank the person asked for, which the site script turns into the
scheduler's ``cpus_per_task`` with the resource graph's threads per core."""

SITE_FILES = (
    PIPELINE_FILE,
    SCRIPT_FILE,
    SUBMISSION_FILE,
    REFUSAL_FILE,
    JARVIS_FILE,
    ANSWERS_FILE,
    INSTALL_FILE,
    SHARED_FILE,
    SIZED_FILE,
)
"""Files the site script keeps in the job directory. They are not outputs."""

HANDLE_SCHEMA = "jarvis.execution.handle.v1"
RECORD_SCHEMA = "jarvis.execution.record.v1"
ARTIFACTS_SCHEMA = "jarvis.execution.artifacts.v1"
SERVICE_RUNTIMES_SCHEMA = "jarvis.execution.service-runtimes.v1"
INSTALL_REPORT_SCHEMA = "jarvis.install-report.v1"
RECORD_FILE = ".jarvis-execution.json"

BOOTSTRAP_DIR = "jarvis-cd"
"""Relay's own files under the CLIO site home: the setup's lock and log, the site's record."""
HOME_ENV = "CLIO_RELAY_JARVIS_HOME"
"""The CLIO site home, where the site script finds relay's JARVIS and the site's root."""
PIN_ENV = "CLIO_RELAY_JARVIS_PIN"
"""What the site script expects in the root's pin file (:func:`clio_relay.jarvis_site.site_pin`)."""
JARVIS_SETTING_HELP = (
    "Leave empty: the pinned jarvis-cd runs, installed with uv under the site directory. "
    "Only a site that needs another jarvis names its path here, absolute or from ~/. A jarvis "
    "found on the site's PATH never runs"
)
"""The description of an adapter's ``jarvis`` setting (:func:`explicit_jarvis`)."""
GRAPH_SETTING_HELP = (
    "Leave empty: JARVIS uses the resource graph the site publishes as $JARVIS_RESOURCE_GRAPH "
    "in the person's login environment, else a graph under the site directory. A site that "
    "publishes its graph elsewhere names that file here, absolute or from ~/: JARVIS reads it "
    "and records what it learns, install answers too, in its own graph under the site "
    'directory, and site clean keeps the named file. The value "relay" keeps the graph in '
    "the site directory even where the site publishes one, so collecting it is offered"
)
"""The description of an adapter's ``jarvis_graph`` setting (:func:`published_graph`)."""
OWN_GRAPH = "relay"  # jarvis_graph: relay's own graph over the site's; no dotfile edits
PIPELINES_DIR = "pipelines"
"""Where the Spack env of each set of packages is kept, under :data:`BOOTSTRAP_DIR`."""
SITE_DIR = "site"
"""JARVIS's site record under :data:`BOOTSTRAP_DIR`: the resource graph and the decisions."""
GRAPH_FILE = "resource_graph.yaml"
"""The site's JARVIS resource graph, in :data:`SITE_DIR`."""
DECISIONS_FILE = "decisions.yaml"
"""The site's JARVIS install decisions, in :data:`SITE_DIR`, beside the graph."""
GRAPH_ENV = "CLIO_RELAY_JARVIS_GRAPH"
"""The site's ``jarvis_graph`` setting, exported as ``JARVIS_RESOURCE_GRAPH`` when set."""
GRAPH_OWN_ENV = "CLIO_RELAY_JARVIS_GRAPH_OWN"
"""The graph under the CLIO site home, exported only when the site publishes none."""
DECISIONS_ENV = "CLIO_RELAY_JARVIS_DECISIONS"
"""The file the site script exports as ``JARVIS_SPACK_DECISIONS``."""
SPACK_ENV_ENV = "CLIO_RELAY_JARVIS_SPACK_ENV"
"""The directory the site script exports as ``JARVIS_SPACK_ENV_DIR``."""
INSTALL_ENV_ENV = "CLIO_RELAY_JARVIS_INSTALL_ENV"
"""The directory the site script exports as ``JARVIS_INSTALL_ENV_DIR``: the pip venvs and
conda envs, shared by the install job and the runs as the Spack env is."""
SPACK_DIR = "spack"
"""The site's JARVIS Spack, relative to the CLIO site home (``jarvis spack prepare --root``)."""
SPACK_CONFIG_DIR = "spack-config"
"""An older CLIO Spack configuration directory, which ``site clean`` still removes."""
SPACK_ROOT_ENV = "CLIO_RELAY_SPACK_ROOT"
"""The Spack the site script exports as ``JARVIS_SPACK_ROOT`` when it is there."""

EXIT_DECISION = 3
"""JARVIS needs to install software, or a decision, before the job can run."""
EXIT_BUILD_REFUSED = 4
"""JARVIS refused to build outside an allocation (``refused.kind: build_outside_allocation``):
the site's build placement is a job, or the login host had no room for JARVIS's limits.
Relay never retries it."""
EXIT_USAGE = 64
"""A bad mode, package name or execution id."""
EXIT_DIGEST = 65
"""The archive's SHA-256 is not the reviewed one."""
EXIT_MISSING = 66
"""The archive, the pipeline or the archive's repository directory is missing."""
EXIT_NO_JARVIS = 69
"""The site has no JARVIS where the site's setting says."""

EXIT_REFUSED = 5
"""JARVIS refused with a ``jarvis.refusal.v1`` document of typed issues (``ppl check``,
``execution move``)."""
RECHECK = "clio_relay_recheck"
"""The key in :func:`install_command`'s answers that makes it a ``recheck``: a job in
which JARVIS checks the software with the person's answers, and builds nothing."""
KEEP_TIME = "clio_relay_keep_time"
"""The key in :func:`install_pipeline`'s answers that keeps the spec's ``attributes.duration``
as the install job's walltime (used for ``relay_install``, not a ``run``'s install)."""
RELAY_ANSWERS = (RECHECK, KEEP_TIME)
"""Relay's own keys in the answers; JARVIS's answers file gets none of them."""

REFUSAL_SCHEMA = "jarvis.refusal.v1"
CHECK_SCHEMA = "jarvis.pipeline-check.v1"
CHECK_FILE = "relay.check.json"
"""``jarvis ppl check +json`` of the job's pipeline, which the site script keeps."""
SERVICE_NODE_FILE = "relay.service-node"
"""The allocation index of the service's first host, from :data:`CHECK_FILE`."""

ExecutionVerb = Literal[
    "get", "progress", "artifacts", "service-runtimes", "cancel", "stop", "move"
]
EXECUTION_VERBS: tuple[ExecutionVerb, ...] = (
    "get",
    "progress",
    "artifacts",
    "service-runtimes",
    "cancel",
    "stop",
    "move",
)

NEEDS_INSTALL = "jarvis ppl install"

_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_TOKEN = re.compile(r"[^\s#]+")
_NAME = re.compile(r"[a-z][a-z0-9_]*")
_RESERVED_PARAMETERS = frozenset({"pkg_type", "pkg_name"})
_SLURM_PREFIX = "slurm."

# The ``scheduler:`` keys relay sets itself. A ``slurm.<key>`` custom attribute
# may not replace them.
_OWN_KEYS = frozenset(
    {
        "name",
        "job_name",
        "nodes",
        "ntasks",
        "ntasks_per_node",
        "cpus_per_task",
        "mem",
        "time",
        "partition",
        "account",
        "reservation",
        "exclusive",
        "gpus_per_node",
        "output",
        "error",
        "hostfile",
        "suffix",
        "sbatch_args",
        "pre_cmds",
        "post_cmds",
    }
)


# Names and paths


def pipeline_id(operation_id: str) -> str:
    """Return the JARVIS pipeline id of an operation's package job: the operation id.

    So its directory in JARVIS's shared one is ``<outputs dir>/<operation id>``,
    what site clean removes with the outputs.
    """
    return operation_id


def install_execution_id(operation_id: str) -> str:
    """Return the execution id of the job that installs an operation's software.

    It lives in the operation's pipeline, ``pipeline_id(operation_id)``.
    """
    return f"{operation_id}-install"


def explicit_jarvis(value: str) -> str:
    """Check an adapter's ``jarvis`` setting; empty means relay's pinned JARVIS.

    A site that needs another JARVIS names it by path: absolute, or from the
    home directory with a leading ``~/``. A bare name would be looked up on the
    site's ``PATH``, which relay never does, so it is refused. ``jarvis``, the
    old default, means relay's pinned JARVIS.
    """
    value = value.strip()
    if value in ("", "jarvis"):
        return ""
    if not value.startswith(("/", "~/")):
        raise ValueError(
            f"jarvis must be a path (absolute or ~/...), not {value!r}: a jarvis found on "
            "the site's PATH is never run. Leave it empty to use the pinned jarvis-cd"
        )
    return value


def published_graph(value: str) -> str:
    """Check an adapter's ``jarvis_graph`` setting: a site path (absolute or ``~/``), or
    :data:`OWN_GRAPH` for relay's own graph whatever the site publishes; empty is the default.
    """
    value = value.strip()
    if value and value != OWN_GRAPH and not value.startswith(("/", "~/")):
        raise ValueError(
            f"jarvis_graph must be a path on the site (absolute or ~/...) or {OWN_GRAPH!r}, "
            f"not {value!r}. Leave it empty to use the graph the site publishes, if any"
        )
    return value


def site_graph(home: str, published: str = "") -> str:
    """Return the site's ``jarvis_graph`` setting, else the graph kept under the CLIO site home.

    ``published`` is the site's ``jarvis_graph`` setting (:func:`published_graph`).
    Without it, a graph the site publishes as ``$JARVIS_RESOURCE_GRAPH`` is found
    on the site (:data:`GRAPH_LOOKUP`), and this path (or :data:`OWN_GRAPH`) is the fallback.
    """
    own = posixpath.join(home, BOOTSTRAP_DIR, SITE_DIR, GRAPH_FILE)
    return own if published in ("", OWN_GRAPH) else published


def graph_lines(home: str, published: str, expression: Callable[[str], str]) -> str:
    """Shell lines setting ``G`` to the site's graph, ``GS`` to its source (:data:`GRAPH_LOOKUP`).

    ``expression`` turns a site path into a shell expression.
    """
    setting = expression(site_graph(home, published)) if published else "''"
    return f"G={setting}; GO={expression(site_graph(home))}\n" + GRAPH_LOOKUP


def site_decisions(home: str) -> str:
    """Return the site's JARVIS install decisions file, beside :func:`site_graph`."""
    return posixpath.join(home, BOOTSTRAP_DIR, SITE_DIR, DECISIONS_FILE)


def site_root(home: str) -> str:
    """Return the site's JARVIS state: the pipelines' config and the default shared directory.

    Before each install had its own directory (:mod:`clio_relay.jarvis_installs`),
    it was the one JARVIS root too, and a job submitted then still names it.
    """
    return posixpath.join(home, SITE_ROOT_DIR)


GRAPH_SCHEMA = "jarvis.resource-graph.net-report.v1"
"""What ``jarvis rg net show +json`` prints: the site graph's networks and the chosen ones."""


def graph_pipeline(scheduler: str, *, nodes: int = 2, time: str = "00:05:00") -> dict[str, Any]:
    """Return the pipeline of relay's network collection on compute nodes.

    It is relay's own package (:mod:`clio_relay.jarvis_graph`, ``net_only``),
    submitted as a job of ``nodes`` nodes on the site's scheduler, which JARVIS
    detects, so the networks are the compute nodes' and never a login host's.
    On a site with no scheduler, PSI/J's local executor runs it on the host.
    """
    document: dict[str, Any] = {
        "name": "site_net",
        "pkgs": [{"pkg_type": GRAPH_PKG_TYPE}],
    }
    if scheduler in ("", "none"):
        document["scheduler"] = {"name": "local"}
    else:
        document["scheduler"] = {"nodes": nodes, "time": time}
    return document


def graph_report(text: str) -> dict[str, Any] | None:
    """Return JARVIS's net report from ``rg net show +json`` output, or ``None``."""
    start = text.find("{")
    if start < 0:
        return None
    try:
        found, _end = json.JSONDecoder().raw_decode(text[start:])
    except ValueError:
        return None
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


def site_environment(
    spec: JobSpec, home: str | None, graph: str = "", jarvis: str = ""
) -> dict[str, str]:
    """Return the site script's settings for ``spec`` and the CLIO site home ``home``.

    Relay's pinned JARVIS there (the install at relay's pin, :mod:`clio_relay.jarvis_installs`)
    is the one the script runs, unless the site's ``jarvis`` setting names another,
    in that install's root, whose pin file must say :func:`~clio_relay.jarvis_site.site_pin`.
    A relative ``home`` is from the home directory, as ssh's ``remote_dir`` is.

    The site's facts are kept beside the root: the resource graph (:func:`site_graph`, exported as
    ``JARVIS_RESOURCE_GRAPH``) and the install decisions JARVIS records and
    replays (:func:`site_decisions`, exported as ``JARVIS_SPACK_DECISIONS``).
    Relay keeps no record of its own of either. The pipeline's Spack
    environment, and its pip venvs and conda envs (``install-envs``, exported
    as ``JARVIS_INSTALL_ENV_DIR``), are kept at
    ``<home>/jarvis-cd/pipelines/<steps digest>/``,
    keyed by the set of package digests (:func:`steps_digest`), so a repeat run does
    not concretize again.

    The site's JARVIS Spack, ``<home>/spack``, is offered too: the root
    ``jarvis spack prepare`` chains to the site's own Spack, with its
    configuration in the root's site scope. The site script exports it as
    ``JARVIS_SPACK_ROOT`` only when the checkout has ``bin/spack``, so a site
    without one keeps JARVIS's own lookup, and JARVIS asks ``spack_missing``
    when it finds none.

    ``graph`` is the site's ``jarvis_graph`` setting (:data:`GRAPH_ENV`). Without
    it the site script uses the graph the site publishes as
    ``$JARVIS_RESOURCE_GRAPH``, and only without one the home's own
    (:data:`GRAPH_OWN_ENV`, :data:`GRAPH_LOOKUP`).

    A spec that asks cores per rank passes them as :data:`CORES_ENV`: the site
    script sizes the scheduler's ``cpus_per_task`` from them and that graph.
    """
    if not home:
        return {}
    kept = posixpath.join(home, BOOTSTRAP_DIR, PIPELINES_DIR, steps_digest(spec))
    cores = spec.resources.cpu_cores_per_process
    return {
        **({CORES_ENV: str(cores)} if cores is not None else {}),
        HOME_ENV: home,
        PIN_ENV: site_pin(jarvis),
        GRAPH_ENV: site_graph(home, graph) if graph else "",
        GRAPH_OWN_ENV: site_graph(home),
        DECISIONS_ENV: site_decisions(home),
        SPACK_ENV_ENV: posixpath.join(kept, "spack-env"),
        INSTALL_ENV_ENV: posixpath.join(kept, "install-envs"),
        SPACK_ROOT_ENV: posixpath.join(home, SPACK_DIR),
    }


def execution_dir(
    root: str, execution_id: str, *, pipeline: str | None = None, shared: str | None = None
) -> str:
    """Return the execution directory JARVIS seals for an execution in the site's ``root``.

    ``shared`` is the pipeline's directory the site script names
    (:func:`shared_dir`); without it, ``pipeline``'s in the root's ``shared``,
    where ``pipeline`` defaults to the operation's, ``pipeline_id(execution_id)``.
    """
    return posixpath.join(
        shared or posixpath.join(root, "shared", pipeline or pipeline_id(execution_id)),
        "executions",
        execution_id,
    )


def shared_dir(text: str) -> str | None:
    """Return the shared directory a site script's output names, if it names one."""
    found = parse_document(text, SHARED_SCHEMA)
    path = found.get("path") if found else None
    if not isinstance(path, str) or not path.startswith("/"):
        return None
    return path.rstrip("/") or "/"


def record_path(root: str, execution_id: str, *, pipeline: str | None = None) -> str:
    """Return the path of the execution's ``jarvis.execution.record.v1`` file."""
    return posixpath.join(execution_dir(root, execution_id, pipeline=pipeline), RECORD_FILE)


def steps_of(spec: JobSpec) -> list[PackageRef]:
    """Return the pipeline's packages, refusing a job that has none."""
    steps = spec.steps()
    if not steps:
        raise ValueError("not a package job")
    return steps


def steps_digest(spec: JobSpec) -> str:
    """Return the sha256 of the sorted package digests: the pipeline's software."""
    digests = sorted({step.pinned()[1] for step in steps_of(spec)})
    return hashlib.sha256(",".join(digests).encode()).hexdigest()


def package_names(steps: list[PackageRef]) -> dict[str, str]:
    """Map each step's ``pkg_name`` (:func:`step_names`) to its package's name."""
    return dict(zip(step_names(steps), (step.name for step in steps), strict=True))


def step_names(steps: list[PackageRef]) -> list[str]:
    """Return each step's ``pkg_name`` in the pipeline (:func:`~clio_relay.jobs.spec.step_ids`)."""
    return step_ids(steps)


def pipeline_couplings(spec: JobSpec) -> list[dict[str, str]]:
    """Return the job's couplings as JARVIS's ``couplings:``, each end a step's ``pkg_name``."""
    steps = spec.steps()
    found: list[dict[str, str]] = []
    for edge in spec.couplings:
        item = {
            "from": step_id(steps, edge.producer),
            "to": step_id(steps, edge.consumer),
            "kind": edge.kind,
        }
        if edge.label:
            item["label"] = edge.label
        if item not in found:
            found.append(item)
    return found


# The pipeline


def slurm_time(duration: timedelta) -> str:
    """Render a walltime as Slurm's ``[D-]HH:MM:SS``, rounding seconds up."""
    seconds = max(1, math.ceil(duration.total_seconds()))
    days, rest = divmod(seconds, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, seconds = divmod(rest, 60)
    clock = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    return f"{days}-{clock}" if days else clock


def _token(key: str, value: object) -> object:
    if isinstance(value, str) and not _TOKEN.fullmatch(value):
        raise Refusal(
            RefusalReason.INVALID_SPEC,
            f"JARVIS's scheduler block takes {key} as one word without spaces or '#', "
            f"not {value!r}",
            field=key,
        )
    return value


def scheduler_block(
    spec: JobSpec,
    *,
    scheduler: str,
    job_name: str,
    stdout: str | None = None,
    stderr: str | None = None,
    job_dir: str | None = None,
) -> dict[str, object]:
    """Return the pipeline's ``scheduler:`` block for ``spec`` on ``scheduler``.

    ``scheduler`` is JARVIS's name for the site's batch scheduler (``slurm``,
    ``pbs``, ``lsf``, ``flux`` or ``cobalt``), or ``local`` on a site with none,
    where PSI/J's local executor runs the job on the host. The resources and walltime
    are those the spend ask priced: ``nodes()``, ``ranks_per_node()`` and ``duration``.
    ``cpu_cores_per_process`` (whole cores) becomes ``cpus_per_task`` as asked.
    Slurm counts that field in hardware threads, and the threads per core are a
    fact of the site's resource graph, so the site script, which every adapter
    runs, sizes it there (:data:`CORES_ENV`, :data:`SIZED_SCHEMA`); no adapter
    looks them up. It is sent whenever it is set, 1 included: without it JARVIS
    threads each rank with the allocation's CPUs per node over its ranks per node.
    ``exclusive_node_use`` becomes ``exclusive: true``.
    A ``slurm.<key>`` custom attribute adds ``--<key>``. With no duration, JARVIS
    writes no ``--time`` and the scheduler's default applies. With no ``stdout``
    or ``stderr``, JARVIS writes the logs in its execution directory and
    registers them as the ``stdout`` and ``stderr`` artifacts.

    For a package service (:func:`is_service`) ``job_dir`` is required: the
    block's ``pre_cmds`` start relay's connector, ``serve/connect.sh``, beside
    the batch shell (:func:`connector_command`).
    """
    resources = spec.resources
    attributes = spec.attributes
    block: dict[str, object] = {
        "name": scheduler,
        "job_name": job_name,
        "nodes": resources.nodes(),
        **DEFAULT_STOP_BUDGET.to_dict(),
    }
    ranks = resources.ranks_per_node()
    if ranks is not None:
        block["ntasks_per_node"] = ranks
    cores = resources.cpu_cores_per_process
    if cores is not None:
        block["cpus_per_task"] = cores
    if resources.memory is not None:
        block["mem"] = f"{math.ceil(resources.memory / 2**20)}M"
    if resources.gpu_cores_per_process is not None:
        block["gpus_per_node"] = resources.gpu_cores_per_process * (ranks or 1)
    if resources.exclusive_node_use:
        block["exclusive"] = True
    if attributes.duration is not None:
        block["time"] = slurm_time(attributes.duration)
    if attributes.queue_name:
        block["partition"] = attributes.queue_name
    account = attributes.account or attributes.project_name
    if account:
        block["account"] = account
    if attributes.reservation_id:
        block["reservation"] = attributes.reservation_id
    for name, value in sorted(attributes.custom_attributes.items()):
        if not name.startswith(_SLURM_PREFIX):
            continue
        key = name[len(_SLURM_PREFIX) :].replace("-", "_")
        if key in _OWN_KEYS or not _NAME.fullmatch(key):
            raise Refusal(
                RefusalReason.INVALID_SPEC,
                f"the custom attribute {name} cannot set the scheduler's {key}",
                field=name,
            )
        block[key] = value
    if stdout is not None:
        block["output"] = stdout
    if stderr is not None:
        block["error"] = stderr
    checked: dict[str, object] = {key: _token(key, value) for key, value in block.items()}
    if is_service(spec):
        if job_dir is None:
            raise ValueError("a package service's scheduler block needs the job directory")
        checked["pre_cmds"] = [connector_command(spec, job_dir=job_dir)]
    return checked


CONNECTOR = "serve/connect.sh"
"""Relay's connector for a package service, relative to the job directory."""


def is_service(spec: JobSpec) -> bool:
    """Return whether ``spec`` is a package job run as a relay service."""
    return any(step.service for step in spec.steps())


_SLICE_HOST = (
    'h=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | awk -v s="$s" '
    "'{ h[NR - 1] = $0 } END { if (s < 0) s += NR; if (s >= 0 && s < NR) print h[s] }'); "
    'if [ -z "$h" ]; then printf "%s\\n" "no host $s in the allocation $SLURM_JOB_NODELIST"; '
    "exit 1; fi; "
)


def connector_command(spec: JobSpec, *, job_dir: str) -> str:
    """Return the ``pre_cmds`` line that starts the connector on the service's first host.

    The connector reads ``serve/ports`` and ``serve/secrets.env``, runs frpc
    with restarts, writes ``serve/ready.json`` once the ports listen on its
    host, writes ``serve/idle`` after the idle release and ends with the job.
    Its settings are arguments, so they do not depend on the environment JARVIS
    gives the batch shell.

    JARVIS says which step serves and where: the site script keeps the first
    allocation index of the first service ``jarvis ppl check`` names in
    :data:`SERVICE_NODE_FILE`. Relay does not work it out from the steps. When
    that index is 0 (or JARVIS names none) the connector runs beside the batch
    shell. Otherwise it is a one-task step of the job, ``srun --overlap`` on
    that host, which Slurm ends with the job. Either way it runs on a compute
    node, inside the allocation JARVIS submitted.
    """
    env = spec.environment
    job = shlex.quote(job_dir)
    arguments = shlex.join(
        [
            env.get("CLIO_RELAY_OPERATION", ""),
            env.get("CLIO_RELAY_IDLE_S", "0"),
            env.get("CLIO_RELAY_FRPC", "") or "-",
        ]
    )
    log = shlex.quote(posixpath.join(job_dir, "serve", "connect.log"))
    node = shlex.quote(posixpath.join(job_dir, SERVICE_NODE_FILE))
    inner = f"cd {job} && exec sh {CONNECTOR} {arguments}"
    step = f'exec srun --overlap --nodes=1 --ntasks=1 --nodelist="$h" sh -c {shlex.quote(inner)}'
    return (
        f's=$(cat {node} 2>/dev/null) || s=; case $s in ""|*[!0-9-]*) s=0 ;; esac; '
        f'if [ "$s" = 0 ]; then ({inner}) </dev/null >>{log} 2>&1 & '
        f"else ({_SLICE_HOST}{step}) </dev/null >>{log} 2>&1 & fi"
    )


def _parameter(key: str, value: ParamValue) -> ParamValue:
    if key in _RESERVED_PARAMETERS:
        raise Refusal(
            RefusalReason.INVALID_SPEC,
            f"{key} names the package in a JARVIS pipeline, so it is not a parameter",
            field=key,
        )
    return value


def input_paths(spec: JobSpec, job_dir: str) -> dict[str, str]:
    """Return each run input's absolute path on the site, by the input's name."""
    return {item.name: posixpath.join(job_dir, item.name) for item in spec.inputs}


_PLACEHOLDER = re.compile(r"[$%]|\{[^}]*\}|<[^>]*>")


def _resolved(key: str, value: ParamValue, paths: Mapping[str, str], package: str) -> ParamValue:
    """Return ``value`` with a run input's name turned into its absolute path.

    ``./name`` resolves as ``name`` does, and so does each string in a list or
    map. A value that wraps an input's name in a placeholder such as
    ``{job_dir}/name`` or ``$JOB/name`` is refused: relay puts the path in
    itself, and nothing on the site expands the placeholder.
    """
    if isinstance(value, list):
        return [_resolved(key, item, paths, package) for item in value]
    if isinstance(value, dict):
        return {name: _resolved(key, item, paths, package) for name, item in value.items()}
    if not isinstance(value, str) or not paths:
        return value
    if value in paths:
        return paths[value]
    normal = posixpath.normpath(value) if not value.startswith("/") else value
    if normal in paths:
        return paths[normal]
    name = posixpath.basename(value)
    if name in paths and _PLACEHOLDER.search(value):
        raise Refusal(
            RefusalReason.INVALID_SPEC,
            f"{key} is {value!r}, a placeholder path nothing on the site expands; "
            f"set {key} to the input's name {name!r} and its absolute path is put in",
            package=package,
        )
    return value


def pipeline_document(
    spec: JobSpec,
    *,
    pipeline: str,
    scheduler: Mapping[str, object] | None = None,
    job_dir: str | None = None,
) -> dict[str, object]:
    """Return the JARVIS pipeline for ``spec``'s packages, with typed parameters.

    Each package is one ``pkgs:`` entry, in order (:func:`step_names`), and all
    share the one ``scheduler:`` block. The order is the order JARVIS starts
    them in; which way data moves between them is the pipeline's ``couplings:``
    (:func:`pipeline_couplings`). ``host_slice``, ``start_mode`` and the
    package's other parameters pass through as they are. The pipeline names no
    ``env``, so JARVIS captures the environment it is loaded in, which is where
    the site script exports the job's environment.

    With ``job_dir``, a parameter whose value is a run input's name becomes that
    input's absolute path in the job directory, so the person or agent never
    spells out where relay puts the job. JARVIS runs the package in its own
    execution directory, where a relative name would not resolve.
    """
    steps = steps_of(spec)
    if not _ID.fullmatch(pipeline):
        raise Refusal(RefusalReason.INVALID_SPEC, f"{pipeline!r} is not a JARVIS pipeline id")
    if spec.directory is not None or spec.stdin_path is not None:
        raise Refusal(
            RefusalReason.INVALID_SPEC,
            "JARVIS runs a package in its own execution directory with no standard input; "
            "leave directory and stdin_path out and set the package's own parameters",
            package=steps[0].name,
        )
    paths = input_paths(spec, job_dir) if job_dir is not None else {}
    entries: list[dict[str, object]] = []
    for step, name in zip(steps, step_names(steps), strict=True):
        entry: dict[str, object] = {"pkg_type": step.name, "pkg_name": name}
        entry.update(
            {
                key: _resolved(key, _parameter(key, value), paths, step.name)
                for key, value in sorted(step.parameters.items())
            }
        )
        entries.append(entry)
    document: dict[str, object] = {"name": pipeline}
    if scheduler is not None:
        document["scheduler"] = dict(scheduler)
    document["pkgs"] = entries
    couplings = pipeline_couplings(spec)
    if couplings:
        document["couplings"] = couplings
    return document


def render_pipeline(document: Mapping[str, object]) -> str:
    """Render a pipeline document as the YAML file JARVIS loads."""
    return yaml.safe_dump(dict(document), sort_keys=False, default_flow_style=False)


# The site script (clio_relay.jarvis_site_script)

SiteMode = Literal["submit", "plan", "install", "install_plan", "check", "recheck", "recheck_plan"]


def steps_argument(spec: JobSpec) -> str:
    """Return the site script's ``<repo>.<package>@<digest>,...`` for the pipeline."""
    return ",".join(f"{step.name}@{step.pinned()[1]}" for step in steps_of(spec))


def site_arguments(
    spec: JobSpec,
    *,
    mode: SiteMode,
    jarvis: str,
    execution: str = "",
    answers: Mapping[str, Any] | None = None,
    pipeline: str | None = None,
) -> list[str]:
    """Return the site script's arguments after ``$0``.

    ``answers`` is for ``install``, ``install_plan``, ``recheck`` and ``recheck_plan`` only.
    ``pipeline`` is the YAML text, for an adapter that cannot place ``relay.pipeline.yaml``
    in the job directory itself.
    """
    arguments = [mode, jarvis, execution, steps_argument(spec)]
    if mode in ("install", "install_plan", "recheck", "recheck_plan"):
        arguments.append(json.dumps(dict(answers or {}), sort_keys=True, separators=(",", ":")))
    return arguments if pipeline is None else [*arguments, pipeline]


def _site_command(
    spec: JobSpec, arguments: list[str], *, script: str, home: str | None, graph: str = ""
) -> str:
    settings = {**spec.environment, **site_environment(spec, home, graph, arguments[1])}
    environment = [f"{key}={value}" for key, value in settings.items()]
    prefix = ["env", *environment] if environment else []
    return shlex.join([*prefix, "bash", script, *arguments])


def submit_command(
    spec: JobSpec,
    *,
    operation_id: str,
    jarvis: str,
    script: str = SCRIPT_FILE,
    home: str | None = None,
    mode: SiteMode = "submit",
    graph: str = "",
) -> str:
    """Return the shell command that submits ``spec`` from its job directory.

    The job's environment is exported first, so JARVIS captures it in the
    pipeline it seals. ``home`` is the CLIO site home, for
    :func:`site_environment`: the JARVIS relay installed there is used when
    ``jarvis`` points to nothing, and the person's install answers are kept there.
    ``graph`` is the site's published resource graph, when it names one.
    ``mode="check"`` checks the software instead, for an install ahead of a run.
    """
    arguments = site_arguments(spec, mode=mode, jarvis=jarvis, execution=operation_id)
    return _site_command(spec, arguments, script=script, home=home, graph=graph)


INSTALL_WALLTIME_HELP = (
    "The walltime, in seconds, of the one-node job JARVIS builds a package's software in. "
    "Unset (the default), JARVIS sizes it from the build time it measured at the site; a "
    "build it has not measured is not submitted until it is given a duration. Set it only "
    "to override JARVIS, within the site's partition limit"
)

INSTALL_PIPELINE_FILE = "relay.install-pipeline.yaml"
"""The pipeline the install job builds with, beside the run's :data:`PIPELINE_FILE`."""

INSTALL_CHECK_WALLTIME_S = 3600
"""The longest walltime of a ``recheck`` job when the site sets an install walltime."""


def is_recheck(answers: Mapping[str, Any]) -> bool:
    """Say whether :func:`install_command`'s ``answers`` make it a ``recheck``."""
    return bool(answers.get(RECHECK))


def install_walltime(walltime_s: int | None) -> str | None:
    """Return the install job's Slurm walltime when the site sets one, else None (JARVIS's)."""
    return slurm_time(timedelta(seconds=walltime_s)) if walltime_s else None


def install_pipeline(
    document: Mapping[str, object], walltime_s: int | None, answers: Mapping[str, Any]
) -> str:
    """Render the pipeline the install job builds with, from the run's ``document``.

    JARVIS sizes its own build job (``ppl install +submit``: one node, one task,
    the whole node, and its walltime from its estimate of the build). Relay
    drops its own ``pre_cmds`` (the install job serves nothing, so a package
    service's connector does not start in it), the run's ``output``/``error``
    (so JARVIS keeps the install job's stdout/stderr in the install execution
    directory), and the run's ``time``. When ``answers`` carries :data:`KEEP_TIME`
    (a direct ``install`` call whose ``attributes.duration`` is the install job's),
    that walltime becomes ``scheduler.install.time``. Otherwise it sets
    ``scheduler.install.time`` only when the site sets ``walltime_s`` and the
    pipeline sets none; a check job (``answers`` make it a ``recheck``) builds
    nothing, so then it gets the shorter of ``walltime_s`` and
    :data:`INSTALL_CHECK_WALLTIME_S`. A job JARVIS would size to the partition's
    longest time for want of a measurement is never submitted
    (:mod:`clio_relay.install_size`).
    """
    found = document.get("scheduler")
    if not isinstance(found, Mapping):
        return render_pipeline(document)
    found_map = cast(Mapping[str, object], found)
    scheduler = {
        key: value
        for key, value in found_map.items()
        if key not in ("pre_cmds", "time", "output", "error")
    }
    install = scheduler.get("install")
    own = dict(cast(Mapping[str, object], install)) if isinstance(install, Mapping) else {}
    asked_time = found_map.get("time")
    if answers.get(KEEP_TIME) and isinstance(asked_time, str) and asked_time:
        own.setdefault("time", asked_time)
    elif walltime_s:
        seconds = min(walltime_s, INSTALL_CHECK_WALLTIME_S) if is_recheck(answers) else walltime_s
        own.setdefault("time", slurm_time(timedelta(seconds=seconds)))
    if own:
        scheduler["install"] = own
    else:
        scheduler.pop("install", None)
    return render_pipeline({**document, "scheduler": scheduler})


def install_command(
    spec: JobSpec,
    *,
    operation_id: str,
    jarvis: str,
    answers: Mapping[str, Any],
    pipeline: str | None = None,
    script: str = SCRIPT_FILE,
    home: str | None = None,
    graph: str = "",
    plan: bool = False,
) -> str:
    """Return the shell command that plans or submits the install job for ``spec``'s software.

    It runs in the job directory after a submit exited 3, with the person's ``answers``
    (:func:`answers_document`). The install job is ``install_execution_id(operation_id)``
    in the operation's pipeline; ``home`` and ``graph`` are as in :func:`submit_command`.
    ``pipeline`` is the YAML of :func:`install_pipeline`, which the site script keeps as
    :data:`INSTALL_PIPELINE_FILE`; without it the install builds with the run's.

    With ``plan=True`` it runs ``install_plan`` (``ppl install +submit +plan``) and
    submits nothing. Otherwise, answers with :data:`RECHECK` set make it a ``recheck``
    instead: a job in which JARVIS checks the software with the answers
    (``+check +submit``) and builds nothing.
    """
    if plan:
        mode: SiteMode = "recheck_plan" if is_recheck(answers) else "install_plan"
    else:
        mode = "recheck" if is_recheck(answers) else "install"
    arguments = site_arguments(
        spec,
        mode=mode,
        jarvis=jarvis,
        execution=install_execution_id(operation_id),
        answers={key: value for key, value in answers.items() if key not in RELAY_ANSWERS},
        pipeline=pipeline,
    )
    return _site_command(spec, arguments, script=script, home=home, graph=graph)


# JARVIS's execution commands


def execution_argv(
    verb: ExecutionVerb,
    execution_id: str,
    *,
    root: str,
    jarvis: str,
    pipeline: str | None = None,
    extra: Sequence[str] = (),
) -> list[str]:
    """Return the argv of ``jarvis execution <verb>`` for an execution, ``+json``.

    ``pipeline`` defaults to the operation's, ``pipeline_id(execution_id)``; the
    install job (:func:`install_execution_id`) names the operation's pipeline.
    ``cancel`` and ``stop`` print the execution record as ``get`` does. ``extra``
    are the verb's own options, such as ``move``'s ``--queue``.
    """
    if verb not in EXECUTION_VERBS:
        raise ValueError(f"unknown execution verb {verb!r}")
    return [*execution_env(root), jarvis, *_execution_tail(verb, execution_id, pipeline, extra)]


def execution_env(root: str) -> list[str]:
    """The ``env NAME=VALUE ...`` prefix every ``jarvis execution`` call runs under."""
    return ["env", f"JARVIS_ROOT={root}", f"{NO_BUILTIN_ENV}=1"]


def _execution_tail(
    verb: ExecutionVerb, execution_id: str, pipeline: str | None, extra: Sequence[str]
) -> list[str]:
    return [
        "execution",
        verb,
        execution_id,
        *extra,
        "--pipeline-id",
        pipeline or pipeline_id(execution_id),
        "+json",
    ]


def execution_shell(
    verb: ExecutionVerb,
    execution_id: str,
    *,
    pipeline: str | None = None,
    extra: Sequence[str] = (),
) -> str:
    """Return ``jarvis execution <verb>`` as shell, with the job's JARVIS and root.

    The command runs in the job directory, after ``jarvis=$(cat relay.jarvis)`` and
    the job's ``root`` (:func:`clio_relay.jarvis_installs.job_root_line`), so it
    runs the install that submitted the job, whatever setup made current since.
    The env prefix is built apart from JARVIS's own argv, so neither moves the other.
    """
    if verb not in EXECUTION_VERBS:
        raise ValueError(f"unknown execution verb {verb!r}")
    tail = " ".join(
        shlex.quote(part) for part in _execution_tail(verb, execution_id, pipeline, extra)
    )
    return f'env JARVIS_ROOT="$root" {NO_BUILTIN_ENV}=1 "$jarvis" {tail}'


def handle_pipeline(data: Mapping[str, Any]) -> tuple[str, str]:
    """Return ``(execution_id, pipeline_id)`` from a JARVIS job handle's data."""
    execution_id = str(data["execution_id"])
    return execution_id, str(data.get("pipeline_id") or pipeline_id(execution_id))


# Reading JARVIS's documents


def parse_document(text: str, schema: str) -> dict[str, Any] | None:
    """Return the last line of ``text`` that is a JSON document of ``schema``."""
    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            found: object = json.loads(line)
        except ValueError:
            continue
        if isinstance(found, dict):
            document = cast(dict[str, Any], found)
            if document.get("schema_version") == schema:
                return document
    return None


def parse_handle(text: str) -> dict[str, Any] | None:
    """Return the ``jarvis.execution.handle.v1`` that ``ppl submit +json`` printed."""
    return parse_document(text, HANDLE_SCHEMA)


def handle_data(
    found: Mapping[str, Any], *, job_dir: str, root: str, shared: str | None = None
) -> tuple[str | None, dict[str, Any]]:
    """Return the native id and the job handle's data for a job ``ppl submit`` accepted.

    The data has ``mode: jarvis``, ``scheduler``, ``job_dir``, ``execution_id``,
    ``pipeline_id`` and ``execution_dir``, under ``shared`` when the site script
    named it (:func:`shared_dir`), else in the site's ``root``; the adapter adds its own keys.
    """
    execution_id = str(found["execution_id"])
    pipeline = str(found["pipeline_id"])
    native = found.get("scheduler_native_id")
    data: dict[str, Any] = {
        "mode": "jarvis",
        "scheduler": str(found.get("scheduler_provider") or "slurm"),
        "job_dir": job_dir,
        "execution_id": execution_id,
        "pipeline_id": pipeline,
        "execution_dir": execution_dir(root, execution_id, pipeline=pipeline, shared=shared),
        "stop_budget": DEFAULT_STOP_BUDGET.to_dict(),
    }
    return (str(native) if native else None), data


_STATES = {
    "preparing": JobState.QUEUED,
    "scripted": JobState.QUEUED,
    "submitting": JobState.QUEUED,
    "submitted": JobState.QUEUED,
    "running": JobState.RUNNING,
    "completed": JobState.COMPLETED,
    "failed": JobState.FAILED,
    "canceled": JobState.CANCELLED,
}


def control_of(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return a record's ``cancel_request``, ``stop_request``, ``termination`` and
    ``stopped`` (``jarvis.execution.stopped.v1``: how far a stopped job got), if any."""
    metadata = _dict(record.get("metadata"))
    control = {
        key: metadata[key]
        for key in ("cancel_request", "stop_request", "termination", "stopped")
        if isinstance(metadata.get(key), dict)
    }
    return control or None


def _control_message(control: Mapping[str, Any] | None, state: JobState) -> str | None:
    if not control:
        return None
    cancel = _dict(control.get("cancel_request"))
    stop = _dict(control.get("stop_request"))
    if cancel.get("status") == "failed":
        return f"jarvis execution cancel failed: {cancel.get('error') or 'no reason given'}"
    if stop.get("status") == "failed":
        return f"jarvis execution stop failed: {stop.get('error') or 'no reason given'}"
    if stop.get("status") == "fallback_cancel":
        return f"jarvis execution stop cancelled the job: {stop.get('reason') or 'no reason given'}"
    if state.final:
        return None
    if cancel:
        return "cancelling: jarvis execution cancel asked the scheduler to end the job"
    if stop:
        return stop_phase_line(control)
    return None


def record_status(
    record: Mapping[str, Any], *, last: JobState | None = None, job_id: str | None = None
) -> JobStatus:
    """Map a ``jarvis.execution.record.v1`` onto relay's job states.

    ``unknown`` (JARVIS cannot see the scheduler's job right now) keeps ``last``,
    the state relay knew before. ``control`` carries the record's cancel and
    stop requests and how the job was terminated; an install job's progress
    comes from ``metadata.install``. ``queue`` is JARVIS's
    ``metadata.queue`` while the job waits in the queue, and ``issues`` are the
    record's typed ``metadata.issues``, and ``site_facts`` its ``metadata.site_facts``,
    both untouched. ``started_at`` is :func:`scheduler_start` for ``job_id``.
    ``scheduler_end`` is JARVIS's ``metadata.scheduler_end``
    (``jarvis.scheduler.end.v1``): how the scheduler itself says a final job ended.
    Relay reads the scheduler only through JARVIS.

    ``native_state`` is the scheduler's own word (:func:`scheduler_word`), None when
    it said nothing; ``jarvis_state`` is JARVIS's execution state.
    """
    native = str(record.get("state") or "unknown")
    code = record.get("return_code")
    exit_code = code if isinstance(code, int) and not isinstance(code, bool) else None
    error = record.get("error")
    control = control_of(record)
    progress = install_progress(record)
    metadata = _dict(record.get("metadata"))
    issues = [item for item in map(_dict, cast(list[Any], metadata.get("issues") or [])) if item]
    if native == "unknown" or native not in _STATES:
        return JobStatus(
            state=last if last is not None and not last.final else JobState.RUNNING,
            native_state=scheduler_word(metadata, final=False),
            jarvis_state=native,
            message="jarvis can't see the scheduler's job right now",
            control=control,
            progress=progress,
            issues=issues,
            site_facts=_dict(metadata.get("site_facts")) or None,
            outcomes=_dict(metadata.get("outcomes")) or None,
            started_at=scheduler_start(record, job_id),
        )
    state = _STATES[native]
    raw_queue = _dict(metadata.get("queue"))
    waiting = state == JobState.QUEUED and raw_queue.get("state", "pending") == "pending"
    queue = _stable_queue(raw_queue) if waiting and raw_queue else {}
    message = _control_message(control, state) or (
        error if isinstance(error, str) and error else None
    )
    if state.final and issues:
        said = "; ".join(
            dict.fromkeys(
                text
                for text in (str(item.get("message") or "").strip() for item in issues)
                if text and text != message
            )
        )
        if said and message:
            message = f"{message}{'' if message.endswith(('.', '!', '?')) else '.'} {said}"
        elif said:
            message = said
    elif waiting and queue and message is None:
        message = queue_message(queue)
    exit_code = 0 if state == JobState.COMPLETED and exit_code is None else exit_code
    return JobStatus(
        state=state,
        exit_code=exit_code if state.final else None,
        native_state=scheduler_word(metadata, final=state.final),
        jarvis_state=native,
        message=message,
        control=control,
        progress=progress,
        queue=queue or None,
        issues=issues,
        site_facts=_dict(metadata.get("site_facts")) or None,
        outcomes=_dict(metadata.get("outcomes")) or None,
        phase_timings=_dict(metadata.get("phase_timings")) or None,
        started_at=scheduler_start(record, job_id),
        ended_at=scheduler_end_time(record) if state.final else None,
        scheduler_end=(_dict(metadata.get("scheduler_end")) or None) if state.final else None,
    )


def scheduler_word(metadata: Mapping[str, Any], *, final: bool) -> str | None:
    """What the scheduler itself calls the job, as JARVIS recorded it, or None.

    An ended job reads ``metadata.scheduler_end.native_state`` (Slurm's ``CD``);
    a live one reads what the queue last said (``metadata.scheduler_observation``
    ``provider_state`` with ``basis: queue``, PSI/J's ``QUEUED`` or ``ACTIVE``).
    Words JARVIS made itself (an exit code file's ``EXITED``) are not the scheduler's.
    """
    if final:
        said = _dict(metadata.get("scheduler_end")).get("native_state")
    else:
        observed = _dict(metadata.get("scheduler_observation"))
        said = observed.get("provider_state") if observed.get("basis") == "queue" else None
    return str(said) if said else None


def _stable_queue(queue: Mapping[str, Any]) -> dict[str, Any]:
    """Keep scheduler queue facts without per-poll countdowns or look timestamps.

    ``starts_in_s`` ticks down on every poll and ``observed_at`` stamps the look;
    persisting either makes an unchanged pending job look changed every few seconds.
    """
    stable = {
        key: value for key, value in queue.items() if key not in ("starts_in_s", "observed_at")
    }
    estimated = stable.get("estimated_start")
    if not (isinstance(estimated, str) and estimated):
        starts = _int(queue.get("starts_in_s"))
        if starts is not None and starts >= 0:
            stable["estimated_start"] = (
                datetime.now(UTC).replace(microsecond=0) + timedelta(seconds=starts)
            ).isoformat()
    return stable


def spoken_duration(seconds: int) -> str:
    """Say a span of seconds as hours and minutes, such as ``1 h 57 min``."""
    hours, minutes = divmod(max(seconds, 0) // 60, 60)
    if hours:
        return f"{hours} h {minutes} min" if minutes else f"{hours} h"
    return f"{minutes} min" if minutes else "under a minute"


def queue_message(queue: Mapping[str, Any]) -> str:
    """Say where a pending job stands, from JARVIS's ``jarvis.scheduler.queue.v1``."""
    partition = queue.get("partition")
    where = f" in {partition}" if isinstance(partition, str) and partition else ""
    reason = queue.get("reason")
    why = f" ({reason})" if isinstance(reason, str) and reason else ""
    when = ""
    estimated = queue.get("estimated_start")
    if isinstance(estimated, str) and estimated:
        when = f"; the scheduler expects it to start at {estimated}"
    else:
        starts = _int(queue.get("starts_in_s"))
        if starts is not None:
            when = f"; the scheduler expects it to start in about {spoken_duration(starts)}"
    fits = [
        str(item.get("partition"))
        for item in (_dict(raw) for raw in cast(list[Any], queue.get("partitions") or []))
        if item.get("fits") and item.get("partition") and item.get("partition") != partition
    ]
    others = f". It would fit now in {', '.join(fits)}" if fits else ""
    return f"waiting in the queue{where}{why}{when}{others}"


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


def _int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return int(value)


def artifact_location(item: Mapping[str, Any], execution: str | None) -> str | None:
    """Return where an artifact is on the site: execution paths resolve under ``execution``."""
    location = _dict(item.get("location"))
    value = location.get("value")
    if not isinstance(value, str) or not value:
        return None
    kind = location.get("kind")
    if kind == "execution_path":
        return posixpath.join(execution, value) if execution else None
    if kind == "external_uri":
        return None
    return value


_POSIX_ROOT_DIRS = frozenset(
    {
        "mnt",
        "home",
        "tmp",
        "var",
        "opt",
        "usr",
        "etc",
        "srv",
        "data",
        "scratch",
        "work",
        "project",
        "projects",
        "users",
        "gpfs",
        "lus",
        "p",
        "cfs",
        "grand",
        "eagle",
        "global",
        "pscratch",
    }
)


def resolve_view_path(
    view: Mapping[str, Any],
    execution: str | None,
    *,
    artifact_path: str | None = None,
) -> dict[str, Any]:
    """Resolve a view descriptor's ``path`` under ``execution`` when it lacks the execution dir."""
    resolved = dict(view)
    raw = resolved.get("path")
    if not isinstance(raw, str) or not raw or not execution or not execution.startswith("/"):
        return resolved
    base = execution.rstrip("/")
    if not raw.startswith("/"):
        resolved["path"] = posixpath.join(base, raw)
    elif not raw.startswith(base + "/") and raw != base:
        stripped = raw.lstrip("/")
        first = stripped.split("/", 1)[0].lower()
        matches_artifact = bool(
            artifact_path
            and artifact_path.startswith(base + "/")
            and (
                artifact_path == posixpath.join(base, stripped)
                or artifact_path.rstrip("/").endswith(posixpath.dirname(stripped).rstrip("/"))
            )
        )
        if matches_artifact or (first and first not in _POSIX_ROOT_DIRS):
            resolved["path"] = posixpath.join(base, stripped)
    return resolved


def artifact_output(item: Mapping[str, Any], execution: str | None) -> OutputRef | None:
    """Return one ``jarvis.artifact.v1`` as an output, with its view descriptor.

    ``revision`` and ``observed_at`` are the record's own: they rise when the
    package writes the artifact again, so a checkpoint written in place counts.
    """
    path = artifact_location(item, execution)
    if path is None:
        return None
    metadata: dict[str, Any] = {
        key: item[key] for key in ("state", "kind", "role", "format", "media_type") if item.get(key)
    }
    revision = _int(item.get("revision"))
    if revision is not None:
        metadata["revision"] = revision
    written = item.get("observed_at_epoch")
    if (
        not isinstance(written, bool)
        and isinstance(written, int | float)
        and math.isfinite(written)
    ):
        moment = datetime.fromtimestamp(written, UTC).isoformat(timespec="seconds")
        metadata["observed_at"] = moment
    view = _dict(_dict(_dict(item.get("metadata")).get("clio")).get("view"))
    if view:
        metadata[VIEW_METADATA] = resolve_view_path(view, execution, artifact_path=path)
    return OutputRef(
        name=str(item.get("logical_name") or item.get("artifact_id")),
        path=path,
        size=_int(item.get("size_bytes")),
        metadata=metadata,
    )


def artifact_outputs(snapshot: Mapping[str, Any], *, execution: str) -> list[OutputRef]:
    """Return the outputs of a ``jarvis.execution.artifacts.v1`` snapshot."""
    items = snapshot.get("artifacts")
    outputs: dict[str, OutputRef] = {}
    for raw in cast(list[object], items) if isinstance(items, list) else []:
        output = artifact_output(_dict(raw), execution)
        if output is not None and output.name not in outputs:
            outputs[output.name] = output
    return sorted(outputs.values(), key=lambda output: output.name)


SHARED_OUTPUT_MAX_DEPTH = 4
SHARED_OUTPUT_MAX_FILES = 256
_SHARED_OUTPUT_SKIP_TOP = frozenset({"temp"})
_SHARED_OUTPUT_SCAN_PY = (
    "import collections, json, os, stat, sys\n"
    "root = os.path.join(sys.argv[1], 'shared')\n"
    "max_depth, max_files = int(sys.argv[2]), int(sys.argv[3])\n"
    "out = []\n"
    "if os.path.isdir(root):\n"
    "    q = collections.deque([(root, '', 0)])\n"
    "    while q and len(out) < max_files:\n"
    "        dp, rel_dir, depth = q.popleft()\n"
    "        try:\n"
    "            names = sorted(os.listdir(dp))\n"
    "        except OSError:\n"
    "            continue\n"
    "        dirs = []\n"
    "        for name in names:\n"
    "            if name.startswith('.') or (depth == 0 and name == 'temp'):\n"
    "                continue\n"
    "            full = os.path.join(dp, name)\n"
    "            rel = name if not rel_dir else rel_dir + '/' + name\n"
    "            try:\n"
    "                st = os.stat(full)\n"
    "            except OSError:\n"
    "                continue\n"
    "            if stat.S_ISDIR(st.st_mode):\n"
    "                if depth + 1 < max_depth:\n"
    "                    dirs.append((full, rel, depth + 1))\n"
    "            elif stat.S_ISREG(st.st_mode) and not name.endswith('.lock'):\n"
    "                out.append([rel, st.st_size])\n"
    "                if len(out) >= max_files:\n"
    "                    break\n"
    "        q.extend(dirs)\n"
    "print(json.dumps(out))\n"
)


def shared_outputs_shell(execution: str) -> str:
    """POSIX shell snippet that lists regular files written under ``<execution>/shared``."""
    quoted_exec = shlex.quote(execution)
    quoted_shared = shlex.quote(posixpath.join(execution, "shared"))
    quoted_py = shlex.quote(_SHARED_OUTPUT_SCAN_PY)
    return (
        f"fresh {quoted_shared}; "
        'py=$(dirname "$jarvis")/python; '
        '[ -x "$py" ] || py=$(command -v python3 2>/dev/null '
        "|| command -v python 2>/dev/null || true); "
        f'if [ -n "$py" ] && [ -d {quoted_shared} ]; then '
        f'"$py" -c {quoted_py} {quoted_exec} {SHARED_OUTPUT_MAX_DEPTH} {SHARED_OUTPUT_MAX_FILES} '
        "2>/dev/null </dev/null; fi"
    )


def scan_local_shared_outputs(execution: Path) -> list[tuple[str, int | None]]:
    """Breadth-first scan of regular files under ``execution / 'shared'``."""
    root = execution / "shared"
    if not root.is_dir():
        return []
    found: list[tuple[str, int | None]] = []
    queue: deque[tuple[Path, str, int]] = deque([(root, "", 0)])
    while queue and len(found) < SHARED_OUTPUT_MAX_FILES:
        dirpath, rel_dir, depth = queue.popleft()
        try:
            names = sorted(os.listdir(dirpath))
        except OSError:
            continue
        subdirs: list[tuple[Path, str, int]] = []
        for name in names:
            if name.startswith(".") or (depth == 0 and name in _SHARED_OUTPUT_SKIP_TOP):
                continue
            full = dirpath / name
            rel = name if not rel_dir else f"{rel_dir}/{name}"
            try:
                st = os.stat(full)
            except OSError:
                continue
            if stat.S_ISDIR(st.st_mode):
                if depth + 1 < SHARED_OUTPUT_MAX_DEPTH:
                    subdirs.append((full, rel, depth + 1))
            elif stat.S_ISREG(st.st_mode) and not name.endswith(".lock"):
                found.append((rel, int(st.st_size)))
                if len(found) >= SHARED_OUTPUT_MAX_FILES:
                    break
        queue.extend(subdirs)
    return found


def parse_shared_outputs(text: str) -> list[tuple[str, int | None]]:
    """Parse the JSON ``[[relpath, size], ...]`` payload emitted by :func:`shared_outputs_shell`."""
    for line in reversed(text.splitlines()):
        stripped = line.strip()
        if not stripped.startswith("["):
            continue
        try:
            raw = json.loads(stripped)
        except ValueError:
            continue
        if not isinstance(raw, list):
            continue
        parsed: list[tuple[str, int | None]] = []
        for item in cast(list[object], raw):
            if not isinstance(item, list):
                continue
            entry = cast(list[object], item)
            if not entry or not isinstance(entry[0], str):
                continue
            size = _int(entry[1]) if len(entry) > 1 else None
            parsed.append((entry[0], size))
        return parsed
    return []


def _clean_shared_relpath(raw: str) -> str | None:
    rel = raw.replace("\\", "/").strip("/")
    if not rel:
        return None
    parts = rel.split("/")
    if parts[0] in _SHARED_OUTPUT_SKIP_TOP:
        return None
    if any(not part or part in (".", "..") or part.startswith(".") for part in parts):
        return None
    if parts[-1].endswith(".lock"):
        return None
    return "/".join(parts)


def merge_discovered_outputs(
    published: Sequence[OutputRef],
    shared_entries: Sequence[tuple[str, int | None]],
    *,
    execution: str,
) -> list[OutputRef]:
    """Merge explicit JARVIS artifacts with files written under ``<execution>/shared``.

    Explicit JARVIS artifacts always win (preserving their view descriptors and
    provenance metadata). Files written directly into per-step ``shared/`` dirs
    by packages that do not emit ``jarvis.artifact.v1`` lines are surfaced with
    their real paths and sizes so finished-run discovery finds them automatically.
    """
    existing = list(published)
    taken_paths = {output.path for output in existing}
    taken_names = {output.name for output in existing}
    pending: list[tuple[str, str, int | None]] = []
    seen_paths: set[str] = set()
    for raw_rel, size in shared_entries:
        if len(pending) >= SHARED_OUTPUT_MAX_FILES:
            break
        rel = _clean_shared_relpath(raw_rel)
        if rel is None:
            continue
        path = posixpath.join(execution, "shared", rel)
        if path in taken_paths or path in seen_paths:
            continue
        seen_paths.add(path)
        pending.append((rel, path, size))

    base_counts: dict[str, int] = {}
    for rel, _path, _size in pending:
        base = posixpath.basename(rel)
        base_counts[base] = base_counts.get(base, 0) + 1

    discovered: list[OutputRef] = []
    for rel, path, size in pending:
        base = posixpath.basename(rel)
        name = base if base_counts.get(base, 0) == 1 and base not in taken_names else rel
        taken_names.add(name)
        metadata: dict[str, Any] = {"source": "shared_dir"}
        if base == "clio-run-result.json":
            metadata["role"] = "run-result"
        elif base == "run.log":
            metadata["role"] = "log"
        discovered.append(OutputRef(name=name, path=path, size=size, metadata=metadata))
    return sorted([*existing, *discovered], key=lambda output: output.name)


# Refusals


def refusal_document(text: str) -> dict[str, Any]:
    """Return the last ``jarvis.refusal.v1``, failed ``jarvis.pipeline-check.v1`` or
    refusing plan (``jarvis.submit-plan.v1`` with ``exit_code`` 5) in ``text``.

    A document may be on one line or pretty-printed over several; each starts a line.
    """
    decoder = json.JSONDecoder()
    for start in reversed([match.start() for match in re.finditer(r"(?m)^\s*\{", text)]):
        try:
            found, _end = decoder.raw_decode(text[start:].lstrip())
        except ValueError:
            continue
        if not isinstance(found, dict):
            continue
        document = cast(dict[str, Any], found)
        if (
            document.get("schema_version") in (REFUSAL_SCHEMA, CHECK_SCHEMA)
            or document.get("refused") is True
            or document.get("ok") is False
            or (document.get("would_submit") is False and document.get("exit_code") == EXIT_REFUSED)
        ):
            return document
    return {}


def typed_issues(document: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Return a refusal's ``issues``, or a failed check's ``errors``, as JARVIS typed them."""
    raw = document.get("issues")
    if not isinstance(raw, list):
        raw = document.get("errors")
    listed = cast(list[Any], raw) if isinstance(raw, list) else []
    return [cast(dict[str, Any], item) for item in listed if isinstance(item, dict)]


def jarvis_refused(text: str, *, site: str, what: str = "the pipeline") -> Refusal:
    """The refusal for a JARVIS command that exited 5 with typed issues.

    JARVIS checks the pipeline's coupling and configuration rules
    (``ppl check``) and refuses a queue move it cannot make. Relay does not
    judge these itself: it passes JARVIS's ``issues`` (``jarvis.issue.v1``:
    ``kind``, ``field``, ``issue_id``, ``message``, ``details``) on, and its
    message is theirs, so the agent sees which field to change.
    """
    document = refusal_document(text)
    issues = typed_issues(document)
    said = "; ".join(
        f"{item.get('field')}: {item.get('message')}" if item.get("field") else str(item["message"])
        for item in issues
        if item.get("message")
    )
    if not said:
        said = quoted(text, "no output")
    return Refusal(
        RefusalReason.INVALID_SPEC,
        f"JARVIS on {site} refused {what}: {said}",
        issues=issues,
        kinds=sorted({str(item.get("kind")) for item in issues if item.get("kind")}),
        exit_code=EXIT_REFUSED,
        retry=False,
    )


def refused_plan(exit_code: object, text: str, *, site: str) -> None:
    """Raise JARVIS's refusal when a site script's ``plan`` mode exited 5.

    JARVIS's check, or the package's own ``check_config``, found the job's spec
    invalid, so the agent gets the package's words before anyone is asked.
    """
    if str(exit_code) == str(EXIT_REFUSED):
        raise jarvis_refused(text, site=site, what="the job")


def refuses(refusal: Refusal) -> bool:
    """Say whether ``refusal`` is JARVIS's own refusal of a spec (:func:`jarvis_refused`)."""
    return refusal.reason == RefusalReason.INVALID_SPEC and (
        refusal.data.get("exit_code") == EXIT_REFUSED
    )


SETUP_STEP = (
    "For that, call install(site=..., package={name: ...}) with the package you mean "
    "to run: it asks the person, brings the site's JARVIS root to the pinned version and ends; "
    "then call run or install again"
)
"""The setup step a run, serve, install or describe names when the root is not at the pin."""


def missing_jarvis(text: str, *, site: str) -> Refusal:
    """The refusal for a submit that exited 69: ``relay.refusal.json`` or stderr.

    Relay offers to set up the site (:data:`SETUP_SCRIPT`) when its JARVIS is
    missing or its root is not at the pin; a path the site's setting names that
    is not a program is the site's to fix. A site with no Spack is JARVIS's
    question (``spack_missing``), not a refusal here.
    """
    written: dict[str, Any] = {}
    for line in reversed(text.splitlines()):
        try:
            found: object = json.loads(line)
        except ValueError:
            continue
        if isinstance(found, dict) and isinstance(cast(dict[str, Any], found).get("tried"), str):
            written = cast(dict[str, Any], found)
            break
    tried = str(written.get("tried") or "the site home")
    if written.get("explicit"):
        return Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"the jarvis setting of {site} names {tried}, which is not a program there. Fix "
            f"the path, or clear the setting to use the pinned jarvis-cd {JARVIS_PIN[:8]}",
            missing="jarvis",
            tried=tried,
            explicit=True,
        )
    unset = Unset(want=str(written.get("want") or site_pin()), at=str(written.get("pin") or ""))
    return not_at_pin(site, unset, tried=tried)


def not_at_pin(site: str, unset: Unset, *, tried: str | None = None) -> Refusal:
    """The refusal for a root not at relay's pin: where it is, and what setup makes it."""
    return Refusal(
        RefusalReason.ADAPTER_UNAVAILABLE,
        f"{root_sentence(site, unset)}. {SETUP_STEP}",
        missing="jarvis",
        next_step="install",
        installable=JARVIS_PIN,
        want=unset.want,
        **({"tried": tried} if tried else {}),
        **({"pin": unset.at} if unset.at else {}),
    )


def setup_command(home: str, jarvis: str = "") -> list[str]:
    """Return the argv that runs :data:`SETUP_SCRIPT` for the site home.

    ``jarvis`` is the site's ``jarvis`` setting: that program is used, not uv's.
    The install serves every outputs directory: each run picks its own
    (:mod:`clio_relay.site_outputs`).
    """
    arguments = [home, JARVIS_PIN, JARVIS_SOURCE, CLIO_JARVIS_URL, CLIO_JARVIS_REF, jarvis]
    return ["bash", "-c", SETUP_SCRIPT, "clio-relay-setup", *arguments]


def setup_result(exit_code: int | None, output: str, *, site: str) -> str:
    """Return the ``jarvis`` path :data:`SETUP_SCRIPT` set up, or raise its refusal."""
    if exit_code == 0:
        for line in reversed(output.splitlines()):
            try:
                found: object = json.loads(line)
            except ValueError:
                continue
            if isinstance(found, dict):
                path = cast(dict[str, Any], found).get("jarvis")
                if isinstance(path, str) and path:
                    return path
    raise Refusal(
        RefusalReason.INSTALL_FAILED,
        f"Could not set up JARVIS (jarvis-cd {JARVIS_PIN[:8]}) on {site}: "
        f"{quoted(output, 'no output')}",
        missing="jarvis",
        exit_code=exit_code,
    )


def packages_command(
    home: str, jarvis: str = "", *, add: str = "", force: bool = False
) -> list[str]:
    """Return the argv that lists the site root's packages (:data:`PACKAGES_SCRIPT`).

    ``add`` is a site path to register first with ``jarvis repo add``; ``force`` replaces
    a repository of that name.
    """
    mode = ["add", jarvis, add, "+force" if force else ""] if add else ["list", jarvis]
    return [
        "sh",
        "-c",
        PACKAGES_SCRIPT,
        "clio-relay-packages",
        mode[0],
        home,
        site_pin(jarvis),
        *mode[1:],
    ]


def not_run_here(adapter: str) -> Refusal:
    """A package job sent to an adapter that cannot hand it to ``jarvis ppl submit``."""
    return Refusal(
        RefusalReason.ADAPTER_UNAVAILABLE,
        f"a {adapter} site does not run JARVIS packages: a package job goes through "
        "jarvis ppl submit, and a package is not run inside an allocation any other way",
        adapter=adapter,
        needs=f"jarvis ppl submit through the {adapter} adapter",
    )


def execution_failed(verb: str, text: str) -> Refusal:
    """``jarvis execution cancel|stop`` exited non-zero; ``text`` is its output."""
    return Refusal(
        RefusalReason.NOT_CANCELLABLE,
        f"jarvis execution {verb} did not end the job: {quoted(text, 'no output')}",
        needs=f"jarvis execution {verb}",
    )
