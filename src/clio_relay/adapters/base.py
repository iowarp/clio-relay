"""The adapter contract: everything an adapter implements and uses.

An adapter is one way into a site: SSH, a facility's REST API, a transfer
service, a cloud. It is a subclass of :class:`BaseAdapter` with three class
attributes and the verbs it supports. Everything it needs is importable from
this module; docs/adding-an-adapter.md walks through it and
``examples/adapter-template`` is a complete one to copy.

What an adapter declares:

- ``name``: the adapter's name in ``sites.yaml`` and the entry point.
- ``Config``: a pydantic model of a site's settings. Its JSON Schema validates
  ``sites.yaml`` and draws the Compute tab's form. Use ``extra="forbid"``.
  The add dialog asks for the required settings, and for an optional one
  marked with :data:`ASK_WHEN_ADDED`, such as how relay reaches the site.
- ``implements``: the verbs it supports, from :data:`VERBS`.

What it implements, by verb (each one it leaves out refuses with
``verb_not_implemented``, which the conformance kit checks):

- ``describe``: :meth:`BaseAdapter.describe`, the probe. Report the site; it
  must work without side effects.
- ``run``: :meth:`~BaseAdapter.run`, :meth:`~BaseAdapter.status`,
  :meth:`~BaseAdapter.cancel` and :meth:`~BaseAdapter.find`. Handles are JSON
  and outlive the process: a fresh instance must observe and cancel a job.
  Inputs named by digest come from ``context.content``.
- ``exec``: :meth:`~BaseAdapter.exec`, one bounded command. A time limit
  returns ``timed_out``; with none, report quiet stretches to ``on_stall``
  from :data:`STALL_S` on, and stop the command when the call is cancelled.
- ``files``: :meth:`~BaseAdapter.files` returns a
  :class:`~clio_relay.jobs.handles.FileAccess` under docs/files.md. A remote
  site subclasses :class:`SiteFiles` and implements six primitives.
- ``serve``: :meth:`~BaseAdapter.serve`, used by the serve hook.

Sign-in and secrets: :meth:`~BaseAdapter.sign_in_needed` returns a
:class:`SignInNeed` when the adapter cannot act yet. ``provider`` is
``keyring:<name>`` for a key the person types on relay's page, which the
adapter then reads with :meth:`AdapterContext.secret`, or the provider's own
``url`` for a browser sign-in, after which relay calls
:meth:`~BaseAdapter.sign_in_done`.

Errors: every failure the person or the agent can act on is a :class:`Refusal`
with one :class:`RefusalReason`; clients branch on the reason. A missing token
is ``needs_sign_in``, a facility that does not answer is ``unreachable``, a bad
setting is ``invalid_config``, and a missing path is ``path_not_found``.

Policy: a site is open or guarded. The guard sits in front of every adapter,
so an adapter does not enforce it. A JARVIS pipeline job (:meth:`JobSpec.steps`:
``package``, or the ordered ``packages``) goes only to an adapter that sets
``runs_packages``, which hands it to ``jarvis ppl submit`` on every scheduler,
JARVIS's ``local`` one on a machine with none (:mod:`clio_relay.jarvis_submit`).
Relay never turns a package into its own command job inside an allocation;
any other adapter refuses it (:func:`clio_relay.jarvis_submit.not_run_here`).
Such an adapter also implements the JARVIS lifecycle:

- ``cancel`` and :meth:`~BaseAdapter.stop` run ``jarvis execution cancel`` and
  ``stop``; ``stop`` lets the pipeline run ``ppl stop`` and finish. Relay's
  cancel of a job calls :meth:`~BaseAdapter.end`, which stops first.
- When ``run`` finds software to install, it raises
  :func:`clio_relay.jarvis_report.install_needed`; relay asks the person and calls
  :meth:`~BaseAdapter.install` with the answers, then ``run`` again.
- When the site's JARVIS root is not set up, ``run`` raises
  :func:`clio_relay.jarvis_submit.missing_jarvis`; after the person agrees, relay
  calls :meth:`~BaseAdapter.install_jarvis`.
- :meth:`~BaseAdapter.jarvis_home` names the site home, and the default
  :meth:`~BaseAdapter.install_jarvis` and :meth:`~BaseAdapter.site_packages` run
  relay's setup and package listing there with ``exec``.

Optional hooks, found by name when an adapter defines them:

- ``on_site_added(site)``: :class:`SiteAdded`; set the site up when it is saved.
- ``job_name(operation_id) -> str``: the scheduler job name relay shows.
- ``job_dir(handle) -> str | None``: the job's directory, as ``files`` names it,
  when it is not ``handle.data["job_dir"]``. Relay reads a package job's live
  step and outputs from the JARVIS records there (see
  :mod:`clio_relay.surface.package_progress`) unless ``status`` reports them.
- ``price(spec) -> Charge``: what a job would cost, for the spend question.
- ``system_id()``: the facility's own id for the site, shown in the tab.
- ``ssh_argv``, ``hop_exec``, ``transport``: SSH-based adapters only, for the
  serve hook's port forwarding.
- ``serve_link() -> ServeLink | None``: an adapter that already holds an frp link
  to its site (the worker) gives that link's rendezvous and site frpc, so a
  service there goes over frp with no serve settings. Settings a person sets win.

Identity: :meth:`BaseAdapter.reaches` says which place a config reaches and as
whom. The site store refuses a second endpoint that reaches the same place the
same way, so a person who saves a site twice is offered an update instead.

Registration: an entry point in the group ``clio_relay.adapters`` names the
class (see :mod:`clio_relay.adapters.registry`). Relay's own code does not
change.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, get_args, runtime_checkable
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

from clio_relay.adapters.site_files import Kind, SiteFiles
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.endings import ending_window, stopping_line
from clio_relay.jobs.handles import (
    STALL_S,
    Endpoint,
    EndpointPort,
    ExecResult,
    FileAccess,
    FileEntry,
    JobHandle,
    JobProgress,
    JobState,
    JobStatus,
    OutputRef,
    StallReport,
)
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import InputRef, JobSpec, PackageRef, ServiceSpec
from clio_relay.jobs.stopping import StopTracker, stop_budget_from
from clio_relay.quoting import quoted

if TYPE_CHECKING:
    from collections.abc import Sequence

    from clio_relay.sites.models import SiteEntry
    from clio_relay.streams.channel import MessageStream

Verb = Literal["describe", "run", "exec", "files", "serve", "vault"]
VERBS: tuple[Verb, ...] = get_args(Verb)
VaultOp = Literal["where", "receive", "release", "list"]
VaultStoreChoice = Literal["auto", "files", "os"]
ASKED_WHEN_ADDED = "x-relay-asked-when-added"
"""A ``Config`` property's JSON Schema key: the add dialog asks for this optional
setting too. Give it as ``Field(..., json_schema_extra=ASK_WHEN_ADDED)``."""
ASK_WHEN_ADDED: dict[str, Any] = {ASKED_WHEN_ADDED: True}
SHOWN_WHEN_KEY = "x-relay-shown-when"
"""A ``Config`` property's JSON Schema key: show this field or group only when a
sibling choice holds one of the listed values."""


def shown_when(field: str, values: tuple[str, ...]) -> dict[str, Any]:
    """Return a schema extra showing this field only when ``field`` is in ``values``."""
    return {SHOWN_WHEN_KEY: {"field": field, "in": list(values)}}


class PartitionInfo(BaseModel):
    """One batch partition (queue) of a site, as its scheduler reports it live.

    Per-node figures are what every node of the partition has: the smallest
    when its nodes differ. ``max_time_s`` is None when the partition has no
    limit or relay could not read it; ``max_time`` is the scheduler's own text.
    ``min_nodes`` and ``max_nodes`` bound the nodes one job may ask for, None
    when the queue sets no such limit or its value is unknown.

    ``limits`` is the scheduler's queue limits exactly as JARVIS reports them,
    with every key of its schema on every scheduler: ``"UNLIMITED"`` is no
    limit, and a key in ``limits_unknown`` is unknown, never unlimited.
    ``limits_source`` names the scheduler command and native field each known
    limit came from, and the error when the read failed. All three are None
    or empty when the site's scheduler was not read through JARVIS or sinfo.

    The node figures (``nodes``, ``allocated``, ``idle``, ``other``, the
    per-node shape, ``gpus_per_node`` and ``heterogeneous``) are JARVIS's
    ``total_nodes``, ``allocated_nodes``, ``idle_nodes``, ``other_nodes``,
    ``cpus_per_node``, ``memory_mb_per_node``, ``gpus_per_node`` and
    ``heterogeneous``: scheduler facts only. The nodes' topology (physical
    cores, threads per core) is the resource graph's, in ``describe``'s
    ``compute_cores``, never a partition's. One JARVIS could not read is None
    and its JARVIS key is in ``nodes_unknown``, never 0. ``nodes_scope`` says
    what the counts cover: ``partition`` (the queue's own nodes), ``scheduler``
    (the queue maps to no node set, so they are every node the scheduler
    lists), or None (the node read failed, or JARVIS did not say).
    ``nodes_source`` names the command and native field each known figure came
    from, and the error when the read failed.
    """

    name: str
    default: bool = False
    nodes: int | None = Field(default=None, description="total nodes; null when unknown")
    cpus_per_node: int | None = Field(
        default=None, description="what the scheduler hands out per node (Slurm: hardware threads)"
    )
    heterogeneous: bool | None = Field(
        default=False,
        description="its nodes differ; the per-node figures are the smallest. Null when unknown",
    )
    memory_mb: int | None = None
    gpus_per_node: int | None = Field(
        default=None, description="GPUs per node; 0 is none, null is unknown"
    )
    max_time: str | None = None
    max_time_s: int | None = None
    min_nodes: int | None = Field(default=None, description="the fewest nodes one job may ask for")
    max_nodes: int | None = Field(default=None, description="the most nodes one job may ask for")
    allocated: int | None = None
    idle: int | None = None
    other: int | None = Field(
        default=None, description="down, drained or otherwise not usable; null when unknown"
    )
    nodes_scope: str | None = Field(
        default=None,
        description=(
            "what the node counts cover: partition (this queue's nodes), scheduler (every "
            "node the scheduler lists; the queue maps to no node set) or null (not read)"
        ),
    )
    nodes_unknown: list[str] | None = Field(
        default=None, description="JARVIS's node keys it could not read: null, never 0"
    )
    nodes_source: dict[str, Any] | None = None
    gres: list[str] = Field(default_factory=list[str])
    features: list[str] = Field(default_factory=list[str])
    state: str | None = Field(
        default=None, description="the queue's state in Slurm's words: UP, DOWN, DRAIN, INACTIVE"
    )
    limits: dict[str, Any] = Field(default_factory=dict[str, Any])
    limits_unknown: list[str] | None = Field(
        default=None, description="limits keys whose value is unknown, never unlimited"
    )
    limits_source: dict[str, Any] | None = None


class SiteInfo(BaseModel):
    """What an adapter reports about its site.

    ``partitions`` are the batch partitions with their limits and live node
    counts, empty when the adapter cannot read them. ``mpi`` is what the site
    offers for MPI (the scheduler's MPI plugins, the ``mpiexec`` on the PATH),
    for the person and the agent sizing a run.
    """

    model_config = ConfigDict(validate_assignment=True)

    adapter: str
    address: str | None = None
    scheduler: str | None = Field(
        default=None, description="slurm, pbs, lsf or cobalt, or null when the site has none"
    )
    queues: list[str] = Field(default_factory=list[str])
    accounts: list[str] = Field(default_factory=list[str])
    limits: dict[str, Any] = Field(default_factory=dict[str, Any])
    partitions: list[PartitionInfo] = Field(default_factory=list[PartitionInfo])
    mpi: dict[str, Any] = Field(default_factory=dict[str, Any])
    facts: dict[str, Any] = Field(default_factory=dict[str, Any])
    verbs: list[Verb] = Field(default_factory=list[Verb])

    @field_validator("scheduler")
    @classmethod
    def _no_scheduler_is_null(cls, value: str | None) -> str | None:
        # "No scheduler" has one encoding on the wire, whatever word an adapter used.
        found = (value or "").strip().lower()
        return None if found in ("", "none") else found


class SignInNeed(BaseModel):
    """An adapter needs the person to sign in before it can act.

    ``url`` is the provider's own ``https`` page, or ``None`` when relay should
    serve its own single-use page through the ask provider. ``reason`` says, in
    plain words, why the adapter asks again when it knows (the earlier sign-in
    expired, the worker there runs other relay code); :attr:`text` puts it after
    ``message``, and that is what the person reads.
    """

    model_config = ConfigDict(extra="forbid")

    provider: str
    message: str
    url: str | None = None
    reason: str | None = None

    @property
    def text(self) -> str:
        """Return what the person is asked, with the reason when there is one."""
        reason = (self.reason or "").strip().rstrip(".")
        if not reason:
            return self.message
        return f"{self.message.strip().rstrip('.')}. {reason[:1].upper()}{reason[1:]}."


@dataclass(frozen=True)
class AdapterContext:
    """What relay gives an adapter when it builds one.

    ``state_dir`` is the adapter's own directory for this site; ``content`` is
    relay's content store, where inputs named by digest are. ``title`` is the
    site's name as the person sees it (:attr:`SiteEntry.title`); an adapter's
    sentences name the site by it. It is the site id when not given.
    ``outputs_dir`` is this relay's outputs directory
    (:func:`clio_relay.site_outputs.instance_outputs_dir`), which
    :func:`clio_relay.adapters.registry.build` gives an adapter whose config names
    none; empty, the adapter's own default holds.
    """

    site_id: str
    state_dir: Path
    content: ContentStore
    title: str = ""
    outputs_dir: str = ""
    identity_profile: str | None = None

    def __post_init__(self) -> None:
        if not self.title:
            object.__setattr__(self, "title", self.site_id)

    def secret(self, name: str) -> str | None:
        """Return a secret the person typed on relay's page, such as an API key.

        Ask for it by returning ``SignInNeed(provider=f"keyring:{name}", ...)``.
        It is read from the one store relay's sign-in page writes it to: the
        serving relay's (its ``keyring`` setting and configuration directory).
        """
        from clio_relay import identity

        store = identity.shared().context.store
        try:
            return store.secret(name, site_id=self.site_id, profile=self.identity_profile)
        except TypeError:
            return store.secret(name)


@runtime_checkable
class Adapter(Protocol):
    """The interface every adapter implements."""

    name: ClassVar[str]
    Config: ClassVar[type[BaseModel]]
    implements: ClassVar[frozenset[Verb]]

    async def describe(self) -> SiteInfo:
        """Report the site."""
        ...

    async def run(self, spec: JobSpec, *, operation_id: str) -> JobHandle:
        """Submit a job. ``operation_id`` names it, so :meth:`find` can reconcile."""
        ...

    async def status(self, handle: JobHandle) -> JobStatus:
        """Observe a job, from any relay process."""
        ...

    async def cancel(self, handle: JobHandle) -> JobStatus:
        """Cancel a job and return what was observed after."""
        ...

    async def find(self, operation_id: str) -> JobHandle | None:
        """Find a job submitted for ``operation_id`` whose handle relay never recorded."""
        ...

    async def exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        """Run one command and return bounded output.

        With no `timeout_s` the command runs until it ends; the adapter calls
        `on_stall` while it is quiet, and cancelling the call stops it.
        """
        ...

    async def files(self) -> FileAccess:
        """Return file access on the site."""
        ...

    async def serve(self, spec: ServiceSpec, *, operation_id: str) -> Endpoint:
        """Start a service. Used by the serve hook."""
        ...

    async def sign_in_needed(self) -> SignInNeed | None:
        """Return what sign-in the adapter needs before acting, or ``None``."""
        ...

    async def sign_in_offer(self) -> SignInNeed | None:
        """Return the sign-in to offer when the person asks for one, without reaching the site.

        ``None`` only when the adapter has no sign-in at all.
        """
        ...

    async def sign_in_done(self, answer: dict[str, Any]) -> None:
        """Take the result of a completed sign-in ask."""
        ...


@runtime_checkable
class SiteAdded(Protocol):
    """An adapter that sets a site up when relay adds or enables it. Optional.

    Relay calls ``on_site_added`` on the adapter in use and on every alternative that
    implements it, after the site is saved: on add, add from the catalog, edit and
    switch. Tapis registers the person's host here. A typed refusal (for example, no
    sign-in yet) is reported to the person and the site stays saved; running it
    again must be safe.
    """

    async def on_site_added(self, site: SiteEntry) -> dict[str, Any] | None:
        """Set the site up and return a short summary for the person, or ``None``."""
        ...


@runtime_checkable
class ShutsDown(Protocol):
    """An adapter that holds long-lived processes for its site. Optional.

    ``clio-relay shutdown`` calls it to stop them: a placed worker, an ssh control
    connection. It must not cancel jobs, and it must return within a few seconds. It
    returns one ``{kind, pid?, detail}`` per process it stopped, ``kind`` being one of
    ``site_serve``, ``hop_proxy``, ``connector``, ``tunnel`` or ``frpc``. A typed refusal
    means the site could not be reached; nothing was stopped there.
    """

    async def shutdown(self) -> list[dict[str, Any]]:
        """Stop the site's relay-owned processes and say which."""
        ...


@runtime_checkable
class Releases(Protocol):
    """An adapter whose instance holds connections of its own. Optional.

    A caller that builds an adapter for one look (the Compute page's Test, a probe
    after a sign-in) calls ``release`` when it is done, whatever the outcome. It
    closes what this instance opened and nothing else: no process on the site and
    no connection another instance or relay process holds. It must return within a
    few seconds.
    """

    async def release(self) -> None:
        """Close the connections this instance opened."""
        ...


@runtime_checkable
class Looks(Protocol):
    """An adapter that can look at its site quickly. Optional.

    The Compute page's Test and the probe after a sign-in call ``look`` instead of
    ``describe``: they need the site answering and its scheduler's facts (the
    scheduler and its partitions), not the resource graph, Spack or MPI. A look
    reads the scheduler's facts through JARVIS's scheduler-only path, as describe
    reads the rest through JARVIS. An adapter without it is described.
    """

    async def look(self) -> SiteInfo:
        """Return the site's scheduler and partitions, with few facts."""
        ...


@runtime_checkable
class CleansSite(Protocol):
    """An adapter that can remove what relay deployed on its site. Optional.

    ``clio-relay site clean`` calls it after ``shutdown``. ``keep`` is a list of site
    paths, ``~/`` meaning the home directory, that must survive (a Spack store). It
    returns ``{removed: [...], kept: [...]}``. An adapter whose ``clean`` goes over the
    connection its ``shutdown`` closes sets ``clean_over_connection``; that connection
    is then closed after the clean instead of before it.
    """

    def clean_targets(self) -> tuple[list[str], list[str]]:
        """Return the site paths relay deployed, and those it keeps.

        The first path is the site's own relay directory (its ``remote_dir``): the
        login hop defaults to a directory under it. Only this site's deployment is
        named, never a home-wide path another relay home on the account may use.
        """
        ...

    async def clean(self, targets: list[str], keep: list[str]) -> dict[str, Any]:
        """Remove ``targets`` on the site, sparing ``keep``."""
        ...


@runtime_checkable
class ListsLiveJobs(Protocol):
    """An adapter that can ask its site's scheduler which of relay's jobs still run. Optional.

    ``clio-relay site clean`` asks before it removes anything, so a job relay's
    records no longer show as live (its record ended early, or another relay host
    started it in this site's directories) still stops the clean. ``known`` are
    native job ids from relay's records and always count; a job named
    ``relay-...`` counts too, unless ``roots`` is given and the scheduler reports
    it working outside every root (another relay home's job). It returns
    ``[{native_id, name, state}, ...]``.
    """

    async def live_jobs(self, known: list[str], *roots: str) -> list[dict[str, str]]:
        """Return relay's jobs the site's scheduler still lists."""
        ...


def not_implemented(adapter: str, verb: str, why: str | None = None) -> Refusal:
    """Return the refusal for a verb an adapter does not implement."""
    return Refusal(
        RefusalReason.VERB_NOT_IMPLEMENTED,
        f"the {adapter} adapter does not implement {verb}" + (f": {why}" if why else ""),
        adapter=adapter,
        verb=verb,
    )


class EmptyConfig(BaseModel):
    """An adapter with nothing to configure."""

    model_config = ConfigDict(extra="forbid")


@dataclass(frozen=True)
class Reach:
    """The place a site config reaches and the account it reaches it as.

    ``host`` is the normalized host name, or the endpoint or system the protocol
    names when it has no host. ``user`` is the account, empty when the protocol
    signs in later. ``way`` is how the adapter carries calls there when it has more
    than one way (the worker's link protocol), empty when it has one. Other settings
    (directories, the scheduler, timeouts) are not part of it: changing them changes
    the endpoint, not which one it is.
    """

    host: str
    user: str = ""
    way: str = ""


def api_place(url: str, *names: str | None) -> str:
    """Return a web API's place for :class:`Reach`: its lowercase host, then ``names``."""
    host = (urlsplit(url.strip()).hostname or url.strip()).lower().rstrip(".")
    return "/".join([host, *(name for name in names if name)])


class BaseAdapter[ConfigT: BaseModel]:
    """Defaults for every optional verb: a typed refusal."""

    name: ClassVar[str] = "base"
    Config: ClassVar[type[BaseModel]] = EmptyConfig
    implements: ClassVar[frozenset[Verb]] = frozenset({"describe"})
    # Why the adapter cannot serve a verb it leaves out, for describe and the refusal.
    not_offered: ClassVar[dict[str, str]] = {}
    # True when the site runs a reviewed package from the package store, not the agent's command.
    runs_packages: ClassVar[bool] = False
    exec_is_a_shell: ClassVar[bool] = True
    """Whether ``exec`` reaches a real shell on the site's login side, where relay's
    login allowance (:mod:`clio_relay.guard.allowance`) is applied to each command."""
    # True when service_runtimes reads JARVIS's record, so a package service picks its own port.
    reads_service_runtimes: ClassVar[bool] = False
    # False for test-only adapters: the Compute tab does not offer them for a new site.
    listed: ClassVar[bool] = True

    def __init__(self, config: ConfigT, context: AdapterContext) -> None:
        self.config = config
        self.context = context

    @classmethod
    def reaches(cls, config: BaseModel) -> Reach | None:
        """Return the place ``config`` reaches and as whom, or None when it names none.

        Two endpoints of one adapter with the same reach are the same endpoint.
        """
        del config
        return None

    async def describe(self) -> SiteInfo:
        return SiteInfo(adapter=self.name, verbs=sorted(self.implements))

    async def run(self, spec: JobSpec, *, operation_id: str) -> JobHandle:
        raise not_implemented(self.name, "run")

    async def status(self, handle: JobHandle) -> JobStatus:
        raise not_implemented(self.name, "run")

    async def cancel(self, handle: JobHandle) -> JobStatus:
        raise not_implemented(self.name, "run")

    async def find(self, operation_id: str) -> JobHandle | None:
        return None

    async def exec(
        self,
        command: list[str],
        *,
        timeout_s: float | None = None,
        max_output_bytes: int,
        on_stall: StallReport | None = None,
    ) -> ExecResult:
        raise not_implemented(self.name, "exec")

    async def files(self) -> FileAccess:
        raise not_implemented(self.name, "files")

    async def serve(self, spec: ServiceSpec, *, operation_id: str) -> Endpoint:
        raise not_implemented(self.name, "serve", self.not_offered.get("serve"))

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
        """Deliver, inspect, list, or release site vault credentials."""
        del op, bundle, delegation_id, clio_python, vault_dir, vault_store
        raise not_implemented(self.name, "vault")

    async def open_stream(
        self,
        *,
        socket_path: str | None = None,
        command: Sequence[str] | None = None,
        timeout_s: float = 30.0,
    ) -> MessageStream:
        """Open a bidirectional framed message stream over this site's active link.

        Every adapter exposes this method; adapters without an active site link
        refuse with ``verb_not_implemented`` rather than silently falling back.
        """
        del socket_path, command, timeout_s
        raise not_implemented(self.name, "stream")

    async def stop(self, handle: JobHandle) -> JobStatus:
        """Ask a running job to end cleanly (``jarvis execution stop``), and return its status."""
        raise not_implemented(self.name, "stop")

    async def end(self, handle: JobHandle) -> JobStatus:
        """End a job for relay's cancel: a clean stop first, then the scheduler's cancel.

        :meth:`stop` lets a JARVIS pipeline run its packages' own ``stop()``; relay
        then follows JARVIS's recorded stop phases (:class:`~clio_relay.jobs.stopping.StopTracker`)
        against the budget relay passed, escalating to :meth:`cancel` only when a
        phase overruns its budget or JARVIS never records seeing the request within
        the budget-derived fallback. JARVIS itself cancels a job that has not
        started, or whose packages declare no ``stop()``. An adapter without
        :meth:`stop`, or a stop that fails, is cancelled. A job whose package said
        how long its application needs to end
        (:func:`~clio_relay.jobs.endings.ending_window`) is not cancelled: JARVIS
        waits for it, capped by the job's own limit, and the status says so.
        """
        try:
            asked = time.time()
            status = await self.stop(handle)
            tracker = StopTracker(stop_budget_from(handle.data))
            while not status.state.final:
                if (
                    window := ending_window(status, tracker.window_grace_s(status.control), asked)
                ) is not None:
                    return status.model_copy(
                        update={"message": stopping_line(window, status.control)}
                    )
                if tracker.overrun(status):
                    break
                await asyncio.sleep(2.0)
                status = await self.status(handle)
        except Refusal:
            return await self.cancel(handle)
        if status.state.final:
            return status
        if (
            window := ending_window(status, tracker.window_grace_s(status.control), asked)
        ) is not None:
            return status.model_copy(update={"message": stopping_line(window, status.control)})
        return await self.cancel(handle)

    async def plan_job(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any] | None:
        """Return the plan of the package job :meth:`run` would submit, submitting nothing.

        An adapter that submits through JARVIS returns JARVIS's plan
        (:func:`clio_relay.jarvis_plan.parse`): the directives, the components,
        the couplings and the script, with the ``plan_sha256`` a later
        :meth:`run` of a spec :func:`~clio_relay.jarvis_plan.bound` to it must
        match. It stages the job's files and runs no Spack and no job. ``None``
        means there is no plan to show (the default, and any job JARVIS does not
        submit); the card then shows the job as relay records it. When JARVIS
        submits the job but makes no plan of it, the adapter raises why
        (:func:`~clio_relay.jarvis_plan.no_plan`), and nobody is asked.
        """
        return None

    async def install_check(self, spec: JobSpec, *, operation_id: str) -> dict[str, Any]:
        """Ask JARVIS whether ``spec``'s software is installed, and launch nothing.

        Runs the site's ``ppl install +check`` for the pipeline :meth:`run` would
        submit, and returns JARVIS's install report when the software is all
        there. Otherwise it raises what :meth:`run` raises: ``install_needed``
        (exit 3) with the report, ``missing_jarvis`` when the site has no JARVIS,
        or JARVIS's own refusal.
        """
        raise not_implemented(self.name, "install_check")

    async def install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        """Submit the job that installs ``spec``'s software with the person's ``answers``.

        The handle is polled with :meth:`status` like any job; its progress is
        the install's (``metadata.install``).
        """
        raise not_implemented(self.name, "install")

    async def plan_install(
        self, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Plan the job :meth:`install` would submit, without submitting it.

        Returns JARVIS's ``jarvis.submit-plan.v1`` document (with ``plan_sha256``),
        or ``None`` when the adapter does not plan installs.
        """
        return None

    async def jarvis_home(self) -> str | None:
        """The site home relay's JARVIS root is under, as the site's shell names it.

        ``None`` (the default) when the adapter runs no packages through ``exec``.
        """
        return None

    async def install_jarvis(self) -> str:
        """Set up the site's JARVIS root (:data:`clio_relay.jarvis_installs.SETUP_SCRIPT`).

        Returns the path of the ``jarvis`` program it uses.
        """
        from clio_relay import jarvis_submit

        home = await self.jarvis_home()
        if home is None:
            raise not_implemented(self.name, "install_jarvis")
        jarvis = str(getattr(self.config, "jarvis", "") or "")
        argv = jarvis_submit.setup_command(home, jarvis)
        result = await self.exec(argv, timeout_s=None, max_output_bytes=1 << 20)
        return jarvis_submit.setup_result(
            result.exit_code, result.stdout + "\n" + result.stderr, site=self.context.title
        )

    async def site_packages(self, add: str = "", *, force: bool = False) -> str:
        """Print the packages of the site's JARVIS root, after ``jarvis repo add <add>``.

        It runs :data:`clio_relay.jarvis_site.PACKAGES_SCRIPT`, whose output
        :func:`clio_relay.jarvis_site.parse_packages` reads.
        """
        from clio_relay import jarvis_submit

        home = await self.jarvis_home()
        if home is None:
            raise not_implemented(self.name, "packages")
        jarvis = str(getattr(self.config, "jarvis", "") or "")
        argv = jarvis_submit.packages_command(home, jarvis, add=add, force=force)
        result = await self.exec(argv, timeout_s=None, max_output_bytes=1 << 21)
        if result.exit_code == 0 and not result.stdout_truncated:
            return result.stdout
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS if add else RefusalReason.UNREACHABLE,
            f"{'adding ' + add if add else 'listing the packages'} on {self.context.title} "
            f"failed: {quoted(result.stderr, 'no output')}",
            exit_code=result.exit_code,
        )

    async def move_queue(self, handle: JobHandle, queue_name: str) -> None:
        """Move a job that still waits in the scheduler's queue to ``queue_name``.

        The job keeps its id, directory and place in relay's records. Relay calls
        it only on the person's answer to its queue ask, and only while
        :meth:`status` reports the job's ``queue`` (it waits).
        """
        raise not_implemented(self.name, "move_queue")

    async def service_runtimes(self, handle: JobHandle) -> dict[str, Any] | None:
        """Return ``jarvis execution service-runtimes +json`` for a JARVIS job, or None.

        It is JARVIS's ``jarvis.execution.service-runtimes.v1`` document: the
        host and port each package service reported it bound. None when the
        adapter cannot read it (``reads_service_runtimes`` is False) or JARVIS
        printed no document yet.
        """
        return None

    async def sign_in_needed(self) -> SignInNeed | None:
        return None

    async def sign_in_offer(self) -> SignInNeed | None:
        """Return the sign-in to offer when the person asks for one (Compute → Connect).

        It must not reach the site: a site that is down, or whose sign-in lapsed,
        would hold the answer up for as long as reaching it takes. The default
        returns :meth:`sign_in_needed`, which suits an adapter whose check reads
        only local state and sees every way its sign-in lapses. Any other adapter
        overrides it and returns its sign-in whenever it has one; signing in again
        where it was not needed loses nothing.
        """
        return await self.sign_in_needed()

    async def sign_in_done(self, answer: dict[str, Any]) -> None:
        return None


__all__ = [
    "ASKED_WHEN_ADDED",
    "ASK_WHEN_ADDED",
    "SHOWN_WHEN_KEY",
    "VERBS",
    "VaultOp",
    "VaultStoreChoice",
    "shown_when",
    "Adapter",
    "AdapterContext",
    "BaseAdapter",
    "CleansSite",
    "EmptyConfig",
    "Endpoint",
    "EndpointPort",
    "ExecResult",
    "FileAccess",
    "FileEntry",
    "InputRef",
    "JobHandle",
    "JobProgress",
    "JobSpec",
    "JobState",
    "JobStatus",
    "Kind",
    "OutputRef",
    "PackageRef",
    "Refusal",
    "RefusalReason",
    "Releases",
    "STALL_S",
    "ServiceSpec",
    "ShutsDown",
    "SignInNeed",
    "SiteAdded",
    "SiteFiles",
    "SiteInfo",
    "StallReport",
    "Verb",
    "not_implemented",
]
