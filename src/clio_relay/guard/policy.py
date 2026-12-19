"""Relay's guard: code policy per site, package reviews, pricing and the warm allocation.

It implements the guard hook (RL24 to RL26):

- ``check_run``: an open site runs anything. A guarded site runs only a JARVIS
  package, pinned to its review digest in the site's JARVIS root
  (:class:`~clio_relay.packages.PackageCatalog`), or a pipeline of them. Each
  package nobody has reviewed on that site comes back allowed with a review
  question in ``data["asks"]``, which relay asks before it submits: one for a
  package, or one for all of a pipeline's unreviewed packages, whose binding
  lists them under ``packages``.
  ``data["review"]`` holds a one-package job's review, and ``data["reviews"]``
  holds a pipeline's, one per step. A free-form command is refused with
  ``policy_refused`` and the way to proceed.
- ``check_exec``: a guarded site's ``exec`` runs only the read-only list.
- ``price``: the most a job may use, in node-hours, or the adapter's own price
  when it has one (sky, in US dollars). No walltime means an unknown charge,
  which always asks unless the site never asks.
- ``prepare``: what the adapter submits. A package goes, unchanged, only to an
  adapter that runs packages (through ``jarvis ppl submit``); any other adapter
  refuses it. A warm allocation request becomes its holder. A package that is
  still not reviewed is refused here too.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from clio_relay.adapters import registry
from clio_relay.adapters.base import AdapterContext, BaseAdapter, SiteInfo
from clio_relay.adapters.hooks import Ask, Charge, GuardDecision, HookContext
from clio_relay.guard import execlist, limits, submission
from clio_relay.guard.config import SiteGuard, load_config
from clio_relay.guard.reviews import REVIEW_KIND, Review, ReviewStore
from clio_relay.guard.warm import WARM_EXECUTABLE, holder_job, is_warm
from clio_relay.jarvis_submit import not_run_here
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.handles import utc_now
from clio_relay.jobs.records import OperationRecord, RecordStore
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, PackageRef
from clio_relay.packages import ADD_COMMAND, PackageCatalog, PackageEntry
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.routing import route

_MAX_LISTED_FILES = 40
_PRICE: str = "price"  # an optional adapter method (sky); not on BaseAdapter
_log = logging.getLogger(__name__)

DESCRIBE_TTL_S = 600.0
"""How long the guard keeps a site's partitions before it reads them again."""
DESCRIBE_TIMEOUT_S = 60.0
"""How long the guard waits for a site's ``describe`` before it skips the layout check."""

PROCEED = (
    "Pick a JARVIS package for the work: describe(site=...) lists the packages the "
    "site's JARVIS root holds, with their parameters. Call run with "
    "`package: {name, parameters}` instead of an executable; the run pins the digest the "
    "site holds of it. For a package the site does not have yet (a new one written "
    f"with the JARVIS package skill), {ADD_COMMAND}. The person reviews each package "
    "once, by its digest, before it runs."
)


def _package_lines(package: PackageRef, entry: PackageEntry) -> list[str]:
    source = entry.source or {}
    lines = [
        f"Review digest of the package in the site's JARVIS root: {package.sha256}",
        f"Source: {source.get('repository', '?')}, commit {source.get('commit', '?')}"
        if source
        else f"Source: the repository at {entry.repo_dir} on the site",
    ]
    files = entry.files
    lines.append(f"Files ({len(files)}, {sum(int(item['size']) for item in files)} bytes):")
    for item in files[:_MAX_LISTED_FILES]:
        mode = " x" if item.get("executable") else ""
        lines.append(f"  {str(item['sha256'])[:12]}  {item['size']:>8}  {item['path']}{mode}")
    if len(files) > _MAX_LISTED_FILES:
        lines.append(f"  ... and {len(files) - _MAX_LISTED_FILES} more")
    if entry.requires:
        lines.append(
            "Python requirements (its repository's pyproject.toml), which are installed "
            "into JARVIS's Python once approved, before JARVIS checks it: "
            + ", ".join(entry.requires)
        )
    else:
        lines.append("Python requirements: none declared beyond jarvis-cd")
    if package.parameters:
        shown = ", ".join(
            f"{key}={value if isinstance(value, str) else json.dumps(value)}"
            for key, value in sorted(package.parameters.items())
        )
        lines.append(f"Parameters for this run: {shown}")
    return lines


def review_message(site: SiteEntry, package: PackageRef, entry: PackageEntry) -> str:
    """Return the review question's text: what the package is, where it came from, its digest."""
    lines = [
        f"Approve the JARVIS package {package.name} {package.version} to run on "
        f"{site.title}, a guarded site?",
        *_package_lines(package, entry),
        "A yes records this digest as reviewed on this site. A changed package has a "
        "different digest and needs a new review.",
    ]
    return "\n".join(lines)


def reviews_message(site: SiteEntry, packages: list[tuple[PackageRef, PackageEntry]]) -> str:
    """Return one question that reviews several packages of one job at once."""
    names = ", ".join(f"{package.name} {package.version}" for package, _ in packages)
    lines = [
        f"Approve {len(packages)} JARVIS packages to run on {site.title}, a guarded "
        f"site? They are {names}."
    ]
    for package, entry in packages:
        lines.extend(["", f"{package.name} {package.version}", *_package_lines(package, entry)])
    lines.extend(
        [
            "",
            "A yes records each of these digests as reviewed on this site. A changed package "
            "has a different digest and needs a new review.",
        ]
    )
    return "\n".join(lines)


def _review_data(review: Review) -> dict[str, Any]:
    return {
        "package": review.package,
        "version": review.version,
        "sha256": review.sha256,
        "reviewed_at": review.reviewed_at.isoformat(),
        "ask_id": review.ask_id,
    }


class Guard:
    """The guard hook relay loads through the ``clio_relay.hooks`` entry point ``guard``."""

    def __init__(self, context: HookContext) -> None:
        self.context = context
        config_dir = context.settings.get("config_dir")
        self.config_dir = Path(config_dir) if config_dir else None
        self.content = ContentStore(context.state_dir / "content")
        self.packages = PackageCatalog(context.state_dir / "packages")
        self.reviews = ReviewStore(context.state_dir / "guard" / "reviews")
        self.operations: RecordStore[OperationRecord] = RecordStore(
            context.state_dir / "operations", OperationRecord
        )
        self._described: dict[str, tuple[float, SiteInfo | None]] = {}
        self._described_at: dict[str, str] = {}

    def settings(self, site: SiteEntry) -> SiteGuard:
        """Return the site's guard settings from ``guard.yaml``."""
        return load_config(self.config_dir).site(site.id)

    def reviewed(self, site_id: str, package: PackageRef) -> Review | None:
        """Return the review of ``package`` on ``site_id``, picking up new answers first.

        Another call may record the same answer between the look and the harvest,
        so the review is looked for again after any harvest, not only one that
        recorded something here.
        """
        found = self.reviews.get(site_id, package)
        if found is None:
            self.reviews.harvest(self.context.asks, self._held_open())
            found = self.reviews.get(site_id, package)
        return found

    def _held_open(self) -> Callable[[Ask], bool]:
        """Say of an ask whether an open operation made it or shares it."""
        open_records = [record for record in self.operations.all() if not record.state.final]
        made = {record.operation_id for record in open_records}
        shared = {ask_id for record in open_records for ask_id in record.asks}
        return lambda ask: ask.operation_id in made or ask.ask_id in shared

    # check_run

    async def check_run(self, site: SiteEntry, spec: JobSpec) -> GuardDecision:
        info = await self.site_info(site)
        unfit = None if info is None else limits.check(spec, info)
        if unfit is not None:
            reason, message, data = unfit
            return GuardDecision(
                allowed=False, reason=reason, message=message, data={"site": site.id, **data}
            )
        return await self._check_run(site, spec)

    async def site_info(self, site: SiteEntry) -> SiteInfo | None:
        """Return the site's ``describe``, read again after :data:`DESCRIBE_TTL_S`.

        None when the adapter cannot describe the site now: the job's layout is
        then not checked, and the scheduler has the last word.
        """
        now = time.monotonic()
        cached = self._described.get(site.id)
        if cached is not None and now - cached[0] < DESCRIBE_TTL_S:
            return cached[1]
        found: SiteInfo | None = None
        try:
            adapter = self._adapter(site)
            if adapter is not None and "describe" in adapter.implements:
                found = await asyncio.wait_for(adapter.describe(), DESCRIBE_TIMEOUT_S)
        except Exception as error:  # noqa: BLE001 - any failure only skips the check
            _log.info("not checking the layout on %s: %s", site.id, error)
        self._described[site.id] = (now, found)
        self._described_at[site.id] = utc_now().isoformat()
        return found

    def described(self, site: SiteEntry) -> SiteInfo | None:
        """The site's last ``describe`` the guard read, without reaching the site again."""
        cached = self._described.get(site.id)
        return None if cached is None else cached[1]

    async def partition_facts(self, site: SiteEntry, queue: str | None) -> dict[str, Any] | None:
        """The current facts of the partition a job on ``queue`` runs in, and when they were read.

        They are the facts :meth:`check_run` sizes the job against
        (:func:`limits.facts`), from a ``describe`` at most :data:`DESCRIBE_TTL_S`
        old. None when the site reports no such partition.
        """
        info = await self.site_info(site)
        partition = None if info is None else limits.partition_for(info, queue)
        if partition is None:
            return None
        return {**limits.facts(partition, info), "observed_at": self._described_at.get(site.id)}

    async def _check_run(self, site: SiteEntry, spec: JobSpec) -> GuardDecision:
        if is_warm(spec):
            if spec.arguments:
                return GuardDecision(
                    allowed=False,
                    reason=RefusalReason.INVALID_SPEC,
                    message=f"{WARM_EXECUTABLE} takes no arguments; set nodes and the queue",
                    data={"site": site.id},
                )
            return GuardDecision(allowed=True, data={"warm": True})
        steps = spec.steps()
        if not steps and site.policy == "open":
            return submission.run_decision(site.id, site.title, spec.executable)
        if site.policy == "open":
            return GuardDecision(allowed=True)
        if not steps:
            return GuardDecision(
                allowed=False,
                reason=RefusalReason.POLICY_REFUSED,
                message=(
                    f"{site.title} is a guarded site, so it runs only reviewed JARVIS packages "
                    f"and not a free-form command like {spec.executable!r}. {PROCEED}"
                ),
                data={"site": site.id, "next_step": "package_review", "how": PROCEED},
            )
        if spec.environment or spec.launcher:
            return GuardDecision(
                allowed=False,
                reason=RefusalReason.POLICY_REFUSED,
                message=(
                    f"{site.title} is guarded: a package job takes its settings as package "
                    "parameters, not as environment variables or a launcher"
                ),
                data={"site": site.id, "next_step": "package_parameters"},
            )
        # Each step of a pipeline is its own package with its own review, and the
        # unreviewed ones of one job are asked as one question.
        reviews: list[dict[str, Any] | None] = []
        unreviewed: list[tuple[PackageRef, PackageEntry]] = []
        bindings: list[dict[str, Any]] = []
        asked: set[str] = set()
        for package in steps:
            review = await asyncio.to_thread(self.reviewed, site.id, package)
            reviews.append(None if review is None else _review_data(review))
            version, sha256 = package.pinned()
            if review is not None or sha256 in asked:
                continue
            asked.add(sha256)
            entry = self.packages.entry(site.id, package)
            if entry is None:
                raise Refusal(
                    RefusalReason.INPUT_MISSING,
                    f"{site.title}'s JARVIS root has no {package.name} at digest {sha256}, so "
                    "nobody can review what would run. describe(site=...) lists what it holds. "
                    f"To add the package, {ADD_COMMAND}, and run again",
                    digest=sha256,
                    package=package.name,
                )
            unreviewed.append((package, entry))
            bindings.append(
                {
                    "package": package.name,
                    "version": version,
                    "package_hash": sha256,
                    "source": entry.source,
                    "files": len(entry.files),
                    "requires": list(entry.requires),
                }
            )
        data: dict[str, Any] = {"review": reviews[0]} if len(steps) == 1 else {"reviews": reviews}
        if len(unreviewed) == 1:
            package, entry = unreviewed[0]
            data["asks"] = [
                {
                    "message": review_message(site, package, entry),
                    "binding": {"kind": REVIEW_KIND, **bindings[0]},
                }
            ]
        elif unreviewed:
            data["asks"] = [
                {
                    "message": reviews_message(site, unreviewed),
                    "binding": {"kind": REVIEW_KIND, "packages": bindings},
                }
            ]
        return GuardDecision(allowed=True, data=data)

    # check_exec

    def held_jobs(self, site_id: str) -> dict[str, str]:
        """Return the jobs relay holds live on ``site_id``: native id to operation id.

        Every open run, serve and install with a native id counts, a warm
        allocation among them, and a worker's site handle under ``data.remote``
        too. A file transfer holds no allocation.
        """
        held: dict[str, str] = {}
        for record in self.operations.all():
            if record.site != site_id or record.kind == "files" or record.state.final:
                continue
            for native in record.handle.native_ids() if record.handle else []:
                held.setdefault(native, record.operation_id)
        return held

    async def check_exec(
        self, site: SiteEntry, command: list[str], *, read_only: bool = False
    ) -> GuardDecision:
        try:
            settings = self.settings(site)
        except Refusal:
            if site.policy != "open":
                raise
            settings = SiteGuard()
        light = {"light": True} if execlist.runs_spack(command, settings.spack) else {}
        held = (
            await asyncio.to_thread(self.held_jobs, site.id) if "srun" in " ".join(command) else {}
        )
        if not read_only and (
            refused := submission.exec_decision(site.id, site.title, command, held)
        ):
            return refused
        if site.policy == "open" and not read_only:
            return GuardDecision(allowed=True, data=light)
        if command[:1] != ["srun"]:
            held = {}
        reason = execlist.refusal(
            command,
            extra=settings.read_only,
            jarvis=settings.jarvis,
            held_jobs=held,
            spack=settings.spack,
        )
        if reason is None:
            return GuardDecision(allowed=True, data=light)
        if read_only:
            return GuardDecision(
                allowed=False,
                reason=RefusalReason.POLICY_REFUSED,
                message=(
                    f"exec_read runs only read-only commands, given as an argument list: "
                    f"{reason}. Use exec for a command that changes anything"
                    + (", with a plan the person approves." if site.policy == "guarded" else ".")
                ),
                data={
                    "site": site.id,
                    "program": command[0] if command else None,
                    "read_only": execlist.listed(settings.read_only),
                    "next_step": "exec",
                    **({"allocations": held} if held else {}),
                },
            )
        return GuardDecision(
            allowed=False,
            reason=RefusalReason.POLICY_REFUSED,
            message=(
                f"{site.title} is a guarded site, so exec runs only read-only commands, given "
                f"as an argument list: {reason}. Work that changes anything runs as a reviewed "
                "JARVIS package through run."
            ),
            data={
                "site": site.id,
                "program": command[0] if command else None,
                "read_only": execlist.listed(settings.read_only),
                "next_step": "package_review",
                **({"allocations": held} if held else {}),
            },
        )

    # price

    async def price(self, site: SiteEntry, spec: JobSpec) -> Charge:
        from clio_relay.site import pricing

        info = await self.site_info(site)
        charge = pricing.charge(site.id, spec, info=info)
        priced = await self._adapter_price(site, spec)
        if priced is None:
            return charge
        return priced.model_copy(
            update={
                "queue": priced.queue or charge.queue,
                "account": priced.account or charge.account,
                "ranks_per_node": priced.ranks_per_node or charge.ranks_per_node,
                "ranks": priced.ranks or charge.ranks,
            }
        )

    async def _adapter_price(self, site: SiteEntry, spec: JobSpec) -> Charge | None:
        """Ask the adapter that would run ``spec`` for its price, when it has one (sky)."""
        try:
            adapter = self._adapter(site)
        except Refusal:
            return None
        if adapter is None or not callable(getattr(adapter, _PRICE, None)):
            return None
        price = cast(Callable[[JobSpec], object], getattr(adapter, _PRICE))
        result: object = price(spec)
        if inspect.isawaitable(result):
            result = await result
        return result if isinstance(result, Charge) else None

    def _adapter(self, site: SiteEntry) -> BaseAdapter[Any] | None:
        """Build the adapter that would run a job on ``site``, or None when none loads."""
        try:
            name, config, _skipped = route(site, "run")
            registry.load(name)
        except Refusal:
            return None
        context = AdapterContext(
            site_id=site.id,
            state_dir=self.context.state_dir / "sites" / site.id / name,
            content=self.content,
        )
        try:
            return registry.build(name, config, context)
        except (Refusal, ValueError):
            return None

    # prepare

    async def prepare(
        self,
        site: SiteEntry,
        spec: JobSpec,
        *,
        adapter: BaseAdapter[Any],
        service: bool = False,
    ) -> JobSpec:
        settings = self.settings(site)
        if is_warm(spec):
            return holder_job(spec, idle_s=settings.warm_idle_s)
        steps = spec.steps()
        if not steps:
            if site.policy == "guarded":
                raise Refusal(
                    RefusalReason.POLICY_REFUSED,
                    f"{site.title} is guarded and runs only reviewed JARVIS packages",
                    site=site.id,
                    next_step="package_review",
                )
            return spec
        if site.policy == "guarded":
            for package in steps:
                review = await asyncio.to_thread(self.reviewed, site.id, package)
                if review is None:
                    raise Refusal(
                        RefusalReason.POLICY_REFUSED,
                        f"{package.name} {package.version} ({package.sha256}) has not been "
                        f"reviewed on {site.title}",
                        site=site.id,
                        package=package.name,
                        next_step="package_review",
                    )
        if not adapter.runs_packages:
            # A package never becomes relay's own job: JARVIS submits it.
            raise not_run_here(adapter.name)
        if service and not any(step.service for step in steps):
            # The whole pipeline is the service: relay keeps it up until it is stopped.
            # Steps the request marked keep their marks. Which step serves, and on
            # which node, is JARVIS's (``ppl check``); the connector goes there.
            return spec.with_steps([step.model_copy(update={"service": True}) for step in steps])
        return spec
