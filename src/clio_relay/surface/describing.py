"""What ``describe`` reports for relay as a whole and for one site (LQ2, RL5, RL34)."""

from __future__ import annotations

import asyncio
import copy
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakKeyDictionary

from clio_relay import jarvis_submit
from clio_relay.adapters import registry
from clio_relay.adapters.base import VERBS
from clio_relay.jarvis_site import JARVIS_PIN, Unset, pin_parts, root_sentence
from clio_relay.jobs.refusals import Refusal
from clio_relay.jobs.spec import PackageRef
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import exec_plan, job_watch
from clio_relay.surface.job_card import site_jobs
from clio_relay.surface.skills import skill_link, skills

if TYPE_CHECKING:
    from clio_relay.jobs.records import OperationRecord
    from clio_relay.surface.service import RelayService

_SITE_CACHE_S = 60.0


@dataclass
class _SiteCache:
    packages: dict[str, tuple[float, dict[str, Any]]] = field(default_factory=lambda: {})
    info: dict[str, tuple[float, dict[str, Any]]] = field(default_factory=lambda: {})
    in_flight: dict[tuple[str, str], asyncio.Task[dict[str, Any]]] = field(
        default_factory=lambda: {}
    )
    refreshes: dict[str, asyncio.Task[Any]] = field(default_factory=lambda: {})


_caches: WeakKeyDictionary[RelayService, _SiteCache] = WeakKeyDictionary()


def _cache(service: RelayService) -> _SiteCache:
    found = _caches.get(service)
    if found is None:
        found = _SiteCache()
        _caches[service] = found
    return found


def invalidate_site(service: RelayService, site_id: str) -> None:
    """Drop cached describe facts for ``site_id`` after a mutation on that site."""
    found = _caches.get(service)
    if found is not None:
        found.packages.pop(site_id, None)
        found.info.pop(site_id, None)


async def coalesced_refresh(
    service: RelayService,
    operation_id: str,
    run: Callable[[], Coroutine[Any, Any, OperationRecord]],
) -> OperationRecord:
    """Share one in-flight ``refresh`` per operation across concurrent callers."""
    cache = _cache(service)
    task: asyncio.Task[OperationRecord] | None = cache.refreshes.get(operation_id)
    if task is None or task.done():
        task = asyncio.create_task(run())
        cache.refreshes[operation_id] = task

        def _drop(done: asyncio.Task[OperationRecord]) -> None:
            if cache.refreshes.get(operation_id) is done:
                cache.refreshes.pop(operation_id, None)

        task.add_done_callback(_drop)
    return await asyncio.shield(task)


async def _coalesced_cached(
    cache: _SiteCache,
    bucket: dict[str, tuple[float, dict[str, Any]]],
    kind: str,
    site_id: str,
    fetch: Callable[[], Awaitable[tuple[dict[str, Any], bool]]],
) -> dict[str, Any]:
    now = time.monotonic()
    hit = bucket.get(site_id)
    if hit is not None and now - hit[0] < _SITE_CACHE_S:
        return copy.deepcopy(hit[1])
    key = (kind, site_id)
    task = cache.in_flight.get(key)
    if task is None or task.done():

        async def _run() -> dict[str, Any]:
            value, cacheable = await fetch()
            if cacheable:
                bucket[site_id] = (time.monotonic(), copy.deepcopy(value))
            return value

        task = asyncio.create_task(_run())
        cache.in_flight[key] = task

        def _drop(done: asyncio.Task[dict[str, Any]]) -> None:
            if cache.in_flight.get(key) is done:
                cache.in_flight.pop(key, None)

        task.add_done_callback(_drop)
    return copy.deepcopy(await asyncio.shield(task))


async def site_status(service: RelayService, site: SiteEntry) -> dict[str, Any]:
    """Return whether ``site`` is ready, waits for a sign-in, or cannot be used now.

    It asks the adapter that serves ``describe`` whether a sign-in is needed. Most read
    the local credential or connection state; the worker adapter also checks that its
    worker answers, with one status request that runs nothing on the site. A site
    relay is bringing back by itself is ``reconnecting``: it needs no sign-in.
    """
    try:
        name, _config, skipped = service.route(site, "describe")
        for item in skipped:
            if item.adapter == site.adapter:
                return {"state": "unavailable", "reason": item.reason, "detail": item.message}
        adapter = service.adapter_named(site, name)
        need = await adapter.sign_in_needed()
    except Refusal as refusal:
        if refusal.data.get("reconnecting"):
            return {"state": "reconnecting", "detail": refusal.message}
        return {"state": "unavailable", "reason": refusal.reason.value, "detail": refusal.message}
    if need is not None:
        return {"state": "needs_sign_in", "provider": need.provider, "detail": need.text}
    return {"state": "ready"}


def _credential_location(service: RelayService, *, site: SiteEntry | None = None) -> dict[str, Any]:
    """Return the ``CredentialLocationInfo`` JSON payload for ``describe``."""
    from clio_relay.identity.store import TokenStore

    provider_store = getattr(service.ask_provider, "token_store", None)
    if callable(provider_store):
        store = cast(TokenStore, provider_store())
    else:
        store = TokenStore(config_dir=service.paths.config_dir)
    scope = ""
    if site is not None:
        if site.identity_profile:
            scope = f"site/{site.id} (profile:{site.identity_profile})"
        else:
            scope = f"site/{site.id}"
    return store.credential_location(scope=scope).model_dump(mode="json")


async def relay_report(service: RelayService) -> dict[str, Any]:
    """List every site with its status, the installed adapters and the verbs."""
    entries = service.sites.list()
    statuses = await asyncio.gather(*(site_status(service, entry) for entry in entries))
    config_dir = service.paths.config_dir
    known = await asyncio.to_thread(skills, config_dir)
    run_records_cfg = service.run_record_settings.effective()
    return {
        "sites": [
            {
                "id": entry.id,
                "name": entry.title,
                "adapter": entry.adapter,
                "alternatives": sorted(entry.alternatives),
                "policy": entry.policy,
                "status": status,
                "skill": skill_link(entry, config_dir, known),
            }
            for entry, status in zip(entries, statuses, strict=True)
        ],
        "adapters": registry.names(),
        "verbs": list(VERBS),
        "run_records": run_records_cfg.model_dump(mode="json"),
        "credential_location": _credential_location(service),
    }


async def _fetch_package_listing(
    service: RelayService, site: SiteEntry
) -> tuple[dict[str, Any], bool]:
    note: dict[str, Any] = {}
    cacheable = False
    try:
        adapter = service.adapter_for(site, "run")
        if not adapter.runs_packages:
            return (
                {"packages": [], "packages_note": f"the {adapter.name} adapter runs no packages"},
                True,
            )
        home = await adapter.jarvis_home()
        root = None if home is None else jarvis_submit.site_root(home)
        found = await service.packages.refresh(site.id, adapter)
        if isinstance(found, Unset):
            # A root that is not at the pin holds nothing, whatever relay listed before.
            setup = {
                "root": root,
                "set_up": False,
                "at": pin_parts(found.at) if found.at else None,
                "state": root_sentence(site.title, found),
                "setup": jarvis_submit.SETUP_STEP,
            }
            return {"packages": [], "jarvis": setup}, False
        jarvis_note: dict[str, Any] = {"root": root, "set_up": True, "jarvis_cd": JARVIS_PIN}
        pyver = service.packages.python_version(site.id)
        if pyver is not None:
            jarvis_note["python_version"] = pyver
        note["jarvis"] = jarvis_note
        cacheable = True
    except Refusal as refusal:
        note["packages_note"] = f"the last listing read; listing now failed: {refusal.message}"
    reviewed = getattr(service.guard, "reviewed", None)
    listed: list[dict[str, Any]] = []
    for entry in service.packages.all(site.id):
        item = entry.model_dump(mode="json", exclude={"files"})
        if site.policy == "guarded" and callable(reviewed):
            package = PackageRef(name=entry.name, version=entry.version, sha256=entry.digest)
            item["reviewed"] = reviewed(site.id, package) is not None
        listed.append(item)
    return {"packages": listed, **note}, cacheable


async def package_listing(service: RelayService, site: SiteEntry) -> dict[str, Any]:
    """List the packages the site's JARVIS root holds now, and whether this site reviewed each.

    ``jarvis`` says whether the root is at relay's pin: its path and the jarvis-cd pin,
    or ``set_up: false`` with ``at`` (the pin the root holds, or None when it has none),
    ``state`` (the sentence saying so) and the setup step
    (:data:`~clio_relay.jarvis_submit.SETUP_STEP`).

    The listing runs on the site (:meth:`~clio_relay.packages.PackageCatalog.refresh`);
    when it cannot, the last one relay read is shown with the reason. Successful
    listings are cached briefly per service and coalesced across concurrent callers.
    """
    cache = _cache(service)
    return await _coalesced_cached(
        cache,
        cache.packages,
        "packages",
        site.id,
        lambda: _fetch_package_listing(service, site),
    )


async def _fetch_site_info(service: RelayService, site: SiteEntry) -> tuple[dict[str, Any], bool]:
    try:
        adapter = service.adapter_for(site, "describe")
        info = (await adapter.describe()).model_dump(mode="json")
        _collect_on_default_queue(info, site.defaults.queue)
        exec_plan.offer(service, site.id, info)
        need = await adapter.sign_in_needed()
        sign_in = None if need is None else need.model_dump(mode="json")
        return {"info": info, "sign_in": sign_in}, sign_in is None
    except Refusal as refusal:
        return {"info": None, "refusal": refusal.to_dict()}, False


async def site_info(service: RelayService, site: SiteEntry) -> dict[str, Any]:
    """Return cached described info (or refusal) for ``site``."""
    return await _site_info(service, site)


async def _site_info(service: RelayService, site: SiteEntry) -> dict[str, Any]:
    cache = _cache(service)
    return await _coalesced_cached(
        cache,
        cache.info,
        "info",
        site.id,
        lambda: _fetch_site_info(service, site),
    )


async def site_report(service: RelayService, site: SiteEntry) -> dict[str, Any]:
    """Report one site: its entry, the route for each verb, and what its adapter says.

    ``packages`` are the JARVIS packages the site's root holds, as the site lists
    them. ``run`` takes one as ``package: {name, parameters}`` and pins its
    version and review digest.
    The site's cluster facts are JARVIS's, not relay's: an adapter that reads
    them reports ``info.facts.resource_graph``, with the graph's path and
    ``source`` (``setting``, ``site`` for the graph the site publishes as
    ``$JARVIS_RESOURCE_GRAPH``, or ``relay`` for the home's own), the
    install decisions JARVIS records, and the net report of ``jarvis rg net
    show`` (``None`` until the graph has a ``net`` section), the one graph's
    ``origin`` and any unused leftover beside it, and ``proposals`` for its
    gaps, each choice with the ``exec`` that confirms it. ``collect`` is offered
    for relay's own graph, and for a site graph whose ``net`` is not in JARVIS's
    v1 form, where it makes a proposal. ``jobs`` are the
    site's open jobs and its latest ended ones, each as its job card, observed
    in the last 30 s (:func:`job_watch.current`).
    """
    _, skill, packages, info_part = await asyncio.gather(
        job_watch.current(service, site.id),
        asyncio.to_thread(skill_link, site, service.paths.config_dir, with_text=True),
        package_listing(service, site),
        _site_info(service, site),
    )
    return {
        "site": site.model_dump(mode="json"),
        "routes": [item.model_dump(mode="json") for item in service.site_routes(site)],
        "skill": skill,
        **packages,
        "jobs": site_jobs(service, site.id),
        "credential_location": _credential_location(service, site=site),
        **info_part,
    }


def _collect_on_default_queue(info: dict[str, Any], queue: str | None) -> None:
    """Send the graph collection the adapter offers to the site's default queue."""
    facts: object = info.get("facts")
    if not queue or not isinstance(facts, dict):
        return
    graph: object = cast(dict[str, Any], facts).get("resource_graph")
    if not isinstance(graph, dict):
        return
    collect: object = cast(dict[str, Any], graph).get("collect")
    if not isinstance(collect, dict):
        return
    offered = cast(dict[str, Any], collect)
    command: object = offered.get("exec")
    if isinstance(command, list):
        cast(list[str], command).append(queue)
        offered["queue"] = queue
