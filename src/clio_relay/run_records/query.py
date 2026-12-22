"""Read-only lookup of past run records across local cache, shared dir, and site files.

Returns typed ``clio-relay.run-record.v1`` evidence with per-source provenance.
Applies only the caller's explicit structural filters (site, package, executable,
state, pilot, limit) — never hardcoded problem-matching heuristics. When run-record
memory is turned off, offers nothing and reads nothing.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from clio_relay.run_records.models import RunRecord
from clio_relay.run_records.settings import resolve_site_records_dir
from clio_relay.sites.models import SiteEntry

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

_SITE_SYNC_TIMEOUT_S = 10.0


def _matches_filters(
    record: RunRecord,
    *,
    site: str | None,
    package: str | None,
    executable: str | None,
    state: str | None,
    pilot: bool | None,
) -> bool:
    if site and record.site != site:
        return False
    if package:
        needle = package.strip().lower()
        pkg_names = [p.name.lower() for p in record.problem.packages]
        if not any(needle == name or needle in name for name in pkg_names):
            return False
    if executable:
        exe = (record.problem.executable or "").lower()
        if executable.strip().lower() not in exe:
            return False
    if state and record.outcome.state != state:
        return False
    return not (pilot is not None and record.pilot is not pilot)


async def _sync_one_site(
    service: RelayService,
    entry: SiteEntry,
    site_records_dir: str,
    *,
    package: str | None,
) -> tuple[list[RunRecord], dict[str, Any]]:
    source_info: dict[str, Any] = {
        "source": "site_shared",
        "site": entry.id,
        "path": site_records_dir,
    }
    try:
        adapter = service.adapter_for(entry, "files")
    except Exception as exc:
        source_info["status"] = "unavailable"
        source_info["reason"] = str(exc)
        return [], source_info

    try:
        files = await asyncio.wait_for(adapter.files(), timeout=_SITE_SYNC_TIMEOUT_S)
        fetched = await asyncio.wait_for(
            service.run_records.sync_from_site(files, entry.id, site_records_dir, package=package),
            timeout=_SITE_SYNC_TIMEOUT_S,
        )
        source_info["status"] = "ok"
        source_info["fetched"] = len(fetched)
        return fetched, source_info
    except Exception as exc:
        logger.debug("syncing run records from site %s failed: %s", entry.id, exc)
        source_info["status"] = "unavailable"
        source_info["reason"] = str(exc)
        return [], source_info


async def query_run_records(
    service: RelayService,
    *,
    site: str | None = None,
    package: str | None = None,
    executable: str | None = None,
    state: str | None = None,
    pilot: bool | None = None,
    include_site_shared: bool = True,
    limit: int = 20,
) -> dict[str, Any]:
    """Return past run records matching the caller's explicit structural filters."""
    settings = service.run_record_settings.effective()
    if not settings.enabled:
        return {
            "enabled": False,
            "total_matched": 0,
            "returned": 0,
            "records": [],
            "sources": [],
            "note": "Run-record memory is turned off; nothing is recorded or offered.",
            "settings": settings.model_dump(mode="json"),
        }

    clamped_limit = max(1, min(limit, 100))
    sources: list[dict[str, Any]] = [
        {"source": "local", "path": str(service.run_records.local_root), "status": "ok"}
    ]
    shared_path = settings.shared_path()
    if shared_path is not None:
        sources.append(
            {
                "source": "shared_dir",
                "path": str(shared_path),
                "status": "ok" if shared_path.exists() else "empty",
            }
        )

    by_id: dict[str, RunRecord] = {}
    if include_site_shared and settings.site_sharing:
        target_sites: list[SiteEntry] = []
        if site:
            try:
                target_sites = [service.site(site)]
            except Exception:
                target_sites = []
        else:
            target_sites = service.sites.list()

        sync_tasks: list[asyncio.Future[tuple[list[RunRecord], dict[str, Any]]]] = []
        for entry in target_sites:
            try:
                site_dir = resolve_site_records_dir(entry.records_dir, settings)
            except Exception as exc:
                sources.append(
                    {
                        "source": "site_shared",
                        "site": entry.id,
                        "status": "invalid_config",
                        "reason": str(exc),
                    }
                )
                continue
            sync_tasks.append(
                asyncio.ensure_future(_sync_one_site(service, entry, site_dir, package=package))
            )
        if sync_tasks:
            results = await asyncio.gather(*sync_tasks)
            for fetched, src_info in results:
                sources.append(src_info)
                for rec in fetched:
                    by_id[rec.record_id] = rec

    for rec in service.run_records.list_local(shared_dir=shared_path, site=site, package=package):
        by_id.setdefault(rec.record_id, rec)

    matched = [
        rec
        for rec in by_id.values()
        if _matches_filters(
            rec,
            site=site,
            package=package,
            executable=executable,
            state=state,
            pilot=pilot,
        )
    ]
    matched.sort(key=lambda rec: rec.when, reverse=True)
    selected = matched[:clamped_limit]

    return {
        "enabled": True,
        "total_matched": len(matched),
        "returned": len(selected),
        "records": [rec.model_dump(mode="json") for rec in selected],
        "sources": sources,
        "settings": settings.model_dump(mode="json"),
    }
