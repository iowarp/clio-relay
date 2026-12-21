"""Immutable one-file-per-record storage across local cache, shared team dir, and site files.

Layout:
- Local store & ``shared_dir``: ``<root>/v1/<site>/<package_slug>/<record_id>.json``
- Site-side shared store (via ``adapter.files()``):
  ``<records_dir>/v1/<package_slug>/<record_id>.json``

Every finalized run writes one uniquely named, immutable JSON file via atomic
rename. Concurrent swarms of tens to hundreds of agents across machines and
sites never contend on a shared lock or corrupt a shared index.
"""

from __future__ import annotations

import asyncio
import json
import logging
import posixpath
import re
from pathlib import Path
from typing import Literal

from pydantic import ValidationError

from clio_relay.jobs.handles import FileAccess
from clio_relay.jobs.records import write_json_atomic
from clio_relay.run_records.models import (
    RECORD_FORMAT_VERSION,
    RunRecord,
    package_slug,
    slug_for_package_name,
)

logger = logging.getLogger(__name__)

MAX_RECORD_BYTES = 512 * 1024
"""Safety cap for reading a single run-record JSON file."""

_SITE_SLUG_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _site_slug(site: str) -> str:
    cleaned = _SITE_SLUG_RE.sub("_", site.strip()).strip("._")
    return cleaned[:64] if cleaned else "unknown"


def _basename(path: str) -> str:
    return posixpath.basename(path.rstrip("/"))


def _local_record_path(root: Path, record: RunRecord) -> Path:
    return (
        root
        / RECORD_FORMAT_VERSION
        / _site_slug(record.site)
        / package_slug(record.problem.packages)
        / f"{record.record_id}.json"
    )


def _site_record_path(site_records_dir: str, record: RunRecord) -> str:
    return posixpath.join(
        site_records_dir.rstrip("/"),
        RECORD_FORMAT_VERSION,
        package_slug(record.problem.packages),
        f"{record.record_id}.json",
    )


def _read_local_dir(
    root: Path,
    *,
    source: Literal["local", "shared_dir"],
    site: str | None = None,
    package: str | None = None,
    max_scan: int = 400,
) -> list[RunRecord]:
    """Read immutable record files from ``root/v1/...``, newest filename first."""
    base = root / RECORD_FORMAT_VERSION
    if not base.is_dir():
        return []
    site_dirs = [base / _site_slug(site)] if site else [p for p in base.iterdir() if p.is_dir()]
    candidates: list[Path] = []
    exact_slug = slug_for_package_name(package) if package and "." in package else None
    for sdir in site_dirs:
        if not sdir.is_dir():
            continue
        if exact_slug and (sdir / exact_slug).is_dir():
            pkg_dirs = [sdir / exact_slug]
        else:
            pkg_dirs = [p for p in sdir.iterdir() if p.is_dir()]
        for pdir in pkg_dirs:
            for item in pdir.iterdir():
                if item.is_file() and item.suffix == ".json" and not item.name.startswith("."):
                    candidates.append(item)
    # Record filenames start with rr_<YYYYMMDDTHHMMSSZ>_..., so reverse name order is newest first.
    candidates.sort(key=lambda item: item.name, reverse=True)
    records: list[RunRecord] = []
    for path in candidates[:max_scan]:
        try:
            raw = path.read_bytes()
            if len(raw) > MAX_RECORD_BYTES:
                continue
            parsed = RunRecord.model_validate_json(raw)
        except (OSError, ValidationError, ValueError):
            logger.debug("skipping unreadable run record %s", path, exc_info=True)
            continue
        if parsed.provenance.source != source:
            parsed = parsed.model_copy(
                update={"provenance": parsed.provenance.model_copy(update={"source": source})}
            )
        records.append(parsed)
    return records


class RunRecordStore:
    """Manages local, optional shared_dir, and site-side immutable run records."""

    def __init__(self, local_root: Path) -> None:
        self.local_root = local_root

    def write_local(self, record: RunRecord, *, shared_dir: Path | None = None) -> Path:
        """Atomically persist ``record`` in local store and optional ``shared_dir``."""
        payload = record.model_dump(mode="json")
        local_path = _local_record_path(self.local_root, record)
        write_json_atomic(local_path, payload)
        if shared_dir is not None:
            try:
                shared_path = _local_record_path(shared_dir, record)
                if shared_path.resolve() != local_path.resolve():
                    write_json_atomic(shared_path, payload)
            except OSError:
                logger.warning(
                    "writing run record to shared_dir %s failed", shared_dir, exc_info=True
                )
        return local_path

    def has_local(self, site: str, pkg_bucket: str, record_id: str) -> bool:
        """Return whether ``record_id`` is already cached locally."""
        path = (
            self.local_root
            / RECORD_FORMAT_VERSION
            / _site_slug(site)
            / pkg_bucket
            / f"{record_id}.json"
        )
        return path.is_file()

    def list_local(
        self,
        *,
        shared_dir: Path | None = None,
        site: str | None = None,
        package: str | None = None,
        max_scan: int = 400,
    ) -> list[RunRecord]:
        """Read records from local store and optional ``shared_dir``, deduplicated by id."""
        found: dict[str, RunRecord] = {}
        for item in _read_local_dir(
            self.local_root, source="local", site=site, package=package, max_scan=max_scan
        ):
            found[item.record_id] = item
        if shared_dir is not None:
            for item in _read_local_dir(
                shared_dir, source="shared_dir", site=site, package=package, max_scan=max_scan
            ):
                found.setdefault(item.record_id, item)
        return list(found.values())

    async def publish_to_site(
        self,
        files: FileAccess,
        site_records_dir: str,
        record: RunRecord,
    ) -> str:
        """Write ``record`` to the site's shared records directory via ``FileAccess``."""
        remote_path = _site_record_path(site_records_dir, record)
        stored = record.model_copy(
            update={
                "provenance": record.provenance.model_copy(
                    update={"site_records_dir": site_records_dir}
                )
            }
        )
        data = (json.dumps(stored.model_dump(mode="json"), indent=2, sort_keys=True) + "\n").encode(
            "utf-8"
        )
        await files.write(remote_path, data, overwrite=True)
        return remote_path

    async def sync_from_site(
        self,
        files: FileAccess,
        site_id: str,
        site_records_dir: str,
        *,
        package: str | None = None,
        max_fetch: int = 40,
        cache_locally: bool = True,
    ) -> list[RunRecord]:
        """Fetch peer records from ``site_records_dir`` via ``FileAccess``.

        Only records not already cached locally are transferred over the wire,
        and newly fetched records are cached locally for future lookups.
        """
        v1_dir = posixpath.join(site_records_dir.rstrip("/"), RECORD_FORMAT_VERSION)
        exact_slug = slug_for_package_name(package) if package and "." in package else None
        buckets: list[str] = []
        if exact_slug:
            buckets = [exact_slug]
        else:
            try:
                entries = await files.list(v1_dir)
            except Exception:
                return []
            buckets = [_basename(item.path) for item in entries if item.kind == "dir"]
            if package:
                needle = package.strip().lower()
                narrowed = [b for b in buckets if needle in b.lower()]
                if narrowed:
                    buckets = narrowed

        remote_files: list[tuple[str, str, str]] = []
        for bucket in buckets:
            bucket_dir = posixpath.join(v1_dir, bucket)
            try:
                items = await files.list(bucket_dir)
            except Exception:
                continue
            for item in items:
                name = _basename(item.path)
                if item.kind != "file" or not name.endswith(".json") or name.startswith("."):
                    continue
                if item.size is not None and item.size > MAX_RECORD_BYTES:
                    continue
                remote_files.append((name, bucket, posixpath.join(bucket_dir, name)))

        # Newest record ids first.
        remote_files.sort(key=lambda entry: entry[0], reverse=True)
        to_fetch: list[tuple[str, str]] = []
        for name, bucket, full_path in remote_files:
            record_id = name.removesuffix(".json")
            if self.has_local(site_id, bucket, record_id):
                continue
            to_fetch.append((record_id, full_path))
            if len(to_fetch) >= max_fetch:
                break

        if not to_fetch:
            return []

        sem = asyncio.Semaphore(6)

        async def _fetch_one(full_path: str) -> RunRecord | None:
            async with sem:
                try:
                    raw = await files.read(full_path, offset=0, limit=MAX_RECORD_BYTES)
                    parsed = RunRecord.model_validate_json(raw)
                except Exception:
                    logger.debug(
                        "skipping unreadable remote run record %s", full_path, exc_info=True
                    )
                    return None
                parsed = parsed.model_copy(
                    update={
                        "provenance": parsed.provenance.model_copy(
                            update={"source": "site_shared", "site_records_dir": site_records_dir}
                        )
                    }
                )
                if cache_locally:
                    try:
                        self.write_local(parsed)
                    except OSError:
                        logger.debug(
                            "caching peer run record %s failed", parsed.record_id, exc_info=True
                        )
                return parsed

        fetched = await asyncio.gather(*(_fetch_one(path) for _rid, path in to_fetch))
        return [item for item in fetched if item is not None]
