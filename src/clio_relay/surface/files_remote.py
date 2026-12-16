"""Remote-source staging for the ``files`` verb (``op="fetch"``).

Moves a remote resource (a Globus collection path, an HTTPS URL, or an NDP
resource) directly onto a compute site without passing file bytes through the
relay host:

- When ``source.provider == "globus"`` and the site's facts/resource graph (or
  adapter config) report a Globus collection, relay submits a Globus third-party
  transfer straight from the source collection to the site's collection.
- Otherwise (site has no known Globus collection in its resource graph, or the
  source is HTTPS or NDP), the site pulls the bytes directly over HTTPS using
  the adapter's :class:`~clio_relay.site.remote_fetch.RemoteFilePull` path.

Grants come strictly from relay's own grant path (``CLIO_RELAY_GRANT_FILE_*`` /
identities) and are checked continuously while the transfer runs. Revoking the
grant aborts the transfer (cancels the Globus task or terminates the site pull
and removes ``.relay-part``) and fails closed.
"""

from __future__ import annotations

import asyncio
import contextlib
import posixpath
import re
from collections.abc import Callable, Mapping
from typing import Any, Literal, cast
from urllib.parse import quote, urlparse

import httpx
from pydantic import BaseModel, ConfigDict, Field

from clio_relay import identity as relay_identity
from clio_relay.adapters.base import Adapter
from clio_relay.adapters.globus.transfer import INSTALL_HINT, MAX_FAULTS
from clio_relay.identity import Identities
from clio_relay.jobs.handles import FileAccess
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.site.remote_fetch import (
    GRANT_POLL_S,
    RemoteFilePull,
    revoked_refusal,
    validate_remote_url,
)
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import describing
from clio_relay.surface.files_transfer import Progress
from clio_relay.surface.service import RelayService

GLOBUS_TRANSFER_SERVER = "transfer.api.globus.org"
GLOBUS_TRANSFER_API = "https://transfer.api.globus.org/v0.10"
DEFAULT_NDP_CATALOG_URL = "https://nationaldataplatform.org/api/3/action"
_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_NDP_TRUSTED_SUFFIXES = (".nationaldataplatform.org", ".sdsc.edu")
_NDP_TRUSTED_EXACT = frozenset({"nationaldataplatform.org"})


class RemoteSource(BaseModel):
    """A remote source for ``files(op="fetch")``."""

    model_config = ConfigDict(extra="forbid")

    provider: Literal["globus", "https", "ndp"] = Field(
        description="Remote provider: 'globus', 'https', or 'ndp'"
    )
    collection: str | None = Field(
        default=None, description="Globus source collection UUID (when provider='globus')"
    )
    path: str | None = Field(
        default=None,
        description="Path inside the Globus source collection (when provider='globus')",
    )
    https_url: str | None = Field(
        default=None,
        description="Optional pre-resolved HTTPS URL for a Globus collection file",
    )
    url: str | None = Field(
        default=None, description="Remote HTTP(S) URL (for provider='https' or 'ndp')"
    )
    resource_id: str | None = Field(
        default=None,
        description="Optional NDP CKAN resource id (resolved via catalog_url when url is omitted)",
    )
    catalog_url: str | None = Field(
        default=None,
        description="Optional NDP CKAN action API base URL",
    )
    resource_server: str | None = Field(
        default=None,
        description="Optional OAuth resource server for grant lookup (e.g. Globus collection UUID)",
    )


def _uuid_or_none(value: object) -> str | None:
    if isinstance(value, str):
        stripped = value.strip()
        if _UUID_RE.match(stripped):
            return stripped
    return None


def _extract_collection_from_mapping(mapping: Mapping[str, Any]) -> str | None:
    """Look for an explicit Globus collection UUID in a site/resource-graph mapping."""
    for key in ("globus_collection", "globus_collection_id", "collection_id", "collection"):
        found = _uuid_or_none(mapping.get(key))
        if found is not None:
            return found
    for nested_key in ("globus", "storage", "transfer", "facts", "confirmed", "data"):
        nested = mapping.get(nested_key)
        if isinstance(nested, Mapping):
            found = _extract_collection_from_mapping(cast(Mapping[str, Any], nested))
            if found is not None:
                return found
    return None


async def site_globus_collection(
    service: RelayService, entry: SiteEntry, adapter: Adapter
) -> tuple[str | None, str]:
    """Discover a site's Globus collection strictly from config or resource-graph facts.

    Returns ``(collection_uuid, origin)`` where ``origin`` is one of
    ``"adapter_config"``, ``"site_alternative"``, ``"resource_graph"``, or
    ``"unknown"``. Never infers or hardcodes any site's collection.
    """
    adapter_cfg = getattr(adapter, "config", None)
    direct = _uuid_or_none(getattr(adapter_cfg, "collection", None))
    if direct is not None:
        return direct, "adapter_config"
    for alt_adapter, alt_cfg in entry.alternatives.items():
        if alt_adapter == "globus":
            found = _uuid_or_none(alt_cfg.get("collection"))
            if found is not None:
                return found, "site_alternative"
    try:
        info_part: dict[str, Any] = await describing.site_info(service, entry)
    except Exception:  # noqa: BLE001 - missing describe facts stays explicitly unknown
        info_part = {}
    info: object = info_part.get("info")
    facts: object = (
        cast(Mapping[str, Any], info).get("facts") if isinstance(info, Mapping) else None
    )
    if isinstance(facts, Mapping):
        facts_map = cast(Mapping[str, Any], facts)
        graph: object = facts_map.get("resource_graph")
        if isinstance(graph, Mapping):
            found = _extract_collection_from_mapping(cast(Mapping[str, Any], graph))
            if found is not None:
                return found, "resource_graph"
        found = _extract_collection_from_mapping(facts_map)
        if found is not None:
            return found, "site_facts"
    return None, "unknown"


def _identities(service: RelayService) -> Identities:
    provider: Any = getattr(service.ask_provider, "identities", None)
    if callable(provider):
        with contextlib.suppress(Exception):
            found = provider()
            if isinstance(found, Identities):
                return found
    return relay_identity.shared()


def _grant_alive_checker(
    service: RelayService, provider: str, resource_server: str | None = None
) -> Callable[[], bool]:
    """Return a live synchronous check against relay's grant files for ``provider``."""
    grants = _identities(service).context.grants

    def _alive() -> bool:
        return grants.token(provider, resource_server) is not None

    return _alive


async def _require_token(
    service: RelayService, provider: str, resource_server: str | None = None
) -> str:
    identity_provider = _identities(service).get(provider)
    if identity_provider is None:
        raise Refusal(
            RefusalReason.INVALID_CONFIG,
            f"identity provider {provider!r} is not available in relay",
            provider=provider,
        )
    token = await identity_provider.token(resource_server)
    secret = token.access_token.get_secret_value() if token is not None else ""
    if not secret:
        label = "NDP" if provider == "ndp" else provider.title()
        raise Refusal(
            RefusalReason.NEEDS_SIGN_IN,
            f"Sign in to {label} so relay receives a live {provider} grant "
            "before fetching remote data",
            provider=provider,
        )
    return secret


def _is_trusted_ndp_host(host: str, catalog_url: str | None) -> bool:
    lowered = host.lower()
    if lowered in _NDP_TRUSTED_EXACT or any(
        lowered.endswith(suffix) for suffix in _NDP_TRUSTED_SUFFIXES
    ):
        return True
    if catalog_url:
        cat_host = (urlparse(catalog_url).hostname or "").lower()
        if cat_host and lowered == cat_host:
            return True
    return False


async def _resolve_globus_https_url(
    transfer_token: str, collection: str, collection_path: str
) -> str:
    """Resolve a Globus collection's GCSv5 ``https_server`` via Globus Transfer API."""
    endpoint_url = f"{GLOBUS_TRANSFER_API}/endpoint/{quote(collection, safe='')}"
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.get(
                endpoint_url, headers={"Authorization": f"Bearer {transfer_token}"}
            )
    except httpx.HTTPError as exc:
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"Could not inspect Globus collection {collection}: {exc}",
            provider="globus",
            collection=collection,
        ) from exc
    if response.status_code in {401, 403}:
        raise Refusal(
            RefusalReason.NEEDS_SIGN_IN,
            f"Globus Transfer refused credentials while inspecting collection {collection}",
            provider="globus",
            collection=collection,
        )
    if response.status_code == 404:
        raise Refusal(
            RefusalReason.PATH_NOT_FOUND,
            f"Globus collection {collection} was not found",
            collection=collection,
        )
    if response.status_code >= 400:
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"Globus Transfer returned HTTP {response.status_code} for collection {collection}",
            collection=collection,
        )
    payload: object = response.json()
    https_server: object = (
        cast(dict[str, Any], payload).get("https_server") if isinstance(payload, dict) else None
    )
    if not isinstance(https_server, str) or not https_server.strip():
        raise Refusal(
            RefusalReason.POLICY_REFUSED,
            f"Globus collection {collection} exposes no HTTPS server, and the destination "
            "site has no Globus collection in its resource graph",
            collection=collection,
        )
    normalized = posixpath.normpath("/" + collection_path.lstrip("/"))
    encoded_path = quote(normalized, safe="/")
    return f"{https_server.rstrip('/')}{encoded_path}"


async def _resolve_ndp_resource_url(
    ndp_token: str, resource_id: str, catalog_url: str | None
) -> str:
    """Resolve an NDP CKAN resource id to its download URL."""
    base = (catalog_url or DEFAULT_NDP_CATALOG_URL).rstrip("/")
    api_url = f"{base}/resource_show"
    headers = {"Authorization": f"Bearer {ndp_token}"}
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.get(api_url, params={"id": resource_id}, headers=headers)
    except httpx.HTTPError as exc:
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"Could not resolve NDP resource {resource_id}: {exc}",
            provider="ndp",
            resource_id=resource_id,
        ) from exc
    if response.status_code in {401, 403}:
        raise Refusal(
            RefusalReason.NEEDS_SIGN_IN,
            f"NDP catalog refused credentials while resolving resource {resource_id}",
            provider="ndp",
            resource_id=resource_id,
        )
    if response.status_code >= 400:
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"NDP catalog returned HTTP {response.status_code} for resource {resource_id}",
            provider="ndp",
            resource_id=resource_id,
        )
    payload: object = response.json()
    result: object = (
        cast(dict[str, Any], payload).get("result") if isinstance(payload, dict) else None
    )
    url: object = cast(dict[str, Any], result).get("url") if isinstance(result, dict) else None
    if not isinstance(url, str) or not url.strip():
        raise Refusal(
            RefusalReason.PATH_NOT_FOUND,
            f"NDP resource {resource_id} has no downloadable URL",
            resource_id=resource_id,
        )
    return url.strip()


async def _globus_third_party_transfer(
    *,
    transfer_token: str,
    source_collection: str,
    source_path: str,
    dest_collection: str,
    dest_path: str,
    grant_alive: Callable[[], bool],
    progress: Progress | None = None,
) -> dict[str, Any]:
    """Run a Globus third-party transfer directly between two collections."""
    try:
        import globus_sdk
    except ImportError as exc:
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"Globus third-party transfer requires the Globus SDK; {INSTALL_HINT}",
        ) from exc

    if not grant_alive():
        raise revoked_refusal("globus")

    tc: Any = globus_sdk.TransferClient(authorizer=globus_sdk.AccessTokenAuthorizer(transfer_token))
    src = "/" + source_path.lstrip("/")
    dst = dest_path if dest_path.startswith("/") else "/~/" + dest_path.lstrip("~/")
    data = globus_sdk.TransferData(
        source_endpoint=source_collection,
        destination_endpoint=dest_collection,
        label="clio-relay files fetch",
        preserve_timestamp=True,
        verify_checksum=True,
    )
    data.add_item(src, dst)
    try:
        submitted: Any = await asyncio.to_thread(tc.submit_transfer, data)
    except Exception as exc:
        status = getattr(exc, "http_status", None)
        if status in (401, 403):
            raise Refusal(
                RefusalReason.NEEDS_SIGN_IN,
                f"Globus Transfer refused credentials: {exc}",
                provider="globus",
            ) from exc
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"Globus Transfer submission failed: {exc}",
        ) from exc

    task_id = str(submitted["task_id"])
    while True:
        if not grant_alive():
            with contextlib.suppress(Exception):
                await asyncio.to_thread(tc.cancel_task, task_id)
            raise revoked_refusal("globus", task_id=task_id)
        try:
            task: Any = await asyncio.to_thread(tc.get_task, task_id)
        except Exception as exc:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"Globus Transfer status check failed for {task_id}: {exc}",
                task_id=task_id,
            ) from exc
        status = str(task.get("status", ""))
        moved_bytes = int(task.get("bytes_transferred") or 0)
        if progress is not None and moved_bytes:
            await progress(moved_bytes, None)
        if status == "SUCCEEDED":
            return {
                "path": dst,
                "size": moved_bytes,
                "sha256": None,
                "verified": "globus_checksum",
                "task_id": task_id,
                "route": "globus_third_party",
                "site_collection": dest_collection,
                "source_provider": "globus",
                "source_collection": source_collection,
                "source_path": src,
            }
        if status == "FAILED":
            reason = task.get("fatal_error") or task.get("nice_status") or "failed"
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"Globus Transfer task {task_id} failed: {reason}",
                task_id=task_id,
            )
        faults = int(task.get("faults") or 0)
        if faults >= MAX_FAULTS:
            await asyncio.to_thread(tc.cancel_task, task_id)
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"Globus Transfer task {task_id} stalled after {faults} faults; cancelled",
                task_id=task_id,
            )
        await asyncio.sleep(GRANT_POLL_S * 3)


async def fetch_remote(
    service: RelayService,
    entry: SiteEntry,
    adapter: Adapter,
    access: FileAccess,
    *,
    path: str,
    source: RemoteSource,
    overwrite: bool,
    progress: Progress | None = None,
) -> tuple[dict[str, Any], str]:
    """Fetch a remote source directly onto ``entry`` at ``path``."""
    site_collection, collection_origin = await site_globus_collection(service, entry, adapter)

    if source.provider == "globus":
        if not source.collection:
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                "source.collection is required when source.provider is 'globus'",
            )
        if not source.path and not source.https_url:
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                "source.path (or source.https_url) is required when source.provider is 'globus'",
            )
        transfer_token = await _require_token(service, "globus", GLOBUS_TRANSFER_SERVER)
        grant_alive = _grant_alive_checker(service, "globus", GLOBUS_TRANSFER_SERVER)

        if site_collection is not None and source.path:
            moved = await _globus_third_party_transfer(
                transfer_token=transfer_token,
                source_collection=source.collection,
                source_path=source.path,
                dest_collection=site_collection,
                dest_path=path,
                grant_alive=grant_alive,
                progress=progress,
            )
            moved["site_collection_status"] = collection_origin
            src_rel = source.path.lstrip("/")
            text = (
                f"fetched globus://{source.collection}/{src_rel} to {moved['path']} "
                f"via Globus third-party transfer (task {moved['task_id']}, "
                f"{moved['size']} bytes)"
            )
            return moved, text

        if not isinstance(access, RemoteFilePull):
            raise Refusal(
                RefusalReason.POLICY_REFUSED,
                f"site {entry.id!r} has no Globus collection in its resource graph and its "
                f"{adapter.name!r} adapter cannot pull remote HTTPS directly",
                site=entry.id,
                site_collection_status=collection_origin,
            )
        url = (
            validate_remote_url(source.https_url)
            if source.https_url
            else await _resolve_globus_https_url(
                transfer_token, source.collection, source.path or "/"
            )
        )
        https_server_host = (urlparse(url).hostname or "").lower()
        collection_rs = source.resource_server or source.collection
        collection_token = _identities(service).context.grants.token("globus", collection_rs)
        collection_secret = (
            collection_token.access_token.get_secret_value() if collection_token is not None else ""
        )
        auth_header = f"Bearer {collection_secret}" if collection_secret else None
        pulled = await access.pull_remote(
            url=url,
            path=path,
            overwrite=overwrite,
            auth_header=auth_header,
            auth_host=https_server_host if auth_header else None,
            grant_alive=grant_alive,
            grant_provider="globus",
        )
        pulled.update(
            {
                "route": "direct_site_pull",
                "site_collection": None,
                "site_collection_status": collection_origin,
                "source_provider": "globus",
                "source_collection": source.collection,
                "source_path": source.path,
            }
        )
        text = (
            f"fetched {url} directly onto {entry.id} at {pulled['path']}: "
            f"{pulled['size']} bytes, SHA-256 {pulled['sha256']} (site pull; "
            f"site Globus collection: {collection_origin})"
        )
        return pulled, text

    if not isinstance(access, RemoteFilePull):
        raise Refusal(
            RefusalReason.POLICY_REFUSED,
            f"site {entry.id!r} adapter {adapter.name!r} cannot pull remote {source.provider} "
            "URLs directly",
            site=entry.id,
            provider=source.provider,
        )

    if source.provider == "ndp":
        ndp_token = await _require_token(service, "ndp", source.resource_server)
        grant_alive = _grant_alive_checker(service, "ndp", source.resource_server)
        if source.url:
            url = validate_remote_url(source.url)
        elif source.resource_id:
            url = validate_remote_url(
                await _resolve_ndp_resource_url(ndp_token, source.resource_id, source.catalog_url)
            )
        else:
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                "source.url or source.resource_id is required when source.provider is 'ndp'",
            )
        host = (urlparse(url).hostname or "").lower()
        attach_auth = _is_trusted_ndp_host(host, source.catalog_url)
        pulled = await access.pull_remote(
            url=url,
            path=path,
            overwrite=overwrite,
            auth_header=f"Bearer {ndp_token}" if attach_auth else None,
            auth_host=host if attach_auth else None,
            grant_alive=grant_alive,
            grant_provider="ndp",
        )
        pulled.update(
            {
                "route": "direct_site_pull",
                "site_collection": site_collection,
                "site_collection_status": collection_origin,
                "source_provider": "ndp",
                "source_url": url,
                "source_resource_id": source.resource_id,
            }
        )
        text = (
            f"fetched NDP resource directly onto {entry.id} at {pulled['path']}: "
            f"{pulled['size']} bytes, SHA-256 {pulled['sha256']}"
        )
        return pulled, text

    # source.provider == "https"
    if not source.url:
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            "source.url is required when source.provider is 'https'",
        )
    url = validate_remote_url(source.url)
    pulled = await access.pull_remote(
        url=url,
        path=path,
        overwrite=overwrite,
    )
    pulled.update(
        {
            "route": "direct_site_pull",
            "site_collection": site_collection,
            "site_collection_status": collection_origin,
            "source_provider": "https",
            "source_url": url,
        }
    )
    text = (
        f"fetched {url} directly onto {entry.id} at {pulled['path']}: "
        f"{pulled['size']} bytes, SHA-256 {pulled['sha256']}"
    )
    return pulled, text
