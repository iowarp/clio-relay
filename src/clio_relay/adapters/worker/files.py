"""File access on the site for the ``worker`` adapter, over the worker's link."""

from __future__ import annotations

import asyncio
import base64
import contextlib
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from clio_relay.jobs.file_rules import part_path
from clio_relay.jobs.handles import FileEntry
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.site.remote_fetch import GRANT_POLL_S, revoked_refusal

if TYPE_CHECKING:
    from clio_relay.adapters.worker.adapter import WorkerAdapter

_READ_CHUNK_BYTES = 4 * 1024 * 1024
# One 4 MiB read's whole-call deadline: a link slower than about 35 KB/s, or one
# that stops sending, fails the call here and the download asks for it again.
_READ_S = 120.0
# Hashing reads the whole file on the site's disk, which for many GB takes minutes.
_SUM_S = 900.0


class WorkerFileAccess:
    """File access on the site, over the worker's link."""

    def __init__(self, adapter: WorkerAdapter) -> None:
        self._adapter = adapter

    async def _call(self, op: str, body: dict[str, Any], timeout_s: float = 300) -> Any:
        return await self._adapter.call(f"/files/{op}", body, timeout_s=timeout_s)

    async def list(self, path: str) -> list[FileEntry]:
        reported = await self._call("list", {"path": path})
        return [FileEntry.model_validate(entry) for entry in reported]

    async def stat(self, path: str) -> FileEntry:
        return FileEntry.model_validate(await self._call("stat", {"path": path}))

    async def read(self, path: str, *, offset: int = 0, limit: int | None = None) -> bytes:
        chunks: list[bytes] = []
        position = max(0, offset)
        remaining = limit
        while remaining is None or remaining > 0:
            size = _READ_CHUNK_BYTES if remaining is None else min(remaining, _READ_CHUNK_BYTES)
            encoded = await self._call(
                "read", {"path": path, "offset": position, "limit": size}, timeout_s=_READ_S
            )
            chunk = base64.b64decode(encoded)
            chunks.append(chunk)
            position += len(chunk)
            if remaining is not None:
                remaining -= len(chunk)
            if len(chunk) < size:
                break
        return b"".join(chunks)

    async def write(
        self,
        path: str,
        data: bytes,
        *,
        overwrite: bool = False,
        offset: int = 0,
        final: bool = True,
    ) -> FileEntry:
        body: dict[str, Any] = {
            "path": path,
            "data": base64.b64encode(data).decode("ascii"),
            "overwrite": overwrite,
        }
        if offset == 0 and final:
            return FileEntry.model_validate(await self._call("write", body))
        # A separate op, so a site that predates chunks refuses it instead of
        # writing one chunk as the whole file.
        body.update(offset=offset, final=final)
        return FileEntry.model_validate(await self._call("write-chunk", body))

    async def delete(self, path: str, *, recursive: bool = False) -> None:
        await self._call("delete", {"path": path, "recursive": recursive})

    async def stage(self, data: bytes) -> str:
        digest = await self._call("stage", {"data": base64.b64encode(data).decode("ascii")})
        return str(digest)

    async def has(self, digest: str) -> bool:
        return bool(await self._call("has", {"digest": digest}))

    async def sha256(self, path: str) -> str | None:
        """Hash ``path`` on the site; ``None`` when the worker predates the op or cannot hash."""
        try:
            found = await self._call("sha256", {"path": path}, timeout_s=_SUM_S)
        except Refusal as refusal:
            if refusal.reason is RefusalReason.INVALID_ARGUMENTS and "unknown file operation" in (
                refusal.message
            ):
                return None
            raise
        return found if isinstance(found, str) and found else None

    async def pull_remote(
        self,
        *,
        url: str,
        path: str,
        overwrite: bool,
        auth_header: str | None = None,
        auth_host: str | None = None,
        grant_alive: Callable[[], bool] | None = None,
        grant_provider: str | None = None,
    ) -> dict[str, Any]:
        """Ask the site worker to pull ``url`` directly onto the site."""
        if grant_alive is not None and not grant_alive():
            raise revoked_refusal(grant_provider)
        body: dict[str, Any] = {
            "url": url,
            "path": path,
            "overwrite": overwrite,
            "auth_header": auth_header,
            "auth_host": auth_host,
            "grant_provider": grant_provider,
        }
        call_task = asyncio.create_task(self._call("fetch", body, timeout_s=_SUM_S))
        if grant_alive is None:
            result = await call_task
        else:

            async def _watch() -> None:
                while grant_alive():
                    await asyncio.sleep(GRANT_POLL_S)

            watch_task = asyncio.create_task(_watch())
            done, pending = await asyncio.wait(
                {call_task, watch_task}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            for task in pending:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            if watch_task in done and call_task not in done:
                with contextlib.suppress(Refusal, OSError):
                    await self.delete(part_path(path))
                raise revoked_refusal(grant_provider)
            result = await call_task
            if not grant_alive():
                with contextlib.suppress(Refusal, OSError):
                    await self.delete(path)
                with contextlib.suppress(Refusal, OSError):
                    await self.delete(part_path(path))
                raise revoked_refusal(grant_provider)
        if not isinstance(result, dict):
            raise Refusal(
                RefusalReason.UNREACHABLE, f"site worker returned invalid fetch result for {path}"
            )
        return cast(dict[str, Any], result)
