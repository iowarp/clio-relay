"""The ``files`` verb: small files inline, any file by its local path.

On a guarded site a delete or a replace asks the person first: in the call
when the client can show a form, else as a ``needs_approval`` refusal.
"""

from __future__ import annotations

import base64
import json
import logging
import time
from dataclasses import dataclass
from typing import Any

import mcp_types
from fastmcp import Context
from fastmcp.tools import InputRequiredToolResult, ToolResult

from clio_relay import site_writes
from clio_relay.adapters.hooks import Ask, ask_detail
from clio_relay.jobs.file_rules import CHUNK_BYTES, part_path
from clio_relay.jobs.handles import FileAccess, FileEntry
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.sites.models import SiteEntry
from clio_relay.surface.elicit import (
    answer_response,
    elicit_inline,
    elicitation_modes,
    input_required,
    modern,
    reads_ask_meta,
    refusal_result,
)
from clio_relay.surface.files_approval import (
    FILES_KIND,
    NeedsPerson,
    approval_action,
    approve,
    used,
)
from clio_relay.surface.files_remote import RemoteSource, fetch_remote
from clio_relay.surface.files_transfer import Progress, download, upload
from clio_relay.surface.service import RelayService

MAX_INLINE_BYTES = CHUNK_BYTES

logger = logging.getLogger(__name__)


def _need(value: str | None, name: str) -> str:
    if not value:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, f"this op needs {name}")
    return value


def _payload(content: str | None, content_base64: str | None) -> bytes:
    if (content is None) == (content_base64 is None):
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS, "give exactly one of content or content_base64"
        )
    if content is not None:
        data = content.encode("utf-8")
    else:
        try:
            data = base64.b64decode(content_base64 or "", validate=True)
        except ValueError as exc:
            raise Refusal(RefusalReason.INVALID_ARGUMENTS, "content_base64 is not base64") from exc
    if len(data) > MAX_INLINE_BYTES:
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            f"inline content is limited to {MAX_INLINE_BYTES} bytes; move a larger file "
            "with op upload and its local_path",
        )
    return data


@dataclass(frozen=True)
class FilesArgs:
    """The ``files`` tool's arguments."""

    op: str
    path: str | None = None
    content: str | None = None
    content_base64: str | None = None
    offset: int = 0
    limit: int | None = None
    overwrite: bool = False
    final: bool = True
    recursive: bool = False
    local_path: str | None = None
    source: RemoteSource | None = None


async def files_call(
    service: RelayService, site: str, args: FilesArgs, progress: Progress | None = None
) -> tuple[dict[str, Any], str]:
    """Do one files op and return its structured result and text. Refuses on error."""
    if args.path and args.path.startswith("relay://"):
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            "relay:// names an MCP resource, not a file on the site; describe(site=...) "
            "returns the site's guide as skill.text",
            path=args.path,
        )
    entry = service.site(site)
    adapter = service.adapter_for(entry, "files")
    access = await adapter.files()
    approved = await _approved(service, entry, access, args)
    replaced = await _replaces(access, args)
    deleting = await _deleting(service, site, access, args)
    try:
        if args.op == "fetch":
            if args.source is None:
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "fetch needs source")
            structured, text = await fetch_remote(
                service,
                entry,
                adapter,
                access,
                path=_need(args.path, "path"),
                source=args.source,
                overwrite=args.overwrite,
                progress=progress,
            )
        else:
            structured, text = await _dispatch(access, args, progress)
    except Exception:
        if args.op in {"upload", "fetch"} and args.path:
            await _left_part(service, site, access, args.path)
        raise
    _note(service, site, args, structured, replaced, deleting)
    if approved is not None and (args.op == "delete" or args.final):
        used(service, approved)
    return structured, text


async def _existing(access: FileAccess, path: str) -> str | None:
    """The site's absolute path for ``path`` when something is there, else None."""
    try:
        return (await access.stat(path)).path
    except Refusal as refusal:
        if refusal.reason is RefusalReason.PATH_NOT_FOUND:
            return None
        raise


async def _replaces(access: FileAccess, args: FilesArgs) -> str | None:
    """The file an overwrite would replace: relay records only what it made."""
    whole = args.op in {"upload", "fetch"} or (args.op == "write" and args.final)
    if not (whole and args.overwrite and args.path):
        return None
    return await _existing(access, args.path)


async def _deleting(
    service: RelayService, site: str, access: FileAccess, args: FilesArgs
) -> str | None:
    """The site's path a delete removes, when relay's record of the site has files."""
    if args.op != "delete" or not args.path:
        return None
    if not site_writes.ledger_path(service.paths.state_dir, site).exists():
        return None
    return await _existing(access, args.path)


async def _left_part(service: RelayService, site: str, access: FileAccess, path: str) -> None:
    """Record the part file an upload cut short left, so a site clean finds it."""
    try:
        found = await access.stat(part_path(path))
        site_writes.record(service.paths.state_dir, site, found.path, found.size)
    except (Refusal, OSError):
        logger.info("no part file of %s to record", path, exc_info=True)


def _note(
    service: RelayService,
    site: str,
    args: FilesArgs,
    structured: dict[str, Any],
    replaced: str | None,
    deleting: str | None,
) -> None:
    """Keep relay's record of what it wrote on the site (:mod:`clio_relay.site_writes`)."""
    state_dir = service.paths.state_dir
    try:
        if args.op == "delete" and deleting:
            site_writes.forget(state_dir, site, [deleting])
        elif args.op == "write" and not args.final:
            site_writes.record(state_dir, site, str(structured["path"]), structured.get("size"))
        elif args.op in {"write", "upload", "fetch"}:
            path = str(structured["path"])
            ours = replaced is None or replaced in site_writes.written(state_dir, site)
            site_writes.finished(state_dir, site, path, structured.get("size"), record_it=ours)
    except OSError:
        logger.warning("recording relay's write on %s", site, exc_info=True)


async def _approved(
    service: RelayService, entry: SiteEntry, access: FileAccess, args: FilesArgs
) -> Ask | None:
    """On a guarded site, the person's yes this op needs, or None when it needs none."""
    if args.op not in {"delete", "write", "upload", "fetch"} or not args.path:
        return None
    whole = args.op in {"upload", "fetch"}
    action = await approval_action(
        entry,
        access,
        "write" if whole else args.op,
        args.path,
        overwrite=args.overwrite,
        offset=0 if whole else args.offset,
        final=True if whole else args.final,
        recursive=args.recursive,
    )
    if action is None:
        return None
    return await approve(service, entry, args.op, args.path, action, recursive=args.recursive)


def _list_line(item: FileEntry) -> str:
    line = f"{item.kind[0]} {item.size or 0:>12} {item.path}"
    if item.kind in ("broken_link", "unreadable"):
        return f"{line} ({item.kind.replace('_', ' ')})"
    return line


async def _dispatch(
    access: FileAccess, args: FilesArgs, progress: Progress | None = None
) -> tuple[dict[str, Any], str]:
    op, path, offset = args.op, args.path, args.offset
    structured: dict[str, Any]
    if op == "list":
        listing = await access.list(path or "")
        structured = {"entries": [item.model_dump(mode="json") for item in listing]}
        text = "\n".join(_list_line(item) for item in listing)
    elif op == "stat":
        stat = await access.stat(_need(path, "path"))
        structured = stat.model_dump(mode="json")
        text = json.dumps(structured, indent=2, sort_keys=True, default=str)
    elif op == "read":
        cap = min(args.limit or MAX_INLINE_BYTES, MAX_INLINE_BYTES)
        data = await access.read(_need(path, "path"), offset=offset, limit=cap)
        structured = {"path": path, "offset": offset, "size": len(data)}
        try:
            text = data.decode("utf-8")
            structured["text"] = text
        except UnicodeDecodeError:
            structured["content_base64"] = base64.b64encode(data).decode("ascii")
            text = (
                f"{len(data)} bytes of binary data, in structuredContent.content_base64. "
                "To save a file on this machine, use op download with local_path instead"
            )
    elif op == "write":
        data = _payload(args.content, args.content_base64)
        written = await access.write(
            _need(path, "path"), data, overwrite=args.overwrite, offset=offset, final=args.final
        )
        structured = written.model_dump(mode="json")
        if args.final:
            text = f"wrote {written.size} bytes to {written.path}"
        else:
            structured["resume_at"] = written.size
            text = (
                f"{written.path} holds {written.size} bytes; send the next chunk at offset "
                f"{written.size}, and the last one with final"
            )
    elif op == "stage":
        data = _payload(args.content, args.content_base64)
        staged = await access.stage(data)
        structured = {"sha256": staged, "size": len(data)}
        text = f"staged {len(data)} bytes as {staged}"
    elif op in {"upload", "download"}:
        return await _transfer(access, args, progress)
    elif op == "delete":
        target = _need(path, "path")
        await access.delete(target, recursive=args.recursive)
        structured = {"path": target, "deleted": True}
        text = f"deleted {target}"
    else:
        raise Refusal(
            RefusalReason.VERB_NOT_IMPLEMENTED, f"files op {op!r} is not available yet", op=op
        )
    return structured, text


async def _transfer(
    access: FileAccess, args: FilesArgs, progress: Progress | None = None
) -> tuple[dict[str, Any], str]:
    path = _need(args.path, "path")
    if args.op == "upload":
        moved = await upload(
            access, args.local_path, path, overwrite=args.overwrite, progress=progress
        )
        text = f"uploaded {moved['local_path']} to {moved['path']}"
    else:
        moved = await download(
            access, path, args.local_path, overwrite=args.overwrite, progress=progress
        )
        text = f"downloaded {moved['path']} to {moved['local_path']}"
        if moved.get("resumed_at"):
            text += f", resumed at byte {moved['resumed_at']}"
    text += f": {moved['size']} bytes, SHA-256 {moved['sha256']} (checked: {moved['verified']})"
    return moved, text


_PROGRESS_EVERY_S = 5.0


def _moved(ctx: Context) -> Progress:
    """Report a transfer's bytes as MCP progress, at most every few seconds.

    A client that sent a progress token shows how far a long upload or
    download got; a report that cannot be sent never stops the transfer.
    """
    last = [0.0]

    async def report(done: int, total: int | None) -> None:
        now = time.monotonic()
        if now - last[0] < _PROGRESS_EVERY_S and done != total:
            return
        last[0] = now
        of = f" of {total / 1_048_576:.1f} MiB" if total else ""
        try:
            await ctx.report_progress(done, total, message=f"{done / 1_048_576:.1f}{of} moved")
        except Exception:  # noqa: BLE001 - progress is a courtesy to the client
            logger.debug("files progress was not sent", exc_info=True)

    return report


async def files_tool(
    service: RelayService, ctx: Context, site: str, args: FilesArgs
) -> ToolResult | InputRequiredToolResult:
    """The ``files`` tool: one files op, with the person's yes when the site needs it."""
    try:
        if ctx.request_state and ctx.input_responses is not None:
            _answer(service, site, args, ctx.request_state, ctx.input_responses)
        try:
            structured, text = await files_call(service, site, args, _moved(ctx))
        except NeedsPerson as waiting:
            ask = waiting.ask
            if "form" not in elicitation_modes(ctx):
                return _needs_person(service, ask)
            pages = service.ask_provider
            if modern(ctx):
                asked = input_required([ask], ask.ask_id, pages, reads_meta=reads_ask_meta(ctx))
                return InputRequiredToolResult(asked)
            said = await elicit_inline(ctx, ask, pages)
            answer_response(service, ask.ask_id, said, by="elicitation")
            try:
                structured, text = await files_call(service, site, args, _moved(ctx))
            except NeedsPerson as still:
                return _needs_person(service, still.ask)
    except Refusal as refusal:
        return refusal_result(refusal)
    return ToolResult(
        content=[mcp_types.TextContent(type="text", text=text)],
        structured_content=structured,
    )


def _answer(
    service: RelayService, site: str, args: FilesArgs, ask_id: str, responses: dict[str, Any]
) -> None:
    """Record the answer a retried files call carries, for this site and path only."""
    ask = service.asks.get(ask_id)
    if ask is None or ask_id not in responses:
        return
    bound = ask.binding
    if bound.get("kind") != FILES_KIND or ask.site != site or bound.get("path") != args.path:
        return
    answer_response(service, ask_id, responses[ask_id], by="input_required")


def _needs_person(service: RelayService, ask: Ask) -> ToolResult:
    refusal = Refusal(
        RefusalReason.NEEDS_APPROVAL,
        "the site is guarded, so deleting or replacing a file needs the person's "
        "approval. Open the page, or run `clio-relay asks answer`, then call files "
        "again with the same arguments",
        ask_id=ask.ask_id,
        asks=[
            {
                "ask_id": ask.ask_id,
                "kind": ask.kind,
                "message": ask.message,
                "detail": ask_detail(ask),
                "page": service.ask_provider.page_address(ask),
            }
        ],
    )
    return refusal_result(refusal)
