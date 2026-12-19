"""The worker's adapter routes: the site half of the ``worker`` adapter (RL11).

The worker on the site serves the adapter verbs by running the site layer
(:class:`clio_relay.adapters.worker.site_adapter.SiteAdapter`) where it is, the
same cluster code the ``ssh`` adapter runs over ssh. The relay that holds the
link calls these routes over it.
Every route is a POST that answers 200 with either ``{"ok": ...}`` or
``{"refusal": {...}}``, so a typed refusal crosses the link unchanged. File
bytes travel as base64.
"""

# pyright: reportUnusedFunction=false

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

from fastapi import Body, FastAPI
from fastapi.params import Depends
from pydantic import ValidationError

from clio_relay.adapters.base import AdapterContext, VaultOp, VaultStoreChoice
from clio_relay.adapters.local import LocalAdapter, LocalConfig
from clio_relay.adapters.worker.site_adapter import SiteAdapter
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.handles import ExecResult, FileAccess, JobHandle
from clio_relay.jobs.records import new_id
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec

ADAPTER_ROUTE_PREFIX = "/adapter"
_POLL_WAIT_S = 20.0
_BODY: Any = Body(default_factory=dict)


@dataclass
class _RunningExec:
    """One command started by ``exec/start``, until a poll collects its result."""

    task: asyncio.Task[ExecResult] | None = None
    stalls: list[tuple[float, float]] = field(default_factory=list[tuple[float, float]])
    changed: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass(frozen=True)
class SiteContext:
    """What the site's routes need: whose worker this is, and where it keeps state."""

    cluster: str
    state_dir: Path


def site_area(ctx: SiteContext, config: LocalConfig) -> Path:
    """Return relay's directory on this site account, where jobs, JARVIS and content live.

    It is the ``work_dir`` relay sends (the account's own area, which every adapter
    on the account shares), so the worker finds what the ``ssh`` adapter set up. A
    call that names none works in the worker's state directory.
    """
    if config.work_dir:
        return Path(os.path.expanduser(config.work_dir))
    return ctx.state_dir


def _site_adapter(ctx: SiteContext, body: dict[str, Any]) -> SiteAdapter:
    return SiteAdapter(*_site_setup(ctx, body))


def _job_adapter(
    ctx: SiteContext, body: dict[str, Any], handle: JobHandle
) -> SiteAdapter | LocalAdapter:
    """The adapter that reads ``handle``: a worker before 2.0.0a103 made ``local`` ones."""
    if handle.adapter == LocalAdapter.name:
        return LocalAdapter(*_site_setup(ctx, body))
    return _site_adapter(ctx, body)


def _site_setup(ctx: SiteContext, body: dict[str, Any]) -> tuple[LocalConfig, AdapterContext]:
    raw: object = body.get("config") or {}
    if not isinstance(raw, dict):
        raise Refusal(RefusalReason.INVALID_CONFIG, "config must be an object")
    try:
        config = LocalConfig.model_validate(raw)
    except ValidationError as exc:
        raise Refusal(RefusalReason.INVALID_CONFIG, str(exc)) from exc
    root = site_area(ctx, config)
    if not root.is_absolute():
        raise Refusal(
            RefusalReason.INVALID_CONFIG,
            f"work_dir {config.work_dir} is not absolute or under ~ on the site",
        )
    context = AdapterContext(
        site_id=ctx.cluster,
        state_dir=root,
        content=ContentStore(root / "content"),
    )
    return config, context


def _decode(value: object) -> bytes:
    if not isinstance(value, str):
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, "data must be base64 text")
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, "data is not valid base64") from exc


def _text(body: dict[str, Any], key: str) -> str:
    value = body.get(key)
    if not isinstance(value, str) or not value:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, f"{key} must be a non-empty string")
    return value


def _handle(body: dict[str, Any]) -> JobHandle:
    try:
        return JobHandle.model_validate(body.get("handle"))
    except ValidationError as exc:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, f"handle is not valid: {exc}") from exc


def _staged(ctx: SiteContext, body: dict[str, Any]) -> tuple[SiteAdapter, JobSpec]:
    """Return the site's adapter and the body's job, once all its inputs are staged here."""
    try:
        spec = JobSpec.model_validate(body.get("spec"))
    except ValidationError as exc:
        raise Refusal(RefusalReason.INVALID_SPEC, str(exc)) from exc
    adapter = _site_adapter(ctx, body)
    for item in spec.inputs:
        if not adapter.context.content.has(item.sha256):
            raise Refusal(
                RefusalReason.INPUT_MISSING,
                f"input {item.name} ({item.sha256}) is not staged on the site",
                name=item.name,
                sha256=item.sha256,
            )
    return adapter, spec


async def _answer(action: Callable[[], Awaitable[Any]]) -> dict[str, Any]:
    try:
        return {"ok": await action()}
    except Refusal as refusal:
        return {"refusal": refusal.to_dict()}


def _is_int(value: object) -> bool:
    # JSON true and false arrive as bool, which is an int subclass.
    return isinstance(value, int) and not isinstance(value, bool)


async def _file_op(adapter: SiteAdapter, op: str, body: dict[str, Any]) -> Any:
    files: FileAccess = await adapter.files()
    if op == "list":
        return [entry.model_dump(mode="json") for entry in await files.list(_text(body, "path"))]
    if op == "stat":
        return (await files.stat(_text(body, "path"))).model_dump(mode="json")
    if op == "read":
        offset = body.get("offset", 0)
        limit = body.get("limit")
        if not _is_int(offset) or (limit is not None and not _is_int(limit)):
            raise Refusal(RefusalReason.INVALID_ARGUMENTS, "offset and limit must be integers")
        data = await files.read(_text(body, "path"), offset=offset, limit=limit)
        return base64.b64encode(data).decode("ascii")
    if op == "write":
        written = await files.write(
            _text(body, "path"), _decode(body.get("data")), overwrite=body.get("overwrite") is True
        )
        return written.model_dump(mode="json")
    if op == "write-chunk":
        offset = body.get("offset", 0)
        if not _is_int(offset):
            raise Refusal(RefusalReason.INVALID_ARGUMENTS, "offset must be an integer")
        written = await files.write(
            _text(body, "path"),
            _decode(body.get("data")),
            overwrite=body.get("overwrite") is True,
            offset=offset,
            final=body.get("final") is True,
        )
        return written.model_dump(mode="json")
    if op == "delete":
        await files.delete(_text(body, "path"), recursive=body.get("recursive") is True)
        return None
    if op == "stage":
        return await files.stage(_decode(body.get("data")))
    if op == "has":
        return await files.has(_text(body, "digest"))
    if op == "sha256":
        summer = cast(
            "Callable[[str], Awaitable[str | None]] | None", getattr(files, "sha256", None)
        )
        return await summer(_text(body, "path")) if summer is not None else None
    if op == "fetch":
        from clio_relay.site.remote_fetch import RemoteFilePull  # noqa: PLC0415

        if not isinstance(files, RemoteFilePull):
            raise Refusal(
                RefusalReason.VERB_NOT_IMPLEMENTED,
                "this site worker does not support remote fetch",
            )
        auth_header = body.get("auth_header")
        auth_host = body.get("auth_host")
        grant_provider = body.get("grant_provider")
        return await files.pull_remote(
            url=_text(body, "url"),
            path=_text(body, "path"),
            overwrite=body.get("overwrite") is True,
            auth_header=auth_header if isinstance(auth_header, str) else None,
            auth_host=auth_host if isinstance(auth_host, str) else None,
            grant_provider=grant_provider if isinstance(grant_provider, str) else None,
        )
    raise Refusal(RefusalReason.INVALID_ARGUMENTS, f"unknown file operation {op!r}")


def register_adapter_routes(
    app: FastAPI,
    ctx: SiteContext,
    *,
    auth_dependency: Depends,
) -> None:
    """Register the adapter verbs on the worker's API."""
    prefix = ADAPTER_ROUTE_PREFIX

    @app.post(f"{prefix}/describe", dependencies=[auth_dependency])
    async def adapter_describe(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            adapter = _site_adapter(ctx, body)
            info = await (adapter.look() if body.get("look") is True else adapter.describe())
            return info.model_dump(mode="json")

        return await _answer(action)

    @app.post(f"{prefix}/run", dependencies=[auth_dependency])
    async def adapter_run(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            adapter, spec = _staged(ctx, body)
            handle = await adapter.run(spec, operation_id=_text(body, "operation_id"))
            return handle.model_dump(mode="json")

        return await _answer(action)

    @app.post(f"{prefix}/install-check", dependencies=[auth_dependency])
    async def adapter_install_check(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            adapter, spec = _staged(ctx, body)
            return await adapter.install_check(spec, operation_id=_text(body, "operation_id"))

        return await _answer(action)

    @app.post(f"{prefix}/plan", dependencies=[auth_dependency])
    async def adapter_plan(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            adapter, spec = _staged(ctx, body)
            return await adapter.plan_job(spec, operation_id=_text(body, "operation_id"))

        return await _answer(action)

    @app.post(f"{prefix}/status", dependencies=[auth_dependency])
    async def adapter_status(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            handle = _handle(body)
            status = await _job_adapter(ctx, body, handle).status(handle)
            return status.model_dump(mode="json")

        return await _answer(action)

    @app.post(f"{prefix}/cancel", dependencies=[auth_dependency])
    async def adapter_cancel(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            handle = _handle(body)
            status = await _job_adapter(ctx, body, handle).cancel(handle)
            return status.model_dump(mode="json")

        return await _answer(action)

    @app.post(f"{prefix}/stop", dependencies=[auth_dependency])
    async def adapter_stop(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            handle = _handle(body)
            status = await _job_adapter(ctx, body, handle).stop(handle)
            return status.model_dump(mode="json")

        return await _answer(action)

    @app.post(f"{prefix}/service-runtimes", dependencies=[auth_dependency])
    async def adapter_service_runtimes(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            handle = _handle(body)
            return await _job_adapter(ctx, body, handle).service_runtimes(handle)

        return await _answer(action)

    @app.post(f"{prefix}/move-queue", dependencies=[auth_dependency])
    async def adapter_move_queue(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            handle = _handle(body)
            await _job_adapter(ctx, body, handle).move_queue(handle, _text(body, "queue_name"))

        return await _answer(action)

    @app.post(f"{prefix}/plan-install", dependencies=[auth_dependency])
    async def adapter_plan_install(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            try:
                spec = JobSpec.model_validate(body.get("spec"))
            except ValidationError as exc:
                raise Refusal(RefusalReason.INVALID_SPEC, str(exc)) from exc
            answers = body.get("answers")
            if not isinstance(answers, dict):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "answers must be an object")
            return await _site_adapter(ctx, body).plan_install(
                spec,
                operation_id=_text(body, "operation_id"),
                answers=cast(dict[str, Any], answers),
            )

        return await _answer(action)

    @app.post(f"{prefix}/install", dependencies=[auth_dependency])
    async def adapter_install(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            try:
                spec = JobSpec.model_validate(body.get("spec"))
            except ValidationError as exc:
                raise Refusal(RefusalReason.INVALID_SPEC, str(exc)) from exc
            answers = body.get("answers")
            if not isinstance(answers, dict):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "answers must be an object")
            handle = await _site_adapter(ctx, body).install(
                spec,
                operation_id=_text(body, "operation_id"),
                answers=cast(dict[str, Any], answers),
            )
            return handle.model_dump(mode="json")

        return await _answer(action)

    @app.post(f"{prefix}/install-jarvis", dependencies=[auth_dependency])
    async def adapter_install_jarvis(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            return await _site_adapter(ctx, body).install_jarvis()

        return await _answer(action)

    @app.post(f"{prefix}/packages", dependencies=[auth_dependency])
    async def adapter_packages(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            add, force = str(body.get("add") or ""), body.get("force") is True
            return await _site_adapter(ctx, body).site_packages(add, force=force)

        return await _answer(action)

    @app.post(f"{prefix}/find", dependencies=[auth_dependency])
    async def adapter_find(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            operation_id = _text(body, "operation_id")
            found = await _site_adapter(ctx, body).find(operation_id)
            if found is None:  # a job a worker before 2.0.0a103 submitted
                found = await LocalAdapter(*_site_setup(ctx, body)).find(operation_id)
            return None if found is None else found.model_dump(mode="json")

        return await _answer(action)

    running: dict[str, _RunningExec] = {}
    # The worker's status counts them, so a replaced worker is stopped only once idle.
    app.state.running_execs = running

    @app.post(f"{prefix}/exec/start", dependencies=[auth_dependency])
    async def adapter_exec_start(
        body: dict[str, Any] = _BODY,
    ) -> dict[str, Any]:
        async def action() -> Any:
            command = body.get("command")
            timeout_s = body.get("timeout_s")
            max_output_bytes = body.get("max_output_bytes")
            if (
                not isinstance(command, list)
                or not command
                or not all(isinstance(part, str) for part in cast("list[object]", command))
            ):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "command must be a list of strings")
            if timeout_s is not None and (not isinstance(timeout_s, int | float) or timeout_s <= 0):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "timeout_s must be positive")
            if not isinstance(max_output_bytes, int) or max_output_bytes <= 0:
                raise Refusal(
                    RefusalReason.INVALID_ARGUMENTS, "max_output_bytes must be a positive integer"
                )
            argv: list[str] = [str(part) for part in command]  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
            adapter = _site_adapter(ctx, body)
            exec_id = new_id("exec")
            entry = _RunningExec()

            async def on_stall(idle_s: float, next_s: float) -> None:
                entry.stalls.append((idle_s, next_s))
                entry.changed.set()

            entry.task = asyncio.create_task(
                adapter.exec(
                    argv,
                    timeout_s=None if timeout_s is None else float(timeout_s),
                    max_output_bytes=max_output_bytes,
                    on_stall=on_stall,
                )
            )
            entry.task.add_done_callback(lambda _: entry.changed.set())
            running[exec_id] = entry
            return {"exec_id": exec_id}

        return await _answer(action)

    @app.post(f"{prefix}/exec/poll", dependencies=[auth_dependency])
    async def adapter_exec_poll(
        body: dict[str, Any] = _BODY,
    ) -> dict[str, Any]:
        async def action() -> Any:
            exec_id = _text(body, "exec_id")
            entry = running.get(exec_id)
            if entry is None or entry.task is None:
                raise Refusal(
                    RefusalReason.OPERATION_NOT_FOUND, f"no command {exec_id} is running here"
                )
            after = body.get("after", 0)
            wait_s = body.get("wait_s", _POLL_WAIT_S)
            if not isinstance(after, int) or after < 0:
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "after must be a count")
            if not isinstance(wait_s, int | float) or wait_s < 0:
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "wait_s must not be negative")
            if len(entry.stalls) <= after and not entry.task.done():
                entry.changed.clear()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        entry.changed.wait(), timeout=min(float(wait_s), _POLL_WAIT_S)
                    )
            stalls = [list(item) for item in entry.stalls[after:]]
            if not entry.task.done():
                return {"done": False, "stalls": stalls}
            running.pop(exec_id, None)
            if entry.task.cancelled():
                raise Refusal(RefusalReason.OPERATION_NOT_FOUND, f"command {exec_id} was cancelled")
            result = entry.task.result()
            return {"done": True, "stalls": stalls, "result": result.model_dump(mode="json")}

        return await _answer(action)

    @app.post(f"{prefix}/exec/cancel", dependencies=[auth_dependency])
    async def adapter_exec_cancel(
        body: dict[str, Any] = _BODY,
    ) -> dict[str, Any]:
        async def action() -> Any:
            entry = running.pop(_text(body, "exec_id"), None)
            if entry is None or entry.task is None:
                return False
            entry.task.cancel()
            with contextlib.suppress(BaseException):
                await entry.task
            return True

        return await _answer(action)

    @app.post(f"{prefix}/files/{{op}}", dependencies=[auth_dependency])
    async def adapter_files(op: str, body: dict[str, Any] = _BODY) -> dict[str, Any]:
        return await _answer(lambda: _file_op(_site_adapter(ctx, body), op, body))

    @app.post(f"{prefix}/vault", dependencies=[auth_dependency])
    async def adapter_vault(body: dict[str, Any] = _BODY) -> dict[str, Any]:
        async def action() -> Any:
            raw_op = body.get("op")
            if raw_op not in ("where", "receive", "release", "list"):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "invalid vault op")
            op: VaultOp = raw_op
            raw_bundle = body.get("bundle")
            bundle: bytes | None = None
            if raw_bundle is not None:
                bundle = _decode(raw_bundle)
            raw_del = body.get("delegation_id")
            if raw_del is not None and not isinstance(raw_del, str):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "delegation_id must be a string")
            raw_py = body.get("clio_python")
            if raw_py is not None and not isinstance(raw_py, str):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "clio_python must be a string")
            raw_dir = body.get("vault_dir")
            if raw_dir is not None and not isinstance(raw_dir, str):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "vault_dir must be a string")
            raw_store = body.get("vault_store", "auto")
            if raw_store not in ("auto", "files", "os"):
                raise Refusal(RefusalReason.INVALID_ARGUMENTS, "invalid vault_store")
            store: VaultStoreChoice = raw_store
            return await _site_adapter(ctx, body).vault(
                op,
                bundle=bundle,
                delegation_id=raw_del,
                clio_python=raw_py,
                vault_dir=raw_dir,
                vault_store=store,
            )

        return await _answer(action)
