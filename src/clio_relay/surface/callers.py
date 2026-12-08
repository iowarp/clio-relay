"""Who asked relay for an operation: its caller.

Several callers can use one site on one account at once: two conversations of
one host, a CLI beside them. Each operation records the caller that opened it,
so relay asks a caller only about what is its own. A run's card offers to end
the caller's own running services, and names another caller's as theirs, which
this caller cannot end from there.

A client names its caller in a ``tools/call`` request's ``_meta`` under
:data:`CALLER_META`, a stable id that outlives its connection (a host's
conversation id, say), so a caller that reconnects or restarts its relay is the
same caller. A client that sends none is one caller per relay process
(``serve:<lease token>``), which is one per client on stdio. An operation that
predates callers counts as its owner process's.
"""

from __future__ import annotations

from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, cast

from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext

if TYPE_CHECKING:
    from fastmcp import Context

    from clio_relay.jobs.records import OperationRecord

CALLER_META = "io.iowarp.clio-relay/caller"
"""The ``_meta`` key a client names its caller under."""

_MAX = 200

_CURRENT: ContextVar[str | None] = ContextVar("clio_relay_caller", default=None)


def current() -> str | None:
    """Return the caller the client named for the call being served, if it named one."""
    return _CURRENT.get()


def of_process(token: str) -> str:
    """Return the caller a relay process stands for when the client names none."""
    return f"serve:{token}"


def of(record: OperationRecord) -> str | None:
    """Return the caller that opened ``record``; its owner process's when it predates callers."""
    if record.caller is not None:
        return record.caller
    return of_process(record.owner.serve) if record.owner is not None else None


def named(ctx: Context | None) -> str | None:
    """Return the caller the request's ``_meta`` names, or None when it names none."""
    if ctx is None:
        return None
    try:
        meta: Any = ctx.request_context.meta if ctx.request_context else None
    except (AttributeError, RuntimeError, LookupError):
        return None
    if meta is None:
        return None
    if isinstance(meta, dict):
        found: Any = cast(dict[str, Any], meta).get(CALLER_META)
    else:
        extra: Any = getattr(meta, "model_extra", None) or {}
        found = cast(dict[str, Any], extra).get(CALLER_META) if isinstance(extra, dict) else None
    if not isinstance(found, str) or not found.strip() or len(found) > _MAX:
        return None
    return f"client:{found.strip()}"


class CallerScope(Middleware):
    """Holds the caller a ``tools/call`` names for as long as relay serves it."""

    async def on_call_tool(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        token = _CURRENT.set(named(context.fastmcp_context))
        try:
            return await call_next(context)
        finally:
            _CURRENT.reset(token)
