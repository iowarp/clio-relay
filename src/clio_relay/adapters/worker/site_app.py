"""The worker's HTTP API on the site.

It answers four things over the held link: the identity challenge (no
credential), the session status, a shutdown request, and the adapter verbs
(:mod:`clio_relay.adapters.worker.site_routes`). Everything but the identity
challenge needs the bearer token and the session headers that placement fixed.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Final

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect

import clio_relay
from clio_relay.adapters.worker.link import WORKER_PROTOCOL, relay_code
from clio_relay.adapters.worker.site_routes import SiteContext, register_adapter_routes
from clio_relay.session_api import (
    OWNER_SESSION_ID_HEADER,
    SESSION_GENERATION_ID_HEADER,
    session_identity_document,
)

OWNED_SESSION_STATUS_SCHEMA: Final = "clio-relay.owned-session-status.v1"


@dataclass(frozen=True)
class SiteSettings:
    """What placement fixed for this worker (``run/settings.json``)."""

    cluster: str
    session_id: str
    generation_id: str
    api_token: str
    session_owner_token: str
    state_dir: Path
    port: int
    # Asks site-serve to exit; jobs run detached from it, so they keep running.
    on_shutdown: Callable[[], None] | None = field(default=None, compare=False)
    owner_home: str = ""
    replaced_codes: tuple[str, ...] = ()


def site_app(settings: SiteSettings) -> FastAPI:
    """Build the worker's API for one placed session."""
    app = FastAPI(title="clio-relay worker", docs_url=None, redoc_url=None, openapi_url=None)

    def authorized(
        authorization: Annotated[str | None, Header()] = None,
        session_id: Annotated[str | None, Header(alias=OWNER_SESSION_ID_HEADER)] = None,
        generation_id: Annotated[str | None, Header(alias=SESSION_GENERATION_ID_HEADER)] = None,
    ) -> None:
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not hmac.compare_digest(
            token.encode("utf-8"), settings.api_token.encode("utf-8")
        ):
            raise HTTPException(status_code=401, detail="not authorized")
        if session_id != settings.session_id or generation_id != settings.generation_id:
            raise HTTPException(status_code=409, detail="not this worker's session")

    auth = Depends(authorized)

    # The link's bring-up polls this, before it has proved whose worker answers.
    @app.get("/healthz")
    def healthz() -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction]
        return {"ok": True}

    @app.get("/session-identity")
    def session_identity(  # pyright: ignore[reportUnusedFunction]
        nonce: Annotated[str, Query(pattern=r"^[0-9a-f]{64}$")],
    ) -> dict[str, str]:
        return session_identity_document(
            owner_token=settings.session_owner_token,
            cluster=settings.cluster,
            session_id=settings.session_id,
            generation_id=settings.generation_id,
            nonce=nonce,
        )

    @app.get("/session-status", dependencies=[auth])
    def session_status() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        return {
            "schema_version": OWNED_SESSION_STATUS_SCHEMA,
            "owner": "clio-relay",
            "cluster": settings.cluster,
            "session_id": settings.session_id,
            "session_generation_id": settings.generation_id,
            "remote_api_port": settings.port,
            "running": True,
            "evidence": "live_api_self_report",
            "worker_protocol": WORKER_PROTOCOL,
            "relay_code": relay_code(),
            "relay_version": clio_relay.__version__,
            "owner_home": settings.owner_home,
            "replaced_codes": list(settings.replaced_codes),
            "execs_running": sum(
                1
                for entry in getattr(app.state, "running_execs", {}).values()
                if entry.task is not None and not entry.task.done()
            ),
        }

    @app.post("/shutdown", dependencies=[auth])
    def shutdown() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        if settings.on_shutdown is None:
            raise HTTPException(status_code=501, detail="this worker cannot be stopped this way")
        settings.on_shutdown()
        return {"stopping": True, "pid": os.getpid()}

    register_adapter_routes(
        app,
        SiteContext(cluster=settings.cluster, state_dir=settings.state_dir),
        auth_dependency=auth,
    )

    @app.websocket("/adapter/stream")
    async def adapter_stream(websocket: WebSocket) -> None:  # pyright: ignore[reportUnusedFunction]
        from clio_relay.streams.errors import StreamProtocolError
        from clio_relay.streams.routes import STREAM_SOCKET_HEADER
        from clio_relay.streams.scoping import SiteStreamScope
        from clio_relay.streams.site_socket import SiteSocketMux, resolve_site_socket_path
        from clio_relay.streams.wire import (
            HEARTBEAT_PONG_JSON,
            HEARTBEAT_TIMEOUT_S,
            MessageFrame,
            decode_frame,
            heartbeat_kind,
        )

        auth_header = websocket.headers.get("authorization") or ""
        scheme, _, token = auth_header.partition(" ")
        if scheme.lower() != "bearer" or not hmac.compare_digest(
            token.encode("utf-8"), settings.api_token.encode("utf-8")
        ):
            await websocket.close(code=4401, reason="not authorized")
            return
        if (
            websocket.headers.get(OWNER_SESSION_ID_HEADER.lower()) != settings.session_id
            or websocket.headers.get(SESSION_GENERATION_ID_HEADER.lower()) != settings.generation_id
        ):
            await websocket.close(code=4409, reason="not this worker's session")
            return

        scope_key = (websocket.query_params.get("scope_key") or settings.session_id[:12]).strip()
        explicit_socket = websocket.query_params.get("socket_path") or None
        raw_hb = websocket.query_params.get("heartbeat_timeout_s")
        try:
            heartbeat_timeout_s = float(raw_hb) if raw_hb is not None else HEARTBEAT_TIMEOUT_S
        except ValueError:
            heartbeat_timeout_s = HEARTBEAT_TIMEOUT_S
        scope = SiteStreamScope(
            home_scope=settings.owner_home or "worker",
            site_id=settings.cluster,
            adapter="worker",
            scope_key=scope_key,
        )
        target_path = resolve_site_socket_path(scope, explicit_socket)
        ws_lock = asyncio.Lock()

        async def send_ws(text: str) -> None:
            async with ws_lock:
                await websocket.send_text(text)

        async def forward_to_workstation(frame: MessageFrame) -> None:
            try:
                await send_ws(frame.model_dump_json())
            except Exception:  # noqa: BLE001 - broken workstation link triggers teardown
                with contextlib.suppress(Exception):
                    await websocket.close(code=1011, reason="upstream link closed")
                raise

        mux = SiteSocketMux(
            target_path,
            on_upstream=forward_to_workstation,
            site_id=settings.cluster,
        )
        try:
            bound = await mux.start()
        except Exception as exc:  # noqa: BLE001 - report socket startup failure cleanly
            await websocket.close(code=4500, reason=str(exc)[:120])
            return

        await websocket.accept(
            headers=[(STREAM_SOCKET_HEADER.encode("ascii"), str(bound).encode("utf-8"))]
        )
        try:
            while True:
                if heartbeat_timeout_s > 0:
                    try:
                        raw = await asyncio.wait_for(
                            websocket.receive_text(), timeout=heartbeat_timeout_s
                        )
                    except TimeoutError:
                        with contextlib.suppress(Exception):
                            await websocket.close(code=1001, reason="heartbeat timeout")
                        break
                else:
                    raw = await websocket.receive_text()
                hb = heartbeat_kind(raw)
                if hb == "ping":
                    await send_ws(HEARTBEAT_PONG_JSON)
                    continue
                if hb == "pong":
                    continue
                frame = decode_frame(raw, site_id=settings.cluster)
                await mux.deliver(frame)
        except StreamProtocolError as exc:
            with contextlib.suppress(Exception):
                await websocket.close(code=1003, reason=str(exc)[:120])
        except (WebSocketDisconnect, RuntimeError, OSError):
            pass
        finally:
            await mux.close()

    return app
