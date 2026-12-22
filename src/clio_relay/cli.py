"""``clio-relay``: serve relay over MCP, and manage sites, asks and services."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import sys
from dataclasses import replace
from pathlib import Path
from typing import Annotated, Any, cast

import typer
import yaml

from clio_relay import catalog
from clio_relay.adapters import registry
from clio_relay.adapters.worker.cli import worker_app
from clio_relay.cli_asks import app as asks_app
from clio_relay.cli_records import records_app
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.routing import routes
from clio_relay.sites.store import SiteStore
from clio_relay.surface.settings import RelayPaths

app = typer.Typer(no_args_is_help=True, help="Relay: run work on the sites you use.")
site_app = typer.Typer(no_args_is_help=True, help="Add, edit and remove sites.")
rendezvous_app = typer.Typer(no_args_is_help=True, help="Where services meet relay's forwards.")
vault_app = typer.Typer(no_args_is_help=True, help="Deliver and inspect site vault credentials.")
app.add_typer(site_app, name="site")
app.add_typer(rendezvous_app, name="rendezvous")
app.add_typer(vault_app, name="vault")


app.add_typer(asks_app, name="asks")
app.add_typer(worker_app, name="worker")
app.add_typer(records_app, name="records")


def _paths() -> RelayPaths:
    return RelayPaths.from_env()


def _print(value: Any) -> None:
    typer.echo(json.dumps(value, indent=2, sort_keys=True, default=str))


def _fail(refusal: Refusal) -> None:
    typer.echo(f"{refusal.reason.value}: {refusal.message}", err=True)
    raise typer.Exit(2)


def _grant_files(values: list[str]) -> dict[str, Path]:
    grants: dict[str, Path] = {}
    for value in values:
        provider, sep, target = value.partition("=")
        if not sep or not provider.strip() or not target.strip():
            typer.echo(f"--grant-file takes PROVIDER=PATH, not {value!r}", err=True)
            raise typer.Exit(2)
        grants[provider.strip().lower()] = Path(target.strip())
    return grants


@app.command()
def serve(
    http: Annotated[bool, typer.Option(help="Serve Streamable HTTP instead of stdio")] = False,
    host: str = "127.0.0.1",
    port: int = 8766,
    path: str = "/mcp",
    token_file: Annotated[
        Path | None, typer.Option(help="File holding the HTTP bearer token")
    ] = None,
    grant_file: Annotated[
        list[str] | None,
        typer.Option(help="PROVIDER=PATH: a grant file the host keeps current. Repeatable"),
    ] = None,
    tls_cert: Annotated[Path | None, typer.Option(help="TLS certificate, for HTTPS")] = None,
    tls_key: Annotated[Path | None, typer.Option(help="TLS private key, for HTTPS")] = None,
) -> None:
    """Serve relay as an MCP server."""
    from clio_relay.surface.server import create_server

    paths = _paths()
    if grant_file:
        paths = replace(paths, grant_files={**paths.grant_files, **_grant_files(grant_file)})
    if not http:
        create_server(paths, transport="stdio").run(transport="stdio", show_banner=False)
        return
    if (tls_cert is None) != (tls_key is None):
        typer.echo("give both --tls-cert and --tls-key, or neither", err=True)
        raise typer.Exit(2)
    token = os.environ.get("CLIO_RELAY_TOKEN")
    if token is None:
        target = token_file or paths.state_dir / "http-token"
        if target.is_file():
            token = target.read_text(encoding="utf-8").strip()
        else:
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            token = secrets.token_urlsafe(32)
            target.write_text(token, encoding="utf-8")
            target.chmod(0o600)
        typer.echo(f"bearer token in {target}", err=True)
    normalized = "/" + path.strip("/")
    public = "127.0.0.1" if host in ("0.0.0.0", "::") else host
    origin = f"{'https' if tls_cert else 'http'}://{public}:{port}"
    server = create_server(
        paths,
        transport="http",
        token=token,
        base_url=f"{origin}{normalized}",
        public_base_url=origin,
    )
    # Page URLs carry single-use tokens, so requests are never logged.
    uvicorn_config: dict[str, Any] = {"access_log": False}
    if tls_cert is not None and tls_key is not None:
        uvicorn_config.update(ssl_certfile=str(tls_cert), ssl_keyfile=str(tls_key))
    from clio_relay.shutdown import register_server

    register_server(
        paths, server, f"{origin}{normalized}", origin, tls_cert=tls_cert if tls_key else None
    )
    server.run(
        transport="http",
        host=host,
        port=port,
        path=normalized,
        show_banner=False,
        uvicorn_config=uvicorn_config,
    )


@app.command()
def connect(
    handle: Annotated[str, typer.Argument(help="The handle in the serve result's connect_command")],
) -> None:
    """Forward a running service's ports to this machine and hold them open."""
    try:
        from clio_relay.serve import (  # pyright: ignore[reportMissingImports]
            connect as connect_service,  # pyright: ignore[reportUnknownVariableType]
        )
    except ModuleNotFoundError as exc:
        _no_service_runtime(exc)
        return
    try:
        connect_service(handle, paths=_paths())
    except Refusal as refusal:
        _fail(refusal)


@rendezvous_app.command("show")
def rendezvous_show() -> None:
    """Show the rendezvous settings."""
    _print(_rendezvous(None))


@rendezvous_app.command("set")
def rendezvous_set(
    values: Annotated[list[str], typer.Argument(help="KEY=VALUE settings to change")],
) -> None:
    """Change rendezvous settings."""
    changes: dict[str, str] = {}
    for value in values:
        key, sep, setting = value.partition("=")
        if not sep or not key.strip():
            typer.echo(f"settings are KEY=VALUE, not {value!r}", err=True)
            raise typer.Exit(2)
        changes[key.strip()] = setting.strip()
    _print(_rendezvous(changes))


def _rendezvous(changes: dict[str, str] | None) -> Any:
    try:
        from clio_relay.serve import (  # pyright: ignore[reportMissingImports]
            settings as rendezvous_settings,  # pyright: ignore[reportUnknownVariableType]
        )
    except ModuleNotFoundError as exc:
        _no_service_runtime(exc)
        return None
    try:
        return rendezvous_settings(_paths(), changes)  # pyright: ignore[reportUnknownVariableType]
    except Refusal as refusal:
        _fail(refusal)
        return None


def _no_service_runtime(exc: ModuleNotFoundError) -> None:
    if exc.name not in ("clio_relay.serve", "clio_relay"):
        raise exc
    typer.echo("verb_not_implemented: the service runtime is not installed", err=True)
    raise typer.Exit(2)


def _json_flag(extra: list[str] | None) -> None:
    """Accept the trailing ``+json``; relay's commands print JSON either way."""
    unknown = [item for item in extra or [] if item != "+json"]
    if unknown:
        typer.echo(f"unexpected arguments: {' '.join(unknown)}", err=True)
        raise typer.Exit(2)


@app.command()
def shutdown(
    extra: Annotated[list[str] | None, typer.Argument(help="+json, accepted")] = None,
    site: Annotated[str | None, typer.Option(help="Stop one site's relay processes")] = None,
    all_sites: Annotated[
        bool, typer.Option("--all", help="Stop every site's, and relay on this host")
    ] = False,
    timeout_s: Annotated[float | None, typer.Option(help="Seconds per site; 15 by default")] = None,
) -> None:
    """Stop relay's long-lived processes. Jobs keep running and are listed."""
    from clio_relay.shutdown import shutdown as stop_all
    from clio_relay.surface.service import RelayService

    _json_flag(extra)
    if (site is None) == (not all_sites):
        typer.echo("give exactly one of --site S or --all", err=True)
        raise typer.Exit(2)

    async def go() -> dict[str, Any]:
        service = RelayService(_paths())
        try:
            return await stop_all(
                service, {"all": all_sites or None, "site": site, "timeout_s": timeout_s}
            )
        finally:
            await service.close()

    try:
        _print(asyncio.run(go()))
    except Refusal as refusal:
        _fail(refusal)


@app.command()
def cancel(
    operation: Annotated[str, typer.Argument(help="The operation id run or serve returned")],
    extra: Annotated[list[str] | None, typer.Argument(help="+json, accepted")] = None,
) -> None:
    """Cancel a job from run, or stop a service from serve, the way the cancel tool does."""
    from clio_relay.surface.service import RelayService

    _json_flag(extra)

    async def go() -> dict[str, Any]:
        service = RelayService(_paths())
        try:
            return service.view(await service.cancel(operation))
        finally:
            await service.close()

    try:
        _print(asyncio.run(go()))
    except Refusal as refusal:
        _fail(refusal)


@app.command()
def stream(
    site: Annotated[str, typer.Argument(help="The site id to open a message stream to")],
    upstream: Annotated[
        str | None,
        typer.Option(
            help="Workstation WebSocket URL to bridge (omit to bridge NDJSON on stdin/stdout)"
        ),
    ] = None,
    token: Annotated[
        str | None,
        typer.Option(help="Bearer token for the upstream WebSocket (prefer --token-env)"),
    ] = None,
    token_env: Annotated[
        str | None,
        typer.Option(help="Environment variable holding the upstream WebSocket bearer token"),
    ] = None,
    adapter: Annotated[str | None, typer.Option(help="Explicit adapter name on the site")] = None,
    socket_path: Annotated[
        str | None,
        typer.Option(help="Explicit 0600 Unix socket path on the remote host"),
    ] = None,
    timeout_s: Annotated[float, typer.Option(help="Handshake timeout in seconds")] = 30.0,
) -> None:
    """Open a bidirectional message stream over a site's active relay link."""
    import contextlib

    from clio_relay.streams.errors import StreamError
    from clio_relay.streams.wire import decode_frame, encode_frame
    from clio_relay.surface.service import RelayService

    bearer = token if token is not None else (os.environ.get(token_env) if token_env else None)

    async def go() -> None:
        service = RelayService(_paths())
        try:
            if upstream:
                bridge = await service.bridge_stream(
                    site,
                    upstream_url=upstream,
                    bearer_token=bearer,
                    adapter=adapter,
                    socket_path=socket_path,
                    timeout_s=timeout_s,
                )
                try:
                    info = {
                        "site": site,
                        "adapter": bridge.stream.scope.adapter,
                        "scope_key": bridge.stream.scope.scope_key,
                        "remote_socket_path": bridge.stream.remote_socket_path,
                        "upstream": upstream,
                    }
                    sys.stdout.write(json.dumps(info, sort_keys=True) + "\n")
                    sys.stdout.flush()
                    await bridge.wait()
                finally:
                    await bridge.close()
            else:
                ch = await service.open_stream(
                    site,
                    adapter=adapter,
                    socket_path=socket_path,
                    timeout_s=timeout_s,
                )
                try:
                    info = {
                        "site": site,
                        "adapter": ch.scope.adapter,
                        "scope_key": ch.scope.scope_key,
                        "remote_socket_path": ch.remote_socket_path,
                    }
                    sys.stderr.write(json.dumps(info, sort_keys=True) + "\n")
                    sys.stderr.flush()

                    async def _site_to_stdout() -> None:
                        async for frame in ch:
                            sys.stdout.buffer.write(encode_frame(frame))
                            sys.stdout.buffer.flush()

                    async def _stdin_to_site() -> None:
                        while True:
                            raw = await asyncio.to_thread(sys.stdin.buffer.readline)
                            if not raw:
                                break
                            if not raw.strip():
                                continue
                            await ch.send(decode_frame(raw, site_id=site))

                    t1 = asyncio.create_task(_site_to_stdout())
                    t2 = asyncio.create_task(_stdin_to_site())
                    done, pending = await asyncio.wait(
                        {t1, t2}, return_when=asyncio.FIRST_COMPLETED
                    )
                    for task in pending:
                        task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await task
                    for task in done:
                        exc = task.exception()
                        if exc is not None:
                            raise exc
                finally:
                    await ch.close()
        finally:
            await service.close()

    try:
        asyncio.run(go())
    except Refusal as refusal:
        _fail(refusal)
    except StreamError as err:
        _fail(err.to_refusal())
    except KeyboardInterrupt:
        raise typer.Exit(130) from None


@app.command()
def adapters() -> None:
    """List installed adapters and their verbs."""
    found: dict[str, Any] = {}
    for name in registry.names():
        try:
            found[name] = sorted(registry.load(name).implements)
        except Refusal as refusal:
            found[name] = {"unavailable": refusal.reason.value, "message": refusal.message}
    _print(found)


@app.command()
def describe(
    site_id: Annotated[str | None, typer.Argument(help="A site; all sites when left out")] = None,
) -> None:
    """Describe a site the way the describe tool does, which checks relay reaches it."""
    from clio_relay.surface.service import RelayService

    async def go() -> dict[str, Any]:
        service = RelayService(_paths())
        try:
            return await service.describe(site_id)
        finally:
            await service.close()

    try:
        _print(asyncio.run(go()))
    except Refusal as refusal:
        _fail(refusal)


@site_app.command("list")
def site_list() -> None:
    """List your sites."""
    _print([entry.model_dump(mode="json") for entry in SiteStore(_paths().sites_file).list()])


def _saved(entry: SiteEntry) -> None:
    """Print a saved site and what its adapters set up for it."""

    async def set_up() -> dict[str, Any]:
        from clio_relay.surface.service import RelayService

        service = RelayService(_paths())
        try:
            return await service.site_added(entry.id)
        finally:
            await service.close()

    shown = entry.model_dump(mode="json")
    set_up_by = asyncio.run(set_up())
    if set_up_by:
        shown["set_up"] = set_up_by
    _print(shown)


@site_app.command("show")
def site_show(site_id: str) -> None:
    """Show one site and which adapter serves each verb."""
    try:
        entry = SiteStore(_paths().sites_file).get(site_id)
    except Refusal as refusal:
        _fail(refusal)
        return
    _print(
        {
            "site": entry.model_dump(mode="json"),
            "routes": [item.model_dump(mode="json") for item in routes(entry)],
        }
    )


@site_app.command("defaults")
def site_defaults(
    adapter: Annotated[
        str | None, typer.Option(help="The adapter a new site uses when --adapter is left out")
    ] = None,
    policy: Annotated[
        str | None, typer.Option(help="open or guarded, for a new site without --policy")
    ] = None,
    spend: Annotated[
        str | None,
        typer.Option(
            help="always, never, or a node-hour threshold, for a new site without --spend"
        ),
    ] = None,
) -> None:
    """Show the defaults for new sites, or change them."""
    store = SiteStore(_paths().sites_file)
    try:
        if adapter is None and policy is None and spend is None:
            shown = store.defaults()
        else:
            if adapter is not None:
                registry.load(adapter)
            shown = store.set_defaults(
                adapter=adapter,
                policy=policy,
                spend=None if spend is None else _spend_ask(spend),
            )
    except Refusal as refusal:
        _fail(refusal)
        return
    _print(shown.model_dump(mode="json"))


def _spend_ask(text: str) -> str | float:
    """Read ``--spend``: always, never, or a node-hour threshold above zero."""
    if text in ("always", "never"):
        return text
    try:
        value = float(text)
    except ValueError:
        value = 0.0
    if value <= 0:
        typer.echo("--spend takes always, never, or a number of node-hours above 0", err=True)
        raise typer.Exit(2)
    return value


@site_app.command("add")
def site_add(
    site_id: str,
    adapter: Annotated[
        str | None, typer.Option(help="The adapter in use; `site defaults` when left out")
    ] = None,
    config: Annotated[str, typer.Option(help="Adapter settings, as JSON or YAML")] = "{}",
    name: str | None = None,
    policy: Annotated[
        str | None, typer.Option(help="open or guarded; `site defaults` when left out")
    ] = None,
    spend: Annotated[
        str | None,
        typer.Option(help="always, never, or a node-hour threshold; `site defaults` when left out"),
    ] = None,
    skill: Annotated[
        str | None, typer.Option(help="A skill name, or the path of your own Markdown skill")
    ] = None,
) -> None:
    """Add a site."""
    store = SiteStore(_paths().sites_file)
    try:
        defaults = store.defaults()
        adapter = adapter or defaults.adapter
        loaded: Any = yaml.safe_load(config) or {}
        if not isinstance(loaded, dict):
            typer.echo("config must be a mapping", err=True)
            raise typer.Exit(2)
        settings = cast(dict[str, Any], loaded)
        registry.validate_config(adapter, settings)
        ask = defaults.spend if spend is None else _spend_ask(spend)
        entry = SiteEntry.model_validate(
            {
                "id": site_id,
                "name": name,
                "adapter": adapter,
                "config": settings,
                "policy": policy or defaults.policy,
                "spend": {"ask": ask},
                "skill": skill,
            }
        )
        added = store.add(entry)
    except Refusal as refusal:
        _fail(refusal)
        return
    _saved(added)


@site_app.command("catalog")
def site_catalog(
    schema: Annotated[bool, typer.Option(help="Print the schema of a catalog site file")] = False,
) -> None:
    """List the sites relay ships."""
    if schema:
        _print(catalog.schema())
        return
    _print([entry.model_dump(mode="json") for entry in catalog.sites()])


@site_app.command("add-from-catalog")
def site_add_from_catalog(catalog_id: str, site_id: str | None = None) -> None:
    """Copy a catalog site into your sites file."""
    try:
        added = SiteStore(_paths().sites_file).add_from_catalog(catalog.site(catalog_id), site_id)
    except Refusal as refusal:
        _fail(refusal)
        return
    _saved(added)


@site_app.command("edit")
def site_edit(
    site_id: str,
    changes: Annotated[str, typer.Argument(help="Top-level field changes, as JSON or YAML")],
) -> None:
    """Change a site's fields."""
    try:
        loaded = yaml.safe_load(changes)
        if not isinstance(loaded, dict):
            typer.echo("changes must be a mapping", err=True)
            raise typer.Exit(2)
        edited = SiteStore(_paths().sites_file).edit(site_id, dict(loaded))  # pyright: ignore[reportUnknownArgumentType]
    except Refusal as refusal:
        _fail(refusal)
        return
    _saved(edited)


def _discover_local_clio_endpoints() -> list[tuple[str, str]]:
    """Return ``(base_url, bearer_token)`` candidates for a running local CLIO agent server."""
    candidates: list[tuple[str, str]] = []
    seen: set[str] = set()

    def add(url: str, token: str) -> None:
        cleaned = url.strip().rstrip("/")
        if not cleaned or cleaned in seen:
            return
        seen.add(cleaned)
        candidates.append((cleaned, token))

    env_url = os.environ.get("CLIO_API_URL", "").strip()
    env_token = os.environ.get("CLIO_API_TOKEN", "").strip()
    if env_url:
        add(env_url, env_token)

    runtime_bases: list[Path] = []
    for env_name in (
        "CLIO_RUNTIME_STATE_DIR",
        "CLIO_HOST_STATE_DIR",
        "CLIO_RUNTIME_DIR",
        "XDG_RUNTIME_DIR",
    ):
        raw = os.environ.get(env_name, "").strip()
        if raw:
            base = Path(raw)
            runtime_bases.append(base / "clio-agent" if env_name == "XDG_RUNTIME_DIR" else base)
    for home_env in ("CLIO_AGENT_HOME", "CLIO_USER_DIR"):
        raw_home = os.environ.get(home_env, "").strip()
        if raw_home:
            runtime_bases.append(Path(raw_home) / "state")
    try:
        from platformdirs import user_runtime_dir, user_state_dir

        runtime_bases.append(Path(user_state_dir("clio-agent", appauthor=False)))
        runtime_bases.append(Path(user_runtime_dir("clio-agent", appauthor=False)))
        runtime_bases.append(Path(user_state_dir("clio-agent")))
        runtime_bases.append(Path(user_runtime_dir("clio-agent")))
    except ImportError:
        pass
    home = Path.home()
    runtime_bases.extend(
        [
            home / ".local" / "state" / "clio-agent",
            home / ".config" / "clio-agent" / "runtime",
        ]
    )
    runtime_dirs: list[Path] = []
    for base in runtime_bases:
        runtime_dirs.append(base / "gact-servers")
        runtime_dirs.append(base)
    for directory in runtime_dirs:
        if not directory.is_dir():
            continue
        try:
            files = sorted(directory.glob("*.json"))
        except OSError:
            continue
        for meta_file in files:
            try:
                loaded: object = json.loads(meta_file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(loaded, dict):
                continue
            info = cast(dict[str, Any], loaded)
            raw_url = info.get("url") or info.get("api_url") or info.get("base_url")
            url = raw_url if isinstance(raw_url, str) else ""
            if not url:
                raw_host = info.get("host")
                host = raw_host if isinstance(raw_host, str) and raw_host else "127.0.0.1"
                port = info.get("port")
                if (
                    host in ("127.0.0.1", "localhost", "::1")
                    and isinstance(port, int)
                    and not isinstance(port, bool)
                ):
                    url = f"http://{host}:{port}"
            if not url:
                continue
            tok = (
                info.get("bearer_token") or info.get("token") or info.get("api_token") or env_token
            )
            add(url, tok if isinstance(tok, str) else "")

    add("http://127.0.0.1:17800", env_token)
    return candidates


def _recall_site_delegations(site_id: str, *, timeout_s: float = 5.0) -> None:
    """Best-effort ask a running local CLIO agent server to recall delegations for ``site_id``."""
    import urllib.error
    import urllib.parse
    import urllib.request

    for base_url, token in _discover_local_clio_endpoints():
        headers: dict[str, str] = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        list_url = f"{base_url}/v1/auth/delegations?site={urllib.parse.quote(site_id, safe='')}"
        req = urllib.request.Request(list_url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                raw_body = resp.read().decode("utf-8", "replace")
        except (urllib.error.URLError, TimeoutError, OSError):
            continue
        try:
            parsed: object = json.loads(raw_body)
        except json.JSONDecodeError:
            continue
        items: list[object]
        if isinstance(parsed, list):
            items = cast(list[object], parsed)
        elif isinstance(parsed, dict):
            raw_list = cast(dict[str, Any], parsed).get("delegations")
            items = cast(list[object], raw_list) if isinstance(raw_list, list) else []
        else:
            items = []
        for item in items:
            if not isinstance(item, dict):
                continue
            entry = cast(dict[str, Any], item)
            status = str(entry.get("state") or entry.get("status") or "").lower()
            if status in ("ended", "revoked", "recalled", "expired", "released"):
                continue
            del_id = entry.get("delegation_id") or entry.get("id")
            if not isinstance(del_id, str) or not del_id:
                continue
            recall_url = (
                f"{base_url}/v1/auth/delegations/{urllib.parse.quote(del_id, safe='')}/recall"
            )
            recall_req = urllib.request.Request(
                recall_url,
                data=b"{}",
                headers={**headers, "Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(recall_req, timeout=timeout_s):
                    pass
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                typer.echo(
                    f"warning: could not recall delegation {del_id} for {site_id}: {exc}",
                    err=True,
                )
        return


@site_app.command("remove")
def site_remove(site_id: str) -> None:
    """Remove a site."""
    store = SiteStore(_paths().sites_file)
    try:
        store.get(site_id)
    except Refusal as refusal:
        _fail(refusal)
        return
    _recall_site_delegations(site_id)
    try:
        removed = store.remove(site_id)
    except Refusal as refusal:
        _fail(refusal)
        return
    _print(removed.model_dump(mode="json"))


@site_app.command("switch")
def site_switch(site_id: str, adapter: str) -> None:
    """Make an alternative adapter the one in use."""
    try:
        switched = SiteStore(_paths().sites_file).switch(site_id, adapter)
    except Refusal as refusal:
        _fail(refusal)
        return
    _saved(switched)


@site_app.command("clean")
def site_clean(
    site_id: str,
    extra: Annotated[list[str] | None, typer.Argument(help="+json, accepted")] = None,
    yes: Annotated[bool, typer.Option("--yes", help="Skip the ask: you approve here")] = False,
    remove_spack: Annotated[
        bool,
        typer.Option(
            help="Delete the Spack store and JARVIS's Miniforge too; rebuilding them takes hours"
        ),
    ] = False,
    forget_decisions: Annotated[
        bool,
        typer.Option(help="Delete JARVIS's recorded install answers; they are asked again"),
    ] = False,
    remove_outputs: Annotated[
        bool,
        typer.Option(
            help="Delete what relay's runs and file uploads wrote outside its directories too"
        ),
    ] = False,
    wait_s: Annotated[float, typer.Option(help="How long to wait for the answer")] = 600.0,
) -> None:
    """Remove relay's deployment on a site, so the next use deploys it again.

    It stops relay's processes there first, and keeps the Spack store, JARVIS's
    recorded install answers and the runs' outputs outside relay's directories
    unless told.
    """
    from clio_relay import site_clean as cleaning
    from clio_relay.adapters.hooks import ask_text
    from clio_relay.surface.service import RelayService

    _json_flag(extra)

    async def approved(service: RelayService, planned: dict[str, Any]) -> bool:
        if yes:
            return True
        title, yes_text, no_text = cleaning.plan_meanings(planned)
        ask = await service.ask_provider.approve(
            site=service.site(site_id),
            operation_id=None,
            message=cleaning.describe_plan(planned),
            binding={"action": "site_clean", **planned},
            title=title,
            yes=yes_text,
            no=no_text,
            plain=False,
        )
        if service.asks.get(ask.ask_id) is None:
            service.asks.put(ask.ask_id, ask)
        if sys.stdin.isatty():
            if typer.confirm(ask_text(ask), default=False, err=True):
                service.answer(ask.ask_id, "accept", {"approve": True}, by="cli")
            else:
                service.answer(ask.ask_id, "decline", by="cli")
        else:
            page = service.ask_provider.page_address(ask)
            where = f"Answer at {page}" if page else f"Answer: clio-relay asks answer {ask.ask_id}"
            typer.echo(f"waiting for ask {ask.ask_id}: {ask.message} {where}", err=True)
        deadline = asyncio.get_running_loop().time() + wait_s
        while True:
            current = service.asks.get(ask.ask_id)
            state = current.state if current is not None else "cancelled"
            if state != "pending":
                return state == "accepted"
            if asyncio.get_running_loop().time() > deadline:
                service.answer(ask.ask_id, "cancel", by="cli")
                return False
            await asyncio.sleep(1.0)

    async def go() -> dict[str, Any]:
        service = RelayService(_paths())
        try:
            planned = await cleaning.plan(
                service,
                site_id,
                remove_spack=remove_spack,
                forget_decisions=forget_decisions,
                remove_outputs=remove_outputs,
            )
            if not await approved(service, planned):
                raise Refusal(RefusalReason.POLICY_REFUSED, f"cleaning {site_id} was not approved")
            return await cleaning.clean(service, planned)
        finally:
            await service.close()

    try:
        _print(asyncio.run(go()))
    except Refusal as refusal:
        _fail(refusal)


def _run_vault_cli(
    site: str,
    op: str,
    *,
    handoff_path: str | None = None,
    bundle: bytes | None = None,
    delegation_id: str | None = None,
) -> None:
    from clio_relay.adapters.base import VaultOp
    from clio_relay.surface.service import RelayService

    async def go() -> dict[str, Any]:
        service = RelayService(_paths())
        try:
            return await service.vault(
                site,
                cast(VaultOp, op),
                handoff_path=handoff_path,
                bundle=bundle,
                delegation_id=delegation_id,
            )
        finally:
            await service.close()

    try:
        _print(asyncio.run(go()))
    except Refusal as refusal:
        _fail(refusal)


@vault_app.command("where")
def vault_where(
    site: Annotated[str, typer.Option("--site", help="The site id.")],
) -> None:
    """Inspect where a site's CLIO token vault lives and whether it is supported."""
    _run_vault_cli(site, "where")


@vault_app.command("receive")
def vault_receive(
    site: Annotated[str, typer.Option("--site", help="The site id.")],
    handoff_file: Annotated[
        Path | None,
        typer.Option(
            "--handoff-file",
            help="One-shot handoff file containing the bundle JSON; deleted before delivery. "
            "Reads stdin when omitted.",
        ),
    ] = None,
) -> None:
    """Deliver a delegated credential bundle to a site's CLIO token vault."""
    if handoff_file is not None:
        _run_vault_cli(site, "receive", handoff_path=str(handoff_file))
    else:
        bundle = sys.stdin.buffer.read()
        _run_vault_cli(site, "receive", bundle=bundle)


@vault_app.command("release")
def vault_release(
    site: Annotated[str, typer.Option("--site", help="The site id.")],
    delegation: Annotated[str, typer.Option("--delegation", help="Delegation id to release.")],
) -> None:
    """Release a delegation from a site's CLIO token vault."""
    _run_vault_cli(site, "release", delegation_id=delegation)


@vault_app.command("list")
def vault_list(
    site: Annotated[str, typer.Option("--site", help="The site id.")],
) -> None:
    """List credential entries currently stored in a site's CLIO token vault."""
    _run_vault_cli(site, "list")


def main() -> None:
    """Entry point."""
    try:
        app()
    except KeyboardInterrupt:
        sys.exit(130)
