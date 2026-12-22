"""CLI subcommands for managing run-record memory (``clio-relay records``)."""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Annotated, Any, cast

import typer

from clio_relay.run_records.query import query_run_records
from clio_relay.run_records.settings import RunRecordSettingsStore
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths

records_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and configure run-record memory (off switch, shared paths, recorded runs).",
)


def _store() -> RunRecordSettingsStore:
    return RunRecordSettingsStore(RelayPaths.from_env().run_records_file)


@records_app.command("show")
def show(
    json_out: Annotated[bool, typer.Option("--json", help="Print JSON output.")] = False,
) -> None:
    """Show effective run-record settings and where records live."""
    paths = RelayPaths.from_env()
    effective = _store().effective()
    payload = {
        **effective.model_dump(mode="json"),
        "settings_file": str(paths.run_records_file),
        "local_dir": str(paths.run_records_dir),
    }
    if json_out:
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
        return
    status = "on" if effective.enabled else "off"
    sys.stdout.write(f"run-records: {status} (source: {effective.source})\n")
    sys.stdout.write(f"site-sharing: {'on' if effective.site_sharing else 'off'}\n")
    sys.stdout.write(f"default site records_dir: {effective.default_site_records_dir}\n")
    sys.stdout.write(f"shared_dir: {effective.shared_dir or '(none)'}\n")
    sys.stdout.write(f"local_dir: {paths.run_records_dir}\n")
    sys.stdout.write(f"settings_file: {paths.run_records_file}\n")


@records_app.command("on")
def turn_on() -> None:
    """Turn run-record memory on (record finished runs and offer past runs)."""
    _store().update(enabled=True)
    sys.stdout.write("run-records: on\n")


@records_app.command("off")
def turn_off() -> None:
    """Turn run-record memory off (nothing recorded or offered)."""
    _store().update(enabled=False)
    sys.stdout.write("run-records: off\n")


@records_app.command("set")
def configure(
    shared_dir: Annotated[
        str | None,
        typer.Option("--shared-dir", help="Shared local/mounted directory for cross-site records."),
    ] = None,
    clear_shared_dir: Annotated[
        bool,
        typer.Option("--clear-shared-dir", help="Unset shared_dir."),
    ] = False,
    site_records_dir: Annotated[
        str | None,
        typer.Option("--site-records-dir", help="Default site-side records directory."),
    ] = None,
    site_sharing: Annotated[
        bool | None,
        typer.Option("--site-sharing/--no-site-sharing", help="Enable/disable site-side sync."),
    ] = None,
) -> None:
    """Update run-record sharing settings."""
    updated = _store().update(
        shared_dir=shared_dir,
        clear_shared_dir=clear_shared_dir,
        default_site_records_dir=site_records_dir,
        site_sharing=site_sharing,
    )
    sys.stdout.write(json.dumps(updated.model_dump(mode="json"), indent=2) + "\n")


@records_app.command("list")
def list_records(
    site: Annotated[str | None, typer.Option("--site", help="Filter by site id.")] = None,
    package: Annotated[
        str | None, typer.Option("--package", help="Filter by package name.")
    ] = None,
    limit: Annotated[int, typer.Option("--limit", help="Maximum records to return.")] = 20,
    no_site_sync: Annotated[
        bool, typer.Option("--local-only", help="Read local/shared cache only without site sync.")
    ] = False,
    json_out: Annotated[bool, typer.Option("--json", help="Print full JSON records.")] = False,
) -> None:
    """List recorded past runs (returns nothing when run-record memory is off)."""
    service = RelayService(RelayPaths.from_env())
    payload = asyncio.run(
        query_run_records(
            service,
            site=site,
            package=package,
            include_site_shared=not no_site_sync,
            limit=limit,
        )
    )
    if json_out:
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
        return
    if not payload["enabled"]:
        sys.stdout.write("run-records is off; nothing recorded or offered.\n")
        return
    records = cast(list[dict[str, Any]], payload["records"])
    if not records:
        sys.stdout.write("no run records found.\n")
        return
    for rec in records:
        pkgs = ",".join(p["name"] for p in rec["problem"]["packages"]) or (
            rec["problem"]["executable"] or "command"
        )
        pace = cast(dict[str, Any], rec["timings"].get("pace") or {})
        sps = pace.get("seconds_per_step")
        rate = f"{sps:.3f}s/{pace.get('unit') or 'step'}" if isinstance(sps, int | float) else "-"
        wall = rec["timings"].get("wall_s")
        wall_s = f"{wall:.1f}s" if isinstance(wall, int | float) else "-"
        pilot_tag = " [pilot]" if rec.get("pilot") else ""
        sys.stdout.write(
            f"{rec['when']}  {rec['site']:10s}  {rec['outcome']['state']:10s}  "
            f"nodes={rec['resources']['nodes']}  wall={wall_s:7s}  rate={rate:14s}  "
            f"{pkgs}{pilot_tag}  ({rec['record_id']})\n"
        )
