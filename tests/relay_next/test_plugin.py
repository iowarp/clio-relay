"""Relay's part of the CLIO plugin agrees with the server."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from clio_relay.surface.a2ui import RELAY_CATALOG_ID
from clio_relay.surface.a2ui.components import COMPONENTS
from clio_relay.surface.settings import RelayPaths

ROOT = Path(__file__).resolve().parents[2]
PLUGIN = ROOT / "plugin"
CATALOG = PLUGIN / "ai.iowarp.clio" / "a2ui" / "clio-relay-compute"


def _json(path: Path) -> Any:
    return json.loads(path.read_text("utf-8"))


def test_the_shipped_catalog_is_the_components_the_page_draws_with() -> None:
    catalog = _json(CATALOG / "catalog.json")
    clio = _json(CATALOG / "catalog.clio.json")
    assert catalog["catalogId"] == clio["catalogId"] == RELAY_CATALOG_ID
    assert set(catalog["components"]) == set(COMPONENTS)
    assert set(clio["implements"]) == set(COMPONENTS)
    assert all(row["kernel"] == name for name, row in clio["implements"].items())
    assert {"openUrl", "includes"} <= set(catalog["functions"])
    assert {"$ref": "#/functions/includes"} in catalog["$defs"]["anyFunction"]["oneOf"]
    refs = set(re.findall(r"#/components/([\w.-]+)", json.dumps(catalog)))
    assert refs == set(COMPONENTS)
    assert (CATALOG / clio["instructions"]).is_file()


def test_the_launch_env_the_marketplace_sets_maps_to_relay_paths() -> None:
    # The marketplace's plugins/clio-relay/mcp.json sets these; its setup file is
    # config/sites.yaml under the plugin's data folder.
    launched = {
        "CLIO_RELAY_CONFIG_DIR": "/plugin-data/config",
        "CLIO_RELAY_STATE_DIR": "/plugin-data/state",
        "CLIO_RELAY_GRANT_FILE_GLOBUS": "/plugin-data/accounts/globus.json",
    }
    paths = RelayPaths.from_env(launched)
    assert paths.config_dir == Path("/plugin-data/config")
    assert paths.state_dir == Path("/plugin-data/state")
    assert paths.grant_files == {"globus": Path("/plugin-data/accounts/globus.json")}
    assert paths.sites_file == Path("/plugin-data/config/sites.yaml")


def test_plugin_keeps_only_what_relay_owns() -> None:
    # The marketplace owns the manifest, launch, skills and server project.
    shipped = {path.relative_to(PLUGIN).parts[0] for path in PLUGIN.rglob("*") if path.is_file()}
    assert shipped == {"README.md", "ai.iowarp.clio"}
