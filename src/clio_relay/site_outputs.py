"""Where a site's runs write: the outputs directory, outside relay's own directories.

``site clean`` deletes relay's deployment on a site, so a run's outputs never
belong there. Each adapter that runs on a site has an ``outputs_dir`` setting,
refused when it is inside relay's own directory. Unset, it is this relay
instance's own (:func:`instance_outputs_dir`): :data:`OUTPUTS_DIR_ENV` when
relay is launched with it, else ``<OUTPUTS_DIR>/<instance id>`` under the home
directory. So two relays on one account never share a run folder, and a site
entry or a launch setting names another. The adapter hands it to JARVIS's site
script as :data:`OUTPUTS_ENV` in the job's environment (:func:`with_outputs`),
which runs the pipeline in a JARVIS root whose shared directory it is
(:mod:`clio_relay.jarvis_installs`). So each pipeline writes ``<outputs>/<operation
id>``, which outlives the job directory and relay's own.
"""

from __future__ import annotations

import os
import posixpath
import secrets
from collections.abc import Mapping
from pathlib import Path

from clio_relay.jobs.spec import JobSpec

SITE_AREA = ".clio-relay"
"""Relay's own directory on a site account, relative to the home directory.

It holds what belongs to the account, not to a transport: relay's JARVIS root,
Spack, job directories and staged content. Every adapter that runs on the
account (``ssh``, ``worker`` on any link, ``tapis`` on a host relay registered)
defaults to it, so a change of adapter or link finds the same setup.
"""
OUTPUTS_ENV = "CLIO_RELAY_OUTPUTS"
"""The site script's setting naming the outputs directory; the script unsets it."""
OUTPUTS_DIR = "clio-relay-runs"
"""The directory under the home directory that holds each relay instance's own run folder."""
OUTPUTS_DIR_ENV = "CLIO_RELAY_OUTPUTS_DIR"
"""The launch setting naming this relay's outputs directory on every site that names none."""
INSTANCE_FILE = "instance"
"""In relay's state directory: this relay instance's id, which names its run folder."""
HELP = (
    "Where runs write their outputs (JARVIS's shared directory, and a case's run_dir), "
    "relative to the home directory or absolute. Unset, it is this CLIO install's own folder: "
    "CLIO_RELAY_OUTPUTS_DIR when CLIO sets it, else clio-relay-runs/<instance id>, so two "
    "CLIO installs never share one. It must be outside CLIO's own directory on the site, "
    "which site clean deletes; site clean keeps it unless the person asks otherwise"
)


def instance_id(state_dir: Path) -> str:
    """Return this relay instance's id, kept in ``state_dir``; the first call makes it.

    Two relays started at once on one state directory both read the one id written first.
    """
    path = state_dir / INSTANCE_FILE
    try:
        found = path.read_text("utf-8").strip()
    except FileNotFoundError:
        found = ""
    if found:
        return found
    state_dir.mkdir(parents=True, exist_ok=True)
    made = secrets.token_hex(6)
    try:
        with path.open("x", encoding="utf-8") as handle:
            handle.write(made + "\n")
        return made
    except FileExistsError:
        return path.read_text("utf-8").strip() or made


def instance_outputs_dir(state_dir: Path, environ: Mapping[str, str] | None = None) -> str:
    """Return the outputs directory of every site of this relay's that names none.

    :data:`OUTPUTS_DIR_ENV` when relay is launched with it, else this instance's
    own folder, ``<OUTPUTS_DIR>/<instance id>``, relative to the home directory.
    """
    chosen = (os.environ if environ is None else environ).get(OUTPUTS_DIR_ENV, "").strip()
    return chosen or f"{OUTPUTS_DIR}/{instance_id(state_dir)}"


def _home_relative(path: str) -> str:
    """Return ``path`` with ``~/`` dropped and no trailing slash: relative paths are from home."""
    found = path.strip()
    found = "" if found == "~" else found.removeprefix("~/")
    return posixpath.normpath(found) if found else ""


def check_outputs_dir(outputs: str | None, *own: str | None) -> str | None:
    """Return the outputs directory, refusing one that is one of relay's ``own`` or inside it.

    A relative path and a ``~/`` path are both from the home directory, so they
    compare; an absolute one compares with an absolute directory only. ``None``
    (unset, relay's instance default applies) passes.
    """
    if outputs is None:
        return None
    found = _home_relative(outputs)
    if found in ("", "."):
        raise ValueError("outputs_dir must be a directory of its own, not the home directory")
    for home in own:
        mine = _home_relative(home or "")
        if not mine or found.startswith("/") != mine.startswith("/"):
            continue
        if found == mine or found.startswith(mine.rstrip("/") + "/") or mine == ".":
            raise ValueError(
                f"outputs_dir {outputs} is inside relay's own directory {home}, which site "
                "clean deletes; pick a directory outside it"
            )
    return outputs


def dir_facts(own: str | None, outputs: str | None) -> dict[str, str | None]:
    """Return describe's facts on relay's ``own`` directory and the site's outputs directory."""
    return {"remote_dir": own, "outputs_dir": outputs}


def with_outputs(spec: JobSpec, outputs: str | None) -> JobSpec:
    """Return ``spec`` with the site's outputs directory for JARVIS's site script, if set."""
    if not outputs:
        return spec
    return spec.model_copy(update={"environment": {**spec.environment, OUTPUTS_ENV: outputs}})
