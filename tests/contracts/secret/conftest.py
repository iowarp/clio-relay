"""Shared setup for the Tapis secret tests.

``test_tapis_register`` logs in to the ``fx-ssh`` fixture site. Its env file, at
``$CLIO_RELAY_FIXTURES_ENV`` or the default path, must exist: without it the tests
fail, never skip.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface.settings import RelayPaths


def add_site(paths: RelayPaths, data: dict[str, Any]) -> SiteEntry:
    return SiteStore(paths.sites_file).add(SiteEntry.model_validate(data))


DEFAULT_ENV = Path.home() / "clio-relay-rework" / "state" / "w2-fixtures" / "fixtures.env"


def read_fixtures_env() -> dict[str, str]:
    configured = os.environ.get("CLIO_RELAY_FIXTURES_ENV")
    path = Path(configured) if configured else DEFAULT_ENV
    if not path.is_file():
        pytest.fail(
            f"the fixture sites' env file {path} is missing: start them with "
            "scripts/ares/fixtures.sh up, or set CLIO_RELAY_FIXTURES_ENV",
            pytrace=False,
        )
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.removeprefix("export ").partition("=")
        values[key.strip()] = value.strip().strip("'\"")
    return values


@pytest.fixture(scope="session")
def fx() -> dict[str, str]:
    """The fixture sites' addresses and accounts; a missing env file fails the test."""
    return read_fixtures_env()
