"""Suite-wide pytest configuration."""

from __future__ import annotations

import os

import pytest

from clio_relay.adapters import registry
from clio_relay.testing.fixture_adapter import FixtureAdapter

# The fixture adapter is not an entry point of the shipped distribution, so the
# suite registers it in process. A test that starts relay as a subprocess uses
# ``tests.contracts.conftest.RELAY_ENTRY``, which registers it there too.
registry.register(FixtureAdapter)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Deselect tests marked ``release_platform`` for the other platform.

    Deselection, not a skip: a POSIX-only test is not part of a Windows run.
    """
    here = "windows" if os.name == "nt" else "posix"
    kept: list[pytest.Item] = []
    for item in items:
        markers = list(item.iter_markers(name="release_platform"))
        if len(markers) > 1 or any(
            m.kwargs or m.args not in (("posix",), ("windows",)) for m in markers
        ):
            raise pytest.UsageError(f"{item.nodeid}: use one release_platform('posix'|'windows')")
        if not markers or markers[0].args[0] == here:
            kept.append(item)
    items[:] = kept
