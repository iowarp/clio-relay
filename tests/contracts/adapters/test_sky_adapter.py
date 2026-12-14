"""The ``sky`` adapter (RL14) through its real bridge, against a stand-in ``sky`` package.

The adapter runs ``bridge.py`` in a separate Python, as it runs SkyPilot's own
environment in use. Here that Python is this one, with the stand-in package on
``PYTHONPATH``; it runs managed jobs as local processes and prices from a fixed
table. These are mock results, never live passes.
"""

from __future__ import annotations

import sys
import types
from pathlib import Path
from typing import Any

import pytest

from clio_relay import identity
from clio_relay.adapters.base import AdapterContext
from clio_relay.adapters.sky import FAKE_SKY_PATH, SkyAdapter, SkyConfig
from clio_relay.jobs.content import ContentStore
from clio_relay.testing.conformance import AdapterConformance, ConformanceTarget

pytestmark = pytest.mark.release_platform("posix")


def local_config(tmp_path: Path) -> dict[str, Any]:
    return {
        "python": sys.executable,
        "infra": "aws",
        "cpus": "2+",
        "env": {"PYTHONPATH": str(FAKE_SKY_PATH), "FAKE_SKY_ROOT": str(tmp_path / "fake-sky")},
    }


class TestSkyConformance(AdapterConformance):
    adapter = SkyAdapter

    @pytest.fixture
    def target(self, tmp_path: Path) -> ConformanceTarget:
        return ConformanceTarget(
            adapter="sky",
            config=local_config(tmp_path),
            state_dir=tmp_path,
            job_timeout_s=60,
            poll_s=0.2,
        )


def _context(tmp_path: Path) -> AdapterContext:
    return AdapterContext(
        site_id="aws",
        state_dir=tmp_path / "adapter",
        content=ContentStore(tmp_path / "content"),
    )


def _build(tmp_path: Path, cls: type[SkyAdapter] = SkyAdapter, **overrides: Any) -> SkyAdapter:
    config = SkyConfig.model_validate({**local_config(tmp_path), **overrides})
    return cls(config, _context(tmp_path))


def test_secrets_come_from_relays_token_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []

    class Store:
        def secret(self, name: str) -> str | None:
            asked.append(name)
            return "from-store" if name == "aws-access-key-id" else None

    # The one store relay's sign-in page writes to (identity.shared()).
    shared = types.SimpleNamespace(context=types.SimpleNamespace(store=Store()))
    monkeypatch.setattr(identity, "shared", lambda: shared)
    credentials: dict[str, object] = {
        "provider": "aws",
        "env": {"AWS_ACCESS_KEY_ID": "aws-access-key-id"},
    }
    adapter = _build(tmp_path, credentials=credentials)
    assert adapter._credential_env() == {"AWS_ACCESS_KEY_ID": "from-store"}  # pyright: ignore[reportPrivateUsage]
    assert asked == ["aws-access-key-id"]
