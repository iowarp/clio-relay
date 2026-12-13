"""The conformance kit against a placed worker (RL7, RL11, LQ4).

RELAY_TEST_WORKER_CONFIG names a JSON file holding the worker config (an
ssh_profile that signs in without a prompt, a rendezvous, and usually a
relay_wheel). RELAY_TEST_WORKER_DIR is where relay's side keeps its state.
The worker is placed once, over one ssh pass; every test then reaches it over
the rendezvous only. A placed worker belongs to the relay home that placed it,
so every test drives it from that one home, as one relay host would.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import pytest

from clio_relay.adapters.base import AdapterContext
from clio_relay.adapters.worker.adapter import WorkerAdapter, WorkerConfig
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.records import new_id
from clio_relay.testing.conformance import AdapterConformance, ConformanceTarget

pytestmark = pytest.mark.release_platform("posix")


def _config() -> dict[str, Any]:
    raw = json.loads(Path(os.environ["RELAY_TEST_WORKER_CONFIG"]).read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return raw  # pyright: ignore[reportUnknownVariableType]


@pytest.fixture(scope="module")
def placed_home() -> Path:
    root = Path(os.environ["RELAY_TEST_WORKER_DIR"]) / new_id("placed")
    context = AdapterContext(
        site_id="conformance",
        state_dir=root / "adapter",
        content=ContentStore(root / "content"),
    )
    adapter = WorkerAdapter(WorkerConfig.model_validate(_config()), context)
    asyncio.run(adapter.connect())
    return root


class TestWorker(AdapterConformance):
    adapter = WorkerAdapter

    @pytest.fixture
    def target(self, placed_home: Path) -> ConformanceTarget:
        return ConformanceTarget(
            adapter="worker",
            config=_config(),
            state_dir=placed_home,
            job_timeout_s=float(os.environ.get("RELAY_TEST_WORKER_TIMEOUT_S", "300")),
            poll_s=1.0,
        )
