"""Shared setup for the guard's policy and package tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from clio_relay.adapters.hooks import Ask, HookContext
from clio_relay.guard import Guard, create_guard
from clio_relay.jobs.records import OperationRecord, OperationState, RecordStore
from clio_relay.sites.models import SiteEntry

from ..conftest import listed as listed
from ..conftest import make_repo as make_repo


def site(policy: str = "guarded", site_id: str = "hpc", **extra: Any) -> SiteEntry:
    return SiteEntry.model_validate(
        {"id": site_id, "adapter": "fixture", "policy": policy, **extra}
    )


def context_for(tmp_path: Path) -> HookContext:
    config = tmp_path / "config"
    config.mkdir(exist_ok=True)
    return HookContext(
        state_dir=tmp_path / "state",
        asks=RecordStore(tmp_path / "state" / "asks", Ask),
        settings={"config_dir": str(config)},
    )


@pytest.fixture
def guard(tmp_path: Path) -> Guard:
    return create_guard(context_for(tmp_path))


def stage(
    guard: Guard,
    repo_dir: Path,
    name: str,
    git: dict[str, str] | None = None,
    site_id: str = "hpc",
) -> str:
    """List package ``name`` into the site's catalog, beside what it held, and return its digest."""
    item = listed(repo_dir, name, git)
    kept = [{"name": e.name, "digest": e.digest} for e in guard.packages.all(site_id)]
    guard.packages.store(site_id, [item, *kept])
    return item["digest"]


def answer(
    guard: Guard,
    ask_id: str,
    site_id: str,
    message: str,
    binding: dict[str, Any],
    *,
    state: str = "accepted",
    operation_id: str = "op-1",
) -> Ask:
    """Store an approve ask for ``binding`` the way relay's ask provider does, and answer it.

    The operation that asked is recorded too, waiting on the answer, unless it already is.
    """
    ask = Ask(
        ask_id=ask_id, kind="approve", site=site_id, operation_id=operation_id, message=message
    )
    ask.bind(binding)
    if state == "accepted":
        ask.resolve("accepted", {"action": "accept", "content": {"approve": True}}, "test")
    elif state == "declined":
        ask.resolve("declined", {"action": "decline"}, "test")
    guard.context.asks.put(ask_id, ask)
    if guard.operations.get(operation_id) is None:
        record = OperationRecord(
            operation_id=operation_id,
            kind="run",
            site=site_id,
            adapter="fixture",
            spec={},
            spec_digest="0" * 64,
            state=OperationState.AWAITING_INPUT,
            asks=[ask_id],
        )
        guard.operations.put(operation_id, record)
    return ask
