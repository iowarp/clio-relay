"""RelayService with the guard hook: what a guarded site refuses (LQ16, LQ18)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from clio_relay.adapters.hooks import set_hook
from clio_relay.guard import Guard, create_guard
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths


@pytest.fixture
def service(tmp_path: Path) -> Iterator[RelayService]:
    set_hook("guard", create_guard)
    paths = RelayPaths(config_dir=tmp_path / "config", state_dir=tmp_path / "state")
    store = SiteStore(paths.sites_file)
    for site_id, policy in (("hpc", "guarded"), ("lab", "open")):
        store.add(
            SiteEntry.model_validate(
                {
                    "id": site_id,
                    "adapter": "fixture",
                    "config": {"queue_s": 0.1, "run_s": 0.1},
                    "policy": policy,
                    "spend": {"ask": "never"},
                }
            )
        )
    try:
        yield RelayService(paths)
    finally:
        set_hook("guard", None)


@pytest.mark.asyncio
async def test_the_service_uses_the_guard(service: RelayService) -> None:
    assert isinstance(service.guard, Guard)


@pytest.mark.asyncio
async def test_a_guarded_site_records_nothing_for_a_free_form_run(service: RelayService) -> None:
    with pytest.raises(Refusal) as raised:
        await service.start_run("hpc", JobSpec(executable="bash", arguments=["-c", "rm -rf ~"]))
    assert raised.value.reason == RefusalReason.POLICY_REFUSED
    assert raised.value.data["next_step"] == "package_review"
    assert service.operations.all() == []


@pytest.mark.asyncio
async def test_an_open_site_records_nothing_for_a_bare_run_and_says_how_to_package_it(
    service: RelayService,
) -> None:
    with pytest.raises(Refusal) as raised:
        await service.start_run("lab", JobSpec(executable="hostname"))
    assert raised.value.reason == RefusalReason.POLICY_REFUSED
    assert raised.value.data["next_step"] == "package"
    assert "packages(op='new'" in raised.value.data["how"]
    assert service.operations.all() == []


@pytest.mark.asyncio
async def test_a_scheduler_command_through_exec_is_refused_before_it_reaches_the_site(
    service: RelayService,
) -> None:
    for where in ("lab", "hpc"):
        with pytest.raises(Refusal) as raised:
            await service.exec(where, ["bash", "-c", "sbatch job.sh"], max_output_bytes=4096)
        assert raised.value.reason == RefusalReason.POLICY_REFUSED
        assert raised.value.data["program"] == "sbatch"
        assert raised.value.data["next_step"] == "package"


@pytest.mark.asyncio
async def test_guarded_exec_runs_read_only_commands_only(service: RelayService) -> None:
    with pytest.raises(Refusal) as raised:
        await service.exec("hpc", ["rm", "-rf", "/scratch"], max_output_bytes=4096)
    assert raised.value.reason == RefusalReason.POLICY_REFUSED
    assert "squeue" in raised.value.data["read_only"]
    done = await service.exec("hpc", ["hostname"], max_output_bytes=4096)
    assert done["stdout"] == "fixture-login-1\n"
    lab = await service.exec("lab", ["echo", "anything"], max_output_bytes=4096)
    assert lab["stdout"] == "anything\n"


@pytest.mark.asyncio
async def test_exec_runs_under_the_login_allowance_where_exec_is_a_shell(
    service: RelayService, monkeypatch: pytest.MonkeyPatch
) -> None:
    from clio_relay.testing.fixture_adapter import FixtureAdapter

    seen: list[list[str]] = []
    plain = FixtureAdapter.exec

    async def recording(self: FixtureAdapter, command: list[str], **kwargs: Any) -> object:
        seen.append(command)
        return await plain(self, command[-2:] if command[:2] == ["sh", "-c"] else command, **kwargs)

    monkeypatch.setattr(FixtureAdapter, "exec", recording)
    untouched = await service.exec("lab", ["echo", "anything"], max_output_bytes=4096)
    assert seen[-1] == ["echo", "anything"] and "login_allowance" not in untouched

    monkeypatch.setattr(FixtureAdapter, "exec_is_a_shell", True)
    done = await service.exec("lab", ["echo", "anything"], max_output_bytes=4096)
    assert seen[-1][:2] == ["sh", "-c"] and seen[-1][-3:] == ["clio-light", "echo", "anything"]
    assert "ulimit -S -v 16777216" in seen[-1][2] and "ulimit -S -t 600" in seen[-1][2]
    assert done["stdout"] == "anything\n" and done["argv"] == ["echo", "anything"]
    assert done["login_allowance"] == {
        "memory_mb": 4096,
        "cpu_seconds": 600,
        "wall_clock": "no limit",
        "for": "looking and preparing on the login side; results are package runs",
    }
    assert "over_allowance" not in done

    read = await service.exec("lab", ["hostname"], max_output_bytes=4096, read_only=True)
    assert seen[-1] == ["hostname"] and "login_allowance" not in read
