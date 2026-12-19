"""The ``files`` scripts, run with the local ``sh`` in place of a site.

A local transport stands in for ssh, so these check the shell the site would
run: where paths land, chunked writes and their retries, and delete.
"""

from __future__ import annotations

import os
from collections.abc import Awaitable
from pathlib import Path

import pytest

from clio_relay.adapters.ssh import SshConfig
from clio_relay.adapters.ssh.files import SshFileAccess
from clio_relay.adapters.ssh.transport import Completed, SshTransport, run_process
from clio_relay.jobs.handles import StallReport
from clio_relay.jobs.refusals import Refusal, RefusalReason

pytestmark = [pytest.mark.release_platform("posix"), pytest.mark.asyncio]


class LocalTransport(SshTransport):
    """Runs each script with ``sh`` here, with ``HOME`` set to a test directory."""

    def __init__(self, home: Path) -> None:
        super().__init__(SshConfig(ssh_profile="local"), site_id="local", state_dir=home)
        self.home = home

    async def ssh(
        self,
        script: str,
        *,
        data: bytes | None = None,
        timeout_s: float | None,
        max_output_bytes: int | None = None,
        what: str = "the site",
        check_timeout: bool = True,
        hold_stdin: bool = False,
        on_stall: StallReport | None = None,
        retry: bool = True,
    ) -> Completed:
        env = {**os.environ, "HOME": str(self.home)}
        return await run_process(
            ["sh", "-c", script], timeout_s=timeout_s, stdin=data or b"", env=env
        )


@pytest.fixture
def home(tmp_path: Path) -> Path:
    path = tmp_path / "home"
    path.mkdir()
    return path


@pytest.fixture
def files(home: Path) -> SshFileAccess:
    return SshFileAccess(LocalTransport(home), remote_dir="relay", timeout_s=60)


async def refusal(call: Awaitable[object]) -> Refusal:
    with pytest.raises(Refusal) as refused:
        await call
    return refused.value


@pytest.mark.parametrize("path", ["../out.txt", "a/../../out.txt", "~other/x"])
async def test_paths_that_leave_the_work_dir_are_refused(files: SshFileAccess, path: str) -> None:
    refused = await refusal(files.write(path, b"x"))
    assert refused.reason == RefusalReason.INVALID_ARGUMENTS
