"""frpc configuration at both ends, and the commands that hold the desktop port (RL20)."""

from __future__ import annotations

from pathlib import Path

import pytest

from clio_relay.serve import frp
from clio_relay.serve.forward import visitor_command

from ..serve.helpers import frp_plan

pytestmark = pytest.mark.release_platform("posix")


def common(**overrides: object) -> frp.Common:
    values: dict[str, object] = {"address": "relay.example.org", "port": 7000, "protocol": "tcp"}
    values.update(overrides)
    return frp.Common(**values)  # pyright: ignore[reportArgumentType]


def test_wss_always_verifies_the_server() -> None:
    with pytest.raises(ValueError, match="CA file"):
        common(protocol="wss").render()
    lines = common(protocol="wss", ca_file="/ca.pem", server_name="frps.example.org").render()
    assert 'transport.tls.trustedCaFile = "/ca.pem"' in lines
    assert 'transport.tls.serverName = "frps.example.org"' in lines


def test_visitor_command_keeps_secrets_in_the_environment(tmp_path: Path) -> None:
    plan = frp_plan(tmp_path)
    argv, env = visitor_command(plan, tmp_path / "fwd")
    config = (tmp_path / "fwd" / "visitor.toml").read_text(encoding="utf-8")
    assert argv[1:] == [
        "-m",
        "clio_relay.frp_visitor",
        "-c",
        str(tmp_path / "fwd" / "visitor.toml"),
    ]
    assert env[frp.ENV_TOKEN] == "frp-token-value"
    assert env[frp.ENV_SECRET_KEY] == "shared-key-value"
    assert "frp-token-value" not in config
    assert "shared-key-value" not in config
    assert "frp-token-value" not in " ".join(argv)
