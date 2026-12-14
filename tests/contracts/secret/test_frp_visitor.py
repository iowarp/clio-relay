"""Relay's own frp visitor: the files it accepts and the wire it speaks (RL20)."""

from __future__ import annotations

from pathlib import Path

import pytest

from clio_relay.frp_visitor.config import ConfigError, load
from clio_relay.frp_visitor.pipe import ProtocolError
from clio_relay.frp_visitor.wire import (
    NAT_HOLE_SID,
    pack,
    seal,
    unseal,
)
from clio_relay.frp_visitor.wire import parse as parse_message
from clio_relay.serve import frp


def common(protocol: str = "tcp") -> frp.Common:
    ca = "/ca.pem" if protocol == "wss" else None
    return frp.Common(address="relay.example.org", port=443, protocol=protocol, ca_file=ca)


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "visitor.toml"
    path.write_text(text, encoding="utf-8")
    return path


def test_a_missing_secret_is_refused_by_name(tmp_path: Path) -> None:
    text = frp.render_visitor(common(), [("web", 41000)], "op", direct=False)
    with pytest.raises(ConfigError, match=frp.ENV_SECRET_KEY):
        load(write(tmp_path, text), {frp.ENV_TOKEN: "frp-token"})


def test_sealed_datagrams_open_only_with_the_secret() -> None:
    body = {"transaction_id": "t", "sid": "s", "response": True, "nonce": "000"}
    sealed = seal(pack(NAT_HOLE_SID, body), "secret")
    assert sealed[16:] != seal(pack(NAT_HOLE_SID, body), "secret")[16:]
    assert parse_message(unseal(sealed, "secret")) == (NAT_HOLE_SID, body)
    with pytest.raises(ProtocolError):
        parse_message(unseal(sealed, "other"))
