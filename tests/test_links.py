"""The link factory: one protocol name, one typed path, one fallback rule."""

from __future__ import annotations

import pytest

from clio_relay.links import (
    Fallback,
    FrpRoute,
    LinkPort,
    LinkSpec,
    SshRoute,
    protocol_of,
    read_path,
    site_proxies,
)

START = "2026-01-01 00:00:00.000 [I] [relay/visitor] start relay frp visitor for config file [x]"
OPENED = (
    "2026-01-01 00:00:03.000 [I] [relay/visitor] [v] establishing nat hole connection successful"
)
FAILED = "2026-01-01 00:00:09.000 [W] [relay/visitor] [v] make hole error: timeout"
FELL = "2026-01-01 00:00:12.000 [E] [relay/visitor] [v] open tunnel error: open tunnel timeout"


def test_older_link_names_mean_the_same_protocols() -> None:
    assert [protocol_of(n) for n in ("ssh_forward", "brokered_tcp", "udp_rendezvous")] == [
        "ssh",
        "stcp",
        "xtcp",
    ]
    with pytest.raises(ValueError, match="ssh, stcp, xtcp"):
        protocol_of("quic")


def test_a_direct_site_holds_the_rendezvous_proxy_it_falls_back_to() -> None:
    assert site_proxies("ssh", "p") == []
    assert site_proxies("stcp", "p") == [("stcp", "p")]
    assert site_proxies("xtcp", "p") == [("stcp", "p"), ("xtcp", "p-p2p")]


def test_a_failed_punch_is_a_typed_fallback_and_a_new_punch_clears_it() -> None:
    assert read_path("xtcp", [START]).carrying is None
    assert read_path("xtcp", [START, OPENED]).carrying == "xtcp"

    failed = read_path("xtcp", [START, FAILED, FELL])
    assert failed.carrying == "stcp"
    assert failed.fallback == Fallback(to="stcp", reason="make hole error: timeout")
    assert "make hole error: timeout" in failed.note

    timed_out = read_path("xtcp", [START, FELL], wait_s=4)
    assert timed_out.fallback == Fallback(to="stcp", reason="no direct path within 4 s")

    assert read_path("xtcp", [START, FAILED, START]).fallback is None
    assert read_path("xtcp", [START, FAILED, OPENED]).carrying == "xtcp"


def test_only_a_direct_link_reads_its_log_for_a_path() -> None:
    for protocol in ("ssh", "stcp"):
        path = read_path(protocol, [FAILED, FELL])
        assert (path.carrying, path.fallback) == (protocol, None)
    assert read_path("stcp", [], state="down").note == "the stcp link is down"


def test_a_link_spec_names_what_its_protocol_needs() -> None:
    port = (LinkPort("p", 0, 8765),)
    route = FrpRoute(address="h", port=7000, protocol="tcp", token="t", secret="s")
    with pytest.raises(ValueError, match="at least one port"):
        LinkSpec(protocol="stcp", ports=(), frp=route)
    with pytest.raises(ValueError, match="ssh command"):
        LinkSpec(protocol="ssh", ports=port, frp=route)
    with pytest.raises(ValueError, match="rendezvous host"):
        LinkSpec(protocol="xtcp", ports=port, ssh=SshRoute(base=("ssh",), destination="d"))
