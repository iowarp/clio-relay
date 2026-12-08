"""Lock the desktop link and the cluster-side proxy renderer to ONE proxy name.

clio-relay#279 design point 2: the desktop visitor that :func:`clio_relay.links.launch`
writes and ``frpc_unit.py``'s cluster-side proxy TOML must name the EXACT same
stcp/xtcp proxies for the same cluster, or the two ends of one pairing silently
diverge. Both take the base name from ``frp_proxy_naming.canonical_proxy_name``
and the per-protocol names from :func:`clio_relay.links.site_proxies`.

The one thing this file deliberately reproduces is the ORIGINAL trap
(``cli_relay_host.py``'s ``render-frpc-config --proxy-name`` used to default
to the unrelated literal ``"relay-stcp"``): a dedicated test proves that
literal no longer equals the canonical name for an ordinary cluster.
``tests/test_cli_relay_host.py`` extends this proof through the CLI boundary.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from clio_relay.adapters.worker.frpc_unit import render_frpc_proxy_toml
from clio_relay.cluster_config import ClusterDefinition, FrpTransportConfig
from clio_relay.frp_proxy_naming import canonical_proxy_name
from clio_relay.links import FrpRoute, LinkPort, LinkProtocol, LinkSpec, launch


def _frp_definition(*, cluster: str = "ares", proxy_name: str | None = None) -> ClusterDefinition:
    return ClusterDefinition(
        name=cluster,
        ssh_host=f"{cluster}-login",
        frp_transport=FrpTransportConfig(
            server_addr="relay.example.org",
            identity_anchor="preshared_link_secret",
            proxy_name=proxy_name,
        ),
    )


@pytest.fixture(autouse=True)
def _frp_env(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    monkeypatch.setenv("CLIO_RELAY_FRP_TOKEN", "frp-token-from-env")
    monkeypatch.setenv("CLIO_RELAY_STCP_SECRET", "stcp-secret-from-env")


def _server_names(toml_text: str) -> set[str]:
    return set(re.findall(r'^serverName = "([^"]+)"$', toml_text, flags=re.MULTILINE))


def _proxy_names(toml_text: str) -> set[str]:
    return set(re.findall(r'^name = "([^"]+)"$', toml_text, flags=re.MULTILINE))


def _desktop_visitor(tmp_path: Path, protocol: LinkProtocol, base: str) -> str:
    spec = LinkSpec(
        protocol=protocol,
        ports=(LinkPort(base, 40001, 8765),),
        frp=FrpRoute(address="relay.example.org", port=7000, protocol="tcp", token="t", secret="s"),
    )
    launch(spec, tmp_path)
    return (tmp_path / "visitor.toml").read_text(encoding="utf-8")


@pytest.mark.parametrize("protocol", ["stcp", "xtcp"])
@pytest.mark.parametrize("explicit", [None, "ares-custom-proxy"])
def test_desktop_link_and_cluster_side_toml_agree_on_proxy_names(
    tmp_path: Path, protocol: LinkProtocol, explicit: str | None
) -> None:
    definition = _frp_definition(cluster="ares", proxy_name=explicit)
    base = canonical_proxy_name(definition, cluster="ares")
    assert base == (explicit or "ares-owned-session")

    site = render_frpc_proxy_toml(definition, cluster="ares", local_port=8765, protocol=protocol)
    desktop = _desktop_visitor(tmp_path, protocol, base)

    expected = {base} if protocol == "stcp" else {base, f"{base}-p2p"}
    assert _proxy_names(site) == expected
    assert _server_names(desktop) == expected


def test_canonical_name_differs_from_the_old_relay_stcp_default_trap() -> None:
    """The regression this whole slice exists to close.

    Before clio-relay#279, ``cli_relay_host.py``'s ``render-frpc-config``
    command defaulted ``--proxy-name`` to the literal ``"relay-stcp"`` --
    unrelated to what the desktop transport (or a proxy unit installed via
    ``relay-host install-proxy``) actually resolves. Locking this
    inequality means a future change that reintroduces a hardcoded literal
    default is caught here even if nobody remembers this history.
    """
    definition = _frp_definition(cluster="ares")

    canonical = canonical_proxy_name(definition, cluster="ares")

    assert canonical != "relay-stcp"
    assert canonical == "ares-owned-session"


def test_canonical_proxy_name_is_deterministic_across_repeated_calls() -> None:
    definition = _frp_definition(cluster="carbonate")

    first = canonical_proxy_name(definition, cluster="carbonate")
    second = canonical_proxy_name(definition, cluster="carbonate")

    assert first == second == "carbonate-owned-session"


def test_canonical_proxy_name_never_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pure composition: the canonical name never depends on secrets or env state."""
    monkeypatch.delenv("CLIO_RELAY_FRP_TOKEN", raising=False)
    monkeypatch.delenv("CLIO_RELAY_STCP_SECRET", raising=False)
    definition = _frp_definition(cluster="ares")

    assert canonical_proxy_name(definition, cluster="ares") == "ares-owned-session"
    assert "CLIO_RELAY_FRP_TOKEN" not in os.environ
