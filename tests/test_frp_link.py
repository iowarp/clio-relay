"""Tests for an frp link's cluster settings: env-bound secrets, never a literal."""

from __future__ import annotations

import pytest

from clio_relay.cluster_config import ClusterDefinition, FrpTransportConfig
from clio_relay.errors import ConfigurationError
from clio_relay.frp_link import FrpLinkConfig, require_frp_server_addr


def test_from_cluster_reads_token_and_secret_from_declared_env_names() -> None:
    definition = ClusterDefinition(
        name="test-cluster",
        ssh_host="test-host",
        frp_transport=FrpTransportConfig(
            server_addr="relay.example.test",
            token_env="CUSTOM_FRP_TOKEN_NAME",
            stcp_secret_env="CUSTOM_STCP_SECRET_NAME",
        ),
    )
    env = {
        "CUSTOM_FRP_TOKEN_NAME": "env-supplied-token-92db",
        "CUSTOM_STCP_SECRET_NAME": "env-supplied-secret-6f1a",
        # A same-shaped default-named var is deliberately present with a
        # DIFFERENT value, proving resolution follows the cluster's
        # *declared* binding name, not a hardcoded default name.
        "CLIO_RELAY_FRP_TOKEN": "wrong-default-name-value",
        "CLIO_RELAY_STCP_SECRET": "wrong-default-name-value",
    }

    config = FrpLinkConfig.from_cluster(
        definition,
        cluster="test-cluster",
        proxy_name="relay-http",
        env=env,
    )

    assert config.token == "env-supplied-token-92db"
    assert config.secret_key == "env-supplied-secret-6f1a"
    assert config.server_addr == "relay.example.test"


def test_from_cluster_refuses_when_declared_secret_env_is_unset() -> None:
    definition = ClusterDefinition(
        name="test-cluster",
        ssh_host="test-host",
        frp_transport=FrpTransportConfig(server_addr="relay.example.test"),
    )
    # The declared binding (CLIO_RELAY_STCP_SECRET, the default) is absent
    # from this environment -- no literal fallback, no silent empty secret.
    env = {"CLIO_RELAY_FRP_TOKEN": "frp-token"}

    with pytest.raises(ConfigurationError, match="CLIO_RELAY_STCP_SECRET"):
        FrpLinkConfig.from_cluster(
            definition,
            cluster="test-cluster",
            proxy_name="relay-http",
            env=env,
        )


def test_from_cluster_refuses_when_server_addr_is_blank() -> None:
    definition = ClusterDefinition(name="test-cluster", ssh_host="test-host")
    env = {"CLIO_RELAY_FRP_TOKEN": "t", "CLIO_RELAY_STCP_SECRET": "s"}

    with pytest.raises(ConfigurationError, match="frp server address is not configured"):
        FrpLinkConfig.from_cluster(
            definition,
            cluster="test-cluster",
            proxy_name="relay-http",
            env=env,
        )


def test_require_frp_server_addr_names_the_cluster() -> None:
    with pytest.raises(ConfigurationError, match="not configured for cluster test-cluster"):
        require_frp_server_addr("", "test-cluster")
    assert require_frp_server_addr("relay.example.test", "test-cluster") == "relay.example.test"
