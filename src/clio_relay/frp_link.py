"""A site's frp proxy settings, and the prefix of relay's visitor scratch directories.

``FrpLinkConfig`` resolves a cluster's frp settings from
``ClusterDefinition.frp_transport`` (``cluster_config.py``). The two secrets
(the rendezvous token and the stcp/xtcp pairing secret) are read from the
cluster's declared env bindings, never a literal default.
``render_proxy_config`` renders the site's frpc proxies through
``relay_host.py``, the single owner of frp TOML rendering.

The desktop's half of every link (relay's own frp visitor, or the ssh
forwarder) is started only by :mod:`clio_relay.links`.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal

from clio_relay.cluster_config import ClusterDefinition
from clio_relay.errors import ConfigurationError
from clio_relay.relay_host import FrpcConfig, FrpTransportProtocol, render_frpc_config

# Rendered-visitor temp-dir prefix; frp_visitor_reconciliation.py (#285) reuses this.
VISITOR_CONFIG_DIR_PREFIX: Final = "clio-relay-frp-visitor-"

FrpVisitorType = Literal["stcp", "xtcp"]


@dataclass(frozen=True)
class FrpLinkConfig:
    """One cluster's resolved frp link settings (never a literal secret).

    Build this either directly (callers that already resolved ``token`` and
    ``secret_key`` themselves, e.g. ``transport_probe.py``'s existing probe
    entry points) or via :meth:`from_cluster`, which reads both secrets from
    the cluster's declared environment bindings.
    """

    server_addr: str
    server_port: int
    protocol: FrpTransportProtocol
    token: str
    secret_key: str
    proxy_name: str
    stun_server: str | None = None
    use_encryption: bool = True

    @classmethod
    def from_cluster(
        cls,
        definition: ClusterDefinition,
        *,
        cluster: str,
        proxy_name: str,
        env: Mapping[str, str] | None = None,
    ) -> FrpLinkConfig:
        """Resolve server/protocol/token/secret from ``definition.frp_transport``.

        ``token``/``secret_key`` are read from ``env`` (``os.environ`` by
        default) at the names the cluster declares --
        ``frp_transport.token_env``/``frp_transport.stcp_secret_env`` -- and
        never default to a literal: a cluster whose declared env binding is
        unset fails loudly rather than resolving to an empty or hardcoded
        secret.

        Args:
            definition: The cluster's configuration.
            cluster: The cluster's logical name, used only in error text.
            proxy_name: The frp proxy/visitor name pair to use for this link.
            env: The environment mapping to resolve bindings from. Defaults
                to ``os.environ``.

        Returns:
            The resolved link configuration.

        Raises:
            ConfigurationError: The server address is blank, or either
                declared env binding is unset.
        """
        transport = definition.frp_transport
        environment = env if env is not None else os.environ
        server_addr = require_frp_server_addr(transport.server_addr, cluster)
        token = _require_env_binding(environment, transport.token_env, purpose="frp token")
        secret_key = _require_env_binding(
            environment,
            transport.stcp_secret_env,
            purpose="stcp/xtcp pairing secret",
        )
        return cls(
            server_addr=server_addr,
            server_port=transport.server_port,
            protocol=FrpTransportProtocol(transport.protocol),
            token=token,
            secret_key=secret_key,
            proxy_name=proxy_name,
            stun_server=transport.stun_server,
        )


def require_frp_server_addr(server_addr: str, cluster: str) -> str:
    """Return the configured frp server address, or raise a typed refusal."""
    if server_addr.strip():
        return server_addr
    raise ConfigurationError(
        f"frp server address is not configured for cluster {cluster}; "
        "set it with `clio-relay worker cluster add --frp-server-addr ...`"
    )


def _require_env_binding(environment: Mapping[str, str], env_name: str, *, purpose: str) -> str:
    """Return the declared env binding's value, or raise a typed refusal.

    No silent fallback: an unset binding is a configuration error naming the
    exact env var the cluster declares, never a literal or an empty secret.
    """
    value = environment.get(env_name)
    if value:
        return value
    raise ConfigurationError(
        f"{purpose} is not set; the cluster declares it must come from the "
        f"{env_name} environment variable, never a literal default"
    )


def render_proxy_config(
    config: FrpLinkConfig,
    *,
    proxy_type: FrpVisitorType,
    local_ip: str,
    local_port: int,
    extra_proxies: tuple[tuple[str, str], ...] = (),
) -> str:
    """Render the proxy half of an frp link through the shared TOML owner."""
    direct = proxy_type == "xtcp" or any(kind == "xtcp" for kind, _ in extra_proxies)
    return render_frpc_config(
        FrpcConfig(
            server_addr=config.server_addr,
            server_port=config.server_port,
            token=config.token,
            transport_protocol=config.protocol,
            proxy_name=config.proxy_name,
            proxy_type=proxy_type,
            local_ip=local_ip,
            local_port=local_port,
            secret_key=config.secret_key,
            stun_server=config.stun_server if direct else None,
            extra_proxies=extra_proxies,
            use_encryption=config.use_encryption,
        )
    )
