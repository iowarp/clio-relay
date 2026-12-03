"""The held link's shared types.

Every link relay holds (:mod:`clio_relay.links`: an ssh forward, frp ``stcp``
or frp ``xtcp``) answers at a loopback endpoint on this computer, and every
call rides it as plain HTTP against that port. These are the types the link
and its callers share.
"""

from __future__ import annotations

from dataclasses import dataclass

from clio_relay.errors import RelayError


class TransportIdentityAnchorRequired(RelayError):
    """An frp link needs the cluster to accept the ``preshared_link_secret`` anchor."""


class ChannelDropped(RelayError):
    """The held link is gone; a new link has to replace it."""


@dataclass(frozen=True)
class ChannelEndpoint:
    """The local address at which the held link reaches the remote relay."""

    host: str
    port: int

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError("channel endpoint host must not be empty")
        if not 1 <= self.port <= 65_535:
            raise ValueError("channel endpoint port must be a valid TCP port")

    @property
    def base_url(self) -> str:
        """Return the loopback base URL for HTTP requests over this link."""
        return f"http://{self.host}:{self.port}"
