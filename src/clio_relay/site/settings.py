"""What the site layer needs to know about a site, whichever adapter reaches it."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

SchedulerName = Literal["slurm", "pbs", "lsf", "cobalt"]
SchedulerChoice = Literal["auto", "none", "slurm", "pbs", "lsf", "cobalt"]


@dataclass(frozen=True)
class SiteSettings:
    """The site's own settings: relay's area on the account, its scheduler and JARVIS.

    Every adapter that runs on a site account fills these from its config, so the
    same site means the same jobs, JARVIS and installs under any adapter or link.
    """

    remote_dir: str
    """Relay's directory on the account, absolute or from ``~``."""
    scheduler: SchedulerChoice
    jarvis: str
    jarvis_graph: str
    outputs_dir: str | None
    install_walltime_s: int | None
    command_timeout_s: float
    """How long one describe, status or cancel script may take."""
