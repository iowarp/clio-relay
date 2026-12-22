"""A minimal JARVIS package job: what a test runs when it needs some work on a site.

``run`` takes a JARVIS package, not a bare command, on every site
(:mod:`clio_relay.guard.submission`), so a test or demo that needs a job names a
package. The fixture site (:class:`clio_relay.testing.fixture_adapter.FixtureAdapter`)
simulates it as if JARVIS had accepted it, with no repository: it runs for the
site's ``run_s`` and reads three of the package's parameters as what the run did.

- ``stdout``: the text the run prints (default ``fixture ran package <name>``)
- ``exit_code``: how the run ends (default 0; anything else is a failed job)
- ``run_s``: seconds it runs, in place of the site's ``run_s``
"""

from __future__ import annotations

from typing import Any

PACKAGE_NAME = "demo.hello"
"""The package's ``<repo>.<package>`` name; its component on a job card is ``hello``."""
PACKAGE_VERSION = "0.1.0"
PACKAGE_SHA256 = "a" * 64


def package_job(name: str = PACKAGE_NAME, **parameters: Any) -> dict[str, Any]:
    """Return a job spec that runs one pinned package with ``parameters``."""
    package: dict[str, Any] = {"name": name, "version": PACKAGE_VERSION, "sha256": PACKAGE_SHA256}
    if parameters:
        package["parameters"] = parameters
    return {"package": package}


PACKAGE_JOB: dict[str, Any] = package_job()
"""The minimal package job: on the fixture site it prints one line and succeeds."""
