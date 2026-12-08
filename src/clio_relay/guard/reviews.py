"""Package reviews, pinned by digest (RL24).

A review is the person's yes to one package on one site, as the site's JARVIS
root holds it. It is kept at ``<state>/guard/reviews/<site>/<key>.json``, where
the key is the digest of the package's name, version and review digest
(``sha256``, :data:`clio_relay.jarvis_site.DIGEST_FUNCTIONS`), so a changed
package, a new version or a new name is never covered by an old yes. Deleting
the file withdraws the review.

Relay asks for a review through an approve ask whose binding has
``kind: package_review``: one package's name, version and hash, or a job's
several unreviewed packages under ``packages``, so one yes reviews them all.
The guard turns an accepted one into a record the
next time it looks, while the operation that asked is still open, so a review
survives a restart and needs no hook into the moment the person answers. The
answered asks of finished operations are never turned into reviews again.
"""

from __future__ import annotations

import os
import re
import tempfile
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, cast

from pydantic import BaseModel, Field, ValidationError

from clio_relay.adapters.hooks import Ask
from clio_relay.jobs.handles import utc_now
from clio_relay.jobs.records import RecordStore, replace_file
from clio_relay.jobs.spec import PackageRef, canonical_digest
from clio_relay.sites.models import SITE_ID_PATTERN

REVIEW_KIND = "package_review"
_SITE_ID = re.compile(SITE_ID_PATTERN)


class Review(BaseModel):
    """One reviewed package on one site."""

    site: str
    package: str
    version: str
    sha256: str
    source: dict[str, Any] | None = None
    ask_id: str | None = None
    answered_by: str | None = None
    reviewed_at: datetime = Field(default_factory=utc_now)


def review_key(package: str, version: str, sha256: str) -> str:
    """Return the key a review is filed under."""
    return canonical_digest({"package": package, "version": version, "sha256": sha256.lower()})


class ReviewStore:
    """The reviews this relay host has recorded."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def _path(self, site: str, key: str) -> Path:
        if not _SITE_ID.match(site):
            raise ValueError(f"not a site id: {site!r}")
        return self.root / site / f"{key}.json"

    def get(self, site: str, package: PackageRef) -> Review | None:
        """Return the review of ``package`` on ``site``, if there is one."""
        version, sha256 = package.pinned()
        path = self._path(site, review_key(package.name, version, sha256))
        try:
            review = Review.model_validate_json(path.read_text(encoding="utf-8"))
        except (FileNotFoundError, ValidationError):
            return None
        same = (review.site, review.package, review.version, review.sha256) == (
            site,
            package.name,
            version,
            sha256,
        )
        return review if same else None

    def put(self, review: Review) -> None:
        """Record ``review``."""
        path = self._path(review.site, review_key(review.package, review.version, review.sha256))
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".review.", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(review.model_dump_json(indent=2))
            replace_file(tmp, path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def all(self, site: str | None = None) -> list[Review]:
        """Return every review, or one site's."""
        if not self.root.is_dir():
            return []
        folders = [self.root / site] if site is not None else sorted(self.root.iterdir())
        found: list[Review] = []
        for folder in folders:
            if not folder.is_dir():
                continue
            for path in sorted(folder.glob("*.json")):
                try:
                    found.append(Review.model_validate_json(path.read_text(encoding="utf-8")))
                except ValidationError:
                    continue
        return found

    def harvest(self, asks: RecordStore[Ask], is_open: Callable[[Ask], bool]) -> int:
        """Record each accepted, untampered review ask of an open operation. Returns how many.

        Only an ask an operation still on its way to the site holds (``is_open``:
        the operation that made it, or another that shares it) has its yes
        recorded here, which is the step between the answer and the submit. A
        finished operation's old yes is never read again, so deleting a review
        file withdraws it for good.
        """
        added = 0
        for ask in asks.all():
            found = _reviews_of(ask)
            if not found or not is_open(ask):
                continue
            for review in found:
                package = PackageRef(
                    name=review.package, version=review.version, sha256=review.sha256
                )
                if self.get(review.site, package) is not None:
                    continue
                self.put(review)
                added += 1
        return added


def _reviews_of(ask: Ask) -> list[Review]:
    """Return the reviews an accepted, untampered review ask records: one per package."""
    binding = ask.binding
    if ask.kind != "approve" or ask.state != "accepted" or binding.get("kind") != REVIEW_KIND:
        return []
    if ask.binding_digest != canonical_digest(binding):
        return []
    site = str(binding.get("site") or ask.site)
    if site != ask.site or not _SITE_ID.match(site):
        return []
    listed = binding.get("packages")
    items = cast(list[Any], listed) if isinstance(listed, list) else [binding]
    found: list[Review] = []
    for item in items:
        if not isinstance(item, dict):
            return []
        review = _review_of(ask, site, cast(dict[str, Any], item))
        if review is None:
            return []
        found.append(review)
    return found


def _review_of(ask: Ask, site: str, binding: dict[str, Any]) -> Review | None:
    try:
        package = PackageRef(
            name=str(binding["package"]),
            version=str(binding["version"]),
            sha256=str(binding["package_hash"]),
        )
        version, sha256 = package.pinned()
    except (KeyError, ValueError):
        return None
    source = binding.get("source")
    return Review(
        site=site,
        package=package.name,
        version=version,
        sha256=sha256,
        source=cast(dict[str, Any], source) if isinstance(source, dict) else None,
        ask_id=ask.ask_id,
        answered_by=ask.answered_by,
        reviewed_at=ask.answered_at or utc_now(),
    )
