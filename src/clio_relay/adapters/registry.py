"""The adapter registry and factory (RL6, RL8).

Adapters register through the entry point group ``clio_relay.adapters``. A
new adapter is a new distribution with an entry point; relay's core does not
change. Tests and embedders may also :func:`register` a class in process.
"""

from __future__ import annotations

from importlib.metadata import EntryPoint, entry_points
from typing import Any

from pydantic import BaseModel, ValidationError

from clio_relay.adapters.base import AdapterContext, BaseAdapter, Reach
from clio_relay.jobs.refusals import Refusal, RefusalReason

ENTRY_POINT_GROUP = "clio_relay.adapters"

OFFERED_PROTOCOLS: tuple[str, ...] = ("ssh", "worker")
"""Protocols offered in the Compute UI and catalog for this release.

Unproven remote adapters (tapis, globus, iri, skypilot) stay installed in code
but are hidden until proven live. To enable one, add its name here in display
order, e.g. ``("ssh", "worker", "tapis", "globus", "iri")``.
"""

type AdapterClass = type[BaseAdapter[Any]]

_registered: dict[str, AdapterClass] = {}


def register(cls: AdapterClass, name: str | None = None) -> None:
    """Register an adapter class in this process, ahead of entry points."""
    _registered[name or cls.name] = cls


def unregister(name: str) -> None:
    """Remove an in-process registration."""
    _registered.pop(name, None)


_found: dict[str, EntryPoint] | None = None


def _entry_points() -> dict[str, EntryPoint]:
    # Scanning every installed distribution takes tens of milliseconds, and routing
    # one site loads several adapters. The installed set only changes with the
    # environment, which restarts relay, so one scan serves the process.
    global _found  # noqa: PLW0603
    if _found is None:
        _found = {point.name: point for point in entry_points(group=ENTRY_POINT_GROUP)}
    return _found


def rescan() -> None:
    """Forget the installed adapters, so the next lookup reads the environment again."""
    global _found  # noqa: PLW0603
    _found = None


def names() -> list[str]:
    """Return every adapter name relay knows, loadable or not."""
    return sorted(set(_entry_points()) | set(_registered))


def load(name: str) -> AdapterClass:
    """Return the adapter class registered as ``name``.

    Refuses with ``unknown_adapter`` when nothing is registered under the name,
    and ``adapter_unavailable`` when the entry point exists but does not load,
    usually because its extra is not installed.
    """
    if name in _registered:
        return _registered[name]
    point = _entry_points().get(name)
    if point is None:
        raise Refusal(
            RefusalReason.UNKNOWN_ADAPTER,
            f"no adapter is registered as {name!r}",
            adapter=name,
            known=names(),
        )
    try:
        loaded: object = point.load()
    except (ImportError, AttributeError) as exc:
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"the {name} adapter is not installed: {exc}",
            adapter=name,
            extra=name,
        ) from exc
    if not (isinstance(loaded, type) and issubclass(loaded, BaseAdapter)):
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"entry point {point.value!r} is not an adapter class",
            adapter=name,
        )
    return loaded  # pyright: ignore[reportUnknownVariableType]


def config_schema(name: str) -> dict[str, Any]:
    """Return the JSON Schema of an adapter's ``Config``. Drives the tab's form."""
    return load(name).Config.model_json_schema()


def reaches(name: str, config: dict[str, Any]) -> Reach | None:
    """Return the place a site config reaches and as whom, or None when relay cannot tell.

    An adapter that is not installed, or a config it does not accept, reaches nothing
    relay can compare.
    """
    try:
        cls = load(name)
        return cls.reaches(cls.Config.model_validate(config))
    except (Refusal, ValidationError):
        return None


def validate_config(name: str, config: dict[str, Any]) -> BaseModel:
    """Validate a site entry's config for adapter ``name``."""
    cls = load(name)
    try:
        return cls.Config.model_validate(config)
    except ValidationError as exc:
        errors = exc.errors(include_url=False, include_context=False)
        said = "; ".join(
            f"{'.'.join(str(part) for part in error['loc']) or 'config'}: {error['msg']}"
            for error in errors
        )
        raise Refusal(
            RefusalReason.INVALID_CONFIG,
            f"the {name} adapter's config is not valid: {said}",
            adapter=name,
            errors=errors,
        ) from exc


def build(name: str, config: dict[str, Any], context: AdapterContext) -> BaseAdapter[Any]:
    """Build an adapter from a site entry's adapter name and config.

    An adapter with an ``outputs_dir`` setting that the config leaves unset gets
    relay's (``context.outputs_dir``), so every site of one relay writes to that
    relay's own folder (:mod:`clio_relay.site_outputs`).
    """
    cls = load(name)
    if (
        context.outputs_dir
        and "outputs_dir" in cls.Config.model_fields
        and not config.get("outputs_dir")
    ):
        config = {**config, "outputs_dir": context.outputs_dir}
    return cls(validate_config(name, config), context)
