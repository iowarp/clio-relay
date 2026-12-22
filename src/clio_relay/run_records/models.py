"""Typed run-record evidence schema (``clio-relay.run-record.v1``).

A run record captures deterministic facts from a finalized job — its spec,
package versions and parameters, input fingerprints and byte sizes, resources
held, measured timings and settled pace, outcome, site hardware/network profile
from the resource graph (with provenance), and explicit ``unknowns``. Judgment
about whether a past run matches closely enough to size or skip pilots belongs
to the agent, never hardcoded heuristics here.
"""

from __future__ import annotations

import re
import secrets
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

RUN_RECORD_SCHEMA: Literal["clio-relay.run-record.v1"] = "clio-relay.run-record.v1"
RECORD_FORMAT_VERSION = "v1"
COMMAND_BUCKET = "_command"
_SLUG_RE = re.compile(r"[^A-Za-z0-9._-]+")


def package_slug(packages: list[PackageEvidence]) -> str:
    """Return a filesystem-safe directory slug for a run's primary package."""
    if not packages:
        return COMMAND_BUCKET
    raw = packages[0].name.strip()
    cleaned = _SLUG_RE.sub("_", raw).strip("._")
    return cleaned[:96] if cleaned else COMMAND_BUCKET


def slug_for_package_name(name: str) -> str:
    """Return the directory slug for an exact package name."""
    cleaned = _SLUG_RE.sub("_", name.strip()).strip("._")
    return cleaned[:96] if cleaned else COMMAND_BUCKET


def new_record_id(operation_id: str, when: datetime | None = None) -> str:
    """Mint a time-sortable, globally unique immutable run-record id."""
    stamp = (when or datetime.now(UTC)).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    safe_op = _SLUG_RE.sub("_", operation_id).strip("_")[:48] or "op"
    return f"rr_{stamp}_{safe_op}_{secrets.token_hex(3)}"


class PackageEvidence(BaseModel):
    """One JARVIS package step in the recorded run."""

    model_config = ConfigDict(extra="allow")

    name: str
    version: str | None = None
    sha256: str | None = None
    parameters: dict[str, Any] = Field(default_factory=dict[str, Any])
    service: bool = False


class InputEvidence(BaseModel):
    """One staged input file, fingerprinted by SHA-256 and byte size."""

    model_config = ConfigDict(extra="allow")

    name: str
    sha256: str
    size_bytes: int | None = None
    transient: bool = False


class ProblemEvidence(BaseModel):
    """What ran: package(s), parameters, command, couplings, and inputs."""

    model_config = ConfigDict(extra="allow")

    spec_digest: str
    packages: list[PackageEvidence] = Field(default_factory=list[PackageEvidence])
    executable: str | None = None
    arguments: list[str] = Field(default_factory=list[str])
    couplings: list[dict[str, Any]] = Field(default_factory=list[dict[str, Any]])
    inputs: list[InputEvidence] = Field(default_factory=list[InputEvidence])
    environment_keys: list[str] = Field(default_factory=list[str])
    sizing_rationale: str | None = None


class ResourceEvidence(BaseModel):
    """Units, ranks, threads, devices, memory, queue and hosts held by the job."""

    model_config = ConfigDict(extra="allow")

    nodes: int
    node_count_requested: int | None = None
    process_count: int | None = None
    processes_per_node: int | None = None
    cpu_cores_per_process: int | None = None
    gpu_cores_per_process: int | None = None
    exclusive_node_use: bool | None = None
    memory_bytes: int | None = None
    queue_name: str | None = None
    walltime_limit_s: float | None = None
    hosts: list[str] = Field(default_factory=list[str])
    slurm_cpus_per_task: int | None = None


class PaceEvidence(BaseModel):
    """Measured per-step rate from progress records."""

    model_config = ConfigDict(extra="allow")

    unit: str | None = None
    from_step: int | None = None
    from_at: str | None = None
    to_step: int | None = None
    to_at: str | None = None
    total: int | None = None
    seconds_per_step: float | None = None
    latest_seconds_per_step: float | None = None
    startup_to_first_step_s: float | None = None
    time_limit_s: int | None = None
    limit_margin_s: int | None = None


class TimingEvidence(BaseModel):
    """Queue wait, wall time, phase timings, and settled rate."""

    model_config = ConfigDict(extra="allow")

    submitted_at: str | None = None
    started_at: str | None = None
    ended_at: str | None = None
    queue_wait_s: float | None = None
    wall_s: float | None = None
    phase_timings: dict[str, Any] | None = None
    pace: PaceEvidence | None = None
    latest_step: int | None = None
    total_steps: int | None = None


class OutputSummary(BaseModel):
    """Compact summary of one declared output file."""

    model_config = ConfigDict(extra="allow")

    name: str
    path: str
    size: int | None = None
    role: str | None = None


class OutcomeEvidence(BaseModel):
    """How the job ended."""

    model_config = ConfigDict(extra="allow")

    state: str
    how: str | None = None
    exit_code: int | None = None
    application_exit_code: int | None = None
    native_state: str | None = None
    jarvis_state: str | None = None
    scheduler_cause: str | None = None
    headline: str | None = None
    outputs: list[OutputSummary] = Field(default_factory=list[OutputSummary])
    issues: list[dict[str, Any]] = Field(default_factory=list[dict[str, Any]])


class SiteProfileEvidence(BaseModel):
    """Cluster/node/network facts from the site's resource graph, with provenance."""

    model_config = ConfigDict(extra="allow")

    scheduler: str | None = None
    os: str | None = None
    machine: str | None = None
    partition: dict[str, Any] | None = None
    compute_cores: dict[str, Any] | None = None
    cpu: dict[str, Any] | None = None
    network: dict[str, Any] | None = None
    billing: dict[str, Any] | None = None
    node_facts: list[dict[str, Any]] = Field(default_factory=list[dict[str, Any]])
    resource_graph: dict[str, Any] | None = None


class RecordProvenance(BaseModel):
    """Where this record came from and which relay wrote it."""

    model_config = ConfigDict(extra="allow")

    recorded_by_instance: str
    relay_version: str
    source: Literal["local", "shared_dir", "site_shared"] = "local"
    site_records_dir: str | None = None
    phase_timings_source: str | None = None


class RunRecord(BaseModel):
    """One immutable run record (``clio-relay.run-record.v1``)."""

    model_config = ConfigDict(extra="allow")

    schema_version: Literal["clio-relay.run-record.v1"] = RUN_RECORD_SCHEMA
    record_id: str
    when: str
    recorded_at: str
    operation_id: str
    kind: Literal["run", "serve"]
    site: str
    site_name: str | None = None
    adapter: str
    pilot: bool = False
    problem: ProblemEvidence
    resources: ResourceEvidence
    timings: TimingEvidence
    outcome: OutcomeEvidence
    site_profile: SiteProfileEvidence
    provenance: RecordProvenance
    unknowns: list[str] = Field(default_factory=list[str])
