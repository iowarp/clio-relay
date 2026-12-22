"""Capture a finalized operation as an immutable ``clio-relay.run-record.v1`` evidence file."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any, Literal, cast

from clio_relay.adapters.base import BaseAdapter
from clio_relay.jobs.records import OperationRecord, OperationState, utc_now
from clio_relay.run_records.models import (
    InputEvidence,
    OutcomeEvidence,
    OutputSummary,
    PaceEvidence,
    PackageEvidence,
    ProblemEvidence,
    RecordProvenance,
    ResourceEvidence,
    RunRecord,
    SiteProfileEvidence,
    TimingEvidence,
    new_record_id,
)
from clio_relay.run_records.settings import resolve_site_records_dir
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import describing

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

_SITE_INFO_TIMEOUT_S = 5.0
_SITE_PUBLISH_TIMEOUT_S = 15.0
_RESULT_JSON_LIMIT = 64 * 1024


def _relay_version() -> str:
    try:
        return version("clio-relay")
    except PackageNotFoundError:
        return "dev"


def _as_dict(value: Any) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    return cast(list[Any], value) if isinstance(value, list) else []


def _as_str(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _as_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def _as_float(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    return None


def _parse_dt(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value)
            return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
        except ValueError:
            return None
    return None


def _job_spec_dict(record: OperationRecord) -> dict[str, Any]:
    if record.kind == "serve":
        return _as_dict(record.spec.get("job"))
    return _as_dict(record.spec)


def _should_remember(record: OperationRecord) -> bool:
    """Return False when this run explicitly opted out via ``remember: false``."""
    spec = _job_spec_dict(record)
    return spec.get("remember") is not False


def _extract_packages(spec: dict[str, Any], unknowns: list[str]) -> list[PackageEvidence]:
    raw_items: list[dict[str, Any]] = []
    if isinstance(spec.get("package"), dict):
        raw_items.append(_as_dict(spec.get("package")))
    for item in _as_list(spec.get("packages")):
        if isinstance(item, dict):
            raw_items.append(_as_dict(item))
    packages: list[PackageEvidence] = []
    for item in raw_items:
        name = _as_str(item.get("name"))
        if not name:
            continue
        ver = _as_str(item.get("version"))
        sha = _as_str(item.get("sha256"))
        if ver is None:
            unknowns.append(f"package '{name}' version: not pinned on spec")
        if sha is None:
            unknowns.append(f"package '{name}' sha256: not pinned on spec")
        packages.append(
            PackageEvidence(
                name=name,
                version=ver,
                sha256=sha,
                parameters=_as_dict(item.get("parameters")),
                service=bool(item.get("service", False)),
            )
        )
    return packages


def _extract_inputs(
    spec: dict[str, Any],
    input_sizes: dict[str, int],
    unknowns: list[str],
) -> list[InputEvidence]:
    inputs: list[InputEvidence] = []
    for raw in _as_list(spec.get("inputs")):
        item = _as_dict(raw)
        name = _as_str(item.get("name"))
        sha = _as_str(item.get("sha256"))
        if not name or not sha:
            continue
        size = input_sizes.get(sha.lower())
        if size is None:
            unknowns.append(f"input '{name}' size_bytes: unavailable in content store")
        inputs.append(
            InputEvidence(
                name=name,
                sha256=sha.lower(),
                size_bytes=size,
                transient=bool(item.get("transient", False)),
            )
        )
    return inputs


def _extract_resources(
    spec: dict[str, Any],
    result: dict[str, Any],
    unknowns: list[str],
) -> ResourceEvidence:
    res = _as_dict(spec.get("resources"))
    attrs = _as_dict(spec.get("attributes"))
    plan = _as_dict(result.get("plan"))
    site_facts = _as_dict(result.get("site_facts"))
    hosts = [h for h in _as_list(site_facts.get("hosts")) if isinstance(h, str) and h]

    node_req = _as_int(res.get("node_count"))
    plan_units = _as_int(plan.get("units"))
    nodes = plan_units or node_req or (len(hosts) if hosts else 1)

    limit_s = _as_float(plan.get("time_limit_s"))
    if limit_s is None:
        limit_s = _as_float(attrs.get("duration"))
    if limit_s is None:
        progress_data = _as_dict(_as_dict(result.get("progress")).get("data"))
        limit_s = _as_float(_as_dict(progress_data.get("pace")).get("time_limit_s"))
    if limit_s is None:
        unknowns.append("walltime_limit_s: not set on job spec or plan")

    exclusive = res.get("exclusive_node_use")
    return ResourceEvidence(
        nodes=nodes,
        node_count_requested=node_req,
        process_count=_as_int(res.get("process_count")),
        processes_per_node=_as_int(res.get("processes_per_node")),
        cpu_cores_per_process=_as_int(res.get("cpu_cores_per_process")),
        gpu_cores_per_process=_as_int(res.get("gpu_cores_per_process")),
        exclusive_node_use=exclusive if isinstance(exclusive, bool) else None,
        memory_bytes=_as_int(res.get("memory")),
        queue_name=_as_str(attrs.get("queue_name")) or _as_str(site_facts.get("partition")),
        walltime_limit_s=limit_s,
        hosts=hosts,
        slurm_cpus_per_task=_as_int(site_facts.get("slurm_cpus_per_task")),
    )


def _submitted_at(record: OperationRecord) -> datetime:
    for target in (OperationState.QUEUED, OperationState.SUBMITTING):
        for change in record.history:
            if change.state == target:
                return change.at
    return record.created_at


def _extract_pace(
    result: dict[str, Any],
    started: datetime | None,
    unknowns: list[str],
) -> tuple[PaceEvidence | None, int | None, int | None]:
    progress = _as_dict(result.get("progress"))
    latest_step = _as_int(progress.get("step"))
    total_steps = _as_int(progress.get("total"))
    data = _as_dict(progress.get("data"))
    raw_pace = _as_dict(data.get("pace"))
    if not raw_pace:
        unknowns.append("pace: fewer than two progress steps were observed")
        return None, latest_step, total_steps

    from_at = _as_str(raw_pace.get("from_at"))
    startup_s: float | None = None
    first_dt = _parse_dt(from_at)
    if started is not None and first_dt is not None:
        delta = (first_dt - started).total_seconds()
        if delta >= 0:
            startup_s = round(delta, 3)

    pace = PaceEvidence(
        unit=_as_str(raw_pace.get("unit")),
        from_step=_as_int(raw_pace.get("from_step")),
        from_at=from_at,
        to_step=_as_int(raw_pace.get("to_step")),
        to_at=_as_str(raw_pace.get("to_at")),
        total=_as_int(raw_pace.get("total")),
        seconds_per_step=_as_float(raw_pace.get("seconds_per_step")),
        latest_seconds_per_step=_as_float(raw_pace.get("latest_seconds_per_step")),
        startup_to_first_step_s=startup_s,
        time_limit_s=_as_int(raw_pace.get("time_limit_s")),
        limit_margin_s=_as_int(raw_pace.get("limit_margin_s")),
    )
    return pace, latest_step, total_steps


def _compact_partition(part: dict[str, Any]) -> dict[str, Any]:
    """Keep durable hardware/limit partition facts and omit volatile idle/allocated counts."""
    keep = (
        "name",
        "default",
        "nodes",
        "cpus_per_node",
        "memory_mb",
        "gpus_per_node",
        "gres",
        "features",
        "heterogeneous",
        "max_time",
        "max_time_s",
        "min_nodes",
        "max_nodes",
        "nodes_source",
    )
    return {k: part[k] for k in keep if k in part}


def _extract_site_profile(
    info_payload: dict[str, Any] | None,
    queue_name: str | None,
    hosts: list[str],
    unknowns: list[str],
) -> SiteProfileEvidence:
    info = _as_dict((info_payload or {}).get("info"))
    facts = _as_dict(info.get("facts"))
    if not info and not facts:
        unknowns.append("site_profile: site facts unavailable when run finished")
        return SiteProfileEvidence()

    sched = _as_dict(facts.get("sched"))
    scheduler = (
        _as_str(info.get("scheduler"))
        or _as_str(sched.get("provider"))
        or _as_str(facts.get("scheduler"))
    )
    raw_partitions = _as_list(info.get("partitions")) or _as_list(facts.get("partitions"))
    partitions = [_as_dict(p) for p in raw_partitions if isinstance(p, dict)]
    matched_partition: dict[str, Any] | None = None
    if queue_name:
        for part in partitions:
            if _as_str(part.get("name")) == queue_name:
                matched_partition = _compact_partition(part)
                break
    if matched_partition is None and partitions:
        for part in partitions:
            if part.get("default"):
                matched_partition = _compact_partition(part)
                break
        if matched_partition is None:
            matched_partition = _compact_partition(partitions[0])

    rg = _as_dict(facts.get("resource_graph"))
    rg_provenance: dict[str, Any] | None = None
    network: dict[str, Any] | None = None
    node_facts: list[dict[str, Any]] = []
    if rg:
        rg_provenance = {
            k: rg[k]
            for k in ("path", "source", "published", "origin")
            if k in rg and rg[k] is not None
        } or None
        net_raw = rg.get("net")
        if isinstance(net_raw, dict):
            network = cast(dict[str, Any], net_raw)
        else:
            unknowns.append("site_profile.network: resource graph has no net section")
        raw_nodes_obj = rg.get("node_facts") or rg.get("nodes")
        raw_nodes = [_as_dict(n) for n in _as_list(raw_nodes_obj) if isinstance(n, dict)]
        if hosts and raw_nodes:
            host_set = set(hosts)
            matched = [
                n
                for n in raw_nodes
                if (_as_str(n.get("hostname")) or _as_str(n.get("node")) or _as_str(n.get("name")))
                in host_set
            ]
            node_facts = matched[:8] if matched else raw_nodes[:4]
        else:
            node_facts = raw_nodes[:4]
    else:
        unknowns.append("site_profile.resource_graph: not reported by adapter")

    raw_cores = _as_dict(facts.get("compute_cores"))
    part_name = _as_str((matched_partition or {}).get("name")) or queue_name
    compute_cores: dict[str, Any] | None = None
    if part_name and isinstance(raw_cores.get(part_name), dict):
        compute_cores = {part_name: _as_dict(raw_cores.get(part_name))}
    elif raw_cores:
        compute_cores = raw_cores
    cpu = _as_dict(facts.get("cpu")) or None
    billing = _as_dict(facts.get("billing") or sched.get("billing")) or None
    return SiteProfileEvidence(
        scheduler=scheduler,
        os=_as_str(facts.get("os")),
        machine=_as_str(facts.get("machine")),
        partition=matched_partition,
        compute_cores=compute_cores,
        cpu=cpu,
        network=network,
        billing=billing,
        node_facts=node_facts,
        resource_graph=rg_provenance,
    )


async def _fallback_phase_timings(
    adapter: BaseAdapter[Any], record: OperationRecord
) -> tuple[dict[str, Any] | None, str | None]:
    """Read ``phase_timings`` from ``clio-run-result.json`` when JARVIS did not report it."""
    if "files" not in type(adapter).implements:
        return None, None
    target_path: str | None = None
    for output in record.outputs:
        if output.name == "clio-run-result.json" or output.path.endswith("/clio-run-result.json"):
            target_path = output.path
            break
    if not target_path:
        return None, None
    try:
        files = await adapter.files()
        raw = await asyncio.wait_for(
            files.read(target_path, offset=0, limit=_RESULT_JSON_LIMIT),
            timeout=_SITE_INFO_TIMEOUT_S,
        )
        parsed: Any = json.loads(raw.decode("utf-8"))
    except Exception:
        return None, None
    if isinstance(parsed, dict):
        timings: Any = cast(dict[str, Any], parsed).get("phase_timings")
        if isinstance(timings, dict) and timings:
            return cast(dict[str, Any], timings), "clio-run-result.json"
    return None, None


def build_run_record(
    record: OperationRecord,
    *,
    site: SiteEntry,
    instance_id: str,
    input_sizes: dict[str, int],
    site_info_payload: dict[str, Any] | None,
    phase_timings: dict[str, Any] | None = None,
    phase_timings_source: str | None = None,
    site_records_dir: str | None = None,
) -> RunRecord:
    """Assemble a typed ``clio-relay.run-record.v1`` from an ended ``OperationRecord``."""
    unknowns: list[str] = []
    spec = _job_spec_dict(record)
    result = _as_dict(record.result)
    end = _as_dict(result.get("end"))
    plan = _as_dict(result.get("plan"))

    packages = _extract_packages(spec, unknowns)
    inputs = _extract_inputs(spec, input_sizes, unknowns)
    env_dict = _as_dict(spec.get("environment"))
    env_keys = sorted(str(k) for k in env_dict)
    couplings = [_as_dict(c) for c in _as_list(spec.get("couplings")) if isinstance(c, dict)]
    arguments = [str(a) for a in _as_list(spec.get("arguments"))]
    rationale = _as_str(plan.get("why")) or _as_str(_as_dict(spec.get("attributes")).get("why"))

    problem = ProblemEvidence(
        spec_digest=record.spec_digest,
        packages=packages,
        executable=_as_str(spec.get("executable")),
        arguments=arguments,
        couplings=couplings,
        inputs=inputs,
        environment_keys=env_keys,
        sizing_rationale=rationale,
    )

    resources = _extract_resources(spec, result, unknowns)

    submitted_dt = _submitted_at(record)
    started_dt = _parse_dt(result.get("started_at"))
    ended_dt = _parse_dt(result.get("ended_at")) or _parse_dt(result.get("bound_ended_at"))

    queue_wait_s: float | None = None
    if started_dt is not None:
        wait_delta = (started_dt - submitted_dt).total_seconds()
        if wait_delta >= 0:
            queue_wait_s = round(wait_delta, 3)
    else:
        unknowns.append("queue_wait_s: started_at not reported by scheduler")

    wall_s: float | None = None
    if started_dt is not None and ended_dt is not None:
        wall_delta = (ended_dt - started_dt).total_seconds()
        if wall_delta >= 0:
            wall_s = round(wall_delta, 3)
    else:
        unknowns.append("wall_s: started_at or ended_at not reported by scheduler")

    pace, latest_step, total_steps = _extract_pace(result, started_dt, unknowns)

    if phase_timings is None:
        raw_pt = result.get("phase_timings")
        if isinstance(raw_pt, dict) and raw_pt:
            phase_timings = cast(dict[str, Any], raw_pt)
            phase_timings_source = phase_timings_source or "jarvis.metadata"
    if not phase_timings:
        unknowns.append("phase_timings: not reported by package or clio-run-result.json")

    timings = TimingEvidence(
        submitted_at=submitted_dt.isoformat(),
        started_at=started_dt.isoformat() if started_dt is not None else None,
        ended_at=ended_dt.isoformat() if ended_dt is not None else None,
        queue_wait_s=queue_wait_s,
        wall_s=wall_s,
        phase_timings=phase_timings,
        pace=pace,
        latest_step=latest_step,
        total_steps=total_steps,
    )

    outputs = [
        OutputSummary(
            name=out.name,
            path=out.path,
            size=out.size,
            role=_as_str(out.metadata.get("role")),
        )
        for out in record.outputs
    ]
    issues = [_as_dict(i) for i in _as_list(result.get("issues")) if isinstance(i, dict)]
    outcome = OutcomeEvidence(
        state=record.state.value,
        how=_as_str(end.get("how")),
        exit_code=record.exit_code,
        application_exit_code=_as_int(end.get("application_exit_code")),
        native_state=_as_str(result.get("native_state")),
        jarvis_state=_as_str(result.get("jarvis_state")),
        scheduler_cause=_as_str(end.get("cause")),
        headline=_as_str(end.get("sentence")) or _as_str(result.get("message")),
        outputs=outputs,
        issues=issues,
    )

    site_profile = _extract_site_profile(
        site_info_payload, resources.queue_name, resources.hosts, unknowns
    )

    now = utc_now()
    when_dt = ended_dt or record.updated_at or now
    kind: Literal["run", "serve"] = "serve" if record.kind == "serve" else "run"
    return RunRecord(
        record_id=new_record_id(record.operation_id, when_dt),
        when=when_dt.isoformat(),
        recorded_at=now.isoformat(),
        operation_id=record.operation_id,
        kind=kind,
        site=record.site,
        site_name=site.title,
        adapter=record.adapter,
        pilot=bool(spec.get("pilot", False)),
        problem=problem,
        resources=resources,
        timings=timings,
        outcome=outcome,
        site_profile=site_profile,
        provenance=RecordProvenance(
            recorded_by_instance=instance_id,
            relay_version=_relay_version(),
            source="local",
            site_records_dir=site_records_dir,
            phase_timings_source=phase_timings_source,
        ),
        unknowns=unknowns,
    )


async def capture_finished_run(
    service: RelayService,
    record: OperationRecord,
    adapter: BaseAdapter[Any],
    *,
    input_sizes: dict[str, int] | None = None,
) -> RunRecord | None:
    """Persist a run record for a finalized ``run``/``serve`` when memory is enabled."""
    if record.kind not in ("run", "serve") or record.handle is None or not record.state.final:
        return None
    if not _should_remember(record):
        return None
    existing_result = _as_dict(record.result)
    if existing_result.get("run_record_id"):
        return None

    settings = service.run_record_settings.effective()
    if not settings.enabled:
        return None

    try:
        site = service.site(record.site)
    except Exception:
        logger.debug("skipping run record for unknown site %s", record.site, exc_info=True)
        return None

    sizes = dict(input_sizes or {})
    for digest in record.input_digests:
        key = digest.lower()
        if key not in sizes:
            try:
                path = service.content.path_for(key)
                if path.is_file():
                    sizes[key] = path.stat().st_size
            except Exception:
                pass

    site_info_payload: dict[str, Any] | None = None
    try:
        site_info_payload = await asyncio.wait_for(
            describing.site_info(service, site), timeout=_SITE_INFO_TIMEOUT_S
        )
    except Exception:
        logger.debug("site_info unavailable while capturing run record for %s", record.operation_id)

    phase_timings: dict[str, Any] | None = None
    phase_timings_source: str | None = None
    if not isinstance(existing_result.get("phase_timings"), dict):
        phase_timings, phase_timings_source = await _fallback_phase_timings(adapter, record)

    site_records_dir: str | None = None
    if settings.site_sharing and "files" in type(adapter).implements:
        try:
            site_records_dir = resolve_site_records_dir(site.records_dir, settings)
        except Exception:
            logger.warning(
                "invalid site records_dir for %s; keeping record local", site.id, exc_info=True
            )

    run_record = build_run_record(
        record,
        site=site,
        instance_id=service.instance_id,
        input_sizes=sizes,
        site_info_payload=site_info_payload,
        phase_timings=phase_timings,
        phase_timings_source=phase_timings_source,
        site_records_dir=site_records_dir,
    )

    try:
        service.run_records.write_local(run_record, shared_dir=settings.shared_path())
    except OSError:
        logger.warning("failed to write local run record %s", run_record.record_id, exc_info=True)
        return None

    if site_records_dir is not None and "files" in type(adapter).implements:
        try:
            files = await adapter.files()
            await asyncio.wait_for(
                service.run_records.publish_to_site(files, site_records_dir, run_record),
                timeout=_SITE_PUBLISH_TIMEOUT_S,
            )
        except Exception:
            logger.warning(
                "failed to publish run record %s to %s:%s",
                run_record.record_id,
                site.id,
                site_records_dir,
                exc_info=True,
            )

    with service.operations.locked(record.operation_id):
        current = service.operation(record.operation_id)
        updated_result = dict(current.result or {})
        updated_result["run_record_id"] = run_record.record_id
        current.result = updated_result
        service.operations.put(record.operation_id, current)

    return run_record
