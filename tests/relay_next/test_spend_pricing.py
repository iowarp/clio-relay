"""Tests for resource-graph billing-aware spend pricing and spend-card wording."""

from __future__ import annotations

from typing import Any

from clio_relay.adapters.base import PartitionInfo, SiteInfo
from clio_relay.jobs.spec import JobSpec
from clio_relay.site import describing, pricing
from clio_relay.sites.models import SiteEntry, SpendPolicy
from clio_relay.surface.guarding import approval_message, cost_text


def _site_info(*, billing: Any = None, physical_cores: int | None = 20) -> SiteInfo:
    graph: dict[str, Any] = {"path": "/etc/jarvis/resource_graph.yaml", "source": "site"}
    if billing is not None:
        graph["billing"] = billing
    facts: dict[str, Any] = {"resource_graph": graph}
    if physical_cores is not None:
        facts["compute_cores"] = {"compute": {"physical_cores": physical_cores}}
        facts["cpu"] = {"smallest": {"physical_cores": physical_cores}}
    return SiteInfo(
        adapter="worker",
        scheduler="slurm",
        partitions=[PartitionInfo(name="compute", default=True, nodes=22, cpus_per_node=40)],
        facts=facts,
        verbs=["describe", "run"],
    )


def _site_entry(ask: str | float = "always") -> SiteEntry:
    return SiteEntry(
        id="cluster",
        name="Cluster",
        adapter="worker",
        spend=SpendPolicy(ask=ask),  # type: ignore[arg-type]
    )


def _shared_viewer_spec(*, exclusive: bool = False, duration: str = "PT1H30M") -> JobSpec:
    return JobSpec.model_validate(
        {
            "executable": "pvserver",
            "resources": {
                "node_count": 1,
                "processes_per_node": 1,
                "cpu_cores_per_process": 1,
                "exclusive_node_use": exclusive,
            },
            "attributes": {"duration": duration, "queue_name": "compute"},
        }
    )


def test_shared_job_on_per_core_site_charges_claimed_cores() -> None:
    info = _site_info(billing="per_core", physical_cores=20)
    viewer = pricing.charge("cluster", _shared_viewer_spec(), info=info).with_layout(
        _shared_viewer_spec()
    )
    assert viewer.billing == "per_core"
    assert viewer.upper_bound is False
    assert viewer.unit == "core-hours"
    assert viewer.amount == 1.5
    assert viewer.node_hours == 0.075
    assert cost_text(viewer) == (
        "up to 1 h 30 min on 1 of 20 cores (1.5 core-hours, 0.075 node-hours)"
    )

    selftest_spec = _shared_viewer_spec(duration="PT10M")
    selftest = pricing.charge("cluster", selftest_spec, info=info).with_layout(selftest_spec)
    assert selftest.node_hours == 0.0083
    assert cost_text(selftest) == (
        "up to 10 min on 1 of 20 cores (about 0.17 core-hours, under 0.01 node-hours)"
    )

    # Spend limit ("Ask above a limit") uses the exact same charge.node_hours number.
    site = _site_entry(ask=0.5)
    assert site.spend.needs_approval(viewer.node_hours) is False
    assert site.spend.needs_approval(selftest.node_hours) is False


def test_exclusive_job_and_per_node_site_charge_whole_nodes() -> None:
    per_core_info = _site_info(billing="per_core", physical_cores=20)
    excl_spec = _shared_viewer_spec(exclusive=True)
    excl = pricing.charge("cluster", excl_spec, info=per_core_info)
    assert excl.exclusive is True
    assert excl.node_hours == 1.5
    assert excl.unit == "node-hours"
    assert excl.upper_bound is False
    assert cost_text(excl) == "up to 1 h 30 min on 1 whole node (1.5 node-hours)"

    per_node_info = _site_info(billing={"unit": "per_node"}, physical_cores=20)
    shared = pricing.charge("cluster", _shared_viewer_spec(exclusive=False), info=per_node_info)
    assert shared.exclusive is False
    assert shared.billing == "per_node"
    assert shared.billing_source == "site resource graph (/etc/jarvis/resource_graph.yaml)"
    assert shared.cores_claimed == 1
    assert shared.node_hours == 1.5
    assert shared.unit == "node-hours"
    assert shared.upper_bound is False
    assert cost_text(shared) == (
        "up to 1 h 30 min on 1 of 20 cores "
        "(1.5 node-hours; site charges per node, "
        "per site resource graph (/etc/jarvis/resource_graph.yaml))"
    )
    assert _site_entry(ask=0.5).spend.needs_approval(shared.node_hours) is True


def test_unknown_billing_prices_shared_job_by_claimed_cores() -> None:
    info = _site_info(billing=None, physical_cores=20)
    spec = _shared_viewer_spec(exclusive=False)
    charge = pricing.charge("cluster", spec, info=info).with_layout(spec)
    assert charge.billing is None
    assert charge.billing_source is None
    assert charge.upper_bound is False
    assert charge.unit == "core-hours"
    assert charge.amount == 1.5
    assert charge.node_hours == 0.075
    assert cost_text(charge) == (
        "up to 1 h 30 min on 1 of 20 cores (1.5 core-hours, 0.075 node-hours)"
    )

    card = approval_message("Start paraview", _site_entry(ask=0.5), charge)
    assert "1.5 core-hours" in card
    assert "0.075 node-hours" in card
    assert _site_entry(ask=0.5).spend.needs_approval(charge.node_hours) is False


def test_charge_plan_prices_check_and_build_through_shared_path() -> None:
    info = _site_info(billing=None, physical_cores=20)
    check_plan: dict[str, Any] = {
        "action": "install_check",
        "nodes": 1,
        "partition": "compute",
        "time_limit_s": 1800,
        "install_job": {"nodes": 1, "ntasks": 1, "exclusive": False, "partition": "compute"},
    }
    check = pricing.charge_plan("cluster", check_plan, info=info)
    assert check.exclusive is False
    assert check.cores_claimed == 1
    assert check.unit == "core-hours"
    assert check.amount == 0.5
    assert check.node_hours == 0.025
    assert cost_text(check) == ("up to 30 min on 1 of 20 cores (0.5 core-hours, 0.025 node-hours)")
    assert _site_entry(ask=0.1).spend.needs_approval(check.node_hours) is False

    build_plan: dict[str, Any] = {
        "action": "install",
        "nodes": 1,
        "partition": "compute",
        "time_limit_s": 1800,
        "install_job": {"nodes": 1, "ntasks": 1, "exclusive": True, "partition": "compute"},
    }
    build = pricing.charge_plan("cluster", build_plan, info=info)
    assert build.exclusive is True
    assert build.cores_claimed is None
    assert build.unit == "node-hours"
    assert build.amount == 0.5
    assert build.node_hours == 0.5
    assert cost_text(build) == "up to 30 min on 1 whole node (0.5 node-hours)"
    assert _site_entry(ask=0.1).spend.needs_approval(build.node_hours) is True


def test_partition_specific_billing_override_and_describing_section() -> None:
    described = describing.site_info(
        "@@scheduler slurm\n@@graph_path /g.yaml\n@@graph_source site\n@@billing\n"
        '{"unit":"per_node","partitions":{"compute":"per_core"}}\n',
        adapter="worker",
        address="cluster",
        verbs=["describe", "run"],
        remote_dir="~/.clio-relay",
        jarvis="",
        graph_setting="",
        outputs_dir=None,
    )
    assert described.info.facts["resource_graph"]["billing"] == {
        "unit": "per_node",
        "partitions": {"compute": "per_core"},
    }
    assert pricing.billing_mode(described.info, "compute") == "per_core"
    assert pricing.billing_mode(described.info, "gpu") == "per_node"


def test_pipeline_charge_rank_totals_and_nodes_line() -> None:
    info = _site_info(billing="per_node", physical_cores=20)
    site = _site_entry(ask="always")

    mixed_spec = JobSpec.model_validate(
        {
            "packages": [
                {"name": "clio_jarvis.pvserver", "parameters": {"host_slice": "0:1"}},
                {"name": "clio_jarvis.xcompact3d", "parameters": {"host_slice": "1:5"}},
            ],
            "resources": {
                "node_count": 5,
                "process_count": 100,
                "processes_per_node": 20,
                "exclusive_node_use": True,
            },
            "attributes": {"duration": "PT50M", "queue_name": "compute"},
        }
    )
    mixed = (
        pricing.charge("cluster", mixed_spec, info=info)
        .with_layout(mixed_spec)
        .with_step_ranks([(4, 4), (80, 20)])
    )
    assert mixed.ranks == 84
    assert mixed.ranks_per_node is None
    mixed_card = approval_message("Start pipeline", site, mixed, mixed_spec.steps(), exclusive=True)
    assert "- Nodes: 5, 84 ranks in all, whole nodes (exclusive)" in mixed_card
    assert "  1. clio_jarvis.pvserver on nodes 0:1, 1 node, 4 ranks" in mixed_card
    assert "  2. clio_jarvis.xcompact3d on nodes 1:5, 4 nodes, 80 ranks (20 per node)" in mixed_card

    uniform_spec = JobSpec.model_validate(
        {
            "packages": [
                {"name": "clio_jarvis.step_a", "parameters": {"host_slice": "0:1"}},
                {"name": "clio_jarvis.step_b", "parameters": {"host_slice": "1:5"}},
            ],
            "resources": {
                "node_count": 5,
                "process_count": 100,
                "processes_per_node": 20,
                "exclusive_node_use": True,
            },
            "attributes": {"duration": "PT50M", "queue_name": "compute"},
        }
    )
    uniform = (
        pricing.charge("cluster", uniform_spec, info=info)
        .with_layout(uniform_spec)
        .with_step_ranks([(20, 20), (80, 20)])
    )
    assert uniform.ranks == 100
    assert uniform.ranks_per_node == 20
    uniform_card = approval_message(
        "Start pipeline", site, uniform, uniform_spec.steps(), exclusive=True
    )
    assert "- Nodes: 5, 20 ranks per node (100 in all), whole nodes (exclusive)" in uniform_card

    single_spec = JobSpec.model_validate(
        {
            "package": {"name": "clio_jarvis.xcompact3d"},
            "resources": {
                "node_count": 4,
                "process_count": 80,
                "processes_per_node": 20,
                "exclusive_node_use": True,
            },
            "attributes": {"duration": "PT50M", "queue_name": "compute"},
        }
    )
    single = pricing.charge("cluster", single_spec, info=info).with_layout(single_spec)
    assert single.ranks == 80
    assert single.ranks_per_node == 20
    single_card = approval_message(
        "Run xcompact3d", site, single, single_spec.steps(), exclusive=True
    )
    assert "- Nodes: 4, 20 ranks per node (80 in all), whole nodes (exclusive)" in single_card
