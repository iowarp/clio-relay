"""The site's resource graph: which one relay and JARVIS use, and what relay reads from it.

:data:`GRAPH_LOOKUP` picks the graph JARVIS places the ranks from. A person asks
whole cores per rank; Slurm's ``cpus_per_task`` counts hardware threads, so on
Slurm the cores become the cores times that graph's threads per core
(``cpu.smallest.threads_per_core``). It is a resource-graph fact, read once on
the site by the site script (:data:`CORES_STEP`) through JARVIS's own reader,
whatever adapter reached the site. A graph that does not say is a typed
unknown: one CPU per core, and the reason why, in the ``clio-relay.cores.v1``
record the plan and the approval show (:func:`sized`), with the scheduler's
configuration as unconfirmed evidence only.
Other schedulers count cores and keep them.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

GRAPH_LOOKUP = (
    'if [ -n "$G" ]; then GS=setting; else\n'
    "  G=${JARVIS_RESOURCE_GRAPH:-}\n"
    '  if [ -z "$G" ] && command -v bash >/dev/null 2>&1; then\n'
    '    GT=; command -v timeout >/dev/null 2>&1 && GT="timeout 20"\n'
    '    G=$($GT bash -lc \'printf "@@graph=%s\\n" "${JARVIS_RESOURCE_GRAPH:-}"\' '
    "</dev/null 2>/dev/null | sed -n 's/^@@graph=//p' | tail -n 1) || G=\n"
    "  fi\n"
    '  case $G in "~") G=$HOME ;; "~/"*) G=$HOME/${G#??} ;; esac\n'
    '  if [ -n "$G" ] && [ -f "$G" ] && [ -r "$G" ]; then GS=site; else G=$GO; GS=relay; fi\n'
    "fi\n"
    'gdir() { d=${1%/*}; (cd "$d" 2>/dev/null && pwd -P) || printf \'%s\\n\' "$d"; }\n'
    "SH=; JG=$G\n"
    'if [ -n "$GO" ]; then\n'
    "  SH=${GO%/*}\n"
    '  if [ "$GS" != relay ] && [ "$(gdir "$G")" = "$(gdir "$GO")" ]; then G=$GO; GS=relay; fi\n'
    '  if [ "$GS" = relay ]; then JG=; fi\n'
    "fi\n"
)
"""Shell lines that set ``G`` to the site's JARVIS resource graph and ``GS`` to its source.

``G`` comes in as the site's ``jarvis_graph`` setting (empty when unset) and
``GO`` as the graph relay keeps under the CLIO site home. The setting wins
(``GS=setting``). Without it, the graph the site publishes as
``$JARVIS_RESOURCE_GRAPH`` in the person's login environment is the site's
(``GS=site``) when it names a readable file: the call's own environment first,
then a login shell's, for a site that sets it only there. Relay never overrides
it. Only with neither is it relay's own (``GS=relay``), which relay's network
collection fills.

JARVIS reads that one graph and nothing over it (jarvis-cd's ``graph_file``):
with a named graph, ``JG``, exported as ``JARVIS_RESOURCE_GRAPH``, is it (or the
person's full copy of it in ``SH``, when they could not write the cluster's
file); with none, ``JG`` is empty and JARVIS's graph is relay's own (``GO``,
in ``SH``). ``SH``, the directory of relay's own graph, is exported as
``JARVIS_SITE_HOME``: beside a named graph it holds JARVIS's proposals for the
graph's gaps and the install decisions, never a second graph. A graph a former
JARVIS kept there is unused, and describe names it so. A site graph in ``SH``
itself is relay's own.
"""

CORES_PY = r"""import contextlib, json, os, sys
pipeline, graph, source, asked = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
record = {"schema_version": "clio-relay.cores.v1", "cores_per_rank": asked,
          "scheduler": None, "unit": None, "threads_per_core": None,
          "cpus_per_task": asked, "graph": graph or None, "graph_source": source or None,
          "heterogeneous": None, "unknown": None, "scheduler_reports": None}
try:
    import yaml
except ImportError:
    yaml = None
def threads(partition):
    try:
        from jarvis_cd.core.cpu_topology import cpu_topology
    except ImportError:
        return None, "this JARVIS cannot read the cpu topology of the resource graph"
    try:
        with contextlib.redirect_stdout(sys.stderr):
            found = cpu_topology(partition)
    except Exception as error:
        return None, "JARVIS could not read the resource graph: " + str(error)
    record["graph"] = found.get("graph") or record["graph"]
    record["heterogeneous"] = found.get("heterogeneous")
    record["scheduler_reports"] = found.get("scheduler_reports")
    tpc = found.get("threads_per_core")
    if found.get("source") and isinstance(tpc, int) and not isinstance(tpc, bool) and tpc > 0:
        return tpc, None
    return None, found.get("unknown") or "the resource graph names no threads_per_core"
if yaml is None:
    record["unknown"] = "the Python JARVIS runs with has no PyYAML"
else:
    with open(pipeline, encoding="utf-8") as f:
        document = yaml.safe_load(f)
    block = document.get("scheduler") if isinstance(document, dict) else None
    if isinstance(block, dict) and "cpus_per_task" in block:
        record["scheduler"] = block.get("name")
        record["unit"] = "cores"
        if block.get("name") == "slurm":
            record["unit"] = "hardware threads"
            part = block.get("partition")
            tpc, record["unknown"] = threads(str(part) if part else None)
            record["threads_per_core"] = tpc
            record["cpus_per_task"] = asked * (tpc or 1)
        if block["cpus_per_task"] != record["cpus_per_task"]:
            block["cpus_per_task"] = record["cpus_per_task"]
            with open(pipeline + ".tmp", "w", encoding="utf-8") as f:
                yaml.safe_dump(document, f, sort_keys=False, default_flow_style=False)
            os.replace(pipeline + ".tmp", pipeline)
print(json.dumps(record, separators=(",", ":")))
"""
"""The site script's cores step, run with JARVIS's Python: ``<pipeline> <graph> <source>
<cores per rank>``. On Slurm it sets the pipeline's ``cpus_per_task`` to the cores per rank
times the resource graph's threads per core, and prints a ``clio-relay.cores.v1`` line. It
sets rather than multiplies, so a plan and its submit render the same pipeline.

The threads per core are JARVIS's (``jarvis_cd.core.cpu_topology``): the one reader of
the graph JARVIS places the ranks from, so the cores block of JARVIS's plan, ``describe``
and this record share one source and one reason. A graph that does not say is one CPU
per core, with JARVIS's reason and, in ``scheduler_reports``, the scheduler's
configuration as unconfirmed evidence that sizes nothing."""
assert "'" not in CORES_PY

BILLING_PY = r"""import json, sys
try:
    import yaml
except ImportError:
    sys.exit(0)
with open(sys.argv[1], encoding="utf-8") as f:
    doc = yaml.safe_load(f)
if isinstance(doc, dict) and doc.get("billing") is not None:
    print(json.dumps(doc["billing"], separators=(",", ":")))
"""
"""Read the optional ``billing`` section of the site's resource graph as JSON."""
assert "'" not in BILLING_PY

CORES_STEP = r"""# Slurm counts a rank's CPUs in hardware threads and the person asks whole cores:
# the threads per core are the resource graph's, the one JARVIS places the ranks from,
# read by JARVIS itself (jarvis_cd.core.cpu_topology), so it runs after JARVIS_ROOT is set.
if [ -n "$cores" ]; then
  case $cores in *[!0-9]*|0*) fail 64 "the cores per rank $cores are not a whole number" ;; esac
  rm -f "$job/relay.cores.json"
  if [ -n "$py" ]; then
    "$py" -c "$CORES_PY" "$pipeline" "$G" "$GS" "$cores" > "$job/relay.cores.json.tmp" \
      || fail 66 "could not size the Slurm CPUs of $pipeline"
  else
    printf '{"schema_version":"clio-relay.cores.v1","cores_per_rank":%s,"cpus_per_task":%s,%s}\n' \
      "$cores" "$cores" '"threads_per_core":null,"unknown":"the site has no Python to read it"' \
      > "$job/relay.cores.json.tmp"
  fi
  mv -f "$job/relay.cores.json.tmp" "$job/relay.cores.json"
  cat "$job/relay.cores.json"
fi
"""
"""The site script's lines that run :data:`CORES_PY` on ``$pipeline`` with the graph
in ``$G`` and keep its record as ``relay.cores.json``, when ``$cores`` is set."""

INSTALL_CORES_PY = r"""import contextlib, json, os, sys
pipeline, graph, source = sys.argv[1], sys.argv[2], sys.argv[3]
record = {"schema_version": "clio-relay.cores.v1", "cores_per_rank": None,
          "scheduler": None, "unit": None, "threads_per_core": None,
          "cpus_per_task": None, "graph": graph or None, "graph_source": source or None,
          "heterogeneous": None, "unknown": None, "scheduler_reports": None}
try:
    import yaml
except ImportError:
    yaml = None
def node_topology(partition):
    try:
        from jarvis_cd.core.cpu_topology import cpu_topology, proposal_value
    except ImportError:
        return None, None, None, "this JARVIS cannot read the cpu topology of the resource graph"
    try:
        with contextlib.redirect_stdout(sys.stderr):
            found = cpu_topology(partition)
    except Exception as error:
        return None, None, None, "JARVIS could not read the resource graph: " + str(error)
    record["graph"] = found.get("graph") or record["graph"]
    record["heterogeneous"] = found.get("heterogeneous")
    record["scheduler_reports"] = found.get("scheduler_reports")
    if found.get("source"):
        tpc = found.get("threads_per_core") or 1
        phys = found.get("physical_cores_per_node")
        cpus = found.get("cpus_per_node") or (phys * tpc if phys else None)
        return phys, cpus, tpc, None
    reports = found.get("scheduler_reports")
    prop = proposal_value(reports) if reports else None
    smallest = (prop or {}).get("smallest") or {}
    tpc = smallest.get("threads_per_core") or 1
    phys = smallest.get("physical_cores")
    cpus = smallest.get("cpus") or (phys * tpc if phys else None)
    return phys, cpus, tpc, found.get("unknown")
if yaml is None:
    record["unknown"] = "the Python JARVIS runs with has no PyYAML"
else:
    with open(pipeline, encoding="utf-8") as f:
        document = yaml.safe_load(f)
    block = document.get("scheduler") if isinstance(document, dict) else None
    if isinstance(block, dict):
        sched = block.get("name")
        record["scheduler"] = sched
        own = block.get("install")
        own = dict(own) if isinstance(own, dict) else {}
        changed = False
        if sched != "local" and not own.get("exclusive"):
            own["exclusive"] = True
            changed = True
        existing = own.get("cpus_per_task")
        if isinstance(existing, int) and not isinstance(existing, bool) and existing > 0:
            record["unit"] = "hardware threads" if sched == "slurm" else "cores"
            record["cpus_per_task"] = existing
            record["cores_per_rank"] = existing
        elif sched == "local":
            n = os.cpu_count() or 1
            record["unit"] = "cores"
            record["threads_per_core"] = 1
            record["cores_per_rank"] = n
            record["cpus_per_task"] = n
        else:
            part = own.get("partition") or block.get("partition")
            phys, node_cpus, tpc, record["unknown"] = node_topology(str(part) if part else None)
            record["threads_per_core"] = tpc
            if sched == "slurm":
                record["unit"] = "hardware threads"
                cpus = node_cpus or (phys * (tpc or 1) if phys else None)
                cores = phys or (cpus // (tpc or 1) if cpus else None)
            else:
                record["unit"] = "cores"
                cpus = phys or node_cpus
                cores = cpus
            if isinstance(cpus, int) and not isinstance(cpus, bool) and cpus > 0:
                record["cpus_per_task"] = cpus
                record["cores_per_rank"] = cores or cpus
                own["cpus_per_task"] = cpus
                changed = True
        if changed:
            block["install"] = own
            with open(pipeline + ".tmp", "w", encoding="utf-8") as f:
                yaml.safe_dump(document, f, sort_keys=False, default_flow_style=False)
            os.replace(pipeline + ".tmp", pipeline)
if record["cpus_per_task"] is not None:
    print(json.dumps(record, separators=(",", ":")))
"""
"""Size an install job's ``scheduler.install.cpus_per_task`` to use the full node
allocation (Slurm hardware threads, PBS cores, or local CPUs) when not already set."""
assert "'" not in INSTALL_CORES_PY

INSTALL_CORES_STEP = r"""case $mode in install|install_plan|recheck|recheck_plan)
  rm -f "$job/relay.cores.json"
  if [ -n "$py" ]; then
    "$py" -c "$INSTALL_CORES_PY" "$pipeline" "$G" "$GS" > "$job/relay.cores.json.tmp" \
      || fail 66 "could not size the install CPUs of $pipeline"
    if [ -s "$job/relay.cores.json.tmp" ]; then
      mv -f "$job/relay.cores.json.tmp" "$job/relay.cores.json"
      cat "$job/relay.cores.json"
      icores=$("$py" -c 'import json, sys
d = json.load(open(sys.argv[1]))
n = d.get("cores_per_rank") or d.get("cpus_per_task")
print(n if isinstance(n, int) and not isinstance(n, bool) and n > 0 else "")' \
        "$job/relay.cores.json" 2>/dev/null) || icores=
      if [ -n "$icores" ]; then
        : "${CMAKE_BUILD_PARALLEL_LEVEL:=$icores}"
        export CMAKE_BUILD_PARALLEL_LEVEL
      fi
    else
      rm -f "$job/relay.cores.json.tmp"
    fi
  fi
  ;;
esac
"""
"""The site script's lines that size ``scheduler.install.cpus_per_task`` to all cores
of the install allocation and match ``CMAKE_BUILD_PARALLEL_LEVEL``."""

SIZED_KEY = "slurm_cpus"
"""Where a plan keeps the site script's ``clio-relay.cores.v1`` record (:func:`sized`)."""


def sized(plan: Mapping[str, Any]) -> str | None:
    """How the site script sized a Slurm job's CPUs per rank, in one line, if it did.

    ``None`` for a scheduler that counts cores (no sizing to show) and for a plan
    with no record; a record whose scheduler the site script could not read
    still says why the threads per core are unknown.
    """
    found = plan.get(SIZED_KEY)
    if not isinstance(found, dict):
        return None
    record = cast(dict[str, Any], found)
    if record.get("unit") == "cores":
        return None
    keys = ("cores_per_rank", "cpus_per_task", "threads_per_core")
    cores, cpus, tpc = (record.get(k) for k in keys)
    if cpus is None:
        asked = f" for {cores} cores per rank" if cores is not None else ""
        return f"Slurm CPUs per rank{asked}: {record.get('unknown') or 'not known yet'}"
    if isinstance(tpc, int) and cores is not None:
        graph = record.get("graph") or "the resource graph"
        return (
            f"Slurm CPUs per rank: {cores} cores x {tpc} threads per core = {cpus} "
            f"(threads per core from {graph})"
        )
    line = (
        f"Slurm CPUs per rank: {cpus}, one per core: the threads per core are unknown "
        f"({record.get('unknown') or 'no reason given'})"
    )
    seen = scheduler_says(record)
    return f"{line}; {seen}" if seen else line


def scheduler_says(record: Mapping[str, Any]) -> str | None:
    """The scheduler's own report of the threads per core in ``record``, as evidence only.

    JARVIS's ``scheduler_reports`` (``confirmed: false``): what the scheduler's
    configuration says, for the person to confirm into the resource graph. It
    never sizes anything. None when there is none.
    """
    reports: object = record.get("scheduler_reports")
    listed: object = (
        cast(dict[str, Any], reports).get("partitions") if isinstance(reports, dict) else None
    )
    if not isinstance(listed, list):
        return None
    seen: list[tuple[str, int]] = []
    for raw in cast(list[object], listed):
        if not isinstance(raw, dict):
            continue
        entry = cast(dict[str, Any], raw)
        tpc: object = entry.get("threads_per_core")
        if isinstance(tpc, int) and not isinstance(tpc, bool):
            seen.append((str(entry.get("partition")), tpc))
    seen.sort()
    if not seen:
        return None
    said = ", ".join(f"{tpc} threads per core on {name}" for name, tpc in seen)
    return (
        f"the scheduler's configuration reports {said} "
        "(unconfirmed, not used; describe's resource_graph.proposals offers it to confirm "
        "into the resource graph)"
    )
