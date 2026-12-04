"""The site's resource graph: which one relay and JARVIS use, and what relay reads from it.

:data:`GRAPH_LOOKUP` picks the graph JARVIS places the ranks from. A person asks
whole cores per rank; Slurm's ``cpus_per_task`` counts hardware threads, so on
Slurm the cores become the cores times that graph's threads per core
(``cpu.smallest.threads_per_core``). It is a resource-graph fact, read once on
the site by the site script (:data:`CORES_STEP`), whatever adapter reached the
site. A graph that does not say is a typed unknown: one CPU per core, and the
reason why, in the ``clio-relay.cores.v1`` record the plan shows (:func:`sized`).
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

JARVIS reads a named graph and never writes it; what it records goes to its
site home, which relay sets to ``SH``, the directory of relay's own graph, so
every write stays under the CLIO site home. ``JG`` is what relay exports as
``JARVIS_RESOURCE_GRAPH``: the site's graph, or empty with none, so JARVIS's own
graph in ``SH`` is relay's (``GO``; jarvis-cd 1.9.18 keeps its state in
``JARVIS_SITE_HOME`` without a site graph too). A site graph in ``SH`` itself is
relay's own: JARVIS refuses a site home that holds the site graph.
"""

CORES_PY = r"""import json, os, sys
pipeline, graph, source, asked = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
record = {"schema_version": "clio-relay.cores.v1", "cores_per_rank": asked,
          "scheduler": None, "unit": None, "threads_per_core": None,
          "cpus_per_task": asked, "graph": graph or None, "graph_source": source or None,
          "heterogeneous": None, "unknown": None}
try:
    import yaml
except ImportError:
    yaml = None
def threads():
    if not graph:
        return None, "the site has no resource graph"
    if not os.path.isfile(graph):
        return None, "there is no resource graph at " + graph
    try:
        with open(graph, encoding="utf-8") as f:
            found = yaml.safe_load(f)
    except (OSError, yaml.YAMLError) as error:
        return None, "cannot read the resource graph " + graph + ": " + str(error)
    cpu = found.get("cpu") if isinstance(found, dict) else None
    if not isinstance(cpu, dict):
        return None, "the resource graph " + graph + " has no cpu section (jarvis rg build)"
    if isinstance(cpu.get("heterogeneous"), bool):
        record["heterogeneous"] = cpu["heterogeneous"]
    smallest = cpu.get("smallest")
    tpc = smallest.get("threads_per_core") if isinstance(smallest, dict) else None
    if isinstance(tpc, bool) or not isinstance(tpc, int) or tpc < 1:
        return None, "the resource graph " + graph + " names no threads_per_core"
    return tpc, None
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
            tpc, record["unknown"] = threads()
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
times the resource graph's ``cpu.smallest.threads_per_core`` (one per core when the graph
does not say, and why it does not), and prints a ``clio-relay.cores.v1`` line. It sets
rather than multiplies, so a plan and its submit render the same pipeline."""
assert "'" not in CORES_PY

CORES_STEP = r"""# Slurm counts a rank's CPUs in hardware threads and the person asks whole cores:
# the threads per core are the resource graph's, the one JARVIS places the ranks from ($G).
if [ -n "$cores" ]; then
  case $cores in *[!0-9]*|0*) fail 64 "the cores per rank $cores are not a whole number" ;; esac
  rm -f "$job/relay.cores.json"
  if [ -n "$py" ]; then
    "$py" -c "$CORES_PY" "$pipeline" "$G" "$GS" "$cores" > "$job/relay.cores.json.tmp" \
      || fail 66 "relay could not size the Slurm CPUs of $pipeline"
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
    if isinstance(tpc, int):
        graph = record.get("graph") or "the resource graph"
        return (
            f"Slurm CPUs per rank: {cores} cores x {tpc} threads per core = {cpus} "
            f"(threads per core from {graph})"
        )
    return (
        f"Slurm CPUs per rank: {cpus}, one per core: the threads per core are unknown "
        f"({record.get('unknown') or 'no reason given'})"
    )
