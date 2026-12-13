"""The shell scripts relay sends to a site: the JARVIS site script and the package listing.

They run under /bin/sh or bash with stand-in ``jarvis``, ``scontrol`` and
``squeue`` programs that log what they were asked.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from clio_relay.jarvis_site import PACKAGES_SCRIPT, parse_packages, site_pin
from clio_relay.jarvis_submit import (
    EXIT_DIGEST,
    EXIT_MISSING,
    EXIT_REFUSED,
    EXIT_USAGE,
    JARVIS_FILE,
    PIPELINE_FILE,
    SERVICE_NODE_FILE,
    SITE_SCRIPT,
    SUBMISSION_FILE,
    jarvis_refused,
    parse_handle,
)
from clio_relay.jobs.refusals import RefusalReason

from ..conftest import listed, make_repo

pytestmark = pytest.mark.release_platform("posix")

FAKE_JARVIS = """#!/bin/sh
echo "JARVIS_ROOT=${JARVIS_ROOT:-} $*" >> "$JARVIS_LOG"
[ "${JARVIS_NO_BUILTIN:-}" = 1 ] || echo "builtin left on" >> "$JARVIS_LOG"
[ -z "${JARVIS_INSTALL_ANSWERS:-}" ] || echo "answers $JARVIS_INSTALL_ANSWERS" >> "$JARVIS_LOG"
case "$1 $2" in
  "init "*)
    mkdir -p "$4"
    printf 'config_dir: %s\\nprivate_dir: %s\\nshared_dir: %s\\nno_builtin: true\\n' \\
      "$2" "$3" "$4" > "$JARVIS_ROOT/jarvis_config.yaml" ;;
  "repo add") echo "- $3" >> "$JARVIS_ROOT/repos.yaml" ;;
  "repo list")
    [ "$3" = +json ] || exit 2
    printf '{"schema_version":"jarvis.repos.v1","builtin":false,"repos":['
    sed -n 's/^ *- *//p' "$JARVIS_ROOT/repos.yaml" | {
      sep=
      while IFS= read -r dir; do
        printf '%s{"name":"%s","path":"%s","git":null,"packages":[' "$sep" "${dir##*/}" "$dir"
        sep=, inner=
        for p in "$dir/${dir##*/}"/*/pkg.py; do
          [ -f "$p" ] || continue
          p=${p%/pkg.py}
          printf '%s{"name":"%s","menu":[{"name":"listed","match":"%s"}],"contract":null}' \\
            "$inner" "${p##*/}" '^Rank 0 - ET \\\\d+'
          inner=,
        done
        printf ']}'
      done
    }
    printf ']}\\n' ;;
  "ppl install")
    case " $* " in
      *" +submit "*)
        printf '{"execution_id":"install","schema_version":"jarvis.execution.handle.v1"}\\n'
        exit 0 ;;
      *" +check "*) ;;
      *)
        # JARVIS's own build on this host, under its limits.
        sleep "${JARVIS_BUILD_SLEEP:-0}"
        printf '{"schema_version":"jarvis.install-report.v1","satisfied":true}\\n'
        exit "${JARVIS_BUILD_RC:-0}" ;;
    esac
    printf '{"schema_version":"jarvis.install-report.v1","satisfied":%s,"issues":%s,' \\
      "${JARVIS_SATISFIED:-true}" "${JARVIS_ISSUES:-[]}"
    printf '"placement":%s}\\n' "${JARVIS_PLACEMENT:-null}"
    exit "${JARVIS_INSTALL_RC:-0}" ;;
  "ppl check")
    if [ -n "${JARVIS_CHECK_RC:-}" ]; then
      printf '{"schema_version":"jarvis.pipeline-check.v1","ok":false,"errors":'
      printf '[{"kind":"host_slice_overlap","field":"pkgs[1].host_slice",'
      printf '"message":"the slices overlap"}]}\\n'
      exit "$JARVIS_CHECK_RC"
    fi
    printf '{"schema_version":"jarvis.pipeline-check.v1","ok":true,'
    printf '"services":[{"nodes":{"first":2,"end":3}}]}\\n' ;;
  "ppl submit")
    case " $* " in
      *" +plan "*)
        if [ -n "${JARVIS_PLAN_RC:-}" ]; then echo "no +plan here" >&2; exit "$JARVIS_PLAN_RC"; fi
        printf '{"plan_sha256":"%s","schema_version":"jarvis.submit-plan.v1"}\\n' \\
          "${JARVIS_PLAN_SHA:-ab12}"
        exit 0 ;;
    esac
    if [ -n "${JARVIS_SUBMIT_RC:-}" ]; then
      echo "sbatch said no" >&2
      [ "$JARVIS_SUBMIT_RC" != 3 ] \\
        || printf '{"schema_version":"jarvis.install-report.v1","submitted":false}\\n'
      exit "$JARVIS_SUBMIT_RC"
    fi
    echo "submitting $3"
    printf '{"execution_id":"%s","schema_version":"jarvis.execution.handle.v1"}\\n' "$5" ;;
esac
"""


def _program(directory: Path, name: str, body: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(body)
    path.chmod(0o755)
    return path


def _env(tmp_path: Path, bin_dir: Path, **extra: str) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if key
        not in ("SLURM_JOB_ID", "SLURM_JOB_NODELIST", "PBS_NODEFILE", "PBS_JOBID", "JARVIS_ROOT")
    }
    env["PATH"] = f"{bin_dir}:/usr/bin:/bin"
    env["JARVIS_LOG"] = str(tmp_path / "jarvis.log")
    env["CLIO_RELAY_JARVIS_HOME"] = str(tmp_path / "site")
    env.update(extra)
    return env


def _root(tmp_path: Path) -> Path:
    """The site's JARVIS root, set up the way relay's setup leaves it, holding ``src/demo``."""
    root = tmp_path / "site" / "jarvis"
    if not root.is_dir():
        repo = make_repo(tmp_path / "src")
        root.mkdir(parents=True)
        (root / "shared").mkdir()
        shared = (root / "shared").resolve()
        (root / "jarvis_config.yaml").write_text(
            f"config_dir: {root}/config\nprivate_dir: {root}/private\n"
            f"no_builtin: true\nshared_dir: {shared}\n"
        )
        (root / "repos.yaml").write_text(f"repos:\n- {repo}\n")
        (root / "relay.pin").write_text(site_pin() + "\n")
    return root


def _job_dir(tmp_path: Path) -> tuple[Path, str]:
    _root(tmp_path)
    job = tmp_path / "job"
    job.mkdir(exist_ok=True)
    return job, listed(tmp_path / "src" / "demo", "demo.hello")["digest"]


PIPELINE = "name: op_x\npkgs:\n- pkg_type: demo.hello\n  pkg_name: pkg\n"


def _site(
    job: Path,
    env: dict[str, str],
    digest: str,
    package: str,
    jarvis: str,
    execution: str,
    *rest: str,
    mode: str = "check",
) -> subprocess.CompletedProcess[str]:
    steps = f"{package}@{digest}"
    if jarvis and "/" not in jarvis and not jarvis.startswith("~"):
        # Relay never looks JARVIS up on PATH, so a bare name is the stand-in's full path.
        jarvis = f"{env['PATH'].split(':')[0]}/{jarvis}"
    return subprocess.run(
        [
            "/bin/bash",
            "-c",
            SITE_SCRIPT,
            "clio-relay-jarvis",
            mode,
            jarvis,
            execution,
            steps,
            *rest,
        ],
        cwd=job,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _jarvis(tmp_path: Path) -> Path:
    return _program(tmp_path / "bin", "jarvis", FAKE_JARVIS)


def test_submit_hands_the_pipeline_to_jarvis_ppl_submit(tmp_path: Path) -> None:
    job, digest = _job_dir(tmp_path)
    jarvis = _jarvis(tmp_path)
    (job / PIPELINE_FILE).write_text(PIPELINE)
    env = _env(tmp_path, tmp_path / "bin")
    done = _site(job, env, digest, "demo.hello", "jarvis", "op_x", mode="submit")
    assert done.returncode == 0, done.stderr
    root = tmp_path / "site" / "jarvis"
    log = (tmp_path / "jarvis.log").read_text().splitlines()
    assert log == [
        f"JARVIS_ROOT={root} ppl install yaml {job}/{PIPELINE_FILE} +check +json",
        f"JARVIS_ROOT={root} ppl check yaml {job}/{PIPELINE_FILE} +json",
        f"JARVIS_ROOT={root} ppl submit {job}/{PIPELINE_FILE} --execution-id op_x +json",
    ]
    # The fake check names a service whose first allocation index is 2.
    assert (job / SERVICE_NODE_FILE).read_text() == "2\n"
    assert "sbatch" not in done.stdout
    handle = parse_handle((job / SUBMISSION_FILE).read_text())
    assert handle is not None and handle["execution_id"] == "op_x"
    assert not (job / "relay.exitcode").exists()
    assert (job / JARVIS_FILE).read_text() == f"{jarvis}\n"
    # The pipeline writes its own directory in the root's JARVIS shared one, no link.
    pipeline_dir = (root / "shared").resolve() / "op_x"
    assert pipeline_dir.is_dir() and not pipeline_dir.is_symlink()
    assert (job / "relay.shared").read_text() == f"{pipeline_dir}\n"


def test_a_pipeline_jarvis_refuses_is_never_submitted(tmp_path: Path) -> None:
    job, digest = _job_dir(tmp_path)
    _jarvis(tmp_path)
    (job / PIPELINE_FILE).write_text(PIPELINE)
    env = _env(tmp_path, tmp_path / "bin", JARVIS_CHECK_RC=str(EXIT_REFUSED))
    done = _site(job, env, digest, "demo.hello", "jarvis", "op_x", mode="submit")
    assert done.returncode == EXIT_REFUSED
    assert "ppl submit" not in (tmp_path / "jarvis.log").read_text()
    assert not (job / SUBMISSION_FILE).exists()
    refusal = jarvis_refused(done.stdout, site="lab", what="the pipeline")
    assert refusal.reason == RefusalReason.INVALID_SPEC
    assert refusal.data["kinds"] == ["host_slice_overlap"]
    assert "the slices overlap" in refusal.message


@pytest.mark.parametrize("rc", [0, 3])
def test_check_asks_jarvis_what_is_installed_and_submits_nothing(tmp_path: Path, rc: int) -> None:
    job, digest = _job_dir(tmp_path)
    _jarvis(tmp_path)
    (job / PIPELINE_FILE).write_text(PIPELINE)
    satisfied = "true" if rc == 0 else "false"
    env = _env(tmp_path, tmp_path / "bin", JARVIS_INSTALL_RC=str(rc), JARVIS_SATISFIED=satisfied)
    done = _site(job, env, digest, "demo.hello", "jarvis", "op_x", mode="check")
    assert done.returncode == rc, done.stderr
    report = json.loads(done.stdout.strip().splitlines()[-1])
    assert report["satisfied"] is (rc == 0)
    last = (tmp_path / "jarvis.log").read_text().splitlines()[-1]
    assert last.endswith(f"ppl install yaml {job}/{PIPELINE_FILE} +check +json")
    assert "ppl submit" not in (tmp_path / "jarvis.log").read_text()
    assert not (job / SUBMISSION_FILE).exists()


PLACEMENT = '[{"kind":"install_placement","answerable":true,"scope":"site","issue_id":"sha256:p"}]'


def test_the_site_script_runs_only_the_reviewed_content(tmp_path: Path) -> None:
    job, digest = _job_dir(tmp_path)
    _jarvis(tmp_path)
    env = _env(tmp_path, tmp_path / "bin")
    inner = tmp_path / "src" / "demo" / "demo"
    (inner / "hello" / "pkg.py").chmod(0o755)
    for change in ("mode", "content"):
        done = _site(job, env, digest, "demo.hello", "jarvis", "op_x", PIPELINE)
        assert done.returncode == EXIT_DIGEST, change
        assert f"not the reviewed {digest}" in done.stderr
        (inner / "_contract" / "base.py").write_text("SHARED = 2\n")
    assert not (tmp_path / "jarvis.log").exists()
    (inner / "other" / "pkg.py").write_text("# another package's edit\n")
    (inner / "hello" / "__pycache__" / "more.pyc").write_bytes(b"\0")
    again = listed(tmp_path / "src" / "demo", "demo.hello")["digest"]
    assert _site(job, env, again, "demo.hello", "jarvis", "op_x", PIPELINE).returncode == 0
    (inner / "hello" / "link").symlink_to("/etc/passwd")
    linked = _site(job, env, again, "demo.hello", "jarvis", "op_x", PIPELINE)
    assert linked.returncode == EXIT_DIGEST
    assert "symbolic link" in linked.stderr
    missing = _site(job, env, again, "demo.nothing", "jarvis", "op_x", PIPELINE)
    assert missing.returncode == EXIT_MISSING
    assert "demo.nothing is not in the site's JARVIS root" in missing.stderr


def test_a_repositorys_requirements_are_reviewed_and_provided_only_once_approved(
    tmp_path: Path,
) -> None:
    root = _root(tmp_path)
    plain = _jarvis(tmp_path)
    # A site-named JARVIS whose Python, by its shebang, is this one.
    named = _program(
        tmp_path / "bin",
        "jarvis-named",
        f"#!{sys.executable}\nimport subprocess, sys\n"
        f"sys.exit(subprocess.call([{str(plain)!r}, *sys.argv[1:]]))\n",
    )
    mine = make_repo(tmp_path / "user", repo="mine", packages=("solver",))
    project = mine / "pyproject.toml"
    project.write_text(
        '[project]\nname = "mine"\ndependencies = ["jarvis-cd>=999", "no-such-relay-dist>=1"]\n'
    )
    env = _env(tmp_path, tmp_path / "bin")
    argv = ["/bin/sh", "-c", PACKAGES_SCRIPT, "clio-relay-packages", "add"]
    home = str(tmp_path / "site")

    # Adding installs and checks nothing: the requirements are part of the review.
    added = subprocess.run(
        [*argv, home, site_pin(), str(named), str(mine)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert added.returncode == 0, added.stderr
    assert str(mine.resolve()) in (root / "repos.yaml").read_text()
    listing = parse_packages(added.stdout)
    assert isinstance(listing, list)
    [item] = [item for item in listing if item["name"] == "mine.solver"]
    # jarvis-cd is relay's pin, never a repository's requirement.
    assert item["requires"] == ["no-such-relay-dist>=1"]
    assert item["digest"] == listed(mine, "mine.solver")["digest"]
    assert "../pyproject.toml" in {f["path"] for f in item["files"]}

    # The approved run checks them in the site-named JARVIS before JARVIS runs.
    job = tmp_path / "job"
    job.mkdir()
    mine_pipeline = PIPELINE.replace("demo.hello", "mine.solver")
    refused = _site(job, env, item["digest"], "mine.solver", str(named), "op_x", mine_pipeline)
    assert refused.returncode == 1
    assert "lacks the Python requirements of mine: no-such-relay-dist>=1" in refused.stderr
    assert '"step":"requirements"' in refused.stdout
    assert " ppl " not in (tmp_path / "jarvis.log").read_text()

    # Another pyproject.toml is another package, reviewed again.
    project.write_text('[project]\nname = "mine"\ndependencies = ["jarvis-cd>=999"]\n')
    stale = _site(job, env, item["digest"], "mine.solver", str(named), "op_x", mine_pipeline)
    assert stale.returncode == EXIT_DIGEST
    again = listed(mine, "mine.solver")["digest"]
    assert again != item["digest"]
    done = _site(job, env, again, "mine.solver", str(named), "op_x", mine_pipeline)
    assert done.returncode == 0, done.stderr
    assert " ppl install " in (tmp_path / "jarvis.log").read_text()


def test_the_site_script_checks_its_arguments_and_the_layout(tmp_path: Path) -> None:
    job, digest = _job_dir(tmp_path)
    _jarvis(tmp_path)
    env = _env(tmp_path, tmp_path / "bin")
    for bad in ("hello", "demo.hello.x", "demo.he-llo", "demo/x.hello"):
        done = _site(job, env, digest, bad, "jarvis", "op_x", PIPELINE)
        assert done.returncode == EXIT_USAGE, bad
        assert "are not <repo>.<package>" in done.stderr
    mode = _site(job, env, digest, "demo.hello", "jarvis", "", PIPELINE, mode="up")
    assert mode.returncode == EXIT_USAGE
    assert "clio-relay jarvis: unknown mode up" in mode.stderr
    unnamed = _site(job, env, digest, "demo.hello", "jarvis", "", PIPELINE, mode="submit")
    assert unnamed.returncode == EXIT_USAGE
    assert "needs an execution id" in unnamed.stderr
    wrong_repo = _site(job, env, digest, "other.hello", "jarvis", "op_x", PIPELINE)
    assert wrong_repo.returncode == EXIT_MISSING
    assert "other.hello is not in the site's JARVIS root" in wrong_repo.stderr
    assert not (tmp_path / "jarvis.log").exists()
