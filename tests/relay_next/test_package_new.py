"""packages(op="new"): the request relay sends to the site, and what it reads back."""

from __future__ import annotations

import pytest

from clio_relay.jarvis_site import Unset
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.surface import package_new


def test_a_name_is_a_repository_and_a_package() -> None:
    assert package_new.split_name("ct_tools.porosity_sweep") == ("ct_tools", "porosity_sweep")


@pytest.mark.parametrize(
    "name", ["porosity", "Ct.sweep", "ct.pore-sweep", ".sweep", "ct.", "a.b.c"]
)
def test_a_malformed_name_is_refused_with_the_form_to_use(name: str) -> None:
    with pytest.raises(Refusal) as raised:
        package_new.split_name(name)
    assert raised.value.reason == RefusalReason.INVALID_ARGUMENTS
    assert "<repo>.<package>" in str(raised.value)


def test_what_the_caller_declares_becomes_the_scaffolds_options() -> None:
    arguments = package_new.scaffold_arguments(
        {"scan": "/data/scan", "sigma": 1.5, "min_voxels": 8},
        ["sweep.json", "overlays/*.png"],
        ["numpy", "scipy"],
        " Sweeps a threshold. ",
    )
    assert arguments == [
        "--param", "scan=/data/scan", "--param", "sigma=1.5", "--param", "min_voxels=8",
        "--output", "sweep.json", "--output", "overlays/*.png",
        "--needs", "numpy", "--needs", "scipy",
        "--summary", "Sweeps a threshold.",
    ]  # fmt: skip
    assert package_new.scaffold_arguments(None, None, None, "") == []


@pytest.mark.parametrize(
    "parameters", [{"Sigma": 1}, {"1x": 1}, {"flag": True}, {"items": [1, 2]}, {"none": None}]
)
def test_a_parameter_relay_cannot_pass_is_refused(parameters: dict[str, object]) -> None:
    with pytest.raises(Refusal) as raised:
        package_new.scaffold_arguments(parameters, None, None, "")
    assert raised.value.reason == RefusalReason.INVALID_ARGUMENTS


def test_the_command_carries_the_script_names_and_force() -> None:
    argv = package_new.scaffold_command(
        "~/.clio-relay", "", script="work/sweep.py", repo="ct_tools", package="sweep",
        arguments=["--param", "sigma=1.5"], force=True,
    )  # fmt: skip
    assert argv[:2] == ["sh", "-c"] and argv[2] == package_new.SCAFFOLD_SCRIPT
    assert argv[4] == "~/.clio-relay"
    assert argv[7:] == ["+force", "work/sweep.py", "ct_tools", "sweep", "--param", "sigma=1.5"]
    kept = package_new.scaffold_command(
        "h", "", script="s.py", repo="r", package="p", arguments=[], force=False
    )
    assert kept[7] == ""


def test_the_site_script_removes_only_one_package_of_a_made_repository() -> None:
    script = package_new.SCAFFOLD_SCRIPT
    assert 'rm -rf "${dest:?}/$repo/$repo/$package"' in script
    assert script.count("rm -rf") == 1
    for check in ('case $repo in ""|*[!a-z0-9_]*)', 'case $package in ""|*[!a-z0-9_]*)'):
        assert check in script and script.index(check) < script.index("rm -rf")
    assert f'dest="$home/{package_new.MADE_DIR}"' in script


def test_the_made_path_or_the_roots_pins_are_read_back() -> None:
    assert package_new.parse_made("noise\n@@made /h/script-packages/ct_tools\n") == (
        "/h/script-packages/ct_tools"
    )
    unset = package_new.parse_made("@@unset\n@@want abc def\n@@at old pin\n")
    assert isinstance(unset, Unset) and unset.want == "abc def" and unset.at == "old pin"
    with pytest.raises(Refusal):
        package_new.parse_made("nothing useful")
