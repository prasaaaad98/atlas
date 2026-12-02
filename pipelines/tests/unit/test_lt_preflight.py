"""LT-E0 configuration failures, using the actual repo proposal; no market data/network.

The CLI must expose unresolved preparation, not imply that a scenario model is installed.
Called by make pipelines-test. Mutations below are invalid configs, not data fixtures.
"""

from copy import deepcopy

import pytest
import yaml

from atlas_pipelines.lt.preflight import inspect_plan
from conftest import REPO


def proposal():
    return yaml.safe_load((REPO / "config/lt/preparation.yaml").read_text(encoding="utf-8"))


def test_real_proposal_is_consistent_but_not_ready():
    report = inspect_plan(proposal(), REPO)
    assert report["errors"] == []
    assert report["ready"] is False
    # Environment and a smoke-network fixture are verified; a representative compute
    # benchmark and the input audit still are not, so the proposal stays not ready.
    assert {"compute_benchmark_recorded", "workflow_input_audit_complete"} <= set(report["pending"])
    assert "environment_verified" not in report["pending"]


@pytest.mark.parametrize("field,value,expected", [
    ("work_dir", "../outside", "work_dir"),
    ("work_dir", "lake/lt", "work_dir"),
    ("work_dir", "pipelines/.venv/lt", "work_dir"),
    ("work_dir", ".", "work_dir"),
    ("zones", ["NOT_A_ZONE"], "zone"),
    ("weather_summary", "p90", "weather"),
])
def test_invalid_configuration_is_rejected(field, value, expected):
    cfg = deepcopy(proposal())
    cfg[field] = value
    result = inspect_plan(cfg, REPO)
    assert not result["ready"]
    assert any(expected in e for e in result["errors"])


def test_test_year_cannot_be_used_for_selection():
    cfg = proposal()
    cfg["hindcast_split"]["selection"] = cfg["hindcast_split"]["test"][:]
    assert any("overlap" in e for e in inspect_plan(cfg, REPO)["errors"])


def test_approval_string_is_not_a_boolean_approval():
    cfg = proposal()
    cfg["decisions"]["scope_confirmed"] = "true"
    assert "scope_confirmed" in inspect_plan(cfg, REPO)["pending"]


def test_reversed_years_are_rejected():
    cfg = proposal()
    cfg["hindcast_split"]["train"], cfg["hindcast_split"]["test"] = (
        cfg["hindcast_split"]["test"], cfg["hindcast_split"]["train"])
    assert any("chronological" in e for e in inspect_plan(cfg, REPO)["errors"])
