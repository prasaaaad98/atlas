"""Offline E0 CLI checks on owner-fetched originals; never fabricate market fixtures.

Called by pipelines-test. Requires the isolated upstream runtime and local batch;
CI skips without these internal-only files. Corruption tests alter temporary copies.
"""
import json
import subprocess
from pathlib import Path

import pytest

from conftest import REPO


@pytest.fixture
def inputs():
    python = REPO / "local_only/lt/pypsa-eur/.pixi/envs/default/python.exe"
    pointer = REPO / "local_only/lt/source-audit/latest-approved-batch.txt"
    if not python.exists() or not pointer.exists():
        pytest.skip("owner-fetched E0 batch and isolated runtime required")
    raw = Path(pointer.read_text().strip())
    if not (raw / "PEMMDB_2.X.zip.provenance.json").exists():
        pytest.skip("E0 download not complete")
    return python, raw


def run(inputs, raw=None):
    python, original = inputs
    return subprocess.run(
        [str(python), str(REPO / "scripts/lt_e0_draft.py"),
         "--raw-dir", str(raw or original)],
        capture_output=True, text=True, encoding="utf-8", cwd=REPO,
        timeout=90,
    )


def test_real_batch_produces_source_draft_not_model_ready(inputs):
    result = run(inputs)
    assert result.returncode == 0, result.stderr
    draft = json.loads(result.stdout)
    assert draft["ready"] is False
    assert draft["source_currency_base_year"] == 2024
    assert draft["requested_currency_base_year"] == 2026
    assert draft["co2_eur_per_tonne"]["2027"] is None
    assert set(draft["battery_source_nodes"]) == {"DE00", "LUG1", "ES00", "SE03"}
    assert "zone_aggregation" in draft["pending"]
    assert draft["scenarios"]["low"] is None
    assert len(draft["source_files"]) == 3


def test_source_capacity_is_preserved_without_conversion(inputs):
    fixture = REPO / "pipelines/tests/fixtures_local/lt_e0/observed.json"
    if not fixture.exists():
        pytest.skip("saved source-cell observation required")
    observed = json.loads(fixture.read_text())
    result = run(inputs)
    assert result.returncode == 0, result.stderr
    row = json.loads(result.stdout)["battery_source_nodes"]["DE00"]["2030"]
    assert row["discharge_mw"] == observed["de00_2030_battery_discharge_mw"]
    assert row["source_member"] == observed["source_member"]


def test_corrupt_original_is_rejected(inputs, tmp_path):
    name = "TYNDP2026Scenarios_Fuel_CO2_Prices.xlsx"
    raw = inputs[1]
    (tmp_path / name).write_bytes((raw / name).read_bytes()[:-1])
    (tmp_path / (name + ".provenance.json")).write_bytes(
        (raw / (name + ".provenance.json")).read_bytes())
    result = run(inputs, tmp_path)
    assert result.returncode == 2
    assert "integrity" in result.stderr


def test_missing_input_is_not_filled(inputs, tmp_path):
    result = run(inputs, tmp_path)
    assert result.returncode == 2
    assert "missing" in result.stderr.lower()
