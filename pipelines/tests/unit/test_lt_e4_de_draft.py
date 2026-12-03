"""E4 Germany scenario source draft on the owner-fetched TYNDP batch (local-only; skipped when absent).

Real files only. Checks: every value carries its source cell; utility-scale + residential batteries
equal the E0 "Battery Total" read from the same workbook (two independent label lookups agree);
2027 is not invented; a corrupted copy of the fuel workbook is refused (hash receipt).
"""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from conftest import REPO


@pytest.fixture(scope="module")
def batch():
    python = REPO / "local_only/lt/pypsa-eur/.pixi/envs/default/python.exe"
    pointer = REPO / "local_only/lt/source-audit/latest-approved-batch.txt"
    if not python.exists() or not pointer.exists():
        pytest.skip("owner-fetched TYNDP batch and isolated runtime required")
    raw = Path(pointer.read_text().strip())
    if not (raw / "PEMMDB_2.X.zip.provenance.json").exists():
        pytest.skip("TYNDP download not complete")
    return python, raw


def run(python, script, *args):
    return subprocess.run([str(python), str(REPO / "scripts" / script), *map(str, args)],
                          capture_output=True, text=True, encoding="utf-8", cwd=REPO, timeout=300)


@pytest.fixture(scope="module")
def draft(batch, tmp_path_factory):
    python, raw = batch
    out = tmp_path_factory.mktemp("e4") / "draft.json"
    r = run(python, "lt_e4_de_draft.py", "--raw-dir", raw, "--out", out)
    assert r.returncode == 0, r.stderr
    return json.loads(out.read_text(encoding="utf-8"))


def test_draft_is_sourced_and_not_ready(draft):
    assert draft["ready"] is False and draft["zone"] == "DE_LU" and set(draft["fleet"]) == {"DE00", "LUG1"}
    assert "2027" not in draft["fleet"]["DE00"] and any("2027" in x for x in draft["pending"])
    for year, d in draft["fleet"]["DE00"].items():
        assert d["member"].endswith(f"PEMMDB_DE00_NationalTrends_{year}.xlsx")
        assert d["pv_gw"]["cell"].startswith("Solar!") and d["onshore_gw"]["cell"].startswith("Wind!")
        assert all(v["cells"].startswith("Thermal!C") for v in d["thermal_mw_by_fuel"].values())
    assert all(v["cell"].startswith("NT!") for row in draft["fuel_and_co2"].values() for v in row.values())


def test_battery_parts_add_up_to_the_e0_total(batch, draft):
    python, raw = batch
    r = run(python, "lt_e0_draft.py", "--raw-dir", raw)
    assert r.returncode == 0, r.stderr
    e0 = json.loads(r.stdout)["battery_source_nodes"]["DE00"]
    for year in ("2030", "2035", "2040"):
        d = draft["fleet"]["DE00"][year]
        parts = d["battery_utility_scale"]["discharge_mw"] + d["battery_residential"]["discharge_mw"]
        assert parts == pytest.approx(e0[year]["discharge_mw"], abs=1e-3)


def test_corrupted_fuel_workbook_is_refused(batch, tmp_path):
    python, raw = batch
    name = "TYNDP2026Scenarios_Fuel_CO2_Prices.xlsx"
    shutil.copy(raw / f"{name}.provenance.json", tmp_path)
    data = bytearray((raw / name).read_bytes())
    data[100] ^= 0xFF
    (tmp_path / name).write_bytes(bytes(data))
    r = run(python, "lt_e4_de_draft.py", "--raw-dir", tmp_path, "--out", tmp_path / "x.json")
    assert r.returncode == 2 and "integrity" in r.stderr and not (tmp_path / "x.json").exists()
