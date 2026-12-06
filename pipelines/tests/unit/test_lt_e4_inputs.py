"""E4 scenario inputs (scripts/lt_e4_inputs.py) on the owner-run E4 fetch (local-only; skipped when absent).

Real files only, no network. Pure helpers run in this venv; the full extraction runs in the isolated
PyPSA env (openpyxl). Failure tests: corrupted or failed-receipt file refused (integrity), missing
file refused with no output written, negative / gapped / renumbered series refused, a 2026 currency
factor not invented when the HICP file has no 2026 data.
"""
import importlib.util
import json
import shutil
import subprocess
import sys
import zipfile

import pytest

from conftest import REPO

sys.path.insert(0, str(REPO / "scripts"))          # lt_e4_inputs imports lt_e4_fetch as a sibling
spec = importlib.util.spec_from_file_location("lt_e4_inputs", REPO / "scripts/lt_e4_inputs.py")
X = importlib.util.module_from_spec(spec)
spec.loader.exec_module(X)
import lt_e4_fetch as F  # noqa: E402

LT_PY = REPO / "local_only/lt/pypsa-eur/.pixi/envs/default/python.exe"


@pytest.fixture(scope="module")
def raw():
    try:
        d = F.latest_batch("Demand.zip")
    except ValueError:
        pytest.skip("owner-run E4 fetch (make lt-e4-fetch) required")
    if len(list(d.glob("*.meta.json"))) < 8:
        pytest.skip("E4 fetch incomplete")
    return d


def hydro_text(raw, node, kind, year):
    with zipfile.ZipFile(raw / "Hydro-Inflow.zip") as z:
        return z.read(f"Hydro-Inflow/Hydro Inflows/{year}/{node}_Hydro_Inflows_{kind}_{year}.csv").decode("utf-8")


def test_hicp_reads_published_cells_and_does_not_invent_2026(raw):
    annual = json.loads((raw / "hicp_annual_index.json").read_text(encoding="utf-8"))
    monthly = json.loads((raw / "hicp_monthly_index.json").read_text(encoding="utf-8"))
    i24 = X.hicp_value(annual, freq="A", unit="INX_A_AVG", coicop="CP00", geo="EA20", time="2024")
    i25 = X.hicp_value(annual, freq="A", unit="INX_A_AVG", coicop="CP00", geo="EA20", time="2025")
    assert i24 and i25 and i25 > i24
    c26 = X.hicp_conversion(annual, monthly, "EA20", 2026)
    assert c26["available"] is False and "factor" not in c26
    assert c26["latest_full_year"] == 2025 and c26["latest_full_year_factor"] == pytest.approx(i25 / i24)
    c25 = X.hicp_conversion(annual, monthly, "EA20", 2025)
    assert c25["available"] is True and c25["basis"] == "annual average" and c25["factor"] == pytest.approx(i25 / i24)


def test_hydro_csv_daily_and_weekly(raw):
    d = X.hydro_csv_stats(hydro_text(raw, "LUG1", "HRR", 2030))
    w = X.hydro_csv_stats(hydro_text(raw, "DE00", "HOL", 2030))
    assert (d["resolution"], d["periods"], d["columns"]) == ("day", 365, 30)
    assert (w["resolution"], w["periods"]) == ("week", 53)
    assert d["annual_sum_min"] <= d["annual_sum_mean"] <= d["annual_sum_max"]


def test_hydro_csv_refuses_negative_and_renumbered_days(raw):
    lines = hydro_text(raw, "LUG1", "HRR", 2030).splitlines()
    first = lines[1].split(",")
    neg = "\n".join([lines[0], ",".join([first[0], "-1.0", *first[2:]]), *lines[2:]])
    with pytest.raises(ValueError, match="negative"):
        X.hydro_csv_stats(neg)
    with pytest.raises(ValueError, match="1..n"):
        X.hydro_csv_stats("\n".join([lines[0], *lines[2:]]))       # day 1 missing: not renumbered or filled


def test_column_stats_refuses_gaps_and_negatives(raw):
    body = [[None, None, *map(float, line.split(",")[1:])] for line in hydro_text(raw, "LUG1", "HRR", 2030).splitlines()[1:]]
    s = X.column_stats(body)
    assert s["hours"] == 365 and len(s["columns"]) == 30
    gapped = [r[:] for r in body]
    gapped[10][4] = None
    with pytest.raises(ValueError, match="gap"):
        X.column_stats(gapped)
    neg = [r[:] for r in body]
    neg[3][5] = -227.5
    with pytest.raises(ValueError, match="invalid"):
        X.column_stats(neg)
    assert X.column_stats(neg, allow_negative=True)["columns"][6]["min"] == -227.5


def test_latest_batch_finds_the_folder_that_holds_the_file(tmp_path):
    for stamp, names in (("e4-20261205T000000Z", ["Demand.zip"]), ("e4-20261206T000000Z", ["README.docx"])):
        (tmp_path / stamp).mkdir()
        for n in names:
            (tmp_path / stamp / f"{n}.meta.json").write_text("{}", encoding="utf-8")
    assert F.latest_batch("Demand.zip", tmp_path).name == "e4-20261205T000000Z"   # not hidden by the later fetch
    assert F.latest_batch("README.docx", tmp_path).name == "e4-20261206T000000Z"
    with pytest.raises(ValueError):
        F.latest_batch("Hydro-Inflow.zip", tmp_path)


def test_receipt_check_refuses_corrupted_and_failed_files(raw, tmp_path):
    for n in ("Line-data.zip", "Line-data.zip.meta.json"):
        shutil.copy(raw / n, tmp_path)
    path, src = F.verified(tmp_path, "Line-data.zip")
    assert src["sha256"].startswith("sha256:") and src["bytes"] == path.stat().st_size
    data = bytearray(path.read_bytes())
    data[200] ^= 0xFF
    path.write_bytes(bytes(data))
    with pytest.raises(ValueError, match="integrity"):
        F.verified(tmp_path, "Line-data.zip")
    shutil.copy(raw / "Line-data.zip", tmp_path)
    meta = json.loads((tmp_path / "Line-data.zip.meta.json").read_text(encoding="utf-8"))
    (tmp_path / "Line-data.zip.meta.json").write_text(json.dumps({**meta, "outcome": "unknown"}), encoding="utf-8")
    with pytest.raises(ValueError, match="integrity"):
        F.verified(tmp_path, "Line-data.zip")


def run(*args):
    return subprocess.run([str(LT_PY), "-X", "utf8", str(REPO / "scripts/lt_e4_inputs.py"), *map(str, args)],
                          capture_output=True, text=True, encoding="utf-8", cwd=REPO, timeout=900)


@pytest.fixture(scope="module")
def draft(raw, tmp_path_factory):
    if not LT_PY.exists():
        pytest.skip("isolated PyPSA env required")
    out = tmp_path_factory.mktemp("e4in") / "inputs.json"
    r = run("--raw-dir", raw, "--out", out)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(out.read_text(encoding="utf-8"))


def test_full_extraction_is_sourced(draft):
    assert draft["ready"] is False and draft["nodes"] == ["DE00", "LUG1"]
    assert len(draft["source_files"]) == 11 and all(s["sha256"].startswith("sha256:") or len(s["sha256"]) == 64
                                                   for s in draft["source_files"])
    for y in ("2030", "2035", "2040", "2050"):
        assert "DE00-LUG1" in draft["grid"][y]                     # internal to DE_LU: excluded when summing
        assert all(b["cells"].startswith(f"Year_{y}!B") for b in draft["grid"][y].values())
        for node in ("DE00", "LUG1"):
            m = draft["demand_central"][y]["ELECTRICITY_MARKET"]["nodes"][node]
            assert m["hours"] == 8760 and len(m["climate_columns"]) >= 1
            assert all(c["cells"].startswith(f"{node}!") and c["min"] >= 0 for c in m["climate_columns"].values())
    assert set(draft["demand_high_economy"]) == {"2035", "2040"} == set(draft["demand_low_economy"])
    assert set(draft["hydro"]["lu00_vs_lug1"].values()) == {"identical"}   # LUG1 only, never both
    c = draft["currency"]
    assert c["EA20"]["available"] is True and c["EA20"]["wanted_year"] == 2025 and c["EA20"]["basis"] == "annual average"
    assert c["EA20_2026_check"]["available"] is False                # why the owner chose 2025 EUR


def test_vianden_and_german_hydro_capacities_are_sourced(draft):
    hc = draft["hydro_capacity"]
    assert draft["storage_nodes"] == ["LUV1"] and set(hc) == {"DE00", "LUG1", "LUV1"}
    for y in ("2030", "2035", "2040", "2050"):
        v = hc["LUV1"][y]
        assert v["member"].endswith(f"PEMMDB_LUV1_NationalTrends_{y}.xlsx")
        turb = [r for k, r in v["rows"].items() if "Pure Pump Storage" in k and "turbining" in k]
        assert len(turb) == 1 and turb[0]["value"] > 0 and turb[0]["cell"].startswith("Hydro!B")
        assert hc["DE00"][y]["rows"], "DE00 hydro sheet read nothing"


def test_variant_prices_are_read_from_their_own_sheets(draft):
    v = draft["fuel_and_co2_variants"]
    assert all(c["cell"].startswith("HEV!") for row in v["high_economy"]["rows"].values() for c in row.values())
    assert all(c["cell"].startswith("LEV!") for row in v["low_economy"]["rows"].values() for c in row.values())
    hi, lo = v["high_economy"]["ratio_to_central"]["Gas"], v["low_economy"]["ratio_to_central"]["Gas"]
    assert all(hi[y] > 1 > lo[y] for y in hi)                     # high above central above low, every year


def test_fixed_demand_total_is_the_sum_of_parts_plus_t39_losses(draft):
    dem, tot, loss = draft["demand_central"]["2030"], draft["demand_fixed_total"]["central"]["2030"], draft["loss_factors_t39"]
    assert loss["DE00"]["2030"]["cell"].startswith("T39!") and 0 < loss["DE00"]["2030"]["value"] < 0.2
    for col, t in tot["climate_columns"].items():
        by_node = {n: sum(dem[p]["nodes"][n]["climate_columns"][col]["sum"] for p in X.FIXED_PARTS
                          if not dem[p]["nodes"][n].get("absent")) for n in ("DE00", "LUG1")}
        assert t["net"] == pytest.approx(sum(by_node.values()))
        assert t["with_losses"] == pytest.approx(sum(v * (1 + loss[n]["2030"]["value"]) for n, v in by_node.items()))
    assert tot["absent"] == ["ELECTRICITY_PROSUMER_BEHIND_THE_METER_FIXED_LOAD/LUG1"]   # listed, not filled
    hi = draft["demand_fixed_total"]["high_economy"]["2035"]
    assert any("taken from central" in a for a in hi["absent"])                          # README 6: NT+ is the reference


def test_demand_totals_refuse_mixed_climate_columns(draft):
    dem = json.loads(json.dumps({"2030": draft["demand_central"]["2030"]}))
    cols = dem["2030"]["ELECTRICITY_PROSUMER"]["nodes"]["DE00"]["climate_columns"]
    first = next(iter(cols))
    cols["renamed"] = cols.pop(first)
    with pytest.raises(ValueError, match="climate columns"):
        X.demand_totals(dem)


def test_missing_file_is_refused_and_nothing_written(raw, tmp_path):
    if not LT_PY.exists():
        pytest.skip("isolated PyPSA env required")
    for n in raw.iterdir():
        if n.name.startswith("Demand.zip") or n.stat().st_size > 50_000_000:
            continue
        shutil.copy(n, tmp_path)
    r = run("--raw-dir", tmp_path, "--out", tmp_path / "x.json")
    assert r.returncode == 2 and "integrity" in r.stderr and not (tmp_path / "x.json").exists()
