"""Atlas LT benchmark wrapper on real artefacts (local-only; skipped when absent).

Export: the real exporter output of the frozen E1 smoke network (local_only/lt/fixtures/e1-smoke).
Compare: real stored DE_LU prices; the "model" is Spain's real prices relabelled as bus DE00
(plumbing test, not a model claim). Failure tests: missing network, wrong snapshot count
(raw export kept, no silver), changed observed file (hash mismatch blocks).
"""

import json
import shutil
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.defs import lt_benchmark as B
from conftest import REPO

SMOKE = REPO / "local_only/lt/fixtures/e1-smoke"
LAKE = REPO / "lake"


def ctx(tmp_path, key, pointers):
    return SimpleNamespace(lake_root=str(tmp_path), partition_key=key, attempt_id="t1",
                           resolve_input=lambda a, k: pointers.get((a, k)))


def smoke_cfg(**over):
    return {"network": "local_only/lt/fixtures/e1-smoke/solved_2050.nc", "first_utc": "2013-03-01T00:00:00Z",
            "hours": 7, "zones": {}, **over}


def copy_export(network, out):
    """The real export of the E1 smoke network by scripts/lt_export_network.py (lt-export-2)."""
    if not (SMOKE / "export-2/state.csv").exists():
        pytest.skip("E1 smoke export is local-only")
    shutil.copytree(SMOKE / "export-2", out)


def tampered_export(change):
    """A copy of the real export with one recorded fact changed (the check must catch it)."""
    def exporter(network, out):
        copy_export(network, out)
        change(out)
    return exporter


def test_missing_network_blocks(tmp_path):
    mats, checks = B.export_task("x", smoke_cfg(network="local_only/lt/none.nc")).fn(ctx(tmp_path, "2013-03-01", {}))
    assert mats == [] and not checks[0].passed and checks[0].check_name == "network_present"


def test_real_export_becomes_model_prices(tmp_path):
    if not (SMOKE / "solved_2050.nc").exists():
        pytest.skip("E1 smoke network is local-only")
    mats, checks = B.export_task("smoke", smoke_cfg(), exporter=copy_export).fn(ctx(tmp_path, "2013-03-01", {}))
    assert all(c.passed for c in checks)
    assert [m.asset_key for m in mats] == ["bronze.lt_pypsa_export__smoke", "silver.lt_model_prices__smoke",
                                           "silver.lt_model_state__smoke"]
    df = pl.read_parquet(absolute_path(str(tmp_path), mats[1].uri))
    assert df.height == 35 and df["price"].null_count() == 0 and set(df["run"]) == {"smoke"}
    state = pl.read_parquet(absolute_path(str(tmp_path), mats[2].uri))
    assert state.height == 35
    assert state.drop("storage_soc_frac").null_count().sum_horizontal().item() == 0   # null only where no storage
    assert state.filter(pl.col("storage_energy_mwh") > 0)["storage_soc_frac"].null_count() == 0
    assert {"residual_load_mw", "spare_capacity_mw", "vre_curtailment_mw", "storage_soc_frac"} <= set(state.columns)
    # residual load = load - available variable renewables (the definition the calibration relies on)
    assert (state["residual_load_mw"] - (state["load_mw"] - state["vre_available_mw"])).abs().max() < 1e-9


def test_state_balance_failure_blocks_the_state_but_not_the_raw_export(tmp_path):
    def break_balance(out):
        summary = json.loads((out / "summary.json").read_text())
        summary["state_checks"]["system_ac_import_gap_mw"] = 250.0      # e.g. a component left out
        (out / "summary.json").write_text(json.dumps(summary))
    mats, checks = B.export_task("smoke", smoke_cfg(), exporter=tampered_export(break_balance)).fn(ctx(tmp_path, "2013-03-01", {}))
    assert [m.asset_key for m in mats] == ["bronze.lt_pypsa_export__smoke"]
    assert not {c.check_name: c.passed for c in checks}["state_balance_closes"]


def test_missing_state_file_blocks(tmp_path):
    mats, checks = B.export_task("smoke", smoke_cfg(), exporter=tampered_export(lambda out: (out / "state.csv").unlink())).fn(
        ctx(tmp_path, "2013-03-01", {}))
    assert [m.asset_key for m in mats] == ["bronze.lt_pypsa_export__smoke"]
    assert not {c.check_name: c.passed for c in checks}["state_exported"]


def test_wrong_snapshot_count_keeps_raw_but_writes_no_silver(tmp_path):
    if not (SMOKE / "solved_2050.nc").exists():
        pytest.skip("E1 smoke network is local-only")
    mats, checks = B.export_task("smoke", smoke_cfg(hours=168), exporter=copy_export).fn(ctx(tmp_path, "2013-03-01", {}))
    assert [m.asset_key for m in mats] == ["bronze.lt_pypsa_export__smoke"]
    assert not {c.check_name: c.passed for c in checks}["snapshot_count"]


def put(tmp_path, asset, key, src: Path):
    dest = tmp_path / "silver" / asset.split(".", 1)[1] / f"date={key}" / "attempt=t0" / "part-0.parquet"
    dest.parent.mkdir(parents=True)
    shutil.copy(src, dest)
    return {"uri": dest.relative_to(tmp_path).as_posix(), "content_hash": sha256_file(dest)}


def real_price_file(zone, key):
    files = sorted((LAKE / f"silver/power_prices__entsoe_{zone}/date={key}").glob("attempt=*/part-0.parquet"))
    if len(files) != 1:
        pytest.skip("real ENTSO-E prices are local-only")
    return files[0]


@pytest.fixture
def week(tmp_path):
    pointers, es = {}, []
    for i in range(9):
        key = (date(2023, 1, 15) + timedelta(days=i)).isoformat()
        pointers["silver.power_prices__entsoe_de_lu", key] = put(tmp_path, "silver.power_prices__entsoe_de_lu", key,
                                                                  real_price_file("de_lu", key))
        es.append(pl.read_parquet(real_price_file("es", key)))
    model = pl.concat(es).select("interval_start_utc", pl.lit("DE00").alias("bus"), "price")
    path = tmp_path / "model.parquet"
    model.write_parquet(path)
    pointers["silver.lt_model_prices__w", "2023-01-16"] = put(tmp_path, "silver.lt_model_prices__w", "2023-01-16", path)
    return pointers


def test_compare_writes_validation_on_real_prices(tmp_path, week):
    cfg = {"first_utc": "2023-01-16T00:00:00Z", "hours": 168, "zones": {"DE_LU": {"bus": "DE00"}}}
    mats, checks = B.compare_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", week))
    assert all(c.passed for c in checks if c.severity == "blocking")
    hourly = pl.read_parquet(absolute_path(str(tmp_path), mats[0].uri))
    daily = pl.read_parquet(absolute_path(str(tmp_path), mats[1].uri))
    assert hourly["hours"].to_list() == [168] and hourly["mae"][0] > 0
    assert sorted(set(daily["local_date"])) == [date(2023, 1, d) for d in range(17, 23)]


def test_changed_observed_file_blocks(tmp_path, week):
    p = week["silver.power_prices__entsoe_de_lu", "2023-01-18"]
    (tmp_path / p["uri"]).write_bytes(b"changed")
    cfg = {"first_utc": "2023-01-16T00:00:00Z", "hours": 168, "zones": {"DE_LU": {"bus": "DE00"}}}
    mats, checks = B.compare_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", week))
    assert mats == [] and checks[0].check_name == "inputs_valid" and "hash mismatch" in checks[0].metrics["error"]


def test_compare_masks_estimated_hours_and_their_day(tmp_path, week):
    mask = tmp_path / "masked_hours.json"
    mask.write_text(json.dumps({"hours_utc": [{"country": "FR", "utc": "2023-01-18 09:00:00"}]}))
    cfg = {"first_utc": "2023-01-16T00:00:00Z", "hours": 168, "zones": {"DE_LU": {"bus": "DE00"}},
           "masked_hours": str(mask)}
    mats, checks = B.compare_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", week))
    assert all(c.passed for c in checks if c.severity == "blocking")
    loaded = [c for c in checks if c.check_name == "masked_hours_loaded"]
    assert loaded and loaded[0].metrics["hours"] == ["2023-01-18T09:00:00+00:00"]
    hourly = pl.read_parquet(absolute_path(str(tmp_path), mats[0].uri))
    daily = pl.read_parquet(absolute_path(str(tmp_path), mats[1].uri))
    assert hourly["hours"].to_list() == [167] and hourly["masked_hours"].to_list() == [1]
    assert date(2023, 1, 18) not in set(daily["local_date"]) and len(set(daily["local_date"])) == 5


def test_missing_mask_file_blocks(tmp_path, week):
    cfg = {"first_utc": "2023-01-16T00:00:00Z", "hours": 168, "zones": {"DE_LU": {"bus": "DE00"}},
           "masked_hours": str(tmp_path / "absent.json")}
    mats, checks = B.compare_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", week))
    assert mats == [] and checks[0].check_name == "inputs_valid"


# --- evaluate: hindcast battery revenue vs the real Phase C index (ADR-E09) ----------------------

from atlas_pipelines.lt import compare as C  # noqa: E402


def real_index_file(key):
    files = sorted((LAKE / f"gold/sim_daily__entsoe_de_lu/date={key}").glob("attempt=*/part-0.parquet"))
    if len(files) != 1:
        pytest.skip("real Phase C index is local-only (absent or ambiguous partition)")
    return files[0]


@pytest.fixture
def evaluated(tmp_path, week):
    cfg = {"first_utc": "2023-01-16T00:00:00Z", "hours": 168, "zones": {"DE_LU": {"bus": "DE00"}}}
    mats, _ = B.compare_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", week))
    pointers = dict(week)
    pointers["gold.lt_validation_daily__w", "2023-01-16"] = {"uri": mats[1].uri, "content_hash": mats[1].content_hash}
    day = date(2023, 1, 1)
    while day.year == 2023:
        key = day.isoformat()
        pointers["gold.sim_daily__entsoe_de_lu", key] = put(tmp_path, "gold.sim_daily__entsoe_de_lu", key, real_index_file(key))
        day += timedelta(days=1)
    return cfg, pointers, pl.read_parquet(absolute_path(str(tmp_path), mats[1].uri))


def test_evaluate_reconciles_observed_side_with_the_real_index(tmp_path, evaluated):
    cfg, pointers, _ = evaluated
    mats, checks = B.evaluate_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", pointers))
    assert all(c.passed for c in checks if c.severity == "blocking"), [c for c in checks if not c.passed]
    df = pl.read_parquet(absolute_path(str(tmp_path), mats[0].uri))
    m = {(r["spec_id"], r["metric"]): r["value"] for r in df.iter_rows(named=True)}
    for spec in ("rep-1h-v1", "rep-2h-v1", "rep-4h-v1"):
        assert m[spec, "days_compared"] == 6 and m[spec, "index_days"] == 365
        assert m[spec, "revenue_observed_perfect_eur_per_mw"] == pytest.approx(m[spec, "index_revenue_same_days_eur_per_mw"], abs=0.06)
        # "model" here is Spain's real prices relabelled (plumbing): the error is measured, not judged
        assert m[spec, "revenue_error_model_vs_observed"] is not None
    assert m[None, "daily_price_smape"] > 0


def test_missing_index_day_blocks(tmp_path, evaluated):
    cfg, pointers, _ = evaluated
    del pointers["gold.sim_daily__entsoe_de_lu", "2023-05-01"]
    mats, checks = B.evaluate_task("w", cfg).fn(ctx(tmp_path, "2023-01-16", pointers))
    assert mats == [] and checks[0].check_name == "inputs_valid" and "missing" in checks[0].metrics["error"]


def test_index_without_a_compared_day_duplicates_or_mismatch_fail(evaluated):
    _, _, daily = evaluated
    index = pl.concat([pl.read_parquet(real_index_file((date(2023, 1, 15) + timedelta(days=i)).isoformat()))
                       for i in range(9)], how="diagonal_relaxed")
    ok = {c.check_name: c.passed for c in C.hindcast_eval(daily, index, "DE_LU", 2023)[1]}
    assert ok == {"index_rows_unique": True, "index_reconciles": True}
    gap = index.filter(pl.col("local_date") != date(2023, 1, 18))
    assert not {c.check_name: c.passed for c in C.hindcast_eval(daily, gap, "DE_LU", 2023)[1]}["index_covers_compared_days"]
    dup = pl.concat([index, index.filter(pl.col("local_date") == date(2023, 1, 18))])
    assert not {c.check_name: c.passed for c in C.hindcast_eval(daily, dup, "DE_LU", 2023)[1]}["index_rows_unique"]
    off = index.with_columns(pl.when((pl.col("local_date") == date(2023, 1, 18)) & (pl.col("foresight") == "perfect"))
                             .then(pl.col("revenue") + 1).otherwise(pl.col("revenue")).alias("revenue"))
    assert not {c.check_name: c.passed for c in C.hindcast_eval(daily, off, "DE_LU", 2023)[1]}["index_reconciles"]


def test_every_run_models_exactly_the_hours_the_benchmark_expects():
    """2026-12-04: the 2024 solve dropped 29 February (upstream default enable.drop_leap_day: true) and
    was only caught after a 3.6 h solve by the export's snapshot_count check. Catch it from config."""
    from datetime import datetime

    import yaml

    repo = Path(B.__file__).resolve().parents[3]
    upstream = repo / "local_only/lt/pypsa-eur/config/config.default.yaml"
    default_drop = yaml.safe_load(upstream.read_text())["enable"]["drop_leap_day"] if upstream.exists() else True
    for name, run in B.load_runs().items():
        pcfg = yaml.safe_load((repo / run["pypsa_config"]).read_text())
        start = datetime.fromisoformat(pcfg["snapshots"]["start"])
        end = datetime.fromisoformat(pcfg["snapshots"]["end"])
        assert pcfg["snapshots"].get("inclusive", "both") == "both", f"{name}: only inclusive=both is handled here"
        hours, t = 0, start
        drop = (pcfg.get("enable") or {}).get("drop_leap_day", default_drop)
        while t <= end:
            hours += not (drop and t.month == 2 and t.day == 29)
            t += timedelta(hours=1)
        assert hours == run["hours"], f"{name}: PyPSA-Eur models {hours} h, benchmark expects {run['hours']}"


def test_compare_hours_cuts_2025_at_the_last_hourly_hour_and_refuses_bad_cuts():
    runs = B.load_runs()
    for name in ("atlas-hist-year-2025", "atlas-hist-year-2025-vre"):
        assert B.compare_hours(runs[name]) == 273 * 24 - 2          # Jan 1 00:00 .. Sep 30 21:00 UTC
    assert B.compare_hours(runs["atlas-hist-year-2024"]) == 8784     # no cut: the full run
    base = {"first_utc": "2025-01-01T00:00:00Z", "hours": 8760}
    for bad in ("2025-09-30T21:30:00Z", "2024-12-31T23:00:00Z", "2026-01-01T00:00:00Z"):
        with pytest.raises(ValueError):
            B.compare_hours({**base, "compare_last_utc": bad})
