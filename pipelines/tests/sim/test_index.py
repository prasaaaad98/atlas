"""C5 index aggregation, lower-band rule, USD conversion and the publishing gate.

Revenue numbers here are hand-made test inputs to the aggregation (round numbers you can check by
eye, not market data). USD uses REAL saved ECB rates (local-only fixtures; those tests skip in CI).
No network.
"""

from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.core.schemas import FX_RATES, SIM_DAILY
from atlas_pipelines.sim import index, publishing
from atlas_pipelines.sources.ecb import fx
from conftest import FIXTURES, REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
POWER = {"rep-2h-v1": 1.0}
OCT = date(2026, 10, 1)


def sim_rows(days, revenue_by_foresight):
    rows = []
    for d in days:
        for f, rev in revenue_by_foresight.items():
            rows.append({"market": "ENTSOE_DAM", "zone": "DE_LU", "local_date": d, "spec_id": "rep-2h-v1", "foresight": f, "price_source": "actual", "scenario_id": None, "price_basis": "nominal",
                         "revenue": rev(d) if callable(rev) else rev, "charge_cost": 0.0, "discharge_revenue": 0.0,
                         "energy_charged_mwh": 0.0, "energy_discharged_mwh": 0.0, "cycles": 0.0, "upper_bound": 0.0,
                         "hours_in_day": 24.0, "currency": "EUR", "solver_status": "optimal", "used_milp": False,
                         "solver_version": "x", "methodology_version": "vbi-0", "input_snapshot_ids": "x"})
    return pl.DataFrame(rows, schema={c: t for c, (t, _) in SIM_DAILY.items()})


def flat_rates(days, rate=1.1):
    return pl.DataFrame([{"rate_date": d, "base": "EUR", "quote": "USD", "rate": rate, "obs_status": "A",
                          "source_series": fx.SERIES, "fetched_at_utc": datetime(2026, 11, 27, tzinfo=timezone.utc),
                          "source_uri": "x"} for d in days], schema={c: t for c, (t, _) in FX_RATES.items()})


def window(month_start, n):
    return [month_start - timedelta(days=i) for i in range(1, n + 1)]


def test_lower_band_is_persistence_with_under_90_days_of_history():
    d = sim_rows(window(OCT, 89), {"persistence": 1.0, "weekday_lag7": 5.0})
    assert index.choose_lower(d, "rep-2h-v1", OCT)[0] == "persistence"


def test_lower_band_takes_the_higher_earner_over_90_days_and_persistence_on_a_tie():
    better = sim_rows(window(OCT, 90), {"persistence": 1.0, "weekday_lag7": 2.0})
    assert index.choose_lower(better, "rep-2h-v1", OCT)[0] == "weekday_lag7"
    tie = sim_rows(window(OCT, 90), {"persistence": 2.0, "weekday_lag7": 2.0})
    assert index.choose_lower(tie, "rep-2h-v1", OCT)[0] == "persistence"


def test_month_sums_completeness_annualising_and_capture():
    days = index.month_days(OCT)
    d = sim_rows(days, {"perfect": 100.0, "persistence": 80.0})
    d = d.filter(~((pl.col("local_date") == date(2026, 10, 5)) & (pl.col("foresight") == "persistence")))  # one day missing
    daily, monthly, checks = index.build(d, flat_rates(days), "ENTSOE_DAM", "DE_LU", OCT, POWER)
    up = monthly.filter(pl.col("band") == "upper").row(0, named=True)
    lo = monthly.filter(pl.col("band") == "lower").row(0, named=True)
    assert (up["revenue_per_mw_eur"], up["days_included"], up["complete"]) == (3100.0, 31, True)
    assert (lo["revenue_per_mw_eur"], lo["days_included"], lo["complete"]) == (2400.0, 30, False)
    assert lo["annualised_per_mw_eur"] == pytest.approx(2400 / 30 * 365)
    assert lo["capture_ratio"] == pytest.approx(0.8)                    # 2400 / (30 × 100): same days only
    gap = daily.filter((pl.col("local_date") == date(2026, 10, 5)) & (pl.col("band") == "lower")).row(0, named=True)
    assert gap["complete"] is False and gap["revenue_per_mw_eur"] is None  # missing stays missing
    assert up["revenue_per_mw_usd"] == pytest.approx(3100 * 1.1)


ECB = FIXTURES / "ecb" / "usd_eur_2025-12.csv"


@pytest.mark.skipif(not ECB.exists(), reason="ECB fixtures are local-only")
def test_usd_uses_the_days_rate_or_the_latest_earlier_one_on_real_ecb_rates():
    rates, _ = fx.parse(ECB.read_bytes(), datetime(2026, 11, 27, tzinfo=timezone.utc), "fixture")
    dec = date(2025, 12, 1)
    d = sim_rows(index.month_days(dec), {"perfect": 100.0, "persistence": 50.0})
    daily, _, checks = index.build(d, rates, "ENTSOE_DAM", "DE_LU", dec, POWER)
    assert all(c.passed for c in checks if c.severity == "blocking")
    by = {r["local_date"]: r for r in daily.filter(pl.col("band") == "upper").iter_rows(named=True)}
    rate = dict(zip(rates["rate_date"], rates["rate"]))
    assert by[date(2025, 12, 24)]["fx_rate_date"] == date(2025, 12, 24)
    for holiday in (date(2025, 12, 25), date(2025, 12, 26), date(2025, 12, 27), date(2025, 12, 28)):  # TARGET + weekend
        assert by[holiday]["fx_rate_date"] == date(2025, 12, 24)
        assert by[holiday]["revenue_per_mw_usd"] == pytest.approx(100 * rate[date(2025, 12, 24)])


def test_a_long_fx_gap_blocks():
    days = index.month_days(OCT)
    d = sim_rows(days, {"perfect": 100.0, "persistence": 80.0})
    _, _, checks = index.build(d, flat_rates([date(2026, 9, 1)]), "ENTSOE_DAM", "DE_LU", OCT, POWER)
    c = next(c for c in checks if c.check_name == "fx_rate_recent")
    assert (c.severity, c.passed) == ("blocking", False)


def test_publishing_gate_refuses_unconfirmed_zones():
    assert {z: s["derived_index"] for z, s in publishing.statuses(M).items()} == {"DE_LU": "unknown", "ES": "unknown", "SE3": "unknown"}
    with pytest.raises(publishing.PublishingError, match="DE_LU"):
        publishing.require_public(M, ["DE_LU"])
    from dataclasses import replace
    raw = {**M.raw, "entsoe": {**M.raw["entsoe"], "publishing": {**M.raw["entsoe"]["publishing"],
                                                                  "DE_LU": {**M.raw["entsoe"]["publishing"]["DE_LU"], "derived_index": True}}}}
    ok = replace(M, raw=raw)
    publishing.require_public(ok, ["DE_LU"])          # allowed once true
    with pytest.raises(publishing.PublishingError, match="ES"):
        publishing.require_public(ok, ["DE_LU", "ES"])


def put(lake, asset, key, df, layer_path):
    from pathlib import Path

    from atlas_pipelines.core.hashing import sha256_file
    from atlas_pipelines.core.manifest import set_pointer
    f = Path(lake) / layer_path
    f.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(f)
    set_pointer(lake, {"asset_key": asset, "partition_key": key, "uri": layer_path, "content_hash": sha256_file(f),
                       "row_count": df.height, "schema_version": "x", "code_version": "test"})
    return f


def test_index_pipeline_writes_both_tables_and_blocks_on_a_changed_input(lake):
    from pathlib import Path

    from atlas_pipelines.core.manifest import read_pointer
    from atlas_pipelines.core.pipeline import Pipeline
    from atlas_pipelines.core.runner import run_pipeline
    from atlas_pipelines.defs.sim_entsoe import representative_specs
    from atlas_pipelines.defs.sim_index import make_index_task
    days = index.month_days(OCT)
    files = []
    for d in days:
        files.append(put(lake, "gold.sim_daily__entsoe_de_lu", d.isoformat(), sim_rows([d], {"perfect": 100.0, "persistence": 80.0}),
                         f"gold/sim_daily__entsoe_de_lu/date={d}/attempt=t/part-0.parquet"))
    put(lake, "silver.fx_rates__ecb_usd_eur", "2026-10-01", flat_rates(days), "silver/fx_rates__ecb_usd_eur/month=2026-10-01/attempt=t/part-0.parquet")
    two = [s for s in representative_specs() if s.spec_id == "rep-2h-v1"]
    run = lambda: run_pipeline(Pipeline("index_entsoe_monthly", "Europe/Brussels", (make_index_task(M, "DE_LU", specs=two),)),
                               "2026-10-01", lake)
    r = run()
    assert r.status == "SUCCEEDED", [(t.task, t.error) for t in r.tasks]
    m = pl.read_parquet(Path(lake) / read_pointer(lake, "gold.index_monthly__entsoe_de_lu", "2026-10-01")["uri"])
    assert set(m["band"]) == {"upper", "lower"} and m.filter(pl.col("band") == "upper")["revenue_per_mw_eur"][0] == 3100.0
    sim_rows([days[3]], {"perfect": 999.0, "persistence": 80.0}).write_parquet(files[3])   # changed after its pointer
    r = run()
    assert r.status == "FAILED" and "input_hash_matches_pointer" in r.tasks[0].error
