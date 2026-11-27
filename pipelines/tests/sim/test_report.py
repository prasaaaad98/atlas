"""C8 monthly cross-market report: generated from gold tables, internal-marked, traceable, reproducible.

Inputs: REAL ENTSO-E day-ahead days (local-only fixtures; those tests skip in CI) as silver, the
spread index built from them by the real C2 task, and index_monthly rows aggregated by the real C5
code from HAND-MADE daily revenues (round test inputs to the aggregation, not market data).
Failure tests: a zone without its index waits, then blocks; a changed input file blocks; a public
report is refused by the publishing gate; an incomplete month is reported and warned.
"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer, set_pointer
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.core.schemas import FX_RATES, SIM_DAILY
from atlas_pipelines.defs.sim_report import DATASET, make_report_task
from atlas_pipelines.defs.sim_spreads import make_spread_task
from atlas_pipelines.sim import index, publishing, report
from sim_helpers import M, PRICE_DAYS, price_day, put_silver

NOV = date(2026, 11, 1)
LATE = datetime(2026, 12, 20, tzinfo=timezone.utc)     # after the report's wait window
EARLY = datetime(2026, 12, 3, tzinfo=timezone.utc)
# Hand-made perfect / persistence revenue per day (EUR); SE3 gets only 20 days -> incomplete month.
REVENUE = {"DE_LU": (120.0, 90.0), "ES": (150.0, 135.0), "SE3": (60.0, 30.0)}


def _sim(zone, days, perfect, lower):
    rows = [{"market": "ENTSOE_DAM", "zone": zone, "local_date": d, "spec_id": "rep-2h-v1", "foresight": f, "price_source": "actual", "scenario_id": None, "price_basis": "nominal",
             "revenue": r, "charge_cost": 0.0, "discharge_revenue": 0.0, "energy_charged_mwh": 0.0,
             "energy_discharged_mwh": 0.0, "cycles": 0.0, "upper_bound": 0.0, "hours_in_day": 24.0, "currency": "EUR",
             "solver_status": "optimal", "used_milp": False, "solver_version": "x", "methodology_version": "vbi-0",
             "input_snapshot_ids": "x"} for d in days for f, r in (("perfect", perfect), ("persistence", lower))]
    return pl.DataFrame(rows, schema={c: t for c, (t, _) in SIM_DAILY.items()})


def _rates():
    days = [NOV - timedelta(days=5) + timedelta(days=i) for i in range(40)]
    return pl.DataFrame([{"rate_date": d, "base": "EUR", "quote": "USD", "rate": 1.1, "obs_status": "A",
                          "source_series": "test", "fetched_at_utc": LATE, "source_uri": "x"} for d in days],
                        schema={c: t for c, (t, _) in FX_RATES.items()})


def _put(lake, asset, key, df):
    uri = f"gold/{asset.split('.', 1)[1]}/date={key}/attempt=t/part-0.parquet"
    f = Path(lake) / uri
    f.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(f)
    set_pointer(lake, {"asset_key": asset, "partition_key": key, "uri": uri, "content_hash": sha256_file(f),
                       "row_count": df.height, "schema_version": "t", "code_version": "test"})


def go(lake, now=LATE):
    return run_pipeline(Pipeline("report_entsoe_monthly", "Europe/Brussels", (make_report_task(M, now=lambda: now),)),
                        NOV.isoformat(), lake)


@pytest.fixture
def lake(tmp_path):
    lake = str(tmp_path / "lake")
    for zone, (perfect, lower) in REVENUE.items():
        put_silver(lake, price_day(zone, "2026-11-18"))
        spread = make_spread_task(M, zone, now=lambda: LATE)
        assert run_pipeline(Pipeline("spread_index_entsoe_daily", "Europe/Brussels", (spread,)), "2026-11-18", lake).status == "SUCCEEDED"
        days = index.month_days(NOV)[: 20 if zone == "SE3" else 30]
        _, monthly, _ = index.build(_sim(zone, days, perfect, lower), _rates(), "ENTSOE_DAM", zone, NOV, {"rep-2h-v1": 1.0})
        _put(lake, f"gold.index_monthly__entsoe_{zone.lower()}", NOV.isoformat(), monthly)
    return lake


def _text(lake):
    p = read_pointer(lake, f"gold.{DATASET}", NOV.isoformat())
    return (Path(lake) / p["uri"]).read_text(encoding="utf-8"), p


pytestmark = pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E price fixtures are local-only")


def test_report_is_internal_traceable_and_covers_every_zone(lake):
    r = go(lake)
    assert r.status == "SUCCEEDED", r.tasks[0].error
    text, _ = _text(lake)
    lines = text.strip().splitlines()
    assert report.INTERNAL in lines[:4] and lines[-1] == report.INTERNAL
    for z in M.zones:
        assert f"| {z} | rep-2h-v1 | {REVENUE[z][0] * (20 if z == 'SE3' else 30):,.0f} |" in text
    # every input is listed with the hash its pointer holds
    for z in M.zones:
        for asset, key in ((f"gold.index_monthly__entsoe_{z.lower()}", "2026-11-01"),
                           (f"silver.power_prices__entsoe_{z.lower()}", "2026-11-18"),
                           (f"gold.spread_index__entsoe_{z.lower()}", "2026-11-18")):
            assert f"| {asset} | {key} | {read_pointer(lake, asset, key)['content_hash']} |" in text
    assert f"Methodology version(s) on the index rows: {index.METHODOLOGY_VERSION}" in text
    checks = {c["check_name"]: c for c in r.tasks[0].checks}
    assert not checks["index_months_complete"]["passed"] and checks["index_months_complete"]["metrics"]["incomplete"] == ["SE3"]
    assert "| SE3 | rep-2h-v1 |" in text and "20/30 | no |" in text


def test_rerun_is_byte_identical(lake):
    assert go(lake).status == "SUCCEEDED"
    _, first = _text(lake)
    assert go(lake).status == "SUCCEEDED"
    _, second = _text(lake)
    assert first["uri"] != second["uri"] and first["content_hash"] == second["content_hash"]


def test_missing_index_waits_then_blocks(lake):
    p = read_pointer(lake, "gold.index_monthly__entsoe_es", NOV.isoformat())
    (Path(lake) / p["uri"]).unlink()
    from atlas_pipelines.core.manifest import pointer_path
    pointer_path(lake, "gold.index_monthly__entsoe_es", NOV.isoformat()).unlink()
    t = go(lake, now=EARLY).tasks[0]
    assert t.retryable and t.error_class == "source_not_ready"
    assert "index_present" in go(lake).tasks[0].error


def test_changed_input_blocks(lake):
    p = read_pointer(lake, "gold.spread_index__entsoe_de_lu", "2026-11-18")
    (Path(lake) / p["uri"]).write_bytes(b"not the committed bytes")
    r = go(lake)
    assert r.status == "FAILED" and "input_hash_matches_pointer" in r.tasks[0].error


def test_public_report_is_refused_by_the_gate():
    empty = {"index": pl.DataFrame(schema={"spec_id": pl.String, "methodology_version": pl.String}),
             "trail": pl.DataFrame(schema={"month": pl.Date}), "spreads": pl.DataFrame(), "prices": pl.DataFrame()}
    with pytest.raises(publishing.PublishingError):
        report.build(NOV, list(M.zones), {z: empty for z in M.zones}, M, [], public=True)


def test_negative_share_is_time_weighted():
    df = pl.DataFrame({"local_date": [NOV] * 5, "price": [-1.0, 5.0, 5.0, 5.0, 5.0], "interval_minutes": [60, 15, 15, 15, 15]})
    s = report.price_stats(df)
    assert s["negative_share"] == pytest.approx(0.5) and s["negative_days"] == 1


def test_differences_say_whether_spread_order_matches():
    up = lambda v, c: ({"revenue_per_mw_eur": v, "capture_ratio": c}, {})  # noqa: E731
    same = report.differences({"A": up(200, 0.9), "B": up(100, 0.5)}, {"A": 80.0, "B": 40.0}, {"A": 0.0, "B": 0.1})
    assert any("Same order as the index" in s for s in same) and any("Most negative-price time: B" in s for s in same)
    diff = report.differences({"A": up(200, 0.9), "B": up(100, 0.5)}, {"A": 40.0, "B": 80.0}, {"A": 0.0, "B": 0.0})
    assert any("A different order" in s for s in diff) and not any("Most negative-price time" in s for s in diff)


def test_export_copies_the_current_report(lake, tmp_path):
    import subprocess
    import sys
    assert go(lake).status == "SUCCEEDED"
    out = tmp_path / "internal"
    r = subprocess.run([sys.executable, "-m", "atlas_pipelines", "--lake-root", lake, "internal-report", "--month", "2026-11",
                        "2026-10", "--out-dir", str(out)], capture_output=True, text=True)
    assert r.returncode == 1 and "2026-10: no current report" in r.stdout       # a month without a report is reported
    text, _ = _text(lake)
    assert (out / "2026-11-cross-market.md").read_text(encoding="utf-8") == text
