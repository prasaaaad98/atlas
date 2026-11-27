"""C2 top-bottom spread indices on REAL ENTSO-E day-ahead documents (local-only; skip in CI).

Every real day: TBn equals the mean of the n highest minus the n lowest local-clock-hour means,
recomputed here independently from silver (polars group-by on the local hour and UTC offset);
DST days have 23/25 hours; TB1 = max − min hourly mean; TB1 ≥ TB2 ≥ TB4 ≥ 0. The pipeline reads
only hash-matching silver, rebuilds byte-identically, and blocks on a changed or missing input.
Failure cases change one thing in a real day. No network.
"""

import re
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pytest

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer, set_pointer
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.defs.sim_spreads import make_spread_task
from atlas_pipelines.sim import spreads
from atlas_pipelines.sources.entsoe import day_ahead as da
from conftest import FIXTURES, REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
FX = FIXTURES / "entsoe"
NAME = re.compile(r"^(DE_LU|ES|SE3)_(\d{4}-\d{2}-\d{2})_[a-z_]+$")
OTHER = ("_load_actual", "_load_forecast_da", "_generation_actual", "_wind_solar_forecast_da", "_reserves_daily",
         "_imbalance_prices", "_A01")
CASES = sorted(p for p in FX.glob("*.xml") if NAME.match(p.stem) and not p.stem.endswith(OTHER)) if FX.exists() else []
pytestmark = pytest.mark.skipif(not CASES, reason="ENTSO-E price fixtures are local-only")
HASH = "sha256:" + "b" * 64


def silver_of(path):
    zone, day_s = NAME.match(path.stem).groups()
    day = date.fromisoformat(day_s)
    s, _ = da.select_series(da.parse_document(path.read_bytes()), da.series_rule(M, zone))
    return da.build_silver(s, M, zone, day, "fixture"), zone, day


def independent_hour_means(silver):
    local = silver.with_columns(pl.col("interval_start_utc").dt.convert_time_zone("Europe/Brussels").alias("loc"))
    local = local.with_columns(pl.col("loc").dt.hour().alias("h"),
                               (pl.col("loc").dt.base_utc_offset() + pl.col("loc").dt.dst_offset()).alias("off"))
    return sorted(local.group_by("h", "off").agg(pl.col("price").mean())["price"].to_list())


@pytest.mark.parametrize("path", CASES, ids=[p.stem for p in CASES])
def test_real_day_tb_spreads(path):
    silver, zone, day = silver_of(path)
    df, checks = spreads.compute(silver, day, len(M.intervals("DAM", day)), M.tz, "fixture", HASH)
    assert all(c.passed for c in checks), [c for c in checks if not c.passed]
    means = independent_hour_means(silver)
    assert set(df["hours_in_day"]) == {len(means)} and len(means) == round(sum(silver["interval_minutes"]) / 60)
    for r in df.iter_rows(named=True):
        n = r["hours_used"]
        assert r["spread_per_mwh"] == pytest.approx(sum(means[-n:]) / n - sum(means[:n]) / n, abs=1e-9), r["product"]
    tb = dict(zip(df["product"], df["spread_per_mwh"]))
    assert tb["tb1"] == pytest.approx(means[-1] - means[0], abs=1e-9) and tb["tb1"] >= tb["tb2"] >= tb["tb4"] >= 0


def by(zone, day):
    return next(p for p in CASES if p.stem.startswith(f"{zone}_{day}_"))


def test_dst_days_count_their_own_hours():
    for zone, day, hours in (("DE_LU", "2026-03-29", 23), ("DE_LU", "2025-10-26", 25), ("SE3", "2025-03-30", 23)):
        silver, _, d = silver_of(by(zone, day))
        df, _ = spreads.compute(silver, d, len(M.intervals("DAM", d)), M.tz, "fixture", HASH)
        assert set(df["hours_in_day"]) == {hours}, (zone, day)


def test_incomplete_day_gives_no_rows():
    silver, _, day = silver_of(by("ES", "2026-11-18"))
    df, checks = spreads.compute(silver.head(silver.height - 1), day, len(M.intervals("DAM", day)), M.tz, "x", HASH)
    assert df.is_empty() and not next(c for c in checks if c.check_name == "input_complete").passed


# --- the pipeline, local runner ------------------------------------------------------------------

def put_silver(lake, path):
    """Write one real day's silver into a test lake and point at it (as the price pipeline would)."""
    silver, zone, day = silver_of(path)
    uri = f"silver/power_prices__entsoe_{zone.lower()}/date={day}/attempt=t/part-0.parquet"
    f = Path(lake) / uri
    f.parent.mkdir(parents=True, exist_ok=True)
    silver.write_parquet(f)
    set_pointer(lake, {"asset_key": f"silver.power_prices__entsoe_{zone.lower()}", "partition_key": str(day), "uri": uri,
                       "content_hash": sha256_file(f), "row_count": silver.height, "schema_version": "power_prices-1",
                       "code_version": "test"})
    return f, zone, day


def run(lake, zone, day, now=datetime(2026, 12, 1, tzinfo=timezone.utc)):
    task = make_spread_task(M, zone, now=lambda: now)
    return run_pipeline(Pipeline("spread_index_entsoe_daily", "Europe/Brussels", (task,)), str(day), lake)


def test_pipeline_builds_gold_from_current_silver_byte_identically(lake):
    _, zone, day = put_silver(lake, by("DE_LU", "2025-10-26"))
    r = run(lake, zone, day)
    assert r.status == "SUCCEEDED", [(t.task, t.error) for t in r.tasks]
    first = read_pointer(lake, "gold.spread_index__entsoe_de_lu", str(day))
    gold = pl.read_parquet(Path(lake) / first["uri"])
    assert gold.height == 3 and set(gold["hours_in_day"]) == {25} and set(gold["methodology_version"]) == {spreads.METHODOLOGY_VERSION} == {"vbi-1"}
    assert run(lake, zone, day).status == "SUCCEEDED"
    assert read_pointer(lake, "gold.spread_index__entsoe_de_lu", str(day))["content_hash"] == first["content_hash"]


def test_changed_silver_file_blocks(lake):
    f, zone, day = put_silver(lake, by("ES", "2026-11-18"))
    pl.read_parquet(f).with_columns(pl.col("price") + 1).write_parquet(f)  # bytes no longer match the pointer
    r = run(lake, zone, day)
    assert r.status == "FAILED" and "input_hash_matches_pointer" in r.tasks[0].error
    assert read_pointer(lake, "gold.spread_index__entsoe_es", str(day)) is None


def test_missing_silver_waits_while_recent_then_blocks(lake):
    t = run(lake, "SE3", date(2026, 11, 18), now=datetime(2026, 11, 19, 6, tzinfo=timezone.utc)).tasks[0]
    assert t.retryable and t.error_class == "source_not_ready"
    r = run(lake, "SE3", date(2026, 11, 18))
    assert r.status == "FAILED" and "inputs_current" in r.tasks[0].error
