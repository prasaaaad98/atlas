"""D1 pipeline `features_entsoe_daily` on a test lake (real fixture data, local-only; skip in CI).

The fixtures hold no consecutive days and real data is never relabelled with another date, so the
lake has D's own price partition, D's load forecast and the calendar year, but no lag days. Proves:
  - the task succeeds with lag prices null and listed missing (warn), the load forecast present;
  - D's own price partition is never read even though it exists (provenance has no read of D);
  - a changed input file blocks the build and nothing is written;
  - a re-run writes the same bytes (hash test).
"""

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer, set_pointer
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.defs.features_entsoe import make_features_task
from forecast_helpers import LOAD_FORECASTS, M, PRICE_DAYS, calendar_frame, load_forecast_silver, price_silver

pytestmark = pytest.mark.skipif(not (PRICE_DAYS and LOAD_FORECASTS), reason="ENTSO-E fixtures are local-only")
DAY = date(2026, 11, 18)


def put(lake, asset, key, df):
    layer, name = asset.split(".", 1)
    uri = f"{layer}/{name}/k={key}/attempt=t/part-0.parquet"
    f = Path(lake) / uri
    f.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(f)
    set_pointer(lake, {"asset_key": asset, "partition_key": key, "uri": uri, "content_hash": sha256_file(f),
                       "row_count": df.height, "schema_version": "t", "code_version": "test"})
    return f


@pytest.fixture
def lake(tmp_path):
    lake = str(tmp_path / "lake")
    put(lake, "silver.power_prices__entsoe_de_lu", DAY.isoformat(), price_silver("DE_LU", DAY.isoformat()))
    put(lake, "silver.demand__entsoe_de_lu", DAY.isoformat(),
        load_forecast_silver("DE_LU", DAY.isoformat(), datetime(2026, 11, 26, 15, 4, tzinfo=timezone.utc)))
    put(lake, "silver.calendar__entsoe", "2026-01-01", calendar_frame(2026))
    return lake


def go(lake):
    return run_pipeline(Pipeline("features_entsoe_daily", "Europe/Brussels", (make_features_task(M, "DE_LU"),)),
                        DAY.isoformat(), lake)


def test_builds_with_missing_lags_and_never_reads_the_delivery_day(lake):
    r = go(lake)
    assert r.status == "SUCCEEDED", r.tasks[0].error
    checks = {c["check_name"]: c for c in r.tasks[0].checks}
    assert {"price_d1", "price_d7"} <= set(checks["inputs_present"]["metrics"]["missing"])
    reads = checks["point_in_time"]["metrics"]["reads"]
    assert {(x["input"], x["source_day"]) for x in reads} == {("calendar", "2026-11-18"), ("load_forecast_da", "2026-11-18")}
    import polars as pl
    f = pl.read_parquet(Path(lake) / read_pointer(lake, "gold.features__entsoe_de_lu", DAY.isoformat())["uri"])
    assert f.height == 96 and f["price_d1"].null_count() == 96 and f["load_fc_mw"].null_count() == 0


def test_changed_input_blocks(lake):
    p = read_pointer(lake, "silver.demand__entsoe_de_lu", DAY.isoformat())
    (Path(lake) / p["uri"]).write_bytes(b"changed")
    r = go(lake)
    assert r.status == "FAILED" and "input_hash_matches_pointer" in r.tasks[0].error
    assert read_pointer(lake, "gold.features__entsoe_de_lu", DAY.isoformat()) is None


def test_rerun_is_byte_identical(lake):
    go(lake)
    a = read_pointer(lake, "gold.features__entsoe_de_lu", DAY.isoformat())
    go(lake)
    b = read_pointer(lake, "gold.features__entsoe_de_lu", DAY.isoformat())
    assert a["uri"] != b["uri"] and a["content_hash"] == b["content_hash"]
