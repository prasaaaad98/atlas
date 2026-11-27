"""D8: live shadow forecasting and scoring (ADR-D06) on a test lake of hand-made days (test inputs,
not market data: a fixed daily shape with a weekday offset and small noise, on the registry's real
intervals for DE_LU, written as silver with pointers exactly as the price pipeline would).

Proves:
  - a run before gate closure writes one row per interval x model, stamped run_at < as_of, with the
    weekly training cutoff in model_version, and training data ending at that cutoff;
  - a run at or after gate closure fails (blocking) and writes nothing: a late day stays a miss, and
    the same guard makes a backfill of past days impossible;
  - a second run for the same day is refused: shadow forecasts are never overwritten;
  - scoring settles each model through the Phase C harness (capture <= 1), and a day without a
    forecast is recorded as status "miss" for every model, not filled;
  - a changed forecast file blocks scoring.
"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer, set_pointer
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.defs.shadow_entsoe import make_score_task, make_shadow_task
from atlas_pipelines.forecast.base import naive_models
from atlas_pipelines.forecast.models.lgbm_q import LGBMQuantile
from atlas_pipelines.forecast.shadow import training_cutoff
from conftest import REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
UTC = timezone.utc
DAY = date(2024, 5, 15)                      # a Wednesday, CEST: gate closure 2024-05-14 10:00 UTC
SHAPE = np.array([40, 35, 30, 30, 35, 50, 80, 110, 100, 80, 60, 50, 45, 50, 60, 80, 120, 160, 150, 120, 90, 70, 55, 45], float)


def put(lake, asset, key, df):
    layer, name = asset.split(".", 1)
    uri = f"{layer}/{name}/k={key}/attempt=t/part-0.parquet"
    f = Path(lake) / uri
    f.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(f)
    set_pointer(lake, {"asset_key": asset, "partition_key": key, "uri": uri, "content_hash": sha256_file(f),
                       "row_count": df.height, "schema_version": "t", "code_version": "test"})


def prices_of(d: date, rng) -> pl.DataFrame:
    iv = M.intervals("DAM", d)
    hours = [i.start_utc.astimezone(M.tz).hour for i in iv]
    p = SHAPE[hours] + (20.0 if d.weekday() < 5 else 0.0) + rng.normal(0, 3.0, len(iv))
    return pl.DataFrame({"market": "ENTSOE_DAM", "zone": "DE_LU", "currency": "EUR", "local_date": d,
                         "interval_start_utc": [i.start_utc for i in iv], "interval_minutes": 60,
                         "price": np.round(p, 2)}).with_columns(pl.col("interval_minutes").cast(pl.Int16))


@pytest.fixture
def lake(tmp_path):
    from forecast_helpers import calendar_frame
    lake = str(tmp_path / "lake")
    rng = np.random.default_rng(3)
    for k in range(150, -1, -1):           # D-150 .. D (D's prices published later; written here for scoring)
        d = DAY - timedelta(days=k)
        put(lake, "silver.power_prices__entsoe_de_lu", d.isoformat(), prices_of(d, rng))
    put(lake, "silver.calendar__entsoe", "2024-01-01", calendar_frame(2024))
    return lake


def models():
    return [*naive_models(), LGBMQuantile(seed=0, rounds=30)]


def shadow(lake, now):
    t = make_shadow_task(M, "DE_LU", now=lambda: now, models=models, train_days=120)
    return run_pipeline(Pipeline("shadow_entsoe_daily", "Europe/Brussels", (t,)), DAY.isoformat(), lake)


def score(lake):
    t = make_score_task(M, "DE_LU", now=lambda: datetime(2024, 5, 17, tzinfo=UTC), model_ids=[m.model_id for m in models()])
    return run_pipeline(Pipeline("shadow_score_entsoe_daily", "Europe/Brussels", (t,)), DAY.isoformat(), lake)


def forecasts(lake):
    p = read_pointer(lake, "gold.forecasts__entsoe_de_lu", DAY.isoformat())
    return pl.read_parquet(Path(lake) / p["uri"]) if p else None


def test_weekly_training_cutoff_is_the_monday_before():
    assert training_cutoff(DAY) == date(2024, 5, 13)          # the Monday before
    assert training_cutoff(date(2024, 5, 14)) == date(2024, 5, 13)


def test_shadow_run_writes_then_scores(lake):
    r = shadow(lake, datetime(2024, 5, 14, 9, 0, tzinfo=UTC))   # 11:00 CEST on D-1
    assert r.status == "SUCCEEDED", r.tasks[0].error
    f = forecasts(lake)
    assert set(f["model_id"]) == {"naive_persistence", "naive_weekday_lag7", "lgbm_q_s0"}
    assert f.height == 24 * 3 and (f["run_at"] < f["as_of"]).all() and set(f["run_kind"]) == {"shadow"}
    assert set(f["model_version"]) == {f"{m}@2024-05-13" for m in ("naive_persistence", "naive_weekday_lag7", "lgbm_q_s0")}
    assert (f.select(["q05", "q25", "q50", "q75", "q95"]).to_numpy()[:, :-1] <= f.select(["q25", "q50", "q75", "q95"]).to_numpy()).all()
    s = score(lake)
    assert s.status == "SUCCEEDED", s.tasks[0].error
    sc = pl.read_parquet(Path(lake) / read_pointer(lake, "gold.shadow_scores__entsoe_de_lu", DAY.isoformat())["uri"])
    assert set(sc["status"]) == {"scored"} and (sc["capture"] <= 1 + 1e-9).all()
    assert sc.height == 3 * 3                                   # 3 models x 3 battery specs


@pytest.mark.parametrize("now", [datetime(2024, 5, 14, 10, 0, tzinfo=UTC),    # exactly gate closure (12:00 CEST)
                                 datetime(2024, 5, 20, 9, 0, tzinfo=UTC)])    # a backfill days later
def test_at_or_after_gate_closure_nothing_is_written(lake, now):
    r = shadow(lake, now)
    assert r.status == "FAILED" and "before_gate_closure" in r.tasks[0].error
    assert forecasts(lake) is None


def test_a_forecast_is_never_overwritten(lake):
    assert shadow(lake, datetime(2024, 5, 14, 8, 0, tzinfo=UTC)).status == "SUCCEEDED"
    first = read_pointer(lake, "gold.forecasts__entsoe_de_lu", DAY.isoformat())
    again = shadow(lake, datetime(2024, 5, 14, 9, 0, tzinfo=UTC))
    assert again.status == "FAILED" and "not_already_forecast" in again.tasks[0].error
    assert read_pointer(lake, "gold.forecasts__entsoe_de_lu", DAY.isoformat()) == first


def test_a_day_without_forecast_is_a_recorded_miss(lake):
    s = score(lake)
    assert s.status == "SUCCEEDED", s.tasks[0].error
    sc = pl.read_parquet(Path(lake) / read_pointer(lake, "gold.shadow_scores__entsoe_de_lu", DAY.isoformat())["uri"])
    assert set(sc["status"]) == {"miss"} and sc["revenue"].null_count() == sc.height and sc.height == 3
    misses = {c["check_name"]: c for c in s.tasks[0].checks}["shadow_misses"]
    assert not misses["passed"] and len(misses["metrics"]["missed_models"]) == 3


def test_changed_forecast_file_blocks_scoring(lake):
    shadow(lake, datetime(2024, 5, 14, 9, 0, tzinfo=UTC))
    p = read_pointer(lake, "gold.forecasts__entsoe_de_lu", DAY.isoformat())
    (Path(lake) / p["uri"]).write_bytes(b"changed after the fact")
    s = score(lake)
    assert s.status == "FAILED" and "input_hash_matches_pointer" in s.tasks[0].error
