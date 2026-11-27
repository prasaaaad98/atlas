"""Live shadow forecasting and scoring (PHASE_D_PLAN.md §6; D8; ADR-D06).

Why it exists: a track record only counts if no forecast in it could have been made after the fact.
  forecast_day  runs before gate closure on D-1: features in LIVE mode (every forecast input must have
                been first seen before as_of; prices by their rule), models trained on data up to the
                weekly training cutoff, one row per interval x model, stamped with run_at and as_of.
                Refuses (blocking) when run at or after as_of: a late run is a miss, and the same guard
                makes a backfill of past days impossible, so the shadow record is never backfilled.
  score_day     after D's prices exist: each model's median goes through the Phase C harness (decide on
                the forecast, settle at actual prices), with accuracy metrics. A day without a forecast
                is recorded as status "miss" for each model, never filled.
Who calls it: defs/shadow_entsoe.py (Atlas tasks), tests.
Model version (owner Q1, weekly retraining): models are retrained deterministically on data up to the
most recent weekly cutoff (Mondays, so every day of a week uses the same model) - same inputs, same
model, same forecast - and model_version = "<model_id>@<cutoff>".
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl

from atlas_pipelines.core.schemas import FORECASTS, SHADOW_SCORES
from atlas_pipelines.forecast import metrics
from atlas_pipelines.forecast.availability import as_of_for
from atlas_pipelines.forecast.base import QUANTILES, QuantileForecast
from atlas_pipelines.forecast.walkforward import training_rows
from atlas_pipelines.sim import run
from atlas_pipelines.sim.harness import forecast_frame

ANCHOR = date(2024, 1, 1)      # a Monday: weekly cutoffs are Mondays


class TooLate(RuntimeError):
    """The shadow run is at or after gate closure for its delivery day."""


def training_cutoff(day: date, every_days: int = 7) -> date:
    """The last day of training data for delivery day D: the most recent weekly anchor on or before D-1."""
    last = day - timedelta(days=1)
    return last - timedelta(days=(last - ANCHOR).days % every_days)


def forecast_day(market, zone: str, day: date, reader, models, now: datetime, *, train_days: int = 1092) -> tuple[pl.DataFrame, dict]:
    """Forecast rows for D (all models) and provenance. Raises TooLate at or after as_of."""
    as_of = as_of_for(market, day)
    if now >= as_of:
        raise TooLate(f"run at {now.isoformat()} is not before gate closure {as_of.isoformat()} for {day}")
    ff = reader.features(day, mode="live")
    cutoff = training_cutoff(day)
    train = training_rows(reader.day_data, cutoff - timedelta(days=train_days - 1), cutoff)
    rows, fitted = [], {}
    feats = ff.frame.sort("interval_start_utc")
    for m in models:
        try:
            m.fit(train)
            fc: QuantileForecast = m.predict(feats)
        except ValueError as e:
            fitted[m.model_id] = f"not forecast: {e}"
            continue
        fitted[m.model_id] = "ok"
        for i, t in enumerate(fc.interval_start_utc):
            rows.append({"market": market.product("DAM").canonical_market, "zone": zone, "delivery_date": day,
                         "interval_start_utc": t, "interval_minutes": int(feats["interval_minutes"][i]),
                         "model_id": m.model_id, "model_version": f"{m.model_id}@{cutoff}", "run_kind": "shadow",
                         "as_of": as_of.astimezone(timezone.utc), "run_at": now.astimezone(timezone.utc),
                         "train_cutoff": cutoff,
                         **{f"q{int(round(q * 100)):02d}": round(float(fc.values[i, j]), 6) for j, q in enumerate(QUANTILES)},
                         "crossing_rate_raw": float(fc.crossing_rate_raw), "feature_missing": ",".join(ff.missing),
                         "feature_snapshot_ids": str(feats["snapshot_ids"][0])})
    df = pl.DataFrame(rows, schema={c: t for c, (t, _) in FORECASTS.items()})
    return df, {"as_of": as_of.isoformat(), "train_cutoff": cutoff.isoformat(), "train_rows": train.height,
                "models": fitted, "missing_inputs": ff.missing, "reads": ff.provenance()}


def score_day(market, zone: str, day: date, forecasts: pl.DataFrame | None, forecast_hash: str | None,
              actual: pl.DataFrame, specs, model_ids: list[str], input_ids: list[str]) -> tuple[pl.DataFrame, list]:
    """Score rows: per model x spec (scored) or one 'miss' row per expected model."""
    rows, problems = [], []
    actual = actual.sort("interval_start_utc")
    a = actual["price"].to_numpy()
    expected = len(market.intervals("DAM", day))
    _, perf, pchecks = run.run_day(actual, actual, specs, "perfect", day, expected, input_ids)
    if not all(c.passed for c in pchecks if c.severity == "blocking"):
        return pl.DataFrame(schema={c: t for c, (t, _) in SHADOW_SCORES.items()}), ["perfect-foresight run blocked"]
    perfect = dict(zip(perf["spec_id"], perf["revenue"]))
    present = set(forecasts["model_id"].unique().to_list()) if forecasts is not None and forecasts.height else set()
    for mid in model_ids:
        if mid not in present:
            rows.append({"zone": zone, "delivery_date": day, "model_id": mid, "status": "miss"})
            continue
        f = forecasts.filter(pl.col("model_id") == mid).sort("interval_start_utc")
        late = f.filter(pl.col("run_at") >= pl.col("as_of")).height
        if late or f["interval_start_utc"].to_list() != actual["interval_start_utc"].to_list():
            problems.append(f"{mid}: forecast made after as_of or intervals differ")
            continue
        vals = np.column_stack([f[f"q{int(round(q * 100)):02d}"].to_numpy() for q in QUANTILES])
        fc = QuantileForecast(f["interval_start_utc"].to_list(), vals, QUANTILES, float(f["crossing_rate_raw"][0]))
        mtr = metrics.day_metrics(a, fc)
        _, y, checks = run.run_day(forecast_frame(actual, [float(x) for x in fc.median]), actual, specs, f"model:{mid}",
                                   day, expected, input_ids)
        if not all(c.passed for c in checks if c.severity == "blocking"):
            problems.append(f"{mid}: simulation blocked")
            continue
        for r in y.iter_rows(named=True):
            p = perfect[r["spec_id"]]
            rows.append({"zone": zone, "delivery_date": day, "model_id": mid, "model_version": f["model_version"][0],
                         "status": "scored", **{k: mtr[k] for k in ("mae", "rmse", "crps", "coverage50", "coverage90", "rank_corr")},
                         "spec_id": r["spec_id"], "revenue": r["revenue"], "perfect_revenue": p,
                         "capture": r["revenue"] / p if p else None, "forecast_hash": forecast_hash})
    return pl.DataFrame(rows, schema={c: t for c, (t, _) in SHADOW_SCORES.items()}), problems
