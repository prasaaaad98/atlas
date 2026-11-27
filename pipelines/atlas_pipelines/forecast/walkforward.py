"""Walk-forward backtest on top of the Phase C harness (PHASE_D_PLAN.md §5.1-5.3; D2; ADR-D05).

Why it exists: every model is judged on the same protocol, in time order, for each test day D:
  1. features as of gate closure on D-1 (built through the availability gate; day_data supplies them);
  2. the latest model version trained only on days before D (retrained every `retrain_every` days,
     owner Q1: weekly; training rows are feature rows of earlier days joined with their actual prices,
     which were known before D's as_of);
  3. forecast D (median and quantiles);
  4. optimise each battery spec on the median (Phase C simulator), 5. settle at D's actual prices;
  6. store forecasts, accuracy metrics and the sim rows. Perfect foresight runs once per day as the
     capture-ratio denominator.
A day without features or actual prices is skipped and listed; a model that can't forecast a day
(e.g. a missing lag) is skipped for that day and listed. Nothing is filled.
Who calls it: `python -m atlas_pipelines forecast backtest` (cli.py), `make demo-d2`, tests.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import date, timedelta

import numpy as np
import polars as pl

from atlas_pipelines.forecast import dm_test, metrics
from atlas_pipelines.forecast.base import PriceModel
from atlas_pipelines.forecast.folds import Fold
from atlas_pipelines.sim import run
from atlas_pipelines.sim.harness import forecast_frame

# day_data(D) -> (features for D, actual silver prices for D, input ids {day iso: hash}) or None
DayData = Callable[[date], "tuple[pl.DataFrame, pl.DataFrame, dict] | None"]


@dataclass
class BacktestResult:
    forecasts: pl.DataFrame
    eval_daily: pl.DataFrame
    sim_daily: pl.DataFrame
    skipped: list[str] = field(default_factory=list)


def training_rows(day_data: DayData, first: date, last: date) -> pl.DataFrame:
    frames = []
    d = first
    while d <= last:
        got = day_data(d)
        if got is not None:
            feats, actual, _ = got
            frames.append(feats.join(actual.select("interval_start_utc", "price"), on="interval_start_utc", how="inner"))
        d += timedelta(days=1)
    return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()


def iqr_hurdle(fc) -> float:
    """§5.6 quantile-aware rule (diagnostic, ADR-D05): the day's mean half inter-quartile range, used as
    the dispatch hurdle (EUR/MWh discharged): trade only spreads larger than the forecast's own uncertainty."""
    return float(np.mean((fc.q(0.75) - fc.q(0.25)) / 2))


def run_fold(models: list[PriceModel], fold: Fold, day_data: DayData, specs, market, zone: str, *,
             train_days: int = 365, retrain_every: int = 7, run_kind: str = "backtest",
             dispatch: tuple[str, ...] = ("median",)) -> BacktestResult:
    fc_rows, ev_rows, sims, skipped = [], [], [], []
    last_fit: date | None = None
    for day in fold.days():
        got = day_data(day)
        if got is None:
            skipped.append(f"{day}: no features or actual prices")
            continue
        feats, actual, ids = got
        if last_fit is None or (day - last_fit).days >= retrain_every:
            train = training_rows(day_data, day - timedelta(days=train_days), day - timedelta(days=1))
            if train.is_empty():
                skipped.append(f"{day}: no training data before it")
                continue
            for m in models:
                m.fit(train)
            last_fit = day
        actual = actual.sort("interval_start_utc")
        a = actual["price"].to_numpy()
        expected = len(market.intervals("DAM", day))
        input_ids = sorted(set(ids.values()))
        _, perf, pchecks = run.run_day(actual, actual, specs, "perfect", day, expected, input_ids)
        if not all(c.passed for c in pchecks if c.severity == "blocking"):
            skipped.append(f"{day}: perfect-foresight run blocked {[c.check_name for c in pchecks if not c.passed]}")
            continue
        sims.append(perf)
        for m in models:
            try:
                fc = m.predict(feats.sort("interval_start_utc"))
            except ValueError as e:
                skipped.append(f"{day} {m.model_id}: {e}")
                continue
            day_m = metrics.day_metrics(a, fc)
            for rule in dispatch:
                mid = m.model_id if rule == "median" else f"{m.model_id}+{rule}"
                rule_specs = specs if rule == "median" else [replace(sp, min_spread_per_mwh=sp.min_spread_per_mwh + iqr_hurdle(fc))
                                                             for sp in specs]
                _, y, checks = run.run_day(forecast_frame(actual, [float(x) for x in fc.median]), actual, rule_specs,
                                           f"model:{mid}", day, expected, input_ids)
                if not all(c.passed for c in checks if c.severity == "blocking"):
                    skipped.append(f"{day} {mid}: sim blocked")
                    continue
                sims.append(y)
                ev_rows.append({"zone": zone, "local_date": day, "model_id": mid, "run_kind": run_kind,
                                "fold": fold.name, **day_m})
            for i, t in enumerate(fc.interval_start_utc):
                fc_rows.append({"zone": zone, "delivery_date": day, "interval_start_utc": t, "model_id": m.model_id,
                                "run_kind": run_kind, "fold": fold.name, "actual": float(a[i]),
                                **{f"q{int(round(q * 100)):02d}": float(fc.values[i, j]) for j, q in enumerate(fc.quantiles)}})
    return BacktestResult(pl.DataFrame(fc_rows), pl.DataFrame(ev_rows),
                          pl.concat(sims, how="diagonal_relaxed") if sims else pl.DataFrame(), skipped)


def scorecard(res: BacktestResult, power_mw: dict[str, float], reference: str, headline_spec: str = "rep-2h-v1") -> pl.DataFrame:
    """Per zone, fold and model: money (capture ratio and uplift over the best naive per spec, worst day
    and month), mean accuracy and range metrics, and DM tests against `reference` (MAE and money)."""
    if res.eval_daily.is_empty():
        return pl.DataFrame()
    ev, sim = res.eval_daily, res.sim_daily
    perfect = sim.filter(pl.col("foresight") == "perfect").select("local_date", "spec_id", pl.col("revenue").alias("perfect"))
    models = sim.filter(pl.col("foresight").str.starts_with("model:")).with_columns(
        pl.col("foresight").str.replace("model:", "").alias("model_id")).join(perfect, on=["local_date", "spec_id"])
    naive_ids = [m for m in models["model_id"].unique().to_list() if m.startswith("naive_")]
    rows = []
    for (zone, fold, model_id), g in sorted(ev.group_by("zone", "fold", "model_id"), key=lambda x: x[0]):
        out = {"zone": zone, "fold": fold, "model_id": model_id, "days": g.height}
        for col in ("mae", "rmse", "smape", "mae_top10", "mae_bottom10", "crps", "coverage50", "coverage90",
                    "crossing_rate", "rank_corr"):
            out[col] = float(g[col].mean())
        mine = models.filter(pl.col("model_id") == model_id)
        for spec_id, sg in mine.group_by("spec_id"):
            spec_id = spec_id[0]
            days = sg.height
            cap = sg["revenue"].sum() / sg["perfect"].sum() if sg["perfect"].sum() else float("nan")
            # Uplift over the BEST naive, each comparison on the days both forecasts have (same-day
            # comparison; a skipped day never counts for one side only): the smallest uplift wins.
            ups = []
            for n in naive_ids:
                nv = models.filter((pl.col("model_id") == n) & (pl.col("spec_id") == spec_id)).select(
                    "local_date", pl.col("revenue").alias("nrev"))
                j = sg.select("local_date", "revenue").join(nv, on="local_date")
                if j.height:
                    ups.append((j["revenue"].sum() - j["nrev"].sum()) / power_mw[spec_id] / j.height * 365)
            uplift = min(ups) if ups else float("nan")
            tag = spec_id.replace("rep-", "").replace("-v1", "")
            out[f"capture_{tag}"] = float(cap)
            out[f"uplift_eur_mw_yr_{tag}"] = float(uplift)
            if spec_id == headline_spec:
                out["worst_day_eur_mw"] = float(sg["revenue"].min() / power_mw[spec_id])
                monthly = sg.group_by(pl.col("local_date").dt.truncate("1mo")).agg(pl.col("revenue").sum())
                out["worst_month_eur_mw"] = float(monthly["revenue"].min() / power_mw[spec_id])
        ref = ev.filter((pl.col("model_id") == reference) & (pl.col("fold") == fold))
        if model_id != reference and ref.height:
            both = g.join(ref.select("local_date", pl.col("mae").alias("ref_mae")), on="local_date")
            out["dm_mae_p_better"] = dm_test.dm_test(both["mae"], both["ref_mae"])["p_a_better"]
            mm = mine.filter(pl.col("spec_id") == headline_spec).select("local_date", pl.col("revenue").alias("r"))
            rr = models.filter((pl.col("model_id") == reference) & (pl.col("spec_id") == headline_spec)).select(
                "local_date", pl.col("revenue").alias("rr"))
            j = mm.join(rr, on="local_date")
            out["dm_money_p_better"] = dm_test.dm_test(-j["r"].to_numpy(), -j["rr"].to_numpy())["p_a_better"]
        rows.append(out)
    return pl.DataFrame(rows)


__all__ = ["BacktestResult", "DayData", "run_fold", "scorecard", "training_rows"]
