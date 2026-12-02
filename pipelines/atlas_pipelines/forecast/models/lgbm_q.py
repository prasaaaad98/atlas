"""LightGBM quantile regression, the Phase D main model (D4; ADR-D04).

Why it exists: ranges are a first-class output (PHASE_D_PLAN.md §1), and gradient-boosted trees learn
non-linear effects (spikes, negative prices, weekday x hour patterns) that LEAR's linear model can't.
One booster per quantile level (objective "quantile", alpha = level) over all intervals of the day,
with the interval's position as features, on the shared point-in-time feature frames.
Who calls it: forecast/walkforward.py via the backtest CLI, tests, `make demo-d4`.

Features (fs-1 columns as delivered, nothing filled): interval of day, local hour and minute, interval
length, weekday, month, weekend / public holiday / special day flags, DST transition (none/short/long ->
0/1/2), own-zone prices at the same clock time on D-1, D-2, D-3, D-7, D-1 mean/min/max, D-7 mean, the
day-ahead load forecast. Missing values stay NaN: LightGBM routes them as missing (a learned default
branch), which is not imputation.
Determinism (gold rule): deterministic=True, num_threads=1, force_col_wise, fixed seed per model;
bagging/feature subsampling make the seed matter, so backtests run several seeds and report the spread
(model ids lgbm_q_s<seed>). The same inputs and seed give byte-identical forecasts (tested).
Quantiles are sorted per interval after prediction; the raw crossing rate is kept (ADR-D04).
Hyperparameters: fixed v1 defaults below, documented; tuning only on validation windows before a fold
(PHASE_D_PLAN.md §5.2) comes with D6, never on test folds.
"""

from __future__ import annotations

import lightgbm as lgb
import numpy as np
import polars as pl

from atlas_pipelines.forecast.base import QUANTILES, PriceModel, QuantileForecast, sorted_quantiles

FEATURES = ("interval_of_day", "local_hour", "local_minute", "interval_minutes", "weekday", "month", "is_weekend",
            "is_public_holiday", "is_special_day", "dst_code", "price_d1", "price_d2", "price_d3", "price_d7",
            "d1_mean", "d1_min", "d1_max", "d7_mean", "load_fc_mw")
PARAMS = {"objective": "quantile", "learning_rate": 0.05, "num_leaves": 31, "min_data_in_leaf": 50,
          "feature_fraction": 0.8, "bagging_fraction": 0.8, "bagging_freq": 1, "lambda_l2": 1.0,
          "deterministic": True, "num_threads": 1, "force_col_wise": True, "verbosity": -1}
ROUNDS = 300
DST = {"none": 0, "short": 1, "long": 2}


def matrix(frame: pl.DataFrame, feature_names=FEATURES) -> np.ndarray:
    f = frame.with_columns(pl.col("dst_transition").replace_strict(DST, default=None, return_dtype=pl.Float64).alias("dst_code"))
    cols = []
    for c in feature_names:
        if c not in f.columns:
            cols.append(np.full(f.height, np.nan))
        else:
            cols.append(f[c].cast(pl.Float64).fill_null(np.nan).to_numpy())
    return np.column_stack(cols)


class LGBMQuantile(PriceModel):
    def __init__(self, seed: int = 0, quantiles=QUANTILES, rounds: int = ROUNDS, feature_names=FEATURES):
        self.seed, self.quantiles, self.rounds = seed, tuple(quantiles), rounds
        self.model_id = f"lgbm_q_s{seed}"
        self.feature_names = tuple(feature_names)
        self.boosters: dict[float, lgb.Booster] = {}

    def fit(self, train: pl.DataFrame) -> "LGBMQuantile":
        ok = train.filter(pl.col("price").is_not_null() & pl.col("price").is_finite())
        if ok.height < 500:
            raise ValueError(f"{self.model_id}: too few training rows ({ok.height})")
        X, y = matrix(ok, self.feature_names), ok["price"].to_numpy()
        self.boosters = {}
        for q in self.quantiles:
            params = {**PARAMS, "alpha": q, "seed": self.seed, "bagging_seed": self.seed, "feature_fraction_seed": self.seed,
                      "data_random_seed": self.seed}
            self.boosters[q] = lgb.train(params, lgb.Dataset(X, y, feature_name=list(self.feature_names), free_raw_data=False),
                                         num_boost_round=self.rounds)
        return self

    def predict(self, features: pl.DataFrame, quantiles=QUANTILES) -> QuantileForecast:
        if not self.boosters:
            raise ValueError(f"{self.model_id}: not fitted")
        f = features.sort("interval_start_utc")
        X = matrix(f, self.feature_names)
        raw = np.column_stack([self.boosters[q].predict(X) for q in self.quantiles])
        vals, crossing = sorted_quantiles(raw)
        return QuantileForecast(f["interval_start_utc"].to_list(), np.round(vals, 6), self.quantiles, crossing)
