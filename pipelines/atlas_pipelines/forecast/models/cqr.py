"""Conformalized quantile regression (CQR) around any Phase D model (D5; PHASE_D_PLAN.md §4, §11 D5).

Why it exists: a model's raw quantiles can be too narrow or too wide (LightGBM's 50% band covered
37% of hours in the Q1 2024 backtest). CQR (Romano, Patterson & Candes 2019) recalibrates each
central band on data the model has NOT seen, with a finite-sample coverage guarantee under
exchangeability:
  1. fit the base model on the training days except the last `calibration_days` (proper training set);
  2. forecast those held-out days; for each central band (q, 1-q) the conformity score of an interval is
     E = max(q_lo - y, y - q_hi)  (positive when y falls outside the band);
  3. widen (or narrow, if E is mostly negative) the band by the ceil((n+1)(1-alpha))-th smallest E,
     alpha = 2q (e.g. the 90% band uses the 0.95-adjusted empirical quantile of E).
The median is never changed, so a dispatch decided on the median earns the same money as the base
model fitted on the same proper set: CQR is kept only if it improves coverage without hurting money.
Strict split conformal: the base model is NOT refitted on the calibration days (refitting would void
the guarantee); the cost is losing the most recent `calibration_days` from training.
Who calls it: the backtest CLI (`<model>_cqr`), tests.
"""

from __future__ import annotations

import math

import numpy as np
import polars as pl

from atlas_pipelines.forecast.base import QUANTILES, PriceModel, QuantileForecast, sorted_quantiles

PAIRS = ((0.05, 0.95), (0.1, 0.9), (0.25, 0.75))


def conformal_adjustment(scores: np.ndarray, alpha: float) -> float:
    """The ceil((n+1)(1-alpha))-th smallest score (inf when n is too small for that level)."""
    s = np.sort(np.asarray(scores, dtype=float))
    n = len(s)
    k = math.ceil((n + 1) * (1 - alpha))
    return float("inf") if k > n or n == 0 else float(s[k - 1])


class CQR(PriceModel):
    def __init__(self, base: PriceModel, calibration_days: int = 56):
        self.base, self.calibration_days = base, calibration_days
        self.model_id = f"{base.model_id}_cqr"
        self.adjust: dict[tuple[float, float], float] = {}

    def fit(self, train: pl.DataFrame) -> "CQR":
        days = sorted(train["delivery_date"].unique().to_list())
        if len(days) <= self.calibration_days:
            raise ValueError(f"{self.model_id}: need more than {self.calibration_days} training days")
        cut = days[-self.calibration_days]
        proper, calib = train.filter(pl.col("delivery_date") < cut), train.filter(pl.col("delivery_date") >= cut)
        self.base.fit(proper)
        scores = {p: [] for p in PAIRS}
        for _, day in calib.group_by("delivery_date", maintain_order=True):
            try:
                fc = self.base.predict(day.drop("price"))
            except ValueError:
                continue
            y = day.sort("interval_start_utc")["price"].to_numpy()
            for lo, hi in PAIRS:
                scores[(lo, hi)].append(np.maximum(fc.q(lo) - y, y - fc.q(hi)))
        self.adjust = {p: conformal_adjustment(np.concatenate(v) if v else np.array([]), 2 * p[0]) for p, v in scores.items()}
        if any(not np.isfinite(a) for a in self.adjust.values()):
            raise ValueError(f"{self.model_id}: too few calibration intervals for the outer bands")
        self.calibration_cut = cut
        return self

    def predict(self, features: pl.DataFrame, quantiles=QUANTILES) -> QuantileForecast:
        fc = self.base.predict(features)
        vals = fc.values.copy()
        for (lo, hi), a in self.adjust.items():
            vals[:, fc.quantiles.index(lo)] -= a
            vals[:, fc.quantiles.index(hi)] += a
        out, crossing = sorted_quantiles(vals)
        return QuantileForecast(fc.interval_start_utc, out, fc.quantiles, max(fc.crossing_rate_raw, crossing))
