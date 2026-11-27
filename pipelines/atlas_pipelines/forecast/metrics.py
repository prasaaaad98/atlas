"""Forecast metrics per delivery day (PHASE_D_PLAN.md §5.3; ADR-D05).

Why it exists: every model is scored the same way, per zone and day, so scorecards and the
Diebold-Mariano test compare like with like. Money comes from the Phase C harness (walkforward.py);
this module holds accuracy, ranges and ordering:
  point     MAE, RMSE, sMAPE (on |a|+|f|, defined as 0 where both are 0), MAE on the top and bottom
            10% of the day's actual prices (spikes and negatives matter most for batteries);
  ranges    pinball loss per quantile; CRPS approximated from the quantiles (2 x mean pinball over
            the levels, the usual quantile approximation); coverage of the 50% (q25-q75) and 90%
            (q05-q95) intervals; crossing rate before sorting;
  ordering  Spearman rank correlation of forecast vs actual within the day (which intervals are
            cheap or expensive is what a battery needs).
Who calls it: forecast/walkforward.py, tests (hand-made forecasts with known values).
"""

from __future__ import annotations

import numpy as np
from scipy import stats

from atlas_pipelines.forecast.base import QuantileForecast


def pinball(actual: np.ndarray, pred: np.ndarray, q: float) -> float:
    d = actual - pred
    return float(np.mean(np.maximum(q * d, (q - 1) * d)))


def day_metrics(actual: np.ndarray, fc: QuantileForecast) -> dict:
    a = np.asarray(actual, dtype=float)
    m = fc.median
    err = m - a
    denom = np.abs(a) + np.abs(m)
    smape = np.where(denom > 0, 2 * np.abs(err) / np.where(denom > 0, denom, 1), 0.0)
    k = max(1, int(round(0.1 * len(a))))
    order = np.argsort(a, kind="stable")
    pins = {f"pinball_q{int(round(q * 100)):02d}": pinball(a, fc.q(q), q) for q in fc.quantiles}
    rho = stats.spearmanr(m, a).statistic if np.std(m) > 0 and np.std(a) > 0 else float("nan")
    return {
        "mae": float(np.mean(np.abs(err))),
        "rmse": float(np.sqrt(np.mean(err ** 2))),
        "smape": float(np.mean(smape)),
        "mae_top10": float(np.mean(np.abs(err[order[-k:]]))),
        "mae_bottom10": float(np.mean(np.abs(err[order[:k]]))),
        **pins,
        "crps": float(2 * np.mean(list(pins.values()))),
        "coverage50": float(np.mean((a >= fc.q(0.25)) & (a <= fc.q(0.75)))),
        "coverage90": float(np.mean((a >= fc.q(0.05)) & (a <= fc.q(0.95)))),
        "crossing_rate": fc.crossing_rate_raw,
        "rank_corr": float(rho),
    }
