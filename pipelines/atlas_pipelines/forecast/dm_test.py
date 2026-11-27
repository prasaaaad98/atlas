"""Diebold-Mariano test on daily losses (PHASE_D_PLAN.md §5.3; ADR-D05).

Why it exists: a model "beats" LEAR only if the difference in daily losses is statistically
significant, not just a lower average on one test period (Lago et al. 2021).
Method: d_t = loss_A(t) - loss_B(t) over the same days (one loss per delivery day, so the forecast
horizon is h = 1 day-ahead step); statistic DM = mean(d) / sqrt(var(d) / T) with the
Harvey-Leybourne-Newbold small-sample correction sqrt((T + 1 - 2h + h(h-1)/T) / T) and Student-t
with T - 1 degrees of freedom. One-sided p-value for "A has lower loss than B" (mean(d) < 0) and the
two-sided p-value. Losses: MAE per day, or negative revenue per day for money.
Who calls it: forecast/walkforward.scorecard, tests.
"""

from __future__ import annotations

import numpy as np
from scipy import stats


def dm_test(loss_a, loss_b, h: int = 1) -> dict:
    a, b = np.asarray(loss_a, dtype=float), np.asarray(loss_b, dtype=float)
    if a.shape != b.shape:
        raise ValueError("losses must cover the same days")
    ok = np.isfinite(a) & np.isfinite(b)
    d = a[ok] - b[ok]
    T = len(d)
    if T < 3:
        return {"days": T, "dm": float("nan"), "p_a_better": float("nan"), "p_two_sided": float("nan")}
    mean = d.mean()
    # autocovariances up to h-1 (h = 1: just the variance)
    gamma = [np.sum((d[k:] - mean) * (d[:T - k] - mean)) / T for k in range(h)]
    var = (gamma[0] + 2 * sum(gamma[1:])) / T
    if var <= 0:
        same = mean == 0
        return {"days": T, "dm": 0.0 if same else float("-inf") if mean < 0 else float("inf"),
                "p_a_better": 0.5 if same else float(mean > 0), "p_two_sided": 1.0 if same else 0.0}
    dm = mean / np.sqrt(var)
    dm *= np.sqrt((T + 1 - 2 * h + h * (h - 1) / T) / T)   # Harvey, Leybourne & Newbold (1997)
    return {"days": T, "dm": float(dm), "p_a_better": float(stats.t.cdf(dm, T - 1)),
            "p_two_sided": float(2 * stats.t.sf(abs(dm), T - 1))}
