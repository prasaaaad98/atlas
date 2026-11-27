"""Independent oracle for the battery LP: dynamic programming on a discretised state of charge,
with the daily cycle cap handled by Lagrangian relaxation (PHASE_C_PLAN.md §5.3, C7).

Why it exists: the C7 cross-check needs a second solver for REAL days (96 quarter-hours, cycle
cap binding) that shares no code with sim/optimise.py or sim/solver.py. The small test oracle
(tests/sim/oracle_dp.py) cannot model the cap; this one can, and is fast enough for a sample of
real days per zone.
Who calls it: sim/crosscheck.py (`python -m atlas_pipelines sim crosscheck`), tests.

How it works:
  - SoC lives on a grid of `step` MWh. Each interval moves up k steps (charging k·step/η MWh from
    the grid, within rate·Δt), down k steps (discharging k·step, within rate·Δt) or stays. Only
    reachable moves are evaluated (a band of ±k levels), so the DP is O(levels × band) per interval.
  - Cycle cap Σ discharge ≤ cap: the dual g(λ) = DP(hurdle + λ) + λ·cap is convex in λ ≥ 0, and by
    LP strong duality its minimum equals the capped LP optimum. g is minimised by golden-section
    search. A day whose cap does not bind has its minimum at λ = 0.
Invariant (what agreement means): when every limit (rate·Δt, η·rate·Δt, SoC bounds, start/end) is
a whole number of grid steps (`aligned`), the LP has an optimal vertex on the grid for every λ,
so the oracle and the LP agree to rounding. Otherwise the oracle can only be LOWER (a coarser
choice set), and only "oracle ≤ LP" is checked. The oracle never applies the LP's tie-break.
"""

from __future__ import annotations

import math

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

GOLDEN = (math.sqrt(5) - 1) / 2


def _steps(x: float, step: float) -> tuple[int, bool]:
    """floor(x / step) and whether x is a whole number of steps (to 1e-9)."""
    q = x / step
    k = math.floor(q + 1e-9)
    return k, abs(q - round(q)) < 1e-9


def aligned(prices_len: int, interval_minutes, spec, step: float) -> bool:
    dt = np.asarray(interval_minutes, dtype=float) / 60.0
    rate, eta_c, eta_d, E = spec.max_rate_mw, spec.eta_charge, spec.eta_discharge, spec.energy_mwh
    vals = [spec.soc_min_frac * E, spec.soc_max_frac * E, spec.soc_start_frac * E, spec.soc_end_frac * E]
    for h in set(dt.tolist()):
        vals += [rate * h / eta_d, eta_c * rate * h]   # stored-energy limits of one interval
    return len(dt) == prices_len and all(_steps(v, step)[1] for v in vals)


def dp_value(prices, interval_minutes, spec, step: float = 0.01, extra_hurdle: float = 0.0) -> tuple[float, float]:
    """Best Σ p·(d − c)·Δt − (hurdle + extra)·Σ d·Δt without the cycle cap.
    Returns (value, energy discharged on one optimal path)."""
    p = np.asarray(prices, dtype=float)
    dt = np.asarray(interval_minutes, dtype=float) / 60.0
    eta, eta_d, rate, E = spec.eta_charge, spec.eta_discharge, spec.max_rate_mw, spec.energy_mwh
    hurdle = spec.min_spread_per_mwh + spec.degradation_cost_per_mwh + extra_hurdle
    lo, _ = _steps(spec.soc_min_frac * E, step)
    hi, _ = _steps(spec.soc_max_frac * E, step)
    start = round(spec.soc_start_frac * E / step) - lo
    end = round(spec.soc_end_frac * E / step) - lo
    n = hi - lo + 1
    value = np.full(n, -np.inf)
    value[start] = 0.0
    dis = np.zeros(n)               # discharged MWh along the best path into each level
    for t in range(len(p)):
        k_up = min(_steps(eta * rate * dt[t], step)[0], n - 1)   # stored-energy steps reachable by charging
        k_dn = min(_steps(rate * dt[t] / eta_d, step)[0], n - 1)    # stored steps; grid MWh = steps × η_d
        k = np.arange(max(k_up, k_dn) + 1)
        # Charge: level j comes from j − k (k = 0 is "stay"). Window row j, column i holds
        # value[j − k_up + i], i.e. k = k_up − i.
        up = sliding_window_view(np.concatenate([np.full(k_up, -np.inf), value]), k_up + 1)
        up_d = sliding_window_view(np.concatenate([np.zeros(k_up), dis]), k_up + 1)
        up = up - (p[t] * k[:k_up + 1] * step / eta)[::-1]
        # Discharge: level j comes from j + k. Window row j, column i holds value[j + i], k = i.
        dn = sliding_window_view(np.concatenate([value, np.full(k_dn, -np.inf)]), k_dn + 1)
        dn_d = sliding_window_view(np.concatenate([dis, np.zeros(k_dn)]), k_dn + 1) + k[:k_dn + 1] * step * eta_d
        dn = dn + (p[t] - hurdle) * k[:k_dn + 1] * step * eta_d
        iu, idn = np.argmax(up, axis=1), np.argmax(dn, axis=1)
        rows = np.arange(n)
        bu, bd = up[rows, iu], dn[rows, idn]
        value = np.maximum(bu, bd)
        dis = np.where(bu >= bd, up_d[rows, iu], dn_d[rows, idn])
    return float(value[end]), float(dis[end])


def capped_value(prices, interval_minutes, spec, step: float = 0.01, cap_mwh: float | None = None,
                 tol_eur: float = 1e-6) -> dict:
    """The capped optimum via min over λ ≥ 0 of g(λ) = DP(hurdle + λ) + λ·cap.
    Returns {"value", "lam", "cap_binding", "evaluations"}."""
    dt = np.asarray(interval_minutes, dtype=float) / 60.0
    cap = spec.discharge_cap_mwh(float(dt.sum())) if cap_mwh is None else cap_mwh
    evals = 0

    def g(lam: float) -> float:
        nonlocal evals
        evals += 1
        return dp_value(prices, interval_minutes, spec, step, lam)[0] + lam * cap

    v0, d0 = dp_value(prices, interval_minutes, spec, step)
    evals += 1
    if d0 <= cap + 1e-9:            # the uncapped optimum already respects the cap
        return {"value": v0, "lam": 0.0, "cap_binding": False, "evaluations": evals}
    pmax = float(np.max(np.abs(prices)))
    a, b = 0.0, pmax * (1 + 1 / spec.round_trip_efficiency) + 10.0   # past b, discharging never pays
    c, e = b - GOLDEN * (b - a), a + GOLDEN * (b - a)
    gc, ge = g(c), g(e)
    while (b - a) * max(cap, 1.0) > tol_eur:   # |g(λ) − g(λ*)| ≤ cap·|λ − λ*| (slope bounded by cap)
        if gc < ge:
            b, e, ge = e, c, gc
            c = b - GOLDEN * (b - a)
            gc = g(c)
        else:
            a, c, gc = c, e, ge
            e = a + GOLDEN * (b - a)
            ge = g(e)
    best_lam, best = min(((0.0, v0), (c, gc), (e, ge)), key=lambda x: x[1])
    return {"value": best, "lam": best_lam, "cap_binding": best_lam > 0, "evaluations": evals}
