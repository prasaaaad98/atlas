"""Independent oracle for the simulator (PHASE_C_PLAN.md §5.3): dynamic programming on a
discretised state of charge. Shares no code with sim/optimise.py or the solver.

Each interval moves the SoC from one grid level to another: up by Δ costs p·Δ/η (charging Δ/η
from the grid, which must fit in rate·Δt), down by Δ earns p·Δ minus any hurdle (Δ must fit in
rate·Δt). One direction per interval, like the battery after the MILP fallback. The cycle cap is
not modelled: tests use specs where it can't bind. On a grid step that divides every limit, the
DP and the solver agree; otherwise the DP can only be lower (coarser choices).
"""

from __future__ import annotations

import numpy as np


def best_revenue(prices, interval_minutes, spec, step_mwh: float = 0.01) -> float:
    p = np.asarray(prices, dtype=float)
    dt = np.asarray(interval_minutes, dtype=float) / 60.0
    eta, rate = spec.round_trip_efficiency, spec.max_rate_mw
    hurdle = spec.min_spread_per_mwh + spec.degradation_cost_per_mwh
    lo = round(spec.soc_min_frac * spec.energy_mwh / step_mwh)
    hi = round(spec.soc_max_frac * spec.energy_mwh / step_mwh)
    start = round(spec.soc_start_frac * spec.energy_mwh / step_mwh)
    end = round(spec.soc_end_frac * spec.energy_mwh / step_mwh)
    levels = np.arange(lo, hi + 1)
    delta = (levels[None, :] - levels[:, None]) * step_mwh          # [from, to] stored-energy change
    value = np.full(len(levels), -np.inf)
    value[start - lo] = 0.0
    for t in range(len(p)):
        up_ok = (delta > 0) & (delta / eta <= rate * dt[t] + 1e-12)
        down_ok = (delta < 0) & (-delta <= rate * dt[t] + 1e-12)
        gain = np.where(delta > 0, -p[t] * delta / eta, (p[t] - hurdle) * -delta)
        gain = np.where(up_ok | down_ok | (delta == 0), gain, -np.inf)
        value = np.max(value[:, None] + gain, axis=0)
    return float(value[end - lo])
