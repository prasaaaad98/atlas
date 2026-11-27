"""One battery, one local delivery day: the revenue-maximising schedule (Phase C, C1; ADR-C01).

Why it exists: the core of the simulator. Given the prices the battery decides on (actual prices
for perfect foresight, a forecast in realistic mode) and a spec, return charge, discharge and
state of charge per interval. Settlement at actual prices is separate (sim/settle.py), so the
same schedule can be paid at prices it didn't see.
Who calls it: the C3/C4 Atlas tasks, the C6 custom runs, tests, `make demo-c1`.

Model (PHASE_C_PLAN.md §4.1), interval t of Δt_t hours (60 or 15 min from the registry; DST days
have 23/25 hours):
  s_t = s_{t-1} + η_c·c_t·Δt_t − d_t·Δt_t/η_d,  s_0 = start, s_T = end,  soc_min ≤ s_t ≤ soc_max
  (η_c = η, η_d = 1 for `charge`, the index; η_c = η_d = √η for `split` custom runs; c, d grid-side)
  0 ≤ c_t, d_t ≤ min(power, grid)·availability;  Σ d_t·Δt_t ≤ cycle cap (energy discharged)
  maximise Σ p_t·(d_t − c_t)·Δt_t − (min_spread + degradation)·d_t·Δt_t − tie-break
Invariants: after `solve_day` no interval has both c_t > EPS and d_t > EPS (LP first; a binary
mode per interval only if the LP burns energy that way, `used_milp`); the same inputs give the
same arrays (deterministic tie-break, fixed solver settings).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np

from atlas_pipelines.sim import solver
from atlas_pipelines.sim.battery import BatterySpec

EPS = 1e-6          # MW: "charging" / "discharging" threshold for the simultaneity test
TIE_BREAK = 1e-7    # EUR/MWh per interval index: picks one schedule among equal-revenue ones,
                    # far below a price tick (0.01), never enters reported revenue


@dataclass(frozen=True)
class Schedule:
    charge_mw: np.ndarray
    discharge_mw: np.ndarray
    soc_mwh: np.ndarray        # after each interval
    dt_h: np.ndarray
    status: str
    used_milp: bool
    objective: float
    solver_version: str


def _dt_hours(interval_minutes: Sequence[int], n: int) -> np.ndarray:
    dt = np.asarray(interval_minutes, dtype=float) / 60.0
    if dt.shape != (n,) or (dt <= 0).any():
        raise ValueError(f"need one positive interval length per price ({n}), got {len(dt)}")
    return dt


def build_model(prices: Sequence[float], interval_minutes: Sequence[int], spec: BatterySpec,
                binary_mode: bool = False, *, soc_start_mwh: float | None = None, soc_end_mwh: float | None = None,
                caps: Sequence[tuple[int, int, float]] | None = None) -> solver.Problem:
    """Columns: c_0..c_{T-1}, d_0..d_{T-1}, s_1..s_T, [u_0..u_{T-1} if binary_mode].
    Defaults are one local day with the spec's start/end SoC and one cycle cap. A multi-day horizon
    (D7 rolling) passes soc_start_mwh (the SoC carried in), soc_end_mwh (the terminal rule) and one
    (first_interval, end_interval, cap_mwh) per day, so each day keeps its own cycle cap."""
    p = np.asarray(prices, dtype=float)
    T = len(p)
    if T == 0 or not np.isfinite(p).all():
        raise ValueError("prices must be a non-empty list of finite numbers")
    dt = _dt_hours(interval_minutes, T)
    eta_c, eta_d, rate, E = spec.eta_charge, spec.eta_discharge, spec.max_rate_mw, spec.energy_mwh
    hurdle = spec.min_spread_per_mwh + spec.degradation_cost_per_mwh
    C, D, S, U = 0, T, 2 * T, 3 * T
    n = 4 * T if binary_mode else 3 * T

    tie = TIE_BREAK * (np.arange(T) + 1)
    cost = np.zeros(n)
    cost[C:C + T] = -p * dt - tie * dt
    cost[D:D + T] = p * dt - hurdle * dt - tie * dt
    lower, upper = np.zeros(n), np.zeros(n)
    upper[C:C + T] = rate
    upper[D:D + T] = rate
    lower[S:S + T], upper[S:S + T] = spec.soc_min_frac * E, spec.soc_max_frac * E
    end = spec.soc_end_frac * E if soc_end_mwh is None else soc_end_mwh
    lower[S + T - 1] = upper[S + T - 1] = end                        # end-of-horizon SoC rule
    if binary_mode:
        upper[U:U + T] = 1.0

    rows, rl, ru = [], [], []
    s0 = spec.soc_start_frac * E if soc_start_mwh is None else soc_start_mwh
    for t in range(T):  # SoC balance: s_t − s_{t−1} − η_c·Δt·c_t + Δt·d_t/η_d = 0  (s_0 is a constant)
        cols, vals = [S + t, C + t, D + t], [1.0, -eta_c * dt[t], dt[t] / eta_d]
        rhs = 0.0
        if t == 0:
            rhs = s0
        else:
            cols.append(S + t - 1)
            vals.append(-1.0)
        rows.append((cols, vals)); rl.append(rhs); ru.append(rhs)
    for a, b, cap in (caps or [(0, T, spec.discharge_cap_mwh(float(dt.sum())))]):   # cycle cap(s), energy discharged
        rows.append(([D + t for t in range(a, b)], list(dt[a:b])))
        rl.append(-np.inf); ru.append(cap)
    if binary_mode:  # u_t = 1: may charge; u_t = 0: may discharge (never both)
        for t in range(T):
            rows.append(([C + t, U + t], [1.0, -rate])); rl.append(-np.inf); ru.append(0.0)
            rows.append(([D + t, U + t], [1.0, rate])); rl.append(-np.inf); ru.append(rate)
    integer = np.zeros(n, dtype=bool)
    if binary_mode:
        integer[U:U + T] = True
    return solver.Problem(cost, lower, upper, rows, np.asarray(rl), np.asarray(ru), integer)


def solve_day(prices: Sequence[float], interval_minutes: Sequence[int], spec: BatterySpec, **horizon) -> Schedule:
    """One day by default; `horizon` (soc_start_mwh, soc_end_mwh, caps) plans several days (D7)."""
    T = len(prices)
    dt = _dt_hours(interval_minutes, T)
    used_milp = False
    sol = solver.solve(build_model(prices, interval_minutes, spec, **horizon))
    if sol.status == "optimal":
        c, d = sol.x[:T], sol.x[T:2 * T]
        if ((c > EPS) & (d > EPS)).any():  # the LP burns energy: re-solve with a mode per interval
            used_milp = True
            sol = solver.solve(build_model(prices, interval_minutes, spec, binary_mode=True, **horizon))
    if sol.status != "optimal":
        nan = np.full(T, np.nan)
        return Schedule(nan, nan, nan, dt, sol.status, used_milp, float("nan"), sol.solver_version)
    c, d, s = (np.clip(sol.x[k * T:(k + 1) * T], 0.0, None) for k in range(3))
    return Schedule(c, d, s, dt, sol.status, used_milp, sol.objective, sol.solver_version)


def analytic_upper_bound(prices: Sequence[float], interval_minutes: Sequence[int], spec: BatterySpec) -> float:
    """Revenue bound with time order and SoC limits removed (a relaxation, so ≥ the optimum):
    sell the best-priced discharge volume, buy the cheapest charge volume, each grid MWh sold
    needing 1/η grid MWh bought (η = round trip, however split), up to the cycle cap; the start − end
    SoC difference is free stored energy (or a required purchase), converted at η_d (η_c).
    Computed by sorting, independently of the solver."""
    p = np.asarray(prices, dtype=float)
    dt = _dt_hours(interval_minutes, len(p))
    eta, eta_c, eta_d, rate = spec.round_trip_efficiency, spec.eta_charge, spec.eta_discharge, spec.max_rate_mw
    cap = spec.discharge_cap_mwh(float(dt.sum()))
    sell = sorted(([float(p[i]), rate * dt[i]] for i in range(len(p))), key=lambda x: -x[0])
    buy = sorted(([float(p[i]), rate * dt[i]] for i in range(len(p))), key=lambda x: x[0])
    free = (spec.soc_start_frac - spec.soc_end_frac) * spec.energy_mwh  # MWh that may leave unpaid
    total, si, bi = 0.0, 0, 0
    while free < -1e-12 and bi < len(buy):            # must end fuller than it started: buy the gap
        take = min(buy[bi][1], -free / eta_c)
        total -= buy[bi][0] * take; buy[bi][1] -= take; free += take * eta_c
        if buy[bi][1] <= 1e-12:
            bi += 1
    while free > 1e-12 and si < len(sell) and cap > 1e-12:  # surplus energy: sell at the best prices
        take = min(sell[si][1], free * eta_d, cap)
        if sell[si][0] <= 0:
            break
        total += sell[si][0] * take; sell[si][1] -= take; free -= take / eta_d; cap -= take
        if sell[si][1] <= 1e-12:
            si += 1
    while si < len(sell) and bi < len(buy) and cap > 1e-12:  # pair best sell with cheapest buy
        ps, pb = sell[si][0], buy[bi][0]
        if ps - pb / eta <= 0:
            break
        take = min(sell[si][1], buy[bi][1] * eta, cap)   # MWh discharged in this step
        total += ps * take - pb * take / eta
        sell[si][1] -= take; buy[bi][1] -= take / eta; cap -= take
        if sell[si][1] <= 1e-12:
            si += 1
        if buy[bi][1] <= 1e-12:
            bi += 1
    return total
