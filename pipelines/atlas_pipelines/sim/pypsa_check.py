"""Optional PyPSA cross-check for the battery LP (PHASE_C_PLAN.md §5.3; owner approved trying it 2026-11-27).

Why it exists: the plan names PyPSA as an independent formulation of the same day. This builds the
day as a PyPSA network and compares its optimum with sim/optimise.py. Dev-only and isolated:
PyPSA lives in pipelines/.venv-pypsa (pins in pipelines/constraints-pypsa.txt), never in the main
venv, and nothing on the main path imports this module (see ADR-C06 for what it adds and what it
does not: linopy hands the model to the SAME HiGHS, so it checks the formulation, not the solver).
Who calls it: scripts/c7_pypsa.py (`make c7-pypsa`), tests/sim/test_pypsa_check.py (skips without pypsa).

The network (one bus = the battery's grid connection, a price-taker market):
  - Generator "market": p_nom = rate, p_min_pu = -1 (may absorb), marginal_cost = price_t. Its output
    is grid purchase (> 0) or sale (< 0); minimising Σ cost·p·w is maximising Σ p·(d − c)·Δt.
  - StorageUnit "battery": p_nom = rate, max_hours = E/rate, efficiency_store = η, efficiency_dispatch = 1,
    state_of_charge_initial = start; the last snapshot's SoC fixed to the end rule (state_of_charge_set).
  - snapshot weighting = Δt hours (60 or 15 min; DST days have 23/25 hours of snapshots).
  - Cycle cap: Σ p_dispatch·Δt ≤ cap, added through linopy (extra_functionality).
  - Hurdle: marginal_cost on the storage unit's dispatch.
It is an LP: like our LP before the MILP fallback, it may charge and discharge in one interval on
negative-price days, so on those days only "PyPSA ≥ our MILP result" is expected.
"""

from __future__ import annotations

import logging

import numpy as np


def solve_value(prices, interval_minutes, spec) -> float:
    """PyPSA's optimum of Σ p·(d − c)·Δt − hurdle·Σ d·Δt for one day (LP; HiGHS through linopy)."""
    import pandas as pd
    import pypsa

    for name in ("pypsa", "linopy"):
        logging.getLogger(name).setLevel(logging.ERROR)
    p = np.asarray(prices, dtype=float)
    dt = np.asarray(interval_minutes, dtype=float) / 60.0
    rate, E = spec.max_rate_mw, spec.energy_mwh
    cap = spec.discharge_cap_mwh(float(dt.sum()))
    hurdle = spec.min_spread_per_mwh + spec.degradation_cost_per_mwh

    n = pypsa.Network()
    n.set_snapshots(pd.RangeIndex(len(p), name="snapshot"))
    n.snapshot_weightings = pd.DataFrame({c: dt for c in n.snapshot_weightings.columns}, index=n.snapshots)  # Δt hours
    n.add("Bus", "grid")
    n.add("Generator", "market", bus="grid", p_nom=rate, p_min_pu=-1.0, p_max_pu=1.0,
          marginal_cost=pd.Series(p, index=n.snapshots))
    soc_set = pd.Series(np.nan, index=n.snapshots)
    soc_set.iloc[-1] = spec.soc_end_frac * E
    n.add("StorageUnit", "battery", bus="grid", p_nom=rate, max_hours=E / rate,
          efficiency_store=spec.round_trip_efficiency, efficiency_dispatch=1.0,
          state_of_charge_initial=spec.soc_start_frac * E, cyclic_state_of_charge=False,
          state_of_charge_set=soc_set, marginal_cost=hurdle)
    if spec.soc_min_frac > 0:
        raise ValueError("pypsa_check models soc_min = 0 only (the representative specs)")

    def cycle_cap(net, snapshots):
        m = net.model
        w = pd.Series(dt, index=snapshots)
        m.add_constraints((m["StorageUnit-p_dispatch"].loc[:, "battery"] * w).sum() <= cap, name="cycle_cap")

    status, condition = n.optimize(solver_name="highs", extra_functionality=cycle_cap, include_objective_constant=False,
                                   solver_options={"threads": 1, "random_seed": 0, "output_flag": False})
    if status != "ok":
        raise RuntimeError(f"PyPSA/linopy: {status} {condition}")
    return -float(n.objective)
