"""Our battery spec described as a PyPSA StorageUnit, plus the C7 PyPSA cross-check of one day.

Why it exists: PHASE_C_PLAN.md §5.3: map conventions explicitly so the simulator and PyPSA
describe the same battery the same way; Phase E's fundamentals model reuses `storage_unit_kwargs`.
  our 88% applied on charging  -> efficiency_store = η, efficiency_dispatch = 1.0
  `split` (custom runs)        -> efficiency_store = efficiency_dispatch = √η
  energy = power × duration    -> p_nom = rate, max_hours = energy ÷ rate (= duration at full availability)
  50% SoC at each day's start  -> state_of_charge_initial = soc_start × energy, cyclic_state_of_charge = False
  end SoC rule                 -> state_of_charge_set on the last snapshot (set by the caller per horizon)
  hurdle (objective only)      -> marginal_cost on dispatch
  soc_min > 0, fade, augmentation: not mapped (refused), as in Phase C.
`storage_unit_kwargs` imports nothing from PyPSA (tested in the main venv); `solve_value` needs
pipelines/.venv-pypsa (`make pypsa-venv`). Not on the simulator's path (ADR-C06).
Who calls it: tests/sim/test_pypsa_check.py, scripts/c7_pypsa.py.
The cross-check network: one bus; Generator "market" (p_nom = rate, p_min_pu = -1, marginal_cost =
price_t: buying > 0, selling < 0); snapshot weights = Δt hours; cycle cap Σ p_dispatch·Δt ≤ cap via
linopy. It is an LP: on negative-price days it may charge and discharge at once, so only
"PyPSA ≥ our MILP result" holds there.
"""

from __future__ import annotations

import logging

import numpy as np


def storage_unit_kwargs(spec) -> dict:
    """PyPSA StorageUnit parameters for one of our battery specs (see the module docstring)."""
    if spec.soc_min_frac != 0 or spec.capacity_fade_per_year != 0 or spec.augmentation != "none":
        raise ValueError(f"{spec.spec_id}: soc_min > 0, capacity fade and augmentation are not mapped")
    rate, E = spec.max_rate_mw, spec.energy_mwh
    return {"p_nom": rate, "max_hours": E / rate, "efficiency_store": spec.eta_charge,
            "efficiency_dispatch": spec.eta_discharge, "state_of_charge_initial": spec.soc_start_frac * E,
            "cyclic_state_of_charge": False, "marginal_cost": spec.min_spread_per_mwh + spec.degradation_cost_per_mwh}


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
    n.add("StorageUnit", "battery", bus="grid", state_of_charge_set=soc_set, **storage_unit_kwargs(spec))

    def cycle_cap(net, snapshots):
        m = net.model
        w = pd.Series(dt, index=snapshots)
        m.add_constraints((m["StorageUnit-p_dispatch"].loc[:, "battery"] * w).sum() <= cap, name="cycle_cap")

    status, condition = n.optimize(solver_name="highs", extra_functionality=cycle_cap, include_objective_constant=False,
                                   solver_options={"threads": 1, "random_seed": 0, "output_flag": False})
    if status != "ok":
        raise RuntimeError(f"PyPSA/linopy: {status} {condition}")
    return -float(n.objective)
