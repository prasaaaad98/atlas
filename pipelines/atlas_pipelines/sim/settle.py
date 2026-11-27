"""Pay a schedule at settlement prices (Phase C, C1).

Why it exists: reported revenue is ALWAYS Σ settle_price·(discharge − charge)·Δt, computed here
from the schedule and the actual prices, never taken from the optimiser's objective (which holds
hurdles and the tie-break, and in realistic mode was built on a forecast). PHASE_C_PLAN.md §4.1.
Who calls it: the C3/C4 tasks, C6 custom runs, tests, `make demo-c1`.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np

from atlas_pipelines.sim.battery import BatterySpec
from atlas_pipelines.sim.optimise import Schedule


@dataclass(frozen=True)
class Settlement:
    revenue: float               # net: discharge revenue − charge cost, currency of the prices
    discharge_revenue: float
    charge_cost: float           # negative when charging at negative prices earns money
    energy_charged_mwh: float
    energy_discharged_mwh: float
    cycles: float                # energy discharged ÷ usable energy capacity


def settle(schedule: Schedule, settle_prices: Sequence[float], spec: BatterySpec) -> Settlement:
    p = np.asarray(settle_prices, dtype=float)
    if p.shape != schedule.charge_mw.shape or not np.isfinite(p).all():
        raise ValueError("settle prices must be finite and match the schedule's intervals")
    if schedule.status != "optimal":
        raise ValueError(f"no schedule to settle (solver status {schedule.status})")
    charged = schedule.charge_mw * schedule.dt_h
    discharged = schedule.discharge_mw * schedule.dt_h
    disc_rev, ch_cost = float(p @ discharged), float(p @ charged)
    usable = (spec.soc_max_frac - spec.soc_min_frac) * spec.energy_mwh
    return Settlement(disc_rev - ch_cost, disc_rev, ch_cost, float(charged.sum()), float(discharged.sum()),
                      float(discharged.sum()) / usable if usable else 0.0)
