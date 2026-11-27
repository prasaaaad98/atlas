"""Slice C1 demo (offline): the battery optimiser on a two-price day and a negative-price day.

Prints each interval's price, charge, discharge and state of charge, then the settled revenue and
whether the MILP fallback ran. The price lists are hand-made optimiser inputs (not market data);
the expected revenues are worked out in pipelines/tests/sim/test_hand_cases.py.
Who calls it: make demo-c1.
"""

import sys
from dataclasses import replace
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))

from atlas_pipelines.sim import solver  # noqa: E402
from atlas_pipelines.sim.battery import load_spec  # noqa: E402
from atlas_pipelines.sim.optimise import analytic_upper_bound, solve_day  # noqa: E402
from atlas_pipelines.sim.settle import settle  # noqa: E402

spec = replace(load_spec(REPO / "config" / "assets" / "representative" / "2h.yaml"),
               cycle_cap_scales_with_day_length=False)  # 4-hour toy days: full 1.5-cycle cap
print(f"spec {spec.spec_id}: {spec.power_mw} MW / {spec.energy_mwh} MWh, eta {spec.round_trip_efficiency} on charge, "
      f"SoC start/end {spec.soc_start_frac:.0%}, cap {spec.discharge_cap_mwh(24):.2f} MWh discharged/day; {solver.version()}")
for title, prices, expect in (
        ("two-price day", [10, 10, 100, 100], "100 - 10/0.88 = 88.6364"),
        ("negative-price day", [-50, -50, 20, 20], "50/0.88 + 20 = 76.8182 (LP alone would burn energy: 82.00)")):
    sch = solve_day(prices, [60] * 4, spec)
    st = settle(sch, prices, spec)
    print(f"\n== {title}  (by hand: {expect})")
    print(" hour  price  charge_mw  discharge_mw  soc_mwh")
    for t, p in enumerate(prices):
        print(f" {t:>4} {p:>6.1f} {sch.charge_mw[t]:>10.4f} {sch.discharge_mw[t]:>13.4f} {sch.soc_mwh[t]:>8.4f}")
    print(f" revenue {st.revenue:.4f} EUR (discharge {st.discharge_revenue:.2f} - charge cost {st.charge_cost:.2f}); "
          f"cycles {st.cycles:.3f}; MILP fallback used: {sch.used_milp}; analytic bound {analytic_upper_bound(prices, [60]*4, spec):.2f}")
