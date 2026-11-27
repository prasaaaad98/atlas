"""`split` efficiency (√η on charge, √η on discharge): custom and benchmark runs only (RWTH 0.9025,
Chalmers 0.93/0.93). The index stays on `charge` (owner Q2).

Proves: a hand-checkable two-price day; the round trip is the same η either way, but `split` stores
less per MWh bought and needs more stored per MWh sold, so with SoC room binding it earns differently;
the LP never exceeds the analytic bound and agrees with the independent DP oracle where the limits sit
on its grid; the index refuses a split representative spec (failure test). Prices are hand-made inputs.
"""

from dataclasses import replace

import numpy as np
import pytest

from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sim import crosscheck, oracle
from atlas_pipelines.sim.optimise import analytic_upper_bound, solve_day
from atlas_pipelines.sim.settle import settle
from test_hand_cases import NO_SCALE

SPLIT = replace(NO_SCALE, spec_id="t-split", efficiency_applied_on="split", round_trip_efficiency=0.9025)


def test_eta_properties():
    assert (SPLIT.eta_charge, SPLIT.eta_discharge) == pytest.approx((0.95, 0.95))
    assert (NO_SCALE.eta_charge, NO_SCALE.eta_discharge) == (0.88, 1.0)


def test_two_price_day_by_hand():
    """2 MWh battery at 50% (1 MWh stored), ending at 50% again. Room for 1 MWh more: buy 1/0.95 grid
    MWh at 10 to store it, then discharge that 1 stored MWh, which delivers 0.95 grid MWh at 100.
    Revenue = 100·0.95 − 10/0.95 = 84.4737 (charge mode with the same η: 100 − 10/0.9025 = 88.9197)."""
    sch = solve_day([10, 10, 100, 100], [60] * 4, SPLIT)
    st = settle(sch, [10, 10, 100, 100], SPLIT)
    assert st.revenue == pytest.approx(100 * 0.95 - 10 / 0.95, abs=1e-6)
    assert st.energy_discharged_mwh == pytest.approx(0.95) and sch.soc_mwh[-1] == pytest.approx(1.0)
    same_eta_on_charge = replace(SPLIT, efficiency_applied_on="charge")
    assert settle(solve_day([10, 10, 100, 100], [60] * 4, same_eta_on_charge), [10, 10, 100, 100],
                  same_eta_on_charge).revenue == pytest.approx(100 - 10 / 0.9025, abs=1e-6)


@pytest.mark.parametrize("seed", range(6))
def test_lp_within_bound_and_equal_to_oracle(seed):
    rng = np.random.default_rng(300 + seed)
    prices = list(np.round(rng.normal(50, 60, 24), 2))
    spec = replace(SPLIT, round_trip_efficiency=0.64, max_cycles_per_day=float(rng.choice([0.5, 1.5])))  # √0.64 = 0.8
    sch = solve_day(prices, [60] * 24, spec)
    rev = settle(sch, prices, spec).revenue
    assert rev <= analytic_upper_bound(prices, [60] * 24, spec) + 1e-6
    assert oracle.aligned(24, [60] * 24, spec, 0.01)          # 1/0.8 and 0.8 limits sit on the 0.01 grid
    r = crosscheck.check_day(prices, [60] * 24, spec)
    assert r["agrees"], r


def test_index_refuses_a_split_representative_spec(tmp_path):
    for f in ("1h", "2h"):
        text = (crosscheck.Path(__file__).resolve().parents[3] / "config" / "assets" / "representative" / f"{f}.yaml").read_text(encoding="utf-8")
        (tmp_path / f"{f}.yaml").write_text(text.replace("efficiency_applied_on: charge", "efficiency_applied_on: split"), encoding="utf-8")
    with pytest.raises(ValueError, match="must use efficiency_applied_on: charge"):
        representative_specs(tmp_path)
