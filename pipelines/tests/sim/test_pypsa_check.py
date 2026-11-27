"""C7 optional PyPSA cross-check: the same day built as a PyPSA network agrees with our LP.

The mapping test runs everywhere; the PyPSA solves run only in pipelines/.venv-pypsa (`make c7-pypsa-test`)
and skip in the main venv, where PyPSA is deliberately not installed. Real ENTSO-E days are local-only fixtures (skip in CI).
"""

from dataclasses import replace

import pytest

import pypsa_mapping as pypsa_check
from atlas_pipelines.sim import crosscheck
from sim_helpers import PRICE_DAYS, price_day, silver_of
from test_hand_cases import TWO_H

needs_pypsa = pytest.mark.skipif(not __import__("importlib.util").util.find_spec("pypsa"),
                                 reason="PyPSA lives in pipelines/.venv-pypsa only (make pypsa-venv)")


def test_mapping_states_our_conventions_explicitly():
    """Runs in the main venv: the mapping itself needs no PyPSA."""
    k = pypsa_check.storage_unit_kwargs(TWO_H)
    assert k == {"p_nom": 1.0, "max_hours": 2.0, "efficiency_store": 0.88, "efficiency_dispatch": 1.0,
                 "state_of_charge_initial": 1.0, "cyclic_state_of_charge": False, "marginal_cost": 0.0}
    with pytest.raises(ValueError):
        pypsa_check.storage_unit_kwargs(replace(TWO_H, soc_min_frac=0.1))




@needs_pypsa
def test_binding_cap_case_matches_lp():
    prices = [10.0, 100.0] * 12
    r = crosscheck.check_day(prices, [60] * 24, TWO_H)
    assert pypsa_check.solve_value(prices, [60] * 24, TWO_H) == pytest.approx(r["lp_value"], abs=crosscheck.TOL_EUR)


@needs_pypsa
@pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E price fixtures are local-only")
@pytest.mark.parametrize("zone,day", [("DE_LU", "2026-03-29"), ("ES", "2025-10-26"), ("SE3", "2026-11-18")])
def test_real_days_match_lp(zone, day):
    s, _, _ = silver_of(price_day(zone, day))
    s = s.sort("interval_start_utc")
    pr, mi = s["price"].to_list(), s["interval_minutes"].to_list()
    assert pypsa_check.solve_value(pr, mi, TWO_H) == pytest.approx(crosscheck.check_day(pr, mi, TWO_H)["lp_value"],
                                                                   abs=crosscheck.TOL_EUR)


@needs_pypsa
def test_lp_relaxation_is_never_below_our_milp_on_a_negative_price_day():
    """Failure-mode guard: PyPSA has no MILP fallback, so where ours re-solves with modes, PyPSA's LP
    may burn energy and come out HIGHER, never lower."""
    prices = [-50.0] * 12 + [-5.0] * 12
    r = crosscheck.check_day(prices, [60] * 24, TWO_H)
    assert pypsa_check.solve_value(prices, [60] * 24, TWO_H) >= r["lp_value"] - crosscheck.TOL_EUR


@needs_pypsa
def test_split_efficiency_matches_lp():
    """`split` maps to efficiency_store = efficiency_dispatch = √η (RWTH 0.9025 = 0.95²)."""
    import numpy as np
    spec = replace(TWO_H, spec_id="t-split", efficiency_applied_on="split", round_trip_efficiency=0.9025)
    prices = list(np.round(np.random.default_rng(5).normal(60, 40, 24), 2))
    assert pypsa_check.storage_unit_kwargs(spec)["efficiency_dispatch"] == pytest.approx(0.95)
    assert pypsa_check.solve_value(prices, [60] * 24, spec) == pytest.approx(
        crosscheck.check_day(prices, [60] * 24, spec)["lp_value"], abs=crosscheck.TOL_EUR)
