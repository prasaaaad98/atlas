"""C7 optional PyPSA cross-check: the same day built as a PyPSA network agrees with our LP.

Runs only in pipelines/.venv-pypsa (`make c7-pypsa-test`); skips in the main venv, where PyPSA is
deliberately not installed. Real ENTSO-E days are local-only fixtures (skip in CI).
"""

import pytest

pytest.importorskip("pypsa")

from atlas_pipelines.sim import crosscheck, pypsa_check  # noqa: E402
from sim_helpers import PRICE_DAYS, price_day, silver_of  # noqa: E402
from test_hand_cases import TWO_H  # noqa: E402


def test_binding_cap_case_matches_lp():
    prices = [10.0, 100.0] * 12
    r = crosscheck.check_day(prices, [60] * 24, TWO_H)
    assert pypsa_check.solve_value(prices, [60] * 24, TWO_H) == pytest.approx(r["lp_value"], abs=crosscheck.TOL_EUR)


@pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E price fixtures are local-only")
@pytest.mark.parametrize("zone,day", [("DE_LU", "2026-03-29"), ("ES", "2025-10-26"), ("SE3", "2026-11-18")])
def test_real_days_match_lp(zone, day):
    s, _, _ = silver_of(price_day(zone, day))
    s = s.sort("interval_start_utc")
    pr, mi = s["price"].to_list(), s["interval_minutes"].to_list()
    assert pypsa_check.solve_value(pr, mi, TWO_H) == pytest.approx(crosscheck.check_day(pr, mi, TWO_H)["lp_value"],
                                                                   abs=crosscheck.TOL_EUR)


def test_lp_relaxation_is_never_below_our_milp_on_a_negative_price_day():
    """Failure-mode guard: PyPSA has no MILP fallback, so where ours re-solves with modes, PyPSA's LP
    may burn energy and come out HIGHER, never lower."""
    prices = [-50.0] * 12 + [-5.0] * 12
    r = crosscheck.check_day(prices, [60] * 24, TWO_H)
    assert pypsa_check.solve_value(prices, [60] * 24, TWO_H) >= r["lp_value"] - crosscheck.TOL_EUR
