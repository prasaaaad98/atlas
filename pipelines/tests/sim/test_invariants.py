"""Property tests (Hypothesis) of the simulator's invariants on random price series, plus the DP
oracle (PHASE_C_PLAN.md §5.1, §5.3). No network.

Prices are drawn inside the SDAC limits (−600..4,000 EUR/MWh, 2 decimals) as optimiser inputs,
not market data. Each example checks every invariant the index relies on.
"""

from dataclasses import replace

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from atlas_pipelines.sim.battery import load_spec
from atlas_pipelines.sim.optimise import EPS, analytic_upper_bound, solve_day
from atlas_pipelines.sim.settle import settle
from conftest import REPO
from oracle_dp import best_revenue

REP = REPO / "config" / "assets" / "representative"
BASE = load_spec(REP / "2h.yaml")
# (intervals, minutes): normal, spring-forward and fall-back days, hourly and 15-minute.
SHAPES = [(24, 60), (23, 60), (25, 60), (96, 15), (92, 15), (100, 15)]
price = st.integers(-60000, 400000).map(lambda c: c / 100)


@st.composite
def case(draw):
    n, minutes = draw(st.sampled_from(SHAPES))
    prices = draw(st.lists(price, min_size=n, max_size=n))
    spec = replace(BASE, duration_h=float(draw(st.sampled_from([1, 2, 4]))),
                   round_trip_efficiency=draw(st.sampled_from([0.75, 0.85, 0.88, 0.95, 1.0])),
                   max_cycles_per_day=draw(st.sampled_from([0.5, 1.0, 1.5, 3.0])))
    return prices, [minutes] * n, spec


SETTINGS = settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])


@SETTINGS
@given(case())
def test_every_schedule_respects_every_limit(c):
    prices, minutes, spec = c
    sch = solve_day(prices, minutes, spec)
    s = settle(sch, prices, spec)
    dt = np.asarray(minutes) / 60
    E, tol = spec.energy_mwh, 1e-6
    assert sch.status == "optimal"
    assert (sch.soc_mwh >= spec.soc_min_frac * E - tol).all() and (sch.soc_mwh <= spec.soc_max_frac * E + tol).all()
    assert sch.soc_mwh[-1] == pytest.approx(spec.soc_end_frac * E, abs=tol)
    assert (sch.charge_mw <= spec.max_rate_mw + tol).all() and (sch.discharge_mw <= spec.max_rate_mw + tol).all()
    assert not ((sch.charge_mw > EPS) & (sch.discharge_mw > EPS)).any()          # never both, after fallback
    assert s.energy_discharged_mwh <= spec.discharge_cap_mwh(float(dt.sum())) + tol
    balance = spec.soc_start_frac * E + spec.round_trip_efficiency * s.energy_charged_mwh - s.energy_discharged_mwh
    assert balance == pytest.approx(sch.soc_mwh[-1], abs=tol)                     # energy closes
    assert s.revenue >= -tol                                                       # idle is feasible
    assert s.revenue <= analytic_upper_bound(prices, minutes, spec) + tol


@SETTINGS
@given(case())
def test_doubling_power_and_energy_doubles_revenue(c):
    prices, minutes, spec = c
    one = settle(solve_day(prices, minutes, spec), prices, spec).revenue
    big = spec.scaled(2.0)
    two = settle(solve_day(prices, minutes, big), prices, big).revenue
    assert two == pytest.approx(2 * one, rel=1e-6, abs=1e-6)


@SETTINGS
@given(st.sampled_from(SHAPES), st.integers(0, 400000).map(lambda c: c / 100), st.sampled_from([0.85, 0.88, 1.0]),
       st.sampled_from([0.5, 5.0]))
def test_flat_non_negative_prices_with_a_hurdle_give_no_trade(shape, p, eta, hurdle):
    """PHASE_C_PLAN.md §5.1 holds for prices ≥ 0 only; a flat NEGATIVE price is a real arbitrage
    (next test). Found by Hypothesis on 2026-11-27 (p = −2.84, η = 0.85, hurdle 0.5)."""
    n, minutes = shape
    spec = replace(BASE, round_trip_efficiency=eta, min_spread_per_mwh=hurdle)
    s = settle(solve_day([p] * n, [minutes] * n, spec), [p] * n, spec)
    assert s.energy_discharged_mwh == pytest.approx(0, abs=1e-9) and s.revenue == pytest.approx(0, abs=1e-6)


def test_a_flat_negative_price_pays_a_lossy_battery_to_cycle():
    """At a flat −2.84 with η = 0.85 every MWh charged earns 2.84 and only 0.85 MWh is sold back at a
    cost of 2.84 each: +0.426 per MWh charged. The battery cycles up to its cap (1.5 × 2 MWh
    discharged = 3/0.85 MWh charged): revenue = 2.84 × (3/0.85 − 3). Physically real: it is paid to
    absorb energy and turns the loss into heat."""
    spec = replace(BASE, round_trip_efficiency=0.85, min_spread_per_mwh=0.5)
    s = settle(solve_day([-2.84] * 24, [60] * 24, spec), [-2.84] * 24, spec)
    assert s.energy_discharged_mwh == pytest.approx(3.0, abs=1e-6)
    assert s.revenue == pytest.approx(2.84 * (3 / 0.85 - 3), abs=1e-6)


@settings(max_examples=40, deadline=None)
@given(st.lists(price, min_size=24, max_size=24), st.sampled_from([1, 2]), st.sampled_from([0.88, 1.0]))
def test_solver_agrees_with_the_dp_oracle(prices, duration, eta):
    """Hourly day, cycle cap that can't bind (30 cycles), grid of 0.01 MWh that divides every limit
    for η = 0.88 and 1.0: the DP (one direction per interval) and the solver give the same revenue."""
    spec = replace(BASE, duration_h=float(duration), round_trip_efficiency=eta, max_cycles_per_day=30.0)
    ours = settle(solve_day(prices, [60] * 24, spec), prices, spec).revenue
    dp = best_revenue(prices, [60] * 24, spec)
    assert dp <= ours + 1e-6                         # the solver is never beaten
    assert ours - dp <= 1e-6 + 0.01 * max(abs(x) for x in prices) * 2 / eta  # within one grid step
