"""Simulator hand-checkable cases (PHASE_C_PLAN.md §5.2) and spec validation. No network.

Price series here are small hand-made inputs to the optimiser (test inputs, not market data);
real-day behaviour is tested on real ENTSO-E days below (local-only fixtures, skip in CI).
Expected revenues are worked out by hand in each docstring.
"""

import subprocess
import sys
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pytest

from atlas_pipelines.sim.battery import SpecError, from_dict, load_spec
from atlas_pipelines.sim.optimise import EPS, analytic_upper_bound, solve_day
from atlas_pipelines.sim.settle import settle
from conftest import FIXTURES, REPO

REP = REPO / "config" / "assets" / "representative"
TWO_H = load_spec(REP / "2h.yaml")
NO_SCALE = replace(TWO_H, cycle_cap_scales_with_day_length=False)  # short series: cap = 1.5 × 2 = 3 MWh


def run(prices, spec=NO_SCALE, minutes=60):
    sch = solve_day(prices, [minutes] * len(prices), spec)
    return sch, settle(sch, prices, spec)


def test_two_price_day():
    """2 h battery at 50% (1 of 2 MWh): room for 1 MWh stored = 1/0.88 MWh bought at 10, then
    1 MWh sold at 100 back to 50%: 100 − 10/0.88 = 88.6364."""
    sch, st = run([10, 10, 100, 100])
    assert st.revenue == pytest.approx(100 - 10 / 0.88, abs=1e-6)
    assert st.energy_discharged_mwh == pytest.approx(1.0) and sch.soc_mwh[-1] == pytest.approx(1.0)
    assert not sch.used_milp


def test_spread_smaller_than_the_efficiency_loss_gives_no_trade():
    """Buy at 90 → 90/0.88 = 102.27 per MWh sold, above the 100 selling price: no trade."""
    sch, st = run([90, 90, 100, 100])
    assert st.revenue == pytest.approx(0, abs=1e-9) and st.energy_charged_mwh == pytest.approx(0, abs=1e-9)


def test_negative_prices_trigger_the_milp_fallback_and_it_never_burns_energy():
    """The LP can charge and discharge in the same negative hour to burn energy (c=1, d<1 earns
    50·(c − d) while storing little): worth 82 here. A battery can't, so the MILP re-solves:
    charge 1/0.88 MWh at −50 (paid 56.82) and sell 1 MWh at 20 = 76.8182."""
    sch, st = run([-50, -50, 20, 20])
    assert sch.used_milp
    assert not ((sch.charge_mw > EPS) & (sch.discharge_mw > EPS)).any()
    assert st.revenue == pytest.approx(50 / 0.88 + 20, abs=1e-6)
    assert st.charge_cost < 0  # paid to charge


def test_cycle_cap_scales_with_day_length():
    """Owner Q7: 1.5 cycles × 2 MWh × hours/24. A 4-hour series gets 0.5 MWh: 0.5 × (100 − 10/0.88)."""
    assert TWO_H.discharge_cap_mwh(24) == pytest.approx(3.0)
    assert TWO_H.discharge_cap_mwh(23) == pytest.approx(3.0 * 23 / 24)
    assert TWO_H.discharge_cap_mwh(25) == pytest.approx(3.0 * 25 / 24)
    _, st = run([10, 10, 100, 100], spec=TWO_H)
    assert st.revenue == pytest.approx(0.5 * (100 - 10 / 0.88), abs=1e-6)


def test_quarter_hours_weigh_by_length():
    """Same two-price shape at 15 min: each interval moves at most 0.25 MWh; 2 h battery at 50%
    can store 1 MWh more, needing 1/0.88 MWh = 4.55 quarter-hours of charging at full power."""
    prices = [10] * 8 + [100] * 8
    _, st = run(prices, minutes=15)
    assert st.revenue == pytest.approx(100 - 10 / 0.88, abs=1e-6)


def test_revenue_never_exceeds_the_analytic_bound():
    """The bound drops time order and SoC limits, so it can be far above the optimum (here 156:
    it would store 1.76 MWh where the battery has room for 1), never below it."""
    for prices in ([10, 10, 100, 100], [-50, -50, 20, 20], [90, 90, 100, 100], [100, 100, 10, 10]):
        _, st = run(prices)
        assert st.revenue <= analytic_upper_bound(prices, [60] * 4, NO_SCALE) + 1e-6
    assert analytic_upper_bound([10, 10, 100, 100], [60] * 4, NO_SCALE) == pytest.approx(2 * 0.88 * 100 - 20)


def test_same_inputs_same_schedule_in_this_process_and_another():
    prices = [37.5, 12.0, -3.2, 80.1, 80.1, 15.0, 15.0, 99.9] * 3
    a = solve_day(prices, [60] * 24, TWO_H)
    b = solve_day(prices, [60] * 24, TWO_H)
    digest = lambda s: (s.charge_mw.tobytes() + s.discharge_mw.tobytes() + s.soc_mwh.tobytes()).hex()
    assert digest(a) == digest(b)
    code = ("import sys; sys.path.insert(0, sys.argv[1]);"
            "from pathlib import Path; from atlas_pipelines.sim.battery import load_spec;"
            "from atlas_pipelines.sim.optimise import solve_day;"
            f"s = solve_day({prices!r}, [60]*24, load_spec(Path(sys.argv[2])));"
            "print((s.charge_mw.tobytes() + s.discharge_mw.tobytes() + s.soc_mwh.tobytes()).hex())")
    out = subprocess.run([sys.executable, "-c", code, str(REPO / "pipelines"), str(REP / "2h.yaml")],
                         capture_output=True, text=True, check=True).stdout.strip()
    assert out == digest(a)


@pytest.mark.parametrize("change,msg", [
    ({"round_trip_efficiency": 1.2}, "round_trip_efficiency"),
    ({"soc_start_frac": 1.5}, "soc_min"),
    ({"efficiency_applied_on": "both"}, "charge"),
    ({"max_cycles_per_day": 0}, "max_cycles"),
    ({"unexpected": 1}, "unknown"),
])
def test_impossible_specs_fail_before_any_solve(change, msg):
    raw = {**TWO_H.__dict__, **change}
    with pytest.raises(SpecError, match=msg):
        from_dict(raw)


def test_representative_specs_load():
    for d in (1, 2, 4):
        s = load_spec(REP / f"{d}h.yaml")
        assert (s.spec_id, s.energy_mwh, s.round_trip_efficiency, s.max_cycles_per_day) == (f"rep-{d}h-v1", float(d), 0.88, 1.5)


# --- Real ENTSO-E days (local-only fixtures): DST and the 15-minute switch ------------------------

def real_prices(stem):
    from atlas_pipelines.core.markets import load_registry
    from atlas_pipelines.sources.entsoe import day_ahead as da
    path = FIXTURES / "entsoe" / f"{stem}.xml"
    if not path.exists():
        pytest.skip("ENTSO-E fixtures are local-only")
    m = load_registry(REPO / "config" / "markets")["entsoe"]
    zone, day = stem.split("_20")[0], date.fromisoformat("20" + stem.split("_20")[1][:8])
    s, _ = da.select_series(da.parse_document(path.read_bytes()), da.series_rule(m, zone))
    df = da.build_silver(s, m, zone, day, "fixture").sort("interval_start_utc")
    return df["price"].to_list(), df["interval_minutes"].to_list()


@pytest.mark.parametrize("stem,n,hours", [
    ("DE_LU_2025-03-30_spring_hourly", 23, 23), ("DE_LU_2025-09-30_last_hourly", 24, 24),
    ("DE_LU_2026-03-29_spring_dst", 92, 23), ("DE_LU_2025-10-26_fall_dst", 100, 25),
    ("ES_2026-11-18_normal", 96, 24), ("SE3_2026-11-18_normal", 96, 24),
])
def test_real_days_respect_every_limit(stem, n, hours):
    prices, minutes = real_prices(stem)
    assert len(prices) == n and sum(minutes) / 60 == hours
    for path in sorted(REP.glob("*.yaml")):
        spec = load_spec(path)
        sch = solve_day(prices, minutes, spec)
        st = settle(sch, prices, spec)
        assert sch.status == "optimal"
        assert st.energy_discharged_mwh <= spec.discharge_cap_mwh(hours) + 1e-6
        assert sch.soc_mwh[-1] == pytest.approx(0.5 * spec.energy_mwh, abs=1e-6)
        assert not ((sch.charge_mw > EPS) & (sch.discharge_mw > EPS)).any()
        assert -1e-6 <= st.revenue <= analytic_upper_bound(prices, minutes, spec) + 1e-6
