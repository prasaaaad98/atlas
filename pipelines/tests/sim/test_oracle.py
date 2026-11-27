"""C7: the independent DP oracle (sim/oracle.py) against the LP simulator, and the cross-check job.

What it proves:
  - the banded oracle equals the small full-matrix test oracle (tests/sim/oracle_dp.py) where the
    cap cannot bind: two separate DP implementations agree;
  - with the cycle cap binding, the Lagrangian oracle equals the LP to a cent (random hourly days
    and real ENTSO-E days: 15-minute, DST 23/25-hour, the switch day);
  - failure cases: a wrong LP result is reported as a disagreement with its day and spec (never
    averaged away), and an off-grid spec is checked only as a bound (oracle ≤ LP).
"""

from dataclasses import replace
from datetime import date

import numpy as np
import pytest

from atlas_pipelines.sim import crosscheck, oracle
from atlas_pipelines.sim.optimise import Schedule, solve_day
from oracle_dp import best_revenue
from sim_helpers import PRICE_DAYS, price_day, silver_of
from test_hand_cases import TWO_H as REP_2H

TWO_H = replace(REP_2H, spec_id="t-2h")


def lp_value(prices, minutes, spec):
    s = solve_day(prices, minutes, spec)
    hurdle = spec.min_spread_per_mwh + spec.degradation_cost_per_mwh
    return float(np.sum(np.asarray(prices) * (s.discharge_mw - s.charge_mw) * s.dt_h) - hurdle * np.sum(s.discharge_mw * s.dt_h))


@pytest.mark.parametrize("seed", range(8))
def test_banded_oracle_equals_full_matrix_oracle_without_cap(seed):
    rng = np.random.default_rng(seed)
    prices = list(np.round(rng.normal(60, 40, 24), 2))
    spec = replace(TWO_H, max_cycles_per_day=24.0)   # cap far out of reach
    banded, _ = oracle.dp_value(prices, [60] * 24, spec, 0.01)
    assert banded == pytest.approx(best_revenue(prices, [60] * 24, spec, 0.01), abs=1e-9)


@pytest.mark.parametrize("seed", range(8))
def test_capped_oracle_equals_lp_on_random_days(seed):
    rng = np.random.default_rng(100 + seed)
    prices = list(np.round(rng.normal(50, 60, 24), 2))        # includes negative prices
    spec = replace(TWO_H, max_cycles_per_day=float(rng.choice([0.5, 1.0, 1.5])))
    r = crosscheck.check_day(prices, [60] * 24, spec)
    assert r["aligned"] and r["agrees"], r
    assert abs(r["diff"]) <= crosscheck.TOL_EUR


def test_binding_cap_is_found():
    prices = [10.0, 100.0] * 12                               # a cycle every two hours if allowed
    r = crosscheck.check_day(prices, [60] * 24, TWO_H)
    assert r["cap_binding"] and r["lambda"] > 0 and r["agrees"], r


@pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E price fixtures are local-only")
@pytest.mark.parametrize("zone,day", [("DE_LU", "2026-03-29"), ("ES", "2025-10-26"), ("SE3", "2026-11-18"), ("SE3", "2025-10-26"),
                                      ("DE_LU", "2025-09-30")])
def test_oracle_agrees_with_lp_on_real_days(zone, day):
    silver, _, _ = silver_of(price_day(zone, day))
    silver = silver.sort("interval_start_utc")
    r = crosscheck.check_day(silver["price"].to_list(), silver["interval_minutes"].to_list(), TWO_H)
    assert r["aligned"] and r["agrees"], r


def test_wrong_lp_is_reported_not_averaged(monkeypatch, tmp_path):
    """Failure test: an LP that returns an idle schedule (revenue 0) must show as a disagreement."""
    def idle(prices, minutes, spec):
        z = np.zeros(len(prices))
        return Schedule(z, z, z + spec.energy_mwh / 2, np.asarray(minutes) / 60, "optimal", False, 0.0, "fake")

    monkeypatch.setattr(crosscheck, "solve_day", idle)
    prices = [10.0] * 6 + [90.0] * 6 + [10.0] * 6 + [90.0] * 6
    good = {("X", date(2026, 1, d)) for d in (1, 2)}
    df = crosscheck.run(["X"], {"X": [d for _, d in good]}, lambda z, d: _frame(prices), [TWO_H], per_zone=5)
    assert df.height == 2 and not df["agrees"].any()
    text = crosscheck.write(tmp_path, df, {"step": 0.01, "tol": 0.01, "source": "test", "range": "test",
                                           "machine": "test"}).read_text(encoding="utf-8")
    assert "Disagreements (2)" in text and "2026-01-01 t-2h" in text


def test_off_grid_spec_is_only_a_bound():
    spec = replace(TWO_H, duration_h=2.005)  # SoC limits not on a 0.01 grid
    rng = np.random.default_rng(7)
    prices = list(np.round(rng.normal(60, 40, 24), 2))
    r = crosscheck.check_day(prices, [60] * 24, spec)
    assert not r["aligned"]
    assert r["oracle_value"] <= r["lp_value"] + crosscheck.TOL_EUR and r["agrees"]


def test_pick_days_is_deterministic_and_keeps_the_ends():
    days = [date(2024, 1, 1 + i) for i in range(30)]
    got = crosscheck.pick_days(days, 4)
    assert got[0] == days[0] and got[-1] == days[-1] and len(got) == 4
    assert got == crosscheck.pick_days(list(reversed(days)), 4)
    assert crosscheck.pick_days(days[:3], 10) == days[:3]


def _frame(prices):
    import polars as pl
    from datetime import datetime, timedelta, timezone
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return pl.DataFrame({"interval_start_utc": [t0 + timedelta(hours=i) for i in range(len(prices))],
                         "price": prices, "interval_minutes": [60] * len(prices)})
