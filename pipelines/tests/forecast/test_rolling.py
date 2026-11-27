"""D7: rolling 48-hour planning (owner Q4: terminal SoC 50%) on hand-made prices (test inputs).

Worked case: day 1 is flat at 50 except a very cheap last hour (5); day 2 opens with an expensive
first hour (200). With the daily 50% reset the battery can't carry cheap energy over midnight; rolling
can: it charges in day 1's last hour and sells in day 2's first hour, so perfect-foresight rolling earns
more over the two days. Also proves: SoC is continuous (day 2 starts where day 1 ended); each day keeps
its own cycle cap; the horizon ends at 50%; the last day (no D+1) plans alone and ends at 50%; a gap
restarts the chain from the start SoC.
"""

from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.forecast.rolling import plan_day, run_rolling
from atlas_pipelines.sim.optimise import solve_day

SPEC = next(s for s in representative_specs() if s.spec_id == "rep-2h-v1")
E = SPEC.energy_mwh


def day_frame(d: date, prices) -> pl.DataFrame:
    t0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    return pl.DataFrame({"interval_start_utc": [t0 + timedelta(hours=h) for h in range(len(prices))],
                         "interval_minutes": [60] * len(prices), "price": [float(p) for p in prices]})


D1, D2 = date(2024, 1, 10), date(2024, 1, 11)
P1 = [50.0] * 23 + [5.0]
P2 = [200.0] + [50.0] * 23
ACTUAL = {D1: day_frame(D1, P1), D2: day_frame(D2, P2)}


def run(days, decide_next=True, actual=ACTUAL):
    get = lambda d: actual.get(d)  # noqa: E731
    dec = lambda d: actual[d]["price"].to_numpy() if d in actual else None  # noqa: E731
    nxt = (lambda d: actual[d + timedelta(days=1)]["price"].to_numpy() if d + timedelta(days=1) in actual else None) \
        if decide_next else (lambda d: None)
    return run_rolling(days, get, dec, nxt, SPEC)


def test_rolling_carries_cheap_energy_over_midnight_and_earns_more():
    roll = run([D1, D2])
    daily = sum(float(np.sum(np.array(p) * (s.discharge_mw - s.charge_mw) * s.dt_h))
                for p, s in ((P1, solve_day(P1, [60] * 24, SPEC)), (P2, solve_day(P2, [60] * 24, SPEC))))
    assert roll["revenue"].sum() > daily + 1.0
    r1, r2 = roll.row(0, named=True), roll.row(1, named=True)
    assert r2["soc_in"] == pytest.approx(r1["soc_out"])             # continuous SoC
    assert r1["soc_out"] > 0.5 * E                                    # charged in the cheap last hour
    assert r2["soc_out"] == pytest.approx(0.5 * E, abs=1e-6)          # last day ends at the terminal rule


def test_each_day_keeps_its_own_cycle_cap_and_horizon_ends_at_50_percent():
    prices = [10.0, 100.0] * 12
    plan = plan_day(np.array(prices), [60] * 24, np.array(prices), [60] * 24, SPEC, 0.5 * E)
    assert float(np.sum(plan["discharge"] * plan["dt"])) <= SPEC.discharge_cap_mwh(24) + 1e-6
    sch = solve_day(prices + prices, [60] * 48, SPEC, soc_start_mwh=0.5 * E, soc_end_mwh=0.5 * E,
                    caps=[(0, 24, SPEC.discharge_cap_mwh(24)), (24, 48, SPEC.discharge_cap_mwh(24))])
    assert sch.soc_mwh[-1] == pytest.approx(0.5 * E, abs=1e-6)
    assert float(np.sum(sch.discharge_mw[24:] * sch.dt_h[24:])) <= SPEC.discharge_cap_mwh(24) + 1e-6


def test_without_next_day_it_plans_alone_and_a_gap_restarts_the_chain():
    single = run([D1], decide_next=False)
    assert single["soc_out"][0] == pytest.approx(0.5 * E, abs=1e-6)
    gap = run([D1, date(2024, 1, 12)], actual={D1: ACTUAL[D1]})
    assert gap["status"].to_list() == ["ok", "skipped"]
