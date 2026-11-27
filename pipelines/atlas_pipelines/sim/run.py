"""Run every battery spec on one zone and local day: schedules, settlement, checks (Phase C, C3).

Why it exists: the unit of work behind gold.sim_dispatch and gold.sim_daily. It decides on one
price series and settles on another (identical for perfect foresight; a forecast vs actual in C4),
checks every invariant the index relies on (PHASE_C_PLAN.md §4.5), and returns rounded rows so the
same inputs always give the same bytes. Runner-agnostic: no Atlas imports.
Who calls it: sim/harness.py (perfect + realistic, defs/sim_entsoe.py), C6 custom runs, tests.
Invariants (blocking checks): the day is complete (every interval the registry expects, one
resolution, no gaps); every solve optimal; SoC within bounds and back to the end rule; power and
cycle cap respected; never charging and discharging at once; perfect-foresight revenue ≥ 0 and
≤ the analytic bound. Solve time and MILP use are recorded in a warn check's metrics, never in gold.
"""

from __future__ import annotations

import time
from datetime import date

import numpy as np
import polars as pl

from atlas_pipelines.core.schemas import SIM_DAILY, SIM_DISPATCH, schema_check
from atlas_pipelines.core.task import CheckResult
from atlas_pipelines.sim import optimise
from atlas_pipelines.sim.battery import BatterySpec
from atlas_pipelines.sim.settle import settle

PRICE_SOURCES = ("actual", "forecast", "scenario")
METHODOLOGY_VERSION = "vbi-1"   # methodology v1 (docs/methodology/virtual-battery-index-v1.md); v0 was the C0 draft
TOL = 1e-6


def day_complete(prices: pl.DataFrame, local_date: date, expected_intervals: int) -> CheckResult:
    df = prices.sort("interval_start_utc")
    minutes = df["interval_minutes"].unique().to_list()
    stamps = df["interval_start_utc"].to_list()
    contiguous = len(minutes) == 1 and all((b - a).total_seconds() == minutes[0] * 60 for a, b in zip(stamps, stamps[1:]))
    ok = (df.height == expected_intervals and contiguous and df["local_date"].eq(local_date).all()
          and df["price"].null_count() == 0 and df["price"].is_finite().all())
    return CheckResult("input_complete", "blocking", bool(ok),
                       {"rows": df.height, "expected": expected_intervals, "interval_minutes": minutes})


def run_day(decide: pl.DataFrame, settle_on: pl.DataFrame, specs: list[BatterySpec], foresight: str,
            local_date: date, expected_intervals: int, input_ids: list[str], *, price_source: str = "actual",
            scenario_id: str | None = None, price_basis: str = "nominal") -> tuple[pl.DataFrame, pl.DataFrame, list[CheckResult]]:
    """decide / settle_on: price rows (interval_start_utc, interval_minutes, local_date, price, market,
    zone, currency) for the same intervals. Returns (dispatch rows, daily rows, checks).
    price_source/scenario_id/price_basis label what settle_on is (§4.6); nothing here depends on
    the lake, Atlas, or the date being in the past, so Phase E can pass scenario prices for 2040."""
    if price_source not in PRICE_SOURCES or (scenario_id is None) != (price_source != "scenario")             or not (price_basis == "nominal" or (price_basis.startswith("real-") and price_basis[5:].isdigit())):
        raise ValueError(f"bad price labels: source={price_source!r} scenario={scenario_id!r} basis={price_basis!r}")
    checks = [day_complete(settle_on, local_date, expected_intervals)]
    if foresight != "perfect":
        checks.append(day_complete(decide, local_date, expected_intervals))
    empty = (pl.DataFrame(schema={c: t for c, (t, _) in SIM_DISPATCH.items()}),
             pl.DataFrame(schema={c: t for c, (t, _) in SIM_DAILY.items()}))
    if not all(c.passed for c in checks):
        return *empty, checks
    a, b = decide.sort("interval_start_utc"), settle_on.sort("interval_start_utc")
    if a["interval_start_utc"].to_list() != b["interval_start_utc"].to_list():
        return *empty, checks + [CheckResult("decision_and_settlement_intervals_match", "blocking", False, {})]
    p, sp = a["price"].to_numpy(), b["price"].to_numpy()
    minutes = b["interval_minutes"].to_list()
    hours = sum(minutes) / 60
    market, zone, currency = b["market"][0], b["zone"][0], b["currency"][0]

    dispatch, daily, problems, perf = [], [], [], {}
    for spec in specs:
        t0 = time.perf_counter()
        sch = optimise.solve_day(p, minutes, spec)
        perf[spec.spec_id] = {"solve_ms": round((time.perf_counter() - t0) * 1000, 2), "used_milp": sch.used_milp}
        if sch.status != "optimal":
            problems.append(f"{spec.spec_id}: solver {sch.status}")
            continue
        st = settle(sch, sp, spec)
        bound = optimise.analytic_upper_bound(p, minutes, spec)
        E, rate = spec.energy_mwh, spec.max_rate_mw
        bad = [name for name, ok in (
            ("soc_bounds", (sch.soc_mwh >= spec.soc_min_frac * E - TOL).all() and (sch.soc_mwh <= spec.soc_max_frac * E + TOL).all()),
            ("soc_end", abs(sch.soc_mwh[-1] - spec.soc_end_frac * E) <= TOL),
            ("power", (sch.charge_mw <= rate + TOL).all() and (sch.discharge_mw <= rate + TOL).all()),
            ("never_both", not ((sch.charge_mw > optimise.EPS) & (sch.discharge_mw > optimise.EPS)).any()),
            ("cycle_cap", st.energy_discharged_mwh <= spec.discharge_cap_mwh(hours) + TOL),
            ("revenue_non_negative", foresight != "perfect" or st.revenue >= -TOL),
            ("within_bound", foresight != "perfect" or st.revenue <= bound + TOL),
        ) if not ok]
        problems += [f"{spec.spec_id}: {b_}" for b_ in bad]
        for i, row in enumerate(b.iter_rows(named=True)):
            dispatch.append({"market": market, "zone": zone, "local_date": local_date, "spec_id": spec.spec_id,
                             "foresight": foresight, "interval_start_utc": row["interval_start_utc"],
                             "interval_minutes": row["interval_minutes"], "charge_mw": round(float(sch.charge_mw[i]), 6),
                             "discharge_mw": round(float(sch.discharge_mw[i]), 6), "soc_mwh": round(float(sch.soc_mwh[i]), 6),
                             "price": float(p[i]), "settle_price": float(sp[i]), "methodology_version": METHODOLOGY_VERSION})
        daily.append({"market": market, "zone": zone, "local_date": local_date, "spec_id": spec.spec_id, "foresight": foresight,
                      "price_source": price_source, "scenario_id": scenario_id, "price_basis": price_basis,
                      "revenue": round(st.revenue, 4), "charge_cost": round(st.charge_cost, 4),
                      "discharge_revenue": round(st.discharge_revenue, 4),
                      "energy_charged_mwh": round(st.energy_charged_mwh, 6), "energy_discharged_mwh": round(st.energy_discharged_mwh, 6),
                      "cycles": round(st.cycles, 6), "upper_bound": round(bound, 4), "hours_in_day": hours, "currency": currency,
                      "solver_status": sch.status, "used_milp": sch.used_milp, "solver_version": sch.solver_version,
                      "methodology_version": METHODOLOGY_VERSION, "input_snapshot_ids": ",".join(sorted(set(input_ids)))})
    d = pl.DataFrame(dispatch, schema={c: t for c, (t, _) in SIM_DISPATCH.items()})
    y = pl.DataFrame(daily, schema={c: t for c, (t, _) in SIM_DAILY.items()})
    checks += [
        CheckResult("simulation_invariants", "blocking", not problems and y.height == len(specs), {"problems": problems[:20]}),
        schema_check(d, SIM_DISPATCH, "sim_dispatch"),
        schema_check(y, SIM_DAILY, "sim_daily"),
        CheckResult("solver_summary", "warn", True, {"specs": perf, "milp_specs": sum(v["used_milp"] for v in perf.values())}),
    ]
    return d, y, checks
