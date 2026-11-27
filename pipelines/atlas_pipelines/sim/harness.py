"""Realistic mode: decide on a forecast known at gate closure, settle at actual prices (C4, ADR-C04).

Why it exists: the index's lower band. For one zone and day:
    forecast = forecaster.predict(history gated at as_of = gate closure on D-1)
    schedule = optimise(forecast)          # decide on forecast
    revenue  = settle(schedule, actual)    # paid at actual prices
Who calls it: defs/sim_entsoe.py, tests, `make demo-c4`. Runner-agnostic: no Atlas imports.
Invariants (blocking): no forecaster reads a day not known at as_of (LookaheadError → the run's
point_in_time check fails and nothing is written for that day); realistic revenue ≤ perfect
revenue for the same spec and day (perfect foresight is an upper bound by construction).
A forecaster whose source day is missing produces no rows (recorded, warn), never a substitute.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from atlas_pipelines.core.task import CheckResult
from atlas_pipelines.sim import run
from atlas_pipelines.sim.forecasters.base import LookaheadError, PriceHistory

TOL = 1e-6


def forecast_frame(actual: pl.DataFrame, values: list[float]) -> pl.DataFrame:
    """The actual day's interval rows with the forecast in `price` (same intervals, same schema)."""
    return actual.sort("interval_start_utc").with_columns(pl.Series("price", values, dtype=pl.Float64))


def run_all(actual: pl.DataFrame, specs: list, forecasters, history: PriceHistory, day: date, expected_intervals: int,
            tz, input_ids: dict[str, str]) -> tuple[pl.DataFrame, pl.DataFrame, list[CheckResult]]:
    """Perfect foresight plus every forecaster for one zone-day. input_ids: {day iso: content hash}."""
    d_perf, y_perf, checks = run.run_day(actual, actual, specs, "perfect", day, expected_intervals, [input_ids[day.isoformat()]])
    if not all(c.passed for c in checks if c.severity == "blocking"):
        return d_perf, y_perf, checks
    starts = actual.sort("interval_start_utc")["interval_start_utc"].to_list()
    minutes = int(actual["interval_minutes"][0])
    frames_d, frames_y, missing, reads = [d_perf], [y_perf], [], {}
    for f in forecasters:
        n_before = len(history.read)
        try:
            values = f.predict(history, day, starts, minutes, tz)
        except LookaheadError as e:
            return d_perf.clear(), y_perf.clear(), checks + [
                CheckResult("point_in_time", "blocking", False, {"forecaster": f.name, "error": str(e), "as_of": history.as_of.isoformat()})]
        if values is None:
            missing.append(f.name)
            continue
        used = history.read[n_before:]
        reads[f.name] = [{"day": d.isoformat(), "known_at": k.isoformat()} for d, k in used]
        ids = [input_ids[day.isoformat()]] + [input_ids[d.isoformat()] for d, _ in used]
        d, y, cs = run.run_day(forecast_frame(actual, values), actual, specs, f.name, day, expected_intervals, ids)
        checks += [CheckResult(f"{c.check_name}_{f.name}", c.severity, c.passed, c.metrics) for c in cs]
        frames_d.append(d)
        frames_y.append(y)
    dispatch, daily = pl.concat(frames_d), pl.concat(frames_y)
    perfect = dict(zip(y_perf["spec_id"], y_perf["revenue"]))
    above = [(r["foresight"], r["spec_id"], r["revenue"]) for r in daily.filter(pl.col("foresight") != "perfect").iter_rows(named=True)
             if r["revenue"] > perfect[r["spec_id"]] + 1e-3]
    checks += [
        CheckResult("point_in_time", "blocking", all(k <= history.as_of for d, k in history.read),
                    {"as_of": history.as_of.isoformat(), "reads": reads}),
        # An upper bound only without hurdles: with a hurdle, perfect foresight trades away revenue
        # on purpose, so a realistic run may settle higher (C6 custom specs). Index specs have none.
        CheckResult("perfect_is_upper_bound",
                    "blocking" if all(s.min_spread_per_mwh == 0 and s.degradation_cost_per_mwh == 0 for s in specs) else "warn",
                    not above, {"above_perfect": above[:10]}),
        CheckResult("forecast_inputs_available", "warn", not missing, {"missing_forecasters": missing}),
    ]
    return dispatch.sort("foresight", "spec_id", "interval_start_utc"), daily.sort("foresight", "spec_id"), checks
