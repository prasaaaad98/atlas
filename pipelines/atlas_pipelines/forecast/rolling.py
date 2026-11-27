"""Rolling 48-hour planning (PHASE_D_PLAN.md §7; D7; owner Q4: fixed terminal SoC).

Why it exists: the index resets the battery to 50% at every local midnight (ADR-C02, comparability).
A real operator plans across midnight: energy bought cheaply late on D can be sold on D+1's morning
peak. This option measures what that is worth for each forecast model:
  at as_of for day D, plan D and D+1 together on what is known (the D forecast; for D+1 a longer-lead
  forecast from the same information), starting from the SoC carried out of D-1 and ending D+1 at the
  terminal rule (50%, owner Q4); execute only D's part; settle it at D's actual prices; carry D's end
  SoC into the next day. Each day keeps its own cycle cap (per-day cap rows in the optimiser).
D+1 forecast (documented simplification): the model's D forecast median placed on D+1's intervals by
local clock time (Phase C map_to_day rules). It uses no information after as_of; its error is the price
of the longer lead. Perfect-foresight rolling uses the actual D and D+1 prices (the rolling upper bound).
Used for custom runs and the forecasting evaluation report only; the index keeps the daily reset.
Who calls it: `python -m atlas_pipelines forecast rolling` (cli.py), tests.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, timedelta

import numpy as np
import polars as pl

from atlas_pipelines.sim.forecasters.base import map_to_day
from atlas_pipelines.sim.optimise import solve_day


def plan_day(decide_d: np.ndarray, minutes_d: list[int], decide_next: np.ndarray | None, minutes_next: list[int] | None,
             spec, soc_in: float) -> dict:
    """Plan D (and D+1 when given) from soc_in; return D's executed charge/discharge/SoC arrays."""
    n = len(decide_d)
    hours_d = sum(minutes_d) / 60
    if decide_next is None:     # no D+1 (end of period): plan D alone, ending at the terminal rule
        prices, minutes = list(decide_d), list(minutes_d)
        caps = [(0, n, spec.discharge_cap_mwh(hours_d))]
    else:
        prices, minutes = list(decide_d) + list(decide_next), list(minutes_d) + list(minutes_next)
        caps = [(0, n, spec.discharge_cap_mwh(hours_d)),
                (n, len(prices), spec.discharge_cap_mwh(sum(minutes_next) / 60))]
    sch = solve_day(prices, minutes, spec, soc_start_mwh=soc_in, soc_end_mwh=spec.soc_end_frac * spec.energy_mwh, caps=caps)
    if sch.status != "optimal":
        raise ValueError(f"rolling plan not optimal: {sch.status}")
    return {"charge": sch.charge_mw[:n], "discharge": sch.discharge_mw[:n], "soc": sch.soc_mwh[:n],
            "dt": sch.dt_h[:n], "used_milp": sch.used_milp}


def next_day_from(forecast_d: pl.DataFrame, actual_next: pl.DataFrame, tz) -> np.ndarray:
    """D's forecast (columns interval_start_utc, interval_minutes, price) placed on D+1's intervals."""
    starts = actual_next.sort("interval_start_utc")["interval_start_utc"].to_list()
    minutes = int(actual_next["interval_minutes"][0])
    return np.array(map_to_day(forecast_d, starts, minutes, tz))


def run_rolling(days: list[date], actual: Callable[[date], pl.DataFrame | None],
                decide: Callable[[date], np.ndarray | None], decide_next: Callable[[date], np.ndarray | None],
                spec) -> pl.DataFrame:
    """One row per executed day: revenue at actual prices, SoC in/out, energy, MILP use. A day without
    actual prices or a decision breaks the chain: the next day restarts from the spec's start SoC (listed)."""
    rows = []
    soc = spec.soc_start_frac * spec.energy_mwh
    for d in days:
        a = actual(d)
        dec = decide(d) if a is not None else None
        if a is None or dec is None:
            rows.append({"local_date": d, "status": "skipped", "revenue": None, "soc_in": None, "soc_out": None,
                         "discharged_mwh": None, "used_milp": None})
            soc = spec.soc_start_frac * spec.energy_mwh
            continue
        a = a.sort("interval_start_utc")
        nxt_actual = actual(d + timedelta(days=1))
        nxt = decide_next(d) if nxt_actual is not None else None
        minutes_d = a["interval_minutes"].to_list()
        minutes_n = nxt_actual.sort("interval_start_utc")["interval_minutes"].to_list() if nxt is not None else None
        plan = plan_day(dec, minutes_d, nxt, minutes_n, spec, soc)
        p = a["price"].to_numpy()
        revenue = float(np.sum(p * (plan["discharge"] - plan["charge"]) * plan["dt"]))
        rows.append({"local_date": d, "status": "ok", "revenue": round(revenue, 4), "soc_in": round(soc, 6),
                     "soc_out": round(float(plan["soc"][-1]), 6), "discharged_mwh": round(float(np.sum(plan["discharge"] * plan["dt"])), 6),
                     "used_milp": plan["used_milp"]})
        soc = float(plan["soc"][-1])
    return pl.DataFrame(rows)
