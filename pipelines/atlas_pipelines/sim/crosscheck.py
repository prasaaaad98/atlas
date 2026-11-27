"""C7 cross-check: the LP simulator against the independent DP oracle on a sample of real days.

Why it exists: PHASE_C_PLAN.md §5.3 asks for an independent check on real days per zone. The
DP oracle (sim/oracle.py) shares no code with the LP path, models the cycle cap and is exact when
the limits sit on its grid, so on the representative specs (1 MW, 0.88, 1/2/4 MWh, 60/15-minute
intervals; all multiples of 0.01 MWh) the two must agree to rounding. The PyPSA cross-check in the
plan waits on the owner's dependency approval; this one needs no new dependency.
Who calls it: `python -m atlas_pipelines sim crosscheck` (cli.py), `make demo-c7`, tests.
Invariant: a day "agrees" only if |LP − oracle| ≤ tol_eur (aligned grid) or oracle ≤ LP + tol_eur
(unaligned); any disagreement is reported with its day, zone and spec, never averaged away.
The comparison is on the objective without the LP's tie-break: Σ p·(d − c)·Δt − hurdle·Σ d·Δt.
"""

from __future__ import annotations

import time
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

from atlas_pipelines.sim import oracle
from atlas_pipelines.sim.optimise import solve_day

STEP_MWH = 0.01
TOL_EUR = 0.01        # one euro cent per MW-day; prices are published to 0.01 EUR/MWh


def pick_days(days: list[date], n: int) -> list[date]:
    """n days spread evenly over the sorted list, first and last included; deterministic."""
    days = sorted(days)
    if n >= len(days):
        return days
    if n <= 1:
        return days[:n]
    return sorted({days[round(i * (len(days) - 1) / (n - 1))] for i in range(n)})


def check_day(prices, interval_minutes, spec, step: float = STEP_MWH, tol: float = TOL_EUR) -> dict:
    t0 = time.perf_counter()
    sch = solve_day(prices, interval_minutes, spec)
    lp_ms = (time.perf_counter() - t0) * 1000
    hurdle = spec.min_spread_per_mwh + spec.degradation_cost_per_mwh
    p = np.asarray(prices, dtype=float)
    if sch.status != "optimal":
        lp = float("nan")
    else:
        lp = float(np.sum(p * (sch.discharge_mw - sch.charge_mw) * sch.dt_h) - hurdle * np.sum(sch.discharge_mw * sch.dt_h))
    t0 = time.perf_counter()
    orc = oracle.capped_value(prices, interval_minutes, spec, step)
    oracle_ms = (time.perf_counter() - t0) * 1000
    is_aligned = oracle.aligned(len(prices), interval_minutes, spec, step)
    diff = lp - orc["value"]
    agrees = bool(np.isfinite(lp) and (abs(diff) <= tol if is_aligned else diff >= -tol))
    return {"lp_value": lp, "oracle_value": orc["value"], "diff": diff, "aligned": is_aligned, "agrees": agrees,
            "cap_binding": orc["cap_binding"], "lambda": orc["lam"], "used_milp": sch.used_milp,
            "intervals": len(prices), "lp_ms": lp_ms, "oracle_ms": oracle_ms, "oracle_evaluations": orc["evaluations"]}


def run(zones: list[str], days_by_zone: dict[str, list[date]], load, specs, per_zone: int,
        step: float = STEP_MWH, tol: float = TOL_EUR) -> pl.DataFrame:
    """load(zone, day) → silver price frame or None. One row per (zone, day, spec)."""
    rows = []
    for zone in zones:
        for d in pick_days(days_by_zone.get(zone, []), per_zone):
            df = load(zone, d)
            if df is None:
                continue
            df = df.sort("interval_start_utc")
            prices, minutes = df["price"].to_list(), df["interval_minutes"].to_list()
            for spec in specs:
                rows.append({"zone": zone, "local_date": d, "spec_id": spec.spec_id,
                             **check_day(prices, minutes, spec, step, tol)})
    return pl.DataFrame(rows) if rows else pl.DataFrame()


def write(out_dir: Path, df: pl.DataFrame, meta: dict) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    df.write_parquet(out_dir / "crosscheck.parquet")
    bad = df.filter(~pl.col("agrees")) if df.height else df
    lines = ["# C7 cross-check: LP simulator vs independent DP oracle", "",
             "**Internal: not for distribution (ENTSO-E-derived).**", "",
             f"Method: for each sampled day and spec, the LP (HiGHS, sim/optimise.py) and a dynamic programme on a "
             f"{meta['step']} MWh SoC grid with the cycle cap by Lagrangian relaxation (sim/oracle.py) solve the same "
             f"day; compared on the objective without tie-break. Tolerance {meta['tol']} EUR per day and spec.", "",
             f"Data: {meta['source']}; {meta['range']}. Machine: {meta['machine']}.", "",
             "| zone | days | checks | agree | cap binding | MILP fallback | max abs diff EUR | LP ms (mean) | oracle s (mean) |",
             "|---|---|---|---|---|---|---|---|---|"]
    if df.height:
        for r in (df.group_by("zone").agg(pl.col("local_date").n_unique().alias("days"), pl.len().alias("n"),
                                          pl.col("agrees").sum().alias("ok"), pl.col("cap_binding").sum().alias("cap"),
                                          pl.col("used_milp").sum().alias("milp"), pl.col("diff").abs().max().alias("maxdiff"),
                                          pl.col("lp_ms").mean().alias("lp"), (pl.col("oracle_ms").mean() / 1000).alias("orc"))
                  .sort("zone").iter_rows(named=True)):
            lines.append(f"| {r['zone']} | {r['days']} | {r['n']} | {r['ok']} | {r['cap']} | {r['milp']} | "
                         f"{r['maxdiff']:.2e} | {r['lp']:.1f} | {r['orc']:.2f} |")
    lines += ["", f"## Disagreements ({bad.height})", ""]
    lines += [f"- {r['zone']} {r['local_date']} {r['spec_id']}: LP {r['lp_value']:.4f}, oracle {r['oracle_value']:.4f} "
              f"(diff {r['diff']:.4f}, aligned={r['aligned']})" for r in bad.iter_rows(named=True)] or ["- none"]
    (out_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out_dir / "summary.md"
